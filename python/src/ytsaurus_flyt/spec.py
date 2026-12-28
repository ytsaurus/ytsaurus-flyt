"""Build YTsaurus Vanilla operation specs for PyFlink jobs."""

from __future__ import annotations

import logging
import posixpath
from typing import Any, Dict, List, Mapping, Optional, Sequence, Union

from yt.wrapper import YtClient
from yt.wrapper.spec_builders import VanillaSpecBuilder

from ytsaurus_flyt.application import ApplicationCluster, application_cluster
from ytsaurus_flyt.config import ClusterMode, FlytConfig
from ytsaurus_flyt.flink_conf import cluster_mode, flink_config_warnings, user_flink_config
from ytsaurus_flyt.job import FLYT_ROLE_ENV, job_environment
from ytsaurus_flyt.job_proxy import job_yt_proxy
from ytsaurus_flyt.minicluster import MiniCluster, minicluster
from ytsaurus_flyt.models import MIB, OperationParams
from ytsaurus_flyt.run_script import (
    JOBMANAGER_TASK,
    TASKMANAGER_TASK,
    _split_job_command_tokens_posix,
)
from ytsaurus_flyt.run_scripts.user_script import SCRIPT_FAILED_EXIT_CODE
from ytsaurus_flyt.yt_client import proxy_url_from_client

logger = logging.getLogger(__name__)

# Environment read by the application-mode run scripts and the in-job helper.
FLYT_YT_PROXY_ENV = "FLYT_YT_PROXY"
# Environment read by run_scripts/bootstrap.sh: the layers to unpack, and the Python of a pre-built base.
FLYT_SQUASHFS_LAYERS_ENV = "FLYT_SQUASHFS_LAYERS"
FLYT_PYTHON_VERSION_ENV = "FLYT_PYTHON_VERSION"
# Environment read by run_scripts/common/03_prepare_libs.sh: the JARs that are Flink plugins.
FLYT_FLINK_PLUGINS_ENV = "FLYT_FLINK_PLUGINS"

# Vanilla task names: one task per role in application mode (JOBMANAGER_TASK, TASKMANAGER_TASK), one for the
# MiniCluster job.
MINICLUSTER_TASK = "flink_minicluster"

# The Flink cluster of a run, its YT jobs with their config.yaml: an application cluster or a MiniCluster.
FlinkCluster = Union[ApplicationCluster, MiniCluster]


# Failed YT jobs before the operation fails; every TaskManager fails on its own (OOM, discovery timeout).
DEFAULT_MAX_FAILED_JOB_COUNT = 10
FAILED_JOBS_PER_TASKMANAGER = 5
# YT's upper bound of max_failed_job_count: failures with other exit codes are limited by that option alone.
MAX_FAILED_JOB_COUNT_LIMIT = 10000


def flink_cluster(flink_options: Mapping[str, str]) -> FlinkCluster:
    """The cluster of ``flyt.cluster-mode`` from the user's Flink options."""
    if cluster_mode(flink_options) is ClusterMode.APPLICATION:
        return application_cluster(flink_options)
    return minicluster(flink_options)


def resolve_flink_cluster(config: FlytConfig, yt_client: Optional[YtClient] = None) -> FlinkCluster:
    """The Flink cluster of a run from the user's Flink options (a Cypress file through ``yt_client``), with their
    warnings logged; an invalid configuration raises :class:`~ytsaurus_flyt.flink_conf.FlinkConfigError`."""
    flink_options = user_flink_config(config, yt_client)
    for warning in flink_config_warnings(flink_options):
        logger.warning("Flink configuration: %s", warning)
    return flink_cluster(flink_options)


def max_failed_job_count(config: FlytConfig, cluster: FlinkCluster) -> int:
    """``config.max_failed_job_count`` when set, else a budget that grows with the TaskManagers."""
    if config.max_failed_job_count is not None:
        return config.max_failed_job_count
    if isinstance(cluster, ApplicationCluster):
        return max(DEFAULT_MAX_FAILED_JOB_COUNT, FAILED_JOBS_PER_TASKMANAGER * cluster.resources.taskmanager_count)
    return DEFAULT_MAX_FAILED_JOB_COUNT


def _extract_service_name(job_command: str) -> str:
    parts = _split_job_command_tokens_posix(job_command)
    for part in parts:
        if "/" in part and not part.startswith("-"):
            segments = part.split("/")
            if len(segments) >= 2 and segments[0] == "services":
                return segments[1]
            return segments[0]
    return "unknown"


DEFAULT_TASK_SPEC = {
    "memory_reserve_factor": 1.0,
    "max_speculative_job_count_per_task": 0,
}

DEFAULT_ENVIRONMENT = {
    "YT_ALLOW_HTTP_REQUESTS_TO_YT_FROM_JOB": "1",
}


def _begin_task(
    builder: VanillaSpecBuilder,
    name: str,
    *,
    command: str,
    job_count: int,
    cpu: int,
    memory: int,
    task_spec: Dict[str, Any],
    layer_paths: List[str],
    disk_request: Optional[Dict[str, Any]] = None,
) -> None:
    task = builder.begin_task(name).command(command).job_count(job_count).cpu_limit(cpu).memory_limit(memory)
    if disk_request:
        # The sandbox stays on the disk: Flink's local state must not count against the memory limit.
        task_spec = {**task_spec, "disk_request": disk_request}
    elif layer_paths:
        task = task.tmpfs_path(".")
    task.copy_files(True).spec(task_spec).end_task()


def build_vanilla_operation_spec(
    title: str,
    job_command: str,
    config: FlytConfig,
    operation_params: OperationParams,
    secure_vault: dict[str, str],
    *,
    cluster: FlinkCluster,
    yt_client: Optional[YtClient] = None,
    unpack_squashfs_layers: Sequence[str] = (),
    bootstrap_path: str,
) -> VanillaSpecBuilder:
    """Build a Vanilla operation spec to launch a Flink job.

    The command of every task is ``run_scripts/bootstrap.sh``; the job itself travels in the environment
    (:mod:`ytsaurus_flyt.job`) and its run script and ``config.yaml`` are rendered inside the job.
    ``cluster`` comes from :func:`resolve_flink_cluster`. A :class:`~ytsaurus_flyt.minicluster.MiniCluster` yields a
    single task whose script gets the generated ``config.yaml`` as its context configuration. An
    :class:`~ytsaurus_flyt.application.ApplicationCluster` yields a gang ``jobmanager`` task and a ``taskmanager``
    task; ``yt_client`` is then required: its proxy (or ``config.job_yt_proxy``) is what the TaskManagers query to
    discover the JobManager. ``unpack_squashfs_layers`` are the layers among ``file_paths`` that the jobs unpack
    in the sandbox, bottom layer first. ``bootstrap_path`` is the job command among ``file_paths``: the file
    next to the flyt layer.
    """
    service_name = config.service_name or _extract_service_name(job_command)
    is_application = isinstance(cluster, ApplicationCluster)

    environment: Dict[str, str] = {**DEFAULT_ENVIRONMENT}
    if is_application:
        if yt_client is None:
            raise ValueError("yt_client is required for the application cluster mode")
        proxy_url = proxy_url_from_client(yt_client)
        if proxy_url is None:
            raise ValueError(
                "Cannot determine the YT proxy URL from yt_client; application mode needs it for discovery"
            )
        yt_proxy = job_yt_proxy(yt_client, proxy_url, config.job_yt_proxy)
        if yt_proxy != proxy_url:
            logger.info("Jobs will reach YT through %s", yt_proxy)
        logger.info("Application cluster: %s", cluster.resources.summary())
        environment[FLYT_YT_PROXY_ENV] = yt_proxy
    else:
        # JVM flags go to config.yaml (env.java.*): FLINK_ENV_JAVA_OPTS would make the gateway ignore them.
        logger.info("MiniCluster job: %d cpu, %dm", cluster.cpu, cluster.memory // MIB)
        # the job puts the address of the Flink Web UI into the operation's description
        proxy_url = proxy_url_from_client(yt_client) if yt_client is not None else None
        if proxy_url is not None:
            environment[FLYT_YT_PROXY_ENV] = job_yt_proxy(yt_client, proxy_url, config.job_yt_proxy)
    environment.update(job_environment(job_command, config, service_name, cluster.flink_options))
    if unpack_squashfs_layers:
        environment[FLYT_SQUASHFS_LAYERS_ENV] = " ".join(posixpath.basename(p) for p in unpack_squashfs_layers)
    if operation_params.flink_plugin_paths:
        environment[FLYT_FLINK_PLUGINS_ENV] = " ".join(
            posixpath.basename(p) for p in operation_params.flink_plugin_paths
        )
    if config.runtime_python_version.strip():
        environment[FLYT_PYTHON_VERSION_ENV] = config.runtime_python_version.strip()
    environment.update(config.extra_environment)

    common_task_spec: Dict[str, Any] = {
        **DEFAULT_TASK_SPEC,
        "file_paths": operation_params.file_paths,
        "environment": environment,
    }
    command = f"bash {posixpath.basename(bootstrap_path)}"
    if operation_params.layer_paths:
        common_task_spec["layer_paths"] = operation_params.layer_paths

    if config.network_project:
        common_task_spec["network_project"] = config.network_project

    builder = VanillaSpecBuilder()
    if is_application:
        resources = cluster.resources
        _begin_task(
            builder,
            JOBMANAGER_TASK,
            command=command,
            job_count=1,
            cpu=resources.jobmanager_cpu,
            memory=resources.jobmanager_process_memory,
            # Any JobManager failure restarts the whole cluster with a new incarnation.
            task_spec={
                **common_task_spec,
                "environment": {**environment, FLYT_ROLE_ENV: JOBMANAGER_TASK},
                "gang_options": {},
            },
            layer_paths=operation_params.layer_paths,
        )
        _begin_task(
            builder,
            TASKMANAGER_TASK,
            command=command,
            job_count=resources.taskmanager_count,
            cpu=resources.taskmanager_size.cpu,
            memory=resources.taskmanager_size.memory,
            # Not a gang task: a lost TaskManager is restarted alone and Flink restarts the job.
            task_spec={**common_task_spec, "environment": {**environment, FLYT_ROLE_ENV: TASKMANAGER_TASK}},
            layer_paths=operation_params.layer_paths,
            disk_request=resources.taskmanager_size.disk_request,
        )
    else:
        _begin_task(
            builder,
            MINICLUSTER_TASK,
            command=command,
            job_count=1,
            cpu=cluster.cpu,
            memory=cluster.memory,
            task_spec=common_task_spec,
            layer_paths=operation_params.layer_paths,
            disk_request=cluster.disk_request,
        )

    # A job whose script ended with an error fails the operation at once; any other failure has the whole budget.
    # Needs enable_job_fails_tolerance in the controller agents' config: without it YT ignores the option.
    spec_dict: Dict[str, Any] = {
        "job_fails_tolerance": {
            "max_fails_per_known_exit_code": {str(SCRIPT_FAILED_EXIT_CODE): 1},
            "max_fails_unknown_exit_code": MAX_FAILED_JOB_COUNT_LIMIT,
        }
    }
    if title:
        spec_dict["title"] = title
    if operation_params.description:
        spec_dict["description"] = operation_params.description
    if operation_params.pool:
        builder.pool(operation_params.pool)
    if operation_params.max_failed_job_count is not None:
        builder.max_failed_job_count(operation_params.max_failed_job_count)
    if operation_params.acl is not None:
        builder.acl(operation_params.acl)

    builder.spec(spec_dict)

    builder.secure_vault(secure_vault)

    return builder
