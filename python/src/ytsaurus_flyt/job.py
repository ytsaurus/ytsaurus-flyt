"""Entry point of every flyt YT job: ``python -m ytsaurus_flyt.job``, started by ``run_scripts/bootstrap.sh``.

It writes the Flink ``config.yaml`` and the run script of the job's role, and replaces itself with the script. The job
comes from the environment, set by whatever built the operation, flyt or another launcher (docs/launcher-guide.md):

* ``FLYT_COMMAND``, ``FLYT_SERVICE_NAME``, ``FLYT_SIDECAR_COMMAND``
  and ``FLYT_FLINK_OPTIONS`` (JSON, with the cluster mode among them): :func:`job_environment`;
* ``FLYT_ROLE``: ``jobmanager`` or ``taskmanager`` in application mode, unset for the MiniCluster job.

Runs with the layer's packages only: no YTsaurus client.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Dict, Mapping

from ytsaurus_flyt.application import application_cluster
from ytsaurus_flyt.config import ClusterMode, FlytConfig
from ytsaurus_flyt.flink_conf import (
    FLYT_TM_DISK_SIZE_KEY,
    HA_CLUSTER_ID_KEY,
    FlinkConfigError,
    cluster_mode,
    flink_config_warnings,
    high_availability_enabled,
    render_flink_config_yaml,
)
from ytsaurus_flyt.minicluster import minicluster
from ytsaurus_flyt.run_script import FLINK_CONF_FILENAME, JOBMANAGER_TASK, build_run_script

COMMAND_ENV = "FLYT_COMMAND"
SERVICE_NAME_ENV = "FLYT_SERVICE_NAME"
SIDECAR_COMMAND_ENV = "FLYT_SIDECAR_COMMAND"
FLINK_OPTIONS_ENV = "FLYT_FLINK_OPTIONS"
FLYT_ROLE_ENV = "FLYT_ROLE"
RUN_SCRIPT_FILENAME = "flyt_job.sh"


def job_environment(
    job_command: str, config: FlytConfig, service_name: str, flink_options: Mapping[str, str]
) -> Dict[str, str]:
    """What a job needs to render its run script, as variables of its environment. ``flink_options`` are the user's."""
    return {
        COMMAND_ENV: job_command,
        SERVICE_NAME_ENV: service_name,
        SIDECAR_COMMAND_ENV: config.sidecar_command,
        FLINK_OPTIONS_ENV: json.dumps(dict(flink_options), sort_keys=True),
    }


def _config(environment: Mapping[str, str]) -> FlytConfig:
    return FlytConfig(sidecar_command=environment[SIDECAR_COMMAND_ENV])


def job_flink_config(environment: Mapping[str, str]) -> str:
    """The Flink ``config.yaml`` of the job that ``environment`` describes."""
    flink_options = json.loads(environment[FLINK_OPTIONS_ENV])
    # A launcher without flyt reports no warnings, so the job always does.
    for warning in flink_config_warnings(flink_options):
        print(f"Flink configuration: {warning}", file=sys.stderr)
    cluster = application_cluster if cluster_mode(flink_options) is ClusterMode.APPLICATION else minicluster
    props = dict(cluster(flink_options).flink_config)
    # Only the job knows its interpreter: a bundled CPython lives in the sandbox.
    python = environment.get("PYTHON_BIN") or sys.executable
    props.setdefault("python.client.executable", python)
    # python.executable travels to the TaskManagers with the job, and their sandboxes are other directories:
    # a CPython of the sandbox goes by its name, which PATH resolves in every job (bootstrap.sh).
    root = environment.get("ROOT_DIR")
    in_sandbox = bool(root) and python.startswith(root.rstrip("/") + "/")
    props.setdefault("python.executable", os.path.basename(python) if in_sandbox else python)
    if high_availability_enabled(flink_options) and environment.get("YT_OPERATION_ID"):
        # Flink derives the job id from it: the same for every incarnation, another one for the next operation.
        props.setdefault(HA_CLUSTER_ID_KEY, environment["YT_OPERATION_ID"])
    if flink_options.get(FLYT_TM_DISK_SIZE_KEY) and environment.get(FLYT_ROLE_ENV) != JOBMANAGER_TASK and root:
        props.setdefault("io.tmp.dirs", os.path.join(root, "tmp"))
    return render_flink_config_yaml(props)


def job_script(environment: Mapping[str, str]) -> str:
    """The run script of the job that ``environment`` describes."""
    return build_run_script(
        environment[COMMAND_ENV],
        _config(environment),
        environment[SERVICE_NAME_ENV],
        role=environment.get(FLYT_ROLE_ENV) or None,
        flink_options=json.loads(environment[FLINK_OPTIONS_ENV]),
    )


def main() -> None:
    try:
        files = {FLINK_CONF_FILENAME: job_flink_config(os.environ), RUN_SCRIPT_FILENAME: job_script(os.environ)}
    except FlinkConfigError as e:
        raise SystemExit(f"Flink configuration: {e}") from e
    for name, text in files.items():
        with open(os.path.join(os.environ["ROOT_DIR"], name), "w", encoding="utf-8") as f:
            f.write(text)
    os.execv("/bin/bash", ["bash", os.path.join(os.environ["ROOT_DIR"], RUN_SCRIPT_FILENAME)])


if __name__ == "__main__":
    main()
