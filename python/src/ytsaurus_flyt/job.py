"""Entry point of every flyt YT job: ``python -m ytsaurus_flyt.job``, started by ``run_scripts/bootstrap.sh``.

It writes the Flink ``config.yaml`` and the run script of the job's role, and replaces itself with the script. The job
comes from the environment, set by whatever built the operation, flyt or another launcher (docs/launcher-guide.md):

* ``FLYT_COMMAND``, ``FLYT_SERVICE_NAME``, ``FLYT_CLUSTER_MODE``, ``FLYT_SIDECAR_COMMAND``,
  ``FLYT_DISCOVERY_TIMEOUT`` and ``FLYT_FLINK_OPTIONS`` (JSON): :func:`job_environment`;
* ``FLYT_ROLE``: ``jobmanager`` or ``taskmanager`` in application mode, unset for the MiniCluster job;
* ``FLYT_FLINK_CONF``: optional JSON of Flink options that go over the job's own, e.g. those of one query.

Runs with the layer's packages only: no YTsaurus client.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Dict, Mapping

from ytsaurus_flyt.application import application_cluster
from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.flink_conf import (
    FlinkConfigError,
    flatten_flink_config,
    flink_config_warnings,
    render_flink_config_yaml,
)
from ytsaurus_flyt.minicluster import minicluster
from ytsaurus_flyt.run_script import FLINK_CONF_FILENAME, build_run_script

COMMAND_ENV = "FLYT_COMMAND"
SERVICE_NAME_ENV = "FLYT_SERVICE_NAME"
CLUSTER_MODE_ENV = "FLYT_CLUSTER_MODE"
SIDECAR_COMMAND_ENV = "FLYT_SIDECAR_COMMAND"
DISCOVERY_TIMEOUT_ENV = "FLYT_DISCOVERY_TIMEOUT"
FLINK_OPTIONS_ENV = "FLYT_FLINK_OPTIONS"
FLYT_ROLE_ENV = "FLYT_ROLE"
FLINK_CONF_ENV = "FLYT_FLINK_CONF"
RUN_SCRIPT_FILENAME = "flyt_job.sh"


def job_environment(
    job_command: str, config: FlytConfig, service_name: str, flink_options: Mapping[str, str]
) -> Dict[str, str]:
    """What a job needs to render its run script, as variables of its environment. ``flink_options`` are the user's."""
    return {
        COMMAND_ENV: job_command,
        SERVICE_NAME_ENV: service_name,
        CLUSTER_MODE_ENV: config.cluster_mode.value,
        SIDECAR_COMMAND_ENV: config.sidecar_command,
        DISCOVERY_TIMEOUT_ENV: str(config.discovery_timeout),
        FLINK_OPTIONS_ENV: json.dumps(dict(flink_options), sort_keys=True),
    }


def _config(environment: Mapping[str, str]) -> FlytConfig:
    return FlytConfig(
        cluster_mode=environment[CLUSTER_MODE_ENV],
        sidecar_command=environment[SIDECAR_COMMAND_ENV],
        discovery_timeout=int(environment[DISCOVERY_TIMEOUT_ENV]),
    )


def job_flink_config(environment: Mapping[str, str]) -> str:
    """The Flink ``config.yaml`` of the job that ``environment`` describes."""
    config = _config(environment)
    try:
        run_options = flatten_flink_config(json.loads(environment.get(FLINK_CONF_ENV) or "{}"))
    except (ValueError, AttributeError) as e:
        raise FlinkConfigError(f"{FLINK_CONF_ENV} is not a JSON object of Flink options: {e}") from e
    flink_options = {**json.loads(environment[FLINK_OPTIONS_ENV]), **run_options}
    if run_options:
        # Only for a run that adds options: the launcher has reported the warnings of the job's own.
        for warning in flink_config_warnings(config, flink_options):
            print(f"Flink configuration: {warning}", file=sys.stderr)
    cluster = application_cluster if config.is_application_cluster else minicluster
    props = dict(cluster(flink_options).flink_config)
    # Only the job knows its interpreter: a bundled CPython lives in the sandbox.
    python = environment.get("PYTHON_BIN") or sys.executable
    props.setdefault("python.client.executable", python)
    # python.executable travels to the TaskManagers with the job, and their sandboxes are other directories:
    # a CPython of the sandbox goes by its name, which PATH resolves in every job (bootstrap.sh).
    root = environment.get("ROOT_DIR")
    in_sandbox = bool(root) and python.startswith(root.rstrip("/") + "/")
    props.setdefault("python.executable", os.path.basename(python) if in_sandbox else python)
    return render_flink_config_yaml(props)


def job_script(environment: Mapping[str, str]) -> str:
    """The run script of the job that ``environment`` describes."""
    return build_run_script(
        environment[COMMAND_ENV],
        _config(environment),
        environment[SERVICE_NAME_ENV],
        role=environment.get(FLYT_ROLE_ENV) or None,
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
