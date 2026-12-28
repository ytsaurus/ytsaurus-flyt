"""The run script of a flyt YT job: bash assembled from ``run_scripts/`` for a role.

Rendered inside the job by :mod:`ytsaurus_flyt.job`, so this module needs the layer's packages only: no
YTsaurus client.
"""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.flink_conf import FLINK_REST_PORT, registration_timeout, restore_arguments
from ytsaurus_flyt.run_scripts.user_script import SCRIPT_FAILED_EXIT_CODE

# Application-mode roles; they are the Vanilla task names as well.
JOBMANAGER_TASK = "jobmanager"
TASKMANAGER_TASK = "taskmanager"

# The config.yaml the job writes into its sandbox for the run script to install.
FLINK_CONF_FILENAME = "flyt_config.yaml"

_RUN_SCRIPTS_DIR = Path(__file__).parent / "run_scripts"


def bootstrap_script() -> str:
    """The command of every flyt YT job (``run_scripts/bootstrap.sh``): the same text for every job."""
    return (_RUN_SCRIPTS_DIR / "bootstrap.sh").read_text(encoding="utf-8")


def _split_job_command_tokens_posix(job_command: str) -> list[str]:
    """POSIX shell tokenization for job command strings (exec runs on Linux)."""
    s = (job_command or "").strip()
    if not s:
        return []
    return shlex.split(s, posix=True)


def _job_args_for_shell(job_command: str) -> str:
    """Shell word list for ``set --`` (shlex-split + quote each token)."""
    return " ".join(shlex.quote(p) for p in _split_job_command_tokens_posix(job_command))


def _script_fragments(*, role: Optional[str]) -> List[str]:
    """Ordered run-script fragments for a MiniCluster job or an application-mode role."""
    ordered = ["common/00_set_essentials.sh", "common/02_prepare_flink_home.sh"]
    if role is not None:
        ordered.append("application/00_prepare_cluster_bins.sh")
    ordered += [
        "common/03_prepare_libs.sh",
        "common/04_prepare_service.sh",
        "common/05_prepare_job_env.sh",
        "common/06_install_flink_conf.sh",
    ]
    if role is None:
        ordered += ["minicluster/00_taskmanager_memory.sh", "minicluster/run.sh"]
    elif role == JOBMANAGER_TASK:
        ordered += ["application/01_cluster_common.sh", "application/02_start_sidecar.sh", "application/jobmanager.sh"]
    elif role == TASKMANAGER_TASK:
        ordered += ["application/01_cluster_common.sh", "application/02_start_sidecar.sh", "application/taskmanager.sh"]
    else:
        raise ValueError(f"Unknown application-mode role: {role!r}")
    return ordered


def build_run_script(
    job_command: str,
    config: FlytConfig,
    service_name: str,
    *,
    role: Optional[str] = None,
    flink_options: Optional[Mapping[str, str]] = None,
) -> str:
    result_script = ["#!/bin/bash", "set -e"]
    # Values are substituted into the templates, not re-formatted, so braces in them are safe.
    fmt: Dict[str, Any] = {
        "job_args": _job_args_for_shell(job_command),
        "service_name": service_name,
        "rest_port": FLINK_REST_PORT,
        "flink_conf_filename": FLINK_CONF_FILENAME,
    }
    if role is not None:
        fmt.update(
            {
                "sidecar_command": shlex.quote(config.sidecar_command) if config.sidecar_command else "''",
                "discovery_timeout": registration_timeout(flink_options or {}),
                "restore_args": shlex.join(restore_arguments(flink_options or {})),
                "script_failed_exit_code": SCRIPT_FAILED_EXIT_CODE,
            }
        )

    for name in _script_fragments(role=role):
        script_path = _RUN_SCRIPTS_DIR / name
        result_script.append(f"echo 'Running {name}...' 1>&2")
        with open(script_path, encoding="utf-8") as script_file:
            result_script.append(script_file.read().format(**fmt))

    return "\n".join(result_script)
