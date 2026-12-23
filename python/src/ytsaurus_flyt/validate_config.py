"""Pre-flight validation for flyt validate (no job submission)."""

from __future__ import annotations

import shutil
from typing import Dict, List, Optional, Tuple

from yt.wrapper import YtClient

from ytsaurus_flyt.application import ApplicationCluster
from ytsaurus_flyt.config import (
    LAYER_CONFIG_BASE_DIR_MSG,
    LAYER_CONFIG_FLINK_VERSION_MSG,
    LAYER_CONFIG_FLYT_DIR_MSG,
    LAYER_CONFIG_RUNTIME_VERSION_MSG,
    FlytConfig,
)
from ytsaurus_flyt.container_runtime import get_container_runtime_command
from ytsaurus_flyt.flink_conf import (
    FLYT_CLUSTER_MODE_KEY,
    REGISTRATION_TIMEOUT_KEY,
    cluster_mode,
    flink_config_warnings,
    registration_timeout,
    user_flink_config,
)
from ytsaurus_flyt.layer_builder import (
    base_layer_path,
    flyt_bootstrap_path,
    flyt_is_under_development,
    flyt_layer_path,
    user_deps_layer_is_current,
)
from ytsaurus_flyt.models import MIB
from ytsaurus_flyt.spec import flink_cluster


def _check_mksquashfs() -> Tuple[bool, str]:
    if shutil.which("mksquashfs"):
        return True, "mksquashfs found"
    return False, "mksquashfs not found; the layer is packed in a container"


def _check_unzip() -> Tuple[bool, str]:
    if shutil.which("unzip"):
        return True, "unzip found"
    return False, "unzip not found (needed to unpack service wheel in sandbox)"


def _check_container_runtime() -> Tuple[bool, str]:
    try:
        get_container_runtime_command()
        return True, "docker or podman found"
    except RuntimeError as e:
        return False, str(e)


# ok None: a warning, which does not fail validation.
_Row = Tuple[str, Optional[bool], str]


def _flink_config_rows(
    config: FlytConfig, yt_client: Optional[YtClient]
) -> Tuple[List[_Row], Optional[Dict[str, str]]]:
    """The user's Flink options as ``flyt run`` reads them, with their warnings (both modes)."""
    try:
        user = user_flink_config(config, yt_client)
        warnings = flink_config_warnings(user)
    except ValueError as e:
        return [("flink config.yaml", False, str(e))], None
    source = config.base_flink_conf_path or "no file"
    rows: List[_Row] = [("flink config.yaml", True, f"{source}, {len(user)} user option(s)")]
    rows.extend(("flink config.yaml", None, warning) for warning in warnings)
    return rows, user


def _cluster_rows(config: FlytConfig, user: Dict[str, str]) -> List[_Row]:
    """The cluster exactly as ``flyt run`` resolves it (:func:`~ytsaurus_flyt.spec.flink_cluster`)."""
    try:
        mode = cluster_mode(user).value
        cluster = flink_cluster(user)
        timeout = registration_timeout(user)
    except ValueError as e:
        return [(FLYT_CLUSTER_MODE_KEY, False, str(e))]
    if isinstance(cluster, ApplicationCluster):
        return [
            (FLYT_CLUSTER_MODE_KEY, True, f"{mode}: {cluster.resources.summary()}"),
            (
                REGISTRATION_TIMEOUT_KEY,
                True,
                f"{timeout}s for TaskManagers to find the JobManager",
            ),
        ]
    return [(FLYT_CLUSTER_MODE_KEY, True, f"{mode}: one TaskManager ({cluster.cpu} cpu, {cluster.memory // MIB}m)")]


def validate_flyt_config(
    config: FlytConfig,
    *,
    proxy: Optional[str] = None,
    yt_client: Optional[YtClient] = None,
) -> List[_Row]:
    """Return list of (name, ok, message); ok None is a warning. ``yt_client`` reads a Cypress
    ``base_flink_conf_path``."""
    rows: List[_Row] = []

    flink_rows, user = _flink_config_rows(config, yt_client)
    if user is not None:
        rows.extend(_cluster_rows(config, user))
    rows.extend(flink_rows)

    base_rows: List[_Row] = []
    flyt_dir = config.squashfs_layer_dirs.get("flyt", "")
    flyt_dir_row: _Row = ("squashfs_layer_dirs.flyt", bool(flyt_dir), flyt_dir or LAYER_CONFIG_FLYT_DIR_MSG)
    if config.pre_built_layer_paths:
        rows.append(("base layer", True, f"pre-built, mounted by YT: {config.pre_built_layer_paths}"))
        rows.append(flyt_dir_row)
    else:
        base_dir = config.squashfs_layer_dirs.get("base", "")
        flink_version = (config.flink_version or "").strip()
        rv = (config.runtime_python_version or "").strip()
        base_rows = [
            ("squashfs_layer_dirs.base", bool(base_dir), base_dir or LAYER_CONFIG_BASE_DIR_MSG),
            flyt_dir_row,
            ("flink_version", bool(flink_version), flink_version or LAYER_CONFIG_FLINK_VERSION_MSG),
            ("runtime_python_version", bool(rv), rv or LAYER_CONFIG_RUNTIME_VERSION_MSG),
        ]
        rows.extend(base_rows)
    # `flyt build-layer` needs these, `flyt run` of a released flyt does not: a warning when missing.
    packers = (("Container runtime", _check_container_runtime()), ("mksquashfs", _check_mksquashfs()))
    for name, (ok, msg) in packers:
        rows.append((name, True if ok else None, msg))
    if flyt_is_under_development() and not any(ok for _, (ok, _) in packers):
        rows.append(
            (
                "flyt layer",
                False,
                "a flyt under development packs its layer on every run: no mksquashfs, docker or podman",
            )
        )
    ok_uz, msg_uz = _check_unzip()
    rows.append(("unzip", ok_uz, msg_uz))

    if proxy and yt_client is not None:
        try:
            _ = yt_client.exists("//home")
            rows.append(("YT connectivity", True, f"proxy {proxy} reachable"))
            if not config.pre_built_layer_paths and all(row[1] for row in base_rows):
                path = base_layer_path(config)
                on_cluster = bool(yt_client.exists(path))
                rows.append(
                    ("base layer", on_cluster, path if on_cluster else f"{path} is missing: flyt build-layer base")
                )
            for path in config.pre_built_layer_paths:
                if not yt_client.exists(path):
                    rows.append(("base layer", False, f"{path} of pre_built_layer_paths is missing"))
            if config.squashfs_layer_dirs.get("flyt"):
                path = flyt_layer_path(config)
                if flyt_is_under_development():
                    rows.append(
                        ("flyt layer", True, "packed from the working copy for every run (flyt under development)")
                    )
                else:
                    # the job command lies next to the layer and a run needs both
                    missing = [p for p in (path, flyt_bootstrap_path(config)) if not yt_client.exists(p)]
                    rows.append(
                        (
                            "flyt layer",
                            not missing,
                            f"{missing[0]} is missing: flyt build-layer flyt" if missing else path,
                        )
                    )
            if config.user_deps and (config.pre_built_layer_paths or all(row[1] for row in base_rows)):
                path = config.user_deps["layer_path"]
                current = user_deps_layer_is_current(yt_client, config)
                stale = f"{path} is missing or built from other packages: flyt build-layer user_deps"
                rows.append(("user_deps layer", current, path if current else stale))
        except Exception as e:
            rows.append(("YT connectivity", False, str(e)))

    return rows
