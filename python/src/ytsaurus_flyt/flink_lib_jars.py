"""Resolve JARs from Cypress for Flink ``lib/`` and ``plugins/`` (delivered as Vanilla ``file_paths``)."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import List, Optional, Set

from yt.wrapper import YtClient

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.jar_utils import JarInfoExtractionError, extract_jar_info

logger = logging.getLogger(__name__)

_JAR_EXT = ".jar"


@dataclass(frozen=True)
class FlinkLibJarsResolveResult:
    yt_paths: List[str]
    plugin_yt_paths: List[str] = field(default_factory=list)


def _normalized_jar_basename(item: str) -> str:
    s = (item or "").strip()
    if s.lower().endswith(_JAR_EXT):
        s = s[: -len(_JAR_EXT)]
    return s


def resolve_flink_lib_jars(
    yt_client: YtClient,
    config: FlytConfig,
    extra_basenames: Optional[List[str]] = None,
) -> FlinkLibJarsResolveResult:
    """Latest JAR per basename under ``jar_scan_folder``: ``runtime_jar_basenames`` plus ``extra_basenames``,
    and ``flink_plugin_basenames`` as ``plugin_yt_paths``."""
    empty = FlinkLibJarsResolveResult([])

    jar_scan_folder = (config.jar_scan_folder or "").strip().rstrip("/")
    if not jar_scan_folder:
        logger.warning("jar_scan_folder is not configured, skipping Flink lib JAR resolution")
        return empty

    basenames_to_resolve: Set[str] = {
        _normalized_jar_basename(item) for item in [*config.runtime_jar_basenames, *(extra_basenames or [])]
    }
    plugin_basenames: Set[str] = {_normalized_jar_basename(item) for item in config.flink_plugin_basenames}
    basenames_to_resolve |= plugin_basenames
    basenames_to_resolve.discard("")

    if not basenames_to_resolve:
        logger.info("No Flink lib JAR basenames to resolve")
        return empty

    logger.info("Resolving Flink lib JARs: %s", sorted(basenames_to_resolve))

    resolved_paths = []
    plugin_paths = []
    all_jars_in_folder = list(yt_client.list(jar_scan_folder))

    for basename in basenames_to_resolve:
        matches = []
        for jar_name in all_jars_in_folder:
            try:
                info = extract_jar_info(jar_name)
                if info.basename == basename:
                    matches.append((info.version, jar_name))
            except (ValueError, JarInfoExtractionError):
                pass

        if not matches:
            logger.warning(
                "Could not find JAR for basename %s in %s",
                basename,
                jar_scan_folder,
            )
            continue

        matches.sort(key=lambda x: x[0], reverse=True)
        latest_jar_name = matches[0][1]
        latest_jar_name = str(latest_jar_name).strip()
        if latest_jar_name.startswith("//"):
            resolved_path = latest_jar_name
        else:
            resolved_path = f"{jar_scan_folder}/{latest_jar_name}"
        logger.debug("Resolved %s to %s", basename, resolved_path)
        (plugin_paths if basename in plugin_basenames else resolved_paths).append(resolved_path)

    return FlinkLibJarsResolveResult(resolved_paths, plugin_paths)
