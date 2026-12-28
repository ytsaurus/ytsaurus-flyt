"""Data models for ytsaurus-flyt Vanilla operations."""

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union

MIB = 1024 * 1024


def parse_memory(memory: Union[str, int]) -> int:
    """Parse a human-readable memory string (e.g. '4G', '512M') into bytes.

    Supported suffixes: G/GB, M/MB, K/KB, B (case-insensitive).
    If an integer is passed, it is returned as-is (assumed to be bytes).
    """
    if isinstance(memory, int):
        return memory
    units = {
        "gb": 1024 * 1024 * 1024,
        "mb": 1024 * 1024,
        "kb": 1024,
        "bb": 1,
        "b": 1,
    }
    match = re.match(r"(\d+)(.*)", memory)
    if match is None:
        raise ValueError(f"Cannot parse memory value: {memory!r}")
    value = int(match.group(1))
    unit = match.group(2).lower().strip()
    if len(unit) <= 1:
        unit = unit + "b"
    if unit not in units:
        raise ValueError(f"Unknown memory unit: {unit!r} in {memory!r}")
    return value * units[unit]


# Seconds of the units of Flink's TimeUtils.parseDuration; a bare number is milliseconds.
_DURATION_UNITS = {
    **dict.fromkeys(("d", "day", "days"), 86400.0),
    **dict.fromkeys(("h", "hour", "hours"), 3600.0),
    **dict.fromkeys(("min", "m", "minute", "minutes"), 60.0),
    **dict.fromkeys(("s", "sec", "secs", "second", "seconds"), 1.0),
    **dict.fromkeys(("", "ms", "milli", "millis", "millisecond", "milliseconds"), 1e-3),
    **dict.fromkeys(("µs", "micro", "micros", "microsecond", "microseconds"), 1e-6),
    **dict.fromkeys(("ns", "nano", "nanos", "nanosecond", "nanoseconds"), 1e-9),
}


def parse_duration(value: str) -> float:
    """Seconds of a Flink duration such as ``30 s`` or ``5 min``."""
    match = re.fullmatch(r"(\d+)\s*(\D*)", value.strip().lower())
    if match is None or match.group(2) not in _DURATION_UNITS:
        raise ValueError(f"{value!r} is not a duration such as '5 min' or '300 s'")
    return int(match.group(1)) * _DURATION_UNITS[match.group(2)]


# Application-mode JobManager defaults: its load barely depends on the job (dispatcher, REST, blob
# server, plan compilation). Its options are jobmanager.memory.process.size and flyt.jobmanager.cpu.cores.
DEFAULT_JOBMANAGER_CPU = 2
DEFAULT_JOBMANAGER_PROCESS_MEMORY = parse_memory("2560M")
# The YT container is process.size, so Flink's jvm-overhead holds the JVM's native memory and every process
# outside the JVM; measured ~360m on a TaskManager, ~240m on a JobManager.
JVM_OVERHEAD_MIN = parse_memory("512M")
# A TaskManager, or the MiniCluster job, the Flink configuration does not size.
DEFAULT_TASKMANAGER_CPU = 2
DEFAULT_TASKMANAGER_PROCESS_MEMORY = parse_memory("4G")


@dataclass
class OperationParams:
    """Parameters for a YT Vanilla operation."""

    pool: Optional[str] = None
    file_paths: List[str] = field(default_factory=list)
    layer_paths: List[str] = field(default_factory=list)
    flink_plugin_paths: List[str] = field(default_factory=list)
    """The JARs among ``file_paths`` that go to ``flink/plugins``, not to ``flink/lib``."""
    description: Optional[str] = None
    max_failed_job_count: Optional[int] = None
    acl: Optional[List[Dict[str, Any]]] = None
