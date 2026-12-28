"""The size of one TaskManager, which is also the MiniCluster job: ``flyt.taskmanager.cpu.cores`` and
``taskmanager.memory.process.size``, flyt's defaults unless set."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional

from ytsaurus_flyt.flink_conf import (
    FLYT_TM_CPU_KEY,
    FLYT_TM_DISK_ACCOUNT_KEY,
    FLYT_TM_DISK_MEDIUM_KEY,
    FLYT_TM_DISK_SIZE_KEY,
    TASK_SLOTS_KEY,
    TM_MEMORY_DEFAULT_KEYS,
    TM_MEMORY_PREFIX,
    TM_PROCESS_SIZE_KEY,
    FlinkConfigError,
    int_option,
    memory_option,
    process_memory_option,
)
from ytsaurus_flyt.models import DEFAULT_TASKMANAGER_CPU, DEFAULT_TASKMANAGER_PROCESS_MEMORY


@dataclass(frozen=True)
class WorkerSize:
    """A TaskManager, or the MiniCluster job: its cpu, ``taskmanager.memory.process.size``, its YT container, and
    the YT ``disk_request`` of its sandbox."""

    cpu: int
    memory: int
    disk_request: Optional[Dict[str, Any]] = None


def taskmanager_cpu_is_set(user: Mapping[str, str]) -> bool:
    """Whether the user sized the TaskManager's cpu. Without any size of theirs ``parallelism.default`` is 1:
    a higher one reorders the rows of a query between its parallel tasks, which has to be a choice."""
    return FLYT_TM_CPU_KEY in user or TASK_SLOTS_KEY in user


def taskmanager_disk_request(user: Mapping[str, str]) -> Optional[Dict[str, Any]]:
    """The ``disk_request`` of ``flyt.taskmanager.disk.*``; None without a size."""
    optional = {"medium_name": FLYT_TM_DISK_MEDIUM_KEY, "account": FLYT_TM_DISK_ACCOUNT_KEY}
    request = {field: user[key].strip() for field, key in optional.items() if (user.get(key) or "").strip()}
    if not (user.get(FLYT_TM_DISK_SIZE_KEY) or "").strip():
        if request:
            raise FlinkConfigError(f"{', '.join(optional[f] for f in request)} needs {FLYT_TM_DISK_SIZE_KEY}")
        return None
    return {"disk_space": memory_option(user, FLYT_TM_DISK_SIZE_KEY), **request}


def resolve_taskmanager_size(user: Mapping[str, str]) -> WorkerSize:
    """The cpu defaults to the task slots when they are set."""
    return WorkerSize(
        cpu=int_option(user, FLYT_TM_CPU_KEY) or int_option(user, TASK_SLOTS_KEY) or DEFAULT_TASKMANAGER_CPU,
        memory=process_memory_option(
            user, TM_PROCESS_SIZE_KEY, TM_MEMORY_PREFIX, TM_MEMORY_DEFAULT_KEYS, DEFAULT_TASKMANAGER_PROCESS_MEMORY
        ),
        disk_request=taskmanager_disk_request(user),
    )
