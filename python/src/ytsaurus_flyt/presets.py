"""Starting sizes for stateless streaming jobs. See docs/resource-presets.md."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict

from ytsaurus_flyt.config import ClusterMode
from ytsaurus_flyt.flink_conf import (
    FLYT_CLUSTER_MODE_KEY,
    FLYT_JM_CPU_KEY,
    FLYT_TM_CPU_KEY,
    JM_PROCESS_SIZE_KEY,
    TM_PROCESS_SIZE_KEY,
    TM_TASK_OFF_HEAP_KEY,
    mebibytes,
)
from ytsaurus_flyt.models import JVM_OVERHEAD_MIN


@dataclass(frozen=True)
class ResourcePreset:
    cpu: int
    process: str
    task_off_heap: str

    def flink_config(self, mode: ClusterMode) -> Dict[str, str]:
        # Explicit managed and network sizes disable flyt's memory defaults. Keep room for
        # connector buffers and for the Python driver and native allocations outside the heap.
        options = {
            FLYT_CLUSTER_MODE_KEY: mode.value,
            FLYT_TM_CPU_KEY: str(self.cpu),
            TM_PROCESS_SIZE_KEY: self.process,
            TM_TASK_OFF_HEAP_KEY: self.task_off_heap,
            "taskmanager.memory.jvm-overhead.min": mebibytes(JVM_OVERHEAD_MIN),
            "taskmanager.memory.network.min": "64m",
            "taskmanager.memory.network.max": "64m",
            "taskmanager.memory.managed.size": "16m",
            "env.java.opts.all": "-XX:+UseSerialGC",
        }
        if mode is ClusterMode.APPLICATION:
            options[FLYT_JM_CPU_KEY] = "1"
            options[JM_PROCESS_SIZE_KEY] = "1280m"
        return options


RESOURCE_PRESETS = {
    "eco-filter": ResourcePreset(cpu=1, process="1536m", task_off_heap="128m"),
    "eco-transform": ResourcePreset(cpu=2, process="2048m", task_off_heap="256m"),
}
