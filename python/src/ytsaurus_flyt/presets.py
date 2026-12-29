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
)


@dataclass(frozen=True)
class ResourcePreset:
    worker_mib: int
    task_off_heap_mib: int

    def flink_config(self, mode: ClusterMode, *, extra_memory_mib: int = 0) -> Dict[str, str]:
        # YT charges tmpfs and other processes to the same container. Add their budget
        # to both process size and overhead so Flink keeps the same heap and direct memory.
        overhead = f"{320 + extra_memory_mib}m"
        options = {
            FLYT_CLUSTER_MODE_KEY: mode.value,
            FLYT_TM_CPU_KEY: "1",
            TM_PROCESS_SIZE_KEY: f"{self.worker_mib + extra_memory_mib}m",
            TM_TASK_OFF_HEAP_KEY: f"{self.task_off_heap_mib}m",
            "taskmanager.memory.jvm-overhead.min": overhead,
            "taskmanager.memory.jvm-overhead.max": overhead,
            "taskmanager.memory.jvm-metaspace.size": "192m",
            "taskmanager.memory.framework.heap.size": "64m",
            "taskmanager.memory.framework.off-heap.size": "64m",
            "taskmanager.memory.network.min": "32m",
            "taskmanager.memory.network.max": "32m",
            "taskmanager.memory.managed.size": "16m",
            "env.java.opts.all": "-XX:+UseSerialGC",
        }
        if mode is ClusterMode.APPLICATION:
            options.update(
                {
                    FLYT_JM_CPU_KEY: "1",
                    JM_PROCESS_SIZE_KEY: f"{896 + extra_memory_mib}m",
                    "jobmanager.memory.jvm-overhead.min": overhead,
                    "jobmanager.memory.jvm-overhead.max": overhead,
                    "jobmanager.memory.jvm-metaspace.size": "192m",
                    "jobmanager.memory.off-heap.size": "64m",
                }
            )
        return options


RESOURCE_PRESETS = {
    "eco-small": ResourcePreset(worker_mib=1024, task_off_heap_mib=96),
    "eco-medium": ResourcePreset(worker_mib=1280, task_off_heap_mib=160),
}
