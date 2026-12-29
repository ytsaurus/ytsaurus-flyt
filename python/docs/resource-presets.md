# Low-memory profiles for stateless streams

Choose by the work done per row, the output rate and the memory charged to the YT job. Each preset uses one CPU per container and defaults to parallelism 1 with one worker.

| Preset | Example workload | In → out (MB/s) | MiniCluster or TaskManager | Application JobManager |
|---|---|---:|---:|---:|
| `eco-filter` | Keep one in 768 JSON events | 3.85 → 0.006 | 1,024 MiB | 896 MiB |
| `eco-filter` | Write every document from two sources at 100 events/s each | 0.102 → 0.112 | 1,024 MiB | 896 MiB |
| `eco-transform` | Convert full JSON documents to YSON in two streams of 1,500 events/s each | 3.06 → 3.21 | 1,280 MiB | 896 MiB |
| `eco-transform-tmpfs` | Same JVM as `eco-transform`, plus 1,536 MiB for sandbox files and extra processes | 0.102 → 0.112 | 2,816 MiB | 2,432 MiB |

These are measured examples. Local PyFlink 1.20.1 MiniCluster runs used synthetic input, a Java conversion function and dynamic YT tables for 135 seconds with a checkpoint at two minutes. Rates sum all streams and divide JSON bytes and final YT `data_weight` by active runtime (1 MB = 1,000,000 bytes). Peak process RSS ranged from 602 to 927 MiB. The filter used file-backed checkpoints for the generator. At 3.06 MB/s, GC took 6.1% of the run. The runs used JVM limits and CPU affinity, with no YT container memory enforcement or large sandbox.

The original RAM-limited Nexmark Session runs measured serialized payloads at parallelism 4. Q2 filtered 3.85 → 0.005 MB/s and Q1 converted prices at 2.40 → 1.33 MB/s. Replay your peak traffic with your own source, message sizes and checkpoint storage before deployment.

## Create and adjust a profile

```bash
flyt profile add errors --proxy "$YT_PROXY" --preset eco-filter
flyt profile add orders --proxy "$YT_PROXY" --preset eco-transform --mode application
flyt profile show orders
flyt --profile orders validate
```

The preset writes editable `flink_config` values once. Application mode adds a separate JobManager. Changing mode at run time leaves the saved sizes unchanged.

- **Account for the sandbox.** With mounted layers, Flyt uses [tmpfs for the working directory](../src/ytsaurus_flyt/spec.py). YT charges it to the container. Check `user_job/tmpfs_max_usage` and `user_job/max_memory_including_tmpfs` across restarts. If files and additional processes need 1,536 MiB, add that amount to both `memory.process.size` and `memory.jvm-overhead.min` / `.max` for each affected role. For `eco-filter` this gives a 2,560 MiB worker with 1,856 MiB overhead. `eco-transform-tmpfs` applies this adjustment to `eco-transform`.
- **Check the workload.** The presets use Serial GC, 16 MiB managed memory and 32 MiB network memory. Check [inherited JVM flags](flink-configuration.md#sources), GC pauses, lag and completed checkpoints. Size Python UDF workers and [uncommitted queue writes](../../flink-connector-ytsaurus/README.md#delivery-and-buffering) separately.
