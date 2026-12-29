# Low-memory profiles for stateless streams

For full-document writes, use these approximate input and output rates to choose a starting size. Each container has one CPU. With a single worker, parallelism defaults to 1.

| Preset | Typical input → output (MB/s) | MiniCluster or TaskManager | JVM heap | Task off-heap |
|---|---:|---:|---:|---:|
| `eco-small` | 0.1 → 0.12 | 1,024 MiB | 304 MiB | 96 MiB |
| `eco-medium` | 1 → 1.3 | 1,280 MiB | 496 MiB | 160 MiB |

Selective filters can handle more input at the same size. If the source retains records and some lag is acceptable, size for sustained load and check that the job catches up within your latency budget. Monitor lag, checkpoint completion, GC pauses and container memory through a burst and recovery.

## Allow for sandbox memory

With mounted layers, Flyt uses [tmpfs for the working directory](../src/ytsaurus_flyt/spec.py). YT charges it to the container. Check `user_job/tmpfs_max_usage` and `user_job/max_memory_including_tmpfs` across restarts. Use `--extra-memory-mib` with either preset for the additional memory consumed by files and other processes.

```bash
flyt profile add packaged --proxy "$YT_PROXY" --preset eco-small --extra-memory-mib 1536
flyt profile show packaged
flyt --profile packaged validate
```

This example adds 1,536 MiB to the container size and both JVM overhead bounds, keeping the heap and direct memory unchanged. The MiniCluster gets 2,560 MiB. The default extra budget is zero.

With `--mode application`, Flyt adds an 896 MiB JobManager. The extra budget applies to **each** TaskManager and the JobManager. The preset writes editable `flink_config` values once. Changing mode at run time leaves the saved sizes unchanged.

## Measurements

Local PyFlink 1.20.1 MiniCluster runs used synthetic JSON, a Java conversion function and dynamic YT tables. Rates divide total input JSON bytes and final YT `data_weight` by active runtime (1 MB = 1,000,000 bytes). These runs used JVM limits and CPU affinity without a large sandbox or YT container memory enforcement.

- `eco-small` wrote every document from two 100 event/s sources at 0.102 → 0.112 MB/s for 135 seconds. A filter keeping one in 768 events reached 3.85 → 0.006 MB/s with file-backed checkpoints.
- `eco-medium` converted JSON to YSON in two streams at 1.23 → 1.29 MB/s for five minutes. A 135-second run reached 3.06 → 3.21 MB/s with 6.1% of runtime spent in GC.

The original RAM-limited Nexmark Session runs measured serialized payloads at parallelism 4. Q2 filtered 3.85 → 0.005 MB/s and Q1 converted prices at 2.40 → 1.33 MB/s.

Both presets use Serial GC, 16 MiB managed memory and 32 MiB network memory. Check [inherited JVM flags](flink-configuration.md#sources) and size Python UDF workers and [uncommitted queue writes](../../flink-connector-ytsaurus/README.md#delivery-and-buffering) separately.
