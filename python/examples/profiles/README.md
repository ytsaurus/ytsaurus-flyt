# Low-memory profiles for stateless streams

Choose a size by the usual input and output rates for the whole pipeline. These starting points assume full-document writes. A selective filter can handle more input at the same size.

| Profile | Input → output (MB/s) | Memory per worker | MiniCluster YAML | Application YAML |
|---|---:|---:|---|---|
| `eco-small` | 0.1 → 0.12 | 1,024 MiB | [eco-small.yaml](minicluster/eco-small.yaml) | [eco-small.yaml](application/eco-small.yaml) |
| `eco-medium` | 1 → 1.3 | 1,280 MiB | [eco-medium.yaml](minicluster/eco-medium.yaml) | [eco-medium.yaml](application/eco-medium.yaml) |

MiniCluster runs in one YT job with one CPU. Application mode uses one CPU per TaskManager and adds a separate JobManager with one CPU and 896 MiB. Choose the file for your mode so the JobManager gets the intended settings.

## Import a profile

From the repository's `python/` directory, set `YT_PROXY` and `YT_POOL` for your cluster. The files contain only `flink_config`. They rely on the [cluster environment](../../README.md#cluster-environment) for runtime layers, versions and JARs. If your existing profile supplies those, merge the example's `flink_config` into a copy of that profile before importing it.

```bash
flyt profile import examples/profiles/minicluster/eco-small.yaml --as events --proxy "$YT_PROXY" --pool "$YT_POOL"
flyt profile show events
flyt --profile events validate
```

Use a new name for each import. Check [inherited Flink options](../../docs/flink-configuration.md#sources), especially JVM flags. The files set `env.java.opts.all` to `-XX:+UseSerialGC` and reserve 16 MiB for managed memory. Size Python UDF workers separately.

## Account for sandbox memory

With mounted layers, YT charges the working directory in tmpfs to the container. Check `user_job/tmpfs_max_usage` and `user_job/max_memory_including_tmpfs` across restarts. Add the memory needed for files and extra processes to both the process size and the JVM overhead bounds to keep the heap and direct memory unchanged.

For example, to allow an extra 1,536 MiB for the `eco-small` MiniCluster, run your pipeline with these overrides or edit the same three keys in the YAML before import.

```bash
flyt --profile events run -D taskmanager.memory.process.size=2560m \
  -D taskmanager.memory.jvm-overhead.min=1856m \
  -D taskmanager.memory.jvm-overhead.max=1856m pipeline.py
```

In application mode, budget for each affected container separately. Use the corresponding `jobmanager.memory.*` keys for the JobManager.

## How to check the fit

If the source retains events, temporary lag during bursts can be acceptable. Verify that the job catches up within your latency budget and that checkpoints complete while it does so.

Local PyFlink 1.20.1 MiniCluster runs used synthetic JSON, a Java conversion function and dynamic YT tables. Rates divide input JSON bytes and final YT `data_weight` by active runtime (1 MB = 1,000,000 bytes). The runs used CPU affinity and JVM limits without a large sandbox or YT container memory enforcement.

- `eco-small` wrote every document from two sources at 100 events/s each, measuring 0.102 → 0.112 MB/s for 135 seconds. A filter keeping one in 768 events reached 3.85 → 0.006 MB/s.
- `eco-medium` converted JSON to YSON in two streams at 1.23 → 1.29 MB/s for five minutes. A 135-second run reached 3.06 → 3.21 MB/s with 6.1% of runtime spent in GC.

For comparison, RAM-limited Nexmark Session runs measured serialized payloads at parallelism 4. Q2 filtered 3.85 → 0.005 MB/s and Q1 converted prices at 2.40 → 1.33 MB/s.
