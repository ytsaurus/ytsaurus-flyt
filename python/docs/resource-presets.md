# Low-memory profiles for stateless streams

Choose a starting profile by comparing both input and output with these Nexmark examples. A selective filter can read more data than a conversion while writing only a fraction of the output.

| Preset | Example | Input MB/s | Output MB/s | CPU | Container | Task off-heap |
|---|---|---:|---:|---:|---:|---:|
| `eco-filter` | Q2, keep selected bids | 3.85 | 0.005 | 1 | 1,536 MiB | 128 MiB |
| `eco-transform` | Q1, convert the price of every bid | 2.40 | 1.33 | 2 | 2,048 MiB | 256 MiB |

Rates are **whole-stream examples** from three Flink 1.20.1 Session runs per query at default parallelism 4. We divided the serialized input and output payload bytes by 240 seconds of input after warm-up (1 MB = 1,000,000 bytes). Flyt capacity depends on the connectors, message size and parallelism. Replay peak traffic to check lag, backpressure and memory before deployment.

Resources apply to one MiniCluster or each TaskManager. In application mode add one JobManager with 1 CPU and 1,280 MiB. Both presets keep the benchmark's Serial GC and 16 MiB managed memory budget. They reserve 64 MiB for network buffers and [512 MiB of overhead](flink-configuration.md#resources) for native memory and other processes such as the Python driver.

## Create a profile

With a [cluster environment](../README.md#cluster-environment) and `YT_PROXY` configured, choose a preset when creating the profile.

```bash
flyt profile add errors --proxy "$YT_PROXY" --preset eco-filter
flyt profile add orders --proxy "$YT_PROXY" --preset eco-transform --mode application
flyt profile show orders
flyt --profile orders validate
```

The preset writes editable `flink_config` options once. It selects `minicluster` unless you pass `--mode application` at creation. Switching mode at run time leaves the saved sizes unchanged. A MiniCluster profile has no JobManager sizing.

- With one worker, default parallelism is 1 for `eco-filter` and 2 for `eco-transform`. Parallel tasks can change sink ordering.
- Check inherited [Flink options](flink-configuration.md#sources). The profile replaces `env.java.opts.all` with `-XX:+UseSerialGC`. Preserve any required JVM flags and avoid conflicting collectors.
- The [queue sink](../../flink-connector-ytsaurus/README.md#delivery-and-buffering) retains uncommitted rows. At 1.33 MB/s, ten seconds of pending writes can hold 13.3 MB of payload before object overhead. Check batch and transaction limits for larger messages.
