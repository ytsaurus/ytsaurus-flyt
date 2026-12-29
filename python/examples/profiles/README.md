# Low-memory profiles for stateless streams

Choose by typical input and output rates for full-document writes. Selective filters can handle more input.

| Profile | Input → output (MB/s) | RAM per worker | MiniCluster | Application |
|---|---:|---:|---|---|
| `eco-small` | 0.1 → 0.12 | 1,024 MiB | [YAML](minicluster/eco-small.yaml) | [YAML](application/eco-small.yaml) |
| `eco-medium` | 1 → 1.3 | 1,280 MiB | [YAML](minicluster/eco-medium.yaml) | [YAML](application/eco-medium.yaml) |

Each worker uses 1 CPU. Application mode adds a JobManager with 1 CPU and 896 MiB.

Set `YT_PROXY` and `YT_POOL` and configure the [cluster environment](../../README.md#cluster-environment). From `python/`, import the profile under a new name.

```bash
flyt profile import examples/profiles/minicluster/eco-small.yaml --as events --proxy "$YT_PROXY" --pool "$YT_POOL"
flyt --profile events validate
```

YT counts tmpfs against the container limit. For each affected role, add its usage to `memory.process.size`, `memory.jvm-overhead.min` and `memory.jvm-overhead.max`. Check that lag clears after bursts and checkpoints complete.
