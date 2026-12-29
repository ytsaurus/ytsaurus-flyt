# Low-memory profiles for small data streams

Choose the closest match to your pipeline's typical input and output rates. Each worker uses 1 CPU.

| Profile | Example workload | Input → output (MB/s) | RAM per worker | YAML |
|---|---|---:|---:|---|
| `eco-small` | Forward events to a YT table | 0.1 → 0.12 | 1,024 MiB | [MiniCluster](minicluster/eco-small.yaml) · [Application](application/eco-small.yaml) |
| `eco-medium` | Convert JSON documents to YSON and write them to YT | 1 → 1.3 | 1,280 MiB | [MiniCluster](minicluster/eco-medium.yaml) · [Application](application/eco-medium.yaml) |

## Use a profile

Set `YT_PROXY` and `YT_POOL` for your [cluster environment](../../README.md#cluster-environment). From `python/`, import the YAML for your mode under a new name.

```bash
flyt profile import examples/profiles/minicluster/eco-small.yaml --as events --proxy "$YT_PROXY" --pool "$YT_POOL"
```

If no profile is active, Flyt selects the imported profile automatically.

- For one run, use `flyt --profile events run pipeline.py`.
- To make it the default, run `flyt profile select events`. Then use `flyt run pipeline.py`.
