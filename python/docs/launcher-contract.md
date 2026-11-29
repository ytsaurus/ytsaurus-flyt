# Launching flyt jobs without flyt

`flyt run` builds a Vanilla operation from a profile. A launcher that has no flyt of its own, such as a Query Tracker
engine, builds the same operation from the [cluster environment](../README.md#cluster-environment) and the contract
below. Everything flyt-specific happens inside the jobs, with the code of the `flyt` layer.

## What the launcher reads

The environment document (`//sys/flyt/environment` unless configured otherwise). The launcher lays the options of
its run over it, the way flyt lays a profile.

| Field | Used for |
|---|---|
| `squashfs_layer_dirs.base`, `flink_version`, `runtime_python_version` | the base layer: `<base>/base-v1-flink-<flink_version>-py<runtime_python_version>.squashfs` |
| `pre_built_layer_paths` | the base layers instead, when set |
| `squashfs_layer_dirs.flyt`, `flyt_version` | the flyt layer `<flyt>/flyt-<flyt_version>.squashfs` and the job command `<flyt>/flyt-<flyt_version>.sh` |
| `squashfs_layer_dirs.base` | also `<base>/flyt_unsquashfs`, needed when layers are unpacked |
| `flink_config_override` | Flink options of every run, the sizes of the YT jobs among them |
| `extra_environment`, `network_project` | passed to every task as they are |

## The operation

One task `flink_minicluster` in `minicluster` mode; in `application` mode a task `jobmanager` (`job_count` 1,
`gang_options: {}`) and a task `taskmanager`. Every task has:

- `command`: `bash flyt-<flyt_version>.sh`, with that file in `file_paths`. It is the same for every task.
- Layers. Without `pre_built_layer_paths`: the base and flyt layers and `flyt_unsquashfs` in `file_paths`, their file
  names in `FLYT_SQUASHFS_LAYERS` (space-separated, the base first). With them: `layer_paths` with the flyt layer first,
  then the pre-built ones, and no `FLYT_SQUASHFS_LAYERS`.
- `copy_files: true`, `memory_reserve_factor: 1.0`, `max_speculative_job_count_per_task: 0`; with `layer_paths` also `tmpfs_path: "."`.
- JARs of `jar_scan_folder` (`runtime_jar_basenames`, the latest version of each) and `extra_file_paths` in `file_paths`.
- Resources from the Flink options of the run:

| Task | `cpu_limit` | `memory_limit` | `job_count` |
|---|---|---|---|
| `flink_minicluster`, `taskmanager` | `flyt.taskmanager.cpu.cores`, else `taskmanager.numberOfTaskSlots`, else 2 | `taskmanager.memory.process.size`, else `4g` | `flyt.taskmanager.replicas`, else 1 (`taskmanager` only) |
| `jobmanager` | `flyt.jobmanager.cpu.cores`, else 2 | `jobmanager.memory.process.size`, else `2560m` | 1 |

Memory sizes are Flink's: a number with an optional `k`, `m` or `g` suffix (binary units). The job renders its
`config.yaml` from the same options, so a container and its JVM cannot disagree.

## Environment of a task

| Variable | Value |
|---|---|
| `FLYT_JOB` | JSON, every key required: `command` (string, the job's command line), `service_name` (string), `cluster_mode` (`minicluster` or `application`), `sidecar_command` (string, may be empty), `discovery_timeout` (seconds, integer), `flink_options` (flat mapping of strings: the options the launcher takes as given, e.g. the environment's) |
| `FLYT_ROLE` | `jobmanager` or `taskmanager`; unset for `flink_minicluster` |
| `FLYT_FLINK_CONF` | optional JSON of Flink options that go over `flink_options`, e.g. those of one query; nested or flat keys |
| `FLYT_SQUASHFS_LAYERS` | see above |
| `FLYT_PYTHON_VERSION` | `runtime_python_version`, when set; read with `pre_built_layer_paths`: the jobs run `/usr/bin/python<version>` unless `extra_environment` sets `PYTHON_BIN` |
| `FLYT_YT_PROXY` | `application` mode: the YT HTTP proxy as the jobs reach it, for JobManager discovery |
| `YT_ALLOW_HTTP_REQUESTS_TO_YT_FROM_JOB` | `1` |

The operation's `secure_vault` holds `YT_TOKEN` (and `YT_USER` where needed) of the user the jobs act for.

## Flink SQL

The script is one more file of every task, named `script.sql` in the sandbox, and the job is flyt's SQL runner:
`"command": "-m ytsaurus_flyt.sql_runner ../script.sql"`, with the runner's arguments after it and `service_name`
`flyt_sql_job`. The runner reports its progress on stderr as `FLYT_SQL {json}` lines with an `event` key: `script_started`, `query_result` (row count, columns), `job_submitted` (job id), `statement_failed` (the error), `script_finished`.
