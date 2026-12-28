# Launching flyt jobs without flyt

`flyt run` builds a Vanilla operation from a profile. A launcher that has no flyt of its own, such as a Query Tracker
engine, builds that operation itself, in the terms of YT's
[operation spec](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/vanilla). flyt neither sees nor
checks that spec. This guide has three parts:

- [The cluster environment](#the-cluster-environment): the document the launcher reads its settings from.
- [What the jobs require](#what-the-jobs-require): what flyt's code in the jobs reads. This is the interface between
  a launcher and the `flyt` layer, YT only carries it; a job that gets it wrong fails.
- [How flyt builds the operation](#how-flyt-builds-the-operation): the rest of flyt's own spec, for reference. A
  launcher may follow it or decide otherwise.

## The cluster environment

The [environment document](../README.md#cluster-environment) (`//sys/flink/environment` unless configured otherwise).
The launcher lays the options of its run over it, the way flyt lays a profile: a value of the run wins, mappings
merge key by key, lists are replaced.
The service field `version` (1 today) is there for incompatible changes of the document.

| Field | Used for |
|---|---|
| `squashfs_layer_dirs.flyt`, `flyt_version` | required: the flyt layer `<flyt>/flyt-<flyt_version>.squashfs` and the job command `<flyt>/flyt-bootstrap-<flyt_version>.sh`. `flyt build-layer flyt` of that version uploads both |
| `squashfs_layer_dirs.base`, `flink_version`, `runtime_python_version` | the base layer: `<base>/base-v1-flink-<flink_version>-py<runtime_python_version>.squashfs`, and `<base>/flyt_unsquashfs` next to it |
| `pre_built_layer_paths` | the base layers instead, when set |
| `flink_config` | Flink options of every run, a flat mapping. The launcher passes it as `FLYT_FLINK_OPTIONS` |
| `jar_scan_folder`, `runtime_jar_basenames`, `extra_file_paths` | files of every task: the latest `<basename>-<version>.jar` of each basename in the folder, and the listed files |
| `flink_plugin_basenames` | the same for the JARs of Flink plugins, which `FLYT_FLINK_PLUGINS` names as well |
| `sidecar_command` | `FLYT_SIDECAR_COMMAND` (empty when absent) |
| `job_yt_proxy` | `FLYT_YT_PROXY`: an HTTP proxy address the jobs can reach. A launcher that talks to YT through such a proxy may pass its own when the field is absent; one that has no such address needs the field for `application` mode |
| `max_failed_job_count` | the operation's limit; flyt's default is 10, or `max(10, 5 * flyt.taskmanager.replicas)` in `application` mode |
| `extra_environment`, `network_project` | passed to every task as they are |

## What the jobs require

- `command` of every task: `bash flyt-bootstrap-<flyt_version>.sh`, with that file in `file_paths`. The file is a
  copy of flyt's `run_scripts/bootstrap.sh`, and `flyt run` starts its jobs the same way.
- The layers, from the bottom: base, flyt.
  - Without `pre_built_layer_paths`: the layer files and `flyt_unsquashfs` in `file_paths`, and the file names of
    the layers (not of the helper) in `FLYT_SQUASHFS_LAYERS`, space-separated, in that order.
  - With them: `layer_paths` with the flyt layer first, then the pre-built ones as listed, and no
    `FLYT_SQUASHFS_LAYERS`.
- The tasks, by the Flink option `flyt.cluster-mode` of the run (`minicluster` when absent): one task in `minicluster` mode, under any name. In `application` mode the tasks are named
  `jobmanager` (one job) and `taskmanager`: a TaskManager finds the JobManager as the running job of the task
  `jobmanager` of its operation.
- `YT_TOKEN` (and `YT_USER` where needed) of the user the jobs act for in the operation's `secure_vault`.
- The JARs and extra files of the environment in `file_paths`.
- The environment of a task:

| Variable | Value |
|---|---|
| `FLYT_COMMAND` | the job's command line, see [The job](#the-job) |
| `FLYT_SERVICE_NAME` | the name of the service |
| `FLYT_SIDECAR_COMMAND` | the sidecar's command line, may be empty |
| `FLYT_FLINK_OPTIONS` | JSON, a flat mapping of strings: the Flink options of the run, `flyt.cluster-mode` among them, e.g. the environment's with those of one query over them |
| `FLYT_ROLE` | `jobmanager` or `taskmanager`, as the task is named; unset in `minicluster` mode |
| `FLYT_SQUASHFS_LAYERS` | the layers that travel as files, see above |
| `FLYT_FLINK_PLUGINS` | file names of the JARs that go to `flink/plugins` instead of `flink/lib`, space-separated; unset without plugins |
| `FLYT_PYTHON_VERSION` | `runtime_python_version`, when set; read with `pre_built_layer_paths`: the jobs run `/usr/bin/python<version>` unless `extra_environment` sets `PYTHON_BIN` |
| `FLYT_YT_PROXY` | the YT HTTP proxy as the jobs reach it. `application` mode needs it for JobManager discovery; in both modes the job puts the address of the Flink Web UI into the operation's description (`runtime_parameters/annotations/description`, key `Flink Web UI`) when it is set |
| `YT_ALLOW_HTTP_REQUESTS_TO_YT_FROM_JOB` | `1` |

### The job

`FLYT_COMMAND` is what Flink's Python driver gets: a script and its arguments, or `-m <module>` and its
arguments. It runs in the directory `python` of the sandbox, so a file of the operation is `../<name>` from there.

- Python code of the launcher's own: a wheel in `file_paths` named `service.whl`. The job unpacks it into that
  directory, and `FLYT_COMMAND` names a script inside it.
- Flink SQL: the script is one more file of every task, named `script.sql`, and the job is flyt's SQL runner:
  `FLYT_COMMAND` is `-m ytsaurus_flyt.sql.runner ../script.sql`, with the runner's arguments after it, and
  `FLYT_SERVICE_NAME` is `flyt_sql_job`; no wheel is needed. Without the file the runner takes the script from the variable
  `FLYT_SQL_SCRIPT`: `FLYT_COMMAND` is `-m ytsaurus_flyt.sql.runner`. The script may come as the key
  `FLYT_SQL_SCRIPT` of the operation's `secure_vault`, which keeps the script out of the operation's spec: the
  job exports every key of the vault under its own name. The runner reports its progress on stderr as
  `FLYT_SQL {json}` lines, see [sql.md](sql.md#progress).

## How flyt builds the operation

- `jobmanager` has `gang_options: {}`: a JobManager failure restarts the whole operation with a new incarnation,
  and TaskManagers look for the JobManager of their own incarnation. `taskmanager` is not a gang task: a lost
  TaskManager is restarted alone and Flink restarts the job.
- The task of `minicluster` mode is named `flink_minicluster`.
- `max_failed_job_count`, `network_project` and `extra_environment` come from the environment, see the table above.
- `job_fails_tolerance` is `{max_fails_per_known_exit_code: {"64": 1}, max_fails_unknown_exit_code: 10000}`. A job
  exits with 64 when its script raises an exception or exits with a non-zero code. That happens with a wrong query
  or wrong parameters, and when the Flink job reached `FAILED`. Another run would end the same way, so the
  operation fails at once. A job
  that lost its process (the memory limit, a killed JVM) exits with another code and YT restarts it within
  `max_failed_job_count`. YT applies the option only with `enable_job_fails_tolerance` set in
  `//sys/controller_agents/config`; without it a failed script is re-run until `max_failed_job_count` as well.
- Resources come from the Flink options of the run, that is `FLYT_FLINK_OPTIONS`:

| Task | `cpu_limit` | `memory_limit` | `job_count` |
|---|---|---|---|
| `flink_minicluster`, `taskmanager` | `flyt.taskmanager.cpu.cores`, else `taskmanager.numberOfTaskSlots`, else 2 | `taskmanager.memory.process.size`, else `4g` | `flyt.taskmanager.replicas`, else 1 (`taskmanager` only) |
| `jobmanager` | `flyt.jobmanager.cpu.cores`, else 2 | `jobmanager.memory.process.size`, else `2560m` | 1 |

A memory size is a number with an optional suffix `b`, `k`, `kb`, `m`, `mb`, `g` or `gb` (binary units); flyt accepts
no other form of Flink's. The job computes its `config.yaml` from the same options whatever the limits of its
container are, so a container smaller than `*.memory.process.size` is killed for memory.

`flyt run` checks the Flink options before it starts the operation. A launcher without flyt cannot, so the job checks
them: with invalid options, for example another `taskmanager.memory.*` key without
`taskmanager.memory.process.size`, the operation starts and its job fails with `Flink configuration: ...`.

Every task has `copy_files: true` (the job changes its files in the sandbox), `memory_reserve_factor: 1.0` and
`max_speculative_job_count_per_task: 0`; with `layer_paths` also `tmpfs_path: "."`.
With `flyt.taskmanager.disk.size` the tasks `flink_minicluster` and `taskmanager` have `disk_request` instead of
`tmpfs_path`: `disk_space` from that option, `medium_name` and `account` from `flyt.taskmanager.disk.medium` and `.account`.
