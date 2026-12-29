# ytsaurus-flyt

PyFlink on [YTsaurus](https://ytsaurus.tech/) [Vanilla](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/vanilla): one operation per pipeline, either as an in-JVM MiniCluster or as a Flink application cluster with separate TaskManagers.
See [docs/application-mode.md](docs/application-mode.md) for the application cluster, [docs/flink-configuration.md](docs/flink-configuration.md) for Flink options and [ARCHITECTURE.md](ARCHITECTURE.md) for internals.

## Install

```bash
pip install ytsaurus-flyt
```

## Supported Flink Versions

flyt is tested with Apache Flink `1.20.X` and needs `1.19` or later. The version is `flink_version` of the profile, or the Flink inside a pre-built layer.

## Quick start

The example below is in this repository: clone it and run the commands from its `python/` directory. They need a YTsaurus cluster; [examples/kind](examples/kind/README.md) starts a local one.

```bash
export YT_TOKEN=...
flyt profile add kind-dev --proxy http://localhost:50005
flyt environment publish
flyt build-layer base flyt
flyt run examples/simple_wordcount/pipeline.py
```

## Profiles

A profile stores proxy, pool, and `FlytConfig` defaults under `~/.config/flyt/profiles/<name>.yaml`.
You can keep several profiles for different clusters or environments.

```bash
flyt profile add <name> --proxy <url>
flyt profile import <file.yaml> --as <name>
flyt profile select <name>
```

Commands use the active profile unless you pass `--profile` or set `FLYT_PROFILE`.
For proxy/pool, precedence: CLI flags > env vars (`FLYT_PROXY` / `YT_PROXY` / `FLYT_POOL` / `YT_POOL`) > profile.

### Low-memory profiles for stateless streams

[Choose a preset](docs/resource-presets.md) by input, output and sandbox size. Local PyFlink runs wrote to dynamic YT tables at 3.85 → 0.006 MB/s for a selective filter and 3.06 → 3.21 MB/s for two full-document streams. Each used one CPU.

```bash
flyt profile add errors --proxy "$YT_PROXY" --preset eco-filter
flyt profile add orders --proxy "$YT_PROXY" --preset eco-transform
flyt profile add packaged --proxy "$YT_PROXY" --preset eco-transform-tmpfs
```

By default `flyt profile add` writes `proxy` and `pool`. The optional `--preset` and `--mode` flags write editable `flink_config` options. A profile takes any `FlytConfig` field. Versions and layer directories come from the [cluster environment](#cluster-environment), or are set here on a cluster that has none.

### Example YAML

By default `flyt profile add` writes `proxy` and `pool`. The optional `--preset` and `--mode` flags write editable `flink_config` options. A profile takes any `FlytConfig` field. Versions and layer directories come from the [cluster environment](#cluster-environment), or are set here on a cluster that has none:

```yaml
proxy: http://localhost:50005
pool: default
service_name: "my_service"
flink_config:
  # application mode: a JobManager plus TaskManager YT jobs (default: minicluster, one YT job)
  flyt.cluster-mode: application
  flyt.taskmanager.replicas: "2"            # TaskManager YT jobs
  flyt.taskmanager.cpu.cores: "1"           # cpu (and task slots) of each TaskManager
  taskmanager.memory.process.size: 2g       # container of each TaskManager
```

### Cluster environment

Fields that are the same for every run on a cluster (layers, versions, `extra_environment`, JARs, default Flink options) can live on the cluster instead of every profile. `flyt environment publish <file.yaml>` writes them as a Cypress document, `//sys/flink/environment` by default:

```yaml
flink_version: "1.20.1"
runtime_python_version: "3.10"
squashfs_layer_dirs:
  base: //sys/flink/layers/base
  flyt: //sys/flink/layers/flyt
jar_scan_folder: //sys/flink/libraries
runtime_jar_basenames: [flink-connector-ytsaurus]
flink_config:
  taskmanager.memory.process.size: 4g
```

`flyt run`, `flyt build-layer` and `flyt validate` read the document and lay the profile over it: the profile's non-empty values win, mappings such as `flink_config` merge key by key. A profile on such a cluster needs only `proxy` and `pool`. The document is read from `//sys/flink/environment` without any setting in the profile. A cluster that has no such document works from the profile alone. `environment_path` in the profile names another document, which must exist. These commands log the fields of the document they read. `flyt environment publish` replaces the whole document; without a file it writes a starter one (versions and layer directories) to a cluster that has none.

The document may also hold `flyt_version`: the version of the `flyt` layer for launchers that have no flyt of their own. Such a launcher builds the operation from the document alone, see [docs/launcher-guide.md](docs/launcher-guide.md).

## Layers

The jobs get their runtime from SquashFS layers on Cypress, built by `flyt build-layer <names>`: `base` (CPython, a JRE and PyFlink), `flyt` (the code flyt runs inside the jobs) and `user_deps` (the pipeline's own Python packages). `flyt run` only references them. A cluster with its own runtime layers lists them in `pre_built_layer_paths` instead of the base layer. `flyt build-layer` needs Docker or Podman and network access. File names, how the layers reach the jobs, Python and Java of the jobs and pre-built layers are described in [docs/layers.md](docs/layers.md).

## Cluster modes

The Flink option `flyt.cluster-mode` (or `flyt run --mode`) picks the topology of the Vanilla operation:

| Mode | Operation layout | Use it for |
|---|---|---|
| `minicluster` (default) | One `flink_minicluster` YT job runs the script; PyFlink starts JobManager and TaskManager in the same JVM. | Small pipelines, local Kind clusters. |
| `application` | A `jobmanager` job runs the script through Flink's `PythonDriver` plus `flyt.taskmanager.replicas` TaskManager YT jobs. | Pipelines that need more than one container of CPU/RAM. |

In application mode every TaskManager is sized like the MiniCluster job. Sizing, options, lifecycle and troubleshooting: [docs/application-mode.md](docs/application-mode.md).

Conceptually, application mode is a standalone Flink cluster on Kubernetes in application mode, and flyt takes its approaches from there: a fixed number of TaskManagers, one generated `config.yaml` for every container, the container sized by `*.memory.process.size`, and the cluster's resources as Flink options (`flyt.*`, like `kubernetes.*`).

## Commands

| Command | Description |
|---------|-------------|
| `flyt run <script>` | Build wheel, submit [Vanilla](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/vanilla) job |
| `flyt build-layer <names>` | Build SquashFS layers of the active profile (`base`, `flyt`, `user_deps`) and upload them ([docs/layers.md](docs/layers.md)); `--force` rebuilds existing ones |
| `flyt environment publish [file]` | Write the [cluster environment](#cluster-environment) of the active profile's cluster |
| `flyt profile add`, `import`, `select`, `update`, `remove`, `list`, `show` | Manage the local profiles |
| `flyt validate` | Check the profile, the layers on the cluster and the local tools |
| `flyt jobshell` | Interactive shell into a running job |

Run `flyt <cmd> --help` for all flags.

### `flyt run` details

Options of `flyt run` go before the job's file; everything after the file is passed to the job.

Without `--wheel` / `--source-dir`, `flyt run` finds `pyproject.toml` next to the script, builds a wheel in a temp dir, and rewrites the script path to match the wheel layout.
With `--wheel` only, pass the script path as it appears inside the unpacked wheel (e.g. `pipeline.py`).

`--mode application --taskmanagers N` runs the pipeline as an application cluster of N TaskManagers ([docs/application-mode.md](docs/application-mode.md)).

`-D KEY=VALUE` sets a Flink option for this run over the configured ones, in both modes; `--flink-conf FILE` replaces the configured Flink options (`base_flink_conf_path` of the profile, `flink_config` of the profile and the cluster environment) for this run ([docs/flink-configuration.md](docs/flink-configuration.md)).

`-d` / `--detach` submits the operation, waits until it materializes, prints the tracking link and exits. The Flink Web UI is in the description of the operation on its page of the YT UI. Add `--cache-wheel` to reuse the uploaded wheel across runs (needs `wheel_cache_prefix` in the profile).

### Flink SQL scripts

`flyt run script.sql` runs a Flink SQL script: flyt's SQL runner becomes the job and there is no service wheel. How the statements are handled, the runner's options and its progress events are in [docs/sql.md](docs/sql.md); an example is in [examples/simple_sql](examples/simple_sql).

## JARs

JAR filenames follow `<basename>-<version>.jar`. Place them under `jar_scan_folder` and list the basenames in `runtime_jar_basenames`; resolution picks the latest semver per basename, and the JARs are staged as [`file_paths`](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/operations-options#user-script-options) into `flink/lib` at runtime.

## Credentials

- `YT_TOKEN` / `FLYT_YT_TOKEN`.
- Kind demo ([examples/kind/README.md](examples/kind/README.md)): UI password works as `YT_TOKEN`; set `YT_USER=admin` if needed.
- Do not set `YT_TOKEN` to an empty string — it blocks the YTsaurus client from using `~/.yt/token`. Unset or use a real token.
- Optional `FLYT_SECURE_<KEY>` for extra [`secure_vault`](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/operations-options#general-options-for-all-operation-types) keys.
- Programmatic: `extra_secrets` on `get_secure_credentials` / `launch_vanilla_job` if secrets come from outside env.

## Sizing

The Flink configuration sizes the MiniCluster job, or every TaskManager in application mode: `flyt.taskmanager.cpu.cores` (default 2) and `taskmanager.memory.process.size` (default `4g`), which is also the YT container. See [Sizing](docs/flink-configuration.md#sizing).

## API

`FlytConfig`, `FlytConfig.from_yaml()`, `launch_vanilla_job()` — see the package and [ARCHITECTURE.md](ARCHITECTURE.md).

## Development

This repo uses [uv](https://docs.astral.sh/uv/):

```bash
cd python
uv sync --extra dev
uv run pytest
uv run ruff check src tests
```

## License

Apache-2.0
