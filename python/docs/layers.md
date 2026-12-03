# Layers

The jobs get their runtime from SquashFS layers on Cypress. `flyt build-layer base` builds the base layer and uploads it to `squashfs_layer_dirs.base` as `base-v1-flink-<flink_version>-py<runtime_python_version>.squashfs`. It holds a CPython of `runtime_python_version`, a JRE and PyFlink of `flink_version`, so the jobs use neither Python nor Java of the exec nodes. Profiles with the same versions and directory share one file, and `flyt run` never builds: it fails when the layer is missing.

## Building

`flyt build-layer` needs Docker or Podman and network access (container images, PyPI). The layers are built for `linux/amd64`.

## How the layers reach the jobs

flyt ships the layers as operation files and the job unpacks them in its sandbox, a later layer over the earlier ones. This works with any job environment of the exec nodes; the build puts the `unsquashfs` helper the job needs next to the base layer. From the exec node the job still takes `bash` and, to unpack the service wheel of a `.py` job, `unzip`.

## Pre-built layers

A cluster with its own runtime layers lists them in `pre_built_layer_paths` instead of `squashfs_layer_dirs.base`. YT then mounts them as the job's root filesystem (`layer_paths`, exec nodes with the Porto job environment). The list goes to YT as it is. Such layers must bring what flyt's base layer does: a Python that imports PyFlink (or a `/python-runtime` directory with it), Flink's distribution (inside PyFlink or at `/flink`) and `bash`; `.py` jobs also need `unzip`.

```yaml
pre_built_layer_paths:
  - //porto_layers/base/jammy/base.tar.gz
  - //home/flink/layers/pyflink-1.20.1.squashfs
runtime_python_version: "3.10"
extra_environment:
  PYTHON_BIN: /usr/bin/python3.10
  JAVA_HOME: /opt/jdk11
```

With mounted layers the sandbox is a tmpfs: what the job puts there (the service wheel, JARs, logs) counts against the container's memory.

## Python and Java

| Base | Python | Java |
|---|---|---|
| flyt's base layer | the bundled CPython, always: PyFlink in the layer is built for it | the bundled JRE, or `JAVA_HOME` of `extra_environment` |
| pre-built layers | `PYTHON_BIN` of `extra_environment`, else `/usr/bin/python<runtime_python_version>` (`/usr/bin/python3` when unset) | `JAVA_HOME` of `extra_environment` |

A base layer built by flyt and listed in `pre_built_layer_paths` counts as flyt's: the job finds its CPython at `/python-dist`.
