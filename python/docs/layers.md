# Layers

The jobs get their runtime from SquashFS layers on Cypress, built by `flyt build-layer <names>` into the directories of `squashfs_layer_dirs`. flyt names the files, so profiles with the same versions and directories share them, and `flyt run` fails when a layer is missing instead of building it.

| Layer | File | Holds |
|---|---|---|
| `base` | `base-v1-flink-<flink_version>-py<runtime_python_version>.squashfs` | a CPython of `runtime_python_version`, a JRE and PyFlink of `flink_version`: the jobs use neither Python nor Java of the exec nodes |
| `flyt` | `flyt-<flyt version>.squashfs` | flyt's own package: the code flyt runs inside the jobs |

A released flyt needs its `flyt` layer built once per version. A flyt under development (a `.dev` version or an editable install) packs the layer on every `flyt run` and uploads it to a temporary directory of that run, so the jobs always get the code of the working copy and the layer of that version on the cluster stays as `flyt build-layer flyt` left it.

## Building

`flyt build-layer` needs Docker or Podman and network access (container images, PyPI). The layers are built for `linux/amd64`.

## How the layers reach the jobs

flyt ships the layers as operation files and the job unpacks them in its sandbox, a later layer over the earlier ones: `base`, `flyt`. This works with any job environment of the exec nodes; the build puts the `unsquashfs` helper the job needs next to the base layer. From the exec node the job still takes `bash` and, to unpack the service wheel of a `.py` job, `unzip`.

## Pre-built layers

A cluster with its own runtime layers lists them in `pre_built_layer_paths` instead of `squashfs_layer_dirs.base`. YT then mounts them as the job's root filesystem (`layer_paths`, exec nodes with the Porto job environment), with the `flyt` layer on top when its directory is set; without it the pre-built layers must hold the same flyt as the client. The list goes to YT as it is, after flyt's own layers. Such layers must bring what flyt's base layer does: a Python that imports PyFlink (or a `/python-runtime` directory with it), Flink's distribution (inside PyFlink or at `/flink`) and `bash`; `.py` jobs also need `unzip`.

```yaml
pre_built_layer_paths:
  - //porto_layers/base/jammy/base.tar.gz
  - //home/flink/layers/pyflink-1.20.1.squashfs
runtime_python_version: "3.10"
extra_environment:
  PYTHON_BIN: /usr/bin/python3.10
  JAVA_HOME: /opt/jdk11
squashfs_layer_dirs:
  flyt: //sys/flink/layers/flyt
```

With mounted layers the sandbox is a tmpfs: what the job puts there (the service wheel, JARs, logs) counts against the container's memory.

## Python and Java

| Base | Python | Java |
|---|---|---|
| flyt's base layer | the bundled CPython, always: PyFlink in the layer is built for it | the bundled JRE, or `JAVA_HOME` of `extra_environment` |
| pre-built layers | `PYTHON_BIN` of `extra_environment`, else `/usr/bin/python<runtime_python_version>` (`/usr/bin/python3` when unset) | `JAVA_HOME` of `extra_environment` |

A base layer built by flyt and listed in `pre_built_layer_paths` counts as flyt's: the job finds its CPython at `/python-dist`.
