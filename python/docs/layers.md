# Layers

The jobs get their runtime from SquashFS layers on Cypress, built by `flyt build-layer <names>` into the directories of `squashfs_layer_dirs`. flyt names the files, so profiles with the same versions and directories share them, and `flyt run` fails when a layer is missing instead of building it.

| Layer | File | Holds |
|---|---|---|
| `base` | `base-v1-flink-<flink_version>-py<runtime_python_version>.squashfs` | a CPython of `runtime_python_version`, a JRE and PyFlink of `flink_version`: the jobs use neither Python nor Java of the exec nodes |
| `flyt` | `flyt-<flyt version>.squashfs` | flyt's own package: the code flyt runs inside the jobs |

A released flyt needs its `flyt` layer built once per version. A flyt under development (a `.dev` version or an editable install) uploads the layer again on every `flyt run`, so the jobs always get the code of the working copy.

flyt ships the layers as operation files and the job unpacks them in its sandbox; the build also puts the `unsquashfs` helper the job needs next to the base layer. The layers are built for `linux/amd64` in Docker or Podman. `JAVA_HOME` in `extra_environment` makes the jobs use that Java instead of the bundled JRE.

A cluster with its own runtime layers lists them in `pre_built_layer_paths` instead of `squashfs_layer_dirs.base`. YT then mounts them as the job's root filesystem (`layer_paths`, exec nodes with the Porto job environment), with the `flyt` layer on top when its directory is set; without it the pre-built layers must hold the same flyt as the client. The jobs take Python and Java from `PYTHON_BIN` and `JAVA_HOME` in `extra_environment`; without `PYTHON_BIN` they run `/usr/bin/python<runtime_python_version>` (`/usr/bin/python3` when unset):

```yaml
pre_built_layer_paths:
  - //porto_layers/base/jammy/base.tar.gz
  - //home/flink/layers/pyflink-1.20.1.squashfs
extra_environment:
  PYTHON_BIN: /usr/bin/python3.10
  JAVA_HOME: /opt/jdk11
squashfs_layer_dirs:
  flyt: //home/flyt/layers/flyt
```
