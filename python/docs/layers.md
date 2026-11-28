# Layers

The jobs get their runtime from SquashFS layers on Cypress. `flyt build-layer base` builds the base layer and uploads it to `squashfs_layer_dirs.base` as `base-v1-flink-<flink_version>-py<runtime_python_version>.squashfs`. It holds a CPython of `runtime_python_version`, a JRE and PyFlink of `flink_version`, so the jobs use neither Python nor Java of the exec nodes. Profiles with the same versions and directory share one file, and `flyt run` never builds: it fails when the layer is missing.

flyt ships the layers as operation files and the job unpacks them in its sandbox; the build also puts the `unsquashfs` helper the job needs next to the base layer. The layers are built for `linux/amd64` in Docker or Podman. `JAVA_HOME` in `extra_environment` makes the jobs use that Java instead of the bundled JRE.

A cluster with its own runtime layers lists them in `pre_built_layer_paths` instead of `squashfs_layer_dirs.base`. YT then mounts them as the job's root filesystem (`layer_paths`, exec nodes with the Porto job environment), the jobs take Python and Java from `PYTHON_BIN` and `JAVA_HOME` in `extra_environment`; without `PYTHON_BIN` they run `/usr/bin/python<runtime_python_version>` (`/usr/bin/python3` when unset):

```yaml
pre_built_layer_paths:
  - //porto_layers/base/jammy/base.tar.gz
  - //home/flink/layers/pyflink-1.20.1.squashfs
extra_environment:
  PYTHON_BIN: /usr/bin/python3.10
  JAVA_HOME: /opt/jdk11
```
