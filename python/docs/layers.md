# Layers

The jobs get their runtime from SquashFS layers on Cypress, built by `flyt build-layer <names>` into the directories of `squashfs_layer_dirs`. flyt names the files, so profiles with the same versions and directories share them, and `flyt run` fails when a layer is missing instead of building it.

| Layer | File | Holds |
|---|---|---|
| `base` | `base-v1-flink-<flink_version>-py<runtime_python_version>.squashfs` | a CPython of `runtime_python_version`, a JRE and PyFlink of `flink_version`: the jobs use neither Python nor Java of the exec nodes |
| `flyt` | `flyt-<flyt version>.squashfs` | flyt's own package, the code flyt runs inside the jobs, and the packages that code needs (`PyYAML`, `sqlparse`); the job command `flyt-<flyt version>.sh` is uploaded next to it |
| `user_deps` | `user_deps.layer_path` | the Python packages of `user_deps.runtime_python_packages` |

A released flyt needs its `flyt` layer built once per version. A flyt under development (a `.dev` version or an editable install) uploads the layer again on every `flyt run`, so the jobs always get the code of the working copy.

Python packages a pipeline needs beyond PyFlink go into a layer of their own, under a path of your choice:

```yaml
user_deps:
  layer_path: //home/team/layers/analytics.squashfs
  runtime_python_packages:
    - orjson==3.10.7
```

`flyt build-layer user_deps` installs them for `runtime_python_version` and leaves out what the base layer already has. The base layer's packages are pip constraints of that build: a package PyFlink brings (`numpy`, `pandas`, `requests`, ...) keeps the base layer's version, and asking for another one fails. The layer remembers the packages and the base it was built from: after a change of either `flyt run` fails until the layer is rebuilt, and a rebuild replaces the file. Profiles with different packages need different paths.

flyt ships the layers as operation files and the job unpacks them in its sandbox; the build also puts the `unsquashfs` helper the job needs next to the base layer. The layers are built for `linux/amd64` in Docker or Podman. `JAVA_HOME` in `extra_environment` makes the jobs use that Java instead of the bundled JRE.

A cluster with its own runtime layers lists them in `pre_built_layer_paths` instead of `squashfs_layer_dirs.base`. YT then mounts them as the job's root filesystem (`layer_paths`, exec nodes with the Porto job environment), with `user_deps` and the `flyt` layer on top when they are set; without the `flyt` directory the pre-built layers must hold the same flyt as the client. The jobs take Python and Java from `PYTHON_BIN` and `JAVA_HOME` in `extra_environment`; without `PYTHON_BIN` they run `/usr/bin/python<runtime_python_version>` (`/usr/bin/python3` when unset):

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
