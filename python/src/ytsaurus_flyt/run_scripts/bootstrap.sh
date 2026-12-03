#!/bin/bash
# The command of every flyt YT job, the same text for every job and role. It brings up the Python that has
# flyt's package and hands over to `python -m ytsaurus_flyt.job`, which reads the job from the environment.
set -e
export ROOT_DIR="$(pwd -P)"

# Layers shipped as files (FLYT_SQUASHFS_LAYERS: file names, bottom layer first) are unpacked into the sandbox,
# a later layer over the earlier ones. Layers YT has mounted need nothing.
if [ -n "${FLYT_SQUASHFS_LAYERS:-}" ]; then
    UNSQUASHFS=""
    if command -v unsquashfs >/dev/null 2>&1; then
        UNSQUASHFS=$(command -v unsquashfs)
    elif [ -x "$ROOT_DIR/flyt_unsquashfs" ]; then
        UNSQUASHFS="$ROOT_DIR/flyt_unsquashfs"
    elif [ -f "$ROOT_DIR/flyt_unsquashfs" ]; then
        chmod +x "$ROOT_DIR/flyt_unsquashfs"
        UNSQUASHFS="$ROOT_DIR/flyt_unsquashfs"
    fi
    if [ -z "$UNSQUASHFS" ]; then
        echo "No unsquashfs (install squashfs-tools in the exec image, or upload flyt_unsquashfs with 'flyt build-layer base')" 1>&2
        exit 1
    fi
    for _sq in $FLYT_SQUASHFS_LAYERS; do
        echo "Unpacking $_sq into $ROOT_DIR using $UNSQUASHFS..." 1>&2
        "$UNSQUASHFS" -f -d "$ROOT_DIR" "$ROOT_DIR/$_sq"
    done
    unset _sq
fi

# flyt's base layer bundles CPython (python-dist/) and a JRE (java/): unpacked into the sandbox, or mounted
# at /. A pre-built base keeps its own Python and Java (PYTHON_BIN, JAVA_HOME of extra_environment).
# JAVA_HOME of extra_environment also wins over the bundled JRE: Flink's JARs do not depend on it.
export PYTHON_BIN="${PYTHON_BIN:-/usr/bin/python${FLYT_PYTHON_VERSION:-3}}"
for _root in "$ROOT_DIR" ""; do
    if [ -x "$_root/python-dist/bin/python3" ]; then
        export PYTHON_BIN="$_root/python-dist/bin/python3"
        export JAVA_HOME="${JAVA_HOME:-$_root/java}"
        export PATH="$JAVA_HOME/bin:$_root/python-dist/bin:$PATH"
        break
    fi
done
unset _root
export PYFLINK_CLIENT_EXECUTABLE="$PYTHON_BIN"

# python-runtime/ is in the sandbox when the layers were unpacked there, at / when YT mounted them.
_VENV_DIR=""
if [ -d "$ROOT_DIR/python-runtime" ]; then
    _VENV_DIR="$ROOT_DIR/python-runtime"
elif [ -d "/python-runtime" ]; then
    _VENV_DIR="/python-runtime"
fi

if [ -n "$_VENV_DIR" ]; then
    # flyt's layers are flat `pip install --target` directories. A pre-built layer may hold a virtualenv
    # (lib/pythonX.Y/site-packages) instead: flyt's layers mounted over it come first.
    _sp=$(find "$_VENV_DIR/lib" -maxdepth 2 -type d -name site-packages 2>/dev/null | head -1)
    if [ -n "$_sp" ]; then
        export PYTHONPATH="${_VENV_DIR}:${_sp}:${PYTHONPATH:-}"
    else
        export PYTHONPATH="${_VENV_DIR}:${PYTHONPATH:-}"
    fi
    unset _sp
fi
unset _VENV_DIR

exec "$PYTHON_BIN" -m ytsaurus_flyt.job
