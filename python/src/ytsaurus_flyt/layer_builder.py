"""Build and upload SquashFS runtime layers for Vanilla operations."""

from __future__ import annotations

import json
import logging
import os
import shlex
import shutil
import subprocess
import tempfile
from importlib.metadata import PackageNotFoundError, distribution
from typing import TYPE_CHECKING, List

import ytsaurus_flyt
from ytsaurus_flyt.config import FlytConfig, require_layer_config
from ytsaurus_flyt.container_runtime import (
    LAYER_PLATFORM,
    get_container_runtime_command,
    python_slim_image,
    run_expect_zero,
)
from ytsaurus_flyt.wheel_utils import download_runtime_wheels

if TYPE_CHECKING:
    from yt.wrapper import YtClient

logger = logging.getLogger(__name__)

# Part of the base layer's file name: bump when its layout changes, so older flyt versions keep their file.
BASE_LAYER_VERSION = 1


class LayerNotFoundError(RuntimeError):
    """A SquashFS layer of the profile is not on the cluster."""


_MKSQUASHFS_IMAGE = "docker.io/library/alpine:3.19"
# Glibc with a shell and CA certificates (the distroless ``:latest`` has only the uv binary).
_UV_IMAGE = "ghcr.io/astral-sh/uv:bookworm-slim"

_PYFLINK_HOME_PY = (
    "import os, pyflink\nfrom pathlib import Path\nprint(Path(os.path.dirname(os.path.abspath(pyflink.__file__))))"
)


def base_layer_java_version(flink_version: str) -> str:
    """Eclipse Temurin feature version bundled with a Flink version: Flink 2 needs Java 17."""
    return "17" if int(flink_version.split(".", 1)[0]) >= 2 else "11"


def base_layer_path(config: FlytConfig) -> str:
    """Cypress path of the profile's base layer: its directory plus a name made of the versions inside."""
    if config.pre_built_layer_paths:
        raise ValueError("pre_built_layer_paths is the base of this profile; flyt does not build it.")
    require_layer_config(config)
    name = f"base-v{BASE_LAYER_VERSION}-flink-{config.flink_version.strip()}-py{config.runtime_python_version.strip()}"
    return f"{config.squashfs_layer_dirs['base']}/{name}.squashfs"


def flyt_is_under_development() -> bool:
    """A flyt whose code may differ from what its version names: a dev or unknown version, or an editable install."""
    if ".dev" in ytsaurus_flyt.__version__ or ytsaurus_flyt.__version__.startswith("0.0.0"):
        return True
    try:
        direct_url = distribution("ytsaurus-flyt").read_text("direct_url.json")
    except PackageNotFoundError:
        return False
    return bool(direct_url) and bool(json.loads(direct_url).get("dir_info", {}).get("editable"))


def flyt_layer_path(config: FlytConfig) -> str:
    """Cypress path of the layer with this flyt's package: its directory plus the flyt version."""
    return f"{config.squashfs_layer_dirs['flyt']}/flyt-{ytsaurus_flyt.__version__}.squashfs"


def _run_mksquashfs(
    rootfs_dir: str,
    output_path: str,
    compression: str,
) -> None:
    comp = compression.lower()
    if not shutil.which("mksquashfs"):
        logger.info("mksquashfs not found on the host; packing the SquashFS in a container")
        _run_mksquashfs_in_container(rootfs_dir, output_path, comp)
        return
    try:
        subprocess.run(
            ["mksquashfs", rootfs_dir, output_path, "-noappend", "-comp", comp],
            check=True,
            capture_output=True,
            text=True,
            timeout=3600,
        )
    except subprocess.CalledProcessError as exc:
        err = (exc.stderr or "") + (exc.stdout or "")
        raise RuntimeError(
            f"mksquashfs failed (compression={comp!r}). "
            "Install a squashfs-tools build that supports this compressor, or set squashfs_compression to one your mksquashfs supports.\n"
            f"{err}"
        ) from exc


def _run_mksquashfs_in_container(rootfs_dir: str, output_path: str, comp: str) -> None:
    out_path = os.path.abspath(output_path)
    out_dir = os.path.dirname(out_path)
    name = os.path.basename(out_path)
    os.makedirs(out_dir, exist_ok=True)
    script = (
        "set -e && "
        "apk add --no-cache squashfs-tools >/dev/null 2>&1 && "
        f"mksquashfs /rootfs /out/{name} -noappend -comp {comp}"
    )
    cmd = get_container_runtime_command() + [
        "run",
        "--rm",
        "-v",
        f"{os.path.abspath(rootfs_dir)}:/rootfs:ro",
        "-v",
        f"{out_dir}:/out",
        _MKSQUASHFS_IMAGE,
        "sh",
        "-c",
        script,
    ]
    run_expect_zero(cmd, timeout=3600, err_prefix=f"mksquashfs in a container failed (compression={comp!r})")


def _pip_install_target_in_container(
    python_version: str,
    wheel_dir: str,
    requirements: List[str],
    target_dir: str,
) -> None:
    wheel_dir = os.path.abspath(wheel_dir)
    target_dir = os.path.abspath(target_dir)
    os.makedirs(target_dir, exist_ok=True)
    image = python_slim_image(python_version)
    cmd = get_container_runtime_command() + [
        "run",
        "--rm",
        "--platform",
        LAYER_PLATFORM,
        "-v",
        f"{wheel_dir}:/wheels:ro",
        "-v",
        f"{target_dir}:/target",
        image,
        "python",
        "-m",
        "pip",
        "install",
        "--disable-pip-version-check",
        "--no-input",
        "--no-compile",
        "--no-index",
        "--find-links",
        "/wheels",
        "--target",
        "/target",
        *requirements,
    ]
    run_expect_zero(cmd, timeout=3600, err_prefix="pip install into layer (container) failed")


def _pyflink_home_in_container(python_version: str, pythonpath: str) -> str:
    pythonpath = os.path.abspath(pythonpath)
    image = python_slim_image(python_version)
    cmd = get_container_runtime_command() + [
        "run",
        "--rm",
        "--platform",
        LAYER_PLATFORM,
        "-e",
        "PYTHONPATH=/py",
        "-v",
        f"{pythonpath}:/py",
        image,
        "python",
        "-c",
        _PYFLINK_HOME_PY,
    ]
    proc = run_expect_zero(
        cmd,
        timeout=120,
        err_prefix="Could not locate pyflink in layer (container)",
    )
    return proc.stdout.strip()


def _install_python_via_uv(python_version: str, dest: str) -> None:
    """Put a relocatable CPython (python-build-standalone, installed by uv) into ``dest``."""
    dest = os.path.abspath(dest)
    os.makedirs(dest, exist_ok=True)
    # cp -RL: bin/python3 is a symlink, and the layer must not depend on the install directory.
    script = (
        f"set -e; uv python install --install-dir /tmp/u {shlex.quote(python_version)}; "
        'src="$(echo /tmp/u/*)"; '
        'for d in bin include lib; do if [ -e "$src/$d" ]; then cp -RL "$src/$d" /dist/; fi; done; '
        "chmod -R u+rwX /dist"
    )
    cmd = get_container_runtime_command() + [
        "run",
        "--rm",
        "--platform",
        LAYER_PLATFORM,
        "-v",
        f"{dest}:/dist",
        _UV_IMAGE,
        "sh",
        "-c",
        script,
    ]
    run_expect_zero(cmd, timeout=900, err_prefix=f"Installing CPython {python_version} with uv failed")
    if not os.path.isfile(os.path.join(dest, "bin", "python3")):
        raise RuntimeError("Bundled CPython is missing: no python-dist/bin/python3 after `uv python install`")


def _copy_jre_from_temurin(java_version: str, dest: str) -> None:
    """Copy the JRE of the ``eclipse-temurin:<N>-jre-jammy`` image, the one Flink's own images use, into ``dest``."""
    dest = os.path.abspath(dest)
    os.makedirs(dest, exist_ok=True)
    image = f"docker.io/library/eclipse-temurin:{java_version}-jre-jammy"
    script = "set -e && cp -RL /opt/java/openjdk/. /out/ && chmod -R u+rwX /out"
    cmd = get_container_runtime_command() + [
        "run",
        "--rm",
        "--platform",
        LAYER_PLATFORM,
        "-v",
        f"{dest}:/out",
        image,
        "sh",
        "-c",
        script,
    ]
    run_expect_zero(cmd, timeout=600, err_prefix=f"Copying the Temurin JRE {java_version} from its image failed")
    if not os.path.isfile(os.path.join(dest, "bin", "java")):
        raise RuntimeError("Bundled JRE is missing: no java/bin/java after the copy from eclipse-temurin")


def build_base_squashfs(config: FlytConfig, output_squashfs: str) -> None:
    """Build the base layer: ``python-dist/`` (CPython), ``java/`` (JRE), ``python-runtime/`` (PyFlink) and
    ``flink/``; pack to SquashFS. A local build, no cluster access."""
    py_ver = (config.runtime_python_version or "").strip()
    flink_version = config.flink_version.strip()
    java_version = base_layer_java_version(flink_version)

    with tempfile.TemporaryDirectory(prefix="flyt_rootfs_") as tmp:
        root = os.path.join(tmp, "rootfs")
        os.makedirs(root, exist_ok=True)
        rt_target = os.path.join(root, "python-runtime")
        wheels_dir = os.path.join(tmp, "wheels")
        os.makedirs(wheels_dir, exist_ok=True)

        packages = [f"apache-flink=={flink_version}"]
        download_runtime_wheels(
            packages,
            output_dir=wheels_dir,
            python_version=py_ver,
        )
        _pip_install_target_in_container(
            py_ver,
            wheels_dir,
            packages,
            rt_target,
        )
        container_pyflink = _pyflink_home_in_container(py_ver, rt_target)
        pyflink_home = os.path.join(rt_target, os.path.relpath(container_pyflink, "/py"))
        logger.info("PyFlink home (host): %s", pyflink_home)
        for sub in ("lib", "opt", "plugins", "log", "conf"):
            src = os.path.join(pyflink_home, sub)
            dst = os.path.join(root, "flink", sub)
            if os.path.isdir(src):
                shutil.copytree(src, dst, dirs_exist_ok=True)
                logger.info("Copied %s to %s", src, dst)
            else:
                logger.debug("Skipped %s (not a directory)", src)

        logger.info("Bundling CPython %s and Temurin JRE %s", py_ver, java_version)
        _install_python_via_uv(py_ver, os.path.join(root, "python-dist"))
        _copy_jre_from_temurin(java_version, os.path.join(root, "java"))

        os.makedirs(os.path.dirname(output_squashfs) or ".", exist_ok=True)
        _run_mksquashfs(root, output_squashfs, config.squashfs_compression)


def build_flyt_squashfs(config: FlytConfig, output_squashfs: str) -> None:
    """Build the flyt layer: this flyt's package in ``python-runtime/``, next to the base layer's packages."""
    package_dir = os.path.dirname(os.path.abspath(ytsaurus_flyt.__file__))
    with tempfile.TemporaryDirectory(prefix="flyt_rootfs_") as tmp:
        root = os.path.join(tmp, "rootfs")
        shutil.copytree(
            package_dir,
            os.path.join(root, "python-runtime", "ytsaurus_flyt"),
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        os.makedirs(os.path.dirname(output_squashfs) or ".", exist_ok=True)
        _run_mksquashfs(root, output_squashfs, config.squashfs_compression)


def _ensure_cypress_parent(yt_client: YtClient, cypress_path: str) -> None:
    parent = os.path.dirname(cypress_path.rstrip("/"))
    if parent and not yt_client.exists(parent):
        yt_client.mkdir(parent, recursive=True)


def upload_squashfs_layer(
    yt_client: YtClient,
    local_path: str,
    cypress_path: str,
) -> None:
    """Write SquashFS to Cypress and set ``@filesystem`` = ``squashfs`` (YT needs it to mount the layer)."""
    _ensure_cypress_parent(yt_client, cypress_path)

    with open(local_path, "rb") as f:
        yt_client.write_file(cypress_path, f)

    _set_filesystem_squashfs(yt_client, cypress_path)


def _build_unsquashfs_binary_docker(output_path: str) -> None:
    """Static ``unsquashfs`` via Alpine container (squashfs-tools from source)."""
    rt = get_container_runtime_command()
    out_path = os.path.abspath(output_path)
    out_dir = os.path.dirname(out_path)
    name = os.path.basename(out_path)
    os.makedirs(out_dir, exist_ok=True)

    build_script = (
        "set -e && "
        "apk add --no-cache build-base zlib-dev zlib-static lzo-dev lz4-dev xz-dev zstd-dev git >/dev/null 2>&1 && "
        "cd /tmp && "
        "git clone --depth 1 --branch 4.6.1 https://github.com/plougher/squashfs-tools.git && "
        "cd squashfs-tools/squashfs-tools && "
        "make LDFLAGS=-static unsquashfs -j$(nproc) && "
        f"cp unsquashfs /out/{name} && chmod +x /out/{name}"
    )
    cmd = rt + [
        "run",
        "--rm",
        "--platform",
        LAYER_PLATFORM,
        "-v",
        f"{out_dir}:/out",
        _MKSQUASHFS_IMAGE,
        "sh",
        "-c",
        build_script,
    ]
    run_expect_zero(
        cmd,
        timeout=1800,
        err_prefix="Could not build flyt_unsquashfs helper (docker/podman + network required)",
    )
    if not os.path.isfile(out_path):
        raise RuntimeError("Could not build flyt_unsquashfs helper: output binary missing after container build")


def unsquashfs_tool_path(config: FlytConfig) -> str:
    """Cypress path of the unsquashfs helper: next to the base layer it unpacks."""
    return f"{config.squashfs_layer_dirs['base']}/flyt_unsquashfs"


def ensure_unsquashfs_tool_remote(yt_client: YtClient, config: FlytConfig) -> str:
    remote_path = unsquashfs_tool_path(config)

    if yt_client.exists(remote_path):
        logger.info("Using the unsquashfs helper at %s", remote_path)
        return remote_path

    logger.info("Building and uploading unsquashfs helper to %s", remote_path)
    with tempfile.TemporaryDirectory(prefix="flyt_unsquashfs_") as tmp:
        local_path = os.path.join(tmp, "flyt_unsquashfs")
        _build_unsquashfs_binary_docker(local_path)
        _ensure_cypress_parent(yt_client, remote_path)
        with open(local_path, "rb") as f:
            yt_client.write_file(remote_path, f)

    logger.info("Uploaded unsquashfs helper to %s", remote_path)
    return remote_path


def _set_filesystem_squashfs(yt_client: YtClient, cypress_path: str) -> None:
    yt_client.set(cypress_path + "/@filesystem", "squashfs")


def ensure_base_layer(yt_client: YtClient, config: FlytConfig, *, force_rebuild: bool = False) -> str:
    """Return the Cypress path of the base layer (build and upload if missing)."""
    remote_path = base_layer_path(config)

    if yt_client.exists(remote_path):
        if not force_rebuild:
            logger.info("Using existing SquashFS layer at %s", remote_path)
            return remote_path
        logger.info("Rebuilding the SquashFS layer at %s", remote_path)

    logger.info("Building the base SquashFS layer...")
    with tempfile.TemporaryDirectory(prefix="flyt_squashfs_") as tmp:
        out_local = os.path.join(tmp, "base.squashfs")
        build_base_squashfs(config, out_local)
        upload_squashfs_layer(yt_client, out_local, remote_path)

    logger.info("Uploaded SquashFS layer to %s", remote_path)
    return remote_path


def ensure_flyt_layer(yt_client: YtClient, config: FlytConfig, *, force_rebuild: bool = False) -> str:
    """Return the Cypress path of the flyt layer (build and upload if missing)."""
    remote_path = flyt_layer_path(config)

    if yt_client.exists(remote_path):
        if not force_rebuild:
            logger.info("Using existing SquashFS layer at %s", remote_path)
            return remote_path

    with tempfile.TemporaryDirectory(prefix="flyt_squashfs_") as tmp:
        out_local = os.path.join(tmp, "flyt.squashfs")
        build_flyt_squashfs(config, out_local)
        upload_squashfs_layer(yt_client, out_local, remote_path)

    logger.info("Uploaded SquashFS layer to %s", remote_path)
    return remote_path


def squashfs_layer_paths(yt_client: YtClient, config: FlytConfig) -> List[str]:
    """Cypress paths of the profile's SquashFS layers, bottom layer first; they must be on the cluster. A flyt
    under development uploads its layer here, so that a run takes the code of the working copy."""
    layers: List[str] = []
    if not config.pre_built_layer_paths:
        layers.append(base_layer_path(config))
    if config.squashfs_layer_dirs.get("flyt"):
        if flyt_is_under_development():
            ensure_flyt_layer(yt_client, config, force_rebuild=True)
        layers.append(flyt_layer_path(config))
    for path in layers:
        if not yt_client.exists(path):
            raise LayerNotFoundError(f"SquashFS layer {path} is not on the cluster. Build it with `flyt build-layer`.")
    return layers
