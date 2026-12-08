"""Build and upload SquashFS runtime layers for Vanilla operations."""

from __future__ import annotations

import contextlib
import dataclasses
import json
import logging
import os
import shlex
import shutil
import subprocess
import tempfile
import uuid
from importlib.metadata import PackageNotFoundError, distribution, distributions
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional

import ytsaurus_flyt
from ytsaurus_flyt.config import FlytConfig, package_name, require_layer_config
from ytsaurus_flyt.container_runtime import (
    LAYER_PLATFORM,
    get_container_runtime_command,
    python_slim_image,
    run_expect_zero,
)
from ytsaurus_flyt.run_script import bootstrap_script
from ytsaurus_flyt.wheel_utils import CONSTRAINTS_FILE, download_runtime_wheels

if TYPE_CHECKING:
    from yt.wrapper import YtClient

logger = logging.getLogger(__name__)

# Part of the base layer's file name: bump when its layout changes, so older flyt versions keep their file.
BASE_LAYER_VERSION = 1


# Packages flyt's in-job code imports (the job entry point, the SQL runner); the flyt layer takes their Python
# files from this installation, next to flyt's own package. They must work without their compiled extensions,
# which belong to the client's interpreter (PyYAML falls back to its pure-Python parser).
FLYT_JOB_PACKAGES = ("PyYAML", "sqlparse")

# Node attributes: the packages of a base layer, and what a user_deps layer was built from.
BASE_PACKAGES_ATTRIBUTE = "flyt_packages"
USER_DEPS_ATTRIBUTE = "flyt_user_deps"


class LayerNotFoundError(RuntimeError):
    """A SquashFS layer of the profile is not on the cluster, or is not what the profile describes."""


_MKSQUASHFS_IMAGE = "docker.io/library/alpine:3.19"
# Glibc with a shell and CA certificates (the distroless ``:latest`` has only the uv binary).
_UV_IMAGE = "ghcr.io/astral-sh/uv:bookworm-slim"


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


def flyt_bootstrap_path(config: FlytConfig) -> str:
    """Cypress path of this flyt's job command (``run_scripts/bootstrap.sh``), next to its layer: an operation
    ships it as a file and runs it."""
    return f"{config.squashfs_layer_dirs['flyt']}/flyt-bootstrap-{ytsaurus_flyt.__version__}.sh"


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
        "--constraint",
        f"/wheels/{CONSTRAINTS_FILE}",
        "--target",
        "/target",
        *requirements,
    ]
    run_expect_zero(cmd, timeout=3600, err_prefix="pip install into layer (container) failed")


def _install_python_via_uv(python_version: str, dest: str) -> None:
    """Put a relocatable CPython (python-build-standalone, installed by uv) into ``dest``."""
    dest = os.path.abspath(dest)
    os.makedirs(dest, exist_ok=True)
    # cp -RL: bin/python3 is a symlink, and the layer must not depend on the install directory.
    # uv names the installation: its directory may hold more than one entry (a link for the minor version).
    script = (
        f"set -e; export UV_PYTHON_INSTALL_DIR=/tmp/u; uv python install {shlex.quote(python_version)}; "
        f'src="$(dirname "$(dirname "$(readlink -f "$(uv python find {shlex.quote(python_version)})")")")"; '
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


def _installed_packages(target_dir: str) -> List[str]:
    """``name==version`` of every distribution installed into ``target_dir``."""
    return sorted(f"{package_name(d.metadata['Name'])}=={d.version}" for d in distributions(path=[target_dir]))


def build_base_squashfs(config: FlytConfig, output_squashfs: str) -> List[str]:
    """Build the base layer: ``python-dist/`` (CPython), ``java/`` (JRE), ``python-runtime/`` (PyFlink, with
    Flink's distribution inside it); pack to SquashFS. A local build, no cluster access. Returns the packages of
    ``python-runtime/``."""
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

        logger.info("Bundling CPython %s and Temurin JRE %s", py_ver, java_version)
        _install_python_via_uv(py_ver, os.path.join(root, "python-dist"))
        _copy_jre_from_temurin(java_version, os.path.join(root, "java"))

        os.makedirs(os.path.dirname(output_squashfs) or ".", exist_ok=True)
        _run_mksquashfs(root, output_squashfs, config.squashfs_compression)
        return _installed_packages(rt_target)


def build_user_deps_squashfs(config: FlytConfig, base_packages: List[str], output_squashfs: str) -> None:
    """Build the user_deps layer: the profile's packages in ``python-runtime/``, at the versions of
    ``base_packages`` where they overlap and without the distributions the base layer already has."""
    py_ver = (config.runtime_python_version or "").strip()
    if not py_ver:
        raise ValueError("runtime_python_version is required to build the user_deps layer.")
    packages = config.user_deps["runtime_python_packages"]

    with tempfile.TemporaryDirectory(prefix="flyt_rootfs_") as tmp:
        root = os.path.join(tmp, "rootfs")
        rt_target = os.path.join(root, "python-runtime")
        wheels_dir = os.path.join(tmp, "wheels")
        os.makedirs(wheels_dir, exist_ok=True)

        try:
            download_runtime_wheels(packages, output_dir=wheels_dir, python_version=py_ver, constraints=base_packages)
        except RuntimeError as e:
            raise RuntimeError(
                "Could not collect user_deps.runtime_python_packages. The base layer's packages are pip "
                f"constraints, so a package it has keeps its version there.\n{e}"
            ) from e
        _pip_install_target_in_container(py_ver, wheels_dir, packages, rt_target)
        in_base = set(base_packages)
        for dist in distributions(path=[rt_target]):
            if f"{package_name(dist.metadata['Name'])}=={dist.version}" in in_base:
                logger.info("Already in the base layer: %s %s", dist.metadata["Name"], dist.version)
                for file in dist.files or []:
                    path = dist.locate_file(file)
                    if os.path.isfile(path):
                        os.remove(path)

        os.makedirs(os.path.dirname(output_squashfs) or ".", exist_ok=True)
        _run_mksquashfs(root, output_squashfs, config.squashfs_compression)


def build_flyt_squashfs(config: FlytConfig, output_squashfs: str) -> None:
    """Build the flyt layer: this flyt's package and :data:`FLYT_JOB_PACKAGES` in ``python-runtime/``, next to
    the base layer's packages."""
    package_dir = os.path.dirname(os.path.abspath(ytsaurus_flyt.__file__))
    with tempfile.TemporaryDirectory(prefix="flyt_rootfs_") as tmp:
        root = os.path.join(tmp, "rootfs")
        rt_target = os.path.join(root, "python-runtime")
        shutil.copytree(
            package_dir,
            os.path.join(rt_target, "ytsaurus_flyt"),
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        for name in FLYT_JOB_PACKAGES:
            dist = distribution(name)
            for file in dist.files or []:
                # Files of site-packages only (nothing from bin/), and no extensions built for this interpreter.
                if ".." not in file.parts and "__pycache__" not in file.parts and file.suffix not in (".so", ".pyd"):
                    dst = os.path.join(rt_target, *file.parts)
                    os.makedirs(os.path.dirname(dst), exist_ok=True)
                    shutil.copy2(dist.locate_file(file), dst)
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
    attributes: Optional[Dict[str, Any]] = None,
) -> None:
    """Write SquashFS to Cypress and set ``@filesystem`` = ``squashfs`` (YT needs it to mount the layer) and
    ``attributes``. One transaction: an interrupted rewrite must not leave new bytes under the old attributes."""
    _ensure_cypress_parent(yt_client, cypress_path)

    with yt_client.Transaction():
        with open(local_path, "rb") as f:
            yt_client.write_file(cypress_path, f)
        _set_filesystem_squashfs(yt_client, cypress_path)
        for name, value in (attributes or {}).items():
            yt_client.set(f"{cypress_path}/@{name}", value)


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
        packages = build_base_squashfs(config, out_local)
        upload_squashfs_layer(yt_client, out_local, remote_path, {BASE_PACKAGES_ATTRIBUTE: packages})

    logger.info("Uploaded SquashFS layer to %s", remote_path)
    return remote_path


def ensure_flyt_layer(yt_client: YtClient, config: FlytConfig, *, force_rebuild: bool = False) -> str:
    """Return the Cypress path of the flyt layer (build and upload if missing)."""
    remote_path = flyt_layer_path(config)
    bootstrap_path = flyt_bootstrap_path(config)

    rebuild = force_rebuild or not yt_client.exists(remote_path)
    if rebuild:
        with tempfile.TemporaryDirectory(prefix="flyt_squashfs_") as tmp:
            out_local = os.path.join(tmp, "flyt.squashfs")
            build_flyt_squashfs(config, out_local)
            upload_squashfs_layer(yt_client, out_local, remote_path)
        logger.info("Uploaded SquashFS layer to %s", remote_path)
    else:
        logger.info("Using existing SquashFS layer at %s", remote_path)
    # A layer that an earlier flyt of this version built has no job command next to it yet.
    if rebuild or not yt_client.exists(bootstrap_path):
        yt_client.write_file(bootstrap_path, bootstrap_script().encode("utf-8"))
    return remote_path


@contextlib.contextmanager
def working_copy_flyt_layer(yt_client: YtClient, config: FlytConfig) -> Iterator[FlytConfig]:
    """The flyt layer of a flyt under development: built from the working copy into a temporary Cypress directory,
    which is the flyt layer directory of the returned config; removed on exit. The layers of that version on the
    cluster, a released one among them, stay as they are, and runs of other working copies do not meet."""
    tmp_dir = f"//tmp/flyt_{uuid.uuid4().hex[:12]}"
    run_config = dataclasses.replace(config, squashfs_layer_dirs={**config.squashfs_layer_dirs, "flyt": tmp_dir})
    try:
        ensure_flyt_layer(yt_client, run_config)
        yield run_config
    finally:
        try:
            yt_client.remove(tmp_dir, recursive=True, force=True)
        except Exception:
            logger.warning("Failed to clean up temp dir %s", tmp_dir, exc_info=True)


def _base_packages(yt_client: YtClient, config: FlytConfig) -> Optional[List[str]]:
    """Packages of the base layer a user_deps layer is built over; ``None`` when flyt's base has no list."""
    if config.pre_built_layer_paths:
        return []
    packages = yt_client.get_attribute(base_layer_path(config), BASE_PACKAGES_ATTRIBUTE, default=None)
    return None if packages is None else sorted(str(p) for p in packages)


def user_deps_description(config: FlytConfig, base_packages: List[str]) -> Dict[str, Any]:
    """What a user_deps layer is built from; kept on its node to tell a stale layer from the profile's.
    The base's packages are part of it: a rebuilt base may bring other versions under the same path."""
    base = config.pre_built_layer_paths or [base_layer_path(config)]
    return {
        "runtime_python_packages": sorted(config.user_deps["runtime_python_packages"]),
        "runtime_python_version": (config.runtime_python_version or "").strip(),
        "base": list(base),
        "base_packages": list(base_packages),
    }


def user_deps_layer_is_current(yt_client: YtClient, config: FlytConfig) -> bool:
    path = config.user_deps["layer_path"]
    base_packages = _base_packages(yt_client, config)
    if base_packages is None or not yt_client.exists(path):
        return False
    built_from = yt_client.get_attribute(path, USER_DEPS_ATTRIBUTE, default=None)
    return built_from == user_deps_description(config, base_packages)


def ensure_user_deps_layer(yt_client: YtClient, config: FlytConfig, *, force_rebuild: bool = False) -> str:
    """Return the Cypress path of the user_deps layer (build and upload unless it matches the profile)."""
    remote_path = config.user_deps["layer_path"]

    if not force_rebuild and user_deps_layer_is_current(yt_client, config):
        logger.info("Using existing SquashFS layer at %s", remote_path)
        return remote_path

    base_packages = _base_packages(yt_client, config)
    if base_packages is None:
        # --force: a base built before flyt recorded its packages is on the cluster, and is skipped without it
        raise ValueError(
            f"No base layer with its package list at {base_layer_path(config)}: flyt build-layer base --force"
        )
    description = user_deps_description(config, base_packages)

    logger.info("Building the user_deps SquashFS layer...")
    with tempfile.TemporaryDirectory(prefix="flyt_squashfs_") as tmp:
        out_local = os.path.join(tmp, "user_deps.squashfs")
        build_user_deps_squashfs(config, base_packages, out_local)
        upload_squashfs_layer(yt_client, out_local, remote_path, {USER_DEPS_ATTRIBUTE: description})

    logger.info("Uploaded SquashFS layer to %s", remote_path)
    return remote_path


def squashfs_layer_paths(yt_client: YtClient, config: FlytConfig) -> List[str]:
    """Cypress paths of the profile's SquashFS layers, bottom layer first; they must be on the cluster. The last
    one is the flyt layer: a flyt under development runs with :func:`working_copy_flyt_layer` instead."""
    layers: List[str] = []
    must_exist: List[str] = []
    if not config.pre_built_layer_paths:
        layers.append(base_layer_path(config))
        must_exist.append(layers[-1])
    if config.user_deps:
        if not user_deps_layer_is_current(yt_client, config):
            raise LayerNotFoundError(
                f"SquashFS layer {config.user_deps['layer_path']} is missing or was built from other packages or "
                "over another base than the profile's. Build it with `flyt build-layer user_deps`."
            )
        layers.append(config.user_deps["layer_path"])
    layers.append(flyt_layer_path(config))
    if not flyt_is_under_development():
        must_exist += [layers[-1], flyt_bootstrap_path(config)]
    for path in must_exist:
        if not yt_client.exists(path):
            raise LayerNotFoundError(f"{path} is not on the cluster. Build the layers with `flyt build-layer`.")
    return layers
