"""Named flyt profiles: ~/.config/flyt/profiles/<name>.yaml and active profile."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Optional, Tuple

import yaml

from ytsaurus_flyt.config import FlytConfig

if TYPE_CHECKING:
    from yt.wrapper import YtClient

logger = logging.getLogger(__name__)

PROFILE_META_KEYS = frozenset({"proxy", "pool", "environment_path"})

# The cluster's environment: a Cypress document with profile fields every run on the cluster shares.
DEFAULT_ENVIRONMENT_PATH = "//sys/flink/environment"
ENVIRONMENT_VERSION = 1
# Keys of the document that are not profile fields. flyt_version is for launchers without a flyt of their own:
# the version of the flyt layer they take.
ENVIRONMENT_META_KEYS = frozenset({"version", "flyt_version"})
# Profile fields a cluster environment may not have, with what to use there.
PROFILE_ONLY_KEYS = {"base_flink_conf_path": "list the cluster's Flink options in flink_config"}

# Fields flyt no longer reads, with what replaces them; a profile that still has one is rejected.
REMOVED_PROFILE_KEYS = {
    "runtime_python_packages": "set flink_version for PyFlink, list other packages in user_deps",
    "cypress_base_path": "set wheel_cache_prefix to use --cache-wheel",
    "squashfs_layer_cache_prefix": "set squashfs_layer_dirs.base",
    "squashfs_tools_cache_prefix": "the unsquashfs helper lies next to the base layer in squashfs_layer_dirs.base",
    "squashfs_layer_delivery": "layers are unpacked in the sandbox, or mounted with pre_built_layer_paths",
    "python_bin": "the base layer bundles CPython; with a pre-built base set PYTHON_BIN in extra_environment",
    "java_home": "the base layer bundles a JRE; for another Java set JAVA_HOME in extra_environment",
    "embed_squashfs_layer_jar_basenames": "list the JARs in runtime_jar_basenames",
    "cluster_mode": "set the Flink option flyt.cluster-mode in flink_config",
    "discovery_timeout": "set the Flink option taskmanager.registration.timeout in flink_config, with a unit: 300 s",
    "flink_config_override": "the field is named flink_config",
}


def get_config_dir() -> Path:
    """Config root: FLYT_CONFIG_DIR or ~/.config/flyt (XDG-style)."""
    base = os.environ.get("FLYT_CONFIG_DIR", "").strip()
    if base:
        return Path(base).expanduser()
    return Path.home() / ".config" / "flyt"


def profiles_dir() -> Path:
    d = get_config_dir() / "profiles"
    d.mkdir(parents=True, exist_ok=True)
    return d


def active_profile_path() -> Path:
    return get_config_dir() / "active"


def profile_yaml_path(name: str) -> Path:
    return profiles_dir() / f"{name}.yaml"


def read_active_profile_name() -> Optional[str]:
    p = active_profile_path()
    if not p.is_file():
        return None
    try:
        raw = p.read_text(encoding="utf-8").strip()
        return raw or None
    except OSError:
        return None


def write_active_profile_name(name: Optional[str]) -> None:
    p = active_profile_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    if name:
        p.write_text(name + "\n", encoding="utf-8")
    elif p.exists():
        p.unlink()


def list_profile_names() -> list[str]:
    d = profiles_dir()
    if not d.is_dir():
        return []
    return sorted(p.stem for p in d.glob("*.yaml"))


def load_profile_dict(name: str) -> Dict[str, Any]:
    path = profile_yaml_path(name)
    if not path.is_file():
        raise FileNotFoundError(f"Profile not found: {name!r} ({path})")
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Invalid profile YAML (expected mapping): {path}")
    return data


def save_profile_dict(name: str, data: Dict[str, Any]) -> None:
    path = profile_yaml_path(name)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        yaml.safe_dump(
            data,
            f,
            default_flow_style=False,
            allow_unicode=True,
            sort_keys=False,
        )


def split_profile_meta(data: Dict[str, Any]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Split profile YAML into meta (proxy, pool, environment_path) and Flyt fields."""
    meta: Dict[str, Any] = {}
    flyt: Dict[str, Any] = {}
    for k, v in data.items():
        if k in PROFILE_META_KEYS:
            meta[k] = v
        else:
            flyt[k] = v
    return meta, flyt


def _reject_removed_fields(data: Dict[str, Any], source: str) -> None:
    removed = [f"{k}: {hint}" for k, hint in REMOVED_PROFILE_KEYS.items() if k in data]
    if removed:
        raise ValueError(f"{source} has fields flyt no longer reads. " + "; ".join(removed))


def _reject_profile_only_fields(data: Dict[str, Any], source: str) -> None:
    found = [f"{k}: {hint}" for k, hint in PROFILE_ONLY_KEYS.items() if k in data]
    if found:
        raise ValueError(f"{source} has fields only a profile may have. " + "; ".join(found))


def dict_to_flyt_config(data: Dict[str, Any]) -> FlytConfig:
    """Build FlytConfig from a dict (only known fields)."""
    _reject_removed_fields(data, "The profile")
    return FlytConfig(**{k: v for k, v in data.items() if k in FlytConfig.__dataclass_fields__})


def profile_dict_to_flyt_config(data: Dict[str, Any]) -> FlytConfig:
    """Full profile YAML dict to FlytConfig (meta keys stripped)."""
    _, flyt = split_profile_meta(data)
    unknown = sorted(set(flyt) - set(FlytConfig.__dataclass_fields__) - set(REMOVED_PROFILE_KEYS))
    if unknown:
        logger.warning("Ignoring unknown profile fields: %s", ", ".join(unknown))
    return dict_to_flyt_config(flyt)


def _is_empty_value(v: Any) -> bool:
    if v is None:
        return True
    if isinstance(v, str) and not v.strip():
        return True
    if isinstance(v, (list, dict)) and len(v) == 0:
        return True
    return False


def environment_path(profile: Dict[str, Any]) -> str:
    """Cypress path of the environment document a profile is laid over."""
    return (profile.get("environment_path") or "").strip() or DEFAULT_ENVIRONMENT_PATH


def load_environment(yt_client: YtClient, path: Optional[str]) -> Dict[str, Any]:
    """The cluster's environment document, ``{}`` when the cluster has none. ``path`` is the profile's
    ``environment_path``: it must exist, unlike the default one."""
    from yt.yson import yson_to_json  # noqa: PLC0415

    explicit = (path or "").strip()
    path = explicit or DEFAULT_ENVIRONMENT_PATH
    if not yt_client.exists(path):
        if explicit:
            raise ValueError(f"environment_path {path} does not exist on the cluster")
        return {}
    data = yson_to_json(yt_client.get(path))
    if not isinstance(data, dict):
        raise ValueError(f"Cluster environment {path} is not a mapping")
    if int(data.get("version", ENVIRONMENT_VERSION)) > ENVIRONMENT_VERSION:
        raise ValueError(f"Cluster environment {path} has version {data['version']}: it needs a newer flyt")
    _reject_removed_fields(data, f"Cluster environment {path}")
    _reject_profile_only_fields(data, f"Cluster environment {path}")
    return data


def apply_environment(environment: Dict[str, Any], profile: Dict[str, Any]) -> Dict[str, Any]:
    """The profile over the cluster's environment: its non-empty values win, mappings merge key by key."""
    out = {k: v for k, v in environment.items() if k not in ENVIRONMENT_META_KEYS}
    for k, v in profile.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = {**out[k], **v}
        elif k not in out or not _is_empty_value(v):
            out[k] = v
    return out


def environment_document(data: Dict[str, Any]) -> Dict[str, Any]:
    """Validate the fields of a cluster environment and return the document to store."""
    fields = {k: v for k, v in data.items() if k not in ENVIRONMENT_META_KEYS}
    _reject_removed_fields(fields, "The environment file")
    _reject_profile_only_fields(fields, "The environment file")
    unknown = sorted(set(fields) - set(FlytConfig.__dataclass_fields__))
    if unknown:
        raise ValueError(f"Not fields of a cluster environment: {unknown}")
    FlytConfig(**fields)
    return {**data, "version": ENVIRONMENT_VERSION}


def resolve_connection_from_profile(
    data: Dict[str, Any],
) -> Tuple[Optional[str], Optional[str]]:
    """Return proxy, pool from profile dict (each may be None)."""
    meta, _ = split_profile_meta(data)
    proxy = meta.get("proxy")
    pool = meta.get("pool")
    if isinstance(proxy, str):
        proxy = proxy.strip() or None
    if isinstance(pool, str):
        pool = pool.strip() or None
    return (
        proxy if isinstance(proxy, str) else None,
        pool if isinstance(pool, str) else None,
    )


def resolve_effective_profile_name(cli_profile: Optional[str]) -> Optional[str]:
    """CLI --profile or FLYT_PROFILE env, then active file."""
    name = (cli_profile or os.environ.get("FLYT_PROFILE") or "").strip()
    if name:
        return name
    return read_active_profile_name()
