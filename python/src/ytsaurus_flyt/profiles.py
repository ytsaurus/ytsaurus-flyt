"""Named flyt profiles: ~/.config/flyt/profiles/<name>.yaml and active profile."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import yaml

from ytsaurus_flyt.config import FlytConfig

PROFILE_META_KEYS = frozenset({"proxy", "pool"})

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
    """Split profile YAML into meta (proxy, pool) and Flyt fields."""
    meta: Dict[str, Any] = {}
    flyt: Dict[str, Any] = {}
    for k, v in data.items():
        if k in PROFILE_META_KEYS:
            meta[k] = v
        else:
            flyt[k] = v
    return meta, flyt


def dict_to_flyt_config(data: Dict[str, Any]) -> FlytConfig:
    """Build FlytConfig from a dict (only known fields)."""
    removed = [f"{k}: {hint}" for k, hint in REMOVED_PROFILE_KEYS.items() if k in data]
    if removed:
        raise ValueError("The profile has fields flyt no longer reads. " + "; ".join(removed))
    return FlytConfig(**{k: v for k, v in data.items() if k in FlytConfig.__dataclass_fields__})


def profile_dict_to_flyt_config(data: Dict[str, Any]) -> FlytConfig:
    """Full profile YAML dict to FlytConfig (meta keys stripped)."""
    _, flyt = split_profile_meta(data)
    return dict_to_flyt_config(flyt)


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
