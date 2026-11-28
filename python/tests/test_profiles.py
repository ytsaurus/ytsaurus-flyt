"""Tests for ytsaurus_flyt.profiles."""

from pathlib import Path

import pytest

from ytsaurus_flyt.profiles import (
    profile_dict_to_flyt_config,
    resolve_connection_from_profile,
    resolve_effective_profile_name,
)


def test_profile_dict_to_flyt_config():
    d = {
        "proxy": "http://localhost:1",
        "pool": "default",
        "flink_version": "1.20.1",
        "runtime_python_version": "3.10",
        "squashfs_layer_dirs": {"base": "//home/flyt/layers/base"},
    }
    cfg = profile_dict_to_flyt_config(d)
    assert cfg.squashfs_layer_dirs == {"base": "//home/flyt/layers/base"}


def test_profile_with_removed_fields_is_rejected():
    with pytest.raises(ValueError, match="runtime_python_packages: set flink_version.*user_deps"):
        profile_dict_to_flyt_config({"proxy": "http://x", "runtime_python_packages": ["apache-flink==1.20.1"]})


def test_resolve_connection_from_profile():
    assert resolve_connection_from_profile({"proxy": "http://x", "pool": "p"}) == ("http://x", "p")


def test_resolve_effective_profile_name_env(monkeypatch, tmp_path: Path):
    """FLYT_PROFILE overrides active file."""
    monkeypatch.setenv("FLYT_PROFILE", "from-env")
    assert resolve_effective_profile_name(None) == "from-env"

    monkeypatch.delenv("FLYT_PROFILE", raising=False)
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    active = tmp_path / "active"
    active.write_text("from-file\n", encoding="utf-8")
    assert resolve_effective_profile_name(None) == "from-file"

    assert resolve_effective_profile_name("cli") == "cli"
