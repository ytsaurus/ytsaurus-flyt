"""Tests for ytsaurus_flyt.profiles."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from ytsaurus_flyt.profiles import (
    apply_environment,
    load_environment,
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
    with pytest.raises(ValueError, match="cluster_mode: set the Flink option flyt.cluster-mode"):
        profile_dict_to_flyt_config({"proxy": "http://x", "cluster_mode": "application"})
    with pytest.raises(ValueError, match="discovery_timeout: set the Flink option taskmanager.registration.timeout"):
        profile_dict_to_flyt_config({"proxy": "http://x", "discovery_timeout": 120})
    with pytest.raises(ValueError, match="flink_config_override: the field is named flink_config"):
        profile_dict_to_flyt_config({"proxy": "http://x", "flink_config_override": {}})


def test_unknown_profile_fields_are_reported(caplog):
    with caplog.at_level("WARNING"):
        profile_dict_to_flyt_config({"proxy": "http://x", "flink_verson": "1.20.1"})
    assert "Ignoring unknown profile fields: flink_verson" in caplog.text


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


def test_load_environment_reads_the_document_and_checks_it():
    yt = MagicMock()
    yt.exists.return_value = False
    assert load_environment(yt, None) == {}
    yt.exists.assert_called_once_with("//sys/flink/environment")
    with pytest.raises(ValueError, match="//home/e does not exist"):
        load_environment(yt, "//home/e")  # the profile's own path must be there
    yt.exists.return_value = True
    yt.get.return_value = {"flink_version": "1.20.1"}
    assert load_environment(yt, "//home/e") == {"flink_version": "1.20.1"}
    yt.get.assert_called_once_with("//home/e")
    # a removed field is reported against the document, not the profile
    yt.get.return_value = {"python_bin": "/usr/bin/python3"}
    with pytest.raises(ValueError, match="Cluster environment //home/e has fields flyt no longer reads"):
        load_environment(yt, "//home/e")
    yt.get.return_value = {"version": 2}
    with pytest.raises(ValueError, match="needs a newer flyt"):
        load_environment(yt, "//home/e")
    # the Flink configuration file is a field of a profile only
    yt.get.return_value = {"base_flink_conf_path": "//home/conf.yaml"}
    with pytest.raises(ValueError, match="Cluster environment //home/e has fields only a profile may have"):
        load_environment(yt, "//home/e")


def test_apply_environment_lets_the_profile_win_and_merges_mappings():
    environment = {
        "version": 1,
        "flyt_version": "0.3.1",
        "flink_version": "1.20.1",
        "squashfs_layer_dirs": {"base": "//b"},
    }
    profile = {
        "proxy": "http://x",
        "flink_version": "1.20.2",
        "squashfs_layer_dirs": {"flyt": "//f"},
        "jar_scan_folder": "",
    }
    assert apply_environment(environment, profile) == {
        "proxy": "http://x",
        "flink_version": "1.20.2",
        "squashfs_layer_dirs": {"base": "//b", "flyt": "//f"},
        "jar_scan_folder": "",
    }
