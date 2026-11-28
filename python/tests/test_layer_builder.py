"""Tests for SquashFS layer naming and lookup."""

from unittest.mock import MagicMock

import pytest

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.layer_builder import (
    LayerNotFoundError,
    base_layer_java_version,
    base_layer_path,
    ensure_base_layer,
    squashfs_layer_paths,
)

BASE = dict(squashfs_layer_dirs={"base": "//home/flyt/layers/base"}, flink_version="1.20.1")


def test_base_layer_is_named_by_the_versions_inside():
    cfg = FlytConfig(**BASE, runtime_python_version="3.10")
    assert base_layer_path(cfg) == "//home/flyt/layers/base/base-v1-flink-1.20.1-py3.10.squashfs"


def test_base_layer_path_needs_the_versions():
    with pytest.raises(ValueError, match="runtime_python_version"):
        base_layer_path(FlytConfig(**BASE))


def test_pre_built_base_has_no_flyt_layer():
    with pytest.raises(ValueError, match="pre_built_layer_paths"):
        base_layer_path(FlytConfig(pre_built_layer_paths=["//porto/base"]))


def test_java_version_follows_the_flink_major():
    assert base_layer_java_version("1.20.1") == "11"
    assert base_layer_java_version("2.3.0") == "17"


def test_layers_of_a_run_must_be_on_the_cluster():
    cfg = FlytConfig(**BASE, runtime_python_version="3.10")
    yt = MagicMock()
    yt.exists.return_value = True
    assert squashfs_layer_paths(yt, cfg) == [base_layer_path(cfg)]
    yt.exists.return_value = False
    with pytest.raises(LayerNotFoundError, match="flyt build-layer"):
        squashfs_layer_paths(yt, cfg)


def test_pre_built_base_brings_no_squashfs_layers():
    assert squashfs_layer_paths(MagicMock(), FlytConfig(pre_built_layer_paths=["//porto/base"])) == []


def test_base_layer_is_built_only_when_missing_or_forced(monkeypatch):
    from ytsaurus_flyt import layer_builder

    cfg = FlytConfig(**BASE, runtime_python_version="3.10")
    built, uploaded = [], []
    monkeypatch.setattr(layer_builder, "build_base_squashfs", lambda _cfg, out: built.append(out))
    monkeypatch.setattr(layer_builder, "upload_squashfs_layer", lambda _yt, _local, remote: uploaded.append(remote))
    yt = MagicMock()
    yt.exists.return_value = True
    assert ensure_base_layer(yt, cfg) == base_layer_path(cfg)
    assert built == []
    ensure_base_layer(yt, cfg, force_rebuild=True)
    yt.exists.return_value = False
    ensure_base_layer(yt, cfg)
    assert uploaded == [base_layer_path(cfg)] * 2
    yt.remove.assert_not_called()  # the upload overwrites: the layer is never missing in between
