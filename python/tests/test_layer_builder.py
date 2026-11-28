"""Tests for SquashFS layer naming and lookup."""

from unittest.mock import MagicMock

import pytest

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.layer_builder import (
    LayerNotFoundError,
    base_layer_java_version,
    base_layer_path,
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
