"""Tests for SquashFS layer naming, lookup and the flyt layer."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import ytsaurus_flyt
from ytsaurus_flyt import layer_builder
from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.layer_builder import (
    LayerNotFoundError,
    base_layer_java_version,
    base_layer_path,
    build_flyt_squashfs,
    ensure_base_layer,
    flyt_is_under_development,
    flyt_layer_path,
    squashfs_layer_paths,
)

DIRS = {"base": "//home/flyt/layers/base", "flyt": "//home/flyt/layers/flyt"}
BASE = dict(squashfs_layer_dirs=DIRS, flink_version="1.20.1")


def test_base_layer_is_named_by_the_versions_inside():
    cfg = FlytConfig(**BASE, runtime_python_version="3.10")
    assert base_layer_path(cfg) == "//home/flyt/layers/base/base-v1-flink-1.20.1-py3.10.squashfs"


def test_base_layer_path_needs_the_versions():
    with pytest.raises(ValueError, match="runtime_python_version"):
        base_layer_path(FlytConfig(**BASE))


def test_pre_built_base_has_no_flyt_built_base_layer():
    with pytest.raises(ValueError, match="pre_built_layer_paths"):
        base_layer_path(FlytConfig(pre_built_layer_paths=["//porto/base"]))


def test_java_version_follows_the_flink_major():
    assert base_layer_java_version("1.20.1") == "11"
    assert base_layer_java_version("2.3.0") == "17"


def test_flyt_layer_is_named_by_the_flyt_version(monkeypatch):
    monkeypatch.setattr(ytsaurus_flyt, "__version__", "0.3.1")
    assert flyt_layer_path(FlytConfig(**BASE)) == "//home/flyt/layers/flyt/flyt-0.3.1.squashfs"


@pytest.mark.parametrize("version", ["0.3.1.dev0", "0.0.0+unknown"])
def test_dev_and_unknown_versions_are_under_development(monkeypatch, version):
    monkeypatch.setattr(ytsaurus_flyt, "__version__", version)
    assert flyt_is_under_development()


@pytest.mark.parametrize(
    "direct_url, expected",
    [
        (None, False),  # installed from an index
        ('{"url": "file:///src", "dir_info": {"editable": true}}', True),
        ('{"url": "file:///src", "dir_info": {}}', False),
    ],
)
def test_a_release_version_is_under_development_only_when_installed_editable(monkeypatch, direct_url, expected):
    monkeypatch.setattr(ytsaurus_flyt, "__version__", "0.3.1")
    monkeypatch.setattr(layer_builder, "distribution", lambda _name: MagicMock(read_text=lambda _f: direct_url))
    assert flyt_is_under_development() is expected


def test_released_layers_of_a_run_must_be_on_the_cluster(monkeypatch):
    monkeypatch.setattr(layer_builder, "flyt_is_under_development", lambda: False)
    cfg = FlytConfig(**BASE, runtime_python_version="3.10")
    yt = MagicMock()
    yt.exists.return_value = True
    assert squashfs_layer_paths(yt, cfg) == [base_layer_path(cfg), flyt_layer_path(cfg)]
    yt.exists.return_value = False
    with pytest.raises(LayerNotFoundError, match="flyt build-layer"):
        squashfs_layer_paths(yt, cfg)


def test_a_flyt_under_development_runs_with_a_layer_of_its_own(monkeypatch):
    monkeypatch.setattr(ytsaurus_flyt, "__version__", "0.3.1")
    monkeypatch.setattr(layer_builder, "flyt_is_under_development", lambda: True)
    monkeypatch.setattr(layer_builder, "build_flyt_squashfs", lambda _cfg, _out: None)
    uploaded = []
    monkeypatch.setattr(layer_builder, "upload_squashfs_layer", lambda _yt, _local, remote: uploaded.append(remote))
    cfg = FlytConfig(**BASE, runtime_python_version="3.10")
    yt = MagicMock()
    yt.exists.side_effect = lambda path: path == base_layer_path(cfg)
    # the layer of that version on the cluster is neither required nor written
    assert squashfs_layer_paths(yt, cfg) == [base_layer_path(cfg), flyt_layer_path(cfg)]
    with layer_builder.working_copy_flyt_layer(yt, cfg) as run_cfg:
        tmp_dir = run_cfg.squashfs_layer_dirs["flyt"]
        assert tmp_dir.startswith("//tmp/flyt_") and run_cfg.squashfs_layer_dirs["base"] == DIRS["base"]
        assert uploaded == [f"{tmp_dir}/flyt-0.3.1.squashfs"]
        yt.remove.assert_not_called()
    yt.remove.assert_called_once_with(tmp_dir, recursive=True, force=True)
    with layer_builder.working_copy_flyt_layer(yt, cfg) as other_run:
        assert other_run.squashfs_layer_dirs["flyt"] != tmp_dir


def test_pre_built_base_takes_the_flyt_layer_only_when_its_directory_is_set(monkeypatch):
    monkeypatch.setattr(layer_builder, "flyt_is_under_development", lambda: False)
    assert squashfs_layer_paths(MagicMock(), FlytConfig(pre_built_layer_paths=["//porto/base"])) == []
    cfg = FlytConfig(pre_built_layer_paths=["//porto/base"], squashfs_layer_dirs={"flyt": "//home/flyt/layers/flyt"})
    assert squashfs_layer_paths(MagicMock(), cfg) == [flyt_layer_path(cfg)]


def test_flyt_layer_holds_the_package_with_its_job_scripts(monkeypatch, tmp_path):
    packed = {}

    def fake_mksquashfs(rootfs_dir, output_path, compression):
        package = tmp_path.joinpath(rootfs_dir, "python-runtime", "ytsaurus_flyt")
        packed["files"] = sorted(str(p.relative_to(package)) for p in package.rglob("*") if p.is_file())

    monkeypatch.setattr(layer_builder, "_run_mksquashfs", fake_mksquashfs)
    build_flyt_squashfs(FlytConfig(), str(tmp_path / "flyt.squashfs"))
    assert "run_scripts/application/flyt_job_helper.py" in packed["files"]
    assert "run_scripts/minicluster/flyt_minicluster.py" in packed["files"]
    assert not any("__pycache__" in f for f in packed["files"])


@pytest.mark.parametrize(
    "module", ["run_scripts.application.flyt_job_helper", "run_scripts.minicluster.flyt_minicluster"]
)
def test_job_scripts_import_with_the_standard_library_only(module):
    # -S: no site-packages, as in a layer that holds nothing but PyFlink
    src = Path(layer_builder.__file__).parent.parent
    code = f"import sys; sys.path.insert(0, {str(src)!r}); import ytsaurus_flyt.{module}"
    result = subprocess.run([sys.executable, "-S", "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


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
