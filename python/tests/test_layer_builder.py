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
from ytsaurus_flyt.run_script import bootstrap_script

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
    # the job command of the flyt layer is checked with it
    yt.exists.side_effect = lambda path: path.endswith(".squashfs")
    with pytest.raises(LayerNotFoundError, match="flyt-bootstrap-"):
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
        yt.write_file.assert_called_once_with(f"{tmp_dir}/flyt-bootstrap-0.3.1.sh", bootstrap_script().encode())
        yt.remove.assert_not_called()
    yt.remove.assert_called_once_with(tmp_dir, recursive=True, force=True)
    with layer_builder.working_copy_flyt_layer(yt, cfg) as other_run:
        assert other_run.squashfs_layer_dirs["flyt"] != tmp_dir


def test_pre_built_base_takes_the_flyt_layer(monkeypatch):
    monkeypatch.setattr(layer_builder, "flyt_is_under_development", lambda: False)
    cfg = FlytConfig(pre_built_layer_paths=["//porto/base"], squashfs_layer_dirs={"flyt": "//home/flyt/layers/flyt"})
    assert squashfs_layer_paths(MagicMock(), cfg) == [flyt_layer_path(cfg)]


def test_flyt_layer_holds_the_package_with_its_job_scripts(monkeypatch, tmp_path):
    packed = {}

    def fake_mksquashfs(rootfs_dir, output_path, compression):
        runtime = tmp_path.joinpath(rootfs_dir, "python-runtime")
        packed["files"] = sorted(str(p.relative_to(runtime)) for p in runtime.rglob("*") if p.is_file())
        # the job entry point and the SQL runner import from the layer alone; PyYAML without its C extension
        code = (
            f"import sys; sys.path.insert(0, {str(runtime)!r}); "
            "import sqlparse, yaml, ytsaurus_flyt.job, ytsaurus_flyt.sql_runner; assert not yaml.__with_libyaml__"
        )
        packed["import"] = subprocess.run([sys.executable, "-S", "-c", code], capture_output=True, text=True)

    monkeypatch.setattr(layer_builder, "_run_mksquashfs", fake_mksquashfs)
    build_flyt_squashfs(FlytConfig(), str(tmp_path / "flyt.squashfs"))
    assert "ytsaurus_flyt/run_scripts/application/flyt_job_helper.py" in packed["files"]
    assert "ytsaurus_flyt/run_scripts/minicluster/flyt_minicluster.py" in packed["files"]
    assert "ytsaurus_flyt/sql_runner.py" in packed["files"]
    assert "ytsaurus_flyt/run_scripts/bootstrap.sh" in packed["files"]
    assert "sqlparse/__init__.py" in packed["files"] and "yaml/__init__.py" in packed["files"]
    assert not any("__pycache__" in f or f.startswith("bin/") or f.endswith(".so") for f in packed["files"])
    assert packed["import"].returncode == 0, packed["import"].stderr


@pytest.mark.parametrize(
    "module", ["run_scripts.application.flyt_job_helper", "run_scripts.minicluster.flyt_minicluster"]
)
def test_job_scripts_import_with_the_standard_library_only(module):
    # -S: no site-packages, as in a layer that holds nothing but PyFlink
    src = Path(layer_builder.__file__).parent.parent
    code = f"import sys; sys.path.insert(0, {str(src)!r}); import ytsaurus_flyt.{module}"
    result = subprocess.run([sys.executable, "-S", "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


USER_DEPS = {"layer_path": "//home/team/deps.squashfs", "runtime_python_packages": ["requests==2.32.3", "attrs"]}


def _dist(target: Path, name: str, version: str, files: dict) -> None:
    info = target / f"{name}-{version}.dist-info"
    info.mkdir(parents=True)
    (info / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n")
    record = [f"{info.name}/METADATA,,", f"{info.name}/RECORD,,"]
    for rel, text in files.items():
        (target / rel).parent.mkdir(parents=True, exist_ok=True)
        (target / rel).write_text(text)
        record.append(f"{rel},,")
    (info / "RECORD").write_text("\n".join(record) + "\n")


def test_user_deps_layer_drops_what_the_base_layer_already_has(monkeypatch, tmp_path):
    seen = {}

    def fake_wheels(packages, output_dir, python_version, constraints):
        seen["wheels"] = (list(packages), python_version, list(constraints))

    def fake_install(python_version, wheel_dir, requirements, target_dir):
        _dist(Path(target_dir), "requests", "2.32.3", {"requests/__init__.py": "x"})
        _dist(Path(target_dir), "Typing_Extensions", "4.12.0", {"typing_extensions.py": "x"})
        _dist(Path(target_dir), "attrs", "24.1.0", {"attr/__init__.py": "x"})

    def fake_mksquashfs(rootfs_dir, output_path, compression):
        runtime = Path(rootfs_dir) / "python-runtime"
        seen["files"] = sorted(str(p.relative_to(runtime)) for p in runtime.rglob("*.py"))

    monkeypatch.setattr(layer_builder, "download_runtime_wheels", fake_wheels)
    monkeypatch.setattr(layer_builder, "_pip_install_target_in_container", fake_install)
    monkeypatch.setattr(layer_builder, "_run_mksquashfs", fake_mksquashfs)
    cfg = FlytConfig(**BASE, runtime_python_version="3.10", user_deps=USER_DEPS)
    base_packages = ["attrs==23.0.0", "typing-extensions==4.12.0"]
    layer_builder.build_user_deps_squashfs(cfg, base_packages, str(tmp_path / "deps.squashfs"))
    # the base layer's versions constrain the build; only what it lacks at that version stays
    assert seen["wheels"] == (["requests==2.32.3", "attrs"], "3.10", base_packages)
    assert seen["files"] == ["attr/__init__.py", "requests/__init__.py"]


def test_installed_packages_are_listed_by_normalized_name(tmp_path):
    _dist(tmp_path, "Apache_Flink", "1.20.1", {})
    _dist(tmp_path, "py4j", "0.10.9.7", {})
    assert layer_builder._installed_packages(str(tmp_path)) == ["apache-flink==1.20.1", "py4j==0.10.9.7"]


BASE_PACKAGES = ["apache-flink==1.20.1", "numpy==1.24.4"]


def _yt_with_layer(attribute, base_packages=BASE_PACKAGES):
    yt = MagicMock()
    yt.exists.return_value = True
    yt.get_attribute.side_effect = lambda _path, name, default=None: (
        base_packages if name == "flyt_packages" else attribute
    )
    return yt


def test_user_deps_layer_goes_between_base_and_flyt_when_it_matches_the_profile(monkeypatch):
    monkeypatch.setattr(layer_builder, "flyt_is_under_development", lambda: False)
    cfg = FlytConfig(**BASE, runtime_python_version="3.10", user_deps=USER_DEPS)
    description = layer_builder.user_deps_description(cfg, BASE_PACKAGES)
    assert description == {
        "runtime_python_packages": ["attrs", "requests==2.32.3"],
        "runtime_python_version": "3.10",
        "base": [base_layer_path(cfg)],
        "base_packages": BASE_PACKAGES,
    }
    assert squashfs_layer_paths(_yt_with_layer(description), cfg) == [
        base_layer_path(cfg),
        "//home/team/deps.squashfs",
        flyt_layer_path(cfg),
    ]


@pytest.mark.parametrize(
    "change",
    [
        {"user_deps": {**USER_DEPS, "runtime_python_packages": ["requests==2.33.0"]}},
        {"flink_version": "1.20.2"},  # another base layer
    ],
)
def test_a_user_deps_layer_built_for_another_profile_is_refused(monkeypatch, change):
    monkeypatch.setattr(layer_builder, "flyt_is_under_development", lambda: False)
    built = layer_builder.user_deps_description(
        FlytConfig(**BASE, runtime_python_version="3.10", user_deps=USER_DEPS), BASE_PACKAGES
    )
    cfg = FlytConfig(**{**BASE, "user_deps": USER_DEPS, **change}, runtime_python_version="3.10")
    with pytest.raises(LayerNotFoundError, match="flyt build-layer user_deps"):
        squashfs_layer_paths(_yt_with_layer(built), cfg)
    with pytest.raises(LayerNotFoundError, match="flyt build-layer user_deps"):
        squashfs_layer_paths(_yt_with_layer(None), cfg)  # a file somebody else put there


def test_a_user_deps_layer_is_stale_after_the_base_was_rebuilt_with_other_packages(monkeypatch):
    monkeypatch.setattr(layer_builder, "flyt_is_under_development", lambda: False)
    cfg = FlytConfig(**BASE, runtime_python_version="3.10", user_deps=USER_DEPS)
    built = layer_builder.user_deps_description(cfg, BASE_PACKAGES)
    rebuilt_base = ["apache-flink==1.20.1", "numpy==2.0.0"]
    with pytest.raises(LayerNotFoundError, match="flyt build-layer user_deps"):
        squashfs_layer_paths(_yt_with_layer(built, base_packages=rebuilt_base), cfg)


def test_user_deps_build_is_skipped_for_a_current_layer_and_needs_the_base_package_list(monkeypatch):
    built, uploads = [], []
    monkeypatch.setattr(layer_builder, "build_user_deps_squashfs", lambda _cfg, packages, _out: built.append(packages))
    monkeypatch.setattr(layer_builder, "upload_squashfs_layer", lambda *a: uploads.append(a[2:]))
    cfg = FlytConfig(**BASE, runtime_python_version="3.10", user_deps=USER_DEPS)
    description = layer_builder.user_deps_description(cfg, BASE_PACKAGES)
    assert layer_builder.ensure_user_deps_layer(_yt_with_layer(description), cfg) == "//home/team/deps.squashfs"
    assert built == []

    yt = MagicMock()
    yt.exists.return_value = False
    yt.get_attribute.return_value = ["apache-flink==1.20.1"]
    layer_builder.ensure_user_deps_layer(yt, cfg)
    assert built == [["apache-flink==1.20.1"]]
    description = layer_builder.user_deps_description(cfg, ["apache-flink==1.20.1"])
    assert uploads == [("//home/team/deps.squashfs", {"flyt_user_deps": description})]

    yt.get_attribute.return_value = None  # a base layer built before flyt recorded its packages
    with pytest.raises(ValueError, match="flyt build-layer base --force"):
        layer_builder.ensure_user_deps_layer(yt, cfg)


def test_flyt_layer_is_uploaded_with_its_job_command_next_to_it(monkeypatch):
    monkeypatch.setattr(ytsaurus_flyt, "__version__", "0.3.1")
    monkeypatch.setattr(layer_builder, "build_flyt_squashfs", lambda _cfg, _out: None)
    monkeypatch.setattr(layer_builder, "upload_squashfs_layer", lambda *a: None)
    yt = MagicMock()
    yt.exists.return_value = False
    assert layer_builder.ensure_flyt_layer(yt, FlytConfig(**BASE)) == "//home/flyt/layers/flyt/flyt-0.3.1.squashfs"
    yt.write_file.assert_called_once_with(
        "//home/flyt/layers/flyt/flyt-bootstrap-0.3.1.sh", bootstrap_script().encode()
    )

    # a layer left by an earlier flyt of this version gets the job command without a rebuild
    monkeypatch.setattr(layer_builder, "build_flyt_squashfs", lambda _cfg, _out: pytest.fail("rebuilt"))
    yt = MagicMock()
    yt.exists.side_effect = lambda path: path.endswith(".squashfs")
    layer_builder.ensure_flyt_layer(yt, FlytConfig(**BASE))
    yt.write_file.assert_called_once_with(
        "//home/flyt/layers/flyt/flyt-bootstrap-0.3.1.sh", bootstrap_script().encode()
    )
    yt = MagicMock()
    yt.exists.return_value = True
    layer_builder.ensure_flyt_layer(yt, FlytConfig(**BASE))
    yt.write_file.assert_not_called()


def test_base_layer_is_built_only_when_missing_or_forced(monkeypatch):
    from ytsaurus_flyt import layer_builder

    cfg = FlytConfig(**BASE, runtime_python_version="3.10")
    built, uploaded = [], []
    monkeypatch.setattr(layer_builder, "build_base_squashfs", lambda _cfg, out: built.append(out))
    monkeypatch.setattr(
        layer_builder, "upload_squashfs_layer", lambda _yt, _local, remote, _attrs: uploaded.append(remote)
    )
    yt = MagicMock()
    yt.exists.return_value = True
    assert ensure_base_layer(yt, cfg) == base_layer_path(cfg)
    assert built == []
    ensure_base_layer(yt, cfg, force_rebuild=True)
    yt.exists.return_value = False
    ensure_base_layer(yt, cfg)
    assert uploaded == [base_layer_path(cfg)] * 2
    yt.remove.assert_not_called()  # the upload overwrites: the layer is never missing in between


def test_a_layer_and_its_attributes_are_written_in_one_transaction(tmp_path):
    local = tmp_path / "l.squashfs"
    local.write_bytes(b"squashfs")
    yt, calls = MagicMock(), []
    yt.Transaction.return_value.__enter__.side_effect = lambda: calls.append("begin")
    yt.Transaction.return_value.__exit__.side_effect = lambda *a: calls.append("commit")
    yt.write_file.side_effect = lambda path, _f: calls.append("write")
    yt.set.side_effect = lambda path, _value: calls.append(path.rsplit("@", 1)[1])
    layer_builder.upload_squashfs_layer(yt, str(local), "//home/l.squashfs", {"flyt_packages": ["a==1"]})
    assert calls == ["begin", "write", "filesystem", "flyt_packages", "commit"]
