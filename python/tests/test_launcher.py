"""Tests for launcher helpers."""

import contextlib
import dataclasses
from unittest.mock import MagicMock

import pytest

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.flink_conf import FlinkConfigError
from ytsaurus_flyt.launcher import launch_vanilla_job
from ytsaurus_flyt.layer_builder import flyt_bootstrap_path


@pytest.fixture
def mock_yt_client():
    return MagicMock()


def test_launch_rejects_a_profile_without_a_base_layer(mock_yt_client):
    cfg = FlytConfig()
    with pytest.raises(ValueError, match="squashfs_layer_dirs.base"):
        launch_vanilla_job(
            cfg,
            mock_yt_client,
            "p.py",
            "pool",
            wheel_path="/tmp/w.whl",
        )


def test_launch_rejects_a_base_layer_without_runtime_python_version(mock_yt_client):
    cfg = FlytConfig(
        squashfs_layer_dirs={"base": "//l", "flyt": "//f"}, flink_version="1.20.1", runtime_python_version=""
    )
    with pytest.raises(ValueError, match="runtime_python_version"):
        launch_vanilla_job(
            cfg,
            mock_yt_client,
            "p.py",
            "pool",
            wheel_path="/tmp/w.whl",
        )


def test_launch_passes_the_cluster_and_the_client_to_the_spec(monkeypatch):
    from ytsaurus_flyt import launcher as launcher_module

    captured = {}

    def fake_build(**kwargs):
        captured.update(kwargs)
        raise RuntimeError("stop here")

    monkeypatch.setattr(launcher_module, "proxy_url_from_client", lambda _c: "http://proxy")
    monkeypatch.setattr(launcher_module, "require_layer_config", lambda _c: None)
    monkeypatch.setattr(launcher_module, "get_secure_credentials", lambda *a, **k: {})
    monkeypatch.setattr(launcher_module, "upload_service_wheel", lambda *a, **k: contextlib.nullcontext("//tmp/w.whl"))
    monkeypatch.setattr(launcher_module, "resolve_flink_lib_jars", lambda *a, **k: MagicMock(yt_paths=[]))
    monkeypatch.setattr(launcher_module, "squashfs_layer_paths", lambda *a, **k: ["//home/l.squashfs"])
    monkeypatch.setattr(launcher_module, "flyt_is_under_development", lambda: False)
    monkeypatch.setattr(launcher_module, "build_vanilla_operation_spec", fake_build)
    client = MagicMock()
    cfg = FlytConfig(
        service_name="svc",
        flink_config_override={"flyt.cluster-mode": "application", "flyt.taskmanager.cpu.cores": "4"},
        squashfs_layer_dirs={"base": "//home/layers", "flyt": "//home/flyt"},
    )
    with pytest.raises(RuntimeError, match="stop here"):
        launch_vanilla_job(cfg, client, "pipeline.py", "pool", wheel_path="w.whl")
    # the job command is the file next to the flyt layer
    assert captured["bootstrap_path"] == flyt_bootstrap_path(cfg)
    assert captured["bootstrap_path"] in captured["operation_params"].file_paths
    # the cluster is resolved once, before anything is built; the client resolves the jobs' proxy
    assert captured["cluster"].resources.taskmanager_size.cpu == 4
    assert captured["yt_client"] is client
    # the layers and the unsquashfs helper travel as files and are unpacked in the sandbox
    assert captured["unpack_squashfs_layers"] == ["//home/l.squashfs"]
    assert captured["operation_params"].file_paths[:2] == [
        "//home/l.squashfs",
        "//home/layers/flyt_unsquashfs",
    ]
    assert captured["operation_params"].layer_paths == []


def test_launch_without_a_service_wheel_uses_only_layers_and_operation_files(monkeypatch):
    from ytsaurus_flyt import launcher as launcher_module

    captured = {}

    def fake_build(**kwargs):
        captured.update(kwargs)
        raise RuntimeError("stop here")

    def no_upload(*a, **k):
        raise AssertionError("no wheel to upload")

    monkeypatch.setattr(launcher_module, "proxy_url_from_client", lambda _c: "http://proxy")
    monkeypatch.setattr(launcher_module, "get_secure_credentials", lambda *a, **k: {})
    monkeypatch.setattr(launcher_module, "upload_service_wheel", no_upload)
    monkeypatch.setattr(launcher_module, "resolve_flink_lib_jars", lambda *a, **k: MagicMock(yt_paths=[]))
    monkeypatch.setattr(launcher_module, "squashfs_layer_paths", lambda *a, **k: [])
    monkeypatch.setattr(launcher_module, "flyt_is_under_development", lambda: False)
    monkeypatch.setattr(launcher_module, "build_vanilla_operation_spec", fake_build)
    cfg = FlytConfig(
        service_name="svc",
        extra_file_paths=["//tmp/s/script.sql"],
        pre_built_layer_paths=["//porto"],
        squashfs_layer_dirs={"flyt": "//home/flyt"},
    )
    with pytest.raises(RuntimeError, match="stop here"):
        launch_vanilla_job(cfg, MagicMock(), "-m ytsaurus_flyt.sql.runner ../script.sql", "pool")
    assert captured["operation_params"].file_paths == ["//tmp/s/script.sql", flyt_bootstrap_path(cfg)]


def test_pre_built_base_mounts_the_squashfs_layers_over_it(monkeypatch):
    from ytsaurus_flyt import launcher as launcher_module

    captured = {}

    def fake_build(**kwargs):
        captured.update(kwargs)
        raise RuntimeError("stop here")

    monkeypatch.setattr(launcher_module, "proxy_url_from_client", lambda _c: "http://proxy")
    monkeypatch.setattr(launcher_module, "get_secure_credentials", lambda *a, **k: {})
    monkeypatch.setattr(launcher_module, "upload_service_wheel", lambda *a, **k: contextlib.nullcontext("//tmp/w.whl"))
    monkeypatch.setattr(launcher_module, "resolve_flink_lib_jars", lambda *a, **k: MagicMock(yt_paths=[]))
    monkeypatch.setattr(launcher_module, "squashfs_layer_paths", lambda *a, **k: ["//deps.squashfs", "//flyt.squashfs"])
    monkeypatch.setattr(launcher_module, "flyt_is_under_development", lambda: False)
    monkeypatch.setattr(launcher_module, "build_vanilla_operation_spec", fake_build)
    cfg = FlytConfig(
        service_name="svc",
        pre_built_layer_paths=["//porto/pyflink", "//porto/os"],
        squashfs_layer_dirs={"flyt": "//home/flyt"},
    )
    with pytest.raises(RuntimeError, match="stop here"):
        launch_vanilla_job(cfg, MagicMock(), "pipeline.py", "pool", wheel_path="w.whl")
    # YT mounts everything: the top layer first, nothing is unpacked
    assert captured["operation_params"].layer_paths == [
        "//flyt.squashfs",
        "//deps.squashfs",
        "//porto/pyflink",
        "//porto/os",
    ]
    assert captured["unpack_squashfs_layers"] == []
    assert captured["operation_params"].file_paths == [flyt_bootstrap_path(cfg), "//tmp/w.whl"]


def test_launch_reports_an_invalid_flink_configuration_before_building(monkeypatch):
    from ytsaurus_flyt import launcher as launcher_module

    monkeypatch.setattr(launcher_module, "proxy_url_from_client", lambda _c: "http://proxy")
    monkeypatch.setattr(launcher_module, "require_layer_config", lambda _c: None)
    monkeypatch.setattr(launcher_module, "get_secure_credentials", lambda *a, **k: pytest.fail("went on"))
    cfg = FlytConfig(service_name="svc", flink_config_override={"taskmanager.memory.process.size": "lots"})
    with pytest.raises(FlinkConfigError, match="not a memory size"):
        launch_vanilla_job(cfg, MagicMock(), "pipeline.py", "pool", wheel_path="w.whl")
    # the JobManager's size is parsed only in application mode
    override = {"flyt.cluster-mode": "application", "jobmanager.memory.process.size": "abc"}
    cfg = FlytConfig(service_name="svc", flink_config_override=override)
    with pytest.raises(FlinkConfigError, match="not a memory size"):
        launch_vanilla_job(cfg, MagicMock(), "pipeline.py", "pool", wheel_path="w.whl")


def test_failed_job_budget_scales_with_taskmanagers():
    from ytsaurus_flyt.launcher import _make_operation_params
    from ytsaurus_flyt.spec import resolve_flink_cluster

    def budget(replicas=None, application=False, **kw):
        options = {"flyt.cluster-mode": "application"} if application else {}
        if replicas:
            options["flyt.taskmanager.replicas"] = str(replicas)
        config = FlytConfig(**kw, flink_config_override=options)
        return _make_operation_params(config, "pool", resolve_flink_cluster(config)).max_failed_job_count

    assert budget(4) == 10  # minicluster
    assert budget(application=True) == 10
    assert budget(2, application=True) == 10
    assert budget(4, application=True) == 20
    assert budget(10, application=True) == 50
    # an explicit value is the operation's limit as is, in both modes
    assert budget(10, application=True, max_failed_job_count=3) == 3
    assert budget(max_failed_job_count=3) == 3


def test_invalid_max_failed_job_count():
    with pytest.raises(ValueError, match="max_failed_job_count"):
        FlytConfig(max_failed_job_count=0)


def test_launch_reports_a_missing_layer_before_the_wheel_is_built(monkeypatch):
    from ytsaurus_flyt import launcher as launcher_module
    from ytsaurus_flyt.layer_builder import LayerNotFoundError

    def missing(*a, **k):
        raise LayerNotFoundError("no base layer")

    monkeypatch.setattr(launcher_module, "proxy_url_from_client", lambda _c: "http://proxy")
    monkeypatch.setattr(launcher_module, "require_layer_config", lambda _c: None)
    monkeypatch.setattr(launcher_module, "squashfs_layer_paths", missing)
    monkeypatch.setattr(launcher_module, "upload_service_wheel", lambda *a, **k: pytest.fail("went on"))
    with pytest.raises(LayerNotFoundError, match="no base layer"):
        launch_vanilla_job(FlytConfig(service_name="svc"), MagicMock(), "pipeline.py", "pool", wheel_path="w.whl")


def test_a_flyt_under_development_launches_with_the_layer_of_its_working_copy(monkeypatch):
    from ytsaurus_flyt import launcher as launcher_module

    captured = {}

    def fake_build(**kwargs):
        captured.update(kwargs)
        raise RuntimeError("stop here")

    cfg = FlytConfig(service_name="svc", squashfs_layer_dirs={"base": "//home/layers", "flyt": "//home/flyt"})
    run_cfg = dataclasses.replace(cfg, squashfs_layer_dirs={"base": "//home/layers", "flyt": "//tmp/flyt_run"})
    monkeypatch.setattr(launcher_module, "proxy_url_from_client", lambda _c: "http://proxy")
    monkeypatch.setattr(launcher_module, "require_layer_config", lambda _c: None)
    monkeypatch.setattr(launcher_module, "get_secure_credentials", lambda *a, **k: {})
    monkeypatch.setattr(launcher_module, "upload_service_wheel", lambda *a, **k: contextlib.nullcontext("//tmp/w.whl"))
    monkeypatch.setattr(launcher_module, "resolve_flink_lib_jars", lambda *a, **k: MagicMock(yt_paths=[]))
    monkeypatch.setattr(
        launcher_module, "squashfs_layer_paths", lambda *a, **k: ["//base.squashfs", "//shared.squashfs"]
    )
    monkeypatch.setattr(launcher_module, "flyt_is_under_development", lambda: True)
    monkeypatch.setattr(launcher_module, "working_copy_flyt_layer", lambda _yt, _cfg: contextlib.nullcontext(run_cfg))
    monkeypatch.setattr(launcher_module, "build_vanilla_operation_spec", fake_build)
    with pytest.raises(RuntimeError, match="stop here"):
        launch_vanilla_job(cfg, MagicMock(), "pipeline.py", "pool", wheel_path="w.whl")
    # the layer and the job command of the run, not those of the shared directory
    flyt_layer = launcher_module.flyt_layer_path(run_cfg)
    assert captured["unpack_squashfs_layers"] == ["//base.squashfs", flyt_layer]
    assert captured["bootstrap_path"] == launcher_module.flyt_bootstrap_path(run_cfg)
    assert flyt_layer in captured["operation_params"].file_paths
