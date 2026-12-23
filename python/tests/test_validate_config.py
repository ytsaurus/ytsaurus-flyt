"""flyt validate rows for application mode: the cluster as flyt run resolves it."""

from unittest.mock import MagicMock

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.validate_config import validate_flyt_config

APPLICATION = {"flyt.cluster-mode": "application"}


def _named(rows, name):
    return [(ok, msg) for n, ok, msg in rows if n == name]


def test_validate_prints_the_application_cluster():
    sizing = {
        "flyt.taskmanager.replicas": "2",
        "flyt.taskmanager.cpu.cores": "4",
        "taskmanager.memory.process.size": "16g",
    }
    rows = validate_flyt_config(FlytConfig(flink_config_override={**APPLICATION, **sizing}))
    ((ok, msg),) = _named(rows, "flyt.cluster-mode")
    assert ok is True
    assert "2 TaskManager(s) x 4 slot(s) (4 cpu, 16384m JVM each), parallelism.default 8" in msg
    assert _named(rows, "taskmanager.registration.timeout")


def test_validate_defaults_to_flyt_taskmanager_size():
    rows = validate_flyt_config(FlytConfig(flink_config_override=APPLICATION))
    assert "x 2 slot(s) (2 cpu, 4096m JVM each)" in _named(rows, "flyt.cluster-mode")[0][1]
    rows = validate_flyt_config(FlytConfig())
    assert _named(rows, "flyt.cluster-mode") == [(True, "minicluster: one TaskManager (2 cpu, 4096m)")]
    assert not _named(rows, "taskmanager.registration.timeout")


def test_validate_minicluster_sized_as_one_taskmanager():
    sizing = {"flyt.taskmanager.cpu.cores": "3", "taskmanager.memory.process.size": "6g"}
    cfg = FlytConfig(flink_config_override=sizing)
    assert _named(validate_flyt_config(cfg), "flyt.cluster-mode") == [
        (True, "minicluster: one TaskManager (3 cpu, 6144m)")
    ]
    bad = FlytConfig(flink_config_override={"taskmanager.memory.task.heap.size": "1g"})
    ((ok, msg),) = _named(validate_flyt_config(bad), "flyt.cluster-mode")
    assert ok is False and "set taskmanager.memory.process.size as well" in msg


def test_validate_reads_the_flink_config_in_both_modes(tmp_path):
    conf = tmp_path / "flink.yaml"
    conf.write_text("taskmanager.numberOfTaskSlots: 3\nrest.port: 8081\n")
    for mode in ("minicluster", "application"):
        rows = validate_flyt_config(
            FlytConfig(flink_config_override={"flyt.cluster-mode": mode}, base_flink_conf_path=str(conf))
        )
        flink_rows = _named(rows, "flink config.yaml")
        assert flink_rows[0] == (True, f"{conf}, 3 user option(s)")
        assert any(ok is None and "rest.port" in msg for ok, msg in flink_rows)  # a warning, not a failure
    rows = validate_flyt_config(FlytConfig(flink_config_override=APPLICATION, base_flink_conf_path=str(conf)))
    assert "x 3 slot(s)" in _named(rows, "flyt.cluster-mode")[0][1]


def test_validate_fails_on_a_missing_flink_config_file(tmp_path):
    rows = validate_flyt_config(
        FlytConfig(flink_config_override=APPLICATION, base_flink_conf_path=str(tmp_path / "nope.yaml"))
    )
    assert _named(rows, "flink config.yaml")[0][0] is False
    assert not _named(rows, "flyt.cluster-mode")


def test_validate_fails_on_an_invalid_memory_size_in_the_flink_config():
    override = {"jobmanager.memory.process.size": "abc"}
    rows = validate_flyt_config(FlytConfig(flink_config_override={**APPLICATION, **override}))
    assert _named(rows, "flyt.cluster-mode")[0][0] is False
    assert "not a memory size" in _named(rows, "flyt.cluster-mode")[0][1]


def test_validate_reports_a_user_deps_layer_that_does_not_match_the_profile():
    yt = MagicMock()
    yt.exists.return_value = True
    yt.get_attribute.return_value = {"runtime_python_packages": ["other"]}
    cfg = FlytConfig(
        pre_built_layer_paths=["//porto/base"],
        user_deps={"layer_path": "//home/u.squashfs", "runtime_python_packages": ["orjson"]},
    )
    ((ok, msg),) = _named(validate_flyt_config(cfg, proxy="http://x", yt_client=yt), "user_deps layer")
    assert ok is False and "flyt build-layer user_deps" in msg


def test_validate_checks_the_flyt_layer_with_its_job_command(monkeypatch):
    monkeypatch.setattr("ytsaurus_flyt.validate_config.flyt_is_under_development", lambda: False)
    cfg = FlytConfig(pre_built_layer_paths=["//porto/base"], squashfs_layer_dirs={"flyt": "//home/flyt"})
    yt = MagicMock()
    yt.exists.return_value = True
    ((ok, msg),) = _named(validate_flyt_config(cfg, proxy="http://x", yt_client=yt), "flyt layer")
    assert ok is True and msg.endswith(".squashfs")
    # a layer without the job command next to it cannot run
    yt.exists.side_effect = lambda path: not path.endswith(".sh")
    ((ok, msg),) = _named(validate_flyt_config(cfg, proxy="http://x", yt_client=yt), "flyt layer")
    assert ok is False and "flyt-bootstrap-" in msg and "flyt build-layer flyt" in msg
    # the directory is required with a pre-built base as well
    rows = validate_flyt_config(FlytConfig(pre_built_layer_paths=["//porto/base"]))
    assert _named(rows, "squashfs_layer_dirs.flyt") == [(False, "squashfs_layer_dirs.flyt is required")]


def test_validate_checks_that_the_pre_built_layers_are_on_the_cluster():
    cfg = FlytConfig(pre_built_layer_paths=["//porto/base", "//porto/jdk"], squashfs_layer_dirs={"flyt": "//home/flyt"})
    yt = MagicMock()
    yt.exists.side_effect = lambda path: path != "//porto/jdk"
    rows = _named(validate_flyt_config(cfg, proxy="http://x", yt_client=yt), "base layer")
    assert rows[-1] == (False, "//porto/jdk of pre_built_layer_paths is missing")
    assert [ok for ok, _ in rows] == [True, False]


def test_validate_fails_a_flyt_under_development_that_cannot_pack_its_layer(monkeypatch):
    monkeypatch.setattr("ytsaurus_flyt.validate_config._check_mksquashfs", lambda: (False, "no mksquashfs"))
    monkeypatch.setattr("ytsaurus_flyt.validate_config._check_container_runtime", lambda: (False, "no runtime"))
    cfg = FlytConfig(pre_built_layer_paths=["//porto/base"], squashfs_layer_dirs={"flyt": "//home/flyt"})
    monkeypatch.setattr("ytsaurus_flyt.validate_config.flyt_is_under_development", lambda: True)
    ((ok, msg),) = _named(validate_flyt_config(cfg), "flyt layer")
    assert ok is False and "packs its layer on every run" in msg
    # a released flyt runs with the layer that is on the cluster
    monkeypatch.setattr("ytsaurus_flyt.validate_config.flyt_is_under_development", lambda: False)
    assert _named(validate_flyt_config(cfg), "flyt layer") == []
