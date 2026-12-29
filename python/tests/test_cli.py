"""CLI behaviour (jobshell, profile banner)."""

import contextlib
import types
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from yt.wrapper.errors import YtOperationFailedError

from ytsaurus_flyt.__main__ import STARTER_ENVIRONMENT, cli
from ytsaurus_flyt.yt_client import env_yt_token


@pytest.fixture(autouse=True)
def cluster_environment(monkeypatch):
    """The cluster's environment document of every test; ``{}`` is a cluster without one."""
    environment: dict = {}
    monkeypatch.setattr("ytsaurus_flyt.__main__.load_environment", lambda _client, _path: environment)
    return environment


def test_env_yt_token_ignores_empty_string(monkeypatch) -> None:
    monkeypatch.delenv("FLYT_YT_TOKEN", raising=False)
    monkeypatch.delenv("YT_TOKEN", raising=False)
    assert env_yt_token() is None
    monkeypatch.setenv("YT_TOKEN", "")
    monkeypatch.delenv("FLYT_YT_TOKEN", raising=False)
    assert env_yt_token() is None
    monkeypatch.setenv("YT_TOKEN", "  ")
    assert env_yt_token() is None
    monkeypatch.setenv("YT_TOKEN", "secret")
    assert env_yt_token() == "secret"


def _write_profile(tmp_path: Path, name: str, proxy: str = "http://cluster.example:80") -> None:
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / f"{name}.yaml").write_text(
        f"proxy: {proxy}\npool: default\n",
        encoding="utf-8",
    )
    (tmp_path / "active").write_text(f"{name}\n", encoding="utf-8")


def test_jobshell_execve_passes_proxy_and_yt_token_env(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")

    captured: dict = {}

    def fake_execve(path: str, argv: list, env: dict) -> None:  # type: ignore[type-arg]
        captured["path"] = path
        captured["argv"] = argv
        captured["env_token"] = env.get("YT_TOKEN")
        raise SystemExit(0)

    monkeypatch.setattr("ytsaurus_flyt.__main__.os.execve", fake_execve)
    monkeypatch.setattr("ytsaurus_flyt.__main__.shutil.which", lambda x: "/fake/yt" if x == "yt" else None)
    monkeypatch.setattr(
        "ytsaurus_flyt.__main__.resolve_default_jobshell_argv",
        lambda _c, _n: ["run-job-shell", "jid"],
    )
    monkeypatch.setenv("YT_TOKEN", "tok-test")

    runner = CliRunner()
    result = runner.invoke(cli, ["jobshell"], catch_exceptions=False)
    assert result.exit_code == 0
    assert captured["path"] == "/fake/yt"
    assert captured["argv"] == [
        "/fake/yt",
        "--proxy",
        "http://cluster.example:80",
        "run-job-shell",
        "jid",
    ]
    assert captured["env_token"] == "tok-test"


def test_jobshell_rejects_extra_arguments(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    runner = CliRunner()
    result = runner.invoke(cli, ["jobshell", "list", "//tmp"], catch_exceptions=False)
    assert result.exit_code != 0


def test_jobshell_requires_profile(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    (tmp_path / "profiles").mkdir(parents=True)

    runner = CliRunner()
    result = runner.invoke(cli, ["jobshell"], catch_exceptions=False)
    assert result.exit_code != 0
    assert "No profile selected" in result.output


def test_jobshell_no_args_uses_resolved_argv(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    captured: dict = {}

    def fake_execve(path: str, argv: list, env: dict) -> None:  # type: ignore[type-arg]
        captured["argv"] = argv
        raise SystemExit(0)

    monkeypatch.setattr("ytsaurus_flyt.__main__.os.execve", fake_execve)
    monkeypatch.setattr("ytsaurus_flyt.__main__.shutil.which", lambda x: "/fake/yt" if x == "yt" else None)
    monkeypatch.setattr(
        "ytsaurus_flyt.__main__.resolve_default_jobshell_argv",
        lambda _c, _n: ["run-job-shell", "job-xyz"],
    )

    runner = CliRunner()
    result = runner.invoke(cli, ["jobshell"], catch_exceptions=False)
    assert result.exit_code == 0
    assert captured["argv"] == [
        "/fake/yt",
        "--proxy",
        "http://cluster.example:80",
        "run-job-shell",
        "job-xyz",
    ]


def test_jobshell_no_args_fails_when_no_running_flyt_job(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    monkeypatch.setattr("ytsaurus_flyt.__main__.shutil.which", lambda x: "/fake/yt" if x == "yt" else None)
    monkeypatch.setattr("ytsaurus_flyt.__main__.resolve_default_jobshell_argv", lambda _c, _n: None)

    runner = CliRunner()
    result = runner.invoke(cli, ["jobshell"], catch_exceptions=False)
    assert result.exit_code != 0
    assert "flyt-profile" in result.output


def test_jobshell_profile_flag_overrides_active(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / "p1.yaml").write_text("proxy: http://p1.example\npool: default\n", encoding="utf-8")
    (profiles / "p2.yaml").write_text("proxy: http://p2.example\npool: default\n", encoding="utf-8")
    (tmp_path / "active").write_text("p1\n", encoding="utf-8")
    captured: dict = {}
    seen_names: list = []

    def fake_execve(path: str, argv: list, env: dict) -> None:  # type: ignore[type-arg]
        captured["argv"] = argv
        raise SystemExit(0)

    def fake_resolve(_c: object, n: str) -> list:
        seen_names.append(n)
        return ["run-job-shell", "jid"]

    monkeypatch.setattr("ytsaurus_flyt.__main__.os.execve", fake_execve)
    monkeypatch.setattr("ytsaurus_flyt.__main__.shutil.which", lambda x: "/fake/yt" if x == "yt" else None)
    monkeypatch.setattr("ytsaurus_flyt.__main__.resolve_default_jobshell_argv", fake_resolve)

    runner = CliRunner()
    result = runner.invoke(cli, ["jobshell", "--profile", "p2"], catch_exceptions=False)
    assert result.exit_code == 0
    assert seen_names == ["p2"]
    assert captured["argv"][2] == "http://p2.example"


def test_jobshell_requires_yt_binary(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    monkeypatch.setattr("ytsaurus_flyt.__main__.shutil.which", lambda x: None)

    runner = CliRunner()
    result = runner.invoke(cli, ["jobshell"], catch_exceptions=False)
    assert result.exit_code != 0
    assert "yt" in result.output.lower()


def test_validate_prints_profile_line(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / "myprof.yaml").write_text(
        "proxy: http://cluster.example:80\npool: default\nflink_version: 1.20.1\n",
        encoding="utf-8",
    )
    (tmp_path / "active").write_text("myprof\n", encoding="utf-8")
    monkeypatch.setattr(
        "ytsaurus_flyt.__main__.validate_flyt_config",
        lambda *a, **k: [("check", True, "ok")],
    )

    runner = CliRunner()
    result = runner.invoke(cli, ["validate"], catch_exceptions=False)
    assert result.exit_code == 0
    assert "Profile: 'myprof'" in result.output


def test_profile_import_writes_and_overrides(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    src = tmp_path / "incoming.yaml"
    src.write_text(
        "proxy: http://old.example:80\npool: oldpool\nflink_version: 1.20.1\n",
        encoding="utf-8",
    )
    runner = CliRunner()
    result = runner.invoke(
        cli,
        [
            "profile",
            "import",
            str(src),
            "--as",
            "imp1",
            "--proxy",
            "http://new.example:80",
            "--pool",
            "newpool",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0
    assert "Imported profile" in result.output
    assert "imp1" in result.output
    assert "Active profile set" in result.output
    out = tmp_path / "profiles" / "imp1.yaml"
    assert out.is_file()
    data = yaml.safe_load(out.read_text(encoding="utf-8"))
    assert data["proxy"] == "http://new.example:80"
    assert data["pool"] == "newpool"

    list_result = runner.invoke(cli, ["profile", "list"], catch_exceptions=False)
    assert list_result.exit_code == 0
    assert str(out) in list_result.output

    dup = runner.invoke(
        cli,
        ["profile", "import", str(src), "--as", "imp1"],
        catch_exceptions=False,
    )
    assert dup.exit_code != 0
    assert "already exists" in dup.output


def test_the_environment_is_read_for_a_profile_without_a_pool(monkeypatch, tmp_path: Path, cluster_environment):
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    monkeypatch.delenv("YT_POOL", raising=False)
    monkeypatch.delenv("FLYT_POOL", raising=False)
    (tmp_path / "profiles").mkdir()
    (tmp_path / "profiles" / "p1.yaml").write_text("proxy: http://x\n", encoding="utf-8")
    (tmp_path / "active").write_text("p1\n", encoding="utf-8")
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())
    cluster_environment["flink_version"] = "1.20.9"
    result = CliRunner().invoke(cli, ["validate"], catch_exceptions=False)
    assert "flink_version: 1.20.9" in result.output


def test_profile_add_writes_the_proxy_and_the_pool(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    result = CliRunner().invoke(cli, ["profile", "add", "p", "--proxy", "http://x"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    profile = yaml.safe_load((tmp_path / "profiles" / "p.yaml").read_text(encoding="utf-8"))
    assert profile == {"proxy": "http://x", "pool": "default"}


@pytest.mark.parametrize(
    "preset,memory,task_off_heap",
    [("eco-small", 1024, "96m"), ("eco-medium", 1280, "160m")],
)
@pytest.mark.parametrize("extra", [0, 1536])
@pytest.mark.parametrize("application", [False, True])
def test_profile_add_preset(monkeypatch, tmp_path, preset, memory, task_off_heap, extra, application):
    from ytsaurus_flyt.application import ApplicationCluster
    from ytsaurus_flyt.flink_conf import flink_config_warnings
    from ytsaurus_flyt.minicluster import MiniCluster
    from ytsaurus_flyt.models import MIB
    from ytsaurus_flyt.profiles import load_profile_dict, profile_dict_to_flyt_config
    from ytsaurus_flyt.spec import resolve_flink_cluster

    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    args = ["profile", "add", "events", "--proxy", "http://x", "--pool", "streaming", "--preset", preset]
    if extra:
        args += ["--extra-memory-mib", str(extra)]
    if application:
        args += ["--mode", "application"]
    result = CliRunner().invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output
    profile = load_profile_dict("events")
    assert set(profile) == {"proxy", "pool", "flink_config"}
    assert (profile["proxy"], profile["pool"]) == ("http://x", "streaming")
    config = profile_dict_to_flyt_config(profile)
    assert not flink_config_warnings(config.flink_config)
    cluster = resolve_flink_cluster(config)
    if application:
        assert isinstance(cluster, ApplicationCluster)
        resources = cluster.resources
        assert (resources.jobmanager_cpu, resources.jobmanager_process_memory) == (1, (896 + extra) * MIB)
        assert cluster.flink_config["jobmanager.memory.jvm-overhead.min"] == f"{320 + extra}m"
        assert cluster.flink_config["jobmanager.memory.jvm-overhead.max"] == f"{320 + extra}m"
        assert resources.taskmanager_count == 1
        assert resources.taskmanager_size.cpu == 1
        assert resources.taskmanager_size.memory == (memory + extra) * MIB
    else:
        assert isinstance(cluster, MiniCluster)
        assert (cluster.cpu, cluster.memory) == (1, (memory + extra) * MIB)
    assert cluster.flink_config["env.java.opts.all"] == "-XX:+UseSerialGC"
    assert cluster.flink_config["taskmanager.memory.managed.size"] == "16m"
    assert "taskmanager.memory.managed.fraction" not in cluster.flink_config
    assert cluster.flink_config["taskmanager.memory.jvm-overhead.min"] == f"{320 + extra}m"
    assert cluster.flink_config["taskmanager.memory.jvm-overhead.max"] == f"{320 + extra}m"
    assert (
        cluster.flink_config["taskmanager.memory.network.min"]
        == cluster.flink_config["taskmanager.memory.network.max"]
        == "32m"
    )
    assert cluster.flink_config["taskmanager.memory.task.off-heap.size"] == task_off_heap
    assert cluster.flink_config["parallelism.default"] == "1"


def test_profile_add_extra_memory_requires_preset(monkeypatch, tmp_path):
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    args = ["profile", "add", "events", "--proxy", "http://x", "--extra-memory-mib", "512"]
    result = CliRunner().invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 2
    assert "--extra-memory-mib requires --preset" in result.output
    assert not (tmp_path / "profiles" / "events.yaml").exists()


def test_profile_add_mode_alone_keeps_cluster_sizes(monkeypatch, tmp_path):
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    args = ["profile", "add", "p", "--proxy", "http://x", "--mode", "application"]
    result = CliRunner().invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output
    profile = yaml.safe_load((tmp_path / "profiles" / "p.yaml").read_text(encoding="utf-8"))
    assert profile["flink_config"] == {"flyt.cluster-mode": "application"}


def test_run_detach_short_flag_maps_to_sync_false(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    captured: dict = {}

    def fake_launch(**kwargs):  # type: ignore[no-untyped-def]
        captured.update(kwargs)

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", fake_launch)
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())

    runner = CliRunner()
    # -d must reach the launcher with sync=False and no forced wheel cache,
    # proving the short flag maps to --detach without requiring a persistent path.
    result = runner.invoke(cli, ["run", "-d", "--wheel", "svc.whl", "x.py"], catch_exceptions=False)
    assert result.exit_code == 0
    assert captured["sync"] is False
    assert captured["cache_wheel"] is False


def test_run_detach_with_cache_wheel_opts_into_persistent(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    captured: dict = {}

    def fake_launch(**kwargs):  # type: ignore[no-untyped-def]
        captured.update(kwargs)

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", fake_launch)
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())

    runner = CliRunner()
    args = ["run", "-d", "--cache-wheel", "--wheel", "svc.whl", "x.py"]
    result = runner.invoke(cli, args, catch_exceptions=False)
    assert result.exit_code != 0 and "--cache-wheel needs wheel_cache_prefix" in result.output
    with open(tmp_path / "profiles" / "p1.yaml", "a", encoding="utf-8") as f:
        f.write("wheel_cache_prefix: //home/wheels\n")
    result = runner.invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0
    assert captured["sync"] is False
    assert captured["cache_wheel"] is True


def test_run_application_flags_override_profile_config(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    captured: dict = {}

    def fake_launch(**kwargs):  # type: ignore[no-untyped-def]
        captured.update(kwargs)

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", fake_launch)
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())

    runner = CliRunner()
    result = runner.invoke(
        cli,
        [
            "run",
            "--mode",
            "application",
            "-D",
            "flyt.taskmanager.replicas=3",
            "-D",
            "flyt.jobmanager.cpu.cores=4",
            "-D",
            "flyt.taskmanager.cpu.cores=20",
            "--wheel",
            "svc.whl",
            "x.py",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    cfg = captured["config"]
    assert cfg.flink_config == {
        "flyt.cluster-mode": "application",
        "flyt.taskmanager.replicas": "3",
        "flyt.jobmanager.cpu.cores": "4",
        "flyt.taskmanager.cpu.cores": "20",
    }


def test_run_taskmanagers_is_shorthand_for_the_replicas_option(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    captured: dict = {}
    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", lambda **kw: captured.update(kw))
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())

    args = ["run", "--mode", "application", "--taskmanagers", "5", "--wheel", "svc.whl", "x.py"]
    result = CliRunner().invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert captured["config"].flink_config == {
        "flyt.cluster-mode": "application",
        "flyt.taskmanager.replicas": "5",
    }

    args = ["run", "--taskmanagers", "5", "-D", "flyt.taskmanager.replicas=3", "--wheel", "svc.whl", "x.py"]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code != 0
    assert "--taskmanagers and -D flyt.taskmanager.replicas set the same option" in result.output


def test_run_without_mode_flag_keeps_the_mode_of_the_profile(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / "p1.yaml").write_text(
        "proxy: http://cluster.example:80\npool: default\nflink_config:\n  flyt.cluster-mode: application\n",
        encoding="utf-8",
    )
    (tmp_path / "active").write_text("p1\n", encoding="utf-8")
    captured: dict = {}
    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", lambda **kw: captured.update(kw))
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())

    result = CliRunner().invoke(cli, ["run", "--wheel", "svc.whl", "x.py"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert captured["config"].flink_config == {"flyt.cluster-mode": "application"}

    args = ["run", "--mode", "application", "-D", "flyt.cluster-mode=minicluster", "--wheel", "svc.whl", "x.py"]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code != 0
    assert "--mode and -D flyt.cluster-mode set the same option" in result.output


def _run_capturing(monkeypatch, tmp_path: Path, profile_body: str, args: list) -> dict:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / "p1.yaml").write_text(
        "proxy: http://cluster.example:80\npool: default\n" + profile_body, encoding="utf-8"
    )
    (tmp_path / "active").write_text("p1\n", encoding="utf-8")
    captured: dict = {}
    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", lambda **kw: captured.update(kw))
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())
    result = CliRunner().invoke(cli, ["run", *args, "--wheel", "svc.whl", "x.py"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    return captured


_FLINK_PROFILE = "base_flink_conf_path: ./profile.yaml\nflink_config:\n  pipeline.name: profile\n  a: '1'\n"


@pytest.mark.parametrize("mode", ["minicluster", "application"])
def test_run_dynamic_flink_options_go_over_the_profile_in_both_modes(monkeypatch, tmp_path: Path, mode) -> None:
    captured = _run_capturing(
        monkeypatch, tmp_path, _FLINK_PROFILE, ["--mode", mode, "-D", "pipeline.name=run", "-D", "b=x=y"]
    )
    cfg = captured["config"]
    assert cfg.base_flink_conf_path == "./profile.yaml"
    assert cfg.flink_config == {"flyt.cluster-mode": mode, "pipeline.name": "run", "a": "1", "b": "x=y"}


def test_run_flink_conf_replaces_the_profile_flink_configuration(monkeypatch, tmp_path: Path) -> None:
    captured = _run_capturing(monkeypatch, tmp_path, _FLINK_PROFILE, ["--flink-conf", "//conf.yaml", "-D", "b=2"])
    cfg = captured["config"]
    assert cfg.base_flink_conf_path == "//conf.yaml"
    assert cfg.flink_config == {"b": "2"}
    # the mode of the profile goes with its other options, the one of the run stays
    profile = _FLINK_PROFILE + "  flyt.cluster-mode: application\n"
    args = ["--flink-conf", "//conf.yaml"]
    assert _run_capturing(monkeypatch, tmp_path / "profile", profile, args)["config"].flink_config == {}
    captured = _run_capturing(monkeypatch, tmp_path / "run", profile, [*args, "--mode", "application"])
    assert captured["config"].flink_config == {"flyt.cluster-mode": "application"}


def test_run_reports_configuration_and_missing_layer_errors_as_messages(monkeypatch, tmp_path: Path) -> None:
    from ytsaurus_flyt.flink_conf import FlinkConfigError
    from ytsaurus_flyt.layer_builder import LayerNotFoundError

    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())
    args = ["run", "--wheel", "svc.whl", "x.py"]

    def raise_(error):  # type: ignore[no-untyped-def]
        def launch(**kw):  # type: ignore[no-untyped-def]
            raise error

        return launch

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", raise_(FlinkConfigError("bad sizing")))
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 1 and "Error: bad sizing" in result.output

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", raise_(LayerNotFoundError("no base layer")))
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 1 and "Error: no base layer" in result.output

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", raise_(ValueError("a bug")))
    result = CliRunner().invoke(cli, args)
    assert isinstance(result.exception, ValueError) and "Error: a bug" not in result.output


def test_build_layer_builds_the_named_layers(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())
    forced = []
    monkeypatch.setattr(
        "ytsaurus_flyt.__main__.ensure_base_layer",
        lambda _c, _cfg, force_rebuild: forced.append(force_rebuild) or "//l/b",
    )
    monkeypatch.setattr("ytsaurus_flyt.__main__.ensure_unsquashfs_tool_remote", lambda _c, _cfg: "//l/flyt_unsquashfs")
    result = CliRunner().invoke(cli, ["build-layer", "base", "--force"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert "base layer: //l/b" in result.output and "unsquashfs helper: //l/flyt_unsquashfs" in result.output
    assert forced == [True]
    assert CliRunner().invoke(cli, ["build-layer", "runtime"]).exit_code != 0  # not a layer name
    assert CliRunner().invoke(cli, ["build-layer"]).exit_code != 0  # a name is required


def test_run_rejects_a_dynamic_option_without_a_value(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", lambda **kw: None)
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())
    result = CliRunner().invoke(cli, ["run", "-D", "pipeline.name", "--wheel", "svc.whl", "x.py"])
    assert result.exit_code != 0
    assert "expected KEY=VALUE" in result.output


def test_run_takes_the_cluster_environment_under_the_profile(monkeypatch, tmp_path: Path, cluster_environment) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / "p.yaml").write_text(
        yaml.safe_dump(
            {
                "proxy": "http://cluster.example:80",
                "pool": "mine",
                "jar_scan_folder": "",  # an empty value does not hide the environment's
                "extra_environment": {"MY": "1"},
                "flink_config": {"taskmanager.memory.process.size": "8g"},
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "active").write_text("p\n", encoding="utf-8")
    cluster_environment.update(
        {
            "version": 1,
            "flyt_version": "0.3.1",
            "pre_built_layer_paths": ["//porto/base"],
            "runtime_python_version": "3.10",
            "jar_scan_folder": "//sys/flink/libraries",
            "extra_environment": {"JAVA_HOME": "/opt/jdk11"},
            "flink_config": {"taskmanager.memory.process.size": "4g", "flyt.taskmanager.cpu.cores": "2"},
        }
    )
    captured = {}
    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", lambda **kw: captured.update(kw))
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())

    result = CliRunner().invoke(cli, ["run", "--wheel", "w.whl", "--headless", "-d", "p.py"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    cfg = captured["config"]
    assert cfg.pre_built_layer_paths == ["//porto/base"]
    assert cfg.runtime_python_version == "3.10"
    assert cfg.jar_scan_folder == "//sys/flink/libraries"
    assert cfg.extra_environment == {"JAVA_HOME": "/opt/jdk11", "MY": "1"}
    assert cfg.flink_config == {"taskmanager.memory.process.size": "8g", "flyt.taskmanager.cpu.cores": "2"}
    assert captured["pool"] == "mine"


def test_environment_publish_validates_and_writes_the_document(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p")
    (tmp_path / "active").write_text("p\n", encoding="utf-8")
    calls = []

    existing = set()

    class FakeYt:
        def exists(self, path):
            return path in existing

        def create(self, node_type, path, recursive, attributes):
            calls.append(("create", node_type, path, attributes))

        def set(self, path, value):
            calls.append(("set", path, value))

    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: FakeYt())
    env = tmp_path / "env.yaml"
    env.write_text(
        "flink_version: 1.20.1\nflyt_version: 0.3.1\nextra_environment: {JAVA_HOME: /jdk}\n", encoding="utf-8"
    )
    result = CliRunner().invoke(cli, ["environment", "publish", str(env)], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    document = {
        "flink_version": "1.20.1",
        "flyt_version": "0.3.1",
        "extra_environment": {"JAVA_HOME": "/jdk"},
        "version": 1,
    }
    # a new document is created with its value, an existing one is replaced: one request either way
    assert calls == [("create", "document", "//sys/flink/environment", {"value": document})]
    calls.clear()
    existing.add("//sys/flink/environment")
    result = CliRunner().invoke(cli, ["environment", "publish", str(env)], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert calls == [("set", "//sys/flink/environment", document)]
    existing.clear()

    calls.clear()
    env.write_text("proxy: http://x\n", encoding="utf-8")
    result = CliRunner().invoke(cli, ["environment", "publish", str(env), "--path", "//home/e"], catch_exceptions=False)
    assert result.exit_code != 0 and "Not fields of a cluster environment: ['proxy']" in result.output
    env.write_text("java_home: /jdk\n", encoding="utf-8")
    result = CliRunner().invoke(cli, ["environment", "publish", str(env)], catch_exceptions=False)
    assert result.exit_code != 0 and "The environment file has fields flyt no longer reads" in result.output
    env.write_text("base_flink_conf_path: //home/conf.yaml\n", encoding="utf-8")
    result = CliRunner().invoke(cli, ["environment", "publish", str(env)], catch_exceptions=False)
    assert result.exit_code != 0 and "The environment file has fields only a profile may have" in result.output
    env.write_text("squashfs_compression: brotli\n", encoding="utf-8")
    result = CliRunner().invoke(cli, ["environment", "publish", str(env)], catch_exceptions=False)
    assert result.exit_code != 0 and "squashfs_compression must be one of" in result.output
    assert calls == []

    # no file: the starter environment, only for a cluster that has none
    result = CliRunner().invoke(cli, ["environment", "publish"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    starter = {"value": {**STARTER_ENVIRONMENT, "version": 1}}
    assert calls == [("create", "document", "//sys/flink/environment", starter)]
    calls.clear()
    existing.add("//sys/flink/environment")
    result = CliRunner().invoke(cli, ["environment", "publish"], catch_exceptions=False)
    assert result.exit_code != 0 and "pass a file to replace it" in result.output
    assert calls == []


def test_run_sql_script_launches_the_sql_runner_of_the_package(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLYT_CONFIG_DIR", str(tmp_path))
    _write_profile(tmp_path, "p1")
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT 1;", encoding="utf-8")
    captured: dict = {}

    def fake_launch(**kwargs):  # type: ignore[no-untyped-def]
        captured.update(kwargs)

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", fake_launch)
    monkeypatch.setattr("ytsaurus_flyt.__main__.make_yt_client", lambda _p: object())
    script = "//tmp/s/script.sql"
    monkeypatch.setattr("ytsaurus_flyt.__main__.upload_sql_script", lambda _c, _path: contextlib.nullcontext(script))

    args = ["run", "-d", "--mode", "application", str(sql), "--row-limit", "5"]
    result = CliRunner().invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert captured["job_command"] == "-m ytsaurus_flyt.sql.runner ../script.sql --row-limit 5"
    assert captured["config"].flink_config == {"flyt.cluster-mode": "application"}
    # no service wheel: the runner comes with the flyt layer, the script is a file of the operation
    assert captured["config"].extra_file_paths == [script]
    assert captured["config"].service_name == "flyt_sql_job"
    assert captured["wheel_path"] is None and captured["source_dir"] is None

    for flag in (["--wheel", "w.whl"], ["--cache-wheel"]):
        result = CliRunner().invoke(cli, ["run", *flag, str(sql)])
        assert result.exit_code != 0 and "do not apply to a SQL script" in result.output
    # a wrong argument of the runner fails before the launch
    captured.clear()
    result = CliRunner().invoke(cli, ["run", "-d", str(sql), "--row-limt", "5"])
    assert result.exit_code == 2 and captured == {}

    # any other name is a SQL script with --sql; the extension is matched without case
    for args in (["run", "-d", "--sql", str(sql.rename(tmp_path / "q.txt"))], ["run", "-d", str(tmp_path / "Q.SQL")]):
        Path(args[-1]).write_text("SELECT 1;", encoding="utf-8")
        captured.clear()
        result = CliRunner().invoke(cli, args, catch_exceptions=False)
        assert result.exit_code == 0, result.output
        assert captured["job_command"] == "-m ytsaurus_flyt.sql.runner ../script.sql"

    # a run that waits for the script prints its query results
    monkeypatch.setattr("ytsaurus_flyt.ui_tracker.FlinkUIWatcher", lambda **_kw: contextlib.nullcontext())
    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", lambda **_kw: types.SimpleNamespace(id="op"))
    events = [{"event": "query_result", "truncated": False, "columns": ["n"]}, {"event": "row", "values": ["1"]}]
    monkeypatch.setattr("ytsaurus_flyt.__main__.read_sql_events", lambda _c, op_id: events if op_id == "op" else None)
    result = CliRunner().invoke(cli, ["run", str(sql)], catch_exceptions=False)
    assert result.exit_code == 0 and "Query 1: 1 rows\nn\n-\n1" in result.output

    # a script that fails prints the results before the failure and the statement that failed
    def failed_launch(**_kw):  # type: ignore[no-untyped-def]
        raise YtOperationFailedError("op", "failed", None, [], "http://yt/op")

    monkeypatch.setattr("ytsaurus_flyt.__main__.launch_vanilla_job", failed_launch)
    events.append({"event": "statement_failed", "index": 1, "kind": "query", "error": "Table not found"})
    result = CliRunner().invoke(cli, ["run", str(sql)])
    assert result.exit_code == 1 and "Query 1: 1 rows" in result.output
    assert "Statement 1 (query) failed: Table not found\nOperation: http://yt/op" in result.output
    # an operation that failed for another reason keeps the error of YT
    events.clear()
    result = CliRunner().invoke(cli, ["run", str(sql)])
    assert isinstance(result.exception, YtOperationFailedError)
    monkeypatch.setattr("ytsaurus_flyt.__main__.read_sql_events", lambda _c, _op: None)
    assert isinstance(CliRunner().invoke(cli, ["run", str(sql)]).exception, YtOperationFailedError)
