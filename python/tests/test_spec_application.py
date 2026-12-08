"""Vanilla spec assembly for ``cluster_mode: application`` (and MiniCluster parity)."""

import contextlib
import importlib.util
import io
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from yt.wrapper import YtClient

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.models import OperationParams
from ytsaurus_flyt.spec import (
    JOBMANAGER_TASK,
    MINICLUSTER_TASK,
    TASKMANAGER_TASK,
    build_vanilla_operation_spec,
    resolve_flink_cluster,
)

_CLIENT = YtClient(proxy="proxy.example:80", token="t")

_RUN_SCRIPTS = Path(__file__).parent.parent / "src" / "ytsaurus_flyt" / "run_scripts"


def _op() -> OperationParams:
    return OperationParams(file_paths=["//tmp/wheel.whl"], layer_paths=["//home/layers/runtime.squashfs"], pool="pool")


def _app_config(**overrides) -> FlytConfig:
    base = dict(
        service_name="svc",
        cluster_mode="application",
    )
    base.update(overrides)
    base["flink_config_override"] = {"flyt.taskmanager.replicas": "2", **overrides.get("flink_config_override", {})}
    return FlytConfig(**base)


def _build(config: FlytConfig, **kwargs):
    kwargs.setdefault("yt_client", _CLIENT)
    return build_vanilla_operation_spec(
        title="t",
        job_command="pipeline.py --x 1",
        config=config,
        operation_params=_op(),
        secure_vault={},
        cluster=resolve_flink_cluster(config),
        **kwargs,
    ).build()


def test_application_spec_has_gang_jobmanager_and_plain_taskmanager_tasks():
    spec = _build(_app_config())
    assert set(spec["tasks"]) == {JOBMANAGER_TASK, TASKMANAGER_TASK}
    jm = spec["tasks"][JOBMANAGER_TASK]
    tm = spec["tasks"][TASKMANAGER_TASK]
    assert jm["job_count"] == 1
    assert jm["gang_options"] == {}
    assert "gang_options" not in tm
    assert tm["job_count"] == 2
    assert tm["cpu_limit"] == 2  # flyt's default
    assert tm["memory_limit"] == 4 * 1024**3  # flyt's default process.size
    # exit 0 of the driver completes the operation from inside the JobManager job, YT restarts nothing
    assert "restart_completed_jobs" not in jm
    assert "restart_completed_jobs" not in tm
    for task in (jm, tm):
        assert task["layer_paths"] == ["//home/layers/runtime.squashfs"]
        assert "//tmp/wheel.whl" in task["file_paths"]
        assert task["tmpfs_path"] == "."
        env = task["environment"]
        assert env["FLYT_YT_PROXY"] == "http://proxy.example:80"
        # memory goes through Flink's memory model, never -Xmx
        assert "FLINK_ENV_JAVA_OPTS" not in env


def test_application_spec_requires_the_client_and_takes_the_jobs_proxy_from_it():
    with pytest.raises(ValueError, match="yt_client is required"):
        _build(_app_config(), yt_client=None)
    env = _build(_app_config(job_yt_proxy="jobs.example"))["tasks"][TASKMANAGER_TASK]["environment"]
    assert env["FLYT_YT_PROXY"] == "http://jobs.example"


def test_application_run_scripts_launch_standalone_job_and_taskmanager():
    spec = _build(_app_config())
    jm_cmd = spec["tasks"][JOBMANAGER_TASK]["command"]
    tm_cmd = spec["tasks"][TASKMANAGER_TASK]["command"]
    for cmd in (jm_cmd, tm_cmd):
        assert "application/00_prepare_cluster_bins.sh" in cmd
        assert "application/01_cluster_common.sh" in cmd
        assert "common/04_prepare_service.sh" in cmd
        assert "minicluster/run.sh" not in cmd
        # the in-job helper comes from flyt's package (the flyt layer), not from the command
        assert 'FLYT_HELPER=("$PYTHON_BIN" -m ytsaurus_flyt.run_scripts.application.flyt_job_helper)' in cmd
        assert "def cmd_wait_jobmanager" not in cmd
        # cluster options live in config.yaml, written by application/01_cluster_common.sh before the role script
        assert "FLYT_FLINK_CONF_EOF" in cmd
        assert "jobmanager.rpc.port: '27051'" in cmd
        assert "parallelism.default: '4'" in cmd
        assert 'rm -f "$FLINK_CONF_DIR/flink-conf.yaml"' in cmd
        assert "-Djobmanager.rpc.port=27051" not in cmd  # TMs still pass the discovered port
        assert "-Dparallelism.default" not in cmd
    assert 'standalone-job.sh" start-foreground' in jm_cmd
    assert "--job-classname org.apache.flink.client.python.PythonDriver" in jm_cmd
    assert "set -- pipeline.py --x 1" in jm_cmd
    assert 'CLUSTER_IP="${YT_IP_ADDRESS_FASTBONE:-$SLOT_IP}"' in jm_cmd
    assert '"-Djobmanager.rpc.address=$JM_HOST" "-Drest.address=$REST_HOST"' in jm_cmd
    assert '"-Dflyt.yt.job-id=$YT_JOB_ID"' in jm_cmd
    assert '"-Dtaskmanager.host=$CLUSTER_IP"' in tm_cmd
    assert '"-Dtaskmanager.resource-id=$YT_JOB_ID"' in tm_cmd
    assert "complete-operation" in jm_cmd
    assert "application/taskmanager.sh" not in jm_cmd
    assert 'taskmanager.sh" start-foreground' in tm_cmd
    assert 'wait-jobmanager --operation-id "$YT_OPERATION_ID"' in tm_cmd
    assert "--rest-port 27050 --timeout 300" in tm_cmd
    assert "application/jobmanager.sh" not in tm_cmd


def test_application_sidecar_command_runs_on_both_roles():
    spec = _build(_app_config(sidecar_command="python -m svc.agent --port 4400"))
    for task in (JOBMANAGER_TASK, TASKMANAGER_TASK):
        cmd = spec["tasks"][task]["command"]
        assert "application/02_start_sidecar.sh" in cmd
        assert "FLYT_SIDECAR_COMMAND='python -m svc.agent --port 4400'" in cmd
        assert cmd.index("application/01_cluster_common.sh") < cmd.index("application/02_start_sidecar.sh")
    assert cmd.index("application/02_start_sidecar.sh") < cmd.index("application/taskmanager.sh")
    without = _build(_app_config())["tasks"][TASKMANAGER_TASK]["command"]
    assert "FLYT_SIDECAR_COMMAND=''" in without


def test_application_taskmanager_script_uses_configured_discovery_timeout():
    tm_cmd = _build(_app_config(discovery_timeout=45))["tasks"][TASKMANAGER_TASK]["command"]
    assert "--timeout 45" in tm_cmd


def test_application_jobmanager_script_completes_the_operation_after_exit_zero():
    jm_cmd = _build(_app_config())["tasks"][JOBMANAGER_TASK]["command"]
    assert 'complete-operation --operation-id "$YT_OPERATION_ID"' in jm_cmd


def test_application_unpacked_layers_keep_the_unpack_fragment_and_drop_layer_paths():
    cfg = _app_config()
    spec = build_vanilla_operation_spec(
        title="t",
        job_command="pipeline.py",
        config=cfg,
        operation_params=OperationParams(file_paths=["//tmp/runtime.squashfs", "//tmp/wheel.whl"], pool="pool"),
        secure_vault={},
        unpack_squashfs_layers=["//tmp/runtime.squashfs"],
        cluster=resolve_flink_cluster(cfg),
        yt_client=_CLIENT,
    ).build()
    for task in spec["tasks"].values():
        assert "common/01_unpack_runtime_squashfs.sh" in task["command"]
        assert "layer_paths" not in task
        assert "tmpfs_path" not in task


def test_application_spec_sizes_taskmanagers_from_flink_options_and_the_jobmanager_from_defaults():
    sizing = {
        "flyt.jobmanager.cpu.cores": "4",
        "flyt.taskmanager.cpu.cores": "4",
        "taskmanager.memory.process.size": "16g",
    }
    spec = _build(_app_config(flink_config_override=sizing))
    assert spec["tasks"][JOBMANAGER_TASK]["memory_limit"] == (2 * 1024 + 512) * 1024**2  # 2g JVM + the driver
    assert spec["tasks"][JOBMANAGER_TASK]["cpu_limit"] == 4
    assert spec["tasks"][TASKMANAGER_TASK]["memory_limit"] == 16 * 1024**3
    assert spec["tasks"][TASKMANAGER_TASK]["cpu_limit"] == 4


def _minicluster_spec(cfg: FlytConfig) -> dict:
    return build_vanilla_operation_spec(
        title="t",
        job_command="pipeline.py",
        config=cfg,
        operation_params=_op(),
        secure_vault={},
        cluster=resolve_flink_cluster(cfg),
    ).build()


def test_minicluster_spec_is_unchanged_by_application_fields():
    base = dict(service_name="svc")
    plain = _minicluster_spec(FlytConfig(**base))
    with_app_fields = _minicluster_spec(
        FlytConfig(
            **base,
            discovery_timeout=60,
            sidecar_command="agent",
            job_yt_proxy="http://jobs-proxy",
        )
    )
    assert with_app_fields == plain
    assert set(plain["tasks"]) == {MINICLUSTER_TASK}
    task = plain["tasks"][MINICLUSTER_TASK]
    assert "restart_completed_jobs" not in task  # exit 0 ends the operation in every mode
    assert "gang_options" not in task
    assert "FLYT_YT_PROXY" not in task["environment"]
    assert "application/01_cluster_common.sh" not in task["command"]
    assert "minicluster/run.sh" in task["command"]
    assert "annotations" not in plain


def test_minicluster_job_sized_as_one_taskmanager():
    base = dict(service_name="svc")
    sizing = {"flyt.taskmanager.cpu.cores": "3", "taskmanager.memory.process.size": "6g"}
    cfg = FlytConfig(**base, flink_config_override=sizing)
    task = _minicluster_spec(cfg)["tasks"][MINICLUSTER_TASK]
    assert (task["cpu_limit"], task["memory_limit"]) == (3, 6 * 1024 * 1024 * 1024)
    # Flink's BashJavaUtils lays out the JVM in the job
    assert "minicluster/00_taskmanager_memory.sh" in task["command"]
    assert "parseResourceParamsAndExportLogs GET_TM_RESOURCE_PARAMS" in task["command"]
    assert "-Xmx" not in task["command"].split("env.java.default-opts.all:")[1].splitlines()[0]


def test_application_jobmanager_takes_python_executables_from_the_config():
    jm_cmd = _build(_app_config())["tasks"][JOBMANAGER_TASK]["command"]
    assert "-pyexec" not in jm_cmd and "-pyclientexec" not in jm_cmd
    # the job writes its interpreter into config.yaml unless the user's configuration names one
    assert 'echo "python.client.executable: $PYTHON_BIN" >> "$FLINK_CONF_DIR/config.yaml"' in jm_cmd
    # a CPython of the sandbox goes to the TaskManagers by its name: they have other sandboxes
    assert 'case "$PYTHON_BIN" in "$ROOT_DIR"/*) _python="$(basename "$PYTHON_BIN")" ;; esac' in jm_cmd
    assert 'echo "python.executable: $_python" >> "$FLINK_CONF_DIR/config.yaml"' in jm_cmd


def test_pre_built_base_runs_the_system_python_of_the_profile_version():
    cmd = _build(_app_config())["tasks"][JOBMANAGER_TASK]["command"]
    # PYTHON_BIN of extra_environment wins over the default path
    assert 'export PYTHON_BIN="${PYTHON_BIN:-/usr/bin/python3}"\n' in cmd
    cmd = _build(_app_config(runtime_python_version="3.11"))["tasks"][JOBMANAGER_TASK]["command"]
    assert 'export PYTHON_BIN="${PYTHON_BIN:-/usr/bin/python3.11}"\n' in cmd


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("delivery", ["layer_paths", "sandbox_unpack"])
@pytest.mark.parametrize("mode", ["minicluster", "application"])
def test_rendered_run_scripts_are_valid_bash(mode, delivery, tmp_path):
    cfg = _app_config(cluster_mode=mode, sidecar_command="echo 'a {b}' && sleep 1")
    unpack = ["//layers/base.squashfs"] if delivery == "sandbox_unpack" else []
    if mode == "application":
        spec = _build(cfg, unpack_squashfs_layers=unpack)
    else:
        spec = build_vanilla_operation_spec(
            title="t",
            job_command="pipeline.py --x 1",
            config=cfg,
            operation_params=_op(),
            secure_vault={},
            cluster=resolve_flink_cluster(cfg),
            unpack_squashfs_layers=unpack,
        ).build()
    for name, task in spec["tasks"].items():
        script = tmp_path / f"{name}.sh"
        script.write_text(task["command"])
        result = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
        assert result.returncode == 0, f"{name}: {result.stderr}"


def test_minicluster_job_runs_the_script_with_the_flink_config_as_its_context():
    spec = _minicluster_spec(FlytConfig(service_name="svc", flink_config_override={"pipeline.name": "wc"}))
    cmd = spec["tasks"][MINICLUSTER_TASK]["command"]
    assert cmd.index("common/06_write_flink_conf.sh") < cmd.index("minicluster/run.sh")
    assert "pipeline.name: wc" in cmd
    assert "rest.port: '27050'" in cmd
    assert '"$PYTHON_BIN" -m ytsaurus_flyt.run_scripts.minicluster.flyt_minicluster "$FLINK_CONF_DIR" "$@" 1>&2' in cmd
    assert 'announce_web_ui "$SLOT_IP"' in cmd
    assert "annotations" not in spec


def test_both_modes_get_the_same_user_flink_options():
    user = {"pipeline.name": "wc", "execution.checkpointing.interval": "30s", "restart-strategy.type": "fixed-delay"}
    commands = [
        _minicluster_spec(FlytConfig(service_name="svc", flink_config_override=user))["tasks"][MINICLUSTER_TASK][
            "command"
        ],
        *(t["command"] for t in _build(_app_config(flink_config_override=user))["tasks"].values()),
    ]
    for cmd in commands:
        for key, value in user.items():
            assert f"{key}: {value}" in cmd


def test_application_jobmanager_runs_the_script_and_never_fails_after_the_driver():
    jm_cmd = _build(_app_config())["tasks"][JOBMANAGER_TASK]["command"]
    assert 'JOB_ENTRY=(-py "$1")' in jm_cmd and '"${JOB_ENTRY[@]}" "$@" 1>&2' in jm_cmd
    # a refused complete_operation must not fail the JobManager job and re-run the pipeline
    assert '|| echo "complete_operation failed' in jm_cmd


def test_application_taskmanager_exits_zero_once_the_jobmanager_job_completed():
    tm_cmd = _build(_app_config())["tasks"][TASKMANAGER_TASK]["command"]
    assert 'wait-job-completed --operation-id "$YT_OPERATION_ID" --job-id "$JM_JOB_ID"' in tm_cmd
    assert 'kill -TERM "$TM_PID"' in tm_cmd
    assert tm_cmd.index('if [ -f "$_FLYT_JM_DONE" ]; then') < tm_cmd.rindex('exit "$EXIT_CODE"')


def test_jobmanager_announces_the_web_ui_like_the_minicluster_job():
    jm_cmd = _build(_app_config())["tasks"][JOBMANAGER_TASK]["command"]
    assert 'announce_web_ui "$REST_HOST"' in jm_cmd
    assert "kubectl port-forward -n default pod/end-0 27050:27050" in jm_cmd  # from common/00_set_essentials.sh


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize(
    "job_args, expected",
    [("pipeline.py --x 1", "-py pipeline.py --x 1"), ("-m pkg.job ../s.sql --x 1", "-pym pkg.job ../s.sql --x 1")],
)
def test_jobmanager_passes_a_script_or_a_module_to_the_python_driver(job_args, expected):
    script = (_RUN_SCRIPTS / "application" / "jobmanager.sh").read_text().format(job_args=job_args)
    entry = script[script.index("set --") : script.index("\n# TaskManagers discover")]
    result = subprocess.run(["bash", "-c", entry + '\necho "${JOB_ENTRY[@]}" "$@"'], capture_output=True, text=True)
    assert result.stdout.strip() == expected, result.stderr


def test_minicluster_runner_runs_a_module_job(monkeypatch, tmp_path):
    runner_path = _RUN_SCRIPTS / "minicluster" / "flyt_minicluster.py"
    spec = importlib.util.spec_from_file_location("flyt_minicluster", runner_path)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    (tmp_path / "flyt_test_module_job.py").write_text("import sys\nimport json\nprint(json.dumps(sys.argv[1:]))\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(runner, "install_context_environment", lambda conf_dir: None)
    monkeypatch.setattr(sys, "argv", list(sys.argv))
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        runner.main(["/conf", "-m", "flyt_test_module_job", "../script.sql", "--row-limit", "5"])
    assert out.getvalue().strip() == '["../script.sql", "--row-limit", "5"]'
