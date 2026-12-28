"""Vanilla spec assembly for ``flyt.cluster-mode: application`` (and MiniCluster parity)."""

import contextlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from yt.wrapper import YtClient

from ytsaurus_flyt import job as job_module
from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.flink_conf import FlinkConfigError
from ytsaurus_flyt.job import job_environment, job_flink_config, job_script
from ytsaurus_flyt.models import OperationParams
from ytsaurus_flyt.run_script import bootstrap_script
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
    )
    base.update(overrides)
    base["flink_config"] = {
        "flyt.cluster-mode": "application",
        "flyt.taskmanager.replicas": "2",
        **overrides.get("flink_config", {}),
    }
    return FlytConfig(**base)


def _script(task) -> str:
    """The run script the job renders for itself from the task's environment."""
    return job_script(task["environment"])


def _config(task) -> str:
    """The Flink config.yaml the job writes for itself from the task's environment."""
    return job_flink_config(task["environment"])


def _build(config: FlytConfig, **kwargs):
    kwargs.setdefault("yt_client", _CLIENT)
    return build_vanilla_operation_spec(
        title="t",
        job_command="pipeline.py --x 1",
        config=config,
        operation_params=_op(),
        secure_vault={},
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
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
    jm_cmd = _script(spec["tasks"][JOBMANAGER_TASK])
    tm_cmd = _script(spec["tasks"][TASKMANAGER_TASK])
    for cmd in (jm_cmd, tm_cmd):
        assert "application/00_prepare_cluster_bins.sh" in cmd
        assert "application/01_cluster_common.sh" in cmd
        assert "common/04_prepare_service.sh" in cmd
        assert "minicluster/run.sh" not in cmd
        # the in-job helper comes from flyt's package (the flyt layer), not from the command
        assert 'FLYT_HELPER=("$PYTHON_BIN" -m ytsaurus_flyt.run_scripts.application.flyt_job_helper)' in cmd
        assert "def cmd_wait_jobmanager" not in cmd
        # cluster options live in config.yaml: the job writes the file, the script installs it
        assert 'cp "$ROOT_DIR/flyt_config.yaml" "$FLINK_CONF_DIR/config.yaml"' in cmd
        assert 'rm -f "$FLINK_CONF_DIR/flink-conf.yaml"' in cmd
        assert "-Djobmanager.rpc.port=27051" not in cmd  # TMs still pass the discovered port
        assert "-Dparallelism.default" not in cmd
    for task in spec["tasks"].values():
        assert "jobmanager.rpc.port: '27051'" in _config(task)
        assert "parallelism.default: '4'" in _config(task)
    assert 'standalone-job.sh" start-foreground' in jm_cmd
    assert "--job-classname org.apache.flink.client.python.PythonDriver" in jm_cmd
    assert "set -- pipeline.py --x 1" in jm_cmd
    assert 'CLUSTER_IP="${YT_IP_ADDRESS_FASTBONE:-$SLOT_IP}"' in jm_cmd
    assert '"-Djobmanager.rpc.address=$JM_HOST" "-Drest.address=$REST_HOST"' in jm_cmd
    assert '"-Dflyt.yt.job-id=$YT_JOB_ID"' in jm_cmd
    assert '"-Dtaskmanager.host=$CLUSTER_IP"' in tm_cmd
    assert '"-Dtaskmanager.resource-id=$YT_JOB_ID"' in tm_cmd
    assert "application/taskmanager.sh" not in jm_cmd
    assert 'taskmanager.sh" start-foreground' in tm_cmd
    assert 'wait-jobmanager --operation-id "$YT_OPERATION_ID"' in tm_cmd
    assert "--rest-port 27050 --timeout 300" in tm_cmd
    assert "application/jobmanager.sh" not in tm_cmd


def test_application_sidecar_command_runs_on_both_roles():
    spec = _build(_app_config(sidecar_command="python -m svc.agent --port 4400"))
    for task in (JOBMANAGER_TASK, TASKMANAGER_TASK):
        cmd = _script(spec["tasks"][task])
        assert "application/02_start_sidecar.sh" in cmd
        assert "FLYT_SIDECAR_COMMAND='python -m svc.agent --port 4400'" in cmd
        assert cmd.index("application/01_cluster_common.sh") < cmd.index("application/02_start_sidecar.sh")
    assert cmd.index("application/02_start_sidecar.sh") < cmd.index("application/taskmanager.sh")
    without = _script(_build(_app_config())["tasks"][TASKMANAGER_TASK])
    assert "FLYT_SIDECAR_COMMAND=''" in without


def test_application_taskmanager_waits_for_the_jobmanager_up_to_the_registration_timeout():
    assert "--timeout 300" in _script(_build(_app_config())["tasks"][TASKMANAGER_TASK])
    cfg = _app_config(flink_config={"taskmanager.registration.timeout": "45 s"})
    assert "--timeout 45" in _script(_build(cfg)["tasks"][TASKMANAGER_TASK])
    with pytest.raises(FlinkConfigError, match="taskmanager.registration.timeout: 'soon' is not a duration"):
        _build(_app_config(flink_config={"taskmanager.registration.timeout": "soon"}))


def test_application_jobmanager_script_leaves_the_operation_to_complete_by_itself():
    jm_cmd = _script(_build(_app_config())["tasks"][JOBMANAGER_TASK])
    # complete_operation would abort the JobManager job and lose its stderr
    assert "complete-operation" not in jm_cmd


def test_application_unpacked_layers_are_named_in_the_environment_and_drop_layer_paths():
    cfg = _app_config()
    spec = build_vanilla_operation_spec(
        title="t",
        job_command="pipeline.py",
        config=cfg,
        operation_params=OperationParams(file_paths=["//tmp/runtime.squashfs", "//tmp/wheel.whl"], pool="pool"),
        secure_vault={},
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
        unpack_squashfs_layers=["//tmp/runtime.squashfs"],
        cluster=resolve_flink_cluster(cfg),
        yt_client=_CLIENT,
    ).build()
    for task in spec["tasks"].values():
        # the bootstrap unpacks the layers it is told about
        assert task["environment"]["FLYT_SQUASHFS_LAYERS"] == "runtime.squashfs"
        assert "layer_paths" not in task
        assert "tmpfs_path" not in task


def test_application_spec_sizes_taskmanagers_from_flink_options_and_the_jobmanager_from_defaults():
    sizing = {
        "flyt.jobmanager.cpu.cores": "4",
        "flyt.taskmanager.cpu.cores": "4",
        "taskmanager.memory.process.size": "16g",
    }
    spec = _build(_app_config(flink_config=sizing))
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
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
        cluster=resolve_flink_cluster(cfg),
    ).build()


def test_minicluster_spec_is_unchanged_by_application_fields():
    base = dict(service_name="svc")
    plain = _minicluster_spec(FlytConfig(**base))
    with_app_fields = _minicluster_spec(
        FlytConfig(
            **base,
            sidecar_command="agent",
            job_yt_proxy="http://jobs-proxy",
        )
    )
    assert set(plain["tasks"]) == {MINICLUSTER_TASK}
    task = plain["tasks"][MINICLUSTER_TASK]
    # the fields travel with the job, and its script ignores them
    assert _script(with_app_fields["tasks"][MINICLUSTER_TASK]) == _script(task)
    for name in ("FLYT_SIDECAR_COMMAND",):
        with_app_fields["tasks"][MINICLUSTER_TASK]["environment"][name] = task["environment"][name]
    assert with_app_fields == plain
    assert "restart_completed_jobs" not in task  # exit 0 ends the operation in every mode
    assert "gang_options" not in task
    assert "FLYT_YT_PROXY" not in task["environment"]
    assert "application/01_cluster_common.sh" not in _script(task)
    assert "minicluster/run.sh" in _script(task)
    assert "annotations" not in plain


def test_minicluster_job_sized_as_one_taskmanager():
    base = dict(service_name="svc")
    sizing = {"flyt.taskmanager.cpu.cores": "3", "taskmanager.memory.process.size": "6g"}
    cfg = FlytConfig(**base, flink_config=sizing)
    task = _minicluster_spec(cfg)["tasks"][MINICLUSTER_TASK]
    assert (task["cpu_limit"], task["memory_limit"]) == (3, 6 * 1024 * 1024 * 1024)
    # Flink's BashJavaUtils lays out the JVM in the job
    assert "minicluster/00_taskmanager_memory.sh" in _script(task)
    assert "parseResourceParamsAndExportLogs GET_TM_RESOURCE_PARAMS" in _script(task)
    assert "-Xmx" not in _config(task).split("env.java.default-opts.all:")[1].splitlines()[0]


def test_application_jobmanager_takes_python_executables_from_the_config():
    jm_cmd = _script(_build(_app_config())["tasks"][JOBMANAGER_TASK])
    assert "-pyexec" not in jm_cmd and "-pyclientexec" not in jm_cmd
    # the job writes its interpreter into config.yaml unless the user's configuration names one
    task = _build(_app_config(flink_config={"python.client.executable": "/opt/py"}))["tasks"][JOBMANAGER_TASK]
    config = job_flink_config({**task["environment"], "PYTHON_BIN": "/sandbox/python-dist/bin/python3"})
    assert "python.executable: /sandbox/python-dist/bin/python3\n" in config
    assert "python.client.executable: /opt/py\n" in config
    # a CPython unpacked into the sandbox: the TaskManagers get the job's python.executable, and have other sandboxes
    config = job_flink_config(
        {**task["environment"], "PYTHON_BIN": "/slot/1/python-dist/bin/python3", "ROOT_DIR": "/slot/1"}
    )
    assert "python.executable: python3\n" in config


def test_every_task_runs_the_same_bootstrap_and_differs_by_its_role():
    spec = _build(_app_config(runtime_python_version="3.11"))
    jm, tm = spec["tasks"][JOBMANAGER_TASK], spec["tasks"][TASKMANAGER_TASK]
    # the job command file next to the flyt layer, among the operation's files
    assert jm["command"] == tm["command"] == "bash flyt-bootstrap-1.0.sh"
    assert jm["command"] == _minicluster_spec(FlytConfig(service_name="other"))["tasks"][MINICLUSTER_TASK]["command"]
    assert (jm["environment"]["FLYT_ROLE"], tm["environment"]["FLYT_ROLE"]) == ("jobmanager", "taskmanager")
    assert {k: v for k, v in jm["environment"].items() if k != "FLYT_ROLE"} == {
        k: v for k, v in tm["environment"].items() if k != "FLYT_ROLE"
    }
    # a pre-built base runs PYTHON_BIN of extra_environment, else the system Python of the profile's version
    assert jm["environment"]["FLYT_PYTHON_VERSION"] == "3.11"
    assert 'export PYTHON_BIN="${PYTHON_BIN:-/usr/bin/python${FLYT_PYTHON_VERSION:-3}}"' in bootstrap_script()
    assert "FLYT_SQUASHFS_LAYERS" not in jm["environment"]  # mounted layers: nothing to unpack
    assert {k: v for k, v in jm["environment"].items() if k in job_environment("", FlytConfig(), "", {})} == {
        "FLYT_COMMAND": "pipeline.py --x 1",
        "FLYT_SERVICE_NAME": "svc",
        "FLYT_SIDECAR_COMMAND": "",
        "FLYT_FLINK_OPTIONS": '{"flyt.cluster-mode": "application", "flyt.taskmanager.replicas": "2"}',
    }


def test_job_renders_the_configuration_from_its_options_and_reports_warnings(capsys):
    task = _build(_app_config(flink_config={"pipeline.name": "wc", "taskmanager.memory.process.size": "2g"}))["tasks"][
        TASKMANAGER_TASK
    ]
    options = {"pipeline.name": "query-1", "taskmanager.memory.process.size": "3g", "jobmanager.rpc.port": "1"}
    config = job_flink_config({**task["environment"], "FLYT_FLINK_OPTIONS": json.dumps(options)})
    assert "pipeline.name: query-1" in config and "pipeline.name: wc" not in config
    # the whole configuration is rendered in the job, what flyt derives from the options included
    assert "taskmanager.memory.process.size: 3g" in config
    assert "taskmanager.memory.task.off-heap.size: 384m" in config
    assert "taskmanager.memory.process.size: 2g" in _config(task)
    assert "taskmanager.memory.task.off-heap.size: 256m" in _config(task)
    assert "jobmanager.rpc.port is always '27051' on YT" in capsys.readouterr().err
    with pytest.raises(FlinkConfigError, match="not a memory size"):
        job_flink_config({**task["environment"], "FLYT_FLINK_OPTIONS": '{"taskmanager.memory.process.size": "lots"}'})


def test_job_entry_point_writes_the_script_and_replaces_itself_with_it(monkeypatch, tmp_path):
    task = _minicluster_spec(FlytConfig(service_name="svc"))["tasks"][MINICLUSTER_TASK]
    executed = {}
    monkeypatch.delenv("PYTHON_BIN", raising=False)
    for key, value in {**task["environment"], "ROOT_DIR": str(tmp_path)}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(job_module.os, "execv", lambda path, argv: executed.update(path=path, argv=argv))
    job_module.main()
    assert executed == {"path": "/bin/bash", "argv": ["bash", str(tmp_path / "flyt_job.sh")]}
    assert (tmp_path / "flyt_job.sh").read_text() == _script(task)
    assert (tmp_path / "flyt_config.yaml").read_text() == _config(task)

    monkeypatch.setenv("FLYT_FLINK_OPTIONS", '{"taskmanager.memory.process.size": "lots"}')
    with pytest.raises(SystemExit, match="Flink configuration: .*not a memory size"):
        job_module.main()


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("mode", ["minicluster", "application"])
def test_rendered_run_scripts_are_valid_bash(mode, tmp_path):
    cfg = _app_config(flink_config={"flyt.cluster-mode": mode}, sidecar_command="echo 'a {b}' && sleep 1")
    if mode == "application":
        spec = _build(cfg)
    else:
        spec = build_vanilla_operation_spec(
            title="t",
            job_command="pipeline.py --x 1",
            config=cfg,
            operation_params=_op(),
            secure_vault={},
            bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
            cluster=resolve_flink_cluster(cfg),
        ).build()
    for name, task in spec["tasks"].items():
        script = tmp_path / f"{name}.sh"
        script.write_text(_script(task))
        result = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
        assert result.returncode == 0, f"{name}: {result.stderr}"


def test_minicluster_job_runs_the_script_with_the_flink_config_as_its_context():
    spec = _minicluster_spec(FlytConfig(service_name="svc", flink_config={"pipeline.name": "wc"}))
    cmd = _script(spec["tasks"][MINICLUSTER_TASK])
    assert cmd.index("common/06_install_flink_conf.sh") < cmd.index("minicluster/run.sh")
    assert "pipeline.name: wc" in _config(spec["tasks"][MINICLUSTER_TASK])
    assert "rest.port: '27050'" in _config(spec["tasks"][MINICLUSTER_TASK])
    assert '"$PYTHON_BIN" -m ytsaurus_flyt.run_scripts.minicluster.flyt_minicluster "$FLINK_CONF_DIR" "$@" 1>&2' in cmd
    assert 'announce_web_ui "$SLOT_IP"' in cmd
    assert "annotations" not in spec
    # the job puts the address of the Flink Web UI into the operation's description when it knows the YT proxy
    assert "flyt_job_helper publish-web-ui" in cmd
    with_client = build_vanilla_operation_spec(
        title="t",
        job_command="pipeline.py",
        config=FlytConfig(service_name="svc"),
        operation_params=_op(),
        secure_vault={},
        yt_client=_CLIENT,
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
        cluster=resolve_flink_cluster(FlytConfig(service_name="svc")),
    ).build()
    assert with_client["tasks"][MINICLUSTER_TASK]["environment"]["FLYT_YT_PROXY"] == "http://proxy.example:80"


def test_both_modes_get_the_same_user_flink_options():
    user = {"pipeline.name": "wc", "execution.checkpointing.interval": "30s", "restart-strategy.type": "fixed-delay"}
    configs = [
        _config(_minicluster_spec(FlytConfig(service_name="svc", flink_config=user))["tasks"][MINICLUSTER_TASK]),
        *(_config(t) for t in _build(_app_config(flink_config=user))["tasks"].values()),
    ]
    for config in configs:
        for key, value in user.items():
            assert f"{key}: {value}" in config


def test_application_jobmanager_runs_the_script():
    jm_cmd = _script(_build(_app_config())["tasks"][JOBMANAGER_TASK])
    assert "set -- pipeline.py --x 1\n" in jm_cmd
    assert '-pym ytsaurus_flyt.run_scripts.user_script "$@" 1>&2' in jm_cmd


def test_application_taskmanager_exits_zero_once_the_jobmanager_job_completed():
    tm_cmd = _script(_build(_app_config())["tasks"][TASKMANAGER_TASK])
    assert 'wait-job-completed --operation-id "$YT_OPERATION_ID" --job-id "$JM_JOB_ID"' in tm_cmd
    assert 'kill -TERM "$TM_PID"' in tm_cmd
    assert tm_cmd.index('if [ -f "$_FLYT_JM_DONE" ]; then') < tm_cmd.rindex('exit "$EXIT_CODE"')
    # a TaskManager that starts after the JobManager job has completed gets no endpoint and exits 0
    assert tm_cmd.index('if [ -z "$JM_ENDPOINT" ]; then\n') < tm_cmd.index("read -r JM_JOB_ID")


def test_jobmanager_announces_the_web_ui_like_the_minicluster_job():
    jm_cmd = _script(_build(_app_config())["tasks"][JOBMANAGER_TASK])
    assert 'announce_web_ui "$REST_HOST"' in jm_cmd
    assert "kubectl port-forward -n default pod/end-0 27050:27050" in jm_cmd  # from common/00_set_essentials.sh


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("script_failed, driver_exit, expected", [(True, 1, 64), (False, 1, 1), (False, 0, 0)])
def test_jobmanager_exits_with_the_script_failure_code(script_failed, driver_exit, expected, tmp_path):
    jm_cmd = _script(_build(_app_config())["tasks"][JOBMANAGER_TASK])
    tail = jm_cmd[jm_cmd.index('if [ -f "$FLYT_SCRIPT_FAILED_FILE" ]; then') :]
    marker = tmp_path / "failed"
    if script_failed:
        marker.touch()
    env = {"FLYT_SCRIPT_FAILED_FILE": str(marker), "EXIT_CODE": str(driver_exit), "YT_OPERATION_ID": "op"}
    result = subprocess.run(["bash", "-c", "FLYT_HELPER=(true)\n" + tail], env=env, capture_output=True, text=True)
    assert result.returncode == expected, result.stderr


def test_operation_does_not_tolerate_the_script_failure_code():
    for spec in (_build(_app_config()), _minicluster_spec(FlytConfig(service_name="svc"))):
        assert spec["job_fails_tolerance"] == {
            "max_fails_per_known_exit_code": {"64": 1},
            "max_fails_unknown_exit_code": 10000,
        }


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


def test_taskmanager_disk_replaces_the_tmpfs_sandbox():
    disk = {"flyt.taskmanager.disk.size": "10g"}
    spec = _build(_app_config(flink_config=disk))
    jm, tm = spec["tasks"][JOBMANAGER_TASK], spec["tasks"][TASKMANAGER_TASK]
    assert tm["disk_request"] == {"disk_space": 10 * 1024**3} and "tmpfs_path" not in tm
    assert jm["tmpfs_path"] == "." and "disk_request" not in jm
    mini = _minicluster_spec(FlytConfig(service_name="svc", flink_config=disk))["tasks"][MINICLUSTER_TASK]
    assert mini["disk_request"] == {"disk_space": 10 * 1024**3} and "tmpfs_path" not in mini
    # Flink's local files go to that disk; the JobManager's sandbox is still a tmpfs
    for task, on_disk in ((tm, True), (mini, True), (jm, False)):
        config = job_flink_config({**task["environment"], "ROOT_DIR": "/slot/1"})
        assert ("io.tmp.dirs: /slot/1/tmp\n" in config) is on_disk


def test_high_availability_cluster_id_is_the_operation():
    def config(**flink_config):
        task = _build(_app_config(flink_config=flink_config))["tasks"][JOBMANAGER_TASK]
        return job_flink_config({**task["environment"], "YT_OPERATION_ID": "1-2-3-4"})

    assert "high-availability.cluster-id" not in config()
    assert "high-availability.cluster-id: 1-2-3-4\n" in config(**{"high-availability.type": "zookeeper"})
    own = {"high-availability.type": "zookeeper", "high-availability.cluster-id": "mine"}
    assert "high-availability.cluster-id: mine\n" in config(**own)


def test_jobmanager_restores_the_job_from_the_configured_path():
    def script(**flink_config):
        return _script(_build(_app_config(flink_config=flink_config))["tasks"][JOBMANAGER_TASK])

    assert "--fromSavepoint" not in script()
    restored = script(
        **{"execution.state-recovery.path": "s3p://b/a dir", "execution.state-recovery.claim-mode": "CLAIM"}
    )
    assert "PythonDriver --fromSavepoint 's3p://b/a dir' --restoreMode CLAIM \\\n" in restored


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_plugins_get_directories_of_their_own_and_other_jars_go_to_lib(tmp_path):
    config = _app_config()
    params = _op()
    params.flink_plugin_paths = ["//home/jars/flink-s3-fs-presto-1.20.1.jar"]
    task = build_vanilla_operation_spec(
        title="t",
        job_command="pipeline.py",
        config=config,
        operation_params=params,
        secure_vault={},
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
        cluster=resolve_flink_cluster(config),
        yt_client=_CLIENT,
    ).build()["tasks"][TASKMANAGER_TASK]
    assert task["environment"]["FLYT_FLINK_PLUGINS"] == "flink-s3-fs-presto-1.20.1.jar"
    lib, plugins = tmp_path / "flink" / "lib", tmp_path / "flink" / "plugins"
    lib.mkdir(parents=True)
    for name in ("flink-s3-fs-presto-1.20.1.jar", "flink-yson-1.0.0.jar"):
        (tmp_path / name).touch()
    script = _script(task)
    start = script.index("echo 'Running common/03_prepare_libs.sh")
    fragment = script[start : script.index("echo 'Running common/04")]
    env = {"PATH": os.environ["PATH"], "FLINK_LIB_DIR": str(lib), "FLINK_PLUGINS_DIR": str(plugins)}
    env["FLYT_FLINK_PLUGINS"] = task["environment"]["FLYT_FLINK_PLUGINS"]
    subprocess.run(["bash", "-e", "-c", fragment], cwd=tmp_path, env=env, check=True, capture_output=True)
    assert [p.name for p in lib.iterdir()] == ["flink-yson-1.0.0.jar"]
    assert (plugins / "flink-s3-fs-presto-1.20.1" / "flink-s3-fs-presto-1.20.1.jar").is_file()


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_a_lost_taskmanager_leaves_no_process_that_holds_the_stderr_of_the_job():
    script = _script(_build(_app_config())["tasks"][TASKMANAGER_TASK])
    start, end = (
        script.index('( "${FLYT_HELPER[@]}" wait-job-completed'),
        script.index('echo "FLINK TASKMANAGER FINISHED'),
    )
    # the helper is a process that ignores its arguments and outlives the test
    setup = "set -e\nFLYT_HELPER=(bash -c 'exec sleep 30')\n(sleep 1; exit 3) & TM_PID=$!\n"
    code = setup + script[start:end] + "exit $EXIT_CODE\n"
    result = subprocess.run(["bash", "-c", code], capture_output=True, text=True, timeout=15)
    assert result.returncode == 3, result.stderr
