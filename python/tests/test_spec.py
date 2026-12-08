"""Tests for Vanilla spec assembly and run-script selection."""

import shutil
import subprocess

import pytest

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.job import job_flink_config
from ytsaurus_flyt.models import OperationParams
from ytsaurus_flyt.run_script import bootstrap_script, build_run_script
from ytsaurus_flyt.spec import MINICLUSTER_TASK, build_vanilla_operation_spec, resolve_flink_cluster


def test_build_run_script_orders_the_fragments_of_a_job():
    script = build_run_script("pipeline.py", FlytConfig(), "svc")
    names = [
        line.split("'")[1].split()[1].rstrip(".") for line in script.splitlines() if line.startswith("echo 'Running ")
    ]
    assert names == [
        "common/00_set_essentials.sh",
        "common/02_prepare_flink_home.sh",
        "common/03_prepare_libs.sh",
        "common/04_prepare_service.sh",
        "common/05_prepare_job_env.sh",
        "common/06_install_flink_conf.sh",
        "minicluster/00_taskmanager_memory.sh",
        "minicluster/run.sh",
    ]


def test_build_run_script_uses_set_for_job_args():
    script = build_run_script("pipeline.py --foo", FlytConfig(), "svc")
    assert "set -- pipeline.py --foo\n" in script


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_bootstrap_unpacks_the_layers_and_starts_the_job_entry_point(tmp_path):
    (tmp_path / "bin").mkdir()
    fake_unsquashfs = tmp_path / "bin" / "unsquashfs"
    fake_unsquashfs.write_text(
        "#!/bin/bash\n"
        'echo "$4" >> "$3/unpacked"\n'  # -f -d <dir> <layer>
        'mkdir -p "$3/python-dist/bin" "$3/python-runtime"\n'
        'printf \'#!/bin/bash\\necho "$0 $* PYTHONPATH=$PYTHONPATH JAVA_HOME=$JAVA_HOME"\\n\' > "$3/python-dist/bin/python3"\n'
        'chmod +x "$3/python-dist/bin/python3"\n'
    )
    fake_unsquashfs.chmod(0o755)
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    env = {"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin", "FLYT_SQUASHFS_LAYERS": "base.squashfs flyt-1.squashfs"}
    result = subprocess.run(["bash", "-c", bootstrap_script()], cwd=sandbox, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    root = sandbox.resolve()
    assert (root / "unpacked").read_text().split() == [f"{root}/base.squashfs", f"{root}/flyt-1.squashfs"]
    # the bundled CPython and JRE of the base layer, with python-runtime/ on its path
    assert result.stdout.strip() == (
        f"{root}/python-dist/bin/python3 -m ytsaurus_flyt.job PYTHONPATH={root}/python-runtime: JAVA_HOME={root}/java"
    )


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_bootstrap_falls_back_to_the_system_python_of_a_pre_built_base(tmp_path):
    script = bootstrap_script().replace('exec "$PYTHON_BIN" -m ytsaurus_flyt.job', 'echo "$PYTHON_BIN"')
    env = {"PATH": "/usr/bin:/bin", "FLYT_PYTHON_VERSION": "3.11"}
    result = subprocess.run(["bash", "-c", script], cwd=tmp_path, env=env, capture_output=True, text=True)
    assert result.stdout.strip() == "/usr/bin/python3.11", result.stderr


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_bootstrap_takes_python_and_java_of_extra_environment(tmp_path):
    script = bootstrap_script().replace(
        'exec "$PYTHON_BIN" -m ytsaurus_flyt.job', 'echo "$PYTHON_BIN|${JAVA_HOME:-}|${PYTHONPATH:-}"'
    )

    def run(cwd, **env):
        result = subprocess.run(
            ["bash", "-c", script], cwd=cwd, env={"PATH": "/usr/bin:/bin", **env}, capture_output=True, text=True
        )
        assert result.returncode == 0, result.stderr
        return result.stdout.strip().split("|")

    given = {"PYTHON_BIN": "/opt/py/bin/python", "JAVA_HOME": "/opt/jdk"}
    pre_built = tmp_path / "pre_built"
    pre_built.mkdir()
    assert run(pre_built, **given)[:2] == ["/opt/py/bin/python", "/opt/jdk"]

    own = tmp_path / "own"
    (own / "python-dist" / "bin").mkdir(parents=True)
    (own / "python-dist" / "bin" / "python3").write_text("#!/bin/bash\n")
    (own / "python-dist" / "bin" / "python3").chmod(0o755)
    site_packages = own / "python-runtime" / "lib" / "python3.10" / "site-packages"
    site_packages.mkdir(parents=True)
    root = own.resolve()
    python, java, path = run(own, **given)
    # the bundled CPython always wins; JAVA_HOME of extra_environment stays
    assert (python, java) == (f"{root}/python-dist/bin/python3", "/opt/jdk")
    # a virtualenv in python-runtime/ does not hide the flat layers put over it
    assert path == f"{root}/python-runtime:{root}/python-runtime/lib/python3.10/site-packages:"
    assert run(own)[1] == f"{root}/java"


def test_build_vanilla_operation_spec_layer_paths_and_tmpfs():
    config = FlytConfig(service_name="t")
    op = OperationParams(
        file_paths=["//tmp/wheel.whl"],
        layer_paths=["//home/layers/runtime.squashfs"],
        pool="pool",
    )
    builder = build_vanilla_operation_spec(
        title="x",
        job_command="p.py",
        config=config,
        operation_params=op,
        cluster=resolve_flink_cluster(config),
        secure_vault={},
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
    )
    spec = builder.build()
    task = spec["tasks"][MINICLUSTER_TASK]
    assert task["layer_paths"] == ["//home/layers/runtime.squashfs"]
    assert "//tmp/wheel.whl" in task["file_paths"]
    assert "tmpfs_path" in task


def test_build_vanilla_operation_spec_unpacked_layers_no_layer_paths_in_task():
    config = FlytConfig(service_name="t")
    op = OperationParams(
        file_paths=["//layer.squashfs", "//tool", "//wheel.whl"],
        layer_paths=[],
        pool="pool",
    )
    builder = build_vanilla_operation_spec(
        title="x",
        job_command="p.py",
        config=config,
        operation_params=op,
        cluster=resolve_flink_cluster(config),
        secure_vault={},
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
        unpack_squashfs_layers=["//layer.squashfs"],
    )
    spec = builder.build()
    task = spec["tasks"][MINICLUSTER_TASK]
    assert "layer_paths" not in task
    assert task["file_paths"] == ["//layer.squashfs", "//tool", "//wheel.whl"]


def test_build_vanilla_operation_spec_environment_no_hardcoded_flink_paths():
    config = FlytConfig(service_name="t")
    op = OperationParams(file_paths=[], pool="pool")
    builder = build_vanilla_operation_spec(
        title="x",
        job_command="p.py",
        config=config,
        operation_params=op,
        cluster=resolve_flink_cluster(config),
        secure_vault={},
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
    )
    spec = builder.build()
    env = spec["tasks"][MINICLUSTER_TASK]["environment"]
    assert "JAVA_HOME" not in env  # the bundled JRE, unless extra_environment names another Java
    assert 'export JAVA_HOME="${JAVA_HOME:-$_root/java}"' in bootstrap_script()
    assert "FLINK_HOME" not in env
    assert "FLINK_LIB_DIR" not in env
    assert env["YT_ALLOW_HTTP_REQUESTS_TO_YT_FROM_JOB"] == "1"


def test_build_vanilla_operation_spec_java_opts_in_config_yaml():
    config = FlytConfig(service_name="t")
    op = OperationParams(file_paths=[], pool="pool")
    builder = build_vanilla_operation_spec(
        title="x",
        job_command="p.py",
        config=config,
        operation_params=op,
        secure_vault={},
        bootstrap_path="//home/flyt/flyt-bootstrap-1.0.sh",
        cluster=resolve_flink_cluster(config),
    )
    task = builder.build()["tasks"][MINICLUSTER_TASK]
    # The gateway ignores config.yaml's env.java.* when FLINK_ENV_JAVA_OPTS is set.
    assert "FLINK_ENV_JAVA_OPTS" not in task["environment"]
    # flyt's default cpu=2 pins ActiveProcessorCount to 2.
    assert (
        "env.java.default-opts.all: -XX:ActiveProcessorCount=2 -XX:+ExitOnOutOfMemoryError "
        "-Djava.net.preferIPv6Addresses=true" in job_flink_config(task["environment"])
    )
