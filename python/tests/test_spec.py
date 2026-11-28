"""Tests for Vanilla spec assembly and run-script selection."""

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.models import OperationParams
from ytsaurus_flyt.spec import MINICLUSTER_TASK, _build_run_script, build_vanilla_operation_spec, resolve_flink_cluster


def test_build_run_script_squashfs_unpack_includes_unpack_fragment():
    cfg = FlytConfig()
    script = _build_run_script(
        "pipeline.py",
        cfg,
        "svc",
        unpack_squashfs_layers=["//layers/base.squashfs", "//layers/flyt 1.squashfs"],
        flink_config={},
    )
    assert "common/01_unpack_runtime_squashfs.sh" in script
    assert "for _sq in base.squashfs 'flyt 1.squashfs'; do" in script
    assert script.index("common/00_set_essentials.sh") < script.index("common/01_unpack_runtime_squashfs.sh")
    assert "common/03_prepare_libs.sh" in script
    assert script.index("common/02_prepare_flink_home.sh") < script.index("common/03_prepare_libs.sh")


def test_build_run_script_uses_set_for_job_args():
    cfg = FlytConfig()
    script = _build_run_script(
        "pipeline.py --foo",
        cfg,
        "svc",
        flink_config={},
    )
    assert "set --" in script
    assert "pipeline.py" in script


def test_build_run_script_squashfs_layer_paths_skips_unpack():
    cfg = FlytConfig()
    script = _build_run_script(
        "pipeline.py",
        cfg,
        "svc",
        flink_config={},
    )
    assert "common/01_unpack_runtime_squashfs.sh" not in script
    assert "common/02_prepare_flink_home.sh" in script
    assert "common/03_prepare_libs.sh" in script
    assert script.index("common/02_prepare_flink_home.sh") < script.index("common/03_prepare_libs.sh")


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
    )
    spec = builder.build()
    env = spec["tasks"][MINICLUSTER_TASK]["environment"]
    assert "JAVA_HOME" not in env  # the bundled JRE, unless extra_environment names another Java
    assert 'export JAVA_HOME="${JAVA_HOME:-$_root/java}"' in spec["tasks"][MINICLUSTER_TASK]["command"]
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
        cluster=resolve_flink_cluster(config),
    )
    task = builder.build()["tasks"][MINICLUSTER_TASK]
    # The gateway ignores config.yaml's env.java.* when FLINK_ENV_JAVA_OPTS is set.
    assert "FLINK_ENV_JAVA_OPTS" not in task["environment"]
    # flyt's default cpu=2 pins ActiveProcessorCount to 2.
    assert (
        "env.java.default-opts.all: -XX:ActiveProcessorCount=2 -XX:+ExitOnOutOfMemoryError "
        "-Djava.net.preferIPv6Addresses=true" in task["command"]
    )
