"""Tests for ytsaurus_flyt.config."""

import os
import tempfile

import pytest

from ytsaurus_flyt.config import ClusterMode, FlytConfig, require_layer_config


class TestFlytConfig:
    def test_defaults(self):
        config = FlytConfig()
        assert config.jar_scan_folder == ""
        assert config.runtime_jar_basenames == []
        assert config.flink_version == ""
        assert config.runtime_python_version == ""
        assert config.squashfs_layer_dirs == {}
        assert config.squashfs_compression == "gzip"
        assert config.network_project is None
        assert config.max_failed_job_count is None  # the launcher picks the per-mode default

    def test_construct_with_known_fields(self):
        config = FlytConfig(
            jar_scan_folder="//home/flink/libs",
            service_name="my_service",
        )
        assert config.jar_scan_folder == "//home/flink/libs"
        assert config.service_name == "my_service"

    def test_from_yaml(self):
        yaml_content = """
jar_scan_folder: "//home/flink/libs"
service_name: "my_service"
runtime_jar_basenames:
  - flink-connector-yt
  - flink-yson
flink_version: "1.20.1"
runtime_python_version: "3.10"
squashfs_layer_dirs:
  base: //home/flyt/layers/base/
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(yaml_content)
            f.flush()
            config = FlytConfig.from_yaml(f.name)

        os.unlink(f.name)

        assert config.jar_scan_folder == "//home/flink/libs"
        assert config.service_name == "my_service"
        assert config.runtime_jar_basenames == ["flink-connector-yt", "flink-yson"]
        assert config.flink_version == "1.20.1"
        assert config.runtime_python_version == "3.10"
        assert config.squashfs_layer_dirs == {"base": "//home/flyt/layers/base"}

    def test_extra_environment(self):
        config = FlytConfig(extra_environment={"MY_VAR": "value"})
        assert config.extra_environment == {"MY_VAR": "value"}

    def test_unknown_squashfs_layer(self):
        with pytest.raises(ValueError, match="squashfs_layer_dirs"):
            FlytConfig(squashfs_layer_dirs={"runtime": "//home/flyt/layers"})

    def test_base_layer_is_either_built_or_pre_built(self):
        with pytest.raises(ValueError, match="pre_built_layer_paths"):
            FlytConfig(squashfs_layer_dirs={"base": "//home/flyt/layers/base"}, pre_built_layer_paths=["//porto/base"])

    def test_invalid_squashfs_compression(self):
        with pytest.raises(ValueError, match="squashfs_compression"):
            FlytConfig(squashfs_compression="brotli")

    def test_user_deps_section(self):
        config = FlytConfig(
            user_deps={"layer_path": "//home/team/deps.squashfs/", "runtime_python_packages": [" requests==2.32.3 "]}
        )
        assert config.user_deps == {
            "layer_path": "//home/team/deps.squashfs",
            "runtime_python_packages": ["requests==2.32.3"],
        }
        assert FlytConfig().user_deps == {}

    @pytest.mark.parametrize(
        "user_deps, error",
        [
            ({"layer_path": "//l.squashfs"}, "needs exactly"),
            ({"layer_path": "//l.squashfs", "runtime_python_packages": [], "extra": 1}, "needs exactly"),
            ({"layer_path": "//l.squashfs", "runtime_python_packages": []}, "must not be empty"),
            ({"layer_path": "", "runtime_python_packages": ["requests"]}, "must not be empty"),
            ({"layer_path": "//l.squashfs", "runtime_python_packages": ["Apache_Flink==1.20.1"]}, "base layer"),
        ],
    )
    def test_invalid_user_deps(self, user_deps, error):
        with pytest.raises(ValueError, match=error):
            FlytConfig(user_deps=user_deps)

    def test_normalize_jar_list_from_string(self):
        cfg = FlytConfig(runtime_jar_basenames="flink-connector-yt")  # type: ignore[arg-type]
        assert cfg.runtime_jar_basenames == ["flink-connector-yt"]

    def test_to_dict_roundtrip_fields(self):
        cfg = FlytConfig(service_name="s", max_failed_job_count=3)
        d = cfg.to_dict()
        assert d["service_name"] == "s"
        assert d["max_failed_job_count"] == 3
        assert "flink_version" in d

    def test_from_yaml_warns_unknown_keys(self):
        yaml_content = """
unknown_key: 1
jar_scan_folder: "//x"
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(yaml_content)
            f.flush()
            path = f.name
        try:
            with pytest.warns(UserWarning, match="unknown"):
                c = FlytConfig.from_yaml(path)
            assert c.jar_scan_folder == "//x"
        finally:
            os.unlink(path)

    def test_from_yaml_squashfs_fields(self):
        yaml_content = """
squashfs_compression: zstd
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(yaml_content)
            f.flush()
            config = FlytConfig.from_yaml(f.name)
        os.unlink(f.name)
        assert config.squashfs_compression == "zstd"


BASE = dict(
    squashfs_layer_dirs={"base": "//home/flyt/layers/base", "flyt": "//home/flyt/layers/flyt"}, flink_version="1.20.1"
)


def test_require_layer_config_ok():
    require_layer_config(FlytConfig(**BASE, runtime_python_version="3.10"))
    # a pre-built base still takes flyt's own layer
    flyt_dir = {"flyt": "//home/flyt/layers/flyt"}
    require_layer_config(FlytConfig(pre_built_layer_paths=["//porto/base"], squashfs_layer_dirs=flyt_dir))
    with pytest.raises(ValueError, match="squashfs_layer_dirs.flyt is required"):
        require_layer_config(FlytConfig(pre_built_layer_paths=["//porto/base"]))


def test_require_layer_config_missing_base_dir():
    with pytest.raises(ValueError, match="squashfs_layer_dirs.base"):
        require_layer_config(FlytConfig(flink_version="1.20.1", runtime_python_version="3.10"))


def test_require_layer_config_missing_flyt_dir():
    with pytest.raises(ValueError, match="squashfs_layer_dirs.flyt"):
        require_layer_config(
            FlytConfig(squashfs_layer_dirs={"base": "//b"}, flink_version="1.20.1", runtime_python_version="3.10")
        )


def test_require_layer_config_missing_flink_version():
    with pytest.raises(ValueError, match="flink_version"):
        require_layer_config(FlytConfig(**{**BASE, "flink_version": ""}, runtime_python_version="3.10"))


def test_require_layer_config_missing_version():
    with pytest.raises(ValueError, match="runtime_python_version"):
        require_layer_config(FlytConfig(**BASE, runtime_python_version=""))


class TestClusterModeConfig:
    def test_defaults_are_minicluster(self):
        config = FlytConfig()
        assert config.cluster_mode == "minicluster"
        assert config.is_application_cluster is False
        assert config.discovery_timeout == 300
        assert config.max_failed_job_count is None

    def test_application_mode_normalizes(self):
        config = FlytConfig(cluster_mode=" Application ", job_yt_proxy=" http://jobs ")
        assert config.cluster_mode == "application"
        assert config.is_application_cluster is True
        assert config.job_yt_proxy == "http://jobs"

    def test_invalid_cluster_mode(self):
        with pytest.raises(ValueError, match="cluster_mode"):
            FlytConfig(cluster_mode="session")

    def test_cluster_mode_is_an_enum_that_round_trips_as_its_string(self):
        config = FlytConfig(cluster_mode=ClusterMode.APPLICATION)
        assert config.cluster_mode is ClusterMode.APPLICATION
        assert FlytConfig(cluster_mode="application").cluster_mode is ClusterMode.APPLICATION
        assert config.cluster_mode == "application"  # a str enum, comparable with the profile value
        assert config.to_dict()["cluster_mode"] == "application"
        assert "cluster_mode: application" in config.to_yaml()

    def test_from_yaml_application_fields(self):
        yaml_content = """
cluster_mode: application
discovery_timeout: 120
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(yaml_content)
            f.flush()
            config = FlytConfig.from_yaml(f.name)
        os.unlink(f.name)
        assert config.is_application_cluster
        assert config.discovery_timeout == 120

    def test_sidecar_command_is_kept_in_any_mode(self):
        assert FlytConfig(cluster_mode="application", sidecar_command=" agent ").sidecar_command == "agent"
        # a profile may carry it while --mode picks the topology per run; minicluster just ignores it
        assert FlytConfig(sidecar_command="agent").sidecar_command == "agent"

    def test_invalid_discovery_timeout(self):
        with pytest.raises(ValueError, match="discovery_timeout"):
            FlytConfig(discovery_timeout=0)
