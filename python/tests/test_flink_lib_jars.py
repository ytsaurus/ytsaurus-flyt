"""Tests for Flink lib JAR resolution."""

from unittest.mock import MagicMock

from ytsaurus_flyt.config import FlytConfig
from ytsaurus_flyt.flink_lib_jars import resolve_flink_lib_jars


def test_resolve_includes_only_runtime_jar_basenames():
    yt = MagicMock()
    yt.list.return_value = [
        "flink-connector-ytsaurus-1.0.0.jar",
        "flink-yson-2.1.0.jar",
    ]
    cfg = FlytConfig(
        jar_scan_folder="//home/flyt/libraries",
        runtime_jar_basenames=["flink-connector-ytsaurus.jar", "flink-yson"],
    )
    result = resolve_flink_lib_jars(yt, cfg)
    assert set(result.yt_paths) == {
        "//home/flyt/libraries/flink-connector-ytsaurus-1.0.0.jar",
        "//home/flyt/libraries/flink-yson-2.1.0.jar",
    }


def test_resolve_extra_basenames():
    yt = MagicMock()
    yt.list.return_value = [
        "flink-connector-ytsaurus-1.0.0.jar",
        "extra-lib-1.0.0.jar",
    ]
    cfg = FlytConfig(
        jar_scan_folder="//home/flyt/libraries",
        runtime_jar_basenames=["flink-connector-ytsaurus"],
    )
    result = resolve_flink_lib_jars(yt, cfg, extra_basenames=["extra-lib"])
    assert set(result.yt_paths) == {
        "//home/flyt/libraries/flink-connector-ytsaurus-1.0.0.jar",
        "//home/flyt/libraries/extra-lib-1.0.0.jar",
    }


def test_plugins_are_resolved_apart_from_the_lib_jars():
    yt = MagicMock()
    yt.list.return_value = ["flink-yson-2.1.0.jar", "flink-s3-fs-presto-1.20.0.jar", "flink-s3-fs-presto-1.20.1.jar"]
    cfg = FlytConfig(
        jar_scan_folder="//home/flyt/libraries",
        runtime_jar_basenames=["flink-yson"],
        flink_plugin_basenames=["flink-s3-fs-presto"],
    )
    result = resolve_flink_lib_jars(yt, cfg)
    assert result.yt_paths == ["//home/flyt/libraries/flink-yson-2.1.0.jar"]
    assert result.plugin_yt_paths == ["//home/flyt/libraries/flink-s3-fs-presto-1.20.1.jar"]
