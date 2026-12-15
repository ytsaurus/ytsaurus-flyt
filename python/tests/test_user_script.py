"""The runner of the job's Python script (run_scripts/user_script.py): which failures are the script's own."""

import sys
import types

import pytest

from ytsaurus_flyt.run_scripts import user_script


def _gateway(monkeypatch, alive):
    """PyFlink's gateway of the script: the runner asks its JVM for the time."""

    def current_time_millis():
        if not alive:
            raise RuntimeError("An error occurred while calling z:java.lang.System.currentTimeMillis")
        return 0

    system = types.SimpleNamespace(currentTimeMillis=current_time_millis)
    jvm = types.SimpleNamespace(java=types.SimpleNamespace(lang=types.SimpleNamespace(System=system)))
    module = types.SimpleNamespace(_gateway=types.SimpleNamespace(jvm=jvm))
    monkeypatch.setitem(sys.modules, "pyflink.java_gateway", module)


def _run(tmp_path, monkeypatch, body):
    script = tmp_path / "job.py"
    script.write_text(body)
    marker = tmp_path / "failed"
    monkeypatch.setenv(user_script.SCRIPT_FAILED_FILE_ENV, str(marker))
    monkeypatch.setattr("sys.argv", [])
    return script, marker


@pytest.mark.parametrize("body", ["raise ValueError('bad query')", "import sys\nsys.exit(3)", "raise SystemExit('no')"])
def test_a_failed_script_exits_with_the_script_failure_code(tmp_path, monkeypatch, body):
    script, marker = _run(tmp_path, monkeypatch, body)
    with pytest.raises(SystemExit) as exit_info:
        user_script.main([str(script), "--x"])
    assert exit_info.value.code == user_script.SCRIPT_FAILED_EXIT_CODE == 64
    assert marker.exists()


@pytest.mark.parametrize("body", ["import sys\nassert sys.argv[1:] == ['--x']", "import sys\nsys.exit(0)"])
def test_a_finished_script_is_not_a_failure(tmp_path, monkeypatch, body):
    script, marker = _run(tmp_path, monkeypatch, body)
    user_script.main([str(script), "--x"])
    assert not marker.exists()


def test_a_script_that_failed_with_a_live_jvm_exits_with_the_script_failure_code(tmp_path, monkeypatch):
    script, marker = _run(tmp_path, monkeypatch, "raise RuntimeError('the job has failed')")
    _gateway(monkeypatch, alive=True)
    with pytest.raises(SystemExit) as exit_info:
        user_script.main([str(script)])
    assert exit_info.value.code == 64
    assert marker.exists()


def test_a_lost_jvm_is_not_the_script_failure(tmp_path, monkeypatch):
    script, marker = _run(tmp_path, monkeypatch, "raise RuntimeError('An error occurred while calling o1.wait')")
    _gateway(monkeypatch, alive=False)
    with pytest.raises(RuntimeError):
        user_script.main([str(script)])
    assert not marker.exists()
