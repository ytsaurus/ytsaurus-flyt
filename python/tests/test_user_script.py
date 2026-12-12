"""The runner of the job's Python script (run_scripts/user_script.py): which failures are the script's own."""

import pytest

from ytsaurus_flyt.run_scripts import user_script


class Py4JNetworkError(Exception):
    pass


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


def test_a_lost_jvm_is_not_the_script_failure(tmp_path, monkeypatch):
    body = (
        "from tests.test_user_script import Py4JNetworkError\n"
        "try:\n    raise Py4JNetworkError('gone')\nexcept Exception as e:\n    raise RuntimeError('call failed') from e"
    )
    script, marker = _run(tmp_path, monkeypatch, body)
    with pytest.raises(RuntimeError):
        user_script.main([str(script)])
    assert not marker.exists()
