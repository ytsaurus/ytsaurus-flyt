"""Shipping of a Flink SQL script as a file of the operation."""

import io
import json
from pathlib import Path

from ytsaurus_flyt.sql.job import format_results, read_events, read_sql_events, script_error, upload_sql_script


def test_upload_sql_script_ships_a_temporary_operation_file(tmp_path: Path) -> None:
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT 1;", encoding="utf-8")

    class FakeYt:
        def __init__(self):
            self.files, self.removed = {}, []

        def mkdir(self, path, recursive):
            pass

        def write_file(self, path, stream):
            self.files[path] = stream.read()

        def remove(self, path, recursive, force):
            self.removed.append(path)

    yt = FakeYt()
    with upload_sql_script(yt, str(sql)) as script:
        tmp_dir = script.rsplit("/", 1)[0]
        assert script == f"{tmp_dir}/script.sql"
        assert yt.files == {script: b"SELECT 1;"}
        assert yt.removed == []
    assert yt.removed == [tmp_dir]


def test_read_sql_events_takes_the_stderr_of_the_job_that_ran_the_script() -> None:
    stderr = {
        "tm": b'FLYT_SQL {"event": "script_finished"}\n',
        "jm": b'a log line\nFLYT_SQL {"event": "row", "values": ["1"]}\nFLYT_SQL {"event": "script_finished"}\n',
    }

    class FakeYt:
        def list_jobs(self, operation_id):
            return {"jobs": [{"id": "tm", "task_name": "taskmanager"}, {"id": "jm", "task_name": "jobmanager"}]}

        def get_job_stderr(self, operation_id, job_id):
            return io.BytesIO(stderr[job_id])

    assert read_sql_events(FakeYt(), "op") == [{"event": "row", "values": ["1"]}, {"event": "script_finished"}]
    # the script has not reported its end: its stderr has not arrived
    stderr["jm"] = b'FLYT_SQL {"event": "row", "values": ["1"]}\n'
    assert read_sql_events(FakeYt(), "op", timeout=0) is None
    # a script that failed has reported its end as well
    stderr["jm"] = b'FLYT_SQL {"event": "script_failed", "error": "boom"}\n'
    assert read_sql_events(FakeYt(), "op", timeout=0) == [{"event": "script_failed", "error": "boom"}]


def test_events_of_a_job_become_text_tables() -> None:
    output = "\n".join(
        [
            "2026-01-01 INFO a log line",
            'FLYT_SQL {"event": "query_result", "row_count": 2, "truncated": true, "columns": ["word", "cnt"]}',
            '2026-01-01 INFO FLYT_SQL {"event": "row", "values": ["copy", "of the log"]}',
            'FLYT_SQL {"event": "row", "values": ["apple", "1"]}',
            "FLYT_SQL not json",
            'FLYT_SQL {"event": "row", "values": ["b", null]}',
            'FLYT_SQL {"event": "query_result", "row_count": 0, "truncated": false, "columns": ["n"]}',
        ]
    )
    assert format_results(read_events(output)) == [
        "Query 1: 2 rows, truncated\nword  | cnt\n------+-----\napple | 1\nb     | NULL",
        "Query 2: 0 rows\nn\n-",
    ]


def test_values_of_a_row_stay_on_its_line() -> None:
    # U+2028 is a line separator for str.splitlines(), and JSON does not escape it
    row = json.dumps({"event": "row", "values": ["a\u2028b", "tab\there\nnext", "  "]}, ensure_ascii=False)
    output = 'FLYT_SQL {"event": "query_result", "truncated": false, "columns": ["x", "y", "z"]}\nFLYT_SQL ' + row
    assert format_results(read_events(output)) == [
        "Query 1: 1 rows\nx   | y               | z\n----+-----------------+---\na\u2028b | tab\\there\\nnext |   "
    ]


def test_script_error_is_the_failed_statement() -> None:
    failed = {"event": "statement_failed", "index": 1, "kind": "query", "error": "Table not found"}
    ended = {"event": "script_failed", "error": "Table not found"}
    assert script_error([failed, ended]) == "Statement 1 (query) failed: Table not found"
    assert script_error([ended]) == "The script failed: Table not found"
    assert script_error([{"event": "script_finished"}]) is None
