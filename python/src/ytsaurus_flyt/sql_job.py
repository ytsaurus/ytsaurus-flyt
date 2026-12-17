"""Ship a Flink SQL script as a file of the operation for ``flyt run``.

The job has no service wheel: :mod:`ytsaurus_flyt.sql_runner` comes with flyt's package (the ``flyt`` layer),
so the script is all the job needs besides the layers.
"""

from __future__ import annotations

import contextlib
import json
import time
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Sequence, Tuple

from ytsaurus_flyt.run_script import TASKMANAGER_TASK
from ytsaurus_flyt.sql_runner import EVENT_PREFIX

if TYPE_CHECKING:
    from yt.wrapper import YtClient

SQL_JOB_SERVICE_NAME = "flyt_sql_job"
SCRIPT_FILENAME = "script.sql"
# The runner is a module of flyt's package. Operation files land in the sandbox root, one level above the job's
# working directory. The runner's own arguments follow the command.
SQL_JOB_COMMAND = ("-m", "ytsaurus_flyt.sql_runner", f"../{SCRIPT_FILENAME}")


@contextlib.contextmanager
def upload_sql_script(yt_client: YtClient, sql_path: str) -> Iterator[str]:
    """Upload the script to a temporary Cypress file for ``file_paths``; removed on exit."""
    from ytsaurus_flyt.wheel_utils import upload_temporary_file  # noqa: PLC0415

    with upload_temporary_file(yt_client, sql_path, SCRIPT_FILENAME) as remote_path:
        yield remote_path


def read_events(output: str) -> List[Dict[str, Any]]:
    """The events among the lines of a job's stderr; the lines of a log are skipped."""
    events = []
    # not splitlines(): a value may hold a line separator of Unicode, and JSON leaves it as it is
    for line in output.split("\n"):
        if line.startswith(EVENT_PREFIX):
            with contextlib.suppress(ValueError):
                events.append(json.loads(line[len(EVENT_PREFIX) :]))
    return events


def _cell(value: str) -> str:
    """A value on one line of a table."""
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")


def script_error(events: Sequence[Dict[str, Any]]) -> Optional[str]:
    """Why the script failed, as it reported; None if it has not."""
    for event in events:
        if event.get("event") == "statement_failed":
            return f"Statement {event.get('index')} ({event.get('kind')}) failed: {event.get('error')}"
    for event in events:
        if event.get("event") == "script_failed":
            return f"The script failed: {event.get('error')}"
    return None


def format_results(events: Sequence[Dict[str, Any]]) -> List[str]:
    """A text table per ``query_result`` event with the rows that follow it."""
    results: List[Tuple[Dict[str, Any], List[List[str]]]] = []
    for event in events:
        if event.get("event") == "query_result":
            results.append((event, []))
        elif event.get("event") == "row" and results:
            results[-1][1].append(["NULL" if value is None else _cell(str(value)) for value in event["values"]])
    tables = []
    for number, (result, rows) in enumerate(results, 1):
        columns = [str(column) for column in result["columns"]]
        widths = [max(len(row[i]) for row in [columns, *rows]) for i in range(len(columns))]
        # the last column is not padded: a line ends where its last value does
        lines = [
            " | ".join([*(value.ljust(width) for value, width in zip(row, widths[:-1])), *row[len(widths) - 1 :]])
            for row in [columns, *rows]
        ]
        lines.insert(1, "-+-".join("-" * width for width in widths))
        cut = ", truncated" if result.get("truncated") else ""
        tables.append("\n".join([f"Query {number}: {len(rows)} rows{cut}", *lines]))
    return tables


def read_sql_events(yt_client: YtClient, operation_id: str, timeout: float = 60.0) -> Optional[List[Dict[str, Any]]]:
    """The events of a script that finished or failed, from the stderr of its job; None if they have not arrived in time.

    A finished job is read from the operations archive, where its stderr arrives with a delay.
    """
    deadline = time.monotonic() + timeout
    while True:
        for job in yt_client.list_jobs(operation_id)["jobs"]:
            # the script runs in the JobManager or in the minicluster job
            if str(job.get("task_name") or "").lower() == TASKMANAGER_TASK:
                continue
            with contextlib.suppress(Exception):
                output = yt_client.get_job_stderr(operation_id, job["id"]).read().decode("utf-8", "replace")
                events = read_events(output)
                if any(event.get("event") in ("script_finished", "script_failed") for event in events):
                    return events
        if time.monotonic() > deadline:
            return None
        time.sleep(2)
