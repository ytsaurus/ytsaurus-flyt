"""The result of a query of a Flink SQL script: its options, fetching its changes and the rows they leave."""

from __future__ import annotations

import itertools
import queue
import threading
from typing import Any, Callable, Iterator, List, Optional, Sequence, Tuple

Explain = Callable[[Exception], Exception]

DEFAULT_ROW_LIMIT = 1000
# `table` applies the changes of a query, `changelog` prints them: the result modes of Flink's SQL client.
RESULT_MODE_KEY = "flyt.sql.result-mode"
RESULT_MODES = ("table", "changelog")
# How many changes of a query are fetched; --row-limit of the runner sets it over the job's configuration.
RESULT_ROW_LIMIT_KEY = "flyt.sql.result-row-limit"
# How long a streaming query may bring no change before the runner takes what it has; 0 waits forever.
RESULT_IDLE_TIMEOUT_KEY = "flyt.sql.result-idle-timeout"
DEFAULT_RESULT_IDLE_TIMEOUT = 60.0
# The same before the first change: the cluster may still be starting.
RESULT_START_TIMEOUT_KEY = "flyt.sql.result-start-timeout"
DEFAULT_RESULT_START_TIMEOUT = 300.0


def _row_values(row: Any) -> List[Any]:
    values = getattr(row, "_values", None)
    return list(values) if values is not None else list(row)


def _row_kind(row: Any) -> str:
    kind = getattr(row, "get_row_kind", None)
    return str(kind()) if kind is not None else "+I"


def materialize(changes: Sequence[Tuple[str, List[Optional[str]]]], cut: bool = False) -> List[List[Optional[str]]]:
    """The rows that the changes of a query leave: -U and -D take a row equal to theirs back.

    ``cut``: the changes may end between a -U and its +U, so a last -U does not count.
    """
    if cut and changes and changes[-1][0] == "-U":
        changes = changes[:-1]
    rows: List[List[Optional[str]]] = []
    for kind, values in changes:
        if kind in ("+I", "+U"):
            rows.append(values)
            continue
        # the last equal row goes, as in Flink's SQL client: the others keep their order
        for index in range(len(rows) - 1, -1, -1):
            if rows[index] == values:
                del rows[index]
                break
    return rows


def parse_duration(value: str) -> float:
    """Seconds of a Flink duration such as ``30 s`` or ``5 min``."""
    from pyflink.java_gateway import get_gateway

    return get_gateway().jvm.org.apache.flink.util.TimeUtils.parseDuration(value).toMillis() / 1000


def parse_row_limit(value: str) -> int:
    try:
        limit = int(value)
    except ValueError:
        limit = -1
    if limit < 0:
        raise ValueError(f"{RESULT_ROW_LIMIT_KEY!r} is {value!r}: a number of rows, 0 or more, is expected")
    return limit


def check_result_option(key: str, value: str) -> None:
    """Fails on a value of the runner's own option that a query could not use."""
    if key == RESULT_MODE_KEY and value.strip().lower() not in RESULT_MODES:
        raise ValueError(f"{key!r} is {value!r}: one of {', '.join(RESULT_MODES)} is expected")
    if key == RESULT_ROW_LIMIT_KEY:
        parse_row_limit(value)
    if key in (RESULT_IDLE_TIMEOUT_KEY, RESULT_START_TIMEOUT_KEY):
        parse_duration(value)


def _changes(table_result: Any, limit: int, explain: Explain) -> Iterator[Tuple[str, List[Any]]]:
    with table_result.collect() as it:
        try:
            # stops at the limit without asking for the next row: a streaming query may never produce it
            for row in itertools.islice(it, limit):
                yield _row_kind(row), _row_values(row)
        except Exception as exc:
            # asked before the result is closed: closing it cancels the job, and a MiniCluster ends with its job
            explained = explain(exc)
            if explained is exc:
                raise
            raise explained from exc


def collect_rows(
    table_result: Any,
    limit: int,
    start_timeout: Optional[float] = None,
    idle_timeout: Optional[float] = None,
    explain: Explain = lambda exc: exc,
) -> Tuple[List[Tuple[str, List[Any]]], bool]:
    """Up to ``limit`` changes of a query result, each with its row kind; the flag says the result was cut.

    A running query is cancelled once it brings no change for ``idle_timeout`` seconds, ``start_timeout`` before
    the first one; a query whose job is starting is waited for. ``explain`` gets the error the
    result ended with while its job can still be asked, and returns the error to raise.
    """
    if not start_timeout and not idle_timeout:
        rows = list(_changes(table_result, limit, explain))
        return rows, len(rows) >= limit

    # collect() blocks on the next row, so a thread reads and this one watches the clock
    changes: "queue.Queue[Any]" = queue.Queue()

    cancelled = threading.Event()
    failed = threading.Event()

    def explain_failure(exc: Exception) -> Exception:
        # a query this thread's caller has cancelled ends with an error that needs no explaining
        if cancelled.is_set():
            return exc
        # said before the explaining, which takes time: the caller must not take the query for an idle one
        failed.set()
        return explain(exc)

    def read() -> None:
        try:
            for change in _changes(table_result, limit, explain_failure):
                changes.put(change)
            changes.put(None)
        except BaseException as exc:
            changes.put(exc)

    reader = threading.Thread(target=read, name="flyt-sql-collect", daemon=True)
    reader.start()
    rows = []

    def drain() -> bool:
        """Takes what the reader has put since the timeout; true if the query ended by itself."""
        reader.join(DEFAULT_RESULT_IDLE_TIMEOUT)
        ended = False
        while not changes.empty():
            change = changes.get()
            if change is None:
                ended = True
            elif not isinstance(change, BaseException):
                rows.append(change)
            elif failed.is_set():
                raise change
        return ended

    while True:
        try:
            change = changes.get(timeout=(idle_timeout if rows else start_timeout) or None)
        except queue.Empty:
            if failed.is_set():
                continue
            try:
                client = table_result.get_job_client()
                if client.get_job_status().result().name != "RUNNING":
                    # starting or restarting after a failure: no change is no sign of an idle query
                    continue
                cancelled.set()
                client.cancel().result()
            except Exception:
                # the query may have ended at the same moment: then there is nothing to cancel
                if not drain():
                    raise
                return rows, len(rows) >= limit
            return rows, not drain() or len(rows) >= limit
        if change is None:
            return rows, len(rows) >= limit
        if isinstance(change, BaseException):
            raise change
        rows.append(change)
