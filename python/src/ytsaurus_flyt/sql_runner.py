"""Run a Flink SQL script inside a flyt job on a PyFlink ``TableEnvironment``.

``flyt run script.sql`` runs it as ``python -m ytsaurus_flyt.sql_runner`` from flyt's package in the job (the
``flyt`` layer, which also brings ``sqlparse``). PyFlink and ``sqlparse`` are imported lazily. The pure helpers
(splitting, classification) are unit-tested without PyFlink.
"""

from __future__ import annotations

import argparse
import itertools
import json
import logging
import os
import queue
import re
import sys
import threading
from enum import Enum
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger("flyt.sql_runner")

DEFAULT_ROW_LIMIT = 1000
RUNTIME_MODE_KEY = "execution.runtime-mode"
EXECUTION_TARGET_KEY = "execution.target"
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
# The script itself, for a launcher that has no file to give the job.
SCRIPT_ENV = "FLYT_SQL_SCRIPT"
EVENT_PREFIX = "FLYT_SQL "


class StatementKind(str, Enum):
    """Returned by :func:`classify`; a ``str`` so that it goes into the JSON events as its value."""

    SET = "set"
    QUERY = "query"
    SHOW = "show"
    # everything Flink executes as it is
    OTHER = "other"


# EXECUTE, EXPLAIN and COMPILE PLAN ... FOR take a statement set.
_STATEMENT_SET_HEAD = re.compile(r"^\s*((?:EXECUTE|EXPLAIN|COMPILE)\b[^;]*?)\bSTATEMENT\s+SET\s+BEGIN\b", re.I)
_STATEMENT_SET_END = re.compile(r"^\s*END\s*$", re.I)


# --- script parsing ------------------------------------------------------


def split_statements(text: str) -> List[str]:
    """Split a script on ``;`` tokens (sqlparse lexer); comments are dropped, hints are kept.

    ``EXECUTE STATEMENT SET BEGIN ...; ...; END`` is returned as one statement.
    """
    from sqlparse import lexer, tokens

    pieces: List[str] = []
    buf: List[str] = []
    for ttype, value in lexer.tokenize(text):
        if ttype in tokens.Comment and not value.startswith("/*+"):
            buf.append("\n")
        elif ttype is tokens.Punctuation and value == ";":
            pieces.append("".join(buf))
            buf = []
        else:
            buf.append(value)
    pieces.append("".join(buf))
    return _merge_statement_sets([p.strip() for p in pieces if p.strip()])


def _merge_statement_sets(pieces: Sequence[str]) -> List[str]:
    out: List[str] = []
    block: Optional[List[str]] = None
    prefix = ""
    for piece in pieces:
        if block is None:
            head = _STATEMENT_SET_HEAD.match(piece)
            if head:
                prefix = head.group(1).strip()
                first = piece[head.end() :].strip()
                block = [first] if first else []
            else:
                out.append(piece)
        elif _STATEMENT_SET_END.match(piece):
            out.append(f"{prefix} STATEMENT SET BEGIN\n" + ";\n".join(block) + ";\nEND")
            block = None
        else:
            block.append(piece)
    if block is not None:
        raise ValueError("STATEMENT SET is not closed with END")
    return out


def _head_words(stmt: str, count: int = 3) -> List[str]:
    return [w.upper() for w in re.findall(r"[A-Za-z_]+", stmt)[:count]]


def classify(stmt: str) -> StatementKind:
    """Coarse statement kind: decides how the runner executes it."""
    words = _head_words(stmt)
    first = words[0] if words else ""
    if first in ("SET", "RESET"):
        return StatementKind.SET
    if first in ("SELECT", "WITH", "VALUES") or stmt.lstrip().startswith("("):
        return StatementKind.QUERY
    if first in ("SHOW", "DESCRIBE", "DESC", "EXPLAIN", "CALL"):
        return StatementKind.SHOW
    return StatementKind.OTHER


def _unquote(s: str) -> str:
    s = s.strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ("'", '"', "`"):
        inner = s[1:-1]
        return inner.replace("''", "'") if s[0] == "'" else inner
    return s


def parse_set(stmt: str) -> Optional[Tuple[str, Optional[str]]]:
    """``SET 'k' = 'v'`` -> ``(k, v)``; ``RESET 'k'`` -> ``(k, None)``; bare ``SET``/``RESET`` -> ``None``."""
    m = re.match(r"^\s*(SET|RESET)\b(.*)$", stmt, re.I | re.S)
    if not m:
        raise ValueError(f"Not a SET/RESET statement: {stmt!r}")
    body = m.group(2).strip()
    if not body:
        return None
    if m.group(1).upper() == "RESET":
        return _unquote(body), None
    if "=" not in body:
        raise ValueError(f"SET expects key = value, got: {stmt!r}")
    key, value = body.split("=", 1)
    return _unquote(key), _unquote(value)


def leading_settings(statements: Sequence[str]) -> Tuple[Dict[str, str], List[str]]:
    """Collect the SET/RESET statements that precede the first other statement.

    Returns the collected settings and the remaining statements. Later SETs are applied at runtime.
    """
    settings: Dict[str, str] = {}
    for idx, stmt in enumerate(statements):
        if classify(stmt) != StatementKind.SET:
            return settings, list(statements[idx:])
        parsed = parse_set(stmt)
        if parsed is None:
            if _head_words(stmt, 1) == ["RESET"]:
                settings.clear()
            continue
        key, value = parsed
        if value is None:
            settings.pop(key, None)
        else:
            settings[key] = value
    return settings, []


def resolve_mode(settings: Dict[str, str], context_mode: str = "") -> str:
    """``batch`` or ``streaming``: the script's leading SET wins over the job's Flink configuration."""
    value = settings.get(RUNTIME_MODE_KEY) or context_mode or ""
    return "batch" if value.strip().lower() == "batch" else "streaming"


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


def _emit(event: str, **fields: Any) -> None:
    """Machine-readable progress line on stderr (``FLYT_SQL {json}``) for callers such as a QT engine."""
    payload = {"event": event, **fields}
    print(EVENT_PREFIX + json.dumps(payload, ensure_ascii=False, default=str), file=sys.stderr, flush=True)


def error_message(exc: BaseException) -> str:
    """Java cause chain of a failed statement (Flink puts the actual reason in a cause), or ``str(exc)``."""
    cause = getattr(exc, "java_exception", None)
    if cause is None:
        # PyFlink rethrows Flink's table and catalog exceptions with the Java stack trace as their text
        trace = getattr(exc, "stack_trace", None)
        if not isinstance(trace, str):
            return str(exc)
        lines = [line for line in trace.splitlines() if line and not line[0].isspace()]
        return "\n".join(line[len("Caused by: ") :] if line.startswith("Caused by: ") else line for line in lines)
    messages: List[str] = []
    while cause is not None:
        messages.append(str(cause.toString()))
        cause = cause.getCause()
    return "\n".join(messages)


# --- execution -------------------------------------------------------------


def context_configuration() -> Dict[str, str]:
    """The job's ``config.yaml`` (flyt run -D, --flink-conf, the profile): what the script's SETs go over."""
    from pyflink.java_gateway import get_gateway

    conf = get_gateway().jvm.org.apache.flink.configuration.GlobalConfiguration.loadConfiguration()
    return dict(conf.toMap())


def create_table_environment(mode: str, settings: Dict[str, str]) -> Any:
    """A TableEnvironment over the job's context configuration, with the script's leading SETs on top."""
    from pyflink.common import Configuration
    from pyflink.table import EnvironmentSettings, TableEnvironment

    conf = Configuration()
    for key, value in settings.items():
        conf.set_string(key, value)
    builder = EnvironmentSettings.new_instance().with_configuration(conf)
    builder = builder.in_batch_mode() if mode == "batch" else builder.in_streaming_mode()
    return TableEnvironment.create(builder.build())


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


def collect_rows(
    table_result: Any, limit: int, start_timeout: Optional[float] = None, idle_timeout: Optional[float] = None
) -> Tuple[List[Tuple[str, List[Any]]], bool]:
    """Up to ``limit`` changes of a query result, each with its row kind; the flag says the result was cut.

    A running query is cancelled once it brings no change for ``idle_timeout`` seconds, ``start_timeout`` before
    the first one; a query whose job is starting or restarting is waited for.
    """
    if not start_timeout and not idle_timeout:
        with table_result.collect() as it:
            # stops at the limit without asking for the next row: a streaming query may never produce it
            rows = [(_row_kind(row), _row_values(row)) for row in itertools.islice(it, limit)]
        return rows, len(rows) >= limit

    # collect() blocks on the next row, so a thread reads and this one watches the clock
    changes: "queue.Queue[Any]" = queue.Queue()

    def read() -> None:
        try:
            with table_result.collect() as it:
                for row in itertools.islice(it, limit):
                    changes.put((_row_kind(row), _row_values(row)))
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
        return ended

    while True:
        try:
            change = changes.get(timeout=(idle_timeout if rows else start_timeout) or None)
        except queue.Empty:
            try:
                client = table_result.get_job_client()
                if client.get_job_status().result().name != "RUNNING":
                    # starting or restarting after a failure: no change is no sign of an idle query
                    continue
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


class SqlScriptRunner:
    def __init__(
        self,
        t_env: Any,
        *,
        batch: bool = False,
        one_job: bool = False,
        set_keys: Iterable[str] = (),
        context: Optional[Dict[str, str]] = None,
    ) -> None:
        self.t_env = t_env
        self.batch = batch
        # minicluster mode: every job starts a MiniCluster on the ports of the YT job
        self.one_job = one_job
        # what the script has SET so far, the leading ones included: a bare RESET takes them back
        self.set_keys = set(set_keys)
        # the job's Flink configuration: what RESET returns an option to
        self.context = context or {}
        # submitted and not waited for yet
        self.job_results: List[Any] = []
        self.job_count = 0
        self.query_count = 0

    def run(self, statements: Sequence[str], first_index: int = 0) -> None:
        """``first_index``: position of the first statement in the whole script, for the events."""
        for index, stmt in enumerate(statements, first_index):
            kind = classify(stmt)
            logger.info("Statement %d (%s): %s", index, kind.value, stmt.splitlines()[0][:120])
            try:
                self._execute(kind, stmt)
            except Exception as exc:
                _emit("statement_failed", index=index, kind=kind, error=error_message(exc))
                raise

    def _execute(self, kind: StatementKind, stmt: str) -> None:
        if kind == StatementKind.SET:
            self._apply_set(stmt)
            return
        if self.one_job and self.job_results and kind != StatementKind.SHOW:
            job_id = self.job_results[0].get_job_client().get_job_id()
            raise RuntimeError(
                f"minicluster mode runs one job at a time and job {job_id} of the script is running: nothing but "
                "SET, SHOW, DESCRIBE and EXPLAIN can follow it. Put the INSERTs into one EXECUTE STATEMENT SET "
                "or run the script with --mode application"
            )
        if kind == StatementKind.QUERY:
            self._run_query(stmt)
        elif kind == StatementKind.SHOW:
            self.t_env.execute_sql(stmt).print()
        else:
            # DDL returns no job; INSERT, a statement set, CREATE TABLE AS, UPDATE or DELETE submits one.
            result = self.t_env.execute_sql(stmt)
            client = result.get_job_client()
            if client is None:
                return
            self.job_count += 1
            _emit("job_submitted", job_id=str(client.get_job_id()))
            if self.batch:
                # a later statement may read what this one writes
                result.wait()
            else:
                self.job_results.append(result)

    def _apply_set(self, stmt: str) -> None:
        parsed = parse_set(stmt)
        if parsed is None:
            if _head_words(stmt, 1) == ["RESET"]:
                self._reset(sorted(self.set_keys))
            return
        key, value = parsed
        if key == RUNTIME_MODE_KEY:
            raise ValueError(f"{key!r} cannot change after the first statement that is not SET or RESET")
        if value is None:
            self._reset([key])
        else:
            check_result_option(key, value)
            self.t_env.get_config().set(key, value)
            self.set_keys.add(key)

    def _reset(self, keys: Sequence[str]) -> None:
        """Without the script's value an option is the one of the job's Flink configuration again."""
        config = self.t_env.get_config()
        # Executing a statement copies the options into the environment's configuration, and the leading SETs
        # are there from the start: an option is put back in both places.
        root = config._j_table_config.getRootConfiguration()
        for key in keys:
            config.get_configuration().remove_config(key)
            if key in self.context:
                root.setString(key, self.context[key])
            else:
                root.removeKey(key)
            self.set_keys.discard(key)

    def _run_query(self, stmt: str) -> None:
        self.query_count += 1
        # the options are read before the query starts: a bad value must not leave its job behind
        mode = self.t_env.get_config().get(RESULT_MODE_KEY, "table").strip().lower()
        check_result_option(RESULT_MODE_KEY, mode)
        limit = self._result_row_limit()
        start_timeout = self._result_timeout(RESULT_START_TIMEOUT_KEY, DEFAULT_RESULT_START_TIMEOUT)
        idle_timeout = self._result_timeout(RESULT_IDLE_TIMEOUT_KEY, DEFAULT_RESULT_IDLE_TIMEOUT)
        result = self.t_env.execute_sql(stmt)
        columns = result.get_table_schema().get_field_names()
        collected, truncated = collect_rows(result, limit, start_timeout, idle_timeout)
        changes = [(kind, [None if v is None else str(v) for v in row]) for kind, row in collected]
        if mode == "table":
            rows = materialize(changes, cut=truncated)
        else:
            columns = ["op", *columns]
            rows = [[kind, *values] for kind, values in changes]
        _emit("query_result", row_count=len(rows), truncated=truncated, columns=columns)
        # an event per row: other lines of the job's log may come between them
        for row in rows:
            _emit("row", values=row)

    def _result_row_limit(self) -> int:
        value = self.t_env.get_config().get(RESULT_ROW_LIMIT_KEY, "").strip()
        return parse_row_limit(value) if value else DEFAULT_ROW_LIMIT

    def _result_timeout(self, key: str, default: float) -> Optional[float]:
        if self.batch:
            # a batch query brings its rows at the end and ends by itself
            return None
        value = self.t_env.get_config().get(key, "").strip()
        return parse_duration(value) if value else default

    def wait_for_jobs(self) -> None:
        """Both cluster modes end the Flink cluster with the script, so it stays until its jobs finish."""
        for result in self.job_results:
            result.wait()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="flyt-sql-runner", description="Execute a Flink SQL script with PyFlink.")
    parser.add_argument("script", nargs="?", help=f"Path to the .sql file; without it the script is ${SCRIPT_ENV}.")
    parser.add_argument("--row-limit", type=int, help=f"Max SELECT rows printed: sets {RESULT_ROW_LIMIT_KEY}.")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        stream=sys.stderr, level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    )
    args = build_arg_parser().parse_args(argv)
    try:
        run_script(args.script, args.row_limit)
    except Exception as exc:
        # the last event of a script that fails anywhere, a statement_failed may precede it
        _emit("script_failed", error=error_message(exc))
        raise
    return 0


def run_script(path: Optional[str], row_limit: Optional[int] = None) -> None:
    if path is None:
        text = os.environ[SCRIPT_ENV]
    else:
        # utf-8-sig: editors on Windows put a BOM first
        with open(path, encoding="utf-8-sig") as f:
            text = f.read()
    statements = split_statements(text)
    if not statements:
        raise ValueError(f"No statements found in {path or SCRIPT_ENV}")

    settings, remaining = leading_settings(statements)
    context = context_configuration()
    # --row-limit goes over the job's configuration, a SET of the script over it
    given = {} if row_limit is None else {RESULT_ROW_LIMIT_KEY: str(row_limit)}
    context.update(given)
    mode = resolve_mode(settings, context.get(RUNTIME_MODE_KEY, ""))
    settings.pop(RUNTIME_MODE_KEY, None)
    _emit("script_started", statements=len(statements), mode=mode, settings=sorted(settings))

    t_env = create_table_environment(mode, {**given, **settings})
    runner = SqlScriptRunner(
        t_env,
        batch=mode == "batch",
        one_job=t_env.get_config().get(EXECUTION_TARGET_KEY, "") == "local",
        set_keys=settings,
        context=context,
    )
    runner.run(remaining, first_index=len(statements) - len(remaining))
    runner.wait_for_jobs()
    _emit("script_finished", queries=runner.query_count, jobs=runner.job_count)


if __name__ == "__main__":
    sys.exit(main())
