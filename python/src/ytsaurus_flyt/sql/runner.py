"""Run a Flink SQL script inside a flyt job on a PyFlink ``TableEnvironment``.

``flyt run script.sql`` runs it as ``python -m ytsaurus_flyt.sql.runner`` from flyt's package in the job (the
``flyt`` layer, which also brings ``sqlparse``). PyFlink and ``sqlparse`` are imported lazily.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from typing import Any, Dict, Iterable, List, Optional, Sequence

from ytsaurus_flyt.sql.errors import error_message, with_job_failure
from ytsaurus_flyt.sql.result import (
    DEFAULT_RESULT_IDLE_TIMEOUT,
    DEFAULT_RESULT_START_TIMEOUT,
    DEFAULT_ROW_LIMIT,
    RESULT_IDLE_TIMEOUT_KEY,
    RESULT_MODE_KEY,
    RESULT_ROW_LIMIT_KEY,
    RESULT_START_TIMEOUT_KEY,
    check_result_option,
    collect_rows,
    materialize,
    parse_duration,
    parse_row_limit,
)
from ytsaurus_flyt.sql.script import (
    RUNTIME_MODE_KEY,
    StatementKind,
    classify,
    head_words,
    leading_settings,
    parse_set,
    resolve_mode,
    split_statements,
)

logger = logging.getLogger("flyt.sql_runner")

EXECUTION_TARGET_KEY = "execution.target"
REST_PORT_KEY = "rest.port"
# The script itself, for a launcher that has no file to give the job.
SCRIPT_ENV = "FLYT_SQL_SCRIPT"
EVENT_PREFIX = "FLYT_SQL "


def _emit(event: str, **fields: Any) -> None:
    """Machine-readable progress line on stderr (``FLYT_SQL {json}``) for callers such as a QT engine."""
    payload = {"event": event, **fields}
    print(EVENT_PREFIX + json.dumps(payload, ensure_ascii=False, default=str), file=sys.stderr, flush=True)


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
            self._run_show(stmt)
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
            if head_words(stmt, 1) == ["RESET"]:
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
        rest_port = self.context.get(REST_PORT_KEY)
        collected, truncated = collect_rows(
            result,
            limit,
            start_timeout,
            idle_timeout,
            lambda exc: with_job_failure(exc, result.get_job_client(), rest_port),
        )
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

    def _run_show(self, stmt: str) -> None:
        # the result is bounded and is no changelog: the timeouts and the result mode are not for it
        self.query_count += 1
        result = self.t_env.execute_sql(stmt)
        rows, truncated = collect_rows(result, self._result_row_limit())
        columns = result.get_table_schema().get_field_names()
        _emit("query_result", row_count=len(rows), truncated=truncated, columns=columns)
        for _, row in rows:
            _emit("row", values=[None if v is None else str(v) for v in row])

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
