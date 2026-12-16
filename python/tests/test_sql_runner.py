"""Pure helpers of the bundled SQL runner (no PyFlink needed)."""

import contextlib
import json
import threading
import types

import pytest

from ytsaurus_flyt import sql_runner as r


def test_split_statements_respects_quotes_and_comments() -> None:
    script = """
    -- comment; with semicolon
    CREATE TABLE t (s STRING) WITH ('connector' = 'datagen', 'x' = 'a;b');
    /* block; comment */
    SELECT 'it''s; fine' FROM t;
    SELECT `we;ird` FROM t;
    SELECT s FROM t /*+ OPTIONS('k' = 'a;b') */ -- trailing; comment
    """
    assert r.split_statements(script) == [
        "CREATE TABLE t (s STRING) WITH ('connector' = 'datagen', 'x' = 'a;b')",
        "SELECT 'it''s; fine' FROM t",
        "SELECT `we;ird` FROM t",
        "SELECT s FROM t /*+ OPTIONS('k' = 'a;b') */",
    ]


def test_split_statements_keeps_statement_set_whole() -> None:
    script = (
        "EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT CASE WHEN 1 = 1 THEN 1 END; INSERT INTO b SELECT 2; END;"
        " SELECT 3;"
    )
    assert r.split_statements(script) == [
        "EXECUTE STATEMENT SET BEGIN\nINSERT INTO a SELECT CASE WHEN 1 = 1 THEN 1 END;\nINSERT INTO b SELECT 2;\nEND",
        "SELECT 3",
    ]
    # a statement set of EXPLAIN and COMPILE PLAN stays whole as well
    for head in ("EXPLAIN", "EXPLAIN ESTIMATED_COST, JSON_EXECUTION_PLAN", "COMPILE AND EXECUTE PLAN '/p.json' FOR"):
        block = f"{head} STATEMENT SET BEGIN INSERT INTO a SELECT 1; INSERT INTO b SELECT 2; END; SELECT 3;"
        assert r.split_statements(block) == [
            f"{head} STATEMENT SET BEGIN\nINSERT INTO a SELECT 1;\nINSERT INTO b SELECT 2;\nEND",
            "SELECT 3",
        ]
    assert r.split_statements("EXPLAIN SELECT 1; EXECUTE PLAN '/p.json';") == [
        "EXPLAIN SELECT 1",
        "EXECUTE PLAN '/p.json'",
    ]
    with pytest.raises(ValueError, match="not closed"):
        r.split_statements("EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1;")


@pytest.mark.parametrize(
    ("stmt", "kind"),
    [
        ("SET 'a' = 'b'", r.StatementKind.SET),
        ("reset 'a'", r.StatementKind.SET),
        ("ADD JAR '/x.jar'", r.StatementKind.OTHER),
        ("INSERT INTO t SELECT 1", r.StatementKind.OTHER),
        ("EXECUTE STATEMENT SET BEGIN\nINSERT INTO t SELECT 1;\nEND", r.StatementKind.OTHER),
        ("SELECT 1", r.StatementKind.QUERY),
        ("WITH c AS (SELECT 1) SELECT * FROM c", r.StatementKind.QUERY),
        ("(SELECT 1) UNION ALL (SELECT 2)", r.StatementKind.QUERY),
        ("SHOW TABLES", r.StatementKind.SHOW),
        ("EXPLAIN SELECT 1", r.StatementKind.SHOW),
        ("EXPLAIN STATEMENT SET BEGIN\nINSERT INTO t SELECT 1;\nEND", r.StatementKind.SHOW),
        ("CALL `system`.compact('t')", r.StatementKind.SHOW),
        ("CREATE TABLE t (a INT) WITH ('connector' = 'print')", r.StatementKind.OTHER),
        ("USE CATALOG c", r.StatementKind.OTHER),
    ],
)
def test_classify(stmt: str, kind: r.StatementKind) -> None:
    assert r.classify(stmt) == kind


def test_parse_set_variants() -> None:
    assert r.parse_set("SET 'execution.runtime-mode' = 'batch'") == ("execution.runtime-mode", "batch")
    assert r.parse_set("SET parallelism.default=4") == ("parallelism.default", "4")
    assert r.parse_set("SET 'k' = 'a = b'") == ("k", "a = b")
    assert r.parse_set("RESET 'k'") == ("k", None)
    assert r.parse_set("SET") is None
    with pytest.raises(ValueError):
        r.parse_set("SET nonsense")


def test_leading_settings_and_mode() -> None:
    stmts = ["SET 'execution.runtime-mode' = 'batch'", "SET 'x' = '1'", "RESET 'x'", "SELECT 1", "SET 'y' = '2'"]
    settings, rest = r.leading_settings(stmts)
    assert settings == {"execution.runtime-mode": "batch"}
    assert rest == ["SELECT 1", "SET 'y' = '2'"]
    assert r.resolve_mode(settings) == "batch"
    assert r.resolve_mode(settings, "streaming") == "batch"
    assert r.resolve_mode({}, "BATCH") == "batch"
    assert r.resolve_mode({}) == "streaming"
    # a bare RESET drops what the script has set so far
    assert r.leading_settings(["SET 'x' = '1'", "RESET", "SET 'y' = '2'", "SELECT 1"])[0] == {"y": "2"}


def test_collect_rows_stops_at_the_limit_without_reading_further() -> None:
    closed = []

    class Result:
        def collect(self):
            class It:
                def __enter__(self):
                    # a streaming query that has produced two rows and blocks on the third
                    def rows():
                        yield [1]
                        yield [2]
                        raise AssertionError("read past the limit")

                    return rows()

                def __exit__(self, *a):
                    closed.append(True)
                    return False

            return It()

    assert r.collect_rows(Result(), 2) == ([("+I", [1]), ("+I", [2])], True)
    assert r.collect_rows(Result(), 0) == ([], True)
    assert closed == [True, True]


def _status(name):
    return types.SimpleNamespace(result=lambda: types.SimpleNamespace(name=name))


def test_collect_rows_cancels_a_query_that_brings_no_change() -> None:
    cancelled = threading.Event()

    class Result:
        def __init__(self, rows, blocks):
            self.rows = rows
            self.blocks = blocks

        def collect(self):
            def rows():
                yield from self.rows
                if self.blocks:
                    cancelled.wait()
                    raise RuntimeError("the job is cancelled")

            return contextlib.nullcontext(rows())

        def get_job_client(self):
            done = types.SimpleNamespace(result=cancelled.set)
            return types.SimpleNamespace(cancel=lambda: done, get_job_status=lambda: _status("RUNNING"))

    two = ([("+I", [1]), ("+I", [2])], True)
    assert r.collect_rows(Result([[1], [2]], blocks=True), 10, start_timeout=5, idle_timeout=0.2) == two
    assert cancelled.is_set()
    cancelled.clear()
    # before the first change the other timeout counts
    assert r.collect_rows(Result([], blocks=True), 10, start_timeout=0.2, idle_timeout=5) == ([], True)
    assert cancelled.is_set()
    cancelled.clear()
    # a query that ends, or reaches the limit, is not cancelled
    assert r.collect_rows(Result([[1]], blocks=False), 10, idle_timeout=5) == ([("+I", [1])], False)
    assert r.collect_rows(Result([[1], [2]], blocks=True), 2, idle_timeout=5) == two
    assert not cancelled.is_set()
    cancelled.set()


def test_materialize_applies_the_changes_of_a_query() -> None:
    changes = [
        ("+I", ["a", "1"]),
        ("+I", ["b", "1"]),
        ("-U", ["a", "1"]),
        ("+U", ["a", "2"]),
        ("+I", ["c", None]),
        ("+I", ["c", None]),
        ("-D", ["c", None]),
        ("-D", ["gone", "1"]),
    ]
    assert r.materialize(changes) == [["b", "1"], ["a", "2"], ["c", None]]
    # a filter over an aggregate passes a -U whose +U it drops, and a +U whose -U it dropped
    having = [("+I", ["a", "1"]), ("-U", ["a", "1"]), ("+I", ["b", "1"]), ("+U", ["c", "2"])]
    assert r.materialize(having) == [["b", "1"], ["c", "2"]]
    # cut between a -U and its +U: the row stays as it was
    cut = [("+I", ["a", "1"]), ("+I", ["b", "1"]), ("-U", ["a", "1"])]
    assert r.materialize(cut, cut=True) == [["a", "1"], ["b", "1"]]
    assert r.materialize(cut) == [["b", "1"]]
    # equal rows stay where they came: the order of a batch ORDER BY is kept
    ordered = [("+I", ["a"]), ("+I", ["b"]), ("+I", ["a"]), ("+I", ["c"]), ("-D", ["a"])]
    assert r.materialize(ordered) == [["a"], ["b"], ["c"]]


def test_collect_rows_takes_a_query_that_ends_as_the_timeout_fires() -> None:
    class Row(list):
        def get_row_kind(self):
            return "+I"

    class Rows:
        def __init__(self, cancel_fails):
            self.cancel_fails = cancel_fails
            self.release = threading.Event()

        def collect(self):
            def rows():
                self.release.wait()
                yield Row([1])

            return contextlib.nullcontext(rows())

        def get_job_client(self):
            def result():
                # the last row comes while the query is being cancelled
                self.release.set()
                if self.cancel_fails:
                    raise RuntimeError("Job is already FINISHED")

            return types.SimpleNamespace(
                cancel=lambda: types.SimpleNamespace(result=result), get_job_status=lambda: _status("RUNNING")
            )

    assert r.collect_rows(Rows(cancel_fails=True), 10, start_timeout=0.2) == ([("+I", [1])], False)
    assert r.collect_rows(Rows(cancel_fails=False), 10, start_timeout=0.2) == ([("+I", [1])], False)


def test_collect_rows_waits_for_a_query_whose_job_is_restarting() -> None:
    class Result:
        def __init__(self):
            self.statuses = ["RESTARTING", "RESTARTING", "FAILED"]
            self.failed = threading.Event()

        def collect(self):
            def rows():
                self.failed.wait()
                raise RuntimeError("the source is gone")
                yield

            return contextlib.nullcontext(rows())

        def get_job_client(self):
            def status():
                status = self.statuses.pop(0)
                if status == "FAILED":
                    self.failed.set()
                return _status(status)

            def cancel():
                raise AssertionError("a restarting job must not be cancelled")

            return types.SimpleNamespace(cancel=cancel, get_job_status=status)

    result = Result()
    with pytest.raises(RuntimeError, match="the source is gone"):
        r.collect_rows(result, 10, start_timeout=0.1)
    assert not result.statuses


def test_runner_checks_its_options_before_a_query_starts(monkeypatch) -> None:
    monkeypatch.setattr(r, "parse_duration", lambda value: float(value.split()[0]))

    class Env:
        def __init__(self, options=None):
            self.options = dict(options or {})
            self.executed = []

        def get_config(self):
            return types.SimpleNamespace(get=self.options.get, set=self.options.__setitem__)

        def execute_sql(self, stmt):
            self.executed.append(stmt)
            raise AssertionError("the query must not start")

    for stmt in (
        "SET 'flyt.sql.result-row-limit' = 'abc'",
        "SET 'flyt.sql.result-row-limit' = '-1'",
        "SET 'flyt.sql.result-mode' = 'tableau'",
        "SET 'flyt.sql.result-idle-timeout' = 'soon'",
    ):
        with pytest.raises(ValueError):
            r.SqlScriptRunner(Env()).run([stmt])
    # a value of the job's configuration is checked by the first query, before its job is submitted
    env = Env({r.RESULT_ROW_LIMIT_KEY: "abc"})
    with pytest.raises(ValueError, match="number of rows"):
        r.SqlScriptRunner(env).run(["SELECT 1"])
    assert not env.executed


def test_query_result_mode(capsys) -> None:
    class Row(list):
        def __init__(self, kind, values):
            super().__init__(values)
            self.kind = kind

        def get_row_kind(self):
            return self.kind

    class Result:
        def collect(self):
            return contextlib.nullcontext(iter([Row("+I", ["a", 1]), Row("-U", ["a", 1]), Row("+U", ["a", 2])]))

        def get_table_schema(self):
            return types.SimpleNamespace(get_field_names=lambda: ["word", "cnt"])

    class Env:
        def __init__(self, conf):
            self.conf = conf

        def execute_sql(self, s):
            return Result()

        def get_config(self):
            return types.SimpleNamespace(get=self.conf.get)

    r.SqlScriptRunner(Env({})).run(["SELECT 1"])
    err = capsys.readouterr().err
    assert '"row_count": 1, "truncated": false, "columns": ["word", "cnt"]' in err
    assert err.count('"event": "row"') == 1 and '"values": ["a", "2"]' in err

    r.SqlScriptRunner(Env({r.RESULT_ROW_LIMIT_KEY: "1"}), batch=True).run(["SELECT 1"])
    assert '"row_count": 1, "truncated": true' in capsys.readouterr().err
    # two changes of the three: the update is cut in half
    r.SqlScriptRunner(Env({r.RESULT_ROW_LIMIT_KEY: "2"}), batch=True).run(["SELECT 1"])
    err = capsys.readouterr().err
    assert '"truncated": true' in err and '"values": ["a", "1"]' in err

    r.SqlScriptRunner(Env({r.RESULT_MODE_KEY: "changelog"})).run(["SELECT 1"])
    err = capsys.readouterr().err
    assert '"row_count": 3, "truncated": false, "columns": ["op", "word", "cnt"]' in err
    assert '"values": ["-U", "a", "1"]' in err and '"values": ["+U", "a", "2"]' in err


def test_runner_submits_jobs_where_they_stand_and_collects_queries(capsys) -> None:
    waited = []

    class FakeResult:
        def __init__(self, rows, job_client=None):
            self._rows = rows
            self.job_client = job_client

        def collect(self):
            rows = self._rows

            class It:
                def __enter__(self):
                    return iter(rows)

                def __exit__(self, *a):
                    return False

            return It()

        def get_table_schema(self):
            class S:
                def get_field_names(self):
                    return ["n"]

            return S()

        def print(self):
            pass

        def get_job_client(self):
            return self.job_client

        def wait(self):
            waited.append(self.job_client.get_job_id())

    class FakeJobClient:
        def __init__(self, job_id):
            self.job_id = job_id

        def get_job_id(self):
            return self.job_id

    class FakeConfig:
        def __init__(self):
            self.values = {}

        def set(self, k, v):
            self.values[k] = v

        def get(self, k, default):
            return self.values.get(k, default)

    class FakeEnv:
        def __init__(self):
            self.executed = []
            self.config = FakeConfig()

        def execute_sql(self, s):
            self.executed.append(s)
            submits = s.startswith(("INSERT", "CREATE TABLE c AS"))
            return FakeResult([[1], [2], [3]], job_client=FakeJobClient(s.split()[2]) if submits else None)

        def get_config(self):
            return self.config

    script = [
        "CREATE TABLE t (n BIGINT) WITH ('connector' = 'datagen')",
        "SET 'pipeline.name' = 'x'",
        "INSERT INTO a SELECT n FROM t",
        "SET 'flyt.sql.result-row-limit' = '2'",
        "SELECT n FROM t",
        "INSERT INTO b SELECT n FROM t",
        "CREATE TABLE c AS SELECT n FROM t",
    ]
    env = FakeEnv()
    runner = r.SqlScriptRunner(env)
    runner.run(script)
    assert env.executed == [s for s in script if not s.startswith("SET")]
    assert env.config.values == {"pipeline.name": "x", r.RESULT_ROW_LIMIT_KEY: "2"}
    # streaming: every job is submitted where it stands and waited for after the script
    assert waited == [] and runner.job_count == 3
    runner.wait_for_jobs()
    assert waited == ["a", "b", "c"]
    # the query is cut at the row limit and echoed to the job log
    err = capsys.readouterr().err
    assert '"event": "query_result", "row_count": 2, "truncated": true, "columns": ["n"]' in err
    assert err.count('"event": "row"') == 2 and '"event": "row", "values": ["1"]' in err
    assert err.count('"event": "job_submitted"') == 3 and '"job_id": "a"' in err

    # batch: a job ends before the next statement runs, which may read what it wrote
    waited.clear()
    batch = r.SqlScriptRunner(FakeEnv(), batch=True)
    batch.run(script[:3])
    assert waited == ["a"] and batch.job_results == []

    # minicluster: nothing that may start a job follows a running one
    env = FakeEnv()
    single = r.SqlScriptRunner(env, one_job=True)
    single.run([*script[:3], "SET 'pipeline.name' = 'y'", "SHOW TABLES"])
    for stmt in ("SELECT n FROM t", "INSERT INTO b SELECT n FROM t", "DROP TABLE t"):
        with pytest.raises(RuntimeError, match="one job at a time and job a of the script is running"):
            single.run([stmt])
    assert env.executed == [script[0], script[2], "SHOW TABLES"]


def test_statement_failed_reports_the_java_cause_chain(capsys) -> None:
    class JavaError:
        def __init__(self, text, cause=None):
            self.text, self.cause = text, cause

        def toString(self):
            return self.text

        def getCause(self):
            return self.cause

    class Py4JError(Exception):
        java_exception = JavaError("TableException: failed", JavaError("ValidationException: Object 'x' not found"))

    class Env:
        def execute_sql(self, s):
            raise Py4JError("long java stack trace")

    runner = r.SqlScriptRunner(Env())
    with pytest.raises(Py4JError):
        runner.run(["DROP TABLE x"], first_index=2)  # after two leading SETs of the script
    event = json.loads(capsys.readouterr().err.split("FLYT_SQL ", 1)[1])
    assert event == {
        "event": "statement_failed",
        "index": 2,
        "kind": "other",
        "error": "TableException: failed\nValidationException: Object 'x' not found",
    }
    assert r.error_message(ValueError("plain")) == "plain"

    class PyFlinkTableException(Exception):
        stack_trace = (
            "org.apache.flink.table.api.TableException: Failed to execute sql\n"
            "\tat org.apache.flink.table.api.internal.TableEnvironmentImpl.executeInternal(TableEnvironmentImpl.java:1060)\n"
            "Caused by: java.io.IOException: Unable to open BLOB Server\n"
            "\t... 14 more\n"
        )

    assert r.error_message(PyFlinkTableException()) == (
        "org.apache.flink.table.api.TableException: Failed to execute sql\njava.io.IOException: Unable to open BLOB Server"
    )


@pytest.mark.parametrize("stmt", ["SET 'execution.runtime-mode' = 'batch'", "RESET 'execution.runtime-mode'"])
def test_runtime_mode_after_the_first_statement_fails(stmt: str, capsys) -> None:
    runner = r.SqlScriptRunner(object())
    with pytest.raises(ValueError, match="cannot change after the first statement"):
        runner.run([stmt], first_index=1)
    assert '"event": "statement_failed", "index": 1, "kind": "set"' in capsys.readouterr().err


def test_reset_takes_back_what_the_script_has_set() -> None:
    class Configuration(dict):
        def remove_config(self, key):
            return self.pop(key, None) is not None

    class Root(dict):
        """The environment's configuration: the leading SETs, and every later one once a statement ran."""

        setString = dict.__setitem__

        def removeKey(self, key):
            self.pop(key, None)

    class JavaTableConfig:
        root = Root(lead="1", a="1", b="2", ctx="script", other="kept")

        def getRootConfiguration(self):
            return self.root

    class Config:
        _j_table_config = JavaTableConfig()

        def __init__(self):
            self.configuration = Configuration()

        def set(self, k, v):
            self.configuration[k] = v

        def get_configuration(self):
            return self.configuration

    class Env:
        config = Config()

        def get_config(self):
            return self.config

    own, root = Env.config.configuration, JavaTableConfig.root
    runner = r.SqlScriptRunner(Env(), set_keys={"lead": "1"}, context={"ctx": "job", "a": "0"})
    runner.run(["SET 'a' = '1'", "SET 'b' = '2'", "SET 'ctx' = 'script'", "RESET 'a'"])
    assert own == {"b": "2", "ctx": "script"}
    # back to the job's value where it has one
    assert root == {"lead": "1", "a": "0", "b": "2", "ctx": "script", "other": "kept"}
    # a bare RESET: the leading SETs of the script too, nothing else of the environment
    runner.run(["RESET"])
    assert own == {} and root == {"a": "0", "ctx": "job", "other": "kept"}


def test_main_reports_a_failure_outside_the_statements(tmp_path, capsys, monkeypatch) -> None:
    def events() -> list:
        lines = capsys.readouterr().err.splitlines()
        return [json.loads(line.split(" ", 1)[1]) for line in lines if line.startswith("FLYT_SQL")]

    script = tmp_path / "s.sql"
    script.write_text("EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1;", encoding="utf-8")
    with pytest.raises(ValueError, match="not closed"):
        r.main([str(script)])
    assert events() == [{"event": "script_failed", "error": "STATEMENT SET is not closed with END"}]

    # a BOM is not part of the leading SET: the script gets as far as the Flink configuration
    def no_flink() -> dict:
        raise RuntimeError("no flink")

    monkeypatch.setattr(r, "context_configuration", no_flink)
    script.write_text("\ufeffSET 'a' = 'b';", encoding="utf-8")
    with pytest.raises(RuntimeError):
        r.main([str(script)])
    assert events() == [{"event": "script_failed", "error": "no flink"}]

    # without a file the script is the variable
    monkeypatch.setenv(r.SCRIPT_ENV, "EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1;")
    with pytest.raises(ValueError, match="not closed"):
        r.main([])
    assert events() == [{"event": "script_failed", "error": "STATEMENT SET is not closed with END"}]
