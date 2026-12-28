"""Running the statements of a Flink SQL script (no PyFlink needed)."""

import contextlib
import json
import types

import pytest

from ytsaurus_flyt.sql import errors
from ytsaurus_flyt.sql import runner as r


def test_runner_checks_its_options_before_a_query_starts() -> None:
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
    # the result of SHOW is reported as the one of a query, the result mode is not applied to it
    capsys.readouterr()
    shown = r.SqlScriptRunner(FakeEnv())
    shown.run(["SET 'flyt.sql.result-mode' = 'changelog'", "SHOW TABLES"])
    err = capsys.readouterr().err
    assert '"event": "query_result", "row_count": 3, "truncated": false, "columns": ["n"]' in err
    assert err.count('"event": "row"') == 3 and shown.query_count == 1


def test_query_of_a_restarted_job_fails_with_the_error_of_the_job(monkeypatch) -> None:
    trace = (
        "org.apache.flink.util.FlinkException: Global failure triggered by OperatorCoordinator\n"
        "\tat org.apache.flink.runtime.source.coordinator.SourceCoordinatorContext.failJob(Unknown Source)\n"
        "Caused by: java.lang.RuntimeException: connecting timeout\n"
        "\t... 4 more\n"
    )
    failure = {"exceptionHistory": {"entries": [{"stacktrace": trace}]}}

    class Result:
        """A query whose result ends with the restart of its job; closing the result ends Flink's REST API."""

        def __init__(self, answers):
            self.answers = list(answers)
            self.asked = []
            self.closed = False

        def get_table_schema(self):
            return types.SimpleNamespace(get_field_names=lambda: ["n"])

        def collect(self):
            result = self

            class It:
                def __enter__(self):
                    def rows():
                        yield [1]
                        raise RuntimeError("Job restarted")

                    return rows()

                def __exit__(self, *a):
                    result.closed = True
                    return False

            return It()

        def get_job_client(self):
            return types.SimpleNamespace(get_job_id=lambda: "j1")

        def rest(self, port, path):
            self.asked.append((port, path))
            if self.closed:
                raise ConnectionError("the cluster of the job is gone")
            return self.answers.pop(0)

    def run(result, batch):
        monkeypatch.setattr(errors, "_flink_rest", result.rest)
        env = types.SimpleNamespace(
            get_config=lambda: types.SimpleNamespace(get=lambda key, default: default),
            execute_sql=lambda stmt: result,
        )
        runner = r.SqlScriptRunner(env, batch=batch, context={r.REST_PORT_KEY: "27050"})
        with pytest.raises(RuntimeError) as failed:
            runner.run(["SELECT n FROM t"])
        return str(failed.value)

    monkeypatch.setattr(errors.time, "sleep", lambda seconds: None)
    explained = (
        "Job restarted\n"
        "org.apache.flink.util.FlinkException: Global failure triggered by OperatorCoordinator\n"
        "java.lang.RuntimeException: connecting timeout"
    )
    # a streaming query is read by a thread, a batch one where it is called: both ask before the result is closed
    for batch in (False, True):
        result = Result([failure])
        assert run(result, batch) == explained
        assert result.asked == [("27050", "/jobs/j1/exceptions?maxExceptions=1")]

    # Flink may answer from a copy of the job that is older than the failure
    result = Result([{"exceptionHistory": {"entries": []}}, failure])
    assert run(result, batch=False) == explained and len(result.asked) == 2

    # a job that never failed, or Flink that cannot be asked, leaves the error of the query as it is
    monkeypatch.setattr(errors, "FAILURE_WAIT", 0)
    assert run(Result([{"exceptionHistory": {"entries": []}}]), batch=False) == "Job restarted"
    for error in (ConnectionError("refused"), errors.http.client.IncompleteRead(b"")):
        monkeypatch.setattr(errors, "_flink_rest", lambda port, path, error=error: (_ for _ in ()).throw(error))
        assert errors.job_failure("j1", "1") is None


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
