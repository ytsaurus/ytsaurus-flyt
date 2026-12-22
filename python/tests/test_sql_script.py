"""Splitting and classification of the statements of a Flink SQL script (no PyFlink needed)."""

import pytest

from ytsaurus_flyt.sql import script as r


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
