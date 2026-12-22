"""Fetching the changes of a query of a Flink SQL script (no PyFlink needed)."""

import contextlib
import threading
import types

import pytest

from ytsaurus_flyt.sql import result as r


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


def test_collect_rows_raises_a_failure_that_is_explained_while_the_timeout_fires() -> None:
    explaining, explained = threading.Event(), threading.Event()

    class Result:
        def collect(self):
            def rows():
                yield [1]
                raise RuntimeError("Job restarted")

            return contextlib.nullcontext(rows())

        def get_job_client(self):
            def status():
                # the restarted job runs again while the failure of its result is explained
                explained.set()
                return _status("RUNNING")

            def cancel():
                raise AssertionError("a query that has failed must not be taken for an idle one")

            return types.SimpleNamespace(cancel=cancel, get_job_status=status)

    def explain(exc):
        explaining.set()
        explained.wait(5)
        return RuntimeError(f"{exc}: the source is gone")

    timer = threading.Timer(0.5, explained.set)
    timer.start()
    with pytest.raises(RuntimeError, match="Job restarted: the source is gone"):
        r.collect_rows(Result(), 10, idle_timeout=0.1, explain=explain)
    timer.cancel()
    assert explaining.is_set()


def test_collect_rows_does_not_explain_the_end_of_a_query_it_has_cancelled() -> None:
    cancelled = threading.Event()

    class Result:
        def collect(self):
            def rows():
                yield [1]
                cancelled.wait()
                raise RuntimeError("the job was cancelled")

            return contextlib.nullcontext(rows())

        def get_job_client(self):
            done = types.SimpleNamespace(result=cancelled.set)
            return types.SimpleNamespace(cancel=lambda: done, get_job_status=lambda: _status("RUNNING"))

    def explain(exc):
        raise AssertionError("the error of a cancelled query is not explained")

    assert r.collect_rows(Result(), 10, idle_timeout=0.1, explain=explain) == ([("+I", [1])], True)
