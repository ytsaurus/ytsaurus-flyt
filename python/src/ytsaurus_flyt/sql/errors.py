"""The error of a failed statement of a Flink SQL script, as its user reads it."""

from __future__ import annotations

import http.client
import json
import time
import urllib.request
from typing import Any, List, Optional


def error_message(exc: BaseException) -> str:
    """Java cause chain of a failed statement (Flink puts the actual reason in a cause), or ``str(exc)``."""
    cause = getattr(exc, "java_exception", None)
    if cause is None:
        # PyFlink rethrows Flink's table and catalog exceptions with the Java stack trace as their text
        trace = getattr(exc, "stack_trace", None)
        if not isinstance(trace, str):
            return str(exc)
        return _trace_messages(trace)
    messages: List[str] = []
    while cause is not None:
        messages.append(str(cause.toString()))
        cause = cause.getCause()
    return "\n".join(messages)


def _trace_messages(trace: str) -> str:
    """The cause chain of a Java stack trace, a line per exception."""
    lines = [line for line in trace.splitlines() if line and not line[0].isspace()]
    return "\n".join(line[len("Caused by: ") :] if line.startswith("Caused by: ") else line for line in lines)


def _flink_rest(port: str, path: str) -> Any:
    # the runner is in the JVM of the JobManager or of the MiniCluster; no proxy of the environment is used
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(f"http://localhost:{port}{path}", timeout=10) as response:
        return json.load(response)


# Flink answers about a job from a copy it renews every web.refresh-interval, 3 s unless set: a failure may come late.
FAILURE_WAIT = 4.0


def job_failure(job_id: str, rest_port: str) -> Optional[str]:
    """The error that last failed the job, as Flink's REST API tells it; None when there is none to tell."""
    deadline = time.monotonic() + FAILURE_WAIT
    while True:
        try:
            body = _flink_rest(rest_port, f"/jobs/{job_id}/exceptions?maxExceptions=1")
        except (OSError, ValueError, http.client.HTTPException):
            return None
        entries = (body.get("exceptionHistory") or {}).get("entries") or []
        trace = entries[0].get("stacktrace") if entries else body.get("root-exception")
        if trace:
            return _trace_messages(trace)
        if time.monotonic() >= deadline:
            return None
        time.sleep(0.5)


def with_job_failure(exc: Exception, job_client: Any, rest_port: Optional[str]) -> Exception:
    """``exc``, or an error that also tells what failed the job when Flink knows it and ``exc`` does not say it."""
    if job_client is None or not rest_port:
        return exc
    # without checkpoints Flink ends the result once its job restarts, and does not say what failed the job
    message = error_message(exc)
    cause = job_failure(str(job_client.get_job_id()), rest_port)
    if cause and cause.splitlines()[-1] not in message:
        return RuntimeError(f"{message}\n{cause}")
    return exc
