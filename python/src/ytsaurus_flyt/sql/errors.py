"""The error of a failed statement of a Flink SQL script, as its user reads it."""

from __future__ import annotations

from typing import List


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
