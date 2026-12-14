"""Runs the job's Python script and reports how it ended.

A script that raises an exception or exits with a non-zero code would end the same way on another run: a wrong
query or wrong parameters, a Flink job that reached FAILED. The job then exits with ``SCRIPT_FAILED_EXIT_CODE``
and the operation fails at once (``job_fails_tolerance`` of the spec). When the JVM is gone (killed, out of
memory), the script is not at fault: the exception goes on and YT restarts the job.

Usage: ``python -m ytsaurus_flyt.run_scripts.user_script <script.py | -m module> [args...]``. Standard library only.
"""

import os
import runpy
import sys
import traceback

SCRIPT_FAILED_EXIT_CODE = 64
# Flink's Python driver does not pass the script's exit code on: the JobManager's run script names a file here.
SCRIPT_FAILED_FILE_ENV = "FLYT_SCRIPT_FAILED_FILE"


def _jvm_is_lost(exc):
    """py4j raises Py4JNetworkError when the gateway JVM is gone (killed, out of memory)."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        if type(exc).__name__ == "Py4JNetworkError":
            return True
        seen.add(id(exc))
        exc = exc.__cause__ or exc.__context__
    return False


def _run(argv):
    if argv[0] == "-m":
        sys.argv = list(argv[1:])
        runpy.run_module(argv[1], run_name="__main__", alter_sys=True)
        return
    sys.argv = list(argv)
    runpy.run_path(argv[0], run_name="__main__")


def main(argv):
    if not argv or (argv[0] == "-m" and len(argv) < 2):
        raise SystemExit("usage: user_script <script.py | -m module> [args...]")
    try:
        _run(argv)
        return
    except SystemExit as exc:
        if exc.code in (None, 0):
            return
        if not isinstance(exc.code, int):
            print(exc.code, file=sys.stderr)
    except Exception as exc:
        if _jvm_is_lost(exc):
            raise
        traceback.print_exc()
    marker = os.environ.get(SCRIPT_FAILED_FILE_ENV)
    if marker:
        open(marker, "w").close()
    sys.exit(SCRIPT_FAILED_EXIT_CODE)


if __name__ == "__main__":
    main(sys.argv[1:])
