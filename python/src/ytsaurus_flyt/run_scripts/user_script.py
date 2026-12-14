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


def _jvm_is_lost():
    """Asks the JVM of PyFlink's gateway: py4j raises a plain Py4JError for a call the JVM died under."""
    gateway = getattr(sys.modules.get("pyflink.java_gateway"), "_gateway", None)
    if gateway is None:
        return False
    try:
        gateway.jvm.java.lang.System.currentTimeMillis()
    except Exception:
        return True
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
    except Exception:
        if _jvm_is_lost():
            raise
        traceback.print_exc()
    marker = os.environ.get(SCRIPT_FAILED_FILE_ENV)
    if marker:
        open(marker, "w").close()
    sys.exit(SCRIPT_FAILED_EXIT_CODE)


if __name__ == "__main__":
    main(sys.argv[1:])
