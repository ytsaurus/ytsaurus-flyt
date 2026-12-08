"""Ship a Flink SQL script as a file of the operation for ``flyt run``.

The job has no service wheel: :mod:`ytsaurus_flyt.sql_runner` comes with flyt's package (the ``flyt`` layer),
so the script is all the job needs besides the layers.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Iterator

if TYPE_CHECKING:
    from yt.wrapper import YtClient

SQL_JOB_SERVICE_NAME = "flyt_sql_job"
SCRIPT_FILENAME = "script.sql"
# The runner is a module of flyt's package. Operation files land in the sandbox root, one level above the job's
# working directory. The runner's own arguments follow the command.
SQL_JOB_COMMAND = ("-m", "ytsaurus_flyt.sql_runner", f"../{SCRIPT_FILENAME}")


@contextlib.contextmanager
def upload_sql_script(yt_client: YtClient, sql_path: str) -> Iterator[str]:
    """Upload the script to a temporary Cypress file for ``file_paths``; removed on exit."""
    from ytsaurus_flyt.wheel_utils import upload_temporary_file  # noqa: PLC0415

    with upload_temporary_file(yt_client, sql_path, SCRIPT_FILENAME) as remote_path:
        yield remote_path
