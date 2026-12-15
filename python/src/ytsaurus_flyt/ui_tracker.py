"""Background watcher that surfaces the Flink Web UI URL of a running Vanilla operation."""

from __future__ import annotations

import logging
import re
import socket
import threading
import urllib.parse
import webbrowser
from typing import TYPE_CHECKING, Optional

from ytsaurus_flyt.run_scripts.application.flyt_job_helper import WEB_UI_KEY
from ytsaurus_flyt.yt_client import make_yt_client

if TYPE_CHECKING:
    from yt.wrapper import YtClient

logger = logging.getLogger(__name__)

_OP_ID_RE = re.compile(r"id=([0-9a-f-]{20,})", re.IGNORECASE)
_POLL_S = 5
_TCP_TIMEOUT_S = 5


class _OpIdCapture(logging.Handler):
    """Sniff the operation ID from the yt-client 'Operation started' log line."""

    def __init__(self) -> None:
        super().__init__()
        self._op_id: Optional[str] = None
        self._event = threading.Event()

    @property
    def op_id(self) -> Optional[str]:
        return self._op_id

    def wait(self, stop: threading.Event) -> Optional[str]:
        """Block until op_id is captured or stop is set; return op_id or None."""
        while not stop.is_set():
            if self._event.wait(timeout=1):
                return self._op_id
        return None

    def emit(self, record: logging.LogRecord) -> None:
        if self._event.is_set():
            return
        try:
            msg = record.getMessage()
        except Exception:
            return
        if "Operation started" not in msg:
            return
        m = _OP_ID_RE.search(msg)
        if m:
            self._op_id = m.group(1)
            self._event.set()


def web_ui_url(client: "YtClient", op_id: str) -> Optional[str]:
    """The address of the Flink Web UI that the job has put into the description of its operation."""
    try:
        operation = client.get_operation(op_id, attributes=["runtime_parameters"])
    except Exception as exc:
        logger.debug("get_operation(%s) failed: %s", op_id, exc)
        return None
    description = ((operation.get("runtime_parameters") or {}).get("annotations") or {}).get("description")
    url = description.get(WEB_UI_KEY) if isinstance(description, dict) else None
    # the value carries a YSON attribute (the link tag), and such a string cannot be hashed
    return str(url) if url else None


def _reachable(url: str) -> bool:
    parsed = urllib.parse.urlsplit(url)
    try:
        with socket.create_connection((parsed.hostname, parsed.port), timeout=_TCP_TIMEOUT_S):
            return True
    except (OSError, TypeError, ValueError):
        return False


def _announce_ui_url(url: str, *, open_in_browser: bool) -> None:
    bar = "=" * (len(url) + 4)
    logger.info("%s", bar)
    logger.info("  Flink Web UI: %s", url)
    logger.info("%s", bar)
    # the address may be reachable inside the cluster only
    if not open_in_browser or not _reachable(url):
        return
    try:
        opened = webbrowser.open(url)
    except Exception as exc:
        logger.warning("Could not auto-open Flink Web UI in a browser: %s. Open the URL above manually.", exc)
        return
    if not opened:
        logger.info("Browser did not open automatically. Open the URL above manually.")


def _watch_loop(
    client: "YtClient",
    op_id: str,
    stop: threading.Event,
    open_in_browser: bool,
) -> None:
    logger.info("Waiting for Flink Web UI...")
    announced: Optional[str] = None
    while not stop.is_set():
        url = web_ui_url(client, op_id)
        if url and url != announced:
            if announced is None:
                _announce_ui_url(url, open_in_browser=open_in_browser)
            else:
                logger.info("Job restarted. Flink Web UI: %s", url)
            announced = url
        if stop.wait(_POLL_S):
            return


def _thread_main(
    proxy: str,
    capture: _OpIdCapture,
    stop: threading.Event,
    open_in_browser: bool,
) -> None:
    op_id = capture.wait(stop)
    if not op_id:
        return

    _watch_loop(make_yt_client(proxy), op_id, stop, open_in_browser)


class FlinkUIWatcher:
    """Context manager: background thread that surfaces the Flink Web UI URL.

    Attaches to the Python logging system to capture the operation ID from the
    yt-client 'Operation started' log line, then reads the address the job puts into the
    description of the operation and logs it, again when a restarted job changes it.
    Optionally opens the URL in the default browser, when it is reachable from here.

    Not useful with ``sync=False`` (detach mode) since the process exits before
    the watcher can find the job — skip it in that case.

    Usage::

        with FlinkUIWatcher(proxy="yt.example.com", open_in_browser=True):
            launch_vanilla_job(...)
    """

    def __init__(self, proxy: str, open_in_browser: bool = True) -> None:
        self._proxy = proxy
        self._open = open_in_browser
        self._capture = _OpIdCapture()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def __enter__(self) -> "FlinkUIWatcher":
        logging.getLogger("Yt").addHandler(self._capture)
        self._thread = threading.Thread(
            target=_thread_main,
            args=(self._proxy, self._capture, self._stop, self._open),
            daemon=True,
            name="flink-ui-watcher",
        )
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        logging.getLogger("Yt").removeHandler(self._capture)
