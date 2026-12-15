"""The Flink Web UI address that `flyt run` reads from the description of the operation."""

import threading
import urllib.parse
from unittest.mock import MagicMock, patch

from yt.yson import to_yson_type

from ytsaurus_flyt import ui_tracker
from ytsaurus_flyt.ui_tracker import web_ui_url


def _operation(url=None):
    description = {"Flink Web UI": url} if url else {}
    return {"runtime_parameters": {"annotations": {"description": description}}}


def test_web_ui_url_is_read_from_the_description_of_the_operation() -> None:
    yt = MagicMock()
    # as the job writes it: a string with the link tag of the YT UI
    tagged = to_yson_type("http://[2a02:6b8::1]:27050", attributes={"_type_tag": "url"})
    yt.get_operation.return_value = _operation(tagged)
    url = web_ui_url(yt, "op-1")
    assert url == "http://[2a02:6b8::1]:27050" and type(url) is str
    # urllib caches by the string: one with attributes cannot be hashed
    assert urllib.parse.urlsplit(url).port == 27050
    yt.get_operation.assert_called_once_with("op-1", attributes=["runtime_parameters"])
    # the job has not put it yet, the operation has no annotations, or YT does not answer
    for answer in (_operation(), {"runtime_parameters": {}}, {}):
        yt.get_operation.return_value = answer
        assert web_ui_url(yt, "op-1") is None
    yt.get_operation.side_effect = RuntimeError("proxy unavailable")
    assert web_ui_url(yt, "op-1") is None


def test_watcher_announces_the_address_and_opens_it_only_when_reachable() -> None:
    urls = iter([None, "http://h1:27050", "http://h1:27050", "http://h2:27050"])
    stop = threading.Event()

    def next_url(_client, _op_id):
        url = next(urls, None)
        if url is None and announced:
            stop.set()
        return url

    announced = []
    with (
        patch.object(ui_tracker, "web_ui_url", next_url),
        patch.object(ui_tracker, "_POLL_S", 0),
        patch.object(ui_tracker, "_announce_ui_url", lambda url, open_in_browser: announced.append(url)),
        patch.object(stop, "wait", lambda _t: stop.is_set()),
    ):
        ui_tracker._watch_loop(MagicMock(), "op-1", stop, True)
    # the address of a restarted job is logged, not announced again
    assert announced == ["http://h1:27050"]

    with patch.object(ui_tracker.webbrowser, "open") as browser:
        with patch.object(ui_tracker, "_reachable", return_value=False):
            ui_tracker._announce_ui_url("http://10.0.0.1:27050", open_in_browser=True)
        assert not browser.called
        with patch.object(ui_tracker, "_reachable", return_value=True):
            ui_tracker._announce_ui_url("http://[::1]:27050", open_in_browser=True)
            ui_tracker._announce_ui_url("http://[::1]:27050", open_in_browser=False)
        browser.assert_called_once_with("http://[::1]:27050")
