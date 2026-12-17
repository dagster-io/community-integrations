import io
import json
from unittest import mock

import pytest

from dagster_nodecode import NodecodeResource


class FakeResponse:
    def __init__(self, body: dict):
        self._data = json.dumps(body).encode("utf-8")

    def read(self):
        return self._data

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_chat_posts_to_the_api_and_returns_the_content():
    resource = NodecodeResource(api_key="sk-nc-test")
    with mock.patch("urllib.request.urlopen") as urlopen:
        urlopen.return_value = FakeResponse(
            {"choices": [{"message": {"role": "assistant", "content": "pong"}}]}
        )
        answer = resource.chat([{"role": "user", "content": "ping"}])

    assert answer == "pong"
    request = urlopen.call_args[0][0]
    assert request.full_url == "https://api.nodecode.ai/v1/chat/completions"
    assert request.get_header("Authorization") == "Bearer sk-nc-test"
    payload = json.loads(request.data.decode("utf-8"))
    assert payload == {
        "model": "nodecode-cyber-v1",
        "messages": [{"role": "user", "content": "ping"}],
    }


def test_chat_passes_per_call_options():
    resource = NodecodeResource(
        api_key="sk-nc-test", base_url="https://api.nodecode.ai/v1/"
    )
    with mock.patch("urllib.request.urlopen") as urlopen:
        urlopen.return_value = FakeResponse(
            {"choices": [{"message": {"content": "ok"}}]}
        )
        resource.chat(
            [{"role": "user", "content": "ping"}],
            model="nodecode-cyber-v1",
            temperature=0.2,
            max_tokens=16,
        )

    payload = json.loads(urlopen.call_args[0][0].data.decode("utf-8"))
    assert payload["temperature"] == 0.2
    assert payload["max_tokens"] == 16
    assert urlopen.call_args[0][0].full_url == (
        "https://api.nodecode.ai/v1/chat/completions"
    )


def test_chat_needs_an_api_key():
    resource = NodecodeResource()
    with pytest.raises(ValueError, match="api_key"):
        resource.chat([{"role": "user", "content": "ping"}])


def test_chat_needs_messages():
    resource = NodecodeResource(api_key="sk-nc-test")
    with pytest.raises(ValueError, match="non-empty"):
        resource.chat([])


def test_http_errors_are_raised():
    import urllib.error

    resource = NodecodeResource(api_key="sk-nc-bad")
    error = urllib.error.HTTPError(
        "https://api.nodecode.ai/v1/chat/completions",
        401,
        "Unauthorized",
        {},
        io.BytesIO(b'{"error": "bad key"}'),
    )
    with (
        mock.patch("urllib.request.urlopen", side_effect=error),
        pytest.raises(RuntimeError, match="HTTP 401"),
    ):
        resource.chat([{"role": "user", "content": "ping"}])
