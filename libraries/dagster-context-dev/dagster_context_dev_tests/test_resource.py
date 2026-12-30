import traceback

import httpx
import pytest
from dagster import EnvVar, Failure, asset, materialize

from dagster_context_dev import ContextDevResource

KEY = "synthetic-context-key"
RESULT = {
    "title": "Python",
    "url": "https://docs.python.org/3/",
    "highlights": ["Python documentation"],
}


def response(payload, status=200):
    return httpx.Response(status, json=payload)


def test_native_asset(monkeypatch):
    monkeypatch.setenv("CONTEXT_DEV_API_KEY", KEY)
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs))
        return response({"results": [RESULT]})

    monkeypatch.setattr(httpx, "post", post)

    @asset
    def research(context_dev: ContextDevResource):
        return context_dev.search("Python documentation", limit=2)

    result = materialize(
        [research],
        resources={
            "context_dev": ContextDevResource(api_key=EnvVar("CONTEXT_DEV_API_KEY"))
        },
    )
    assert result.success
    assert result.output_for_node("research") == [RESULT]
    url, kwargs = calls[0]
    assert url == "https://api.context.dev/v1/search"
    assert kwargs["headers"]["Authorization"] == f"Bearer {KEY}"
    assert kwargs["json"] == {
        "query": "Python documentation",
        "index": {"id": "web", "highlights": {}},
        "limit": 2,
    }
    assert kwargs["timeout"] == 30
    assert kwargs["follow_redirects"] is False


@pytest.mark.parametrize(
    "payload",
    [
        {"results": []},
        {"results": [RESULT]},
        {"results": [{"url": "https://example.com"}]},
    ],
)
def test_results(monkeypatch, payload):
    monkeypatch.setattr(httpx, "post", lambda *args, **kwargs: response(payload))
    assert ContextDevResource(api_key=KEY).search("research") == payload["results"]


@pytest.mark.parametrize(
    "payload",
    [{}, {"results": None}, {"results": "invalid"}, {"results": ["invalid"]}, []],
)
def test_malformed_response(monkeypatch, payload):
    monkeypatch.setattr(httpx, "post", lambda *args, **kwargs: response(payload))
    with pytest.raises(Failure, match="invalid response"):
        ContextDevResource(api_key=KEY).search("research")


@pytest.mark.parametrize("status", [301, 401, 429, 500])
def test_http_failure(monkeypatch, status):
    monkeypatch.setattr(
        httpx, "post", lambda *args, **kwargs: response({"error": KEY}, status)
    )
    with pytest.raises(Failure) as caught:
        ContextDevResource(api_key=KEY).search("research")
    assert str(status) in str(caught.value)
    assert KEY not in "".join(traceback.format_exception(caught.value))
    assert caught.value.__context__ is None


def test_transport_privacy(monkeypatch):
    def post(*args, **kwargs):
        raise httpx.ReadTimeout(f"Authorization Bearer {KEY!r}")

    monkeypatch.setattr(httpx, "post", post)
    with pytest.raises(Failure) as caught:
        ContextDevResource(api_key=KEY).search("research")
    assert KEY not in "".join(traceback.format_exception(caught.value))
    assert caught.value.__context__ is None


def test_invalid_json_privacy(monkeypatch):
    monkeypatch.setattr(
        httpx, "post", lambda *args, **kwargs: httpx.Response(200, content=KEY)
    )
    with pytest.raises(Failure, match="invalid response") as caught:
        ContextDevResource(api_key=KEY).search("research")
    assert KEY not in "".join(traceback.format_exception(caught.value))
    assert caught.value.__context__ is None


@pytest.mark.parametrize(
    "query,limit",
    [("", 5), ("  ", 5), ("research", 0), ("research", 101), ("research", True)],
)
def test_invalid_input_no_request(monkeypatch, query, limit):
    def post(*args, **kwargs):
        pytest.fail("Invalid input must not call the provider")

    monkeypatch.setattr(httpx, "post", post)
    with pytest.raises(ValueError):
        ContextDevResource(api_key=KEY).search(query, limit=limit)


def test_key_not_in_repr():
    assert KEY not in repr(ContextDevResource(api_key=KEY))
