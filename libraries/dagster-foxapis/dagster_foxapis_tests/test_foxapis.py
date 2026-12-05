import io
import json
from email.message import Message
from urllib.error import HTTPError

import pytest
from dagster import EnvVar, asset, materialize

from dagster_foxapis import FoxAPIsClient, FoxAPIsError, FoxAPIsResource


class Recorder:
    def __init__(self, payload: bytes) -> None:
        self.payload = payload
        self.calls = []

    def __call__(self, request, timeout):
        self.calls.append((request, timeout))
        return io.BytesIO(self.payload)


def test_layoffs_sends_only_the_given_filters() -> None:
    opener = Recorder(b'{"count": 0, "rows": []}')
    client = FoxAPIsClient(api_key="test-key", opener=opener)

    assert client.list_layoff_notices(state="CA") == {"count": 0, "rows": []}

    request, timeout = opener.calls[0]
    assert request.full_url == "https://api.foxapis.com/v1/layoffs/list"
    assert request.get_method() == "POST"
    assert request.get_header("Authorization") == "Bearer test-key"
    assert json.loads(request.data) == {"state": "CA", "limit": 10}
    assert timeout == 60.0


@pytest.mark.parametrize(
    ("method", "kwargs", "path", "body"),
    [
        ("list_form_d_raises", {}, "/v1/raises/form-d/list", {"limit": 10}),
        (
            "list_executive_changes",
            {},
            "/v1/executive_changes",
            {"page": 1, "page_size": 5},
        ),
        (
            "check_vendor",
            {"domain": "example.com"},
            "/v1/vendor_risk",
            {"domain": "example.com"},
        ),
    ],
)
def test_paths_and_defaults(method, kwargs, path, body) -> None:
    opener = Recorder(b"{}")
    getattr(FoxAPIsClient(api_key="test-key", opener=opener), method)(**kwargs)

    request, _ = opener.calls[0]
    assert request.full_url.endswith(path)
    assert json.loads(request.data) == body


def test_http_error_keeps_the_status() -> None:
    def refuse(request, timeout):
        raise HTTPError(
            request.full_url,
            402,
            "Payment Required",
            Message(),
            io.BytesIO(b"no credits"),
        )

    with pytest.raises(FoxAPIsError) as caught:
        FoxAPIsClient(api_key="test-key", opener=refuse).list_layoff_notices()

    assert caught.value.status_code == 402
    assert "no credits" in str(caught.value)


def test_invalid_json_and_bad_input() -> None:
    with pytest.raises(FoxAPIsError):
        FoxAPIsClient(
            api_key="test-key", opener=Recorder(b"<html>")
        ).list_layoff_notices()
    with pytest.raises(ValueError):
        FoxAPIsClient(api_key="")
    with pytest.raises(ValueError):
        FoxAPIsClient(api_key="test-key", base_url="http://api.foxapis.com")
    with pytest.raises(ValueError):
        FoxAPIsClient(api_key="test-key").check_vendor()


def test_resource_in_an_asset(monkeypatch) -> None:
    monkeypatch.setenv("FOXAPIS_API_KEY", "test-key")

    @asset
    def base_url(foxapis: FoxAPIsResource) -> str:
        return foxapis.get_client().base_url

    result = materialize(
        [base_url],
        resources={"foxapis": FoxAPIsResource(api_key=EnvVar("FOXAPIS_API_KEY"))},
    )

    assert result.success
    assert result.output_for_node("base_url") == "https://api.foxapis.com"
