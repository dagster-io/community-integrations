from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx
import pytest

from dagster_datacontractgate import DataContractGateResource

API_KEY = "your-api-key"
CONTRACT_ID = "payments_v1"
Handler = Callable[[httpx.Request], httpx.Response]


def json_response(
    status_code: int,
    payload: dict[str, Any] | None = None,
    *,
    text: str | None = None,
) -> httpx.Response:
    if text is not None:
        return httpx.Response(status_code, text=text)
    return httpx.Response(status_code, json=payload)


def install_mock_transport(monkeypatch: pytest.MonkeyPatch, handler: Handler) -> None:
    """Route DataContractGate HTTP through an in-memory transport.

    Patching the class method survives Dagster re-instantiating the resource.
    """

    def _httpx_client(self: DataContractGateResource) -> httpx.Client:
        return httpx.Client(
            timeout=self.timeout_seconds,
            transport=httpx.MockTransport(handler),
        )

    monkeypatch.setattr(DataContractGateResource, "_httpx_client", _httpx_client)


def resource_with(
    monkeypatch: pytest.MonkeyPatch,
    handler: Handler,
    **kwargs: Any,
) -> DataContractGateResource:
    install_mock_transport(monkeypatch, handler)
    return DataContractGateResource(api_key=API_KEY, **kwargs)


@pytest.fixture
def api_key() -> str:
    return API_KEY


@pytest.fixture
def contract_id() -> str:
    return CONTRACT_ID
