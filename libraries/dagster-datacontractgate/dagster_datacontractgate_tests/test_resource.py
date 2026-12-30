from __future__ import annotations

from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from pydantic import ValidationError

from dagster_datacontractgate import DataContractGateError, DataContractGateResource
from dagster_datacontractgate.records import normalize_records
from dagster_datacontractgate_tests.conftest import (
    API_KEY,
    CONTRACT_ID,
    json_response,
    resource_with,
)


def _passing_payload(total: int = 2, *, version: str = "1.2.0") -> dict[str, Any]:
    return {
        "total": total,
        "passed": total,
        "failed": 0,
        "dry_run": False,
        "atomic": False,
        "resolved_version": version,
        "version_pin_source": "default_stable",
        "results": [
            {
                "index": i,
                "passed": True,
                "violations": [],
                "validation_us": 300 + i,
                "forwarded": True,
                "contract_version": version,
                "quarantine_id": None,
            }
            for i in range(total)
        ],
    }


def _partial_payload() -> dict[str, Any]:
    return {
        "total": 2,
        "passed": 1,
        "failed": 1,
        "dry_run": False,
        "atomic": False,
        "resolved_version": "1.2.0",
        "version_pin_source": "request",
        "results": [
            {
                "index": 0,
                "passed": True,
                "violations": [],
                "validation_us": 312,
                "forwarded": True,
                "contract_version": "1.2.0",
                "quarantine_id": None,
            },
            {
                "index": 1,
                "passed": False,
                "violations": [{"field": "amount", "message": "must be >= 0"}],
                "validation_us": 290,
                "forwarded": False,
                "contract_version": "1.2.0",
                "quarantine_id": "uuid-quarantine-1",
            },
        ],
    }


class PandasLike:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def to_dict(self, orient: str) -> list[dict[str, Any]]:
        assert orient == "records"
        return self._rows


class PolarsLike:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def to_dicts(self) -> list[dict[str, Any]]:
        return self._rows


def test_all_pass_http_200(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return json_response(200, _passing_payload())

    resource = resource_with(monkeypatch, handler)
    records = [{"id": "p1", "amount": 10}, {"id": "p2", "amount": 4}]
    summary = resource.validate_records(CONTRACT_ID, records)

    assert summary.all_passed
    assert summary.total == 2
    assert summary.passed == 2
    assert summary.failed == 0
    assert summary.resolved_version == "1.2.0"
    assert len(summary.results) == 2
    assert captured[0].method == "POST"
    assert str(captured[0].url).startswith(
        f"https://api.datacontractgate.com/v1/ingest/{CONTRACT_ID}"
    )
    assert captured[0].headers["X-Api-Key"] == API_KEY
    assert captured[0].headers["Content-Type"] == "application/json"


def test_partial_failure_http_207(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(207, _partial_payload())

    resource = resource_with(monkeypatch, handler)
    summary = resource.validate_records(
        CONTRACT_ID,
        [{"id": "p1", "amount": 10}, {"id": "p2", "amount": -1}],
    )

    assert not summary.all_passed
    assert summary.total == 2
    assert summary.passed == 1
    assert summary.failed == 1
    failed = summary.results[1]
    assert failed.passed is False
    assert failed.violations == [{"field": "amount", "message": "must be >= 0"}]
    assert failed.quarantine_id == "uuid-quarantine-1"


def test_query_params_and_idempotency_header(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        payload = _passing_payload(total=1)
        payload["dry_run"] = True
        payload["atomic"] = True
        payload["resolved_version"] = "1.2.0"
        payload["version_pin_source"] = "request"
        return json_response(200, payload)

    resource = resource_with(monkeypatch, handler)
    summary = resource.validate_records(
        CONTRACT_ID,
        [{"id": "p1", "amount": 1}],
        version="1.2.0",
        dry_run=True,
        atomic=True,
        idempotency_key="replay-1",
    )

    assert summary.dry_run is True
    assert summary.atomic is True
    request = captured[0]
    params = parse_qs(urlparse(str(request.url)).query)
    assert params["version"] == ["1.2.0"]
    assert params["dry_run"] == ["true"]
    assert params["atomic"] == ["true"]
    assert request.headers["Idempotency-Key"] == "replay-1"


def test_batch_chunking_offsets_indexes(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        body = request.read()
        import json

        records = json.loads(body)
        total = len(records)
        return json_response(
            200,
            {
                "total": total,
                "passed": total,
                "failed": 0,
                "dry_run": False,
                "atomic": False,
                "resolved_version": "1.0.0",
                "results": [
                    {
                        "index": i,
                        "passed": True,
                        "violations": [],
                        "quarantine_id": None,
                    }
                    for i in range(total)
                ],
            },
        )

    resource = resource_with(monkeypatch, handler, batch_size=2)
    records = [{"id": n, "amount": n} for n in range(5)]
    summary = resource.validate_records(CONTRACT_ID, records, idempotency_key="chunked")

    assert len(captured) == 3
    assert summary.total == 5
    assert [item.index for item in summary.results] == [0, 1, 2, 3, 4]
    assert [request.headers["Idempotency-Key"] for request in captured] == [
        "chunked:0",
        "chunked:1",
        "chunked:2",
    ]


def test_pandas_like_to_dict_records(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return json_response(200, _passing_payload(total=1))

    resource = resource_with(monkeypatch, handler)
    frame = PandasLike([{"id": "p1", "amount": 3}])
    summary = resource.validate_records(CONTRACT_ID, frame)
    assert summary.passed == 1
    assert b'"id":"p1"' in captured[0].read() or b'"id": "p1"' in captured[0].content


def test_polars_like_to_dicts(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(200, _passing_payload(total=1))

    resource = resource_with(monkeypatch, handler)
    frame = PolarsLike([{"id": "p1", "amount": 3}])
    summary = resource.validate_records(CONTRACT_ID, frame)
    assert summary.all_passed


def test_single_mapping_is_normalized() -> None:
    assert normalize_records({"id": "p1"}) == [{"id": "p1"}]


def test_empty_records_skip_http(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("HTTP should not be called for empty records")

    resource = resource_with(monkeypatch, handler)
    summary = resource.validate_records(CONTRACT_ID, [])
    assert summary.total == 0
    assert summary.passed == 0
    assert summary.failed == 0
    assert summary.all_passed
    assert summary.results == []


def test_http_422_all_failed_is_validation_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(
            422,
            {
                "atomic": False,
                "dropped": 0,
                "dry_run": True,
                "failed": 1,
                "passed": 0,
                "quarantined": 0,
                "resolved_version": "1.0.0",
                "results": [
                    {
                        "index": 0,
                        "passed": False,
                        "violations": [{"field": "amount", "message": "must be >= 0"}],
                        "validation_us": 180,
                        "forwarded": False,
                        "contract_version": "1.0.0",
                        "quarantine_id": None,
                    }
                ],
            },
        )

    resource = resource_with(monkeypatch, handler)
    summary = resource.validate_records(
        CONTRACT_ID, [{"id": "p1", "amount": -1}], dry_run=True
    )
    assert not summary.all_passed
    assert summary.total == 1
    assert summary.passed == 0
    assert summary.failed == 1
    assert summary.resolved_version == "1.0.0"
    assert summary.results[0].violations == [
        {"field": "amount", "message": "must be >= 0"}
    ]


@pytest.mark.parametrize("status_code", [401, 422, 500])
def test_http_error_status_codes(
    monkeypatch: pytest.MonkeyPatch, status_code: int
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(status_code, {"error": "nope"})

    resource = resource_with(monkeypatch, handler)
    with pytest.raises(DataContractGateError) as exc_info:
        resource.validate_records(CONTRACT_ID, [{"id": "p1"}])
    assert exc_info.value.status_code == status_code
    assert exc_info.value.detail == {"error": "nope"}


def test_malformed_json_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(200, text="not-json")

    resource = resource_with(monkeypatch, handler)
    with pytest.raises(DataContractGateError, match="malformed JSON"):
        resource.validate_records(CONTRACT_ID, [{"id": "p1"}])


def test_network_error_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    resource = resource_with(monkeypatch, handler)
    with pytest.raises(DataContractGateError, match="request failed"):
        resource.validate_records(CONTRACT_ID, [{"id": "p1"}])


def test_batch_size_bounds() -> None:
    with pytest.raises(ValidationError):
        DataContractGateResource(api_key=API_KEY, batch_size=0)
    with pytest.raises(ValidationError):
        DataContractGateResource(api_key=API_KEY, batch_size=1001)


def test_idempotency_key_length_limit() -> None:
    resource = DataContractGateResource(api_key=API_KEY)
    with pytest.raises(ValueError, match="idempotency_key"):
        resource.validate_records(
            CONTRACT_ID, [{"id": "p1"}], idempotency_key="k" * 256
        )
