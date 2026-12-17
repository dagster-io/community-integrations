from __future__ import annotations

from typing import Any, cast

import httpx
import pytest
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    Definitions,
    asset,
    asset_check,
    materialize,
)

from dagster_datacontractgate import (
    DataContractGateResource,
    build_datacontractgate_asset_check,
)
from dagster_datacontractgate_tests.conftest import (
    CONTRACT_ID,
    json_response,
    resource_with,
)


def _payload(*, passed: bool) -> dict[str, Any]:
    return {
        "total": 1,
        "passed": 1 if passed else 0,
        "failed": 0 if passed else 1,
        "dry_run": False,
        "atomic": False,
        "resolved_version": "1.2.0",
        "results": [
            {
                "index": 0,
                "passed": passed,
                "violations": []
                if passed
                else [{"field": "amount", "message": "must be >= 0"}],
                "validation_us": 200,
                "forwarded": passed,
                "contract_version": "1.2.0",
                "quarantine_id": None if passed else "q-1",
            }
        ],
    }


def test_validate_asset_check_result_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(207, _payload(passed=False))

    resource = resource_with(monkeypatch, handler)
    result = resource.validate_asset_check(
        CONTRACT_ID,
        [{"id": "p1", "amount": -1}],
        severity=AssetCheckSeverity.WARN,
        max_violation_samples=10,
    )
    assert isinstance(result, AssetCheckResult)
    assert result.passed is False
    assert result.severity == AssetCheckSeverity.WARN
    assert result.metadata["total_records"].value == 1
    assert result.metadata["passed_records"].value == 0
    assert result.metadata["failed_records"].value == 1
    assert result.metadata["resolved_version"].value == "1.2.0"
    assert result.metadata["dry_run"].value is False
    assert result.metadata["quarantine_ids"].value == ["q-1"]
    samples = cast(list[dict[str, Any]], result.metadata["sample_violations"].value)
    assert samples[0]["field"] == "amount"
    assert samples[0]["index"] == 0


def test_validate_asset_check_http_422_all_failed(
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
                        "violations": [{"field": "email", "message": "required"}],
                        "validation_us": 150,
                        "forwarded": False,
                        "contract_version": "1.0.0",
                        "quarantine_id": None,
                    }
                ],
            },
        )

    resource = resource_with(monkeypatch, handler)
    result = resource.validate_asset_check(
        CONTRACT_ID,
        [{"id": "p1"}],
        dry_run=True,
    )
    assert isinstance(result, AssetCheckResult)
    assert result.passed is False
    assert result.metadata["total_records"].value == 1
    assert result.metadata["passed_records"].value == 0
    assert result.metadata["failed_records"].value == 1
    assert result.metadata["resolved_version"].value == "1.0.0"
    samples = cast(list[dict[str, Any]], result.metadata["sample_violations"].value)
    assert samples[0]["field"] == "email"
    assert samples[0]["message"] == "required"


def test_direct_asset_check_execute_in_process(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(200, _payload(passed=True))

    resource = resource_with(monkeypatch, handler)

    @asset
    def payments() -> list[dict[str, Any]]:
        return [{"id": "p1", "amount": 10}]

    @asset_check(asset=payments)
    def payments_match_contract(
        payments: list[dict[str, Any]],
        datacontractgate: DataContractGateResource,
    ) -> AssetCheckResult:
        return datacontractgate.validate_asset_check(CONTRACT_ID, payments)

    defs = Definitions(
        assets=[payments],
        asset_checks=[payments_match_contract],
        resources={"datacontractgate": resource},
    )
    job = defs.resolve_implicit_global_asset_job_def()
    result = job.execute_in_process()
    assert result.success
    evaluations = list(result.get_asset_check_evaluations())
    assert len(evaluations) == 1
    assert evaluations[0].passed
    assert evaluations[0].metadata["total_records"].value == 1


def test_build_datacontractgate_asset_check_materialize(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(200, _payload(passed=True))

    resource = resource_with(monkeypatch, handler)

    @asset
    def payments() -> list[dict[str, Any]]:
        return [{"id": "p1", "amount": 10}]

    check_def = build_datacontractgate_asset_check(
        asset=payments,
        contract_id=CONTRACT_ID,
        version="1.2.0",
        name="payments_contract",
    )
    result = materialize(
        [payments, check_def],
        resources={"datacontractgate": resource},
    )
    assert result.success
    evaluations = list(result.get_asset_check_evaluations())
    assert evaluations[0].check_name == "payments_contract"
    assert evaluations[0].passed


def test_build_datacontractgate_asset_check_records_fn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return json_response(207, _payload(passed=False))

    resource = resource_with(monkeypatch, handler)

    @asset
    def payments() -> list[dict[str, Any]]:
        return [{"id": "ignored", "amount": 99}]

    check_def = build_datacontractgate_asset_check(
        asset=payments,
        contract_id=CONTRACT_ID,
        records_fn=lambda: [{"id": "from-fn", "amount": -1}],
        blocking=False,
        severity=AssetCheckSeverity.ERROR,
    )
    result = materialize(
        [payments, check_def],
        resources={"datacontractgate": resource},
        raise_on_error=False,
    )
    evaluations = list(result.get_asset_check_evaluations())
    assert len(evaluations) == 1
    assert evaluations[0].passed is False
    assert evaluations[0].metadata["quarantine_ids"].value == ["q-1"]
    body = captured[0].content.decode("utf-8")
    assert "from-fn" in body
    assert "ignored" not in body
