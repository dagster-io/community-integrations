from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    ConfigurableResource,
    MetadataValue,
)
from pydantic import Field, field_validator

from dagster_datacontractgate.errors import DataContractGateError
from dagster_datacontractgate.models import RecordValidationResult, ValidationSummary
from dagster_datacontractgate.records import normalize_records

DEFAULT_BASE_URL = "https://api.datacontractgate.com"
MAX_BATCH_SIZE = 1000
MAX_IDEMPOTENCY_KEY_LENGTH = 255
_VALIDATION_STATUSES = {200, 207, 422}


class DataContractGateResource(ConfigurableResource):
    """Dagster resource for the DataContractGate ingest validation API."""

    api_key: str
    base_url: str = DEFAULT_BASE_URL
    timeout_seconds: float = 30.0
    batch_size: int = Field(default=MAX_BATCH_SIZE, ge=1, le=MAX_BATCH_SIZE)

    @field_validator("api_key")
    @classmethod
    def _require_api_key(cls, value: str) -> str:
        if not value:
            raise ValueError("api_key is required")
        return value

    @field_validator("base_url")
    @classmethod
    def _require_http_base_url(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")):
            raise ValueError("base_url must start with http:// or https://")
        return value.rstrip("/")

    @field_validator("timeout_seconds")
    @classmethod
    def _require_positive_timeout(cls, value: float) -> float:
        if value <= 0:
            raise ValueError("timeout_seconds must be positive")
        return value

    def _httpx_client(self) -> httpx.Client:
        return httpx.Client(timeout=self.timeout_seconds)

    def validate_records(
        self,
        contract_id: str,
        records: object,
        *,
        version: str | None = None,
        dry_run: bool = False,
        atomic: bool = False,
        idempotency_key: str | None = None,
    ) -> ValidationSummary:
        """Validate records against a DataContractGate contract.

        Empty inputs return a zero-record summary without calling the API.
        Inputs larger than ``batch_size`` are chunked (max 1,000 events per request).
        HTTP 200 (all passed), 207 (partial failure), and 422 (all failed) are
        treated as validation outcomes when the body is a structured payload.
        """

        if not contract_id:
            raise ValueError("contract_id is required")
        if (
            idempotency_key is not None
            and len(idempotency_key) > MAX_IDEMPOTENCY_KEY_LENGTH
        ):
            raise ValueError(
                f"idempotency_key must be at most {MAX_IDEMPOTENCY_KEY_LENGTH} characters"
            )

        normalized = normalize_records(records)
        if not normalized:
            return ValidationSummary(
                total=0,
                passed=0,
                failed=0,
                dry_run=dry_run,
                atomic=atomic,
                resolved_version=version,
                results=[],
            )

        aggregated: list[RecordValidationResult] = []
        total = 0
        passed = 0
        failed = 0
        resolved_version = version
        version_pin_source: str | None = None

        with self._httpx_client() as client:
            for offset in range(0, len(normalized), self.batch_size):
                batch = normalized[offset : offset + self.batch_size]
                batch_key = _batch_idempotency_key(
                    idempotency_key, offset, len(normalized), self.batch_size
                )
                summary = self._post_batch(
                    client,
                    contract_id=contract_id,
                    batch=batch,
                    offset=offset,
                    version=version,
                    dry_run=dry_run,
                    atomic=atomic,
                    idempotency_key=batch_key,
                )
                total += summary.total
                passed += summary.passed
                failed += summary.failed
                if summary.resolved_version:
                    resolved_version = summary.resolved_version
                if summary.version_pin_source:
                    version_pin_source = summary.version_pin_source
                aggregated.extend(summary.results)

        return ValidationSummary(
            total=total,
            passed=passed,
            failed=failed,
            dry_run=dry_run,
            atomic=atomic,
            resolved_version=resolved_version,
            results=aggregated,
            version_pin_source=version_pin_source,
        )

    def validate_asset_check(
        self,
        contract_id: str,
        records: object,
        *,
        severity: AssetCheckSeverity = AssetCheckSeverity.ERROR,
        version: str | None = None,
        dry_run: bool = False,
        atomic: bool = False,
        idempotency_key: str | None = None,
        max_violation_samples: int = 10,
    ) -> AssetCheckResult:
        """Validate records and return a Dagster ``AssetCheckResult``."""

        summary = self.validate_records(
            contract_id,
            records,
            version=version,
            dry_run=dry_run,
            atomic=atomic,
            idempotency_key=idempotency_key,
        )
        sample_violations = _sample_violations(summary, max_violation_samples)
        quarantine_ids = [
            result.quarantine_id
            for result in summary.results
            if result.quarantine_id is not None
        ]
        return AssetCheckResult(
            passed=summary.failed == 0,
            severity=severity,
            metadata={
                "total_records": summary.total,
                "passed_records": summary.passed,
                "failed_records": summary.failed,
                "resolved_version": MetadataValue.text(summary.resolved_version or ""),
                "dry_run": summary.dry_run,
                "quarantine_ids": MetadataValue.json(quarantine_ids),
                "sample_violations": MetadataValue.json(sample_violations),
            },
        )

    def _post_batch(
        self,
        client: httpx.Client,
        *,
        contract_id: str,
        batch: list[dict[str, Any]],
        offset: int,
        version: str | None,
        dry_run: bool,
        atomic: bool,
        idempotency_key: str | None,
    ) -> ValidationSummary:
        url = f"{self.base_url}/v1/ingest/{quote(contract_id, safe='@')}"
        headers = {
            "X-Api-Key": self.api_key,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key

        params: dict[str, str] = {}
        if version is not None:
            params["version"] = version
        if dry_run:
            params["dry_run"] = "true"
        if atomic:
            params["atomic"] = "true"

        try:
            response = client.post(
                url,
                headers=headers,
                params=params or None,
                json=batch,
            )
        except httpx.RequestError as error:
            raise DataContractGateError(
                f"DataContractGate request failed: {error}",
                detail=str(error),
            ) from error

        try:
            payload: object = response.json()
        except ValueError as error:
            if response.status_code in _VALIDATION_STATUSES:
                raise DataContractGateError(
                    "DataContractGate returned malformed JSON",
                    status_code=response.status_code,
                    detail=response.text,
                ) from error
            raise DataContractGateError(
                f"DataContractGate request failed with HTTP {response.status_code}",
                status_code=response.status_code,
                detail=response.text,
            ) from error

        if response.status_code in (200, 207) and isinstance(payload, dict):
            return _parse_summary(
                payload, offset=offset, dry_run=dry_run, atomic=atomic
            )

        if (
            response.status_code == 422
            and isinstance(payload, dict)
            and _is_validation_payload(payload)
        ):
            return _parse_summary(
                payload, offset=offset, dry_run=dry_run, atomic=atomic
            )

        if not isinstance(payload, dict):
            raise DataContractGateError(
                "DataContractGate returned a non-object JSON response",
                status_code=response.status_code,
                detail=payload,
            )

        raise DataContractGateError(
            f"DataContractGate request failed with HTTP {response.status_code}",
            status_code=response.status_code,
            detail=payload,
        )


def _batch_idempotency_key(
    idempotency_key: str | None,
    offset: int,
    total: int,
    batch_size: int,
) -> str | None:
    if idempotency_key is None:
        return None
    if total <= batch_size:
        return idempotency_key
    batch_index = offset // batch_size
    return f"{idempotency_key}:{batch_index}"


def _is_validation_payload(payload: dict[str, Any]) -> bool:
    """Return True when a JSON object looks like an ingest validation summary."""

    results = payload.get("results")
    if isinstance(results, list):
        return True
    return "passed" in payload or "failed" in payload


def _parse_summary(
    payload: dict[str, Any],
    *,
    offset: int,
    dry_run: bool,
    atomic: bool,
) -> ValidationSummary:
    raw_results = payload.get("results") or []
    if not isinstance(raw_results, list):
        raise DataContractGateError(
            "DataContractGate returned an invalid results list",
            detail=payload,
        )

    results: list[RecordValidationResult] = []
    for position, raw in enumerate(raw_results):
        if not isinstance(raw, dict):
            raise DataContractGateError(
                "DataContractGate returned an invalid record result",
                detail=raw,
            )
        index = int(raw.get("index", position)) + offset
        violations = raw.get("violations") or []
        if not isinstance(violations, list):
            raise DataContractGateError(
                "DataContractGate returned invalid violations",
                detail=raw,
            )
        results.append(
            RecordValidationResult(
                index=index,
                passed=bool(raw.get("passed")),
                violations=[
                    dict(item) for item in violations if isinstance(item, dict)
                ],
                validation_us=_optional_int(raw.get("validation_us")),
                forwarded=_optional_bool(raw.get("forwarded")),
                contract_version=_optional_str(raw.get("contract_version")),
                quarantine_id=_optional_str(raw.get("quarantine_id")),
            )
        )

    total = int(payload["total"]) if "total" in payload else len(results)
    passed = (
        int(payload["passed"])
        if "passed" in payload
        else sum(1 for item in results if item.passed)
    )
    failed = int(payload["failed"]) if "failed" in payload else total - passed

    return ValidationSummary(
        total=total,
        passed=passed,
        failed=failed,
        dry_run=_optional_bool(payload.get("dry_run"))
        if "dry_run" in payload
        else dry_run,
        atomic=_optional_bool(payload.get("atomic")) if "atomic" in payload else atomic,
        resolved_version=_optional_str(payload.get("resolved_version")),
        results=results,
        version_pin_source=_optional_str(payload.get("version_pin_source")),
    )


def _optional_int(value: object) -> int | None:
    if value is None:
        return None
    return int(value)  # type: ignore[arg-type]


def _optional_bool(value: object) -> bool | None:
    if value is None:
        return None
    return bool(value)


def _optional_str(value: object) -> str | None:
    if value is None:
        return None
    return str(value)


def _sample_violations(
    summary: ValidationSummary, max_violation_samples: int
) -> list[dict[str, Any]]:
    if max_violation_samples <= 0:
        return []
    samples: list[dict[str, Any]] = []
    for result in summary.results:
        if result.passed:
            continue
        if not result.violations:
            samples.append({"index": result.index, "violations": []})
            if len(samples) >= max_violation_samples:
                return samples
            continue
        for violation in result.violations:
            sample = {"index": result.index, **violation}
            samples.append(sample)
            if len(samples) >= max_violation_samples:
                return samples
    return samples
