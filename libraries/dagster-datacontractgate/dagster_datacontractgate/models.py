from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RecordValidationResult:
    """Validation outcome for a single record in a DataContractGate ingest batch."""

    index: int
    passed: bool
    violations: list[dict[str, Any]] = field(default_factory=list)
    validation_us: int | None = None
    forwarded: bool | None = None
    contract_version: str | None = None
    quarantine_id: str | None = None


@dataclass(frozen=True)
class ValidationSummary:
    """Aggregated DataContractGate validation response for one or more batches."""

    total: int
    passed: int
    failed: int
    dry_run: bool
    atomic: bool
    resolved_version: str | None
    results: list[RecordValidationResult] = field(default_factory=list)
    version_pin_source: str | None = None

    @property
    def all_passed(self) -> bool:
        return self.failed == 0
