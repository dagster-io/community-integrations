from __future__ import annotations

import inspect
from collections.abc import Callable, Sequence
from inspect import Parameter, Signature
from typing import Any

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetKey,
    AssetsDefinition,
    SourceAsset,
    asset_check,
)

from dagster_datacontractgate.resource import DataContractGateResource

RecordsFn = Callable[..., Any]


def build_datacontractgate_asset_check(
    asset: AssetsDefinition | SourceAsset | AssetKey | Sequence[str] | str,
    contract_id: str,
    *,
    records_fn: RecordsFn | None = None,
    name: str | None = None,
    resource_key: str = "datacontractgate",
    version: str | None = None,
    dry_run: bool = False,
    atomic: bool = False,
    blocking: bool = False,
    severity: AssetCheckSeverity = AssetCheckSeverity.ERROR,
    description: str | None = None,
    max_violation_samples: int = 10,
    idempotency_key: str | None = None,
) -> AssetChecksDefinition:
    """Build an ``@asset_check`` that validates an asset against DataContractGate.

    Pass ``records_fn`` to supply records explicitly. Otherwise the check reads
    the upstream asset value (mapping, iterable of mappings, or DataFrame).

    The resource is resolved from ``Definitions`` using ``resource_key``
    (default ``"datacontractgate"``).
    """

    if not contract_id:
        raise ValueError("contract_id is required")

    asset_key = _coerce_asset_key(asset)
    check_name = name or f"datacontractgate_{_safe_name(contract_id)}"
    asset_param = _safe_name(asset_key.path[-1])
    check_description = description or (
        f"Validate asset data against DataContractGate contract '{contract_id}'."
    )

    def _run_check(
        context: AssetCheckExecutionContext,
        resource: DataContractGateResource,
        records: object,
    ) -> AssetCheckResult:
        return resource.validate_asset_check(
            contract_id,
            records,
            severity=severity,
            version=version,
            dry_run=dry_run,
            atomic=atomic,
            idempotency_key=idempotency_key,
            max_violation_samples=max_violation_samples,
        )

    if records_fn is None:

        def _datacontractgate_check(
            context: AssetCheckExecutionContext,
            **kwargs: Any,
        ) -> AssetCheckResult:
            resource = kwargs[resource_key]
            records = kwargs[asset_param]
            return _run_check(context, resource, records)

        _datacontractgate_check.__signature__ = Signature(  # type: ignore[attr-defined]
            [
                Parameter(
                    "context",
                    Parameter.POSITIONAL_OR_KEYWORD,
                    annotation=AssetCheckExecutionContext,
                ),
                Parameter(asset_param, Parameter.POSITIONAL_OR_KEYWORD),
                Parameter(
                    resource_key,
                    Parameter.POSITIONAL_OR_KEYWORD,
                    annotation=DataContractGateResource,
                ),
            ]
        )
        _datacontractgate_check.__annotations__ = {
            "context": AssetCheckExecutionContext,
            asset_param: object,
            resource_key: DataContractGateResource,
            "return": AssetCheckResult,
        }
    else:

        def _datacontractgate_check(  # type: ignore[misc]
            context: AssetCheckExecutionContext,
            **kwargs: Any,
        ) -> AssetCheckResult:
            resource = kwargs[resource_key]
            records = _call_records_fn(records_fn, context)
            return _run_check(context, resource, records)

        _datacontractgate_check.__signature__ = Signature(  # type: ignore[attr-defined]
            [
                Parameter(
                    "context",
                    Parameter.POSITIONAL_OR_KEYWORD,
                    annotation=AssetCheckExecutionContext,
                ),
                Parameter(
                    resource_key,
                    Parameter.POSITIONAL_OR_KEYWORD,
                    annotation=DataContractGateResource,
                ),
            ]
        )
        _datacontractgate_check.__annotations__ = {
            "context": AssetCheckExecutionContext,
            resource_key: DataContractGateResource,
            "return": AssetCheckResult,
        }

    _datacontractgate_check.__name__ = check_name
    _datacontractgate_check.__qualname__ = check_name

    return asset_check(
        asset=asset,
        name=check_name,
        description=check_description,
        blocking=blocking,
    )(_datacontractgate_check)


def _coerce_asset_key(
    asset: AssetsDefinition | SourceAsset | AssetKey | Sequence[str] | str,
) -> AssetKey:
    if isinstance(asset, AssetsDefinition):
        keys = list(asset.keys)
        if len(keys) != 1:
            raise ValueError(
                "build_datacontractgate_asset_check requires a single-key asset"
            )
        return keys[0]
    if isinstance(asset, SourceAsset):
        return asset.key
    if isinstance(asset, AssetKey):
        return asset
    return AssetKey.from_coercible(asset)


def _safe_name(value: str) -> str:
    cleaned = "".join(ch if ch.isalnum() else "_" for ch in value)
    if not cleaned or not cleaned[0].isalpha():
        cleaned = f"asset_{cleaned}"
    return cleaned


def _call_records_fn(records_fn: RecordsFn, context: AssetCheckExecutionContext) -> Any:
    try:
        signature = inspect.signature(records_fn)
    except (TypeError, ValueError):
        return records_fn(context)

    positional = [
        parameter
        for parameter in signature.parameters.values()
        if parameter.kind
        in (
            Parameter.POSITIONAL_ONLY,
            Parameter.POSITIONAL_OR_KEYWORD,
            Parameter.VAR_POSITIONAL,
        )
    ]
    if not positional and not any(
        parameter.kind is Parameter.VAR_KEYWORD
        for parameter in signature.parameters.values()
    ):
        return records_fn()
    return records_fn(context)
