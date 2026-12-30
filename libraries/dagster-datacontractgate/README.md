# dagster-datacontractgate

`dagster-datacontractgate` validates Dagster asset data against [DataContractGate](https://www.datacontractgate.com) contracts.

Use it to:

- POST records to `https://api.datacontractgate.com/v1/ingest/{contract_id}`
- Treat HTTP `200` (all passed), HTTP `207` (partial failure), and HTTP `422` (all failed) as validation outcomes when the body is a structured validation payload. A `422` that is only an error object (no `results` / `passed` / `failed`) still raises `DataContractGateError`.
- Attach results as Dagster asset checks, including quarantine IDs and sample violations
- Validate pandas-like and Polars-like DataFrames without adding those libraries as dependencies

## Installation

```sh
pip install dagster-datacontractgate
```

```sh
uv add dagster-datacontractgate
```

Until the first community-integrations release is published, install from a local checkout:

```sh
cd libraries/dagster-datacontractgate
pip install -e .
```

## Quickstart

Set `DATACONTRACTGATE_API_KEY` in the environment and pass it with Dagster's `EnvVar`.

### Direct `@asset_check` with `DataContractGateResource`

```python
from dagster import (
    AssetCheckResult,
    Definitions,
    EnvVar,
    asset,
    asset_check,
)
from dagster_datacontractgate import DataContractGateResource


@asset
def payments() -> list[dict]:
    return [
        {"id": "p1", "amount": 10.0},
        {"id": "p2", "amount": 4.5},
    ]


@asset_check(asset=payments)
def payments_match_contract(
    payments: list[dict],
    datacontractgate: DataContractGateResource,
) -> AssetCheckResult:
    return datacontractgate.validate_asset_check(
        "payments_v1",
        payments,
        version="1.2.0",
    )


defs = Definitions(
    assets=[payments],
    asset_checks=[payments_match_contract],
    resources={
        "datacontractgate": DataContractGateResource(
            api_key=EnvVar("DATACONTRACTGATE_API_KEY"),
        )
    },
)
```

### `build_datacontractgate_asset_check`

```python
from dagster import Definitions, EnvVar, asset, materialize
from dagster_datacontractgate import (
    DataContractGateResource,
    build_datacontractgate_asset_check,
)


@asset
def payments() -> list[dict]:
    return [{"id": "p1", "amount": 10.0}]


payments_check = build_datacontractgate_asset_check(
    asset=payments,
    contract_id="payments_v1",
    version="1.2.0",
    dry_run=False,
    atomic=False,
)

defs = Definitions(
    assets=[payments],
    asset_checks=[payments_check],
    resources={
        "datacontractgate": DataContractGateResource(
            api_key=EnvVar("DATACONTRACTGATE_API_KEY"),
        )
    },
)

# Or execute a one-off materialization with checks:
# materialize(
#     [payments, payments_check],
#     resources={"datacontractgate": DataContractGateResource(api_key="your-api-key")},
# )
```

To supply records yourself instead of reading the asset value:

```python
payments_check = build_datacontractgate_asset_check(
    asset=payments,
    contract_id="payments_v1",
    records_fn=lambda: [{"id": "p1", "amount": 10.0}],
)
```

## Configuration

| Field | Default | Description |
| --- | --- | --- |
| `api_key` | required | DataContractGate API key. Use `EnvVar("DATACONTRACTGATE_API_KEY")`. Sent as the `X-Api-Key` header. |
| `base_url` | `https://api.datacontractgate.com` | API host. Requests are sent to `{base_url}/v1/ingest/{contract_id}`. `contract_id` is the contract UUID, optionally suffixed `@<version>` (for example `aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee@1.0.0`). |
| `timeout_seconds` | `30.0` | HTTP timeout per ingest request. |
| `batch_size` | `1000` | Max records per request (`1`–`1000`). Larger inputs are chunked automatically. |

`validate_records` / `validate_asset_check` also accept:

| Argument | Description |
| --- | --- |
| `version` | Optional semver pin (for example `"1.2.0"`). Omit to use the latest stable contract. |
| `dry_run` | Validate without persisting audit or quarantine state. |
| `atomic` | All-or-nothing persistence for the batch. |
| `idempotency_key` | Optional `Idempotency-Key` header (max 255 characters). |
| `severity` | Dagster `AssetCheckSeverity` for `validate_asset_check` (default `ERROR`). |

Empty record lists return a zero-record `ValidationSummary` and do not call the API.

DataFrame-like objects are accepted if they implement `.to_dicts()` (Polars) or `.to_dict(orient="records")` (pandas).

## Local development

```sh
make install
make test
make ruff
make check
make build
```
