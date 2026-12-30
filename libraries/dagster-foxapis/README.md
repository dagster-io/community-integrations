# dagster-foxapis

`dagster-foxapis` provides a Dagster resource for [FoxAPIs](https://foxapis.com/) company records: new private raises (Form D), layoff notices, executive changes and vendor checks. Records come with their dates and links you can open.

## Installation

`dagster-foxapis` is pending its first release through the Dagster community integrations release flow. Until then, install it from a local checkout:

```sh
cd libraries/dagster-foxapis
pip install -e .
```

## Requirements

A FoxAPIs key: https://foxapis.com/trial/

Calls that return records use credits from that key, so the default page sizes are small and nothing is retried automatically.

## Usage

Set `FOXAPIS_API_KEY` in the environment, then pass it through Dagster's `EnvVar`.

```python
from dagster import AssetExecutionContext, Definitions, EnvVar, asset
from dagster_foxapis import FoxAPIsResource


@asset
def recent_layoff_notices(
    context: AssetExecutionContext,
    foxapis: FoxAPIsResource,
) -> list[dict]:
    answer = foxapis.get_client().list_layoff_notices(state="CA", limit=10)
    context.log.info("Fetched %s notices", answer.get("count"))
    return answer.get("rows", [])


defs = Definitions(
    assets=[recent_layoff_notices],
    resources={"foxapis": FoxAPIsResource(api_key=EnvVar("FOXAPIS_API_KEY"))},
)
```

## Methods

| Method | What it returns |
|---|---|
| `list_form_d_raises` | new private raise notices |
| `list_layoff_notices` | layoff notices |
| `list_executive_changes` | appointments and departures that listed companies reported |
| `check_vendor` | warning signs found in public records for one company |

Use `next_cursor` from an answer as `cursor` to read the next page.

## Limits

State layoff notices cover some US states, not all. A Form D is a notice, not a funding announcement. No matching record means no record we hold matched, not that nothing happened.

FoxAPIs proprietary research. Not intended to be the sole basis for hiring, credit or tenancy decisions.

## Development

```sh
make install
make ruff
make check
make test
```
