# dagster-context-dev

Community integration for using Context.dev web search in Dagster assets.

## Installation

Requires Python 3.11+ and Dagster 1.11+.

```shell
uv add dagster-context-dev
```

## Usage

```python
from dagster import Definitions, EnvVar, asset
from dagster_context_dev import ContextDevResource


@asset
def research_sources(context_dev: ContextDevResource):
    return context_dev.search("Python release documentation", limit=5)


defs = Definitions(
    assets=[research_sources],
    resources={
        "context_dev": ContextDevResource(api_key=EnvVar("CONTEXT_DEV_API_KEY")),
    },
)
```

Set `CONTEXT_DEV_API_KEY` in the execution environment. Calls use your Context
account credits. The resource returns the API's `results` list, including source
URLs and Highlights. Empty searches return an empty list; failed requests raise
`dagster.Failure` without including provider error bodies or transport details.
The request timeout defaults to 30 seconds and can be configured with `timeout`.

## Development

```shell
make install
make test
make ruff
make check
make build
```
