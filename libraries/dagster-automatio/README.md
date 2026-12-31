# dagster-automatio

A Dagster integration for [Automatio](https://automatio.ai), an AI agent for research and
web automation. The `AutomatioResource` calls the Automatio API: search the web, read a page,
capture a page, and run an agent task to completion.

## Install

```sh
pip install dagster-automatio
```

## Use

Create an API key at https://automatio.ai/integrations?tab=api-keys (a free account starts with
1,000 credits), then pass it to the resource. Keep the key in an environment variable.

```python
import dagster as dg
from dagster_automatio import AutomatioResource, automatio_web_search


@dg.job(
    resource_defs={
        "automatio": AutomatioResource(api_key=dg.EnvVar("AUTOMATIO_API_KEY"))
    }
)
def search_job():
    automatio_web_search()
```

Run it with the op config:

```yaml
ops:
  automatio_web_search:
    config:
      query: "estonia public holidays 2027"
```

The resource also exposes `read_url`, `screenshot`, `run_task`, `get_task` and `cancel_task`.
`run_task` starts an agent task and polls until it finishes; pass a new `idempotency_key` per
intent and the same one on a retry so a retried step does not start a second task. A task that
finishes `failed` or `cancelled` raises a Dagster `Failure` so the step does not report
success; set `raise_on_failure=False` on the resource to get the final state back instead.

## Test

```sh
make test
```

## Build

```sh
make build
```
