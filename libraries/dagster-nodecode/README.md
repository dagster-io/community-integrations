# dagster-nodecode

Dagster resource for [Nodecode Cyber v1](https://nodecode.ai/cyber), an OpenAI-compatible chat completions API (abliterated DeepSeek V4.1 Flash, 1M context, zero data retention).

## Installation

```sh
pip install dagster-nodecode
```

## Usage

```python
from dagster import Definitions, EnvVar, asset
from dagster_nodecode import NodecodeResource


@asset
def summary(nodecode: NodecodeResource) -> str:
    return nodecode.chat(
        [{"role": "user", "content": "Summarize this week's build failure."}]
    )


defs = Definitions(
    assets=[summary],
    resources={
        "nodecode": NodecodeResource(api_key=EnvVar("NODECODE_API_KEY")),
    },
)
```

Get an API key at https://nodecode.ai/account/keys.

## Options

| Option | Default | Description |
| --- | --- | --- |
| `api_key` | `""` | Nodecode API key. |
| `base_url` | `https://api.nodecode.ai/v1` | Base URL of the OpenAI-compatible API. |
| `model` | `nodecode-cyber-v1` | Model id sent in requests. |
| `timeout` | `60.0` | Request timeout in seconds. |

## Methods

- `chat(messages, model=None, temperature=None, max_tokens=None)` returns the assistant's text.
- `chat_completion(...)` returns the raw JSON response.

## Test

```sh
make test
```

## Build

```sh
make build
```
