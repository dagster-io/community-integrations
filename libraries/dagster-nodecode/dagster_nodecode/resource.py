import json
import urllib.error
import urllib.request
from typing import Any

from dagster import ConfigurableResource
from pydantic import Field

DEFAULT_BASE_URL = "https://api.nodecode.ai/v1"
DEFAULT_MODEL = "nodecode-cyber-v1"


class NodecodeResource(ConfigurableResource):
    """A resource for the OpenAI-compatible API of Nodecode Cyber v1.

    Wraps the ``/chat/completions`` endpoint so assets and ops can call the
    model without importing an HTTP client. See https://nodecode.ai/docs/cyber
    for the API and https://nodecode.ai/account/keys for an API key.

    Example:
        .. code-block:: python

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
    """

    api_key: str = Field(
        default="",
        description="Nodecode API key. Use EnvVar('NODECODE_API_KEY') to keep it out of code.",
    )
    base_url: str = Field(
        default=DEFAULT_BASE_URL,
        description="Base URL of the OpenAI-compatible API.",
    )
    model: str = Field(
        default=DEFAULT_MODEL,
        description="Model id sent in chat completion requests.",
    )
    timeout: float = Field(
        default=60.0,
        description="Request timeout in seconds.",
    )

    def chat_completion(
        self,
        messages: list[dict[str, str]],
        *,
        model: str | None = None,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> dict[str, Any]:
        """Send a chat completion request and return the raw JSON response."""
        if not self.api_key:
            raise ValueError(
                "Nodecode API key is required: pass api_key or set NODECODE_API_KEY."
            )
        if not messages:
            raise ValueError("messages must be a non-empty list.")

        payload: dict[str, Any] = {
            "model": model or self.model,
            "messages": messages,
        }
        if temperature is not None:
            payload["temperature"] = temperature
        if max_tokens is not None:
            payload["max_tokens"] = max_tokens

        request = urllib.request.Request(
            self.base_url.rstrip("/") + "/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "content-type": "application/json",
                "authorization": f"Bearer {self.api_key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            detail = error.read().decode("utf-8", "replace")
            raise RuntimeError(
                f"Nodecode API returned HTTP {error.code}: {detail}"
            ) from error

    def chat(
        self,
        messages: list[dict[str, str]],
        *,
        model: str | None = None,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> str:
        """Send a chat completion request and return the assistant's text."""
        response = self.chat_completion(
            messages,
            model=model,
            temperature=temperature,
            max_tokens=max_tokens,
        )
        return response["choices"][0]["message"]["content"]
