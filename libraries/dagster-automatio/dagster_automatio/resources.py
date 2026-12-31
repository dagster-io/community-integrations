import time
from typing import Any
from urllib.parse import quote, urljoin

import requests
from dagster import ConfigurableResource, Failure, get_dagster_logger
from pydantic import Field

AUTOMATIO_API_BASE = "https://automatio.ai/api/v1/"

# A run is finished when the API reports one of these.
TERMINAL_STATUSES = frozenset(
    {"completed", "failed", "cancelled", "canceled", "awaiting_input"}
)
# A finished run in one of these did not succeed.
FAILURE_STATUSES = frozenset({"failed", "cancelled", "canceled"})


class AutomatioResource(ConfigurableResource):
    """Call the Automatio API (https://automatio.ai) from Dagster.

    Automatio is an AI agent for research and web automation. This resource exposes
    the public tools (web search, read a page, capture a page) and the agent task
    endpoints. Create an API key at https://automatio.ai/integrations?tab=api-keys .
    """

    api_key: str = Field(description="Automatio API key (starts with 'aut_').")
    base_url: str = Field(
        default=AUTOMATIO_API_BASE, description="API base URL, with a trailing slash."
    )
    request_max_retries: int = Field(
        default=3, description="Retries for a failed HTTP request."
    )
    request_retry_delay: float = Field(
        default=0.5, description="Seconds to wait between retries."
    )
    poll_interval: float = Field(
        default=3.0, description="Seconds between agent-task status polls."
    )
    poll_timeout: float = Field(
        default=600.0, description="Seconds to wait for an agent task to finish."
    )
    raise_on_failure: bool = Field(
        default=True,
        description=(
            "Raise a Dagster Failure when a task finishes 'failed' or "
            "'cancelled'. Set False to return the final state instead."
        ),
    )

    def _request(
        self, method: str, endpoint: str, json: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        log = get_dagster_logger()
        url = urljoin(self.base_url, endpoint)
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "User-Agent": "dagster-automatio",
        }
        last_error: str | None = None
        for attempt in range(1, self.request_max_retries + 1):
            response = requests.request(
                method, url, headers=headers, json=json, timeout=120
            )
            if response.status_code < 400:
                return response.json()
            try:
                body = response.json()
                message = (
                    body.get("error") or body.get("error_message") or response.text
                )
            except ValueError:
                message = response.text
            last_error = f"{response.status_code}: {message}"
            # 4xx other than rate limiting will not get better on retry.
            if response.status_code != 429 and response.status_code < 500:
                break
            log.warning(f"Automatio request failed ({last_error}); attempt {attempt}")
            time.sleep(self.request_retry_delay)
        raise Failure(f"Automatio API request to {endpoint} failed: {last_error}")

    def web_search(self, query: str, country: str | None = None) -> dict[str, Any]:
        """Search the web and return matching pages."""
        payload: dict[str, Any] = {"query": query}
        if country:
            payload["country"] = country
        return self._request("POST", "tools/web_search", payload)

    def read_url(self, url: str) -> dict[str, Any]:
        """Read a public web page and return its main text."""
        return self._request("POST", "tools/web_read_url", {"url": url})

    def screenshot(self, url: str, full_page: bool = False) -> dict[str, Any]:
        """Capture a public web page and return a link to the picture."""
        return self._request(
            "POST", "tools/web_screenshot", {"url": url, "fullPage": full_page}
        )

    def get_task(self, job_id: str) -> dict[str, Any]:
        """Read the status and, once finished, the result of an agent task."""
        return self._request("GET", f"agent/{quote(job_id, safe='')}")

    def cancel_task(self, job_id: str) -> dict[str, Any]:
        """Stop a running agent task."""
        return self._request("POST", f"agent/{quote(job_id, safe='')}/cancel")

    def run_task(
        self,
        goal: str,
        idempotency_key: str,
        model: str | None = None,
        conversation_id: str | None = None,
    ) -> dict[str, Any]:
        """Start an agent task and poll until it finishes, then return the final state.

        ``idempotency_key`` must be new per intent and the same on a retry, so a
        retried step does not start a second task.
        """
        payload: dict[str, Any] = {"goal": goal, "idempotencyKey": idempotency_key}
        if model:
            payload["model"] = model
        if conversation_id:
            payload["conversationId"] = conversation_id
        started = self._request("POST", "agent", payload)
        job_id = started.get("jobId") or started.get("id")
        if not job_id:
            raise Failure("Automatio did not return a jobId for the started task.")
        deadline = time.monotonic() + self.poll_timeout
        while time.monotonic() < deadline:
            state = self.get_task(job_id)
            status = str(state.get("status", "")).lower()
            if status in TERMINAL_STATUSES:
                if self.raise_on_failure and status in FAILURE_STATUSES:
                    message = (
                        state.get("error")
                        or state.get("error_message")
                        or f"status {status}"
                    )
                    raise Failure(f"Automatio task {job_id} did not succeed: {message}")
                return state
            time.sleep(self.poll_interval)
        raise Failure(
            f"Automatio task {job_id} did not finish within {self.poll_timeout}s."
        )
