from typing import Any

import httpx
from dagster import ConfigurableResource, Failure
from pydantic import Field


class ContextDevResource(ConfigurableResource):
    """Search the web with Context.dev using query-relevant Highlights."""

    api_key: str = Field(description="Context.dev API key", repr=False, min_length=1)
    timeout: float = Field(default=30, description="Request timeout in seconds", gt=0)

    @classmethod
    def _is_dagster_maintained(cls) -> bool:
        return False

    def search(self, query: str, limit: int = 5) -> list[dict[str, Any]]:
        """Return web search results with Highlights using Context account credits."""
        if not isinstance(query, str) or not query.strip():
            raise ValueError("Search query must be a nonempty string")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Search limit must be between 1 and 100")

        response = None
        try:
            response = httpx.post(
                "https://api.context.dev/v1/search",
                headers={"Authorization": f"Bearer {self.api_key}"},
                json={
                    "query": query,
                    "index": {"id": "web", "highlights": {}},
                    "limit": limit,
                },
                timeout=self.timeout,
                follow_redirects=False,
            )
        except httpx.HTTPError:
            pass

        if response is None:
            raise Failure("Context search request failed")
        if response.status_code != 200:
            raise Failure(f"Context search failed (HTTP {response.status_code})")

        payload = None
        try:
            payload = response.json()
        except ValueError:
            pass

        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("results"), list)
            or any(not isinstance(item, dict) for item in payload["results"])
        ):
            raise Failure("Context search returned an invalid response")
        return payload["results"]
