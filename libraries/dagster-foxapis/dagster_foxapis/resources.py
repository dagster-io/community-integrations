from dagster import ConfigurableResource

from dagster_foxapis.client import DEFAULT_BASE_URL, FoxAPIsClient


class FoxAPIsResource(ConfigurableResource):
    """Dagster resource for FoxAPIs company records."""

    api_key: str
    base_url: str = DEFAULT_BASE_URL
    timeout_seconds: float = 60.0

    def get_client(self) -> FoxAPIsClient:
        """Return a configured FoxAPIs client."""

        return FoxAPIsClient(
            api_key=self.api_key,
            base_url=self.base_url,
            timeout_seconds=self.timeout_seconds,
        )
