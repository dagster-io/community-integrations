from typing import Any

from dagster import Config, OpExecutionContext, op

from dagster_automatio.resources import AutomatioResource


class WebSearchConfig(Config):
    query: str
    country: str | None = None


class ReadUrlConfig(Config):
    url: str


class ScreenshotConfig(Config):
    url: str
    full_page: bool = False


class AgentTaskConfig(Config):
    goal: str
    idempotency_key: str
    model: str | None = None


@op
def automatio_web_search(
    context: OpExecutionContext, config: WebSearchConfig, automatio: AutomatioResource
) -> dict[str, Any]:
    """Search the web with Automatio."""
    return automatio.web_search(config.query, country=config.country)


@op
def automatio_read_url(
    context: OpExecutionContext, config: ReadUrlConfig, automatio: AutomatioResource
) -> dict[str, Any]:
    """Read a public web page with Automatio."""
    return automatio.read_url(config.url)


@op
def automatio_screenshot(
    context: OpExecutionContext, config: ScreenshotConfig, automatio: AutomatioResource
) -> dict[str, Any]:
    """Capture a public web page with Automatio."""
    return automatio.screenshot(config.url, full_page=config.full_page)


@op
def automatio_run_task(
    context: OpExecutionContext, config: AgentTaskConfig, automatio: AutomatioResource
) -> dict[str, Any]:
    """Run an Automatio agent task to completion and return its final state."""
    return automatio.run_task(
        config.goal, idempotency_key=config.idempotency_key, model=config.model
    )
