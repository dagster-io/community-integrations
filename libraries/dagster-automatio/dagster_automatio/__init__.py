from dagster._core.libraries import DagsterLibraryRegistry

from dagster_automatio.ops import (
    automatio_read_url,
    automatio_run_task,
    automatio_screenshot,
    automatio_web_search,
)
from dagster_automatio.resources import AutomatioResource

__version__ = "0.1.0"

DagsterLibraryRegistry.register(
    "dagster-automatio", __version__, is_dagster_package=False
)

__all__ = [
    "AutomatioResource",
    "automatio_read_url",
    "automatio_run_task",
    "automatio_screenshot",
    "automatio_web_search",
]
