from dagster._core.libraries import DagsterLibraryRegistry

from dagster_context_dev.resources import ContextDevResource

__version__ = "0.0.1"

DagsterLibraryRegistry.register(
    "dagster-context-dev", __version__, is_dagster_package=False
)

__all__ = ["ContextDevResource"]
