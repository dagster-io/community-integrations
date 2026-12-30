from dagster._core.libraries import DagsterLibraryRegistry

from dagster_foxapis.client import FoxAPIsClient, FoxAPIsError
from dagster_foxapis.resources import FoxAPIsResource

__version__ = "0.0.1"

DagsterLibraryRegistry.register(
    "dagster-foxapis", __version__, is_dagster_package=False
)

__all__ = ["FoxAPIsClient", "FoxAPIsError", "FoxAPIsResource"]
