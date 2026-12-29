from dagster._core.libraries import DagsterLibraryRegistry

from dagster_primitive.resources import (
    PrimitiveResource,
    PrimitiveRun,
    primitive_result,
)

__version__ = "0.0.1"

DagsterLibraryRegistry.register(
    "dagster-primitive", __version__, is_dagster_package=False
)

__all__ = ["PrimitiveResource", "PrimitiveRun", "primitive_result"]
