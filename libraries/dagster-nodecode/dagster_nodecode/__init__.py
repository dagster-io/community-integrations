from dagster._core.libraries import DagsterLibraryRegistry

from dagster_nodecode.resource import NodecodeResource as NodecodeResource

__version__ = "0.1.0"

DagsterLibraryRegistry.register(
    "dagster-nodecode", __version__, is_dagster_package=False
)
