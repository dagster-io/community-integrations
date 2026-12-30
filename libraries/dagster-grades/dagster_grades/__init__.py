from dagster._core.libraries import DagsterLibraryRegistry

from dagster_grades.resources import GradesError, GradesResource

__version__ = "0.0.1"

DagsterLibraryRegistry.register("dagster-grades", __version__, is_dagster_package=False)

__all__ = ["GradesError", "GradesResource"]
