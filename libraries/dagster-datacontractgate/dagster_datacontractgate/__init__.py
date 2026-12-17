from dagster._core.libraries import DagsterLibraryRegistry

from dagster_datacontractgate.checks import build_datacontractgate_asset_check
from dagster_datacontractgate.errors import DataContractGateError
from dagster_datacontractgate.models import RecordValidationResult, ValidationSummary
from dagster_datacontractgate.resource import DataContractGateResource

__version__ = "0.0.1"

DagsterLibraryRegistry.register(
    "dagster-datacontractgate", __version__, is_dagster_package=False
)

__all__ = [
    "DataContractGateError",
    "DataContractGateResource",
    "RecordValidationResult",
    "ValidationSummary",
    "build_datacontractgate_asset_check",
]
