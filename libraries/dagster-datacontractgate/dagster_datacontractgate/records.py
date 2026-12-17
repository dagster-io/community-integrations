from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

RecordMapping = dict[str, Any]


def normalize_records(records: object) -> list[RecordMapping]:
    """Normalize mappings, iterables, or duck-typed DataFrame objects into records.

    Supported inputs:
    - a single ``Mapping``
    - any ``Iterable`` of mappings
    - objects with ``to_dicts()`` (Polars DataFrame)
    - objects with ``to_dict(orient="records")`` (pandas DataFrame)

    pandas and polars are not required as package dependencies.
    """

    if records is None:
        return []

    to_dicts = getattr(records, "to_dicts", None)
    if callable(to_dicts):
        rows = to_dicts()
        if not isinstance(rows, Iterable) or isinstance(rows, (str, bytes, Mapping)):
            raise TypeError("to_dicts() must return an iterable of mappings")
        return [_as_record(row, "to_dicts() item") for row in rows]

    to_dict = getattr(records, "to_dict", None)
    if callable(to_dict) and not isinstance(records, Mapping):
        try:
            rows = to_dict(orient="records")
        except TypeError:
            rows = None
        if isinstance(rows, list):
            return [_as_record(row, "to_dict(orient='records') item") for row in rows]

    if isinstance(records, Mapping):
        return [_as_record(records, "record")]

    if isinstance(records, (str, bytes)):
        raise TypeError("records must be a mapping, iterable of mappings, or DataFrame")

    if isinstance(records, Iterable):
        return [_as_record(row, "record") for row in records]

    raise TypeError(
        "records must be a mapping, iterable of mappings, or a DataFrame-like object"
    )


def _as_record(row: object, label: str) -> RecordMapping:
    if not isinstance(row, Mapping):
        raise TypeError(f"{label} must be a mapping, got {type(row).__name__}")
    return dict(row)
