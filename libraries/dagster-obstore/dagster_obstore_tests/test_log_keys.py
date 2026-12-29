import pytest
from dagster._core.storage.compute_log_manager import ComputeIOType
from obstore.store import MemoryStore

from dagster_obstore.s3 import S3ComputeLogManager


@pytest.fixture
def manager(tmp_path):
    manager = S3ComputeLogManager(
        bucket="bucket", local_dir=str(tmp_path), upload_interval=5
    )
    manager._store = MemoryStore()
    return manager


def _upload(manager, log_key, io_type, partial=False):
    manager._store.put(manager._blob_key(log_key, io_type, partial=partial), b"log\n")


def test_log_keys_for_prefix_ignores_partial_uploads(manager):
    _upload(manager, ["prefix", "done"], ComputeIOType.STDERR)
    _upload(manager, ["prefix", "done"], ComputeIOType.STDOUT)
    _upload(manager, ["prefix", "done"], ComputeIOType.STDERR, partial=True)
    _upload(manager, ["prefix", "running"], ComputeIOType.STDERR, partial=True)

    log_keys = manager.get_log_keys_for_log_key_prefix(["prefix"], ComputeIOType.STDERR)

    assert log_keys == [["prefix", "done"]]


def test_log_keys_for_prefix_keeps_dots_in_file_name(manager):
    _upload(manager, ["prefix", "step.one"], ComputeIOType.STDERR)

    log_keys = manager.get_log_keys_for_log_key_prefix(["prefix"], ComputeIOType.STDERR)

    assert log_keys == [["prefix", "step.one"]]
