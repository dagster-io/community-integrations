"""A real local Dagster instance per test, and a fake Cloud Scheduler client.

Each instance gets a fresh DAGSTER_HOME with sqlite storage. The run launcher
is Dagster's own test launcher, which records launches and executes nothing.
No credentials or network are needed.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from dagster import DagsterInstance, RunsFilter
from dagster._core.storage.tags import SCHEDULE_NAME_TAG
from dagster._core.workspace.context import WorkspaceProcessContext

from dagster_contrib_gcp.cloud_scheduler import scheduler as scheduler_module
from dagster_contrib_gcp.cloud_scheduler import tick as tick_module

MODULE = "dagster_contrib_gcp_tests.cloud_scheduler_tests.schedule_defs"
LOCATION = "my_location"
PARENT = "projects/test-project/locations/test-region"

OUR_SCHEDULER = """
scheduler:
  module: dagster_contrib_gcp.cloud_scheduler.scheduler
  class: CloudSchedulerScheduler
  config:
    project: test-project
    region: test-region
    job_id_prefix: dagster-schedule-
"""
MOCK_LAUNCHER = """
run_coordinator:
  module: dagster.core.run_coordinator
  class: DefaultRunCoordinator
run_launcher:
  module: dagster._core.test_utils
  class: MockedRunLauncher
"""
TELEMETRY = "telemetry:\n  enabled: false\n"

HOURLY_JOBS = ["dagster-schedule-hourly-0123abcd", "dagster-schedule-hourly-89abcdef"]
OTHER_JOBS = [
    "dagster-schedule-hourly_x-0123abcd",  # another schedule whose name starts the same
    "dagster-schedule-nightly",
    "other-schedule-hourly-0123abcd",  # another prefix
    "dagster-wake-hourly",
]


class FakeSchedulerClient:
    """Cloud Scheduler: list, pause, resume. States are ENABLED or PAUSED."""

    def __init__(self, job_ids=(), fail: Exception | None = None):
        self.jobs = {f"{PARENT}/jobs/{j}": "ENABLED" for j in job_ids}
        self.fail = fail
        self.calls: list[tuple[str, str]] = []

    def list_jobs(self, request):
        self.calls.append(("list", request["parent"]))
        if self.fail is not None:
            raise self.fail
        assert request["parent"] == PARENT
        return [
            SimpleNamespace(name=n, state=SimpleNamespace(name=s))
            for n, s in self.jobs.items()
        ]

    def pause_job(self, request):
        self.calls.append(("pause", request["name"]))
        self.jobs[request["name"]] = "PAUSED"

    def resume_job(self, request):
        self.calls.append(("resume", request["name"]))
        self.jobs[request["name"]] = "ENABLED"

    def changes(self):
        return [c for c in self.calls if c[0] != "list"]


def job_path(job_id: str) -> str:
    return f"{PARENT}/jobs/{job_id}"


@pytest.fixture(autouse=True)
def cloud(monkeypatch):
    fake = FakeSchedulerClient(HOURLY_JOBS + OTHER_JOBS)
    monkeypatch.setattr(scheduler_module, "_scheduler_client", lambda: fake)
    return fake


@pytest.fixture
def make_instance(tmp_path, monkeypatch):
    """A real Dagster instance in a temporary DAGSTER_HOME, from a dagster.yaml."""
    monkeypatch.delenv(scheduler_module.PROJECT_ENV, raising=False)
    monkeypatch.delenv(scheduler_module.REGION_ENV, raising=False)
    opened = []

    def make(yaml: str = OUR_SCHEDULER + MOCK_LAUNCHER) -> DagsterInstance:
        home = tmp_path / f"home{len(opened)}"
        home.mkdir()
        (home / "dagster.yaml").write_text(yaml + TELEMETRY)
        instance = DagsterInstance.from_config(str(home))
        opened.append(instance)
        return instance

    yield make
    for instance in opened:
        instance.dispose()


@pytest.fixture
def instance(make_instance):
    return make_instance()


def at(*args) -> datetime:
    return datetime(*args, tzinfo=timezone.utc)


def remote_schedule(instance, name):
    origin = tick_module.code_location_origin(MODULE, LOCATION)
    with WorkspaceProcessContext(
        instance, tick_module.InProcessTarget(origin)
    ) as context:
        return tick_module.find_schedule(context, LOCATION, name)


def ticks(instance, name):
    schedule = remote_schedule(instance, name)
    return instance.get_ticks(schedule.get_remote_origin_id(), schedule.selector_id)


def runs(instance, name):
    return instance.get_runs(RunsFilter(tags={SCHEDULE_NAME_TAG: name}))


def fire(instance, name, now):
    return tick_module.fire(instance, MODULE, LOCATION, name, now=now)
