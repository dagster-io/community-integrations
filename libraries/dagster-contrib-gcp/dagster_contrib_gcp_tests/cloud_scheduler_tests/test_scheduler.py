"""The scheduler class: no scheduler daemon, and the toggle reaches Cloud Scheduler."""

import logging

from dagster._core.scheduler.instigation import InstigatorStatus
from dagster._daemon.controller import create_daemons_from_instance

from dagster_contrib_gcp.cloud_scheduler import CloudSchedulerScheduler
from dagster_contrib_gcp.cloud_scheduler.scheduler import matches_schedule
from dagster_contrib_gcp_tests.cloud_scheduler_tests.conftest import (
    HOURLY_JOBS,
    MOCK_LAUNCHER,
    OTHER_JOBS,
    at,
    fire,
    job_path,
    remote_schedule,
)
from dagster._core.test_utils import freeze_time


def test_job_ids_match_one_schedule_only():
    prefix = "dagster-schedule-"
    assert matches_schedule("dagster-schedule-hourly", prefix, "hourly")
    assert matches_schedule("dagster-schedule-hourly-0123abcd", prefix, "hourly")
    assert not matches_schedule("dagster-schedule-hourly_x", prefix, "hourly")
    assert not matches_schedule("dagster-schedule-hourly_x-0123abcd", prefix, "hourly")
    assert not matches_schedule("dagster-schedule-hourlyx", prefix, "hourly")
    assert not matches_schedule("other-schedule-hourly", prefix, "hourly")


def test_scheduler_daemon_is_required_only_for_the_default_class(make_instance):
    default = make_instance(MOCK_LAUNCHER)
    assert "SCHEDULER" in default.get_required_daemon_types()

    ours = make_instance()
    assert isinstance(ours.scheduler, CloudSchedulerScheduler)
    required = ours.get_required_daemon_types()
    assert "SCHEDULER" not in required
    assert "SENSOR" in required  # the daemon still runs sensors
    daemons = create_daemons_from_instance(ours)
    assert "SCHEDULER" not in [d.daemon_type() for d in daemons]


def test_project_and_region_fall_back_to_the_environment(make_instance, monkeypatch):
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "env-project")
    monkeypatch.setenv("GOOGLE_CLOUD_REGION", "env-region")
    instance = make_instance(
        "scheduler:\n  module: dagster_contrib_gcp.cloud_scheduler.scheduler\n"
        "  class: CloudSchedulerScheduler\n  config:\n    job_id_prefix: p-\n"
        + MOCK_LAUNCHER
    )
    scheduler = instance.scheduler
    assert isinstance(scheduler, CloudSchedulerScheduler)
    assert (scheduler.project, scheduler.region) == ("env-project", "env-region")
    assert scheduler.max_tick_retries == 5


def test_toggle_pauses_and_resumes_only_this_schedules_jobs(instance, cloud):
    schedule = remote_schedule(instance, "hourly")

    instance.start_schedule(schedule)  # its jobs are already enabled: nothing to do
    assert cloud.changes() == []

    instance.stop_schedule(
        schedule.get_remote_origin_id(), schedule.selector_id, schedule
    )
    assert cloud.changes() == [("pause", job_path(j)) for j in HOURLY_JOBS]
    assert all(cloud.jobs[job_path(j)] == "ENABLED" for j in OTHER_JOBS)
    state = instance.get_instigator_state(
        schedule.get_remote_origin_id(), schedule.selector_id
    )
    assert state.status == InstigatorStatus.STOPPED

    cloud.calls.clear()
    instance.start_schedule(schedule)
    assert cloud.changes() == [("resume", job_path(j)) for j in HOURLY_JOBS]

    cloud.calls.clear()
    instance.reset_schedule(schedule)  # hourly's default is stopped
    assert cloud.changes() == [("pause", job_path(j)) for j in HOURLY_JOBS]

    # A schedule that is on by default, with no stored state, switched off.
    nightly = remote_schedule(instance, "nightly")
    cloud.calls.clear()
    instance.stop_schedule(nightly.get_remote_origin_id(), nightly.selector_id, nightly)
    assert cloud.changes() == [("pause", job_path("dagster-schedule-nightly"))]

    # The UI can stop a schedule whose code is gone: no remote schedule, the
    # name comes from the stored state.
    instance.start_schedule(schedule)
    cloud.calls.clear()
    instance.stop_schedule(schedule.get_remote_origin_id(), schedule.selector_id, None)
    assert cloud.changes() == [("pause", job_path(j)) for j in HOURLY_JOBS]


def test_cloud_scheduler_failure_never_fails_the_toggle(instance, cloud, caplog):
    cloud.fail = RuntimeError("permission denied")
    schedule = remote_schedule(instance, "hourly")
    with (
        caplog.at_level(logging.ERROR, logger="dagster_contrib_gcp.cloud_scheduler"),
        freeze_time(at(2026, 12, 12, 10, 30)),
    ):
        state = instance.start_schedule(schedule)
    assert state.status == InstigatorStatus.RUNNING
    assert "could not resume" in caplog.text and "permission denied" in caplog.text
    assert len(fire(instance, "hourly", at(2026, 12, 12, 11, 0, 1)).run_ids) == 1


def test_without_a_job_id_prefix_nothing_is_paused(make_instance, cloud):
    instance = make_instance(
        "scheduler:\n  module: dagster_contrib_gcp.cloud_scheduler.scheduler\n"
        "  class: CloudSchedulerScheduler\n" + MOCK_LAUNCHER
    )
    schedule = remote_schedule(instance, "hourly")
    assert instance.start_schedule(schedule).status == InstigatorStatus.RUNNING
    instance.stop_schedule(
        schedule.get_remote_origin_id(), schedule.selector_id, schedule
    )
    assert cloud.calls == []


def test_without_project_or_region_nothing_is_paused_and_it_warns(
    make_instance, cloud, caplog
):
    instance = make_instance(
        "scheduler:\n  module: dagster_contrib_gcp.cloud_scheduler.scheduler\n"
        "  class: CloudSchedulerScheduler\n  config:\n    job_id_prefix: p-\n"
        + MOCK_LAUNCHER
    )
    schedule = remote_schedule(instance, "hourly")
    with caplog.at_level(logging.WARNING, logger="dagster_contrib_gcp.cloud_scheduler"):
        instance.start_schedule(schedule)
    assert cloud.calls == []
    assert "project or region is not configured" in caplog.text
