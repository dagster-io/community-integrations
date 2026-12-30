"""The tick against a real local Dagster instance.

These pin the private Dagster scheduler APIs the tick uses: run them against a
new Dagster release before upgrading.
"""

import logging

import pytest
from dagster import DagsterRunStatus
from dagster._core.definitions.selector import InstigatorSelector
from dagster._core.scheduler.instigation import InstigatorStatus, TickStatus
from dagster._core.storage.tags import (
    SCHEDULE_NAME_TAG,
    SCHEDULED_EXECUTION_TIME_TAG,
    TICK_ID_TAG,
)
from dagster._core.test_utils import freeze_time

from dagster_contrib_gcp.cloud_scheduler import TickError, run_tick
from dagster_contrib_gcp.cloud_scheduler import tick as tick_module
from dagster_contrib_gcp_tests.cloud_scheduler_tests.conftest import (
    HOURLY_JOBS,
    LOCATION,
    MOCK_LAUNCHER,
    MODULE,
    OTHER_JOBS,
    at,
    fire,
    job_path,
    remote_schedule,
    runs,
    ticks,
)
from dagster_contrib_gcp_tests.cloud_scheduler_tests.schedule_defs import FAIL_ENV


def test_fires_one_named_schedule_with_a_native_tick_and_run(instance):
    with freeze_time(at(2026, 12, 12, 9, 30)):
        instance.start_schedule(remote_schedule(instance, "hourly"))

    result = fire(instance, "hourly", at(2026, 12, 12, 10, 0, 7))

    assert result.fired and not result.errors and len(result.run_ids) == 1
    [tick_record] = ticks(instance, "hourly")
    assert tick_record.status == TickStatus.SUCCESS
    assert tick_record.timestamp == at(2026, 12, 12, 10, 0).timestamp()
    assert tick_record.run_ids == result.run_ids
    # Tick history is keyed by location, repository and schedule name only, so
    # a webserver loading the same location over gRPC reads this tick.
    assert (
        tick_record.selector_id
        == InstigatorSelector(
            location_name=LOCATION, repository_name="__repository__", name="hourly"
        ).get_id()
    )

    [run] = runs(instance, "hourly")
    assert run.run_id == tick_record.run_ids[0]
    assert run.job_name == "noop_job"
    assert run.tags[SCHEDULE_NAME_TAG] == "hourly"
    assert run.tags[SCHEDULED_EXECUTION_TIME_TAG] == "2026-12-12T10:00:00+00:00"
    assert run.tags[TICK_ID_TAG] == str(tick_record.tick_id)
    assert run.remote_job_origin.location_name == LOCATION
    assert run.status == DagsterRunStatus.STARTING  # the mocked launcher ran nothing
    assert [r.run_id for r in instance.run_launcher.queue()] == [run.run_id]

    # Only the named schedule was evaluated.
    assert ticks(instance, "nightly") == [] and runs(instance, "nightly") == []
    assert ticks(instance, "every_minute") == []


def test_a_second_tick_for_the_same_cron_time_launches_nothing(instance):
    with freeze_time(at(2026, 12, 12, 9, 30)):
        instance.start_schedule(remote_schedule(instance, "hourly"))
    first = fire(instance, "hourly", at(2026, 12, 12, 10, 0, 5))
    again = fire(instance, "hourly", at(2026, 12, 12, 10, 0, 50))  # a retry

    assert len(first.run_ids) == 1
    assert again.fired and again.run_ids == [] and not again.errors
    assert len(ticks(instance, "hourly")) == 1
    assert len(runs(instance, "hourly")) == 1

    later = fire(instance, "hourly", at(2026, 12, 12, 11, 0, 3))
    assert len(later.run_ids) == 1
    assert [t.timestamp for t in ticks(instance, "hourly")] == [
        at(2026, 12, 12, 11).timestamp(),
        at(2026, 12, 12, 10).timestamp(),
    ]


def test_a_late_tick_fires_only_the_latest_missed_time(instance):
    with freeze_time(at(2026, 12, 12, 9, 30)):
        instance.start_schedule(remote_schedule(instance, "hourly"))
    result = fire(instance, "hourly", at(2026, 12, 12, 13, 0, 2))
    assert len(result.run_ids) == 1
    [run] = runs(instance, "hourly")
    assert run.tags[SCHEDULED_EXECUTION_TIME_TAG] == "2026-12-12T13:00:00+00:00"


def test_an_off_schedule_launches_nothing_until_switched_on(instance, cloud):
    off = fire(instance, "hourly", at(2026, 12, 12, 10, 0, 5))  # stopped by default
    assert not off.fired and off.run_ids == []
    assert ticks(instance, "hourly") == [] and runs(instance, "hourly") == []
    # Its jobs were enabled; the tick that finds it off pauses them.
    assert off.paused_jobs == [job_path(j) for j in HOURLY_JOBS]
    assert all(cloud.jobs[job_path(j)] == "PAUSED" for j in HOURLY_JOBS)

    # The call the UI's toggle makes.
    with freeze_time(at(2026, 12, 12, 10, 20)):
        state = instance.start_schedule(remote_schedule(instance, "hourly"))
    assert state.status == InstigatorStatus.RUNNING

    on = fire(instance, "hourly", at(2026, 12, 12, 11, 0, 5))
    assert on.fired and len(on.run_ids) == 1
    [run] = runs(instance, "hourly")
    assert run.tags[SCHEDULED_EXECUTION_TIME_TAG] == "2026-12-12T11:00:00+00:00"

    schedule = remote_schedule(instance, "hourly")
    with freeze_time(at(2026, 12, 12, 11, 30)):
        instance.stop_schedule(
            schedule.get_remote_origin_id(), schedule.selector_id, schedule
        )
    assert not fire(instance, "hourly", at(2026, 12, 12, 12, 0, 5)).fired
    assert len(runs(instance, "hourly")) == 1


def test_a_default_running_schedule_with_no_stored_state_fires(instance):
    schedule = remote_schedule(instance, "nightly")
    origin_id, selector_id = schedule.get_remote_origin_id(), schedule.selector_id
    assert instance.get_instigator_state(origin_id, selector_id) is None

    # 02:00 in New York is 07:00 UTC in December.
    result = fire(instance, "nightly", at(2026, 12, 12, 7, 0, 4))

    assert len(result.run_ids) == 1
    [run] = runs(instance, "nightly")
    assert run.tags[SCHEDULED_EXECUTION_TIME_TAG] == "2026-12-12T07:00:00+00:00"
    state = instance.get_instigator_state(origin_id, selector_id)
    assert state.status == InstigatorStatus.DECLARED_IN_CODE
    assert fire(instance, "nightly", at(2026, 12, 12, 7, 1)).run_ids == []


def test_a_manual_tick_long_after_the_cron_time_fires_it_once(instance):
    # 10:00 in New York: the latest due 02:00 (07:00 UTC) is 8 hours back.
    first = fire(instance, "nightly", at(2026, 12, 12, 15, 0, 0))
    assert len(first.run_ids) == 1
    [run] = runs(instance, "nightly")
    assert run.tags[SCHEDULED_EXECUTION_TIME_TAG] == "2026-12-12T07:00:00+00:00"

    again = fire(instance, "nightly", at(2026, 12, 12, 15, 5, 0))
    assert again.fired and again.run_ids == [] and not again.errors
    assert len(runs(instance, "nightly")) == 1


def test_a_default_running_schedule_switched_off_and_reset(instance):
    schedule = remote_schedule(instance, "nightly")
    instance.stop_schedule(
        schedule.get_remote_origin_id(), schedule.selector_id, schedule
    )
    assert not fire(instance, "nightly", at(2026, 12, 12, 7, 0, 4)).fired

    with freeze_time(at(2026, 12, 12, 8)):
        instance.reset_schedule(schedule)  # back to its default: running
    assert len(fire(instance, "nightly", at(2026, 12, 13, 7, 0, 4)).run_ids) == 1


def test_an_off_tick_pauses_only_this_schedules_enabled_jobs(instance, cloud):
    first = fire(instance, "hourly", at(2026, 12, 12, 10, 0, 5))
    assert first.paused_jobs == [job_path(j) for j in HOURLY_JOBS]
    assert all(cloud.jobs[job_path(j)] == "ENABLED" for j in OTHER_JOBS)

    # Already paused: a later off tick changes nothing.
    cloud.calls.clear()
    again = fire(instance, "hourly", at(2026, 12, 12, 11, 0, 5))
    assert again.paused_jobs == [] and cloud.changes() == []


def test_an_off_tick_whose_pause_fails_still_succeeds(instance, cloud, caplog):
    cloud.fail = RuntimeError("permission denied")
    with caplog.at_level(logging.ERROR, logger="dagster_contrib_gcp.cloud_scheduler"):
        result = run_tick(
            MODULE, LOCATION, "hourly", instance, at(2026, 12, 12, 10, 0, 5)
        )
    assert not result.fired and result.paused_jobs == []
    assert "could not pause" in caplog.text and "permission denied" in caplog.text


def test_day_of_month_or_day_of_week(instance):
    """`0 0 1 * MON` fires on a Monday that is not the 1st, as Cloud Scheduler does."""
    monday = at(2026, 12, 14, 0, 0, 3)
    assert monday.weekday() == 0
    assert len(fire(instance, "first_or_monday", monday).run_ids) == 1
    friday_the_first = at(2027, 1, 1, 0, 0, 3)
    assert len(fire(instance, "first_or_monday", friday_the_first).run_ids) == 1


def test_a_skipped_evaluation_records_a_skipped_tick(instance):
    result = fire(instance, "skipping", at(2026, 12, 12, 10, 15, 3))
    assert result.fired and result.run_ids == [] and not result.errors
    [tick_record] = ticks(instance, "skipping")
    assert tick_record.status == TickStatus.SKIPPED


def test_a_failed_evaluation_fails_the_tick_and_a_retry_evaluates_it_again(
    instance, monkeypatch
):
    monkeypatch.setenv(FAIL_ENV, "1")
    failed = fire(instance, "flaky", at(2026, 12, 12, 10, 30, 2))
    assert failed.errors
    assert "flaky schedule evaluation failed" in failed.errors[0].to_string()
    [tick_record] = ticks(instance, "flaky")
    assert tick_record.status == TickStatus.FAILURE

    with pytest.raises(TickError, match="flaky schedule evaluation failed"):
        run_tick(MODULE, LOCATION, "flaky", instance, at(2026, 12, 12, 10, 30, 40))

    monkeypatch.delenv(FAIL_ENV)
    retried = fire(instance, "flaky", at(2026, 12, 12, 10, 31, 30))
    assert len(retried.run_ids) == 1 and not retried.errors
    [tick_record] = ticks(instance, "flaky")  # the same tick, now a success
    assert tick_record.status == TickStatus.SUCCESS
    assert tick_record.run_ids == retried.run_ids


def test_an_unknown_schedule_or_unloadable_location_fails(instance):
    with pytest.raises(TickError, match="not found"):
        fire(instance, "no_such_schedule", at(2026, 12, 12, 10))
    with pytest.raises(TickError, match="did not load"):
        tick_module.fire(
            instance, "no_such_module", LOCATION, "hourly", now=at(2026, 12, 12)
        )


def test_the_tick_refuses_without_the_scheduler_class(make_instance):
    instance = make_instance(MOCK_LAUNCHER)
    with pytest.raises(TickError, match="scheduler:"):
        run_tick(MODULE, LOCATION, "nightly", instance, at(2026, 12, 12, 7, 0, 1))
    assert runs(instance, "nightly") == []
