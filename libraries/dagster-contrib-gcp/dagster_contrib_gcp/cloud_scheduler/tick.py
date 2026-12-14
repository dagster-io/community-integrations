"""Fire one Dagster schedule for the cron time that is due, as the daemon would.

The tick is what a Cloud Scheduler job starts, typically as a Cloud Run Job
execution on the code location's image::

    python -m dagster_contrib_gcp.cloud_scheduler tick \\
        --module-name my_project.definitions --location my_location \\
        --schedule nightly

It loads the instance from ``DAGSTER_HOME`` and the code location in-process,
under the location name the workspace gives it, so the tick and the run land in
the schedule's own history. It refuses to run unless the instance's scheduler
is ``CloudSchedulerScheduler``. When the schedule is off it fires nothing,
pauses the schedule's Cloud Scheduler jobs through the scheduler class, and
succeeds. Otherwise it calls Dagster's own per-schedule function, which writes
the tick and submits the run exactly as the scheduler daemon would, and fires a
cron time at most once. It fails when the evaluation or the run submission
fails, so the caller's retry evaluates the tick again.
"""

from __future__ import annotations

import argparse
import datetime
import logging
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field

from dagster import DagsterInstance
from dagster._core.remote_representation.external import RemoteSchedule
from dagster._core.scheduler.instigation import (
    InstigatorState,
    InstigatorStatus,
    InstigatorType,
    ScheduleInstigatorData,
    TickStatus,
)
from dagster._core.types.loadable_target_origin import LoadableTargetOrigin
from dagster._core.workspace.context import WorkspaceProcessContext
from dagster._core.workspace.load_target import WorkspaceLoadTarget
from dagster._time import get_current_datetime
from dagster._utils.error import SerializableErrorInfo
from dagster._utils.schedules import schedule_execution_time_iterator

from dagster_contrib_gcp.cloud_scheduler.scheduler import CloudSchedulerScheduler

try:  # Dagster 1.11.6 and newer
    from dagster._core.remote_origin import InProcessCodeLocationOrigin
except ImportError:  # Dagster 1.11.5 and older
    from dagster._core.remote_representation.origin import (  # type: ignore[no-redef]
        InProcessCodeLocationOrigin,
    )

log = logging.getLogger("dagster_contrib_gcp.cloud_scheduler")


class InProcessTarget(WorkspaceLoadTarget):
    """Loads one code location in this process, with no gRPC server.

    Dagster ships the same class as ``InProcessWorkspaceLoadTarget`` since
    1.9.12; defining it here keeps the tick working on older releases.
    """

    def __init__(self, origin: InProcessCodeLocationOrigin):
        self._origin = origin

    def create_origins(self) -> Sequence[InProcessCodeLocationOrigin]:
        return [self._origin]


class TickError(Exception):
    """The tick could not complete; the command exits non-zero."""


@dataclass
class TickResult:
    schedule: str
    fired: bool  # False when the schedule is off
    run_ids: list[str] = field(default_factory=list)
    paused_jobs: list[str] = field(default_factory=list)  # paused because it is off
    errors: list[SerializableErrorInfo] = field(default_factory=list)


def code_location_origin(
    module_name: str, location_name: str, working_directory: str | None = None
) -> InProcessCodeLocationOrigin:
    return InProcessCodeLocationOrigin(
        LoadableTargetOrigin(
            executable_path=sys.executable,
            module_name=module_name,
            working_directory=working_directory or os.getcwd(),
        ),
        location_name=location_name,
    )


def find_schedule(
    context: WorkspaceProcessContext, location_name: str, schedule_name: str
) -> RemoteSchedule:
    request_context = context.create_request_context()
    entry = request_context.get_code_location_entries().get(location_name)
    if entry is None or entry.code_location is None:
        error = (
            entry.load_error.to_string() if entry and entry.load_error else "not loaded"
        )
        raise TickError(f"code location {location_name!r} did not load: {error}")
    found = [
        schedule
        for repo in entry.code_location.get_repositories().values()
        for schedule in repo.get_schedules()
        if schedule.name == schedule_name
    ]
    if len(found) != 1:
        raise TickError(
            f"schedule {schedule_name!r} not found in code location {location_name!r}"
        )
    return found[0]


def _latest_due(schedule: RemoteSchedule, now: datetime.datetime) -> float:
    """The latest cron time at or before ``now``."""
    latest = next(
        schedule_execution_time_iterator(
            now.timestamp(),
            schedule.cron_schedule,
            schedule.execution_timezone,
            ascending=False,
        )
    )
    return latest.timestamp()


def fire(
    instance: DagsterInstance,
    module_name: str,
    location_name: str,
    schedule_name: str,
    now: datetime.datetime | None = None,
    working_directory: str | None = None,
) -> TickResult:
    """Fire one schedule for the cron time due at ``now``, as the daemon would.

    Errors from the schedule's evaluation or the run submission are returned in
    ``TickResult.errors``; a schedule or code location that cannot be found
    raises ``TickError``.
    """
    # Imported here: importing it before dagster._daemon is a circular import.
    from dagster._scheduler.scheduler import launch_scheduled_runs_for_schedule_iterator

    scheduler = instance.scheduler
    if not isinstance(scheduler, CloudSchedulerScheduler):
        raise TickError(
            "the instance's scheduler is"
            f" {type(scheduler).__name__ if scheduler else None}, not"
            " CloudSchedulerScheduler. Set `scheduler:` in dagster.yaml to module"
            " dagster_contrib_gcp.cloud_scheduler.scheduler, class CloudSchedulerScheduler;"
            " otherwise the scheduler daemon fires this schedule too."
        )
    now = now or get_current_datetime()
    origin = code_location_origin(module_name, location_name, working_directory)
    with WorkspaceProcessContext(instance, InProcessTarget(origin)) as context:
        schedule = find_schedule(context, location_name, schedule_name)
        origin_id, selector_id = schedule.get_remote_origin_id(), schedule.selector_id
        stored = instance.get_instigator_state(origin_id, selector_id)
        if stored is not None and stored.instigator_type != InstigatorType.SCHEDULE:
            raise TickError(f"stored state for {schedule_name!r} is not a schedule's")
        if not schedule.get_current_instigator_state(stored).is_running:
            # A job created for a schedule that is off (or whose cron changed
            # while it was off) is paused here, by the same call the toggle's
            # stop makes. Never raises.
            log.info(
                "schedule %s is off; firing nothing and pausing its jobs", schedule_name
            )
            paused = scheduler.sync_jobs(schedule_name, running=False)
            return TickResult(schedule_name, fired=False, paused_jobs=paused)
        if stored is None:
            # Running by default and never toggled. The daemon would record it
            # as started on its first pass and fire from the next cron time;
            # Cloud Scheduler calls the tick at the cron time itself, so start
            # there.
            stored = instance.add_instigator_state(
                InstigatorState(
                    schedule.get_remote_origin(),
                    InstigatorType.SCHEDULE,
                    InstigatorStatus.DECLARED_IN_CODE,
                    ScheduleInstigatorData(
                        schedule.cron_schedule, _latest_due(schedule, now)
                    ),
                )
            )
        before = instance.get_ticks(origin_id, selector_id, limit=1)
        floor = before[0].tick_id if before else -1
        floor_seen = (before[0].status, before[0].failure_count) if before else None
        result = TickResult(schedule_name, fired=True)
        for value in launch_scheduled_runs_for_schedule_iterator(
            context,
            log,
            schedule,
            stored,
            now,
            scheduler.max_catchup_runs,
            scheduler.max_tick_retries,
            instance.get_tick_retention_settings(InstigatorType.SCHEDULE),
            None,
            submit_threadpool_executor=None,
            in_memory_last_iteration_timestamp=None,
        ):
            if isinstance(value, SerializableErrorInfo):
                result.errors.append(value)
        # The ticks this call wrote, or the failed tick it retried.
        touched = [
            t
            for t in instance.get_ticks(
                origin_id, selector_id, limit=max(10, scheduler.max_catchup_runs + 1)
            )
            if t.tick_id > floor
            or (t.tick_id == floor and (t.status, t.failure_count) != floor_seen)
        ]
        for t in touched:
            result.run_ids.extend(t.run_ids)
            if (
                t.status == TickStatus.FAILURE
                and not result.errors
                and t.error is not None
            ):
                result.errors.append(t.error)  # a failed tick is a failed command
    return result


def _describe(error: SerializableErrorInfo | None) -> str:
    """An error and its causes on one line, innermost last."""
    parts = []
    while error is not None:
        parts.append(error.message.strip())
        error = error.cause
    return " <- caused by: ".join(parts) or "unknown error"


def run_tick(
    module_name: str,
    location_name: str,
    schedule_name: str,
    instance: DagsterInstance | None = None,
    now: datetime.datetime | None = None,
    working_directory: str | None = None,
) -> TickResult:
    """Fire the schedule, raising ``TickError`` if anything failed.

    Without ``instance``, it loads the instance from ``DAGSTER_HOME``.
    """
    if instance is None:
        with DagsterInstance.get() as owned:
            return run_tick(
                module_name, location_name, schedule_name, owned, now, working_directory
            )
    result = fire(
        instance, module_name, location_name, schedule_name, now, working_directory
    )
    if result.errors:
        raise TickError(
            f"schedule {schedule_name!r} failed: "
            + "; ".join(_describe(e) for e in result.errors)
        )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m dagster_contrib_gcp.cloud_scheduler"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    tck = commands.add_parser(
        "tick", help="fire one schedule for the cron time due now"
    )
    tck.add_argument(
        "-m",
        "--module-name",
        required=True,
        help="module holding the code location's definitions",
    )
    tck.add_argument(
        "-l",
        "--location",
        required=True,
        help="the code location's name in the workspace, where its schedule state and"
        " tick history are kept",
    )
    tck.add_argument("--schedule", required=True, help="the Dagster schedule's name")
    tck.add_argument(
        "-d",
        "--working-directory",
        help="directory to import the module from (default: the current directory)",
    )
    args = parser.parse_args(argv)

    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s %(name)s: %(message)s"
        )
    # Dagster's storage imports alembic, whose plugin setup logs several INFO
    # lines on every tick before any line of the tick's own.
    logging.getLogger("alembic").setLevel(logging.WARNING)
    working_directory = os.path.abspath(args.working_directory or os.getcwd())
    if working_directory not in sys.path:
        sys.path.insert(0, working_directory)
    try:
        result = run_tick(
            args.module_name,
            args.location,
            args.schedule,
            working_directory=working_directory,
        )
    except TickError as exc:
        print(f"cloud_scheduler tick: {exc}", file=sys.stderr)
        return 1
    if not result.fired:
        print(
            f"schedule {args.schedule} is off; nothing fired; jobs paused:"
            f" {result.paused_jobs or 'none'}",
            file=sys.stderr,
        )
    else:
        print(
            f"schedule {args.schedule}: runs {result.run_ids or 'none'}",
            file=sys.stderr,
        )
    return 0
