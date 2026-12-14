"""A Dagster scheduler for schedules fired by Cloud Scheduler instead of the daemon.

Naming ``CloudSchedulerScheduler`` under ``scheduler:`` in ``dagster.yaml``
takes the scheduler daemon out of the picture: Dagster only runs its scheduler
daemon for its own default scheduler class. Each schedule is then fired by a
Cloud Scheduler job that starts the tick (see ``tick.py``).

Starting, stopping and resetting a schedule in the UI is Dagster's own base
implementation, called first and unchanged. When ``job_id_prefix`` is
configured, the class then also pauses or resumes the schedule's Cloud
Scheduler jobs, so a schedule that is off costs nothing. A failure to reach
Cloud Scheduler is logged and never fails the toggle: the stored state is the
truth, and the tick obeys it.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from dagster import Field, IntSource, StringSource
from dagster._core.scheduler import Scheduler
from dagster._core.scheduler.scheduler import DEFAULT_MAX_CATCHUP_RUNS
from dagster._serdes import ConfigurableClass, ConfigurableClassData

if TYPE_CHECKING:
    from dagster import DagsterInstance
    from dagster._core.remote_representation.external import RemoteSchedule

log = logging.getLogger("dagster_contrib_gcp.cloud_scheduler")

PROJECT_ENV = "GOOGLE_CLOUD_PROJECT"
REGION_ENV = "GOOGLE_CLOUD_REGION"
DEFAULT_MAX_TICK_RETRIES = 5


def _scheduler_client():
    """The Cloud Scheduler client. Tests replace this with a fake."""
    from google.cloud import scheduler_v1

    return scheduler_v1.CloudSchedulerClient()


def matches_schedule(job_id: str, job_id_prefix: str, schedule_name: str) -> bool:
    """Whether a Cloud Scheduler job id belongs to a schedule.

    A schedule's jobs are ``<job_id_prefix><schedule name>``, optionally
    followed by ``-`` and any suffix (one job per cron string, for example).
    Dagster schedule names cannot contain ``-``, so the suffix never makes one
    schedule's jobs match another's.
    """
    base = job_id_prefix + schedule_name
    return job_id == base or job_id.startswith(base + "-")


def _state_name(job: Any) -> str:
    state = getattr(job, "state", None)
    return str(getattr(state, "name", state))


class CloudSchedulerScheduler(Scheduler, ConfigurableClass):
    """Dagster's schedule toggle, plus pausing and resuming Cloud Scheduler jobs.

    Args:
        project: The Google Cloud project of the Cloud Scheduler jobs. Defaults
            to the ``GOOGLE_CLOUD_PROJECT`` environment variable.
        region: The Cloud Scheduler location of the jobs. Defaults to the
            ``GOOGLE_CLOUD_REGION`` environment variable.
        job_id_prefix: Prefix of the job ids. A schedule's jobs are
            ``<job_id_prefix><schedule name>`` or that plus ``-<suffix>``.
            Unset, the class pauses and resumes nothing, and a stopped
            schedule's jobs keep starting ticks that fire nothing.
        max_catchup_runs: Passed to Dagster's schedule evaluation, as with the
            default scheduler.
        max_tick_retries: How many times a failed tick is evaluated again when
            its cron time is retried. Dagster's default is 0, which would make
            a retried tick fire nothing; keep it at least the retry count of
            whatever runs the tick.
    """

    def __init__(
        self,
        project: str | None = None,
        region: str | None = None,
        job_id_prefix: str | None = None,
        max_catchup_runs: int = DEFAULT_MAX_CATCHUP_RUNS,
        max_tick_retries: int = DEFAULT_MAX_TICK_RETRIES,
        inst_data: ConfigurableClassData | None = None,
    ):
        self.project = project or os.environ.get(PROJECT_ENV) or None
        self.region = region or os.environ.get(REGION_ENV) or None
        self.job_id_prefix = job_id_prefix or None
        self.max_catchup_runs = max_catchup_runs
        self.max_tick_retries = max_tick_retries
        self._inst_data = inst_data

    @property
    def inst_data(self) -> ConfigurableClassData | None:
        return self._inst_data

    @classmethod
    def config_type(cls):
        return {
            "project": Field(
                StringSource,
                is_required=False,
                description="Project of the Cloud Scheduler jobs. Defaults to"
                f" ${PROJECT_ENV}.",
            ),
            "region": Field(
                StringSource,
                is_required=False,
                description="Location of the Cloud Scheduler jobs. Defaults to"
                f" ${REGION_ENV}.",
            ),
            "job_id_prefix": Field(
                StringSource,
                is_required=False,
                description="A schedule's jobs are <job_id_prefix><schedule name>,"
                " optionally followed by -<suffix>. Unset, no job is paused or resumed.",
            ),
            "max_catchup_runs": Field(
                IntSource, is_required=False, default_value=DEFAULT_MAX_CATCHUP_RUNS
            ),
            "max_tick_retries": Field(
                IntSource,
                is_required=False,
                default_value=DEFAULT_MAX_TICK_RETRIES,
                description="How many times a failed tick is evaluated again when it is"
                " retried. Keep it at least the retry count of whatever runs the tick.",
            ),
        }

    @classmethod
    def from_config_value(
        cls, inst_data: ConfigurableClassData, config_value: Mapping[str, Any]
    ):
        return cls(inst_data=inst_data, **config_value)

    def debug_info(self) -> str:
        return (
            f"CloudSchedulerScheduler(project={self.project!r}, region={self.region!r},"
            f" job_id_prefix={self.job_id_prefix!r})"
        )

    def get_logs_path(self, instance: DagsterInstance, schedule_origin_id: str) -> str:
        directory = os.path.join(
            instance.schedules_directory(), "logs", schedule_origin_id
        )
        os.makedirs(directory, exist_ok=True)
        return os.path.join(directory, "scheduler.log")

    def start_schedule(
        self, instance: DagsterInstance, remote_schedule: RemoteSchedule
    ):
        state = super().start_schedule(instance, remote_schedule)
        self.sync_jobs(remote_schedule.name, running=True)
        return state

    def stop_schedule(
        self,
        instance: DagsterInstance,
        schedule_origin_id: str,
        schedule_selector_id: str,
        remote_schedule: RemoteSchedule | None,
    ):
        state = super().stop_schedule(
            instance, schedule_origin_id, schedule_selector_id, remote_schedule
        )
        self.sync_jobs(state.instigator_name, running=False)
        return state

    def reset_schedule(
        self, instance: DagsterInstance, remote_schedule: RemoteSchedule
    ):
        state = super().reset_schedule(instance, remote_schedule)
        running = remote_schedule.get_current_instigator_state(state).is_running
        self.sync_jobs(remote_schedule.name, running=running)
        return state

    def sync_jobs(self, schedule_name: str, running: bool) -> list[str]:
        """Pause or resume a schedule's jobs. Never raises; returns the jobs changed."""
        verb = "resume" if running else "pause"
        if not self.job_id_prefix:
            return []
        if not (self.project and self.region):
            log.warning(
                "CloudSchedulerScheduler: project or region is not configured; cannot"
                " %s the Cloud Scheduler jobs of schedule %s",
                verb,
                schedule_name,
            )
            return []
        changed: list[str] = []
        try:
            client = _scheduler_client()
            parent = f"projects/{self.project}/locations/{self.region}"
            for job in client.list_jobs(request={"parent": parent}):
                job_id = job.name.rsplit("/", 1)[-1]
                if not matches_schedule(job_id, self.job_id_prefix, schedule_name):
                    continue
                state = _state_name(job)
                if running and state == "PAUSED":
                    client.resume_job(request={"name": job.name})
                    changed.append(job.name)
                elif not running and state == "ENABLED":
                    client.pause_job(request={"name": job.name})
                    changed.append(job.name)
        except Exception:
            log.exception(
                "CloudSchedulerScheduler: could not %s the Cloud Scheduler jobs of"
                " schedule %s; its stored state is changed and the tick obeys it",
                verb,
                schedule_name,
            )
        return changed
