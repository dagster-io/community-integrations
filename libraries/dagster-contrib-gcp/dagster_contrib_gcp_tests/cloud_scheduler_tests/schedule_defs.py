"""A small code location for the tests: one trivial job and a few schedules."""

import os

import dagster as dg

FAIL_ENV = "SCHEDULE_DEFS_FAIL"


@dg.op
def noop():
    pass


@dg.job
def noop_job():
    noop()


# Off until switched on, as most hand-written schedules start.
hourly = dg.ScheduleDefinition(name="hourly", cron_schedule="0 * * * *", job=noop_job)

# On by default, never toggled: no stored state until the first tick.
nightly = dg.ScheduleDefinition(
    name="nightly",
    cron_schedule="0 2 * * *",
    execution_timezone="America/New_York",
    job=noop_job,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

# Standard cron: day-of-month OR day-of-week.
first_or_monday = dg.ScheduleDefinition(
    name="first_or_monday",
    cron_schedule="0 0 1 * MON",
    job=noop_job,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

every_minute = dg.ScheduleDefinition(
    name="every_minute",
    cron_schedule="* * * * *",
    job=noop_job,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)


@dg.schedule(
    name="flaky",
    cron_schedule="30 * * * *",
    job=noop_job,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def flaky(context):
    if os.environ.get(FAIL_ENV) == "1":
        raise RuntimeError("flaky schedule evaluation failed")
    return dg.RunRequest()


@dg.schedule(
    name="skipping",
    cron_schedule="15 * * * *",
    job=noop_job,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def skipping(context):
    return dg.SkipReason("nothing to do this time")


defs = dg.Definitions(
    jobs=[noop_job],
    schedules=[hourly, nightly, first_or_monday, every_minute, flaky, skipping],
)
