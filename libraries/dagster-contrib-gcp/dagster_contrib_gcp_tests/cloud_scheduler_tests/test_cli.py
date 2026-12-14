"""The tick command, end to end in a subprocess, as a Cloud Run Job would run it."""

import os
import subprocess
import sys
from pathlib import Path

from dagster_contrib_gcp_tests.cloud_scheduler_tests.conftest import (
    LOCATION,
    MOCK_LAUNCHER,
    MODULE,
    runs,
    ticks,
)
from dagster_contrib_gcp_tests.cloud_scheduler_tests.schedule_defs import FAIL_ENV


def run_tick(home: Path, schedule: str, **env: str):
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "dagster_contrib_gcp.cloud_scheduler",
            "tick",
            "--module-name",
            MODULE,
            "--location",
            LOCATION,
            "--schedule",
            schedule,
        ],
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "PYTHONDONTWRITEBYTECODE": "1",
            "DAGSTER_HOME": str(home),
            # Any real Google client would need credentials; there are none.
            "GOOGLE_APPLICATION_CREDENTIALS": "/nonexistent",
            **env,
        },
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_the_command_fires_and_is_idempotent(make_instance):
    instance = make_instance()
    home = Path(instance.root_directory)

    first = run_tick(home, "every_minute")
    second = run_tick(home, "every_minute")
    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert "INFO alembic" not in first.stderr, first.stderr

    fired = runs(instance, "every_minute")
    # Two calls in the same minute fire once; across a minute boundary, twice.
    assert 1 <= len(fired) <= 2
    assert len(ticks(instance, "every_minute")) == len(fired)

    # Off: fires nothing and exits 0. Its pause cannot reach Cloud Scheduler
    # here (no credentials), which is logged and does not fail the tick.
    off = run_tick(home, "hourly")
    assert off.returncode == 0 and "is off" in off.stderr
    assert "could not pause" in off.stderr


def test_the_command_refuses_the_default_scheduler(make_instance):
    instance = make_instance(MOCK_LAUNCHER)
    result = run_tick(Path(instance.root_directory), "every_minute")
    assert result.returncode != 0
    assert "CloudSchedulerScheduler" in result.stderr
    assert runs(instance, "every_minute") == []


def test_the_command_fails_on_a_failed_evaluation(make_instance):
    instance = make_instance()
    # flaky is due at :30 of each hour; its first tick starts at that time, so
    # there is always a tick to evaluate, and it fails.
    result = run_tick(Path(instance.root_directory), "flaky", **{FAIL_ENV: "1"})
    assert result.returncode != 0
    assert "flaky schedule evaluation failed" in result.stderr
