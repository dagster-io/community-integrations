# `dagster-contrib-gcp`

## Test

```sh
make test
```

## Build

```sh
make build
```

## Overview

This package provides integrations with Google Cloud Platform (GCP) services. It currently includes the following
integrations:

### Cloud Run

#### Cloud Run run launcher

Adds support for launching Dagster runs on Google Cloud Run. Usage is as follows:

1. Create a Cloud Run Job from your Dagster code location image to act as the run worker. If you require multiple
   environments/code locations, you can create multiple Cloud Run Jobs.
2. Add `dagster-contrib-gcp` to your Dagster webserver/daemon environment.
3. Add the following configuration to your Dagster instance YAML:

```yaml
run_launcher:
  module: dagster_contrib_gcp.cloud_run.run_launcher
  class: CloudRunRunLauncher
  config:
    project:
      env: GOOGLE_CLOUD_PROJECT
    region:
      env: GOOGLE_CLOUD_REGION
    job_name_by_code_location:
      my-code-location-1: my-cloud-run-job-1
      # Optional Configuration
      my-code-location-2: 
        name: my-cloud-run-job-2
        project_id: 
          secret_name: SOME_GCP_SECRET
        region:
          env: A_DIFFERENT_GOOGLE_CLOUD_REGION
```
#### Code Location Configuration
The following configurations are supported per code-location:

```yaml
# No customizations
my-code-location-1: my-cloud-run-job-1

# Environment Variable or Secrets Manager references
my-code-location-1: 
  name: my-cloud-run-job-1
  project_id:
    secret_name: A_GCP_SECRET_NAME
  region:
    env: SOME_ENVIRONMENT_VARIABLE

# Explicit in-line declaration
my-code-location-1: 
  name: my-cloud-run-job-1
  project_id: gcp_123
  region: us-central1

# Multi-container support - which container to override on run
my-code-location-1: 
  name: my-cloud-run-job-1
  project_id: gcp_123
  region: us-central1
  container_name: my-dagster-container-name
```

Additional steps may be required for configuring IAM permissions, etc. In particular:
- Ensure that the webserver/daemon environment has the necessary permissions to execute the Cloud Run jobs
- Ensure the webserver/daemon can access Secret Manager (if using code location configuration with Secret Manager)
- Ensure that the Cloud Run run worker jobs have the necessary permissions to execute your Dagster runs
See the [Cloud Run documentation](https://cloud.google.com/run/docs) for more information.


### Cloud Scheduler

#### Cloud Scheduler scheduler

`CloudSchedulerScheduler` lets [Cloud Scheduler](https://cloud.google.com/scheduler/docs) fire your Dagster schedules
instead of the scheduler daemon. Your schedules stay ordinary Dagster schedules: the UI shows their ticks, runs and
next tick time as usual, and its toggle switches them on and off. This suits deployments that scale to zero, where no
daemon is running between runs to watch the clock.

How a tick works, end to end:

1. A Cloud Scheduler job fires at the schedule's cron time and starts an execution of a Cloud Run Job built from your
   code location's image, passing the schedule's name as arguments.
2. The Job runs `python -m dagster_contrib_gcp.cloud_scheduler tick`. It loads your Dagster instance from
   `DAGSTER_HOME` and your code location in-process, then calls Dagster's own per-schedule evaluation for that one
   schedule. That writes the tick and submits the run exactly as the scheduler daemon would, so a cron time fires at
   most once even if Cloud Scheduler or the Job retries.
3. The run is submitted through the instance's run coordinator. With the default run coordinator the tick launches it
   itself (for example with the Cloud Run run launcher above). With the queued run coordinator the run waits in the
   queue until a daemon dequeues it, so something must start a daemon.

If the schedule is off, the tick fires nothing and exits 0. If the evaluation or the run submission fails, the tick
exits non-zero, so the Job's retry evaluates the tick again.

Name the class in your Dagster instance YAML:

```yaml
scheduler:
  module: dagster_contrib_gcp.cloud_scheduler.scheduler
  class: CloudSchedulerScheduler
  config:
    # Optional: let the UI toggle pause and resume the schedule's Cloud Scheduler jobs
    job_id_prefix: dagster-schedule-
    project:
      env: GOOGLE_CLOUD_PROJECT
    region:
      env: GOOGLE_CLOUD_REGION
```

Because it is not Dagster's default scheduler class, Dagster no longer expects a scheduler daemon. The daemon, if you
run one, still runs sensors, the run queue and the rest.

Options:

- `job_id_prefix`: a schedule's Cloud Scheduler jobs have the id `<job_id_prefix><schedule name>`, optionally followed
  by `-` and a suffix (one job per cron string, for example). Dagster schedule names cannot contain `-`, so one
  schedule's jobs never match another's. When this is set, switching a schedule off in the UI pauses its jobs and
  switching it on resumes them, and a tick that finds its schedule off pauses its jobs, so a schedule that is off costs
  nothing. When it is not set, no job is paused or resumed, and a stopped schedule's jobs keep starting ticks that
  fire nothing. A failure to reach Cloud Scheduler is logged and never fails the toggle: Dagster's stored state is the
  truth, and the tick obeys it.
- `project` and `region`: where the jobs are. Default to the `GOOGLE_CLOUD_PROJECT` and `GOOGLE_CLOUD_REGION`
  environment variables.
- `max_tick_retries` (default 5): how many times a failed tick is evaluated again when it is retried. Dagster's own
  default is 0, which would make a retried tick fire nothing. Keep it at least the retry count of the tick's Job.
- `max_catchup_runs` (default 5): as for Dagster's default scheduler.

The tick command:

```sh
python -m dagster_contrib_gcp.cloud_scheduler tick \
  --module-name my_project.definitions --location my_location --schedule nightly
```

`--location` must be the code location's name in your workspace (the `location_name` the webserver uses), because
Dagster keeps a schedule's state and tick history under it. `--working-directory` sets where the module is imported
from (default: the current directory).

What you set up in Google Cloud yourself. This package creates no Cloud Scheduler or Cloud Run resources. For example,
for one code location and one schedule:

```sh
# The tick Job: your code location's image, with the instance's DAGSTER_HOME and storage settings.
gcloud run jobs create dagster-tick --region=us-central1 --image=IMAGE \
  --service-account=RUN_WORKER_SA --max-retries=3 \
  --command=python --args=-m,dagster_contrib_gcp.cloud_scheduler,tick

# One Cloud Scheduler job per cron string, named <job_id_prefix><schedule name>[-suffix].
gcloud scheduler jobs create http dagster-schedule-nightly --location=us-central1 \
  --schedule="0 2 * * *" --time-zone="America/New_York" \
  --uri="https://run.googleapis.com/v2/projects/my-project/locations/us-central1/jobs/dagster-tick:run" \
  --http-method=POST --headers=Content-Type=application/json \
  --message-body='{"overrides": {"containerOverrides": [{"args": ["-m", "dagster_contrib_gcp.cloud_scheduler", "tick", "--module-name", "my_project.definitions", "--location", "my_location", "--schedule", "nightly"]}]}}' \
  --oauth-service-account-email=SCHEDULER_INVOKER_SA
```

- Each job's cron and time zone must match the Dagster schedule's `cron_schedule` and `execution_timezone`. Cloud
  Scheduler only runs five-field cron expressions.
- The invoker service account needs `roles/run.jobsExecutorWithOverrides` on the tick Job (`roles/run.invoker` cannot
  pass argument overrides).
- The tick Job's service account needs whatever your runs need to be launched (for the Cloud Run run launcher, the
  right to run the run worker Jobs) and access to the instance's storage.
- With `job_id_prefix` set, the webserver's and the tick's service accounts need `cloudscheduler.jobs.list`,
  `cloudscheduler.jobs.pause` and `cloudscheduler.jobs.enable` in the project. Cloud Scheduler has no per-job IAM, so
  a custom role holding only these is the narrowest grant.

> [!WARNING]
> **This scheduler relies on Dagster internals.** Dagster's scheduler has no public extension API, so this class and
> the tick use private Dagster modules that carry no stability promise and can change in any Dagster release,
> including patch releases. It was tested against Dagster 1.9.0, 1.9.12, 1.10.21, 1.11.0, 1.11.5, 1.11.6, 1.11.16,
> 1.12.22, 1.13.6 and 1.13.33. Releases in between are expected to work but were not each tested.
>
> **Upgrade rule:** pin Dagster in your deployment. Before moving to a Dagster release newer than the newest one listed
> here, run this package's `cloud_scheduler` tests against it (they use a real local Dagster instance and need no
> Google credentials). If they fail, do not upgrade until this package has a release that supports it.
>
> The internals it uses:
>
> - `dagster._scheduler.scheduler.launch_scheduled_runs_for_schedule_iterator`, Dagster's per-schedule evaluation,
>   called with its full positional signature. This is the one most likely to change.
> - `dagster._core.scheduler.Scheduler` (the base class, including its `start_schedule`, `stop_schedule` and
>   `reset_schedule`) and `dagster._core.scheduler.scheduler.DEFAULT_MAX_CATCHUP_RUNS`
> - `dagster._serdes.ConfigurableClass` and `ConfigurableClassData`
> - `dagster._core.scheduler.instigation`: `InstigatorState`, `InstigatorStatus`, `InstigatorType`,
>   `ScheduleInstigatorData`, `TickStatus`
> - `dagster._core.remote_representation.external.RemoteSchedule`
> - `dagster._core.remote_origin.InProcessCodeLocationOrigin` (before 1.11.6:
>   `dagster._core.remote_representation.origin`)
> - `dagster._core.types.loadable_target_origin.LoadableTargetOrigin`
> - `dagster._core.workspace.context.WorkspaceProcessContext` and
>   `dagster._core.workspace.load_target.WorkspaceLoadTarget`
> - `dagster._time.get_current_datetime`, `dagster._utils.error.SerializableErrorInfo`,
>   `dagster._utils.schedules.schedule_execution_time_iterator`
> - `DagsterInstance` methods outside its documented API: `get_instigator_state`, `add_instigator_state`,
>   `get_ticks`, `get_tick_retention_settings`, `schedules_directory`
> - Dagster's behavior of running its scheduler daemon only for its own default scheduler class.
