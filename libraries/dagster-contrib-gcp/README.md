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


### Cloud Storage

#### Bucket sensor

`bucket_sensor` declares a sensor that runs once per object change in a Cloud Storage bucket. The bucket's
[Pub/Sub notifications](https://cloud.google.com/storage/docs/pubsub-notifications) deliver the changes to a pull
subscription, and each sensor tick pulls a batch from it, so the sensor never lists the bucket.

Send the bucket's notifications to a Pub/Sub topic and attach a pull subscription to it, for example:

```sh
gcloud pubsub topics create landing-files
gcloud storage buckets notifications create gs://my-landing-bucket \
  --topic=landing-files --event-types=OBJECT_FINALIZE --object-prefix=incoming/
gcloud pubsub subscriptions create landing-files --topic=landing-files
```

Then declare the sensor in your code location:

```python
import dagster as dg
from dagster_contrib_gcp.gcs import BucketEvent, bucket_sensor


@bucket_sensor(
    bucket="my-landing-bucket",
    prefix="incoming/",
    job=ingest_file,
    subscription="projects/my-project/subscriptions/landing-files",
)
def landing_files(context: dg.SensorEvaluationContext, event: BucketEvent):
    if event.name.endswith(".tmp"):
        return dg.SkipReason("temporary file")
    path = f"gs://{event.bucket}/{event.name}"
    return dg.RunRequest(run_config={"ops": {"ingest": {"config": {"path": path}}}})
```

The decorated function is called once per event with a `BucketEvent` (`bucket`, `name`, `generation`,
`event_type`) and returns or yields `RunRequest`, `SkipReason` or `None`. A `RunRequest` without a `run_key` gets one
from the object's name and generation, so an event Pub/Sub delivers twice launches one run. Messages are acknowledged
only after the whole batch has been handled; if the function raises, the batch is handed back for redelivery and the
tick fails.

Options:

- `event_types`: any of `OBJECT_FINALIZE` (the default), `OBJECT_METADATA_UPDATE`, `OBJECT_DELETE` and
  `OBJECT_ARCHIVE`. Other events on the subscription are acknowledged and dropped.
- `subscription`: the subscription's full path, or a `dg.EnvVar` read at evaluation. When it is left out, the sensor
  reads `DAGSTER_BUCKET_SENSOR_SUBSCRIPTION_<UPPERCASED_SENSOR_NAME>` (here
  `DAGSTER_BUCKET_SENSOR_SUBSCRIPTION_LANDING_FILES`), so each environment can point the same code at its own
  subscription.
- `max_messages` (default 100) and `pull_timeout_seconds` (default 10) bound each tick.
- Any other keyword argument (`default_status`, `minimum_interval_seconds`, `asset_selection`, ...) goes to
  `dg.sensor`.

The sensor records its bucket, prefix and event types in the sensor's metadata under
`dagster_contrib_gcp.gcs.METADATA_KEY`, so deployment tooling can read them from the definitions and create the
notifications to match.

For local development without Pub/Sub, set `DAGSTER_BUCKET_SENSOR_POLL=1`: the sensor then lists the bucket under the
prefix and keeps a cursor of the newest update time it has seen. Polling sees new and rewritten objects only, never
deletions.

The identity the code location runs as needs `roles/pubsub.subscriber` on the subscription (and
`roles/storage.objectViewer` on the bucket to poll).
