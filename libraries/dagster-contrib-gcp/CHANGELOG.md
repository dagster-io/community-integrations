# Changelog

## [Unreleased]

### Added

- `dagster_contrib_gcp.gcs.bucket_sensor`, a decorator that declares a Dagster sensor fed by a Cloud Storage bucket's Pub/Sub notifications, called once per object event, with a polling fallback for local development. Adds `google-cloud-pubsub` and `google-cloud-storage` as dependencies.

## 0.0.9

### Updated

- (pull/259) Added the `container_name` field option to support multi-container job launching

## 0.0.4

### Updated

- (pull/181) Fixed mutation of job configuration preventing repeat launches of the same job due to KeyError

## 0.0.4

### Updated

- (pull/145) Added support for launching CloudRun runs in multiple GCP Projects


## 0.0.3

### Updated

- (pull/88) Added job timeout as dagster.yaml instance config
