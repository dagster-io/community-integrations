# Changelog

## [Unreleased]

### Added

- `dagster_contrib_gcp.cloud_scheduler.scheduler.CloudSchedulerScheduler`, a scheduler that lets Cloud Scheduler fire Dagster schedules instead of the scheduler daemon, and `python -m dagster_contrib_gcp.cloud_scheduler tick`, the command a Cloud Scheduler job starts to fire one schedule. The UI toggle pauses and resumes the schedule's Cloud Scheduler jobs. Uses private Dagster APIs; tested on Dagster 1.9.0 to 1.13.33. Adds `google-cloud-scheduler` as a dependency.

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
