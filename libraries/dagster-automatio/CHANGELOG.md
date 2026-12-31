# Changelog

All notable changes to `dagster-automatio` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [0.1.0]

### Added

- Initial release: `AutomatioResource` and the ops `automatio_web_search`,
  `automatio_read_url`, `automatio_screenshot` and `automatio_run_task` for calling the
  Automatio API (web search, read a page, capture a page, run an agent task).
- `run_task` raises a Dagster `Failure` on a `failed` or `cancelled` task
  (opt out with `raise_on_failure=False`).
