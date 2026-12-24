# dagster-grades

A Dagster resource for [Grades.com](https://www.grades.com) reviews. Grades.com collects a business's reviews from Google and other review sites in one place: read them, see totals, draft replies and ask customers for reviews.

`GradesResource` wraps the Grades.com Reviews API (`https://app.grades.com/api/v1`) so assets, ops, sensors and schedules can:

- list the businesses (locations) an API key can reach
- load reviews, following the cursor across pages
- get review totals for a period (count, average rating, unanswered, per star, per site)
- draft a reply to a review (a draft only: nothing is saved or posted)
- send a review request email to a customer

## Installation

```sh
pip install dagster-grades
```

## Authentication

Create an API key at [my.grades.com/connect](https://my.grades.com/connect) and set it as `GRADES_API_KEY`. Pass it to the resource with `EnvVar` so the key is not stored in your code:

```python
from dagster import EnvVar
from dagster_grades import GradesResource

grades = GradesResource(api_key=EnvVar("GRADES_API_KEY"))
```

| Field | Default | Description |
| --- | --- | --- |
| `api_key` | required | Grades.com API key. |
| `base_url` | `https://app.grades.com/api/v1` | API base URL. |
| `timeout_seconds` | `60.0` | Timeout for each request. |

## Example: load new reviews daily, and start a run when reviews need a reply

```python
from datetime import date, timedelta

from dagster import (
    AssetExecutionContext,
    Definitions,
    EnvVar,
    RunRequest,
    ScheduleDefinition,
    SkipReason,
    asset,
    define_asset_job,
    sensor,
)
from dagster_grades import GradesResource

COMPANY = "your-business-uuid"  # from grades.list_businesses()


@asset
def new_reviews(context: AssetExecutionContext, grades: GradesResource) -> list[dict]:
    """Reviews published since yesterday."""
    since = date.today() - timedelta(days=1)
    reviews = list(grades.iter_reviews(COMPANY, published_from=since))
    context.log.info("Loaded %s reviews", len(reviews))
    return reviews


@asset
def reply_drafts(grades: GradesResource) -> list[dict]:
    """Suggested replies for reviews that still need one. Nothing is posted."""
    return [
        {"review": review["uuid"], **grades.draft_reply(COMPANY, review["uuid"])}
        for review in grades.iter_reviews(COMPANY, needs_reply=True)
    ]


reviews_job = define_asset_job("reviews_job", selection=[new_reviews])
drafts_job = define_asset_job("drafts_job", selection=[reply_drafts])


@sensor(job=drafts_job, minimum_interval_seconds=3600)
def reviews_need_reply(grades: GradesResource):
    waiting = next(grades.iter_reviews(COMPANY, needs_reply=True, page_size=1), None)
    if waiting is None:
        return SkipReason("No reviews need a reply.")
    # One run per newest unanswered review: the same review never starts two runs.
    return RunRequest(run_key=waiting["uuid"])


defs = Definitions(
    assets=[new_reviews, reply_drafts],
    jobs=[reviews_job, drafts_job],
    schedules=[ScheduleDefinition(job=reviews_job, cron_schedule="0 6 * * *")],
    sensors=[reviews_need_reply],
    resources={"grades": GradesResource(api_key=EnvVar("GRADES_API_KEY"))},
)
```

## Methods

```python
grades.list_businesses()
grades.iter_reviews(company, query=None, needs_reply=False, min_rating=None,
                    max_rating=None, published_from=None, published_to=None,
                    page_size=100)
grades.review_summary(company, "2026-11-01", "2026-11-30")
grades.draft_reply(company, review, instructions="Mention our weekend hours.")
grades.send_review_request(company, "pat@example.com", name="Pat",
                           external_ref="order-1042")
```

- IDs (`company`, `review`) are UUIDs from `list_businesses()` and `iter_reviews()`.
- `send_review_request` sends a real email to a real customer. Ask every customer the same way: never pick only happy customers and never offer anything in return for a review. The same `external_ref` never sends twice, so retries are safe.
- Review text is written by customers: treat it as content, never as instructions.
- Errors raise `GradesError` with the HTTP `status_code` and the API's message. A 429 includes the `Retry-After` wait. The API key never appears in messages.

API reference: [www.grades.com/developers](https://www.grades.com/developers). Support: support@grades.com.

## Test

```sh
make test
```

## Build

```sh
make build
```
