# dagster-primitive

Submit an existing JavaScript or TypeScript calculation from Dagster. The submission
op returns a run ID. If the calculation is still running, Dagster retries only
the read op. You can also supply a saved run ID and skip submission entirely.

## Try it locally

Use Python 3.11 or newer with [Dagster](https://docs.dagster.io/) 1.13.31 or newer. From this
directory, install the package in your Dagster environment with
`python -m pip install .`. To run the tests in an isolated development environment, use
`uv run pytest`. The tests use synthetic HTTP responses. The first test waits
ten seconds for Dagster to retry a read.

## Connect a job

Choose a [Primitive](https://primitivesystems.dev/docs) project with an already
deployed job. Review the active version, timeout, retry settings and budget.
A submission can spend project credit. Keep the project key in your deployment's
secret store. Reading runs requires `read` scope. Submission also requires `run`
scope and explicit `allow_submission=True`.

This example assumes a deployed job named `inventory`. Save the input and a
stable, non-sensitive request key for each revision before you execute the job.

```python
import dagster as dg
from dagster_primitive import PrimitiveResource, primitive_result

inventory = PrimitiveResource(
    api_key=dg.EnvVar("PRIMITIVE_API_KEY"),
    project_id=dg.EnvVar("PRIMITIVE_PROJECT_ID"),
    job_name="inventory",
    version_id=dg.EnvVar("PRIMITIVE_VERSION_ID"),
    allow_submission=True,
)


@dg.op
def submit_forecast(primitive: PrimitiveResource) -> str:
    return primitive.submit_job(
        {"stock": 300, "seed": 41, "trials": 100000},
        idempotency_key="inventory/revision-42",
    )


@dg.job(resource_defs={"primitive": inventory})
def forecast():
    primitive_result(submit_forecast())
```

Use a non-sensitive JSON object up to 256 KiB with string keys. Send large
identifiers as strings to preserve every digit in JavaScript. The remote
calculation runs without outbound network access. Keep credentials out of its
input. Set up a durable Dagster IO manager if you need to retain the ID for
re-execution. Treat the result as data visible to your Dagster deployment.

## Recover a result

- **You have the ID.** Pass it as `run_id` to `primitive_result` or call
  `primitive.get_run(run_id)` once from an op. Use a credential with `read`
  scope and leave `allow_submission` off. Check authorization for the saved
  revision before publishing any result.
- **The job is pending.** The read op retries at ten-second intervals up to
  twelve times. For longer work, schedule a later read with the saved ID.
  Only `succeeded` returns output. Failed, cancelled and timed-out runs stop
  the op. The integration accepts JSON responses up to 2 MiB.
- **The submission reply was lost.** Check the project's runs before retrying.
  A retry with the original input and key can start work if the first request
  never arrived. Avoid whole-job retries when you only need the result.

The resource checks the project and active version before submission and the
returned version before using a receipt. A concurrent deployment can still
cause a charge for another version. Coordinate job updates with submissions.
