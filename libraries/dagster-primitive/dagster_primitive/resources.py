import http.client
import json
import re
from dataclasses import dataclass
from typing import Any

import dagster as dg

_PENDING = {"queued", "starting", "running", "retry_wait", "cancel_requested"}
_TERMINAL = {"succeeded", "failed", "cancelled", "timed_out"}


def _check(condition: bool, message: str) -> None:
    if not condition:
        raise dg.Failure(message, allow_retries=False)


@dataclass(frozen=True)
class PrimitiveRun:
    """A checked receipt. Output is available only for a successful read."""

    id: str
    status: str
    output: Any = None


class PrimitiveResource(dg.ConfigurableResource):
    """Access one reviewed Primitive job. Use EnvVar for the project key."""

    api_key: str
    project_id: str
    job_name: str
    version_id: str
    allow_submission: bool = False

    def _request(
        self, path: str, *, body: bytes | None = None, key: str | None = None
    ) -> dict[str, Any]:
        # A fixed origin and no redirect handling keep credentials on the server.
        conn = http.client.HTTPSConnection("primitivesystems.dev", timeout=8)
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/json",
        }
        if key is not None:
            headers.update({"Idempotency-Key": key, "Content-Type": "application/json"})
        hint = " Check Runs before resubmitting the same input and key." if key else ""
        try:
            conn.request("POST" if key else "GET", "/v1" + path, body, headers)
            response = conn.getresponse()
            _check(
                response.status == (202 if key else 200),
                f"Primitive returned HTTP {response.status}.{hint}",
            )
            kind = response.getheader("Content-Type", "") or ""
            _check(
                kind.split(";")[0].strip().lower() == "application/json",
                f"Expected JSON from Primitive.{hint}",
            )
            limit = 2 * 1024 * 1024
            raw = response.read(limit + 1)
            size = response.getheader("Content-Length")
            _check(
                len(raw) <= limit and (size is None or size == str(len(raw))),
                f"Incomplete or oversized Primitive response.{hint}",
            )
            payload = json.loads(raw)
            _check(isinstance(payload, dict), f"Invalid Primitive response.{hint}")
            return payload
        except (OSError, http.client.HTTPException, ValueError, RecursionError):
            # HTTP errors may contain private server data.
            raise dg.Failure(
                f"Primitive request failed.{hint}", allow_retries=False
            ) from None
        finally:
            conn.close()

    def _authorize(self, submitting: bool) -> None:
        _check(
            bool(self.api_key.strip())
            and bool(re.fullmatch(r"prj_[0-9a-f]{32}", self.project_id))
            and bool(re.fullmatch(r"ver_[0-9a-f]{32}", self.version_id))
            and bool(re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", self.job_name)),
            "Check the Primitive project, key, job name and reviewed version.",
        )
        identity = self._request("/me")
        scopes = identity.get("scopes")
        _check(
            identity.get("projectId") == self.project_id
            and isinstance(scopes, list)
            and "read" in scopes
            and (not submitting or "run" in scopes),
            "Check the Primitive project and key scopes.",
        )

    def _receipt(
        self, data: dict[str, Any], expected_id: str | None = None
    ) -> PrimitiveRun:
        run_id, status = data.get("id"), data.get("status")
        if not (
            isinstance(run_id, str)
            and bool(re.fullmatch(r"run_[0-9a-f]{32}", run_id))
            and (expected_id is None or run_id == expected_id)
            and data.get("job") == self.job_name
            and data.get("versionId") == self.version_id
            and isinstance(status, str)
            and status in _PENDING | _TERMINAL
        ):
            raise dg.Failure(
                "Unexpected Primitive receipt. Check Runs before continuing.",
                allow_retries=False,
            )
        if expected_id and status == "succeeded":
            _check("output" in data, "Missing Primitive output.")
            return PrimitiveRun(run_id, status, data["output"])
        return PrimitiveRun(run_id, status)

    def submit_job(self, payload: dict[str, Any], *, idempotency_key: str) -> str:
        """Start a job using the stable key saved with this input revision."""
        _check(
            self.allow_submission,
            "Enable submissions only after reviewing the project budget.",
        )
        _check(
            bool(re.fullmatch(r"[a-zA-Z0-9_.:/-]{1,128}", idempotency_key)),
            "Provide a stable request key.",
        )
        try:
            encoded = json.dumps(
                payload, allow_nan=False, ensure_ascii=False, separators=(",", ":")
            ).encode()
            # Python can silently turn non-string keys into duplicate JSON names.
            unchanged = json.loads(encoded) == payload
        except (TypeError, ValueError, RecursionError):
            raise dg.Failure("Expected JSON input.", allow_retries=False) from None
        _check(
            isinstance(payload, dict) and unchanged and len(encoded) <= 256 * 1024,
            "Use a non-sensitive JSON object up to 256 KiB.",
        )
        self._authorize(submitting=True)
        jobs = self._request("/jobs").get("items")
        _check(
            isinstance(jobs, list)
            and any(
                isinstance(job, dict)
                and job.get("name") == self.job_name
                and job.get("activeVersionId") == self.version_id
                for job in jobs
            ),
            "Check the active version before submitting.",
        )
        data = self._request(
            f"/jobs/{self.job_name}/runs",
            body=b'{"input":' + encoded + b"}",
            key=idempotency_key,
        )
        return self._receipt(data).id

    def get_run(self, run_id: str) -> PrimitiveRun:
        """Read one previously saved receipt. Never submits work."""
        _check(
            bool(re.fullmatch(r"run_[0-9a-f]{32}", run_id)), "Expected a saved run ID."
        )
        self._authorize(submitting=False)
        return self._receipt(self._request(f"/runs/{run_id}"), run_id)


@dg.op
def primitive_result(primitive: PrimitiveResource, run_id: str) -> Any:
    """Retry only this read op while the previously submitted job is pending."""
    run = primitive.get_run(run_id)
    if run.status in _PENDING:
        raise dg.RetryRequested(max_retries=12, seconds_to_wait=10)
    _check(run.status == "succeeded", f"Primitive run ended with status {run.status}.")
    return run.output
