import json
from unittest.mock import patch

import dagster as dg
import pytest

from dagster_primitive import PrimitiveResource, primitive_result

PROJECT = "prj_" + "1" * 32
VERSION = "ver_" + "2" * 32
RUN = "run_" + "3" * 32
KEY = "inventory/revision-42"
ME = {"projectId": PROJECT, "scopes": ["read", "run"]}
JOBS = {"items": [{"name": "inventory", "activeVersionId": VERSION}]}
RECEIPT = {"id": RUN, "versionId": VERSION, "job": "inventory", "status": "queued"}


def client(*, allow_submission: bool = False):
    return PrimitiveResource(
        api_key="fixture",
        project_id=PROJECT,
        job_name="inventory",
        version_id=VERSION,
        allow_submission=allow_submission,
    )


class Response:
    def __init__(self, data, status=200):
        self.status = status
        self.raw = json.dumps(data).encode()

    def read(self, limit):
        return self.raw[:limit]

    def getheader(self, name, default=None):
        return str(len(self.raw)) if name == "Content-Length" else "application/json"


@pytest.fixture
def http():
    with patch("dagster_primitive.resources.http.client.HTTPSConnection") as connect:
        yield connect.return_value
        assert connect.return_value.close.call_count == connect.call_count
        for call in connect.call_args_list:
            assert call.args == ("primitivesystems.dev",)


def test_only_the_read_op_retries(http):
    http.getresponse.side_effect = [
        Response(ME),
        Response(JOBS),
        Response(RECEIPT, 202),
        Response(ME),
        Response({**RECEIPT, "status": "running"}),
        Response(ME),
        Response({**RECEIPT, "status": "succeeded", "output": {"stockouts": 49415}}),
    ]

    @dg.op
    def submit(primitive: PrimitiveResource) -> str:
        return primitive.submit_job({"stock": 300}, idempotency_key=KEY)

    @dg.job(resource_defs={"primitive": client(allow_submission=True)})
    def forecast():
        primitive_result(submit())

    result = forecast.execute_in_process()
    assert result.output_for_node("submit") == RUN
    assert result.output_for_node("primitive_result") == {"stockouts": 49415}
    requests = [call.args for call in http.request.call_args_list]
    assert [path for method, path, *_ in requests if method == "GET"].count(
        f"/v1/runs/{RUN}"
    ) == 2
    [post] = [call for call in requests if call[0] == "POST"]
    assert post[1] == "/v1/jobs/inventory/runs"
    assert json.loads(post[2]) == {"input": {"stock": 300}}
    assert post[3]["Idempotency-Key"] == KEY


def test_lost_reply_stops_before_automatic_replay(http):
    http.getresponse.side_effect = [
        Response(ME),
        Response(JOBS),
        TimeoutError("private"),
    ]
    resource = client(allow_submission=True)
    with pytest.raises(dg.Failure, match="Check Runs") as error:
        resource.submit_job({}, idempotency_key=KEY)
    assert error.value.allow_retries is False
    assert "private" not in str(error.value)
    assert http.request.call_count == 3


@pytest.mark.parametrize("code", [307, 429])
def test_does_not_follow_or_log_http_errors(http, code):
    http.getresponse.return_value = Response({"error": "private"}, code)
    with pytest.raises(dg.Failure, match=f"HTTP {code}") as error:
        client().get_run(RUN)
    assert "private" not in str(error.value)
    assert http.request.call_count == 1


def test_missing_authorization_or_invalid_submission_never_connects(http):
    resource = client()
    with pytest.raises(dg.Failure, match="Enable submissions"):
        resource.submit_job({}, idempotency_key=KEY)
    enabled = client(allow_submission=True)
    with pytest.raises(dg.Failure, match="256 KiB"):
        enabled.submit_job({"text": "é" * 131072}, idempotency_key=KEY)
    with pytest.raises(dg.Failure, match="stable"):
        enabled.submit_job({}, idempotency_key="")
    with pytest.raises(dg.Failure, match="JSON"):
        enabled.submit_job({"price": float("nan")}, idempotency_key=KEY)
    with pytest.raises(dg.Failure, match="JSON"):
        enabled.submit_job({"prices": {1: 15, "1": 16}}, idempotency_key=KEY)
    http.request.assert_not_called()


@pytest.mark.parametrize(
    "change",
    [
        {"job": "other"},
        {"id": "run_" + "4" * 32},
        {"versionId": "stale"},
        {"status": "succeeded"},
    ],
)
def test_does_not_publish_a_mismatched_or_incomplete_result(http, change):
    http.getresponse.side_effect = [Response(ME), Response({**RECEIPT, **change})]
    with pytest.raises(dg.Failure, match="receipt|output"):
        client().get_run(RUN)


@pytest.mark.parametrize(
    "identity,listing",
    [
        ({**ME, "projectId": "another"}, JOBS),
        ({**ME, "scopes": ["read"]}, JOBS),
        (ME, {"items": []}),
    ],
)
def test_checks_project_scope_and_active_version_before_spending(
    http, identity, listing
):
    http.getresponse.side_effect = [Response(identity), Response(listing)]
    with pytest.raises(dg.Failure, match="scopes|active version"):
        client(allow_submission=True).submit_job({}, idempotency_key=KEY)
    assert all(call.args[0] == "GET" for call in http.request.call_args_list)


def test_read_only_key_can_get_zero_without_exposing_private_metadata(http):
    http.getresponse.side_effect = [
        Response({**ME, "scopes": ["read"]}),
        Response({**RECEIPT, "status": "succeeded", "output": 0, "message": "private"}),
    ]
    run = client().get_run(RUN)
    assert run.output == 0 and "private" not in repr(run)
