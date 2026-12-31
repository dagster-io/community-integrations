import pytest
import requests_mock as rm_module
from dagster import Failure, build_op_context

from dagster_automatio import (
    AutomatioResource,
    automatio_run_task,
    automatio_web_search,
)
from dagster_automatio.ops import AgentTaskConfig, WebSearchConfig

BASE = "https://automatio.ai/api/v1/"


def resource() -> AutomatioResource:
    return AutomatioResource(api_key="aut_test_FAKE", poll_interval=0.0)


def test_web_search(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(
        BASE + "tools/web_search",
        json={"success": True, "data": {"results": [{"title": "t"}]}},
    )
    out = resource().web_search("estonia holidays", country="ee")
    assert out["success"] is True
    assert requests_mock.last_request is not None
    assert requests_mock.last_request.json() == {
        "query": "estonia holidays",
        "country": "ee",
    }
    assert requests_mock.last_request.headers["Authorization"] == "Bearer aut_test_FAKE"


def test_read_url(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(
        BASE + "tools/web_read_url", json={"success": True, "data": {"text": "hi"}}
    )
    assert resource().read_url("https://example.com")["data"]["text"] == "hi"


def test_screenshot_sends_full_page_flag(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(
        BASE + "tools/web_screenshot", json={"success": True, "data": {}}
    )
    resource().screenshot("https://example.com", full_page=True)
    assert requests_mock.last_request is not None
    assert requests_mock.last_request.json()["fullPage"] is True


def test_run_task_polls_until_completed(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(BASE + "agent", json={"jobId": "job-1", "status": "running"})
    requests_mock.get(
        BASE + "agent/job-1",
        [
            {"json": {"jobId": "job-1", "status": "running"}},
            {"json": {"jobId": "job-1", "status": "completed", "result": "done"}},
        ],
    )
    out = resource().run_task("say pong", idempotency_key="k1")
    assert out["status"] == "completed"
    assert out["result"] == "done"


def test_run_task_raises_on_failed_status(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(BASE + "agent", json={"jobId": "job-2", "status": "running"})
    requests_mock.get(
        BASE + "agent/job-2",
        json={"jobId": "job-2", "status": "failed", "error": "the site blocked it"},
    )
    with pytest.raises(Failure, match="the site blocked it"):
        resource().run_task("do a thing", idempotency_key="k2")


def test_run_task_returns_failed_state_when_opted_out(
    requests_mock: rm_module.Mocker,
) -> None:
    requests_mock.post(BASE + "agent", json={"jobId": "job-3", "status": "running"})
    requests_mock.get(BASE + "agent/job-3", json={"jobId": "job-3", "status": "failed"})
    res = AutomatioResource(
        api_key="aut_test_FAKE", poll_interval=0.0, raise_on_failure=False
    )
    assert res.run_task("do a thing", idempotency_key="k3")["status"] == "failed"


def test_error_response_raises_failure(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(
        BASE + "tools/web_read_url", status_code=401, json={"error": "bad key"}
    )
    with pytest.raises(Failure):
        resource().read_url("https://example.com")


def test_op_uses_resource(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(BASE + "tools/web_search", json={"success": True, "data": {}})
    context = build_op_context()
    out = automatio_web_search(context, WebSearchConfig(query="hello"), resource())
    assert out["success"] is True


def test_run_task_op(requests_mock: rm_module.Mocker) -> None:
    requests_mock.post(BASE + "agent", json={"jobId": "j", "status": "completed"})
    requests_mock.get(BASE + "agent/j", json={"jobId": "j", "status": "completed"})
    context = build_op_context()
    out = automatio_run_task(
        context, AgentTaskConfig(goal="g", idempotency_key="k"), resource()
    )
    assert out["jobId"] == "j"
