from __future__ import annotations

from datetime import date
from typing import Any
from unittest import mock

import pytest
import requests
from dagster import (
    EnvVar,
    RunRequest,
    asset,
    build_sensor_context,
    materialize,
    sensor,
)

from dagster_grades import GradesError, GradesResource, __version__

COMPANY = "4b2551e3-0000-4000-8000-000000000001"
REVIEW = "4b2551e3-0000-4000-8000-000000000002"


class FakeResponse:
    def __init__(
        self,
        payload: Any,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
    ) -> None:
        self._payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self) -> Any:
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


def fake_session(*responses: FakeResponse) -> mock.MagicMock:
    session = mock.MagicMock(spec=requests.Session)
    session.request.side_effect = list(responses)
    return session


def make_resource(session: mock.MagicMock, **kwargs: Any) -> GradesResource:
    resource = GradesResource(api_key="test-key", **kwargs)
    resource._session = session
    return resource


def test_list_businesses_sends_auth_headers() -> None:
    session = fake_session(FakeResponse({"data": [{"uuid": COMPANY, "name": "Acme"}]}))
    resource = make_resource(session)

    assert resource.list_businesses() == [{"uuid": COMPANY, "name": "Acme"}]

    args, kwargs = session.request.call_args
    assert args == ("GET", "https://app.grades.com/api/v1/companies")
    assert kwargs["headers"]["Authorization"] == "Bearer test-key"
    assert kwargs["headers"]["Accept"] == "application/json"
    assert kwargs["headers"]["User-Agent"] == f"dagster-grades/{__version__}"
    assert kwargs["allow_redirects"] is False


def test_iter_reviews_follows_cursor() -> None:
    session = fake_session(
        FakeResponse(
            {"data": [{"uuid": "a"}, {"uuid": "b"}], "meta": {"next_cursor": "c2"}}
        ),
        FakeResponse({"data": [{"uuid": "c"}], "meta": {"next_cursor": None}}),
    )
    resource = make_resource(session)

    reviews = list(
        resource.iter_reviews(
            COMPANY,
            needs_reply=True,
            min_rating=1,
            published_from=date(2026, 12, 1),
            page_size=2,
        )
    )

    assert [r["uuid"] for r in reviews] == ["a", "b", "c"]
    first, second = session.request.call_args_list
    assert first.args[1].endswith(f"/companies/{COMPANY}/reviews")
    assert first.kwargs["params"] == {
        "limit": 2,
        "needs_reply": "true",
        "min_rating": 1,
        "published_from": "2026-12-01",
    }
    assert second.kwargs["params"]["cursor"] == "c2"


def test_iter_reviews_stops_on_repeated_cursor() -> None:
    session = fake_session(
        FakeResponse({"data": [{"uuid": "a"}], "meta": {"next_cursor": "x"}}),
        FakeResponse({"data": [{"uuid": "b"}], "meta": {"next_cursor": "x"}}),
    )
    assert len(list(make_resource(session).iter_reviews(COMPANY))) == 2


def test_review_summary() -> None:
    stats = {"total": 12, "average_rating": 4.6, "unanswered": 3}
    session = fake_session(FakeResponse({"data": stats}))

    assert (
        make_resource(session).review_summary(COMPANY, "2026-11-01", date(2026, 11, 30))
        == stats
    )
    assert session.request.call_args.kwargs["params"] == {
        "from": "2026-11-01",
        "to": "2026-11-30",
    }


def test_review_summary_rejects_reversed_dates() -> None:
    with pytest.raises(GradesError, match="on or before"):
        make_resource(fake_session()).review_summary(
            COMPANY, "2026-12-02", "2026-12-01"
        )


def test_draft_reply_posts_instructions() -> None:
    session = fake_session(
        FakeResponse(
            {
                "data": {
                    "draft": "Thank you!",
                    "needs_review": False,
                    "remaining_this_month": 9,
                }
            }
        )
    )

    result = make_resource(session).draft_reply(
        COMPANY, REVIEW, instructions="Mention the team."
    )

    assert result["draft"] == "Thank you!"
    args, kwargs = session.request.call_args
    assert args[0] == "POST"
    assert args[1].endswith(f"/companies/{COMPANY}/reviews/{REVIEW}/reply-draft")
    assert kwargs["json"] == {"instructions": "Mention the team."}


def test_send_review_request_body_and_existing_flag() -> None:
    session = fake_session(
        FakeResponse(
            {
                "data": {"id": 7, "status": "queued", "held_message": None},
                "meta": {"existing": True},
            }
        )
    )

    result = make_resource(session).send_review_request(
        COMPANY, "pat@example.com", name="Pat", external_ref="order-1", delay_minutes=60
    )

    assert result == {
        "id": 7,
        "status": "queued",
        "held_message": None,
        "existing": True,
    }
    assert session.request.call_args.kwargs["json"] == {
        "contact": {"email": "pat@example.com", "name": "Pat"},
        "channels": ["email"],
        "external_ref": "order-1",
        "delay_minutes": 60,
    }


def test_rejects_non_uuid_ids() -> None:
    session = fake_session()
    with pytest.raises(GradesError, match="UUID"):
        list(make_resource(session).iter_reviews("../companies"))
    session.request.assert_not_called()


def test_error_detail_and_retry_after() -> None:
    session = fake_session(
        FakeResponse(
            {"detail": "Slow down."}, status_code=429, headers={"Retry-After": "30"}
        )
    )
    with pytest.raises(GradesError) as err:
        make_resource(session).list_businesses()
    assert err.value.status_code == 429
    assert "Slow down. Try again in 30 seconds." in str(err.value)
    assert "test-key" not in str(err.value)


def test_non_json_success_raises() -> None:
    session = fake_session(FakeResponse(ValueError("no json")))
    with pytest.raises(GradesError, match="not JSON"):
        make_resource(session).list_businesses()


def test_network_error_raises() -> None:
    session = mock.MagicMock(spec=requests.Session)
    session.request.side_effect = requests.ConnectionError("boom")
    with pytest.raises(GradesError, match="Could not reach"):
        make_resource(session).list_businesses()


def test_blank_key_raises_before_request() -> None:
    session = fake_session()
    resource = GradesResource(api_key=" ")
    resource._session = session
    with pytest.raises(GradesError, match="my.grades.com/connect"):
        resource.list_businesses()
    session.request.assert_not_called()


def test_resource_in_asset_and_sensor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GRADES_API_KEY", "env-key")
    calls: list[tuple[Any, ...]] = []

    def fake_request(
        self: requests.Session, method: str, url: str, **kwargs: Any
    ) -> FakeResponse:
        calls.append((method, url, kwargs["headers"]["Authorization"]))
        return FakeResponse({"data": [{"uuid": REVIEW, "rating": 2}], "meta": {}})

    monkeypatch.setattr(requests.Session, "request", fake_request)

    @asset
    def new_reviews(grades: GradesResource) -> list[dict[str, Any]]:
        return list(grades.iter_reviews(COMPANY))

    result = materialize(
        [new_reviews],
        resources={"grades": GradesResource(api_key=EnvVar("GRADES_API_KEY"))},
    )
    assert result.success
    assert result.output_for_node("new_reviews") == [{"uuid": REVIEW, "rating": 2}]
    assert calls[0][2] == "Bearer env-key"

    @sensor(asset_selection=[new_reviews])
    def reviews_need_reply(grades: GradesResource):
        waiting = list(grades.iter_reviews(COMPANY, needs_reply=True, page_size=10))
        if waiting:
            yield RunRequest(run_key=waiting[0]["uuid"])

    with build_sensor_context(
        resources={"grades": GradesResource(api_key=EnvVar("GRADES_API_KEY"))}
    ) as context:
        run_requests = list(reviews_need_reply(context) or [])
    assert [r.run_key for r in run_requests] == [REVIEW]
