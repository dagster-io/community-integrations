import json

import dagster as dg
import pytest

from dagster_contrib_gcp.gcs import METADATA_KEY, BucketEvent, bucket_sensor
from dagster_contrib_gcp.gcs.sensor import POLL_ENV
from dagster_contrib_gcp_tests.gcs_tests.conftest import blob, message

SUB = "projects/example-project/subscriptions/landing-files"
ENV = "DAGSTER_BUCKET_SENSOR_SUBSCRIPTION_LANDING_FILES"


@dg.op
def noop():
    pass


@dg.job
def ingest_file():
    noop()


def make_sensor(handler=None, **kwargs):
    calls = []

    def default(context, event):
        return dg.RunRequest(run_config={})

    @bucket_sensor(bucket="b", prefix="incoming/", job=ingest_file, **kwargs)
    def landing_files(context, event: BucketEvent):
        calls.append(event)
        return (handler or default)(context, event)

    return landing_files, calls


def evaluate(sensor, cursor=None):
    context = dg.build_sensor_context(cursor=cursor)
    return sensor(context), context


# --- Declaration ---


def test_records_spec_as_metadata():
    sensor, _ = make_sensor(
        event_types=["OBJECT_DELETE", "OBJECT_FINALIZE"],
        bucket_project="other-project",
        metadata={"owner": "data-team"},
    )
    assert isinstance(sensor, dg.SensorDefinition)
    assert sensor.name == "landing_files"
    assert sensor.metadata[METADATA_KEY].value == {
        "bucket": "b",
        "bucket_project": "other-project",
        "event_types": ["OBJECT_DELETE", "OBJECT_FINALIZE"],
        "object_name_prefix": "incoming/",
    }
    assert sensor.metadata["owner"].value == "data-team"


def test_default_status_is_dagsters_and_can_be_set():
    sensor, _ = make_sensor()
    assert sensor.default_status == dg.DefaultSensorStatus.STOPPED
    running, _ = make_sensor(default_status=dg.DefaultSensorStatus.RUNNING)
    assert running.default_status == dg.DefaultSensorStatus.RUNNING


def test_rejects_unknown_event_types():
    with pytest.raises(ValueError, match="unknown event_types"):
        bucket_sensor(bucket="b", job=ingest_file, event_types=["OBJECT_CREATED"])


def test_rejects_empty_event_types():
    with pytest.raises(ValueError, match="must not be empty"):
        bucket_sensor(bucket="b", job=ingest_file, event_types=[])


def test_rejects_metadata_under_its_own_key():
    with pytest.raises(ValueError, match=METADATA_KEY):
        bucket_sensor(bucket="b", job=ingest_file, metadata={METADATA_KEY: {}})


def test_missing_subscription_fails_loudly_naming_the_env_var(subscriber):
    sensor, _ = make_sensor()
    with pytest.raises(Exception, match=ENV):
        evaluate(sensor)
    assert subscriber.pulls == []


# --- Choosing the subscription ---


def test_explicit_subscription(subscriber):
    subscriber.messages = [message("a1", "incoming/x.csv")]
    sensor, _ = make_sensor(subscription=SUB)
    evaluate(sensor)
    assert subscriber.pulls[0]["subscription"] == SUB


def test_subscription_from_an_env_var_read_at_evaluation(monkeypatch, subscriber):
    sensor, _ = make_sensor(subscription=dg.EnvVar("LANDING_SUBSCRIPTION"))
    with pytest.raises(Exception, match="LANDING_SUBSCRIPTION"):
        evaluate(sensor)
    monkeypatch.setenv("LANDING_SUBSCRIPTION", SUB)
    evaluate(sensor)
    assert subscriber.pulls == [{"subscription": SUB, "max_messages": 100}]


def test_explicit_name_sets_the_default_env_var(monkeypatch, subscriber):
    monkeypatch.setenv("DAGSTER_BUCKET_SENSOR_SUBSCRIPTION_RAW_DROPS", SUB)
    sensor, _ = make_sensor(name="raw_drops")
    assert sensor.name == "raw_drops"
    evaluate(sensor)
    assert subscriber.pulls[0]["subscription"] == SUB


# --- Pub/Sub ---


def test_calls_once_per_event_fills_run_key_and_acks_after(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [
        message("a1", "incoming/x.csv", "7"),
        message("a2", "incoming/y.csv", "8"),
    ]
    sensor, calls = make_sensor()

    result, _ = evaluate(sensor)

    assert calls == [
        BucketEvent("b", "incoming/x.csv", "7", "OBJECT_FINALIZE"),
        BucketEvent("b", "incoming/y.csv", "8", "OBJECT_FINALIZE"),
    ]
    assert [r.run_key for r in result] == ["incoming/x.csv#7", "incoming/y.csv#8"]
    assert subscriber.pulls == [{"subscription": SUB, "max_messages": 100}]
    assert subscriber.acked == ["a1", "a2"]
    assert subscriber.returned == []
    assert subscriber.closed


def test_redelivered_event_gets_the_same_run_key(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    sensor, _ = make_sensor()
    subscriber.messages = [message("a1", "incoming/x.csv", "7")]
    first, _ = evaluate(sensor)
    subscriber.messages = [message("a9", "incoming/x.csv", "7")]
    second, _ = evaluate(sensor)
    assert first[0].run_key == second[0].run_key


def test_keeps_an_explicit_run_key(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [message("a1", "incoming/x.csv")]
    sensor, _ = make_sensor(lambda c, e: dg.RunRequest(run_key="mine"))
    result, _ = evaluate(sensor)
    assert [r.run_key for r in result] == ["mine"]


def test_generator_functions_and_skips(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [
        message("a1", "incoming/x.csv"),
        message("a2", "incoming/skip.tmp"),
    ]

    def handler(context, event):
        if event.name.endswith(".tmp"):
            yield dg.SkipReason("temporary file")
            return
        yield dg.RunRequest(run_config={})
        yield dg.RunRequest(run_key="second")

    sensor, _ = make_sensor(handler)
    result, _ = evaluate(sensor)
    assert [r.run_key for r in result] == ["incoming/x.csv#1", "second"]
    assert subscriber.acked == ["a1", "a2"]


def test_all_skipped_returns_the_skip_and_still_acks(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [message("a1", "incoming/x.tmp")]
    sensor, _ = make_sensor(lambda c, e: dg.SkipReason("temporary file"))
    result, _ = evaluate(sensor)
    assert isinstance(result, dg.SkipReason)
    assert result.skip_message == "temporary file"
    assert subscriber.acked == ["a1"]


def test_wrong_return_type_fails_the_tick(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [message("a1", "incoming/x.csv")]
    sensor, _ = make_sensor(lambda c, e: "not a run request")
    with pytest.raises(Exception, match="must return or yield"):
        evaluate(sensor)
    assert subscriber.acked == []
    assert subscriber.returned == ["a1"]


def test_failed_evaluation_acks_nothing_and_returns_the_batch(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [
        message("a1", "incoming/x.csv"),
        message("a2", "incoming/y.csv"),
    ]

    def handler(context, event):
        if event.name.endswith("y.csv"):
            raise RuntimeError("boom")
        return dg.RunRequest()

    sensor, _ = make_sensor(handler)
    with pytest.raises(Exception, match="boom"):
        evaluate(sensor)
    assert subscriber.acked == []
    assert subscriber.returned == ["a1", "a2"]
    assert subscriber.closed


def test_empty_pull_skips_without_acking(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    sensor, calls = make_sensor()
    result, _ = evaluate(sensor)
    assert isinstance(result, dg.SkipReason)
    assert calls == []
    assert subscriber.acked == []


def test_pull_deadline_is_an_empty_tick(monkeypatch, subscriber):
    from google.api_core.exceptions import DeadlineExceeded

    monkeypatch.setenv(ENV, SUB)
    subscriber.pull_error = DeadlineExceeded("no messages")
    sensor, _ = make_sensor()
    result, _ = evaluate(sensor)
    assert isinstance(result, dg.SkipReason)


def test_other_pull_errors_fail_the_tick(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.pull_error = PermissionError("403")
    sensor, _ = make_sensor()
    with pytest.raises(Exception, match="403"):
        evaluate(sensor)
    assert subscriber.closed


def test_non_object_and_unhandled_types_are_acked_and_dropped(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [
        message("a1", None),
        message("a2", "incoming/x.csv", event_type="OBJECT_DELETE"),
        message("a3", "incoming/y.csv"),
    ]
    sensor, calls = make_sensor()
    result, _ = evaluate(sensor)
    assert [e.name for e in calls] == ["incoming/y.csv"]
    assert len(result) == 1
    assert subscriber.acked == ["a1", "a2", "a3"]


def test_non_finalize_run_keys_carry_the_event_type(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [
        message("a1", "incoming/x.csv", "3"),
        message("a2", "incoming/x.csv", "3", event_type="OBJECT_DELETE"),
    ]
    sensor, _ = make_sensor(event_types=["OBJECT_FINALIZE", "OBJECT_DELETE"])
    result, _ = evaluate(sensor)
    assert [r.run_key for r in result] == [
        "incoming/x.csv#3",
        "incoming/x.csv#3:OBJECT_DELETE",
    ]


def test_batch_size_is_bounded(monkeypatch, subscriber):
    monkeypatch.setenv(ENV, SUB)
    subscriber.messages = [message(f"a{i}", f"incoming/{i}") for i in range(5)]
    sensor, calls = make_sensor(max_messages=2)
    evaluate(sensor)
    assert subscriber.pulls[0]["max_messages"] == 2
    assert len(calls) == 2


def test_works_in_definitions(monkeypatch, subscriber):
    sensor, _ = make_sensor()
    defs = dg.Definitions(jobs=[ingest_file], sensors=[sensor])
    dg.Definitions.validate_loadable(defs)
    assert list(defs.sensors or []) == [sensor]


# --- Polling fallback ---


def test_polling_lists_the_bucket_and_keeps_a_cursor(monkeypatch, storage, subscriber):
    monkeypatch.setenv(POLL_ENV, "1")
    storage.blobs = [
        blob("incoming/a.csv", 1, 0),
        blob("incoming/b.csv", 1, 1),
        blob("other/c.csv", 1, 2),
    ]
    sensor, _ = make_sensor()

    result, context = evaluate(sensor)
    assert [r.run_key for r in result] == ["incoming/a.csv#1", "incoming/b.csv#1"]
    assert storage.calls == [("b", "incoming/")]
    assert subscriber.pulls == []
    cursor = context.cursor
    assert json.loads(cursor)["seen"] == ["incoming/b.csv#1"]

    # Nothing new: nothing yielded.
    result, context = evaluate(sensor, cursor)
    assert isinstance(result, dg.SkipReason)

    # A new object, and a rewrite of an old one (new generation), are seen.
    storage.blobs += [blob("incoming/d.csv", 1, 1), blob("incoming/a.csv", 2, 3)]
    result, context = evaluate(sensor, cursor)
    assert [r.run_key for r in result] == ["incoming/d.csv#1", "incoming/a.csv#2"]


def test_polling_failure_does_not_advance_the_cursor(monkeypatch, storage):
    monkeypatch.setenv(POLL_ENV, "1")
    storage.blobs = [blob("incoming/a.csv", 1, 0)]

    def handler(context, event):
        raise RuntimeError("boom")

    sensor, _ = make_sensor(handler)
    context = dg.build_sensor_context(cursor=None)
    with pytest.raises(Exception, match="boom"):
        sensor(context)
    assert context.cursor is None


def test_polling_only_serves_new_objects(monkeypatch, storage):
    monkeypatch.setenv(POLL_ENV, "1")
    sensor, _ = make_sensor(event_types=["OBJECT_DELETE"])
    result, _ = evaluate(sensor)
    assert isinstance(result, dg.SkipReason)
    assert storage.calls == []
