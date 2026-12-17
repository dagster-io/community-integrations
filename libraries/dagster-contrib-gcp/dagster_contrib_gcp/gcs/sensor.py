"""A Dagster sensor fed by a Cloud Storage bucket's Pub/Sub notifications.

``bucket_sensor`` builds an ordinary Dagster sensor that pulls a bounded batch
from a Pub/Sub pull subscription attached to a bucket's notification
configuration, and calls the decorated function once per object event. The
Google clients are imported only when a sensor is evaluated.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import timezone
from typing import Any

import dagster as dg

METADATA_KEY = "dagster_contrib_gcp/bucket_sensor"
SUBSCRIPTION_ENV_PREFIX = "DAGSTER_BUCKET_SENSOR_SUBSCRIPTION_"
POLL_ENV = "DAGSTER_BUCKET_SENSOR_POLL"

EVENT_TYPES = (
    "OBJECT_FINALIZE",
    "OBJECT_METADATA_UPDATE",
    "OBJECT_DELETE",
    "OBJECT_ARCHIVE",
)
DEFAULT_EVENT_TYPES = ("OBJECT_FINALIZE",)


@dataclass(frozen=True)
class BucketEvent:
    """One object change, as announced by the bucket's notification."""

    bucket: str
    name: str
    generation: str
    event_type: str


def subscription_env_var(sensor_name: str) -> str:
    """The environment variable a sensor reads its subscription from by default."""
    return SUBSCRIPTION_ENV_PREFIX + sensor_name.upper()


def default_run_key(event: BucketEvent) -> str:
    """A run key from the object's name and generation.

    A redelivered event maps to the same key, so Dagster launches no second
    run. Events other than OBJECT_FINALIZE carry their type so that, for
    example, deleting an object does not collide with its creation.
    """
    key = f"{event.name}#{event.generation}"
    if event.event_type != "OBJECT_FINALIZE":
        key += f":{event.event_type}"
    return key


# Client factories: tests replace these with fakes.
def _pubsub_client():
    from google.cloud import pubsub_v1

    return pubsub_v1.SubscriberClient()


def _storage_client():
    from google.cloud import storage

    return storage.Client()


def _is_deadline_exceeded(exc: BaseException) -> bool:
    from google.api_core import exceptions

    return isinstance(exc, exceptions.DeadlineExceeded)


def _results(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, (dg.RunRequest, dg.SkipReason)):
        return [value]
    if isinstance(value, Iterable) and not isinstance(value, (str, bytes, dict)):
        return [item for item in value if item is not None]
    raise TypeError(
        "a bucket sensor function must return or yield RunRequest, SkipReason or"
        f" None; got {type(value).__name__}"
    )


def _handle(
    fn: Callable[..., Any], context: dg.SensorEvaluationContext, event: BucketEvent
) -> tuple[list[dg.RunRequest], list[dg.SkipReason]]:
    run_requests: list[dg.RunRequest] = []
    skips: list[dg.SkipReason] = []
    for item in _results(fn(context, event)):
        if isinstance(item, dg.RunRequest):
            if item.run_key is None:
                item = item._replace(run_key=default_run_key(event))
            run_requests.append(item)
        elif isinstance(item, dg.SkipReason):
            skips.append(item)
        else:
            raise TypeError(
                "a bucket sensor function must return or yield RunRequest,"
                f" SkipReason or None; got {type(item).__name__}"
            )
    return run_requests, skips


def _outcome(
    run_requests: list[dg.RunRequest], skips: list[dg.SkipReason], default: str
) -> list[dg.RunRequest] | dg.SkipReason:
    if run_requests:
        return run_requests
    return skips[0] if skips else dg.SkipReason(default)


def _event_from_attributes(attributes: Mapping[str, str]) -> BucketEvent | None:
    name = attributes.get("objectId")
    if not name:
        return None
    return BucketEvent(
        bucket=attributes.get("bucketId", ""),
        name=name,
        generation=str(attributes.get("objectGeneration", "")),
        event_type=attributes.get("eventType", ""),
    )


def bucket_sensor(
    *,
    bucket: str,
    job: Any = None,
    prefix: str | None = None,
    event_types: Iterable[str] | None = None,
    subscription: str | None = None,
    bucket_project: str | None = None,
    name: str | None = None,
    max_messages: int = 100,
    pull_timeout_seconds: float = 10.0,
    metadata: Mapping[str, Any] | None = None,
    **sensor_kwargs: Any,
) -> Callable[[Callable[..., Any]], dg.SensorDefinition]:
    """Declare a sensor fed by a Cloud Storage bucket's Pub/Sub notifications.

    The decorated function takes ``(context, event)``, where ``event`` is a
    :class:`BucketEvent`, and returns or yields ``RunRequest``, ``SkipReason``
    or ``None`` for that one event. A ``RunRequest`` without a ``run_key`` gets
    one from the object's name and generation, so a redelivered event does not
    launch a second run.

    Each tick pulls up to ``max_messages`` messages from the subscription and
    acknowledges them only after the whole batch has been handled without
    error. On error the batch is handed back at once (ack deadline 0) and the
    tick fails, so the events are redelivered. Messages that are not object
    events, or whose event type this sensor does not handle, are acknowledged
    and dropped.

    Args:
        bucket: The bucket's name.
        job: The job to target, as for ``dagster.sensor``.
        prefix: Only objects whose names start with this. Pub/Sub delivers what
            the bucket's notification configuration sends; set the same prefix
            there. The prefix is applied when polling and recorded in metadata.
        event_types: Which of ``OBJECT_FINALIZE``, ``OBJECT_METADATA_UPDATE``,
            ``OBJECT_DELETE`` and ``OBJECT_ARCHIVE`` to handle. Defaults to
            ``OBJECT_FINALIZE`` (new and rewritten objects).
        subscription: The pull subscription's full path,
            ``projects/<project>/subscriptions/<name>``, or a
            ``dagster.EnvVar`` read when the sensor is evaluated. Defaults to
            the environment variable
            ``DAGSTER_BUCKET_SENSOR_SUBSCRIPTION_<UPPERCASED_SENSOR_NAME>``.
        bucket_project: The bucket's project, when it is not the deployment's.
            Only recorded in metadata, for tooling that creates the
            notification.
        name: The sensor's name. Defaults to the function's name.
        max_messages: The most messages pulled in one tick.
        pull_timeout_seconds: How long one pull may wait.
        metadata: Extra sensor metadata. The sensor also records its bucket,
            prefix, event types and bucket project under ``METADATA_KEY``.
        **sensor_kwargs: Passed to ``dagster.sensor``: ``jobs``,
            ``asset_selection``, ``minimum_interval_seconds``,
            ``default_status``, ``description`` and so on.

    With ``DAGSTER_BUCKET_SENSOR_POLL=1`` set in the environment, the sensor
    lists the bucket under ``prefix`` instead and keeps a cursor of the newest
    update time it has seen. That is meant for local development without
    Pub/Sub; it sees only new and rewritten objects, never deletions.
    """
    types = tuple(event_types) if event_types is not None else DEFAULT_EVENT_TYPES
    if not types:
        raise ValueError("event_types must not be empty")
    unknown = sorted(set(types) - set(EVENT_TYPES))
    if unknown:
        raise ValueError(
            f"unknown event_types {unknown}; expected some of {list(EVENT_TYPES)}"
        )
    if metadata is not None and METADATA_KEY in metadata:
        raise ValueError(f"bucket_sensor sets the {METADATA_KEY!r} metadata itself")

    spec = {
        "bucket": bucket,
        "bucket_project": bucket_project,
        "event_types": sorted(set(types)),
        "object_name_prefix": prefix,
    }

    def decorator(fn: Callable[..., Any]) -> dg.SensorDefinition:
        sensor_name = name or fn.__name__

        def resolve_subscription() -> tuple[str | None, str]:
            if isinstance(subscription, dg.EnvVar):
                return subscription.get_value(), subscription.env_var_name
            if subscription is not None:
                return subscription, "subscription"
            env_var = subscription_env_var(sensor_name)
            return os.environ.get(env_var), env_var

        def evaluate_pubsub(context: dg.SensorEvaluationContext, path: str):
            client = _pubsub_client()
            try:
                try:
                    response = client.pull(
                        request={"subscription": path, "max_messages": max_messages},
                        timeout=pull_timeout_seconds,
                    )
                except Exception as exc:
                    if _is_deadline_exceeded(exc):
                        return dg.SkipReason("No new bucket events")
                    raise
                received = list(response.received_messages)
                if not received:
                    return dg.SkipReason("No new bucket events")
                ack_ids = [m.ack_id for m in received]
                run_requests: list[dg.RunRequest] = []
                skips: list[dg.SkipReason] = []
                try:
                    for m in received:
                        event = _event_from_attributes(dict(m.message.attributes))
                        if event is None or event.event_type not in types:
                            continue
                        handled = _handle(fn, context, event)
                        run_requests += handled[0]
                        skips += handled[1]
                except Exception:
                    # Hand the batch back now rather than at the ack deadline.
                    try:
                        client.modify_ack_deadline(
                            request={
                                "subscription": path,
                                "ack_ids": ack_ids,
                                "ack_deadline_seconds": 0,
                            }
                        )
                    except Exception as nack_error:  # the deadline still applies
                        context.log.warning(f"could not return messages: {nack_error}")
                    raise
                client.acknowledge(request={"subscription": path, "ack_ids": ack_ids})
                return _outcome(run_requests, skips, "No matching bucket events")
            finally:
                close = getattr(client, "close", None)
                if callable(close):
                    close()

        def evaluate_poll(context: dg.SensorEvaluationContext):
            if "OBJECT_FINALIZE" not in types:
                return dg.SkipReason(
                    f"{POLL_ENV}=1 only sees new objects; this sensor handles {list(types)}"
                )
            state = json.loads(context.cursor) if context.cursor else {}
            since = state.get("updated")
            seen = set(state.get("seen", []))
            events = []
            for blob in _storage_client().list_blobs(bucket, prefix=prefix):
                updated = blob.updated.astimezone(timezone.utc).isoformat()
                key = f"{blob.name}#{blob.generation}"
                if since is not None and (
                    updated < since or (updated == since and key in seen)
                ):
                    continue
                events.append((updated, key, blob))
            if not events:
                return dg.SkipReason("No new objects")
            events.sort(key=lambda e: (e[0], e[1]))
            run_requests: list[dg.RunRequest] = []
            skips: list[dg.SkipReason] = []
            for _, _, blob in events:
                event = BucketEvent(
                    bucket, blob.name, str(blob.generation), "OBJECT_FINALIZE"
                )
                handled = _handle(fn, context, event)
                run_requests += handled[0]
                skips += handled[1]
            newest = events[-1][0]
            same_time = {key for updated, key, _ in events if updated == newest}
            if newest == since:
                same_time |= seen
            context.update_cursor(
                json.dumps({"updated": newest, "seen": sorted(same_time)})
            )
            return _outcome(run_requests, skips, "No matching objects")

        def evaluate(context: dg.SensorEvaluationContext):
            if os.environ.get(POLL_ENV) == "1":
                return evaluate_poll(context)
            path, source = resolve_subscription()
            if not path:
                raise RuntimeError(
                    f"bucket sensor {sensor_name!r} has no Pub/Sub subscription:"
                    f" {source} is not set. Pass subscription= to bucket_sensor or"
                    f" set {subscription_env_var(sensor_name)}, or set {POLL_ENV}=1"
                    " to list the bucket instead (local development)."
                )
            return evaluate_pubsub(context, path)

        evaluate.__doc__ = fn.__doc__
        return dg.sensor(
            name=sensor_name,
            job=job,
            metadata={**(metadata or {}), METADATA_KEY: spec},
            **sensor_kwargs,
        )(evaluate)

    return decorator
