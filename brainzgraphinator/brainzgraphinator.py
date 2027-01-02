from __future__ import annotations

import argparse
import asyncio
import contextlib
import contextvars
import os
import signal
import sys
import threading
import time
from asyncio import run
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

import structlog
from aio_pika.abc import AbstractIncomingMessage  # noqa: TC002 - runtime annotation introspection
from common import (
    DEFAULT_MAX_REQUEUES,
    AsyncResilientNeo4jDriver,
    AsyncResilientRabbitMQ,
    CircuitState,
    DatabaseUnavailableError,
    DeliveryResult,
    FailureKind,
    HealthServer,
    OutageBackoff,
    Settlement,
    broker_handouts,
    extract_context,
    flush_span,
    get_tracer,
    neo4j_security_kwargs,
    run_delivery,
    setup_logging,
    setup_telemetry,
    shutdown_telemetry,
    start_event_loop_monitor,
)
from common.delivery import requeues_spent
from common.runtime_metrics import SECONDS_DURATION_BUCKETS
from common.telemetry import get_meter, provider_generation
from meteorjson import JSONDecodeError, loads
from neo4j.exceptions import AuthError, ClientError, Forbidden, ServiceUnavailable, SessionExpired

from brainzgraphinator import __version__, _projections
from brainzgraphinator._queue_lifecycle import declare_stream_queue
from brainzgraphinator.catalog_contract import ENTITY_TYPES as MUSICBRAINZ_DATA_TYPES
from brainzgraphinator.config import BrainzgraphinatorConfig, ConfigError, settings_help
from brainzgraphinator.match_keys import CONTRACT_VIOLATION, missing_match_keys
from brainzgraphinator.queue_names import (
    queue_name as catalog_queue_name,
)


if TYPE_CHECKING:  # pragma: no cover
    from collections.abc import Iterator


logger = structlog.get_logger(__name__)

# Compatibility exports: callers historically import projections from this module.
MB_RELATIONSHIP_MAP = _projections.MB_RELATIONSHIP_MAP
MEDIA_SOURCE = _projections.MEDIA_SOURCE
RELEASE_MEDIA_EDGES_CYPHER = _projections.RELEASE_MEDIA_EDGES_CYPHER
RELEASE_MEDIA_SUMMARY_CYPHER = _projections.RELEASE_MEDIA_SUMMARY_CYPHER
media_edge_rows = _projections.media_edge_rows
reconcile_release_media = _projections.reconcile_release_media
release_event_rows = _projections.release_event_rows
release_media_block = _projections.release_media_block

SERVICE_NAME = "musicbrainz-graph-enricher"
EXIT_OK = 0
EXIT_STARTUP_FAILED = 1
EXIT_CONFIG_INVALID = 2
# This value is part of the v1 catalog-event wire contract. Renaming it would
# create a second set of durable queues and strand messages in the existing set.
WIRE_CONSUMER_NAME = "brainzgraphinator"

STARTUP_BANNER = r"""
+-----------------------------------+
| GrooveMap                         |
| musicbrainz-graph-enricher        |
+-----------------------------------+
""".strip("\n")

# Config will be initialized in main
config: BrainzgraphinatorConfig | None = None

# Progress tracking
message_counts = {"artists": 0, "labels": 0, "release-groups": 0, "releases": 0}
progress_interval = 100  # Log progress every 100 messages
last_message_time = {
    "artists": 0.0,
    "labels": 0.0,
    "release-groups": 0.0,
    "releases": 0.0,
}
completed_files: set[str] = set()  # Track which files have completed processing
# Records dead-lettered because they lack a key the enricher matches on (see match_keys). A
# missing key would otherwise read as "no Discogs match", so a renamed producer field would look
# like a dump that links nothing. `contract_violations` counts them since this process started.
contract_violations = {"artists": 0, "labels": 0, "release-groups": 0, "releases": 0}
# Records dead-lettered for any reason (a contract violation, a value Neo4j rejects, a body that is
# not JSON, requeues used up) since this process started. Each blocks its stream's withdrawal sweep.
dead_lettered = {"artists": 0, "labels": 0, "release-groups": 0, "releases": 0}
# The streams whose withdrawal sweep is blocked, by a dead-lettered record or a refused sweep: a
# mirror of the persisted (:MusicBrainzEnricherState) nodes (see _projections), loaded at startup
# and kept in step with every write, so health reads the persisted flag without a query and stays
# unhealthy across a restart. Cleared only when a newer dump of the stream completes and sweeps.
contract_blocked_streams: set[str] = set()
# Why each blocked stream is blocked: {"version": the dump whose sweep was skipped (None until a
# signal decided), "reason": a _projections.RefusalReason value}. Mirrors the same nodes.
withdrawal_blocks: dict[str, dict[str, Any]] = {}
# (stream, dump version) pairs this process has already persisted since the stream's last
# extraction_complete, so a rename costs one state write per dump rather than one per record.
_violation_persisted: set[tuple[str, str | None]] = set()
# Violations counted but not yet persisted (the write failed): flushed before the stream's next
# extraction_complete is decided, so a record retried behind its own signal cannot be missed.
_pending_violations: dict[str, set[str | None]] = {}
_contract_state_lock: asyncio.Lock | None = None

# Paces every requeue, because nothing else does: RabbitMQ 4.3.5 and 4.4.0 do not spend
# x-delivery-limit on nack(requeue=True). A paced requeue earns common.run_delivery's budget
# (DEFAULT_MAX_REQUEUES, read from x-acquired-count), past which the delivery is dead-lettered.
outage_backoff = OutageBackoff(SERVICE_NAME)

# Consumer management
consumer_tags: dict[str, str] = {}  # {"artists": "consumer-tag-123", ...}
# The full registration set for the current AMQP connection. Entries stay here after a
# data type's own consumer is cancelled (completion, cancellation delay) so connection-close
# logging can tell "never registered" apart from "registered, then intentionally
# cancelled/dropped".
connection_consumer_tags: dict[str, str] = {}
# When the current connection's consumers began registering (main() startup, or a successful
# _recover_consumers()). 0.0 means no watch is active. Stuck detection waits out
# STARTUP_IDLE_TIMEOUT from this timestamp before treating a still-unregistered data type as
# stuck, so every consumer gets a chance to subscribe first.
consumer_watch_started_at = 0.0
consumer_cancel_tasks: dict[str, asyncio.Task[None]] = {}  # {"artists": asyncio.Task, ...}
queues: dict[str, Any] = {}  # {"artists": queue_object, ...}
CONSUMER_CANCEL_DELAY = 300  # Default 5 minutes; main() applies CONSUMER_CANCEL_DELAY from the validated config
CONSUMER_CANCEL_TIMEOUT = 5.0  # Bound confirmation and teardown within the shutdown grace period.
consumer_recovery_requested = False

# Startup readiness. get_health_data() answers `starting` until main() has verified Neo4j,
# connected to RabbitMQ and registered every consumer; `startup_task` names the step underway.
# Readiness is one-shot: a later empty consumer set (a completed run, a recovery) is judged by
# the consumer alarms, not by these flags.
startup_complete = False
startup_task = "Initializing Neo4j connection"

# How often the running service checks out the Neo4j driver so an outage, and the recovery
# after it, reaches the driver's circuit breaker even while no message is being handled. The
# driver itself probes at most once per health-check TTL (30 s), so this costs nothing extra.
NEO4J_PROBE_INTERVAL = 15.0

# Periodic queue checking settings
QUEUE_CHECK_INTERVAL = 3600  # Default 1 hour; main() applies the validated QUEUE_CHECK_INTERVAL

# Interval for checking stuck state (consumers died unexpectedly)
STUCK_CHECK_INTERVAL = 30  # Default 30 seconds; main() applies the validated STUCK_CHECK_INTERVAL

# Idle mode settings. STARTUP_IDLE_TIMEOUT doubles as the stuck-detector's startup grace
# period (see _consumer_alarm_types): a data type with no registered consumer is only
# reported once this many seconds have passed since the current connection's consumers
# began registering, giving every consumer a chance to subscribe first.
STARTUP_IDLE_TIMEOUT = 30  # main() applies the validated STARTUP_IDLE_TIMEOUT
IDLE_LOG_INTERVAL = 300  # 5 min between idle status logs; main() applies the validated IDLE_LOG_INTERVAL

# Idle mode state
idle_mode = False

# Driver will be initialized in main
graph: AsyncResilientNeo4jDriver | None = None

# Cross-message write batching. Concurrent deliveries of one data type (prefetch is 200) share a
# single UNWIND transaction: a flush happens when BATCH_SIZE records are waiting or when no
# further record has arrived within BATCH_LINGER seconds, so a lone message is delayed by at most
# BATCH_LINGER. BATCH_MODE=false restores one transaction per message.
BATCH_MODE = os.environ.get("NEO4J_BATCH_MODE", "true").lower() == "true"
BATCH_SIZE = 100  # main() applies the validated NEO4J_BATCH_SIZE
BATCH_LINGER = 0.05  # main() applies the validated NEO4J_BATCH_LINGER
# Allow only one batch per data type to commit at a time. Off by default. Media writes take their
# Medium/MediaFamily locks in one global order (_projections.lock_media_in_order), so parallel
# flushes no longer deadlock even with many small batches (docs/media-family-contention.md); this
# remains as an opt-in to serialize commits.
SERIALIZE_FLUSHES = os.environ.get("NEO4J_SERIALIZE_FLUSHES", "false").lower() == "true"

# Connection state tracking
rabbitmq_manager: Any = None  # Will hold AsyncResilientRabbitMQ instance
active_connection: Any = None
active_channel: Any = None  # Current active channel
connection_check_task: asyncio.Task[None] | None = None

# Global shutdown flag
shutdown_requested = False
# Signal number recorded by signal_handler, and whether main() has logged its receipt yet.
_received_signum: int | None = None
_shutdown_request_logged = False

# Lock for safely merging enrichment stats from concurrent handlers
# Lazy-initialized in first async method to avoid binding to wrong event loop
_stats_lock: asyncio.Lock | None = None

# Thread-safe lock for reading enrichment_stats from the health server thread
_stats_thread_lock = threading.Lock()

# Enrichment stats
enrichment_stats = {
    "entities_enriched": 0,
    "entities_skipped_no_discogs_match": 0,
    "entities_skipped_ambiguous_match": 0,
    "relationships_created": 0,
    "relationships_updated": 0,
    "relationships_skipped_missing_side": 0,
    "relationships_skipped_self_reference": 0,
    "relationships_skipped_ambiguous": 0,
    "replays_skipped_unchanged": 0,
    "records_skipped_older": 0,
    "entities_withdrawn": 0,
    "relationships_withdrawn": 0,
    "contract_violations": 0,
    "records_dead_lettered": 0,
}

# MB_WITHDRAWAL: "true" sweeps, "log-only" logs what a sweep would withdraw (or why it would be
# refused) and changes nothing, "false" skips the sweep. A sweep that would withdraw more than
# WITHDRAWAL_MAX_SHARE of a stream's MusicBrainz nodes, or of its relationships, is refused, unless
# it withdraws at most WITHDRAWAL_SHARE_FLOOR of each. main() applies the validated settings.
WITHDRAWAL_MODE = "true"
WITHDRAWAL_MAX_SHARE = 0.05
WITHDRAWAL_SHARE_FLOOR = 100
# How many times extraction_complete is requeued, when fewer of its dump's records were applied
# than it says were sent, before the sweep is refused. Records requeued after a transient failure
# sit behind the signal on the queue; a requeue lets them land first.
SHORTFALL_REDELIVERIES = 3

# Deliveries of each stream that have started and not yet settled. extraction_complete waits for
# the ones that started before it, so its withdrawal sweep never runs ahead of a record of the same
# dump still in flight (see sweep_withdrawn).
# Each is keyed by a sequence number taken when the delivery arrives, so "before" is arrival order.
_in_flight: dict[str, dict[int, asyncio.Future[None]]] = {}
_delivery_sequence = 0
_delivery_number: contextvars.ContextVar[int | None] = contextvars.ContextVar("musicbrainz_delivery_number", default=None)
# extraction_complete deliveries of each stream still being decided, by arrival number. A record
# that arrives after one waits for it, so the next dump's records cannot move the applied-record
# ledger (see _projections) under the signal's count.
_signals_in_progress: dict[str, dict[int, asyncio.Future[None]]] = {}

# ── Telemetry ────────────────────────────────────────────────────────────
#
# Instruments follow the GrooveMap OpenTelemetry metrics conventions. `get_meter` and every
# instrument created from it are safe no-ops when the 'otel' extra is absent or no collector
# endpoint is configured (see common.telemetry) -- this service behaves identically either way.
# The scope names the instrumenting Python package, so it keeps the package name; the service
# itself is identified by the service.name resource attribute (SERVICE_NAME, set in main()).
INSTRUMENTATION_SCOPE = "groovemap.brainzgraphinator"
PIPELINE_SOURCE = "musicbrainz"
PIPELINE_STORE = "neo4j"

PIPELINE_MESSAGES = "groovemap.pipeline.messages"
PIPELINE_MESSAGE_DURATION = "groovemap.pipeline.message.duration"
PIPELINE_BATCH_SIZE = "groovemap.pipeline.batch.size"
PIPELINE_BATCH_FLUSH_DURATION = "groovemap.pipeline.batch.flush.duration"
PIPELINE_CONSUMERS_ACTIVE = "groovemap.pipeline.consumers.active"
# Recorded locally, matching common.runtime_metrics.record_consumed_message exactly: this
# service registers its handler with aio-pika's queue.consume() directly. The shared delivery
# runner delegates those service-specific measurements back to the observer below.
MESSAGING_CONSUMED_MESSAGES = "messaging.client.consumed.messages"
MESSAGING_OPERATION_DURATION = "messaging.client.operation.duration"

# Instruments are rebuilt whenever the installed MeterProvider changes (tracked by
# provider_generation()), the same seam common.runtime_metrics uses -- so a cache built
# against the no-op provider before setup_telemetry() runs is replaced rather than silently
# discarding every later measurement, and tests can install an in-memory provider mid-run.
_instruments_lock = threading.Lock()
_instruments: dict[str, Any] = {}
_instrument_generation = -1


def _build_instruments() -> dict[str, Any]:
    """Create one instrument per telemetry metric from the current provider."""
    meter = get_meter(INSTRUMENTATION_SCOPE)
    return {
        PIPELINE_MESSAGES: meter.create_counter(
            PIPELINE_MESSAGES,
            description="Catalog pipeline messages handled, by entity and outcome.",
        ),
        PIPELINE_MESSAGE_DURATION: meter.create_histogram(
            PIPELINE_MESSAGE_DURATION,
            unit="s",
            description="Duration of handling one pipeline message.",
            explicit_bucket_boundaries_advisory=list(SECONDS_DURATION_BUCKETS),
        ),
        PIPELINE_BATCH_SIZE: meter.create_histogram(
            PIPELINE_BATCH_SIZE,
            unit="{items}",
            description="Number of records written to the store in one flush.",
        ),
        PIPELINE_BATCH_FLUSH_DURATION: meter.create_histogram(
            PIPELINE_BATCH_FLUSH_DURATION,
            unit="s",
            description="Duration of flushing records to the store.",
            explicit_bucket_boundaries_advisory=list(SECONDS_DURATION_BUCKETS),
        ),
        PIPELINE_CONSUMERS_ACTIVE: meter.create_up_down_counter(
            PIPELINE_CONSUMERS_ACTIVE,
            description="Number of currently active MusicBrainz consumers.",
        ),
        MESSAGING_CONSUMED_MESSAGES: meter.create_counter(
            MESSAGING_CONSUMED_MESSAGES,
            description="Messages consumed from the broker.",
        ),
        MESSAGING_OPERATION_DURATION: meter.create_histogram(
            MESSAGING_OPERATION_DURATION,
            unit="s",
            description="Duration of a messaging client operation.",
            explicit_bucket_boundaries_advisory=list(SECONDS_DURATION_BUCKETS),
        ),
    }


def _instrument(name: str) -> Any:
    """Return one cached instrument, rebuilding the cache when the provider changed."""
    global _instrument_generation

    generation = provider_generation()
    with _instruments_lock:
        if _instrument_generation != generation or not _instruments:
            _instruments.clear()
            _instruments.update(_build_instruments())
            _instrument_generation = generation
        return _instruments[name]


def reset_telemetry_instruments() -> None:
    """Drop the instrument cache. Test seam; production relies on the generation check."""
    global _instrument_generation

    with _instruments_lock:
        _instruments.clear()
        _instrument_generation = -1


def _record_pipeline_message(entity: str, outcome: str) -> None:
    """Count one pipeline message by entity and outcome (processed/skipped/failed)."""
    try:
        _instrument(PIPELINE_MESSAGES).add(1, {"source": PIPELINE_SOURCE, "entity": entity, "outcome": outcome})
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not record %s", PIPELINE_MESSAGES, exc_info=True)


def _record_message_duration(entity: str, duration_s: float) -> None:
    """Record how long handling one pipeline message took."""
    try:
        _instrument(PIPELINE_MESSAGE_DURATION).record(duration_s, {"source": PIPELINE_SOURCE, "entity": entity})
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not record %s", PIPELINE_MESSAGE_DURATION, exc_info=True)


def _record_batch_flush(entity: str, size: int, duration_s: float, outcome: str) -> None:
    """Record one Neo4j write flush's size and duration."""
    try:
        _instrument(PIPELINE_BATCH_SIZE).record(size, {"store": PIPELINE_STORE, "entity": entity})
        _instrument(PIPELINE_BATCH_FLUSH_DURATION).record(duration_s, {"store": PIPELINE_STORE, "entity": entity, "outcome": outcome})
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not record %s", PIPELINE_BATCH_FLUSH_DURATION, exc_info=True)


def _record_consumer_delta(delta: int) -> None:
    """Adjust the active-consumer gauge by delta (+1 on start, -1 on stop)."""
    try:
        _instrument(PIPELINE_CONSUMERS_ACTIVE).add(delta, {"source": PIPELINE_SOURCE})
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not record %s", PIPELINE_CONSUMERS_ACTIVE, exc_info=True)


def _record_consumed_message(destination: str, duration_s: float, error_type: str | None) -> None:
    """Record one consumed delivery, matching common.runtime_metrics' shared wrapper shape."""
    attributes: dict[str, str] = {
        "messaging.system": "rabbitmq",
        "messaging.destination.name": destination,
        "messaging.operation.name": "process",
    }
    if error_type is not None:
        attributes["error.type"] = error_type
    try:
        _instrument(MESSAGING_CONSUMED_MESSAGES).add(1, attributes)
        _instrument(MESSAGING_OPERATION_DURATION).record(duration_s, attributes)
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not record consumed-message metrics", exc_info=True)


# ── Tracing ──────────────────────────────────────────────────────────────
#
# Spans follow the same GrooveMap OpenTelemetry conventions as the metrics above, and are the
# same no-ops when the 'otel' extra is absent or no collector endpoint is configured.
#
# This service registers with aio-pika's queue.consume() directly. Its DeliveryObserver opens
# the CONSUMER span here from the runtime's tracing helpers, while common.run_delivery owns
# transport settlement.
MESSAGING_SYSTEM = "rabbitmq"

# A batch flush links the message spans it covers, capped so a large batch cannot carry one
# link per row into the collector. common.tracing enforces the same bound; this service flushes
# one delivery at a time, so the cap is never reached in practice.
MAX_FLUSH_LINKS = 64


def _span_kind(name: str) -> Any:
    """Return a SpanKind member, or None when the OpenTelemetry API is not installed."""
    try:
        from opentelemetry.trace import SpanKind  # noqa: PLC0415 - optional, only with the 'otel' extra
    except ImportError:
        return None
    return getattr(SpanKind, name)


def _mark_span_failed(span: Any, error_type: str) -> None:
    """Fail a span with `error.type` only -- never a message, a stack trace, or a payload."""
    if span is None:
        return
    try:
        from opentelemetry.trace import Status, StatusCode  # noqa: PLC0415 - optional, only with the 'otel' extra

        span.set_attribute("error.type", error_type)
        span.set_status(Status(StatusCode.ERROR))
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not mark a span as failed", exc_info=True)


def _set_span_attribute(span: Any, key: str, value: Any) -> None:
    """Set one closed-set attribute on a span, ignoring a no-op or absent span."""
    if span is None:
        return
    try:
        span.set_attribute(key, value)
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not set the %s span attribute", key, exc_info=True)


def flush_links(*spans: Any) -> list[Any]:
    """Return the span contexts of a flush's member message spans, at most MAX_FLUSH_LINKS."""
    contexts = []
    for span in spans:
        if span is None:
            continue
        try:
            context = span.get_span_context()
        except Exception:  # pragma: no cover - defensive
            logger.debug("Could not read a member span context for a flush span", exc_info=True)
            continue
        if context is not None:
            contexts.append(context)
    return contexts[:MAX_FLUSH_LINKS]


@contextlib.contextmanager
def consume_span(destination: str, headers: Any) -> Iterator[Any]:
    """Open the CONSUMER span `process {destination}` for one delivery.

    The span is a child of the trace context carried in the AMQP headers, which is what puts
    the MusicBrainz extractor's publish and this service's enrichment in one trace. Headers
    carrying no readable context simply start a new trace rather than failing the delivery.

    Exception recording and automatic status are both off: the conventions allow a status and
    an `error.type`, not a stack trace attached as a span event. This handler settles every
    failure itself, so the caller marks the span through `_mark_span_failed`.
    """
    try:
        manager = get_tracer(INSTRUMENTATION_SCOPE).start_as_current_span(
            f"process {destination}",
            context=extract_context(headers) if headers else None,
            kind=_span_kind("CONSUMER"),
            attributes={
                "messaging.system": MESSAGING_SYSTEM,
                "messaging.destination.name": destination,
                "messaging.operation.name": "process",
            },
            record_exception=False,
            set_status_on_exception=False,
        )
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not start the consumer span", exc_info=True)
        yield None
        return

    with manager as span:
        yield span


_delivery_span: contextvars.ContextVar[Any] = contextvars.ContextVar("delivery_span", default=None)


class MusicBrainzDeliveryObserver:
    """Preserve this consumer's local telemetry around shared delivery settlement."""

    @contextlib.contextmanager
    def consume(self, destination: str, headers: object | None) -> Iterator[Any]:
        with consume_span(destination, headers) as span:
            token = _delivery_span.set(span)
            try:
                yield span
            finally:
                _delivery_span.reset(token)

    def settled(self, *, entity: str, result: DeliveryResult, duration_s: float, span: Any) -> None:
        if result.outcome != "control":
            pipeline_outcome = result.outcome if result.outcome in {"processed", "skipped"} else "failed"
            _record_pipeline_message(entity, pipeline_outcome)
        if result.settlement is Settlement.ACK and result.outcome in {"processed", "skipped"}:
            outage_backoff.reset()
            message_counts[entity] += 1
            last_message_time[entity] = time.time()
            if message_counts[entity] % progress_interval == 0:
                logger.info(
                    f"📊 Enriched {entity} in Neo4j",
                    message_counts=message_counts[entity],
                )
        _record_message_duration(entity, duration_s)
        destination = catalog_queue_name(WIRE_CONSUMER_NAME, entity)
        _record_consumed_message(destination, duration_s, result.error_type)
        if result.error_type is not None:
            _mark_span_failed(span, result.error_type)


delivery_observer = MusicBrainzDeliveryObserver()


class InvalidMessageError(ValueError):
    """A delivery body that parsed as JSON but is not the object every catalog event is."""


# ClientError categories that describe the server or the session rather than the record: an
# expired credential, a missing database, a transaction timeout or a cluster role change fails
# every record alike and clears without the record changing, so those stay on the paced requeue.
_OPERATIONAL_CLIENT_ERROR_CATEGORIES = frozenset({"Security", "Database", "Transaction", "Cluster"})


def is_deterministic_failure(error: BaseException) -> bool:
    """Whether retrying ``error`` unchanged can never succeed, so the delivery is rejected at once.

    A body that is not JSON, JSON that is not an object, and a Neo4j ``ClientError`` raised by the
    record itself (a value Neo4j rejects, a constraint the record breaks) fail identically on every
    redelivery. Neo4j's ``TransientError`` is not a ``ClientError``, and retryable or operational
    client errors are excluded, so those keep the paced requeue with every unknown failure.
    """
    if isinstance(error, (JSONDecodeError, InvalidMessageError)):
        return True
    if isinstance(error, ClientError) and not isinstance(error, (AuthError, Forbidden)):
        return not error.is_retryable() and error.category not in _OPERATIONAL_CLIENT_ERROR_CATEGORIES
    return False


def classify_delivery_failure(error: BaseException) -> FailureKind:
    """Classify a failure the handler raised: database outages are transient, the rest deterministic.

    The handler raises only outages and failures ``is_deterministic_failure`` accepts; it settles
    every unknown failure itself with a paced requeue.
    """
    if isinstance(error, (ServiceUnavailable, SessionExpired, DatabaseUnavailableError)):
        return FailureKind.TRANSIENT
    return FailureKind.DETERMINISTIC


async def wait_before_requeue() -> None:
    """Adapt the local backoff's diagnostic return value to the delivery contract."""
    await outage_backoff.wait()


def _register_consumer(data_type: str, consumer_tag: str, *, recovered: bool) -> None:
    """Record one broker consumer registration and log its evidence trail."""
    consumer_tags[data_type] = consumer_tag
    connection_consumer_tags[data_type] = consumer_tag
    _record_consumer_delta(1)
    logger.info(
        "✅ Registered RabbitMQ consumer",
        data_type=data_type,
        queue_name=catalog_queue_name(WIRE_CONSUMER_NAME, data_type),
        consumer_tag=consumer_tag,
        recovered=recovered,
    )


def _consumer_alarm_types(current_time: float | None = None) -> list[str]:
    """Return incomplete data types whose consumer is missing or never delivered.

    `has_processed_messages` used to gate every stuck check, so a data type whose consumer
    never registered -- or registered but never received a single delivery while its siblings
    all finished -- was invisible: the health payload stayed healthy and the recovery path
    never fired. This reports that type once STARTUP_IDLE_TIMEOUT has elapsed since the
    current connection's consumers began registering (`consumer_watch_started_at`), so a
    still-starting connection is not flagged before every consumer has had a chance to
    subscribe. The pre-existing "all consumers died after processing started" case is still
    reported immediately, unchanged.
    """
    now = time.time() if current_time is None else current_time
    traffic_seen = any(count > 0 for count in message_counts.values())
    grace_expired = consumer_watch_started_at > 0 and (now - consumer_watch_started_at) >= STARTUP_IDLE_TIMEOUT
    if not traffic_seen and not grace_expired:
        return []

    all_but_one_complete = len(completed_files) >= len(MUSICBRAINZ_DATA_TYPES) - 1
    alarm_types = []
    for data_type in MUSICBRAINZ_DATA_TYPES:
        if data_type in completed_files:
            continue
        never_registered = data_type not in consumer_tags
        stalled_after_siblings_done = grace_expired and all_but_one_complete and last_message_time.get(data_type, 0.0) <= 0
        if never_registered or stalled_after_siblings_done:
            alarm_types.append(data_type)
    return alarm_types


def get_health_data() -> dict[str, Any]:
    """Get current health data for monitoring."""
    active_task = None
    current_time = time.time()

    # Check for recent message activity (within last 10 seconds)
    for data_type, last_time in last_message_time.items():
        if last_time > 0 and (current_time - last_time) < 10:
            active_task = f"Enriching {data_type}"
            break

    # If no recent activity but consumers exist, show as idle
    if active_task is None and len(consumer_tags) > 0:
        active_task = "Idle - waiting for messages"

    # Check for stuck state: a missing/never-delivered consumer for an incomplete data type.
    alarm_types = _consumer_alarm_types(current_time)
    is_stuck = bool(alarm_types)

    if is_stuck:
        active_task = "STUCK - consumers died, awaiting recovery"

    violation_types = _contract_violation_types()
    if violation_types and not is_stuck:
        active_task = "WITHDRAWAL BLOCKED - a record was dead-lettered or a sweep was refused; see withdrawal_blocked"

    neo4j_circuit = _neo4j_circuit_state()

    if neo4j_circuit is CircuitState.OPEN:
        # The driver has stopped trying Neo4j: nothing this service consumes can be written.
        status = "unhealthy"
        active_task = "Neo4j unavailable - circuit breaker open"
    elif not startup_complete:
        status = "starting"
        active_task = startup_task
    elif graph is None or is_stuck or consumer_recovery_requested or violation_types:
        status = "unhealthy"
    else:
        status = "healthy"

    return {
        "status": status,
        "service": SERVICE_NAME,
        "current_task": active_task,
        "message_counts": message_counts.copy(),
        "last_message_time": last_message_time.copy(),
        "active_consumers": list(consumer_tags.keys()),
        "consumer_alarm_types": alarm_types,
        "contract_violation_types": violation_types,
        "contract_violations": _contract_violations_snapshot(),
        "dead_lettered": _dead_lettered_snapshot(),
        "withdrawal_blocked": _withdrawal_blocks_snapshot(),
        "withdrawal_mode": WITHDRAWAL_MODE,
        "neo4j_circuit": None if neo4j_circuit is None else neo4j_circuit.value,
        "completed_files": list(completed_files),
        "enrichment_stats": _get_enrichment_stats_snapshot(),
        "timestamp": datetime.now(UTC).isoformat(),
    }


def _neo4j_circuit_state() -> CircuitState | None:
    """The Neo4j driver's circuit-breaker state, or None before the driver exists."""
    if graph is None:
        return None
    return graph.circuit_breaker.state


async def neo4j_health_probe() -> None:
    """Keep the Neo4j circuit breaker in step with the database while the service runs.

    Deliveries check the driver out as they arrive, but an idle service handles none, so without
    this an outage after startup never reaches the breaker (health stays `healthy` with no
    database) and a breaker opened by an outage never sees the recovery (health stays
    `unhealthy` after the database is back). get_connection() answers from the driver's last
    verdict for its health-check TTL, then probes; a failed probe reconnects through the breaker.
    """
    while not shutdown_requested:
        try:
            await asyncio.sleep(NEO4J_PROBE_INTERVAL)
            if graph is not None:
                await graph.get_connection()
        except asyncio.CancelledError:
            break
        except Exception as e:
            circuit = _neo4j_circuit_state()
            logger.warning("⚠️ Neo4j health probe failed", error=str(e), circuit=None if circuit is None else circuit.value)


def _contract_violations_snapshot() -> dict[str, int]:
    """Thread-safe copy of the per-type contract-violation counts."""
    with _stats_thread_lock:
        return contract_violations.copy()


def _contract_violation_types() -> list[str]:
    """Data types whose withdrawal sweep is blocked (a dead-lettered record or a refused sweep)."""
    with _stats_thread_lock:
        return sorted(contract_blocked_streams)


def _dead_lettered_snapshot() -> dict[str, int]:
    """Thread-safe copy of the per-type dead-letter counts."""
    with _stats_thread_lock:
        return dead_lettered.copy()


def _withdrawal_blocks_snapshot() -> dict[str, dict[str, Any]]:
    """Each blocked stream with the dump whose sweep was skipped and why (thread-safe copy)."""
    with _stats_thread_lock:
        return {
            stream: {"version": None, "reason": _projections.RefusalReason.DEAD_LETTERED.value, **withdrawal_blocks.get(stream, {})}
            for stream in sorted(contract_blocked_streams)
        }


def _contract_lock() -> asyncio.Lock:
    global _contract_state_lock
    if _contract_state_lock is None:
        _contract_state_lock = asyncio.Lock()
    return _contract_state_lock


async def _write(step: Any) -> Any:
    """Run one step in its own write transaction and return its value."""
    if graph is None:
        raise RuntimeError("Neo4j driver not initialized")
    value: Any = None
    async with graph.session(database="neo4j") as session:

        async def tx_fn(tx: Any) -> bool:
            nonlocal value
            value = await step(tx)
            return True

        await session.execute_write(tx_fn)
    return value


async def persist_contract_violation(data_type: str, version: str | None) -> None:
    """Persist that `data_type` dead-lettered a record of dump `version` (None when unknown).

    Every dead letter of a record goes through here, not only contract violations: a record that
    never stamped its node would otherwise have the node withdrawn by its dump's sweep.

    Runs before the delivery is rejected: if the write fails, the delivery is retried, and the
    violation stays pending in memory until the stream's next extraction_complete flushes it.
    Serialized in-process, so concurrent violations do not race the node's MERGE.
    """
    async with _contract_lock():
        if (data_type, version) in _violation_persisted:
            return
        _pending_violations.setdefault(data_type, set()).add(version)
        with _stats_thread_lock:
            contract_blocked_streams.add(data_type)
        await _flush_pending_violations(data_type)


async def _flush_pending_violations(data_type: str) -> None:
    """Write this stream's pending violations; the caller holds the contract lock. Raises on failure."""
    pending = _pending_violations.get(data_type, set())
    for version in sorted(pending, key=lambda value: value or ""):
        await _write(lambda tx, version=version: _projections.flag_contract_violation(tx, data_type, version))
        pending.discard(version)
        _violation_persisted.add((data_type, version))


def _forget_persisted_violations(data_type: str) -> None:
    for key in [key for key in _violation_persisted if key[0] == data_type]:
        _violation_persisted.discard(key)


async def load_contract_state() -> list[str]:
    """Read the persisted withdrawal-block state into the health mirror (startup)."""
    details = await _refresh_block_mirror()
    if details:
        logger.error("❌ Withdrawal sweeps are blocked", streams=sorted(details), blocks=details)
    return sorted(details)


async def _refresh_block_mirror() -> dict[str, dict[str, Any]]:
    """Reload the health mirror from the persisted state; a violation not yet persisted stays in it."""
    details: dict[str, dict[str, Any]] = dict(await _write(_projections.blocked_details) or {})
    with _stats_thread_lock:
        pending = {stream for stream, versions in _pending_violations.items() if versions}
        contract_blocked_streams.clear()
        contract_blocked_streams.update(details, pending)
        withdrawal_blocks.clear()
        withdrawal_blocks.update({stream: detail for stream, detail in details.items() if detail.get("reason") or detail.get("version")})
    return details


async def hold_back_sweep(data_type: str, version: str | None, error_type: str | None, *, best_effort: bool = False) -> DeliveryResult | None:
    """Persist that a record of `data_type` is being dead-lettered, before it is, and count it.

    Returns None to let the dead letter go ahead. When the state cannot be written, the record is
    requeued instead (a REQUEUE result), so no record is dead-lettered unrecorded, unless
    `best_effort`: its requeues are used up and it is dead-lettered regardless. The violation then
    stays pending in memory for the stream's next extraction_complete, and after a restart the
    signal's record count still misses the record and refuses the sweep.
    """
    try:
        await persist_contract_violation(data_type, version)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        if not best_effort:
            logger.warning(
                "⚠️ Could not record a dead letter; requeueing the record instead",
                data_type=data_type,
                version=version,
                error_type=type(e).__name__,
            )
            return DeliveryResult(Settlement.REQUEUE, "failed", type(e).__name__)
        logger.error(
            "❌ Could not record a dead letter whose requeues are used up", data_type=data_type, version=version, error_type=type(e).__name__
        )
    global _stats_lock
    if _stats_lock is None:
        _stats_lock = asyncio.Lock()
    async with _stats_lock:
        with _stats_thread_lock:
            dead_lettered[data_type] = dead_lettered.get(data_type, 0) + 1
            enrichment_stats["records_dead_lettered"] += 1
    logger.error("❌ Dead-lettering a record blocks its stream's withdrawal sweep", data_type=data_type, version=version, error_type=error_type)
    return None


async def _count_contract_violation(data_type: str) -> None:
    """Count one contract violation, per type and in enrichment_stats, under the stats locks."""
    global _stats_lock
    if _stats_lock is None:
        _stats_lock = asyncio.Lock()
    async with _stats_lock:
        with _stats_thread_lock:
            contract_violations[data_type] = contract_violations.get(data_type, 0) + 1
            enrichment_stats["contract_violations"] += 1


def _get_enrichment_stats_snapshot() -> dict[str, int]:
    """Thread-safe snapshot of enrichment stats for health server access."""
    with _stats_thread_lock:
        return enrichment_stats.copy()


def signal_handler(signum: int, _frame: Any) -> None:
    """Record a shutdown request. Performs no I/O.

    CPython runs this between bytecodes of the main thread, so it can interrupt a stdout
    write already in progress; logging from here re-enters that write and raises
    ``RuntimeError: reentrant call inside <stdout>``. The receipt is logged from normal
    code by ``_log_shutdown_request``.
    """
    global shutdown_requested, _received_signum
    _received_signum = signum
    shutdown_requested = True


def _log_shutdown_request() -> None:
    """Log the signal recorded by ``signal_handler``, once, from normal (non-signal) code."""
    global _shutdown_request_logged
    if _received_signum is None or _shutdown_request_logged:
        return
    _shutdown_request_logged = True
    logger.info("🛑 Received signal, initiating graceful shutdown...", signum=_received_signum)


async def _cancel_consumer(data_type: str, consumer_tag: str, queue: Any) -> bool:
    """Retain the subscription until the broker confirms cancellation."""
    global consumer_recovery_requested

    try:
        if queue is None:
            raise RuntimeError("consumer queue handle missing")
        async with asyncio.timeout(CONSUMER_CANCEL_TIMEOUT):
            await queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT)
    except asyncio.CancelledError:
        # A new extraction can interrupt a timer while its RPC is in flight;
        # the subscription outcome then needs reconciling through recovery.
        consumer_recovery_requested = True
        raise
    except Exception as e:
        consumer_recovery_requested = True
        logger.warning(
            "⚠️ Consumer cancel failed; retaining tag for recovery",
            data_type=data_type,
            timed_out=isinstance(e, TimeoutError),
            error_type=type(e).__name__,
        )
        return False

    if consumer_tags.get(data_type) == consumer_tag:
        consumer_tags.pop(data_type)
        _record_consumer_delta(-1)
    # connection_consumer_tags is historical evidence for this connection;
    # it is cleared only after transport teardown, never by a per-type cancel.
    return True


async def schedule_consumer_cancellation(data_type: str, queue: Any) -> None:
    """Schedule cancellation of a consumer after a delay."""

    async def cancel_after_delay() -> None:
        try:
            await asyncio.sleep(CONSUMER_CANCEL_DELAY)

            if data_type in consumer_tags:
                consumer_tag = consumer_tags[data_type]
                logger.info(f"🔧 Canceling consumer for {data_type} after {CONSUMER_CANCEL_DELAY}s grace period")
                if not await _cancel_consumer(data_type, consumer_tag, queue):
                    return

                logger.info(
                    "✅ Consumer successfully canceled",
                    data_type=data_type,
                )

                if await check_all_consumers_idle():
                    logger.info("🔧 All consumers idle, closing RabbitMQ connection")
                    await close_rabbitmq_connection()
        except Exception as e:
            logger.error(
                "❌ Failed to cancel consumer",
                data_type=data_type,
                error=str(e),
            )
        finally:
            if consumer_cancel_tasks.get(data_type) is asyncio.current_task():
                consumer_cancel_tasks.pop(data_type, None)

    # Cancel any existing scheduled cancellation
    if data_type in consumer_cancel_tasks:
        consumer_cancel_tasks[data_type].cancel()

    consumer_cancel_tasks[data_type] = asyncio.create_task(cancel_after_delay())


async def cancel_all_consumers() -> None:
    """Stop new deliveries at shutdown by cancelling every consumer.

    Shutdown previously had no deregistration phase at all: the flag flipped, the
    consumers stayed subscribed, and the per-message guard nacked whatever the
    broker kept pushing. Cancelling here closes the delivery tap BEFORE the
    seconds-long flush/teardown sequence, so nothing is redelivered into a
    service that is on its way out. Best-effort: teardown continues regardless.
    """
    # Stop old timers before issuing immediate cancels on the shared channel.
    pending = list(consumer_cancel_tasks.values())
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    consumer_cancel_tasks.clear()
    results = await asyncio.gather(*(_cancel_consumer(data_type, tag, queues.get(data_type)) for data_type, tag in list(consumer_tags.items())))
    logger.info("Consumer shutdown cancels finished", confirmed=sum(results), failed=len(results) - sum(results))


async def close_rabbitmq_connection() -> None:
    """Close the RabbitMQ connection and channel when all consumers are idle."""
    global active_connection, active_channel, consumer_watch_started_at, consumer_recovery_requested

    had_transport = bool(active_channel or active_connection)
    try:
        logger.info(
            "🔧 Closing RabbitMQ connection",
            registered_consumer_tags=connection_consumer_tags.copy(),
            active_consumer_tags=consumer_tags.copy(),
            completed_files=sorted(completed_files),
        )
        async with asyncio.timeout(CONSUMER_CANCEL_TIMEOUT):
            if active_channel:
                try:
                    await active_channel.close()
                    active_channel = None
                except Exception as e:
                    logger.warning("⚠️ Channel close failed; closing connection", error_type=type(e).__name__)
            if active_connection:
                await active_connection.close()
                active_connection = None
                active_channel = None
        if active_channel:
            consumer_recovery_requested = True
            return
        if not had_transport:
            return
        # Confirmed transport closure ends even subscriptions whose individual
        # CancelOk was lost. Preserve all registration evidence until this point.
        if consumer_tags:
            _record_consumer_delta(-len(consumer_tags))
        consumer_tags.clear()
        connection_consumer_tags.clear()
        consumer_watch_started_at = 0.0
        logger.info("✅ RabbitMQ connection closed", check_interval=f"{QUEUE_CHECK_INTERVAL}s")
    except Exception as e:
        consumer_recovery_requested = True
        logger.error("❌ Error closing RabbitMQ connection", error_type=type(e).__name__)


async def check_all_consumers_idle() -> bool:
    """Check if all consumers are cancelled (idle) AND all files completed."""
    return len(consumer_tags) == 0 and len(MUSICBRAINZ_DATA_TYPES) == len(completed_files)


async def check_file_completion(data: dict[str, Any], data_type: str, message: AbstractIncomingMessage) -> bool:
    """Check if message is a file completion or extraction completion message."""
    # Settlement belongs to common.run_delivery; the message is read only for how often the broker
    # has handed it out (see sweep_withdrawn's record-count check).
    if data.get("type") == "file_complete":
        total_processed = data.get("total_processed", 0)
        logger.info(f"✅ File processing complete for {data_type}! Total records processed: {total_processed}")

        if CONSUMER_CANCEL_DELAY > 0 and data_type in queues:
            await schedule_consumer_cancellation(data_type, queues[data_type])

        # Mark as completed AFTER scheduling cancellation so the stuck-state
        # checker still fires for any in-flight messages during the delay.
        completed_files.add(data_type)

        return True

    if data.get("type") == "extraction_complete":
        logger.info(
            "🏁 Received extraction_complete signal",
            data_type=data_type,
            version=data.get("version"),
        )

        # Withdraw what this dump no longer asserts before the stream is marked complete. A
        # failure raises, and the delivery is requeued and swept again: the sweep is idempotent.
        with _signal_in_progress(data_type):
            await sweep_withdrawn(
                data_type, data.get("version"), data.get("record_counts"), started_at=data.get("started_at"), attempt=broker_handouts(message)
            )

        # extraction_complete is this type's terminal signal, so it must also
        # (re-)mark the type complete. completed_files is otherwise written only by
        # file_complete and ERASED by _recover_consumers for any type whose queue
        # still holds messages — and when the only pending message IS this signal,
        # nothing ever restored the flag: the stall check then logged at ERROR
        # every 30s forever and check_all_consumers_idle() could never return True,
        # so the connection and idle consumers were held open until restart. A
        # plain restart between the file_complete ack and this delivery must reach
        # the same terminal state.
        completed_files.add(data_type)
        if CONSUMER_CANCEL_DELAY > 0 and data_type in queues:
            await schedule_consumer_cancellation(data_type, queues[data_type])

        return True

    return False


@contextlib.contextmanager
def _signal_in_progress(data_type: str) -> Iterator[None]:
    """Hold back the stream's records that arrive after this signal until it is decided."""
    own = _delivery_number.get()
    if own is None:
        yield
        return
    future = asyncio.get_running_loop().create_future()
    _signals_in_progress.setdefault(data_type, {})[own] = future
    try:
        yield
    finally:
        _signals_in_progress.get(data_type, {}).pop(own, None)
        if not future.done():
            future.set_result(None)


async def _wait_for_earlier_signals(data_type: str) -> None:
    """Wait until every extraction_complete of this stream that arrived before the caller is decided."""
    own = _delivery_number.get()
    earlier = [future for number, future in _signals_in_progress.get(data_type, {}).items() if own is None or number < own]
    if earlier:
        await asyncio.wait(earlier)


class SweepDeferredError(RuntimeError):
    """extraction_complete came before all of its dump's records were applied; requeue it."""


def expected_record_count(record_counts: Any, data_type: str) -> int | None:
    """The signal's count of records the producer sent for this stream, or None when it has none."""
    if not isinstance(record_counts, dict):
        return None
    count = record_counts.get(data_type)
    return count if isinstance(count, int) and not isinstance(count, bool) and count >= 0 else None


def _exceeds_share(withdrawn: int, held: int) -> bool:
    return withdrawn > WITHDRAWAL_SHARE_FLOOR and withdrawn > WITHDRAWAL_MAX_SHARE * held


async def _read(step: Any) -> Any:
    """Run one read step in its own read transaction and return its value."""
    if graph is None:
        raise RuntimeError("Neo4j driver not initialized")
    value: Any = None
    async with graph.session(database="neo4j") as session:

        async def tx_fn(tx: Any) -> bool:
            nonlocal value
            value = await step(tx)
            return True

        await session.execute_read(tx_fn)
    return value


async def _settle_earlier_deliveries(data_type: str) -> None:
    """Wait until every delivery of this stream that started before the caller has settled."""
    own = _delivery_number.get()
    earlier = [future for number, future in _in_flight.get(data_type, {}).items() if own is None or number < own]
    if earlier:
        await asyncio.wait(earlier)


async def _sweep_in_chunks(step: Any) -> tuple[int, int, int]:
    """Run one withdrawal step in its own write transactions until a chunk comes back short."""
    if graph is None:
        raise RuntimeError("Neo4j driver not initialized")
    totals = [0, 0, 0]
    while True:
        counts: tuple[int, ...] = ()
        async with graph.session(database="neo4j") as session:

            async def tx_fn(tx: Any) -> bool:
                nonlocal counts
                counts = await step(tx)
                return True

            await session.execute_write(tx_fn)
        for position, value in enumerate(counts[1:]):
            totals[position] += value
        if counts[0] < _projections.WITHDRAWAL_CHUNK:
            return totals[0], totals[1], totals[2]


async def _withdraw_stale(read: Any, withdraw: Any) -> tuple[int, int, int]:
    """Run one pass of the sweep: `read` its stale candidates once, then `withdraw` them in chunks.

    Returns the sums of the two counts `withdraw` returns per chunk, and how many candidates the pass
    gave up on. Each chunk is a write transaction of its own. The pass reads again only when there may
    be more: the read was full, or some candidates were not withdrawn, as a rule because they were no
    longer stale. It gives up when two reads in a row find candidates and none can be withdrawn (see
    "Withdrawal sweep" in `_projections`).
    """
    first = second = fruitless = 0
    while True:
        found = await _read(lambda tx: read(tx, limit=_projections.WITHDRAWAL_READ))
        gone = 0
        for start in range(0, len(found), _projections.WITHDRAWAL_CHUNK):
            chunk = found[start : start + _projections.WITHDRAWAL_CHUNK]
            counts = await _write(lambda tx, chunk=chunk: withdraw(tx, candidates=chunk))
            first, second, gone = first + counts[0], second + counts[1], gone + sum(counts)
        if len(found) < _projections.WITHDRAWAL_READ and gone == len(found):
            return first, second, 0
        fruitless = 0 if gone else fruitless + 1
        if fruitless == 2:
            return first, second, len(found)


async def ensure_record_ledger() -> None:
    """Create the applied-record ledger's uniqueness constraints, if absent (startup).

    Each schema statement runs alone in an auto-commit transaction, as Neo4j requires.
    """
    if graph is None:
        raise RuntimeError("Neo4j driver not initialized")
    for statement in _projections.RECORD_LEDGER_SCHEMA:
        async with graph.session(database="neo4j") as session:
            result = await session.run(statement)
            await result.consume()


async def split_shared_memberships() -> int:
    """Split every membership MusicBrainz and Discogs hold in one edge; return how many were split.

    Run at startup, before any consumer: it converts the edges written before `source` was part of
    the relationship MERGE pattern (see `_projections.split_shared_memberships`), and is a no-op
    once they are converted.
    """
    split, _, _ = await _sweep_in_chunks(_projections.split_shared_memberships)
    if split:
        logger.info("🔀 Split memberships shared with Discogs into one edge per catalog", relationships_split=split)
    return split


async def sweep_withdrawn(data_type: str, version: Any, record_counts: Any = None, *, started_at: Any = None, attempt: int = 0) -> None:
    """Withdraw the MusicBrainz data the completed dump `version` no longer asserts for this stream.

    Nodes and artist relationships stamped by an older dump lose their MusicBrainz properties and
    are deleted respectively (a shared MEMBER_OF only loses the MusicBrainz claim). Unstamped data
    is included once the graph proves an earlier dump was stamped. A version that is not a dump
    version orders nothing, so the sweep is skipped.

    The sweep removes whatever the dump did not stamp, so it runs only when the dump was applied in
    full. It is refused (logged at error, recorded on the stream's state node, health `unhealthy`):

    - when a record of the stream was dead-lettered, for any reason, since the last decided signal:
      that record's node was never stamped by this dump (see `_projections.gate_withdrawal`);
    - when the signal's `record_counts` has no count for the stream, or this service applied fewer
      distinct records of the dump than it says were sent (see the applied-record ledger in
      `_projections`). The first `SHORTFALL_REDELIVERIES` times the signal is requeued instead,
      so records requeued behind it after a transient failure land first;
    - when it would withdraw more than `WITHDRAWAL_MAX_SHARE` of the stream's MusicBrainz nodes, or
      of its relationships (and more than `WITHDRAWAL_SHARE_FLOOR` of them).

    A sweep that runs but finds stale data it cannot withdraw is recorded the same way, once it has
    withdrawn the rest.

    Each decision reads the persisted state, so a restart in between does not lift it, and a
    redelivered signal keeps its decision. Once every record is found applied, the run is recorded as
    complete: a later record of the same dump, and a signal whose extraction started later, belong to
    its next run, which is decided and swept as a newer dump is. The stream stays blocked until a newer dump completes
    and sweeps; that dump clears it. `WITHDRAWAL_MODE` "false" skips all of this, and "log-only"
    reports what would happen and writes nothing.
    """
    dump_version = _projections.dump_version_of(version)
    if dump_version is None:
        logger.warning("⚠️ Skipping the withdrawal sweep: extraction_complete has no dump version", data_type=data_type, version=version)
        return
    if WITHDRAWAL_MODE == "false":
        logger.warning("⚠️ Skipping the withdrawal sweep: MB_WITHDRAWAL=false", data_type=data_type, version=dump_version)
        return
    if graph is None:
        raise RuntimeError("Neo4j driver not initialized")
    dry_run = WITHDRAWAL_MODE == "log-only"
    await _settle_earlier_deliveries(data_type)
    # After the earlier deliveries settled, so a dead letter of this dump still in flight is persisted.
    # A dead letter whose write failed is flushed first; if it still fails, this signal is retried.
    async with _contract_lock():
        await _flush_pending_violations(data_type)
        completed = await _read(lambda tx: _projections.completed_run(tx, data_type))
        dump_version, already_complete = _projections.signal_run(completed, dump_version, started_at)
        gate = await _write(lambda tx: _projections.gate_withdrawal(tx, data_type, dump_version, dry_run=dry_run))
        if not dry_run:
            _forget_persisted_violations(data_type)  # the gate closed them; later ones are written again
    if gate is _projections.SweepGate.SKIP_STALE:
        logger.warning("⚠️ Skipping the withdrawal sweep: a newer extraction_complete was already handled", data_type=data_type, version=dump_version)
        return
    if gate in _projections.SKIPPED_GATES:
        blocks = await _refresh_block_mirror()
        reason = blocks.get(data_type, {}).get("reason") or _projections.RefusalReason.DEAD_LETTERED.value
        _log_refusal(data_type, dump_version, reason, dry_run=dry_run, gate=gate.value)
        return

    proven = bool(await _read(lambda tx: _projections.withdrawal_proven(tx, data_type, dump_version)))
    refusal: _projections.RefusalReason | None = None
    expected = expected_record_count(record_counts, data_type)
    applied: int | None = None
    plan: _projections.WithdrawalPlan | None = None
    if expected is None:
        refusal = _projections.RefusalReason.NO_RECORD_COUNT
    else:
        applied = int(await _read(lambda tx: _projections.count_applied(tx, data_type, dump_version)) or 0)
        if applied < expected and not already_complete:
            if attempt < SHORTFALL_REDELIVERIES and not dry_run:
                logger.warning(
                    "⏳ Requeueing extraction_complete: fewer of its records were applied than it sent",
                    data_type=data_type,
                    version=dump_version,
                    expected=expected,
                    applied=applied,
                    attempt=attempt,
                )
                raise SweepDeferredError(f"{applied} of {expected} {data_type} records of dump {dump_version} applied")
            refusal = _projections.RefusalReason.RECORD_COUNT_SHORTFALL
        elif applied > expected:
            logger.warning(
                "⚠️ More records of the dump were applied than it says were sent",
                data_type=data_type,
                version=dump_version,
                expected=expected,
                applied=applied,
            )
    if refusal is None and not already_complete and not dry_run:
        # Before the share check: a run too large to sweep was still applied in full, so a corrected
        # run of the same dump may replace it.
        started = started_at if isinstance(started_at, str) else None
        await _write(lambda tx: _projections.complete_run(tx, data_type, dump_version, started))
    if refusal is None:
        plan = await _read(lambda tx: _projections.withdrawal_plan(tx, data_type, dump_version, proven=proven))
        if plan is not None and (_exceeds_share(plan.nodes, plan.nodes_held) or _exceeds_share(plan.relationships, plan.relationships_held)):
            refusal = _projections.RefusalReason.WITHDRAWAL_SHARE
    details: dict[str, Any] = {"expected": expected, "applied": applied, **({} if plan is None else plan._asdict())}
    if refusal is not None:
        if not dry_run:
            async with _contract_lock():
                await _write(lambda tx: _projections.refuse_withdrawal(tx, data_type, dump_version, refusal))
            await _refresh_block_mirror()
        _log_refusal(data_type, dump_version, refusal.value, dry_run=dry_run, **details)
        return
    if dry_run:
        logger.warning(
            "🔍 MB_WITHDRAWAL=log-only: the withdrawal sweep would run; nothing was withdrawn", data_type=data_type, version=dump_version, **details
        )
        return

    # Unstamped data first, then older stamps: the older stamps are the proof, so a sweep that
    # fails part-way and is redelivered still finds it. Relationships before nodes, for the same
    # reason: the proof is read from the nodes.
    passes = [True, False] if proven else [False]
    deleted = unclaimed = withdrawn = left = 0
    if data_type == "artists":
        for edge_type in sorted(set(_projections.MB_RELATIONSHIP_MAP.values())):
            for unstamped in passes:
                gone, kept, stuck = await _withdraw_stale(
                    partial(_projections.stale_relationships, edge_type=edge_type, version=dump_version, unstamped=unstamped),
                    partial(_projections.withdraw_stale_relationships, edge_type=edge_type, version=dump_version, unstamped=unstamped),
                )
                deleted, unclaimed, left = deleted + gone, unclaimed + kept, left + stuck
    for unstamped in passes:
        count, _, stuck = await _withdraw_stale(
            partial(_projections.stale_nodes, data_type=data_type, version=dump_version, unstamped=unstamped),
            partial(_projections.withdraw_stale_nodes, data_type=data_type, version=dump_version, unstamped=unstamped),
        )
        withdrawn, left = withdrawn + count, left + stuck

    await _merge_global_stats({"entities_withdrawn": withdrawn, "relationships_withdrawn": deleted + unclaimed})
    if left:
        # Requeueing the signal would only find them again. A block shows in health and ends with the
        # next dump that sweeps to the end, like a refused sweep's.
        incomplete = _projections.RefusalReason.SWEEP_INCOMPLETE
        async with _contract_lock():
            await _write(lambda tx: _projections.refuse_withdrawal(tx, data_type, dump_version, incomplete))
        await _refresh_block_mirror()
        logger.error(
            "❌ The withdrawal sweep did not finish: stale data was found twice and could not be withdrawn",
            data_type=data_type,
            version=dump_version,
            reason=incomplete.value,
            left=left,
            nodes=withdrawn,
            relationships_deleted=deleted,
            relationships_unclaimed=unclaimed,
        )
        return
    if gate is _projections.SweepGate.SWEEP_AND_CLEAR:
        async with _contract_lock():
            cleared = await _write(lambda tx: _projections.lift_contract_block(tx, data_type))
        await _refresh_block_mirror()
        logger.info("✅ A clean dump lifted the stream's withdrawal block", data_type=data_type, version=dump_version, cleared=cleared)
    pruned, _, _ = await _sweep_in_chunks(lambda tx: _projections.prune_applied(tx, data_type, dump_version))
    logger.info(
        "🧹 Withdrew MusicBrainz data the dump no longer has",
        data_type=data_type,
        version=dump_version,
        nodes=withdrawn,
        relationships_deleted=deleted,
        relationships_unclaimed=unclaimed,
        unstamped_included=proven,
        records_applied=applied,
        ledger_pruned=pruned,
    )


def _log_refusal(data_type: str, version: str, reason: str, *, dry_run: bool, **details: Any) -> None:
    message = "❌ MB_WITHDRAWAL=log-only: the withdrawal sweep would be refused" if dry_run else "❌ Refusing the withdrawal sweep"
    logger.error(message, data_type=data_type, version=version, reason=reason, **details)


async def enrich_artist(tx: Any, record: dict[str, Any], stats: dict[str, int] | None = None) -> bool:
    """Enrich an existing Artist node with MusicBrainz metadata."""
    return await _projections.enrich_artist(tx, record, enrichment_stats if stats is None else stats)


async def enrich_label(tx: Any, record: dict[str, Any], stats: dict[str, int] | None = None) -> bool:
    """Enrich an existing Label node with MusicBrainz metadata."""
    return await _projections.enrich_label(tx, record, enrichment_stats if stats is None else stats)


async def enrich_release(tx: Any, record: dict[str, Any], stats: dict[str, int] | None = None) -> bool:
    """Enrich an existing Release node with MusicBrainz metadata."""
    return await _projections.enrich_release(tx, record, enrichment_stats if stats is None else stats)


async def enrich_release_group(tx: Any, record: dict[str, Any], stats: dict[str, int] | None = None) -> bool:
    """Enrich an existing Master node with MusicBrainz release-group metadata."""
    return await _projections.enrich_release_group(tx, record, enrichment_stats if stats is None else stats)


async def create_relationship_edges(
    tx: Any,
    source_discogs_id: str,
    relations: list[dict[str, Any]],
    stats: dict[str, int] | None = None,
) -> None:
    """Create supported MusicBrainz relationship edges between Artist nodes."""
    await _projections.create_relationship_edges(
        tx,
        source_discogs_id,
        relations,
        enrichment_stats if stats is None else stats,
    )


# Processor lookup by data type
PROCESSORS: dict[str, Any] = {
    "artists": enrich_artist,
    "labels": enrich_label,
    "release-groups": enrich_release_group,
    "releases": enrich_release,
}


_TRANSIENT_WRITE_ERRORS = (ServiceUnavailable, SessionExpired, DatabaseUnavailableError)


class _PendingWrite:
    """One delivery waiting for its batch to commit."""

    __slots__ = ("future", "record", "span")

    def __init__(self, record: dict[str, Any], span: Any, future: asyncio.Future[_projections.Match]) -> None:
        self.record = record
        self.span = span
        self.future = future


class WriteBatcher:
    """Coalesce concurrent deliveries of one data type into UNWIND transactions.

    Each caller keeps its own delivery and settles it from its own result: ``submit`` resolves
    to whether that record enriched a Discogs node, or raises what a single-record write would
    have raised. A transient outage fails every member (each is then requeued by the delivery
    classifier). Any other batch failure is replayed record by record in separate transactions,
    so one poison record is rejected alone instead of taking its neighbours with it.
    """

    def __init__(self, data_type: str, enrich_fn: _projections.Projection) -> None:
        self.data_type = data_type
        self.enrich_fn = enrich_fn
        self.pending: list[_PendingWrite] = []
        self.loop: asyncio.AbstractEventLoop | None = None
        self.timer: asyncio.TimerHandle | None = None
        self.flushes: set[asyncio.Task[None]] = set()
        # Held around a commit only when SERIALIZE_FLUSHES is on; batches keep filling meanwhile.
        self.commit_lock = asyncio.Lock()

    async def submit(self, record: dict[str, Any], stats: dict[str, int]) -> bool:
        loop = asyncio.get_running_loop()
        if self.loop is not loop:
            # A new event loop (tests, restart) cannot resume the old loop's timer or tasks.
            self.loop, self.pending, self.timer, self.flushes = loop, [], None, set()
            self.commit_lock = asyncio.Lock()
        future: asyncio.Future[_projections.Match] = loop.create_future()
        self.pending.append(_PendingWrite(record, _delivery_span.get(), future))
        if len(self.pending) >= BATCH_SIZE:
            self._flush_now()
        elif self.timer is None:
            self.timer = loop.call_later(BATCH_LINGER, self._flush_now)
        else:
            # Linger restarts on every arrival so a steady stream coalesces fully.
            self.timer.cancel()
            self.timer = loop.call_later(BATCH_LINGER, self._flush_now)
        match = await future
        stats[match.value] = stats.get(match.value, 0) + 1
        return match is _projections.Match.ENRICHED

    def _flush_now(self) -> None:
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
        batch, self.pending = self.pending[:BATCH_SIZE], self.pending[BATCH_SIZE:]
        if self.pending:
            self.timer = asyncio.get_running_loop().call_later(BATCH_LINGER, self._flush_now)
        batch = [item for item in batch if not item.future.done()]
        if not batch:
            return
        task = asyncio.get_running_loop().create_task(self._write(batch))
        self.flushes.add(task)
        task.add_done_callback(self.flushes.discard)

    async def _write(self, batch: list[_PendingWrite]) -> None:
        try:
            async with self._commit_guard():
                stats = await self._commit(batch)
        except _TRANSIENT_WRITE_ERRORS as error:
            self._fail(batch, error)
        except asyncio.CancelledError:
            self._fail(batch, asyncio.CancelledError())
            raise
        except Exception as error:
            if len(batch) == 1:
                self._fail(batch, error)
            else:
                logger.warning(
                    "⚠️ Batched write failed; replaying records individually",
                    data_type=self.data_type,
                    batch_size=len(batch),
                    error=str(error),
                )
                for item in batch:
                    await self._replay(item)
        else:
            flags, batch_stats = stats
            await _merge_global_stats(batch_stats, entity_keys=False)
            for item, match in zip(batch, flags, strict=True):
                if not item.future.done():
                    item.future.set_result(match)

    def _commit_guard(self) -> Any:
        return self.commit_lock if SERIALIZE_FLUSHES else contextlib.nullcontext()

    @staticmethod
    def _fail(batch: list[_PendingWrite], error: BaseException) -> None:
        for item in batch:
            if not item.future.done():
                item.future.set_exception(error)

    async def _commit(self, batch: list[_PendingWrite]) -> tuple[list[_projections.Match], dict[str, int]]:
        if graph is None:
            raise RuntimeError("Neo4j driver not initialized")
        batch_projection = _projections.BATCH_PROJECTIONS[self.data_type]
        records = [item.record for item in batch]
        outcome: tuple[list[_projections.Match], dict[str, int]] = ([], {})

        # `flush neo4j {entity}` opens OUTSIDE graph.session(...) so the driver wrapper's own
        # `session neo4j` CLIENT span nests inside it rather than around it. The flush *metric*
        # window still measures only the write itself. Every member's CONSUMER span is linked.
        with flush_span(PIPELINE_STORE, self.data_type, links=flush_links(*(item.span for item in batch))) as batch_span:
            async with graph.session(database="neo4j") as session:

                async def tx_fn(tx: Any) -> bool:
                    nonlocal outcome
                    stats = dict.fromkeys(enrichment_stats, 0)
                    current = await _projections.in_current_run(tx, self.data_type, records)
                    flags = await batch_projection(tx, current, stats)
                    await _projections.mark_applied(tx, self.data_type, current)
                    outcome = (flags, stats)
                    return True

                started = time.perf_counter()
                try:
                    await session.execute_write(tx_fn)
                except Exception:
                    _set_span_attribute(batch_span, "outcome", "failed")
                    _record_batch_flush(self.data_type, len(batch), time.perf_counter() - started, "failed")
                    raise
                _set_span_attribute(batch_span, "outcome", "committed")
                _record_batch_flush(self.data_type, len(batch), time.perf_counter() - started, "committed")
        return outcome

    async def _replay(self, item: _PendingWrite) -> None:
        """Write one record alone, so a poison record fails only its own delivery."""
        try:
            if graph is None:
                raise RuntimeError("Neo4j driver not initialized")
            stats = dict.fromkeys(enrichment_stats, 0)
            async with graph.session(database="neo4j") as session:

                async def tx_fn(tx: Any) -> bool:
                    for key in stats:
                        stats[key] = 0
                    current = await _projections.in_current_run(tx, self.data_type, [item.record])
                    written = bool(await self.enrich_fn(tx, current[0], stats))
                    await _projections.mark_applied(tx, self.data_type, current)
                    return written

                await session.execute_write(tx_fn)
            await _merge_global_stats(stats, entity_keys=False)
            if not item.future.done():
                item.future.set_result(_replayed_match(stats))
        except Exception as error:
            if not item.future.done():
                item.future.set_exception(error)


def _replayed_match(stats: dict[str, int]) -> _projections.Match:
    """The outcome of a record written alone, read from the counters its write incremented."""
    for match in (_projections.Match.ENRICHED, _projections.Match.AMBIGUOUS):
        if stats.get(match.value, 0) > 0:
            return match
    return _projections.Match.NO_DISCOGS_MATCH


async def _merge_global_stats(local_stats: dict[str, int], *, entity_keys: bool = True) -> None:
    """Merge counters into the shared dict under the locks that guard it."""
    global _stats_lock
    if _stats_lock is None:
        _stats_lock = asyncio.Lock()
    async with _stats_lock:
        with _stats_thread_lock:
            for key, value in local_stats.items():
                if entity_keys or not key.startswith("entities_"):
                    enrichment_stats[key] += value


_write_batchers: dict[str, WriteBatcher] = {}


def _batcher_for(data_type: str, enrich_fn: _projections.Projection) -> WriteBatcher:
    batcher = _write_batchers.get(data_type)
    if batcher is None or batcher.enrich_fn is not enrich_fn:
        batcher = _write_batchers[data_type] = WriteBatcher(data_type, enrich_fn)
    return batcher


async def _write_single(data_type: str, enrich_fn: _projections.Projection, body: dict[str, Any], local_stats: dict[str, int]) -> None:
    """Write one record in its own transaction (NEO4J_BATCH_MODE=false)."""
    if graph is None:
        raise RuntimeError("Neo4j driver not initialized")
    consumer_span = _delivery_span.get()
    with flush_span(PIPELINE_STORE, data_type, links=flush_links(consumer_span)) as batch_span:
        async with graph.session(database="neo4j") as session:

            async def tx_fn(tx: Any) -> bool:
                for key in local_stats:
                    local_stats[key] = 0
                current = await _projections.in_current_run(tx, data_type, [body])
                written = bool(await enrich_fn(tx, current[0], local_stats))
                await _projections.mark_applied(tx, data_type, current)
                return written

            started = time.perf_counter()
            try:
                await session.execute_write(tx_fn)
            except Exception:
                _set_span_attribute(batch_span, "outcome", "failed")
                _record_batch_flush(data_type, 1, time.perf_counter() - started, "failed")
                raise
            _set_span_attribute(batch_span, "outcome", "committed")
            _record_batch_flush(data_type, 1, time.perf_counter() - started, "committed")


def make_message_handler(data_type: str, enrich_fn: _projections.Projection) -> Any:
    """Create a RabbitMQ message handler for the given data type."""

    destination = catalog_queue_name(WIRE_CONSUMER_NAME, data_type)

    async def handler(message: AbstractIncomingMessage) -> DeliveryResult:
        if shutdown_requested:
            # Leave the delivery UNACKED — never nack(requeue=True) here. The
            # consumer is still subscribed at this point, so a requeue is
            # redelivered within milliseconds and nacked again, in a hot loop that
            # x-delivery-limit never ends. Returning without settling lets the
            # connection close requeue them exactly once, which spends one
            # x-delivery-count.
            logger.debug("🛑 Shutdown requested, leaving message unacked for redelivery")
            return DeliveryResult(Settlement.DEFER, "shutdown")

        async def operation() -> DeliveryResult:
            # What the attempt learned about the delivery before it settled: the record's dump
            # version, and whether it is a control event (which no dead letter is recorded for).
            seen: dict[str, Any] = {"version": None, "control": False}
            try:
                result = await attempt(seen)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if not seen["control"]:
                    if classify_delivery_failure(error) is FailureKind.DETERMINISTIC:
                        # Rejected straight to the dead-letter queue by the classifier.
                        held = await hold_back_sweep(data_type, seen["version"], type(error).__name__)
                        if held is not None:
                            return held
                    elif requeues_spent(message, DEFAULT_MAX_REQUEUES):
                        # common.run_delivery dead-letters this requeue: its budget is spent.
                        await hold_back_sweep(data_type, seen["version"], type(error).__name__, best_effort=True)
                raise
            if seen["control"]:
                return result
            if result.settlement is Settlement.REJECT:
                held = await hold_back_sweep(data_type, seen["version"], result.error_type)
                if held is not None:
                    return held
            elif result.settlement is Settlement.REQUEUE and requeues_spent(message, DEFAULT_MAX_REQUEUES):
                await hold_back_sweep(data_type, seen["version"], result.error_type, best_effort=True)
            return result

        async def attempt(seen: dict[str, Any]) -> DeliveryResult:
            try:
                logger.debug("🔄 Received MusicBrainz message", data_type=data_type)
                body: dict[str, Any] = loads(message.body)
                if not isinstance(body, dict):
                    raise InvalidMessageError(f"message body is a JSON {type(body).__name__}, not an object")
                seen["version"] = _projections.record_dump_version(body)
                seen["control"] = body.get("type") in {"file_complete", "extraction_complete"}

                if await check_file_completion(body, data_type, message):
                    return DeliveryResult(Settlement.ACK, "control")
                seen["control"] = False

                # Records after completion re-arm this type's starvation alarm
                # and invalidate the previous extraction's grace timer.
                completed_files.discard(data_type)
                pending_cancel = consumer_cancel_tasks.pop(data_type, None)
                if pending_cancel is not None:
                    pending_cancel.cancel()

                # Validate required 'id' field — nack with requeue=False to avoid
                # infinite requeue loop for malformed messages (matches brainztableinator).
                if "id" not in body:
                    logger.error("❌ Message missing 'id' field", data_type=data_type)
                    return DeliveryResult(Settlement.REJECT, "failed", "ValidationError")

                data_id: str = body["id"]
                if not data_id:
                    logger.warning("⚠️ Nacking record with empty mbid/id", data_type=data_type)
                    return DeliveryResult(Settlement.REJECT, "failed", "ValidationError")

                # A record without a key the enricher matches on would be acked as unmatched,
                # so a producer that renamed the key would look like a dump linking nothing.
                # Null is a real "no cross-reference"; absence is a contract violation. So is a
                # record without a usable dump_version: it would stamp nothing, and its dump's
                # sweep would withdraw its node.
                missing = missing_match_keys(data_type, body)
                if missing:
                    await persist_contract_violation(data_type, _projections.record_dump_version(body))
                    await _count_contract_violation(data_type)
                    logger.error(
                        "❌ Dead-lettering record missing catalog-event match keys",
                        data_type=data_type,
                        mbid=data_id,
                        missing_keys=missing[:10],
                        missing_count=len(missing),
                    )
                    return DeliveryResult(Settlement.REJECT, "failed", CONTRACT_VIOLATION)

                if graph is None:
                    raise RuntimeError("Neo4j driver not initialized")

                # Behind an extraction_complete still being decided, so the next dump's records
                # cannot change what the signal counts as applied.
                await _wait_for_earlier_signals(data_type)

                # Use local counters inside the transaction to avoid race conditions
                # with concurrent messages mutating the global enrichment_stats dict.
                # We pass local_stats to the enrich function so it writes to a
                # per-message dict instead of the shared global. This avoids the
                # race condition of swapping/restoring the global reference under
                # concurrent message delivery (prefetch=200).
                local_stats: dict[str, int] = {
                    "entities_enriched": 0,
                    "entities_skipped_no_discogs_match": 0,
                    "entities_skipped_ambiguous_match": 0,
                    "relationships_created": 0,
                    "relationships_updated": 0,
                    "relationships_skipped_missing_side": 0,
                }

                if BATCH_MODE:
                    # Concurrent deliveries of this data type share one UNWIND transaction;
                    # this delivery still settles from its own result.
                    await _batcher_for(data_type, enrich_fn).submit(body, local_stats)
                else:
                    await _write_single(data_type, enrich_fn, body, local_stats)

                # Merge local counters into global stats under lock to prevent
                # concurrent handlers from corrupting the shared dict
                await _merge_global_stats(local_stats)

                # entities_enriched vs. entities_skipped_no_discogs_match / _ambiguous_match is
                # exactly the per-message enrich_fn outcome (see enrich_artist/label/release/
                # release_group): a record with no Discogs match, or one of several MusicBrainz
                # entities its dump links to one Discogs id, is deliberately skipped, not an error.
                outcome = "processed" if local_stats["entities_enriched"] > 0 else "skipped"
                return DeliveryResult(Settlement.ACK, outcome)
            except (ServiceUnavailable, SessionExpired, DatabaseUnavailableError) as e:
                logger.warning(
                    f"⚠️ Neo4j unavailable, will retry {data_type} message",
                    error=str(e),
                )
                raise
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if is_deterministic_failure(e):
                    # Redelivering an unchanged record cannot succeed: the classifier rejects it
                    # straight to the dead-letter queue instead of spending the requeue budget.
                    logger.error(
                        f"❌ Rejecting {data_type} MusicBrainz message that cannot succeed on retry",
                        error_type=type(e).__name__,
                        error=str(e),
                    )
                    raise
                logger.error(
                    f"❌ Failed to process {data_type} MusicBrainz message",
                    error=str(e),
                )
                # Unknown failures are requeued. common.run_delivery waits on the outage
                # backoff first, and dead-letters the delivery once its budget is spent.
                # Known database outages escape to the classifier and wait exactly once.
                return DeliveryResult(Settlement.REQUEUE, "failed", type(e).__name__)

        settled, token = _begin_delivery(data_type)
        try:
            return await run_delivery(
                message,
                operation,
                classifier=classify_delivery_failure,
                observer=delivery_observer,
                destination=destination,
                entity=data_type,
                headers=getattr(message, "headers", None),
                wait_before_requeue=wait_before_requeue,
            )
        finally:
            _end_delivery(data_type, settled, token)

    return handler


def _begin_delivery(data_type: str) -> tuple[int, contextvars.Token[int | None]]:
    """Register a delivery as in flight, numbered in arrival order; synchronous, so order holds."""
    global _delivery_sequence
    _delivery_sequence += 1
    number = _delivery_sequence
    _in_flight.setdefault(data_type, {})[number] = asyncio.get_running_loop().create_future()
    return number, _delivery_number.set(number)


def _end_delivery(data_type: str, number: int, token: contextvars.Token[int | None]) -> None:
    future = _in_flight.get(data_type, {}).pop(number, None)
    if future is not None and not future.done():
        future.set_result(None)
    _delivery_number.reset(token)


on_artist_message = make_message_handler("artists", enrich_artist)
on_label_message = make_message_handler("labels", enrich_label)
on_release_group_message = make_message_handler("release-groups", enrich_release_group)
on_release_message = make_message_handler("releases", enrich_release)

# Handler lookup by data type for consumer registration
HANDLERS: dict[str, Any] = {
    "artists": on_artist_message,
    "labels": on_label_message,
    "release-groups": on_release_group_message,
    "releases": on_release_message,
}


async def progress_reporter() -> None:
    """Periodically report processing progress and manage idle mode."""
    global idle_mode

    report_count = 0
    startup_time = time.time()
    last_idle_log = 0.0

    while not shutdown_requested:
        if report_count < 3:
            await asyncio.sleep(10)
        else:
            await asyncio.sleep(30)
        report_count += 1

        if len(completed_files) == len(MUSICBRAINZ_DATA_TYPES):
            continue

        total = sum(message_counts.values())
        current_time = time.time()

        if not idle_mode and total == 0 and (current_time - startup_time) >= STARTUP_IDLE_TIMEOUT:
            idle_mode = True
            last_idle_log = current_time
            logger.info(
                "⏳ No MusicBrainz messages received — entering idle mode",
                startup_idle_timeout=STARTUP_IDLE_TIMEOUT,
            )

        if idle_mode:
            if total > 0:
                idle_mode = False
                logger.info("🔄 Messages detected, resuming normal operation")
            elif (current_time - last_idle_log) >= IDLE_LOG_INTERVAL:
                last_idle_log = current_time
                logger.info(
                    "⏳ Still idle, waiting for MusicBrainz messages",
                    active_consumers=list(consumer_tags.keys()),
                    enrichment_stats=_get_enrichment_stats_snapshot(),
                )
            continue

        if total > 0:
            logger.info(
                "📊 MusicBrainz enrichment progress",
                message_counts=message_counts.copy(),
                enrichment_stats=_get_enrichment_stats_snapshot(),
                active_consumers=list(consumer_tags.keys()),
                completed_files=list(completed_files),
            )


async def periodic_queue_checker() -> None:
    """Periodically check queue health and recover from stuck states."""

    last_full_check = 0.0

    while not shutdown_requested:
        try:
            await asyncio.sleep(STUCK_CHECK_INTERVAL)

            current_time = time.time()

            # Failed cancels need reconciliation even with tags still present
            # and all completion flags set, where starvation alarms are silent.
            if consumer_recovery_requested:
                await _recover_consumers()
                continue

            # Check for stuck state: a missing/never-delivered consumer for an
            # incomplete data type (see _consumer_alarm_types).
            alarm_types = _consumer_alarm_types(current_time)

            if alarm_types:
                logger.warning(
                    "⚠️ Detected stuck state: consumer(s) missing but files not completed. Attempting recovery...",
                    alarm_types=alarm_types,
                    active_consumers=list(consumer_tags.keys()),
                    completed_files=list(completed_files),
                    message_counts=message_counts,
                )
                await _recover_consumers()
                continue

            # Normal idle check
            time_since_last_check = current_time - last_full_check
            if time_since_last_check < QUEUE_CHECK_INTERVAL:
                continue

            if active_connection or len(consumer_tags) > 0:
                continue

            last_full_check = current_time
            logger.info("🔄 Checking all queues for new messages...")
            await _recover_consumers()

        except asyncio.CancelledError:
            logger.info("🛑 Queue checker task cancelled")
            break
        except Exception as e:
            logger.error("❌ Error in periodic queue checker", error=str(e))


async def _recover_consumers() -> None:
    """Recover consumers by reconnecting to RabbitMQ and restarting consumption."""
    global active_connection, active_channel, queues, idle_mode, consumer_watch_started_at, consumer_recovery_requested

    if active_connection or active_channel:
        logger.warning(
            "🔌 Dropping RabbitMQ connection for consumer recovery",
            registered_consumer_tags=connection_consumer_tags.copy(),
            active_consumer_tags=consumer_tags.copy(),
        )
        await close_rabbitmq_connection()
        if active_connection or active_channel:
            return
    for data_type, task in list(consumer_cancel_tasks.items()):
        task.cancel()
        consumer_cancel_tasks.pop(data_type, None)
    consumer_recovery_requested = False

    try:
        temp_connection = await rabbitmq_manager.connect()
        temp_channel = await temp_connection.channel()
    except Exception as e:
        consumer_recovery_requested = True
        logger.error("❌ Failed to connect to RabbitMQ for recovery", error=str(e))
        return

    try:
        queues_with_messages = []
        for data_type in MUSICBRAINZ_DATA_TYPES:
            queue_name = catalog_queue_name(WIRE_CONSUMER_NAME, data_type)

            declared_queue = await temp_channel.declare_queue(name=queue_name, passive=True)

            if declared_queue.declaration_result.message_count > 0:
                queues_with_messages.append((data_type, declared_queue.declaration_result.message_count))

        if queues_with_messages:
            total_messages = sum(count for _, count in queues_with_messages)
            logger.info(f"📬 Found messages in queues, restarting consumers: {queues_with_messages} (total: {total_messages})")

            active_connection = temp_connection
            active_channel = temp_channel
            connection_consumer_tags.clear()
            consumer_watch_started_at = time.time()

            await active_channel.set_qos(prefetch_count=200)

            queues = {}
            for data_type in MUSICBRAINZ_DATA_TYPES:
                queues[data_type] = await declare_stream_queue(active_channel, WIRE_CONSUMER_NAME, data_type)

            # Start consumers for ALL data types lacking one — not just those
            # with a current backlog. A type whose queue was empty at the
            # passive-declare instant still needs a consumer; otherwise messages
            # that arrive later are never consumed, because once active_connection
            # is set and consumer_tags is non-empty both periodic recovery routes
            # are permanently gated off, silently starving that data type.
            pending_counts = dict(queues_with_messages)
            for data_type in MUSICBRAINZ_DATA_TYPES:
                if data_type in queues and data_type not in consumer_tags:
                    handler = HANDLERS.get(data_type)
                    if handler:
                        consumer_tag = await queues[data_type].consume(handler, consumer_tag=f"{SERVICE_NAME}-{data_type}")
                        _register_consumer(data_type, consumer_tag, recovered=True)
                        # Only un-complete a type that actually has a backlog, so
                        # genuinely-finished types stay marked complete.
                        if data_type in pending_counts:
                            completed_files.discard(data_type)
                        last_message_time[data_type] = time.time()
                        logger.info(f"✅ Started consumer for {data_type} (pending: {pending_counts.get(data_type, 0)})")

            logger.info(f"✅ Recovery complete - consumers restarted: {list(consumer_tags.keys())}")
            idle_mode = False
        else:
            logger.info("⏳ No messages in any queue, connection remains closed")
            await temp_channel.close()
            await temp_connection.close()

    except Exception as e:
        consumer_recovery_requested = True
        logger.error("❌ Error during consumer recovery", error=str(e))
        active_connection = temp_connection
        active_channel = temp_channel
        queues = {}
        # Failed teardown retains tags and handles for the next recovery retry.
        await close_rabbitmq_connection()


async def main() -> int:
    """Run the service and return its process exit status.

    0 is a clean (signal-driven) shutdown; 2 means a missing required or invalid setting; 1 means startup gave up, which cli() turns
    into the process exit status so Docker's ``restart: on-failure`` restarts it.
    """
    global config, graph, queues, rabbitmq_manager, active_connection, active_channel, connection_check_task, consumer_watch_started_at
    global startup_complete, startup_task
    global CONSUMER_CANCEL_DELAY, QUEUE_CHECK_INTERVAL, STUCK_CHECK_INTERVAL, STARTUP_IDLE_TIMEOUT, IDLE_LOG_INTERVAL, BATCH_SIZE, BATCH_LINGER
    global WITHDRAWAL_MODE, WITHDRAWAL_MAX_SHARE, WITHDRAWAL_SHARE_FLOOR

    startup_complete = False
    startup_task = "Initializing Neo4j connection"

    # Set up signal handlers for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    setup_logging(SERVICE_NAME, log_file=Path(f"/logs/{SERVICE_NAME}.log"))
    # The public identity, like the logs and health data; OTEL_SERVICE_NAME still overrides it.
    # The version is passed explicitly because the runtime would otherwise look it up as a
    # distribution named after the service, and the distribution is
    # groovemap-musicbrainz-graph-enricher, so service.version would be dropped.
    setup_telemetry(SERVICE_NAME, service_version=__version__)
    # Sampled from the consumer's own running loop, which is the loop every delivery is
    # handled on. Returns None with telemetry off, and shutdown_telemetry() cancels it.
    start_event_loop_monitor()
    logger.info("🚀 Starting GrooveMap musicbrainz-graph-enricher service")

    # Initialize configuration: every numeric setting is validated here, once, with logging up.
    try:
        config = BrainzgraphinatorConfig.from_env()
    except ConfigError as e:
        for problem in e.problems:
            logger.error(f"❌ Invalid setting: {problem}")
        shutdown_telemetry()
        return EXIT_CONFIG_INVALID
    except ValueError as e:
        logger.error("❌ Configuration error", error=str(e))
        shutdown_telemetry()
        return EXIT_STARTUP_FAILED

    CONSUMER_CANCEL_DELAY = config.consumer_cancel_delay
    QUEUE_CHECK_INTERVAL = config.queue_check_interval
    STUCK_CHECK_INTERVAL = config.stuck_check_interval
    STARTUP_IDLE_TIMEOUT = config.startup_idle_timeout
    IDLE_LOG_INTERVAL = config.idle_log_interval
    BATCH_SIZE = config.batch_size
    BATCH_LINGER = config.batch_linger
    WITHDRAWAL_MODE = config.withdrawal
    WITHDRAWAL_MAX_SHARE = config.withdrawal_max_share
    WITHDRAWAL_SHARE_FLOOR = config.withdrawal_share_floor

    # Add startup delay for dependent services
    startup_delay = config.startup_delay
    if startup_delay > 0:
        logger.info(f"⏳ Waiting {startup_delay} seconds for dependent services to start...")
        await asyncio.sleep(startup_delay)

    # Start health server
    health_server = HealthServer(config.health_port, get_health_data)
    health_server.start_background()
    logger.info(f"🏥 Health server started on port {config.health_port}")

    # Initialize async resilient Neo4j driver
    graph = AsyncResilientNeo4jDriver(
        uri=config.neo4j_host,
        auth=(config.neo4j_username, config.neo4j_password),
        max_retries=5,
        **neo4j_security_kwargs(),
    )

    # Test Neo4j connectivity
    try:
        async with graph.session(database="neo4j") as session:
            result = await session.run("RETURN 1 as test")
            await result.single()
            logger.info("✅ Neo4j connectivity verified (async)")
    except Exception as e:
        logger.error("❌ Failed to connect to Neo4j", error=str(e))
        shutdown_telemetry()
        return EXIT_STARTUP_FAILED

    # Before any consumer starts, so no write of this process sees a shared membership.
    try:
        await split_shared_memberships()
    except Exception as e:
        logger.error("❌ Failed to split memberships shared with Discogs", error=str(e))
        shutdown_telemetry()
        return EXIT_STARTUP_FAILED

    # Health reports a persisted withdrawal block from the first answer after a restart, and the
    # applied-record ledger has its key constraint and count index before any record is marked.
    try:
        await ensure_record_ledger()
        await load_contract_state()
    except Exception as e:
        logger.error("❌ Failed to prepare the withdrawal state", error=str(e))
        shutdown_telemetry()
        return EXIT_STARTUP_FAILED
    if WITHDRAWAL_MODE != "true":
        logger.warning("⚠️ The withdrawal sweep is not removing data", mode=WITHDRAWAL_MODE)

    print(STARTUP_BANNER)
    startup_task = "Connecting to RabbitMQ"

    # Initialize resilient RabbitMQ connection manager
    rabbitmq_manager = AsyncResilientRabbitMQ(
        connection_url=config.amqp_connection,
        max_retries=10,
        heartbeat=600,
        connection_attempts=10,
        retry_delay=5.0,
    )

    # Try to connect with retry logic
    max_startup_retries = 5
    startup_retry = 0
    amqp_connection = None

    while startup_retry < max_startup_retries and not shutdown_requested:
        try:
            logger.info(f"🐰 Attempting to connect to RabbitMQ (attempt {startup_retry + 1}/{max_startup_retries})")
            amqp_connection = await rabbitmq_manager.connect()
            active_connection = amqp_connection
            break
        except Exception as e:
            startup_retry += 1
            if startup_retry < max_startup_retries:
                wait_time = min(30, 5 * startup_retry)
                logger.warning(f"⚠️ RabbitMQ connection failed: {e}. Retrying in {wait_time} seconds...")
                await asyncio.sleep(wait_time)
            else:
                logger.error(f"❌ Failed to connect to AMQP broker after {max_startup_retries} attempts: {e}")
                shutdown_telemetry()
                return EXIT_STARTUP_FAILED

    if amqp_connection is None:
        # The retry loop only exits without a connection when a signal arrived mid-startup.
        if shutdown_requested:
            _log_shutdown_request()
            logger.info("🛑 Shutdown requested before the AMQP connection was established")
            shutdown_telemetry()
            return EXIT_OK
        logger.error("❌ No AMQP connection available")
        shutdown_telemetry()
        return EXIT_STARTUP_FAILED

    async with amqp_connection:
        channel = await amqp_connection.channel()
        active_channel = channel

        await channel.set_qos(prefetch_count=200)
        logger.info("🔧 QoS prefetch configured", prefetch_count=200)

        queues = {}
        for data_type in MUSICBRAINZ_DATA_TYPES:
            queues[data_type] = await declare_stream_queue(channel, WIRE_CONSUMER_NAME, data_type)

        # Start consuming from each queue
        startup_task = "Registering consumers"
        connection_consumer_tags.clear()
        consumer_watch_started_at = time.time()
        for data_type in MUSICBRAINZ_DATA_TYPES:
            handler = HANDLERS[data_type]
            consumer_tag = await queues[data_type].consume(handler, consumer_tag=f"{SERVICE_NAME}-{data_type}")
            _register_consumer(data_type, consumer_tag, recovered=False)
            logger.info(f"✅ Started consuming {data_type} MusicBrainz messages")

        startup_complete = True
        logger.info(
            "🚀 musicbrainz-graph-enricher is ready and consuming MusicBrainz messages",
            data_types=MUSICBRAINZ_DATA_TYPES,
        )

        # Start background tasks
        progress_task = asyncio.create_task(progress_reporter())
        connection_check_task = asyncio.create_task(periodic_queue_checker())
        neo4j_probe_task = asyncio.create_task(neo4j_health_probe())

        try:
            while not shutdown_requested:
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            logger.info("🛑 Main loop cancelled")
        finally:
            _log_shutdown_request()
            # Stop new deliveries FIRST, before the multi-second flush/teardown
            # below: a still-subscribed consumer keeps being handed messages it
            # can only leave unacked.
            await cancel_all_consumers()

            progress_task.cancel()
            neo4j_probe_task.cancel()
            if connection_check_task:
                connection_check_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await progress_task
            with contextlib.suppress(asyncio.CancelledError):
                await neo4j_probe_task
            if connection_check_task:
                with contextlib.suppress(asyncio.CancelledError):
                    await connection_check_task

            # Cancel failures leave subscriptions uncertain; bounded transport
            # teardown stops those subscriptions before the context manager exits.
            await close_rabbitmq_connection()
            if graph is not None:
                await graph.close()

            health_server.stop()
            shutdown_telemetry()

            logger.info(
                "✅ musicbrainz-graph-enricher shutdown complete",
                enrichment_stats=enrichment_stats,
            )
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    """Return the command-line parser; its epilog lists every setting, generated from the config definitions."""
    parser = argparse.ArgumentParser(
        prog="musicbrainz-graph-enricher",
        description="GrooveMap MusicBrainz graph enricher. It takes no other arguments: it is configured through the environment.",
        epilog=settings_help(),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return parser


def cli(argv: list[str] | None = None) -> None:
    """Run the async service from a console-script entry point.

    ``--help`` and ``--version`` exit 0 and an unknown argument exits 2 with usage, all before any setup, delay or connection.
    """
    build_parser().parse_args(argv)
    sys.exit(run(main()))


if __name__ == "__main__":
    cli()
