"""Contract tests for the shared single-delivery settlement boundary."""

from __future__ import annotations

import asyncio
import json
import re
import tomllib
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from common import DEFAULT_MAX_REQUEUES, MIN_PACED_WAIT_S, DeliveryResult, OutageBackoff, Settlement
from common.outage_backoff import DEFAULT_INITIAL_DELAY
from meteorjson import dumps
from neo4j.exceptions import Neo4jError, ServiceUnavailable

import brainzgraphinator.brainzgraphinator as service
from tests.neo4j_doubles import neo4j_transaction


RUNTIME_REVISION = "a7d41d06190426cb0394cc72a5a48cb9ae63c73f"
ROOT = Path(__file__).parent.parent


class StrictDelivery:
    """A broker fake that makes a second terminal operation impossible to hide."""

    def __init__(self, body: bytes, *, fail_settlement: bool = False) -> None:
        self.body = body
        self.headers: dict[str, Any] = {}
        self.settlements: list[tuple[str, bool | None]] = []
        self.fail_settlement = fail_settlement

    def _record(self, operation: str, requeue: bool | None) -> None:
        if self.settlements:
            raise AssertionError("delivery was settled more than once")
        self.settlements.append((operation, requeue))
        if self.fail_settlement:
            raise RuntimeError("broker settlement failed")

    async def ack(self) -> None:
        self._record("ack", None)

    async def nack(self, *, requeue: bool) -> None:
        self._record("nack", requeue)


def _writing_driver(result: object | BaseException = True) -> MagicMock:
    """A driver whose record writes succeed, or raise `result`; withdrawal-state writes always succeed.

    A record Neo4j rejects still leaves the database able to record that its stream dead-lettered it.
    """
    driver = MagicMock()
    session = AsyncMock()
    driver.session.return_value.__aenter__ = AsyncMock(return_value=session)
    driver.session.return_value.__aexit__ = AsyncMock(return_value=False)

    async def execute_write(function: Any) -> Any:
        transaction = neo4j_transaction()
        if isinstance(result, BaseException):
            succeed = transaction.run.return_value

            async def run(query: str, **_parameters: Any) -> Any:
                if service._projections.CONTRACT_STATE_LABEL in query:
                    return succeed
                raise result

            transaction.run.side_effect = run
        return await function(transaction)

    session.execute_write.side_effect = execute_write
    return driver


@pytest.mark.asyncio
async def test_strict_delivery_ack(sample_artist_record: dict[str, Any]) -> None:
    delivery = StrictDelivery(dumps(sample_artist_record))
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver()),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result.settlement is Settlement.ACK
    assert delivery.settlements == [("ack", None)]


@pytest.mark.asyncio
async def test_strict_delivery_rejects_missing_id() -> None:
    delivery = StrictDelivery(dumps({"mbid": "missing-id", "dump_version": "20261201"}))
    with patch.object(service, "shutdown_requested", False), patch.object(service, "graph", _writing_driver()):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.REJECT, "failed", "ValidationError")
    assert delivery.settlements == [("nack", False)]
    # Recorded before the reject: the record never stamps its node, so its dump must not sweep.
    assert service._violation_persisted == {("artists", "20261201")}
    assert service.dead_lettered["artists"] == 1


def server_error(code: str) -> Neo4jError:
    """A Neo4j error as the driver builds it from a server FAILURE message with this code."""
    return Neo4jError._hydrate_neo4j(code=code, message="rejected by test server")


@pytest.mark.asyncio
async def test_strict_delivery_paces_an_unknown_failure_before_requeue(sample_artist_record: dict[str, Any]) -> None:
    delivery = StrictDelivery(dumps(sample_artist_record))
    wait = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver(RuntimeError("unexpected"))),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.REQUEUE, "failed", "RuntimeError")
    assert delivery.settlements == [("nack", True)]
    wait.assert_awaited_once()


@pytest.mark.parametrize(
    ("body", "error_type"),
    [
        (b"not-json", "JSONDecodeError"),
        (b'{"id": "truncated', "JSONDecodeError"),
        (b"[]", "InvalidMessageError"),
        (b'["id"]', "InvalidMessageError"),
        (b'"id"', "InvalidMessageError"),
        (b"42", "InvalidMessageError"),
        (b"null", "InvalidMessageError"),
    ],
)
@pytest.mark.asyncio
async def test_an_unparseable_or_non_object_body_is_dead_lettered_on_first_delivery(body: bytes, error_type: str) -> None:
    """No redelivery can repair the bytes, so the record goes to the dead-letter queue unpaced."""
    delivery = StrictDelivery(body)
    wait = AsyncMock()
    graph = _writing_driver()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", graph),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.REJECT, "deterministic", error_type)
    assert delivery.settlements == [("nack", False)]
    wait.assert_not_awaited()
    # The stream is known from the queue; the dump is not, so the next signal of the stream is blocked.
    assert service._violation_persisted == {("artists", None)}
    assert service.contract_blocked_streams == {"artists"}
    assert service.dead_lettered["artists"] == 1


@pytest.mark.parametrize(
    ("code", "error_type"),
    [
        ("Neo.ClientError.Statement.TypeError", "CypherTypeError"),
        ("Neo.ClientError.Statement.ArgumentError", "ClientError"),
        ("Neo.ClientError.Schema.ConstraintValidationFailed", "ConstraintError"),
    ],
)
@pytest.mark.asyncio
async def test_a_value_neo4j_rejects_is_dead_lettered_on_first_delivery(sample_artist_record: dict[str, Any], code: str, error_type: str) -> None:
    delivery = StrictDelivery(dumps(sample_artist_record))
    wait = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver(server_error(code))),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.REJECT, "deterministic", error_type)
    assert delivery.settlements == [("nack", False)]
    wait.assert_not_awaited()
    assert service._violation_persisted == {("artists", sample_artist_record["dump_version"])}


@pytest.mark.parametrize(
    "code",
    [
        # Neo4j TransientError: the server says a retry can succeed.
        "Neo.TransientError.Transaction.DeadlockDetected",
        "Neo.TransientError.General.MemoryPoolOutOfMemoryError",
        # Client errors about the server or session, not the record: they clear without it changing.
        "Neo.ClientError.Security.Unauthorized",
        "Neo.ClientError.Security.Forbidden",
        "Neo.ClientError.Security.TokenExpired",
        "Neo.ClientError.Database.DatabaseNotFound",
        "Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration",
        "Neo.ClientError.Cluster.NotALeader",
    ],
)
@pytest.mark.asyncio
async def test_a_transient_or_operational_neo4j_error_keeps_the_paced_requeue(sample_artist_record: dict[str, Any], code: str) -> None:
    error = server_error(code)
    delivery = StrictDelivery(dumps(sample_artist_record))
    wait = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver(error)),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.REQUEUE, "failed", type(error).__name__)
    assert delivery.settlements == [("nack", True)]
    wait.assert_awaited_once()


@pytest.mark.parametrize(
    ("handouts", "expected"),
    [
        (DEFAULT_MAX_REQUEUES - 1, ("nack", True)),
        (DEFAULT_MAX_REQUEUES, ("nack", False)),
    ],
)
@pytest.mark.asyncio
async def test_a_delivery_that_keeps_failing_is_dead_lettered_at_the_requeue_budget(
    handouts: int, expected: tuple[str, bool], sample_artist_record: dict[str, Any]
) -> None:
    """The broker never spends x-delivery-limit on a nack, so this budget is what ends a poison record.

    The runtime grants it only to a requeue whose wait really took MIN_PACED_WAIT_S, so the wait
    here is a real one: this proves the service's own pacing earns the budget.
    """
    delivery = StrictDelivery(dumps(sample_artist_record))
    delivery.headers = {"x-acquired-count": handouts}
    backoff = OutageBackoff("test", initial_delay=MIN_PACED_WAIT_S + 0.05, max_delay=MIN_PACED_WAIT_S + 0.05)
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver(RuntimeError("unexpected"))),
        patch.object(service, "outage_backoff", backoff),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert delivery.settlements == [expected]
    assert result.outcome == ("failed" if expected[1] else "redelivery_exhausted")
    # Only the requeue that is dead-lettered records the dead letter, and it does so first.
    assert service._violation_persisted == (set() if expected[1] else {("artists", sample_artist_record["dump_version"])})


def test_the_production_backoff_is_paced_enough_to_earn_the_requeue_budget() -> None:
    assert DEFAULT_INITIAL_DELAY >= MIN_PACED_WAIT_S


@pytest.mark.asyncio
async def test_strict_delivery_throttles_known_outage_once(sample_artist_record: dict[str, Any]) -> None:
    delivery = StrictDelivery(dumps(sample_artist_record))
    wait = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver(ServiceUnavailable("down"))),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.REQUEUE, "transient", "ServiceUnavailable")
    assert delivery.settlements == [("nack", True)]
    wait.assert_awaited_once()


@pytest.mark.asyncio
async def test_strict_delivery_defers_shutdown_without_observation() -> None:
    delivery = StrictDelivery(b"__not_even_read__")
    observer = MagicMock()
    with (
        patch.object(service, "shutdown_requested", True),
        patch.object(service, "delivery_observer", observer),
    ):
        result = await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.DEFER, "shutdown")
    assert delivery.settlements == []
    observer.consume.assert_not_called()
    observer.settled.assert_not_called()


@pytest.mark.asyncio
async def test_cancelled_delivery_has_no_settlement_wait_classification_or_failure_observation(
    sample_artist_record: dict[str, Any],
) -> None:
    delivery = StrictDelivery(dumps(sample_artist_record))
    classifier = MagicMock(wraps=service.classify_delivery_failure)
    wait = AsyncMock()
    settled = MagicMock(wraps=service.delivery_observer.settled)
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver(asyncio.CancelledError())),
        patch.object(service, "classify_delivery_failure", classifier),
        patch.object(service.outage_backoff, "wait", wait),
        patch.object(service.delivery_observer, "settled", settled),
        pytest.raises(asyncio.CancelledError),
    ):
        await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert delivery.settlements == []
    classifier.assert_not_called()
    wait.assert_not_awaited()
    settled.assert_not_called()


@pytest.mark.asyncio
async def test_settlement_failure_is_visible_and_never_retried(sample_artist_record: dict[str, Any]) -> None:
    delivery = StrictDelivery(dumps(sample_artist_record), fail_settlement=True)
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver()),
        pytest.raises(RuntimeError, match="broker settlement failed"),
    ):
        await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert delivery.settlements == [("ack", None)]


def test_shared_batch_runtime_is_not_a_musicbrainz_dependency() -> None:
    package_source = "\n".join(path.read_text() for path in (ROOT / "brainzgraphinator").glob("*.py"))
    assert "common.batch" not in package_source


def test_only_shared_runner_performs_terminal_delivery_calls() -> None:
    source = (ROOT / "brainzgraphinator" / "brainzgraphinator.py").read_text()
    assert "message.ack(" not in source
    assert "message.nack(" not in source
    assert "run_delivery(" in source


def test_manifest_and_lock_pin_the_same_reviewed_runtime_revision() -> None:
    pyproject = (ROOT / "pyproject.toml").read_text()
    lock = (ROOT / "uv.lock").read_text()
    manifest_pin = re.search(r'groovemap-runtime = \{ git = "[^"]+", rev = "([0-9a-f]{40})" \}', pyproject)
    lock_pins = set(re.findall(r"python-libraries\.git\?rev=([0-9a-f]{40})", lock))

    assert manifest_pin is not None
    assert manifest_pin.group(1) == RUNTIME_REVISION
    assert lock_pins == {RUNTIME_REVISION}


def test_dependency_line_source_rev_contract_and_lock_name_one_runtime_release() -> None:
    """The image build refuses a dependency line that disagrees with the source rev, and `just check` builds no image."""
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    consumer = json.loads((ROOT / "contracts/persistence/v1/consumer-runtime.json").read_text())["application_runtime"]
    (line,) = [line for line in pyproject["project"]["dependencies"] if line.startswith("groovemap-runtime")]
    version = re.fullmatch(r"groovemap-runtime\[[a-z0-9,]+\]==(\d+\.\d+\.\d+)", line)
    (locked,) = [package for package in lock["package"] if package["name"] == "groovemap-runtime"]

    assert version is not None
    assert version.group(1) == consumer["tested_version"] == locked["version"]
    assert pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]["rev"] == consumer["tested_commit"] == RUNTIME_REVISION
    assert locked["source"]["git"].endswith(f"?rev={RUNTIME_REVISION}#{RUNTIME_REVISION}")


@pytest.mark.asyncio
async def test_a_long_outage_settles_every_delivery_however_many_fail_in_a_row(sample_artist_record: dict[str, Any]) -> None:
    """The shared backoff used to overflow at the 1025th consecutive failure and leave that delivery unsettled.

    Every delivery goes through the service's own handler and the production `OutageBackoff`, with only
    the sleep stubbed. Each must be requeued, and the wait must stay at the cap once it is reached.
    """
    backoff = OutageBackoff(service.SERVICE_NAME)
    sleeps: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    deliveries = [StrictDelivery(dumps(sample_artist_record)) for _ in range(1100)]
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", _writing_driver(ServiceUnavailable("down"))),
        patch.object(service, "outage_backoff", backoff),
        patch("common.outage_backoff.asyncio.sleep", record_sleep),
    ):
        for delivery in deliveries:
            await service.on_artist_message(delivery)  # type: ignore[arg-type]

    assert [delivery.settlements for delivery in deliveries] == [[("nack", True)]] * 1100
    assert len(sleeps) == 1100
    assert set(sleeps[-100:]) == {backoff.max_delay}
    assert backoff.consecutive_failures == 1100
