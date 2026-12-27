"""Health reports readiness, not the mere existence of a Neo4j driver object.

`get_health_data()` used to answer `healthy` as soon as `graph` was assigned, which main() does
before the Neo4j connectivity test, before the RabbitMQ retry loop and before any consumer is
registered. With `NEO4J_HOST=bolt://127.0.0.1:9` the endpoint answered `200 healthy` for the
whole 17 s the service spent failing to start, and a Neo4j outage after startup never changed
the answer because health never looked at the database. These tests pin the intended contract:
`starting` (503) until Neo4j has answered and every consumer is registered, and `unhealthy`
while the driver's circuit breaker is open.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from common import AsyncResilientNeo4jDriver, CircuitState, ConnectionEstablishmentError, ExponentialBackoff
from neo4j.exceptions import ServiceUnavailable

import brainzgraphinator.brainzgraphinator as bgmod
from brainzgraphinator.brainzgraphinator import MUSICBRAINZ_DATA_TYPES, get_health_data, main, neo4j_health_probe
from tests.config_doubles import config_double
from tests.neo4j_doubles import neo4j_driver, neo4j_session, neo4j_transaction


IDLE_COUNTS = dict.fromkeys(MUSICBRAINZ_DATA_TYPES, 0)
NO_DELIVERIES = dict.fromkeys(MUSICBRAINZ_DATA_TYPES, 0.0)
ALL_CONSUMERS = {data_type: f"tag-{data_type}" for data_type in MUSICBRAINZ_DATA_TYPES}


@contextlib.contextmanager
def service_state(*, graph: Any, consumers: dict[str, str], started: bool, task: str = "Initializing Neo4j connection") -> Any:
    """Patch the module state get_health_data() reads."""
    with (
        patch.object(bgmod, "graph", graph),
        patch.object(bgmod, "consumer_tags", dict(consumers)),
        patch.object(bgmod, "message_counts", dict(IDLE_COUNTS)),
        patch.object(bgmod, "last_message_time", dict(NO_DELIVERIES)),
        patch.object(bgmod, "completed_files", set()),
        patch.object(bgmod, "consumer_watch_started_at", 0.0),
        patch.object(bgmod, "consumer_recovery_requested", False),
        patch.object(bgmod, "startup_complete", started),
        patch.object(bgmod, "startup_task", task),
    ):
        yield


class TestStartingUntilReady:
    def test_driver_created_but_neo4j_untested_is_starting(self) -> None:
        """The driver exists before its connectivity test: that is not a healthy service."""
        with service_state(graph=neo4j_driver(), consumers={}, started=False):
            data = get_health_data()

        assert data["status"] == "starting"
        assert data["current_task"] == "Initializing Neo4j connection"

    def test_rabbitmq_retry_loop_is_starting(self) -> None:
        """Neo4j answered, but no consumer exists while RabbitMQ is still being retried."""
        with service_state(graph=neo4j_driver(), consumers={}, started=False, task="Connecting to RabbitMQ"):
            data = get_health_data()

        assert data["status"] == "starting"
        assert data["current_task"] == "Connecting to RabbitMQ"

    def test_some_consumers_registered_is_still_starting(self) -> None:
        with service_state(graph=neo4j_driver(), consumers={"artists": "tag-artists"}, started=False, task="Registering consumers"):
            data = get_health_data()

        assert data["status"] == "starting"

    def test_started_service_is_healthy(self) -> None:
        with service_state(graph=neo4j_driver(), consumers=ALL_CONSUMERS, started=True):
            data = get_health_data()

        assert data["status"] == "healthy"
        assert data["neo4j_circuit"] == "closed"

    def test_completed_idle_run_stays_healthy(self) -> None:
        """Readiness is one-shot: consumers cancelled after a completed run are not `starting`."""
        with service_state(graph=neo4j_driver(), consumers={}, started=True), patch.object(bgmod, "completed_files", set(MUSICBRAINZ_DATA_TYPES)):
            data = get_health_data()

        assert data["status"] == "healthy"


class TestCircuitBreaker:
    def test_open_breaker_after_startup_is_unhealthy(self) -> None:
        """A Neo4j outage after startup: consumers are all present, the database is not."""
        with service_state(graph=neo4j_driver(circuit_state=CircuitState.OPEN), consumers=ALL_CONSUMERS, started=True):
            data = get_health_data()

        assert data["status"] == "unhealthy"
        assert data["neo4j_circuit"] == "open"
        assert data["current_task"] == "Neo4j unavailable - circuit breaker open"

    def test_open_breaker_during_startup_is_unhealthy(self) -> None:
        """The evidence run: the connectivity test tripped the breaker before startup finished."""
        with service_state(graph=neo4j_driver(circuit_state=CircuitState.OPEN), consumers={}, started=False):
            data = get_health_data()

        assert data["status"] == "unhealthy"

    def test_half_open_breaker_is_not_reported_as_open(self) -> None:
        """Half-open means a trial call is in flight after the recovery timeout."""
        with service_state(graph=neo4j_driver(circuit_state=CircuitState.HALF_OPEN), consumers=ALL_CONSUMERS, started=True):
            data = get_health_data()

        assert data["status"] == "healthy"
        assert data["neo4j_circuit"] == "half_open"

    def test_no_driver_reports_no_circuit(self) -> None:
        with service_state(graph=None, consumers={}, started=False):
            data = get_health_data()

        assert data["status"] == "starting"
        assert data["neo4j_circuit"] is None


def unreachable_neo4j_driver() -> AsyncResilientNeo4jDriver:
    """A real resilient driver whose every connection attempt fails, with no waiting anywhere."""
    driver = AsyncResilientNeo4jDriver(uri="bolt://127.0.0.1:9", auth=("neo4j", "unused"), max_retries=5)
    driver.backoff = ExponentialBackoff(initial_delay=0, max_delay=0, jitter=False)
    driver.reconnect_cooldown = 0

    async def refuse() -> Any:
        raise ServiceUnavailable("Couldn't connect to 127.0.0.1:9")

    driver.connection_factory = refuse
    return driver


class TestRealDriverBreaker:
    """The wiring against the runtime's own driver and breaker, not a double of them."""

    @pytest.mark.asyncio
    async def test_outage_then_recovery_moves_health_through_the_probe(self) -> None:
        driver = unreachable_neo4j_driver()

        with service_state(graph=driver, consumers=ALL_CONSUMERS, started=True):
            assert get_health_data()["status"] == "healthy"

            with pytest.raises(ConnectionEstablishmentError):
                await driver.get_connection()

            assert driver.circuit_breaker.state is CircuitState.OPEN
            assert get_health_data()["status"] == "unhealthy"

            # Neo4j comes back. Only a checkout reaches the breaker, which the idle-time probe makes.
            live = MagicMock()
            live.close = AsyncMock()

            async def connect() -> Any:
                return live

            async def answers(_connection: Any) -> bool:
                return True

            driver.connection_factory = connect
            driver.connection_test = answers
            driver.circuit_breaker.config.recovery_timeout = 0

            with (
                patch.object(bgmod, "shutdown_requested", False),
                patch.object(bgmod, "NEO4J_PROBE_INTERVAL", 0),
            ):
                probe = asyncio.create_task(neo4j_health_probe())
                try:
                    async with asyncio.timeout(5):
                        while driver.circuit_breaker.state is not CircuitState.CLOSED:
                            await asyncio.sleep(0.01)
                finally:
                    probe.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await probe

            assert get_health_data()["status"] == "healthy"


class TestNeo4jHealthProbe:
    @pytest.mark.asyncio
    async def test_probe_checks_out_the_driver_and_survives_failures(self) -> None:
        driver = neo4j_driver()
        calls = 0

        async def get_connection() -> Any:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionEstablishmentError("AsyncNeo4j: Failed to establish connection after 5 attempts")
            bgmod.shutdown_requested = True
            return MagicMock()

        driver.get_connection.side_effect = get_connection

        with (
            patch.object(bgmod, "graph", driver),
            patch.object(bgmod, "shutdown_requested", False),
            patch.object(bgmod, "NEO4J_PROBE_INTERVAL", 0),
            patch.object(bgmod, "logger") as logger,
        ):
            async with asyncio.timeout(5):
                await neo4j_health_probe()

        assert calls == 2
        logger.warning.assert_called_once()


class TestMainHealthAtEachStartupStep:
    """Health observed from inside main() at each startup step, as the HTTP thread would see it."""

    @pytest.mark.asyncio
    @patch("brainzgraphinator.brainzgraphinator.signal.signal")
    @patch("brainzgraphinator.brainzgraphinator.setup_logging")
    @patch("brainzgraphinator.brainzgraphinator.HealthServer")
    @patch("brainzgraphinator.brainzgraphinator.BrainzgraphinatorConfig.from_env")
    @patch("brainzgraphinator.brainzgraphinator.AsyncResilientNeo4jDriver")
    @patch("brainzgraphinator.brainzgraphinator.AsyncResilientRabbitMQ")
    async def test_starting_until_every_consumer_is_registered(
        self,
        mock_rabbitmq_class: MagicMock,
        mock_neo4j_class: MagicMock,
        mock_from_env: MagicMock,
        mock_health_server: MagicMock,
        _mock_setup_logging: MagicMock,
        _mock_signal: MagicMock,
    ) -> None:
        observed: list[tuple[str, str, str]] = []

        def observe(step: str) -> None:
            data = get_health_data()
            observed.append((step, data["status"], data["current_task"]))

        mock_health_server.return_value = MagicMock()
        mock_from_env.return_value = config_double(neo4j_host="bolt://localhost:7687", amqp_connection="amqp://localhost/")

        session = neo4j_session(health_record={"test": 1}, transaction=neo4j_transaction())
        connectivity_result = session.run.return_value

        async def run_connectivity_test(*_args: Any, **_kwargs: Any) -> Any:
            observe("neo4j-test")
            return connectivity_result

        session.run.side_effect = run_connectivity_test
        mock_neo4j_class.return_value = neo4j_driver(session=session)

        connection = AsyncMock()
        connection.__aenter__.return_value = connection
        connection.__aexit__.return_value = None
        channel = AsyncMock()
        connection.channel = AsyncMock(return_value=channel)
        attempts = 0

        async def connect() -> Any:
            nonlocal attempts
            attempts += 1
            observe(f"amqp-attempt-{attempts}")
            if attempts == 1:
                raise ConnectionError("RabbitMQ connection refused")
            return connection

        rabbitmq = MagicMock()
        rabbitmq.connect = AsyncMock(side_effect=connect)
        mock_rabbitmq_class.return_value = rabbitmq

        queue = AsyncMock()

        async def consume(_handler: Any, consumer_tag: str) -> str:
            observe(f"consume-{consumer_tag}")
            return consumer_tag

        queue.consume.side_effect = consume
        real_sleep = asyncio.sleep

        async def no_wait(seconds: float) -> None:
            await real_sleep(0)
            if seconds == 1 and observed[-1][0] != "main-loop":
                observe("main-loop")
                bgmod.shutdown_requested = True

        with (
            patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
            patch.object(bgmod, "shutdown_requested", False),
            patch.object(bgmod, "graph", None),
            patch.object(bgmod, "consumer_tags", {}),
            patch.object(bgmod, "connection_consumer_tags", {}),
            patch.object(bgmod, "message_counts", dict(IDLE_COUNTS)),
            patch.object(bgmod, "last_message_time", dict(NO_DELIVERIES)),
            patch.object(bgmod, "completed_files", set()),
            patch.object(bgmod, "consumer_watch_started_at", 0.0),
            patch.object(bgmod, "split_shared_memberships", AsyncMock(side_effect=lambda: observe("split") or 0)),
            patch.object(bgmod, "ensure_record_ledger", AsyncMock(side_effect=lambda: observe("ledger"))),
            patch.object(bgmod, "declare_stream_queue", AsyncMock(return_value=queue)),
            patch.object(bgmod, "cancel_all_consumers", AsyncMock()),
            patch.object(bgmod, "close_rabbitmq_connection", AsyncMock()),
            patch.object(bgmod, "progress_reporter", AsyncMock()),
            patch.object(bgmod, "periodic_queue_checker", AsyncMock()),
            patch.object(bgmod, "neo4j_health_probe", AsyncMock()),
            patch("brainzgraphinator.brainzgraphinator.asyncio.sleep", no_wait),
            patch.object(bgmod, "logger"),
        ):
            assert await main() == bgmod.EXIT_OK

        before_ready = [entry for entry in observed if entry[0] != "main-loop"]
        assert [step for step, _, _ in before_ready] == [
            "neo4j-test",
            "split",
            "ledger",
            "amqp-attempt-1",
            "amqp-attempt-2",
            *(f"consume-musicbrainz-graph-enricher-{data_type}" for data_type in MUSICBRAINZ_DATA_TYPES),
        ]
        assert {status for _, status, _ in before_ready} == {"starting"}
        tasks = {step: task for step, _, task in before_ready}
        assert tasks["neo4j-test"] == "Initializing Neo4j connection"
        assert tasks["amqp-attempt-1"] == "Connecting to RabbitMQ"
        assert observed[-1][:2] == ("main-loop", "healthy")
