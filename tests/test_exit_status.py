"""Process exit status of the cli entry point: startup give-up exits 1, clean shutdown exits 0."""

import signal
import sys
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import __version__
from brainzgraphinator.config import OTHER_SETTINGS, SETTINGS
from tests.config_doubles import config_double
from tests.neo4j_doubles import neo4j_driver, neo4j_session, neo4j_transaction


if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

REQUIRED_ENV = {"NEO4J_HOST": "localhost", "NEO4J_USERNAME": "neo4j", "NEO4J_PASSWORD": "pw"}


@pytest.fixture(autouse=True)
def startup_harness(monkeypatch: pytest.MonkeyPatch) -> Iterator[MagicMock]:
    """Stub process-level side effects; yield the shutdown_telemetry mock."""
    monkeypatch.setattr(service, "shutdown_requested", False)
    monkeypatch.setattr(service, "STARTUP_BANNER", "")
    monkeypatch.setenv("STARTUP_DELAY", "0")
    monkeypatch.setattr(sys, "argv", ["musicbrainz-graph-enricher"])
    for name in ("NEO4J_HOST", "NEO4J_USERNAME", "NEO4J_PASSWORD", "HEALTH_PORT"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(f"{name}_FILE", raising=False)
    with (
        patch.object(service.signal, "signal"),
        patch.object(service, "setup_logging"),
        patch.object(service, "setup_telemetry"),
        patch.object(service, "start_event_loop_monitor"),
        patch.object(service, "HealthServer", return_value=MagicMock()),
        patch.object(service.asyncio, "sleep", AsyncMock(return_value=None)),
        patch.object(service, "shutdown_telemetry") as shutdown_telemetry,
    ):
        yield shutdown_telemetry


def _run_cli() -> int:
    with pytest.raises(SystemExit) as exit_info:
        service.cli()
    assert isinstance(exit_info.value.code, int)
    return exit_info.value.code


def test_missing_required_env_exits_2_before_the_startup_delay(
    monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("STARTUP_DELAY", "5")
    with patch.object(service, "logger") as log:
        assert _run_cli() == 2
    service.asyncio.sleep.assert_not_called()  # type: ignore[attr-defined]
    lines = [call.args[0] for call in log.error.call_args_list]
    assert len(lines) == 1
    assert "Missing required environment variables: NEO4J_HOST, NEO4J_USERNAME, NEO4J_PASSWORD" in lines[0]
    assert "Traceback" not in capsys.readouterr().err
    startup_harness.assert_called_once()


def test_missing_and_bad_numeric_settings_are_reported_together(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEO4J_HOST", "localhost")
    monkeypatch.setenv("STARTUP_DELAY", "abc")
    with patch.object(service, "logger") as log:
        assert _run_cli() == 2
    lines = " ".join(call.args[0] for call in log.error.call_args_list)
    assert "NEO4J_USERNAME, NEO4J_PASSWORD" in lines
    assert "STARTUP_DELAY" in lines
    service.asyncio.sleep.assert_not_called()  # type: ignore[attr-defined]


def test_unreadable_secret_file_exits_2(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name, value in REQUIRED_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("NEO4J_PASSWORD_FILE", str(tmp_path / "absent"))
    assert _run_cli() == 2


def _run_args(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["musicbrainz-graph-enricher", *args])
    with pytest.raises(SystemExit) as exit_info:
        service.cli()
    assert isinstance(exit_info.value.code, int)
    return exit_info.value.code


def test_help_lists_every_setting_and_never_starts(
    monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with patch.object(service, "main") as main:
        assert _run_args(monkeypatch, "--help") == 0
    main.assert_not_called()
    service.asyncio.sleep.assert_not_called()  # type: ignore[attr-defined]
    startup_harness.assert_not_called()
    out = capsys.readouterr().out
    assert "usage: musicbrainz-graph-enricher" in out
    for setting in (*SETTINGS, *OTHER_SETTINGS):
        assert setting.name in out
        assert setting.meaning in out
        if setting.default is not None:
            assert f"default {setting.default}" in out


def test_version_prints_the_package_version_and_never_starts(
    monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with patch.object(service, "main") as main:
        assert _run_args(monkeypatch, "--version") == 0
    main.assert_not_called()
    startup_harness.assert_not_called()
    assert capsys.readouterr().out.strip() == f"musicbrainz-graph-enricher {__version__}"


def test_unknown_argument_exits_2_with_usage(monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock, capsys: pytest.CaptureFixture[str]) -> None:
    with patch.object(service, "main") as main:
        assert _run_args(monkeypatch, "--bogus") == 2
    main.assert_not_called()
    startup_harness.assert_not_called()
    assert "usage: musicbrainz-graph-enricher" in capsys.readouterr().err


def test_invalid_health_port_exits_2(monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock) -> None:
    for name, value in REQUIRED_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("HEALTH_PORT", "abc")
    assert _run_cli() == 2
    startup_harness.assert_called_once()


def test_neo4j_unreachable_exits_1(monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock) -> None:
    for name, value in REQUIRED_ENV.items():
        monkeypatch.setenv(name, value)
    session = MagicMock()
    session.__aenter__ = AsyncMock(side_effect=OSError("neo4j down"))
    session.__aexit__ = AsyncMock(return_value=None)
    driver = MagicMock()
    driver.session.return_value = session
    with patch.object(service, "AsyncResilientNeo4jDriver", return_value=driver):
        assert _run_cli() == 1
    startup_harness.assert_called_once()


@pytest.mark.parametrize("name", ["NEO4J_TLS_ENABLED", "NEO4J_TLS_VERIFY"])
def test_an_unrecognised_neo4j_tls_value_stops_startup_before_any_connection(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """The runtime used to ignore a value such as `enable` and leave Bolt in plaintext; it now refuses it."""
    for key, value in REQUIRED_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("NEO4J_TLS_ENABLED", "true" if name == "NEO4J_TLS_VERIFY" else "enable")
    monkeypatch.setenv("NEO4J_TLS_VERIFY", "tru" if name == "NEO4J_TLS_VERIFY" else "true")
    with (
        patch.object(service, "AsyncResilientNeo4jDriver") as driver,
        pytest.raises(ValueError, match=name),
    ):
        service.cli()
    driver.assert_not_called()


def test_neo4j_tls_on_now_encrypts_bolt(monkeypatch: pytest.MonkeyPatch) -> None:
    """`NEO4J_TLS_ENABLED=on` used to be ignored; the driver is now built encrypted, verifying the certificate."""
    for key, value in REQUIRED_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("NEO4J_TLS_ENABLED", "on")
    monkeypatch.delenv("NEO4J_TLS_VERIFY", raising=False)
    session = MagicMock()
    session.__aenter__ = AsyncMock(side_effect=OSError("neo4j down"))
    session.__aexit__ = AsyncMock(return_value=None)
    driver = MagicMock()
    driver.session.return_value = session
    with patch.object(service, "AsyncResilientNeo4jDriver", return_value=driver) as build:
        assert _run_cli() == 1
    assert build.call_args.kwargs["encrypted"] is True
    assert type(build.call_args.kwargs["trusted_certificates"]).__name__ == "TrustSystemCAs"


def _healthy_config_and_neo4j() -> tuple[MagicMock, Any]:
    return config_double(), neo4j_driver(session=neo4j_session(health_record={"test": 1}, transaction=neo4j_transaction()))


def test_amqp_retries_exhausted_exits_1(startup_harness: MagicMock) -> None:
    config, driver = _healthy_config_and_neo4j()
    manager = MagicMock(connect=AsyncMock(side_effect=OSError("broker down")))
    with (
        patch.object(service.BrainzgraphinatorConfig, "from_env", return_value=config),
        patch.object(service, "AsyncResilientNeo4jDriver", return_value=driver),
        patch.object(service, "AsyncResilientRabbitMQ", return_value=manager),
    ):
        assert _run_cli() == 1
    assert manager.connect.await_count == 5
    startup_harness.assert_called_once()


def test_no_amqp_connection_without_signal_exits_1(startup_harness: MagicMock) -> None:
    config, driver = _healthy_config_and_neo4j()
    manager = MagicMock(connect=AsyncMock(return_value=None))
    with (
        patch.object(service.BrainzgraphinatorConfig, "from_env", return_value=config),
        patch.object(service, "AsyncResilientNeo4jDriver", return_value=driver),
        patch.object(service, "AsyncResilientRabbitMQ", return_value=manager),
    ):
        assert _run_cli() == 1
    startup_harness.assert_called_once()


def test_signal_during_amqp_connect_exits_0(startup_harness: MagicMock) -> None:
    config, driver = _healthy_config_and_neo4j()

    async def connect() -> None:
        service.signal_handler(signal.SIGTERM, None)
        raise OSError("interrupted")

    manager = MagicMock(connect=connect)
    with (
        patch.object(service.BrainzgraphinatorConfig, "from_env", return_value=config),
        patch.object(service, "AsyncResilientNeo4jDriver", return_value=driver),
        patch.object(service, "AsyncResilientRabbitMQ", return_value=manager),
    ):
        assert _run_cli() == 0
    startup_harness.assert_called_once()


def test_clean_signal_shutdown_exits_0(monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock) -> None:
    for name in ("consumer_tags", "connection_consumer_tags", "queues"):
        monkeypatch.setattr(service, name, {})
    monkeypatch.setattr(service, "consumer_cancel_tasks", {})
    tags: list[str] = []

    async def consume(_handler: Any, *, consumer_tag: str) -> str:
        tags.append(consumer_tag)
        if len(tags) == len(service.MUSICBRAINZ_DATA_TYPES):
            service.signal_handler(signal.SIGTERM, None)
        return consumer_tag

    queue = AsyncMock(consume=consume, cancel=AsyncMock(return_value=None))
    channel = AsyncMock()
    channel.declare_queue.return_value = queue
    connection = AsyncMock()
    connection.channel.return_value = channel
    manager = AsyncMock()
    manager.connect.return_value = connection
    config, driver = _healthy_config_and_neo4j()
    with (
        patch.object(service.BrainzgraphinatorConfig, "from_env", return_value=config),
        patch.object(service, "AsyncResilientNeo4jDriver", return_value=driver),
        patch.object(service, "AsyncResilientRabbitMQ", return_value=manager),
    ):
        assert _run_cli() == 0
    startup_harness.assert_called_once()


NUMERIC_SETTINGS = (
    "HEALTH_PORT",
    "STARTUP_DELAY",
    "CONSUMER_CANCEL_DELAY",
    "QUEUE_CHECK_INTERVAL",
    "STUCK_CHECK_INTERVAL",
    "STARTUP_IDLE_TIMEOUT",
    "IDLE_LOG_INTERVAL",
    "NEO4J_BATCH_SIZE",
    "NEO4J_BATCH_LINGER",
)


@pytest.fixture
def required_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in REQUIRED_ENV.items():
        monkeypatch.setenv(name, value)
    for name in NUMERIC_SETTINGS:
        monkeypatch.delenv(name, raising=False)


@pytest.mark.usefixtures("required_env")
@pytest.mark.parametrize("name", NUMERIC_SETTINGS)
@pytest.mark.parametrize("bad", ["5m", "abc", "", "-1", "nan"])
def test_bad_numeric_setting_exits_2_naming_it(
    name: str, bad: str, monkeypatch: pytest.MonkeyPatch, startup_harness: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv(name, bad)
    with patch.object(service, "logger") as log:
        assert _run_cli() == 2
    lines = [call.args[0] for call in log.error.call_args_list]
    assert len(lines) == 1
    assert name in lines[0]
    assert repr(bad) in lines[0]
    assert "expected" in lines[0]
    assert "Traceback" not in capsys.readouterr().err
    startup_harness.assert_called_once()


@pytest.mark.usefixtures("required_env")
def test_every_bad_numeric_setting_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONSUMER_CANCEL_DELAY", "5m")
    monkeypatch.setenv("STARTUP_DELAY", "abc")
    monkeypatch.setenv("HEALTH_PORT", "70000")
    with patch.object(service, "logger") as log:
        assert _run_cli() == 2
    lines = [call.args[0] for call in log.error.call_args_list]
    assert [name for name in ("CONSUMER_CANCEL_DELAY", "STARTUP_DELAY", "HEALTH_PORT") if any(name in line for line in lines)] == [
        "CONSUMER_CANCEL_DELAY",
        "STARTUP_DELAY",
        "HEALTH_PORT",
    ]
    assert len(lines) == 3


@pytest.mark.usefixtures("required_env")
def test_good_numeric_settings_are_applied(monkeypatch: pytest.MonkeyPatch) -> None:
    from brainzgraphinator.config import BrainzgraphinatorConfig

    monkeypatch.setenv("CONSUMER_CANCEL_DELAY", "0")
    monkeypatch.setenv("NEO4J_BATCH_LINGER", "0.5")
    monkeypatch.setenv("STARTUP_DELAY", "7")
    config = BrainzgraphinatorConfig.from_env()
    assert (config.consumer_cancel_delay, config.batch_linger, config.startup_delay, config.batch_size) == (0, 0.5, 7, 100)
