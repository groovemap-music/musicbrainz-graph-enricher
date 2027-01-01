"""MusicBrainz graph enricher configuration owned by this service."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from os import getenv
from typing import Any, cast

from common.config import _build_amqp_url, _build_neo4j_uri, get_secret


DEFAULT_HEALTH_PORT = 8001


class ConfigError(ValueError):
    """One or more settings are missing or invalid; ``problems`` holds one clean line per bad setting."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def _number(setting: Setting, raw: str, problems: list[str]) -> Any:
    """Parse one numeric setting; append a line naming the variable, value and expected form on failure."""
    kind = cast("type[int] | type[float]", setting.kind)
    expected = _describe(setting)
    try:
        value = kind(raw.strip())
    except ValueError:
        problems.append(f"Invalid {setting.name} {raw!r}: expected {expected}")
        return setting.minimum
    if not math.isfinite(value) or value < setting.minimum or (setting.maximum is not None and value > setting.maximum):
        problems.append(f"Invalid {setting.name} {raw!r}: expected {expected}")
        return setting.minimum
    return value


@dataclass(frozen=True)
class Setting:
    """One environment setting: the single definition behind validation and ``--help``."""

    name: str
    meaning: str
    default: str | None = None
    field_name: str | None = None
    kind: type[int] | type[float] | None = None
    minimum: float = 0
    maximum: float | None = None
    required: bool = False
    choices: tuple[str, ...] = ()


# Settings validated at startup. Order is the order ``--help`` prints them in.
SETTINGS: tuple[Setting, ...] = (
    Setting("NEO4J_HOST", "Neo4j host or complete connection URI", required=True),
    Setting("NEO4J_USERNAME", "Neo4j user; NEO4J_USERNAME_FILE reads it from a file", required=True),
    Setting("NEO4J_PASSWORD", "Neo4j password; NEO4J_PASSWORD_FILE reads it from a file", required=True),
    Setting("HEALTH_PORT", "Health endpoint port", "8001", "health_port", int, 1, 65535),
    Setting("STARTUP_DELAY", "Seconds to wait for dependent services before connecting", "5", "startup_delay", int, 0),
    Setting("CONSUMER_CANCEL_DELAY", "Seconds before cancelling a completed stream consumer; 0 disables", "300", "consumer_cancel_delay", int, 0),
    Setting("QUEUE_CHECK_INTERVAL", "Seconds between checks of idle queues for new work", "3600", "queue_check_interval", int, 1),
    Setting("STUCK_CHECK_INTERVAL", "Seconds between checks for missing consumers", "30", "stuck_check_interval", int, 1),
    Setting("STARTUP_IDLE_TIMEOUT", "Seconds without messages before entering idle mode", "30", "startup_idle_timeout", int, 0),
    Setting("IDLE_LOG_INTERVAL", "Seconds between idle status log lines", "300", "idle_log_interval", int, 1),
    Setting("NEO4J_BATCH_SIZE", "Most records in one Neo4j transaction", "100", "batch_size", int, 1),
    Setting("NEO4J_BATCH_LINGER", "Seconds a batch waits for another record before flushing", "0.05", "batch_linger", float, 0),
    Setting(
        "MB_WITHDRAWAL",
        "true withdraws what a completed dump no longer asserts; log-only logs what it would withdraw and changes nothing; false skips it",
        "true",
        "withdrawal",
        choices=("true", "log-only", "false"),
    ),
    Setting(
        "MB_WITHDRAWAL_MAX_SHARE",
        "Largest share of a stream's MusicBrainz nodes, or of its relationships, one sweep may withdraw; a larger sweep is refused",
        "0.05",
        "withdrawal_max_share",
        float,
        0,
        1,
    ),
    Setting(
        "MB_WITHDRAWAL_SHARE_FLOOR",
        "A sweep withdrawing at most this many nodes and this many relationships is never refused for its share",
        "100",
        "withdrawal_share_floor",
        int,
        0,
    ),
)

# Settings read where they are used, not validated here. Listed so ``--help`` shows every one.
OTHER_SETTINGS: tuple[Setting, ...] = (
    Setting("NEO4J_PORT", "Port for a bare NEO4J_HOST; ignored when the host is a full URI", "7687"),
    Setting("NEO4J_TLS_ENABLED", "true/1/yes/on encrypts Bolt; false/0/no/off keeps plaintext; any other value stops start-up", "false"),
    Setting(
        "NEO4J_TLS_VERIFY", "With TLS on, false/0/no/off skips the certificate check; true/1/yes/on checks it; any other value stops start-up", "true"
    ),
    Setting("RABBITMQ_HOST", "RabbitMQ host", "rabbitmq"),
    Setting("RABBITMQ_PORT", "RabbitMQ port", "5672"),
    Setting("RABBITMQ_USERNAME", "RabbitMQ user; RABBITMQ_USERNAME_FILE reads it from a file", "groovemap"),
    Setting("RABBITMQ_PASSWORD", "RabbitMQ password; RABBITMQ_PASSWORD_FILE reads it from a file", "groovemap"),
    Setting("MUSICBRAINZ_EXCHANGE_PREFIX", "Producer-owned exchange prefix", "groovemap-musicbrainz"),
    Setting("NEO4J_BATCH_MODE", "true batches concurrent deliveries into shared transactions; any other value writes each alone", "true"),
    Setting("NEO4J_SERIALIZE_FLUSHES", "true lets only one batch per entity type commit at a time", "false"),
    Setting("MB_REPLAY_GATE", "false rewrites every event instead of skipping unchanged payloads", "true"),
    Setting("LOG_LEVEL", "Log verbosity; an unrecognized value falls back to INFO", "INFO"),
    Setting("LOG_FILE", "Log file path; empty disables the file", "/logs/musicbrainz-graph-enricher.log"),
    Setting("ENVIRONMENT", "Deployment name added to every log record", "development"),
)


def _describe(setting: Setting) -> str:
    """Return the expected form of a setting, e.g. ``an integer between 1 and 65535``."""
    if setting.choices:
        return "one of " + ", ".join(setting.choices)
    form = "an integer" if setting.kind is int else "a number"
    if setting.maximum is not None:
        return f"{form} between {setting.minimum:g} and {setting.maximum:g}"
    return f"{form} of at least {setting.minimum:g}"


def settings_help() -> str:
    """Return every environment setting with its default and meaning, generated from the definitions."""
    lines = ["Environment settings:", ""]
    for setting in (*SETTINGS, *OTHER_SETTINGS):
        detail = "required" if setting.required else f"default {setting.default}"
        if setting.kind is not None or setting.choices:
            detail += f"; {_describe(setting)}"
        lines.append(f"  {setting.name}")
        lines.append(f"      {setting.meaning} ({detail})")
    return "\n".join(lines)


@dataclass(frozen=True)
class BrainzgraphinatorConfig:
    """Configuration for the MusicBrainz graph enricher."""

    amqp_connection: str = field(repr=False)
    neo4j_host: str
    neo4j_username: str
    neo4j_password: str = field(repr=False)
    health_port: int = DEFAULT_HEALTH_PORT
    startup_delay: int = 5
    consumer_cancel_delay: int = 300
    queue_check_interval: int = 3600
    stuck_check_interval: int = 30
    startup_idle_timeout: int = 30
    idle_log_interval: int = 300
    batch_size: int = 100
    batch_linger: float = 0.05
    withdrawal: str = "true"
    withdrawal_max_share: float = 0.05
    withdrawal_share_floor: int = 100

    @classmethod
    def from_env(cls) -> BrainzgraphinatorConfig:
        """Create configuration from environment variables, reporting every problem at once.

        Raises:
            ConfigError: a required variable is missing, a secret file is unreadable, or a numeric setting is invalid.
        """
        problems: list[str] = []
        required: dict[str, str | None] = {}
        for setting in SETTINGS:
            if not setting.required:
                continue
            try:
                required[setting.name] = getenv(setting.name) if setting.name == "NEO4J_HOST" else get_secret(setting.name)
            except ValueError as e:
                problems.append(str(e))
                required[setting.name] = "unreadable"
        missing_vars = [name for name, value in required.items() if not value]
        if missing_vars:
            problems.append(f"Missing required environment variables: {', '.join(missing_vars)}")
        numbers: dict[str, Any] = {}
        for setting in SETTINGS:
            if setting.kind is not None and setting.field_name is not None:
                numbers[setting.field_name] = _number(setting, getenv(setting.name, setting.default or ""), problems)
            elif setting.choices and setting.field_name is not None:
                raw = getenv(setting.name, setting.default or "")
                choice = raw.strip().lower()
                if choice not in setting.choices:
                    problems.append(f"Invalid {setting.name} {raw!r}: expected {_describe(setting)}")
                numbers[setting.field_name] = choice
        if problems:
            raise ConfigError(problems)
        return cls(
            amqp_connection=_build_amqp_url(),
            neo4j_host=_build_neo4j_uri(),
            neo4j_username=cast("str", required["NEO4J_USERNAME"]),
            neo4j_password=cast("str", required["NEO4J_PASSWORD"]),
            **numbers,
        )
