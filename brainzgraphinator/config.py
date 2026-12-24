"""MusicBrainz graph enricher configuration owned by this service."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from os import getenv
from typing import Any, cast

from common.config import _build_amqp_url, _build_neo4j_uri, get_secret


DEFAULT_HEALTH_PORT = 8001


class ConfigError(ValueError):
    """One or more numeric settings are invalid; ``problems`` holds one clean line per bad setting."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def _number(name: str, raw: str, kind: type[int] | type[float], minimum: float, maximum: float | None, problems: list[str]) -> Any:
    """Parse one numeric setting; append a line naming the variable, value and expected form on failure."""
    form = "an integer" if kind is int else "a number"
    expected = f"{form} between {minimum:g} and {maximum:g}" if maximum is not None else f"{form} of at least {minimum:g}"
    try:
        value = kind(raw.strip())
    except ValueError:
        problems.append(f"Invalid {name} {raw!r}: expected {expected}")
        return minimum
    if not math.isfinite(value) or value < minimum or (maximum is not None and value > maximum):
        problems.append(f"Invalid {name} {raw!r}: expected {expected}")
        return minimum
    return value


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

    @classmethod
    def from_env(cls) -> BrainzgraphinatorConfig:
        """Create configuration from environment variables."""
        neo4j_username = get_secret("NEO4J_USERNAME")
        neo4j_password = get_secret("NEO4J_PASSWORD")
        missing_vars = [
            name
            for name, value in (
                ("NEO4J_HOST", getenv("NEO4J_HOST")),
                ("NEO4J_USERNAME", neo4j_username),
                ("NEO4J_PASSWORD", neo4j_password),
            )
            if not value
        ]
        if missing_vars:
            raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")
        problems: list[str] = []
        health_port = _number("HEALTH_PORT", getenv("HEALTH_PORT", str(DEFAULT_HEALTH_PORT)), int, 1, 65535, problems)
        numbers = {
            "startup_delay": _number("STARTUP_DELAY", getenv("STARTUP_DELAY", "5"), int, 0, None, problems),
            "consumer_cancel_delay": _number("CONSUMER_CANCEL_DELAY", getenv("CONSUMER_CANCEL_DELAY", "300"), int, 0, None, problems),
            "queue_check_interval": _number("QUEUE_CHECK_INTERVAL", getenv("QUEUE_CHECK_INTERVAL", "3600"), int, 1, None, problems),
            "stuck_check_interval": _number("STUCK_CHECK_INTERVAL", getenv("STUCK_CHECK_INTERVAL", "30"), int, 1, None, problems),
            "startup_idle_timeout": _number("STARTUP_IDLE_TIMEOUT", getenv("STARTUP_IDLE_TIMEOUT", "30"), int, 0, None, problems),
            "idle_log_interval": _number("IDLE_LOG_INTERVAL", getenv("IDLE_LOG_INTERVAL", "300"), int, 1, None, problems),
            "batch_size": _number("NEO4J_BATCH_SIZE", getenv("NEO4J_BATCH_SIZE", "100"), int, 1, None, problems),
            "batch_linger": _number("NEO4J_BATCH_LINGER", getenv("NEO4J_BATCH_LINGER", "0.05"), float, 0, None, problems),
        }
        if problems:
            raise ConfigError(problems)
        return cls(
            amqp_connection=_build_amqp_url(),
            neo4j_host=_build_neo4j_uri(),
            neo4j_username=cast("str", neo4j_username),
            neo4j_password=cast("str", neo4j_password),
            health_port=health_port,
            **numbers,
        )
