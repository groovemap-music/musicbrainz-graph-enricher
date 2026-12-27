"""A stand-in for BrainzgraphinatorConfig whose numeric and choice settings are real values, not mocks."""

from typing import Any
from unittest.mock import MagicMock


def config_double(**overrides: Any) -> MagicMock:
    """Return a MagicMock config carrying the production defaults, except no startup delay."""
    values: dict[str, Any] = {
        "startup_delay": 0,
        "consumer_cancel_delay": 300,
        "queue_check_interval": 3600,
        "stuck_check_interval": 30,
        "startup_idle_timeout": 30,
        "idle_log_interval": 300,
        "batch_size": 100,
        "batch_linger": 0.05,
        "health_port": 8001,
        "withdrawal": "true",
        "withdrawal_max_share": 0.05,
        "withdrawal_share_floor": 100,
    }
    values.update(overrides)
    return MagicMock(**values)
