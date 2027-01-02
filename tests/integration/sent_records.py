"""What a producer's extraction_complete reports: the distinct records of each dump it sent.

The withdrawal sweep runs only when the service applied at least the `record_counts` the signal
carries, so these tests' signals report exactly the records a test delivered, as the producer would.
"""

from __future__ import annotations

from typing import Any

from brainzgraphinator._projections import record_dump_version


SENT: dict[tuple[str, str], set[str]] = {}


def record_sent(data_type: str, *bodies: dict[str, Any]) -> None:
    """Note each data record among `bodies` as sent with its dump."""
    for body in bodies:
        version = record_dump_version(body)
        if body.get("type", "data") == "data" and version is not None and body.get("id"):
            SENT.setdefault((data_type, version), set()).add(str(body["id"]))


def extraction_complete(data_type: str, version: str, *, count: int | None = None, started_at: str | None = None) -> dict[str, Any]:
    """The signal for `version`, counting what was sent unless `count` says otherwise; `started_at` tells its extraction from another."""
    sent = len(SENT.get((data_type, version), ())) if count is None else count
    signal = {"type": "extraction_complete", "version": version, "record_counts": {data_type: sent}}
    return signal if started_at is None else {**signal, "started_at": started_at}


def reset() -> None:
    SENT.clear()
