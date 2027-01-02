"""Unit tests for running a completed dump again: which run a record and a signal belong to.

tests/integration/test_real_neo4j_rerun.py runs the scenarios against a real Neo4j.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import pytest

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import _projections
from brainzgraphinator._projections import CompletedRun, RunVersion
from tests.test_withdrawal import Delivery, ScriptedTx, completion, graph_with


V = "20261201"
FIRST, SECOND = "2026-12-02T08:00:00.123456789Z", "2026-12-09T08:00:00Z"


@pytest.fixture(autouse=True)
def service_state(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(service, "shutdown_requested", False)
    monkeypatch.setattr(service, "completed_files", set())
    monkeypatch.setattr(service, "queues", {})
    monkeypatch.setattr(service, "enrichment_stats", dict(service.enrichment_stats))
    service._write_batchers.clear()
    yield
    service._write_batchers.clear()


def completed(version: str, started_at: str | None = FIRST) -> tuple[str, list[dict[str, Any]]]:
    return (_projections.COMPLETED_RUN, [{"completed_version": version, "completed_started_at": started_at}])


@pytest.mark.parametrize("dump", [V, "20261201-120000"])
def test_a_run_sorts_after_the_runs_before_it_and_before_the_next_dump(dump: str) -> None:
    second = _projections.next_run(dump)
    third = _projections.next_run(second)
    later = {V: ["20261201-000000", "20261202"], "20261201-120000": ["20261201-120001", "20261202"]}[dump]
    assert sorted([*later, third, dump, second]) == [dump, second, third, *later]
    assert [_projections.dump_of(run) for run in (dump, second, third)] == [dump] * 3


def test_a_message_cannot_name_a_run() -> None:
    assert _projections.record_dump_version({"dump_version": f"{V}+001"}) is None
    assert _projections.record_dump_version({"dump_version": RunVersion(f"{V}+001")}) == f"{V}+001"


@pytest.mark.asyncio
async def test_only_records_of_the_completed_dump_are_numbered_as_its_next_run() -> None:
    records = [{"id": str(n), "dump_version": version} for n, version in enumerate([V, "20261101", "20270101", None])]
    untouched = await _projections.in_current_run(ScriptedTx(), "artists", records)
    assert untouched is records  # nothing completed yet: the first run carries the dump's own version

    numbered = await _projections.in_current_run(ScriptedTx([completed(f"{V}+001")]), "artists", records)
    assert [_projections.record_dump_version(record) for record in numbered] == [f"{V}+002", "20261101", "20270101", None]
    assert records[0]["dump_version"] == V


@pytest.mark.parametrize(
    ("run", "started_at", "expected"),
    [
        (None, SECOND, (V, False)),
        (CompletedRun("20261101", FIRST), SECOND, (V, False)),
        (CompletedRun(V, FIRST), SECOND, (f"{V}+001", False)),  # a new extraction of the dump
        (CompletedRun(V, FIRST), FIRST, (V, True)),  # the same signal again
        (CompletedRun(f"{V}+001", SECOND), FIRST, (f"{V}+001", True)),  # the first run's, late
        (CompletedRun(V, FIRST), None, (V, True)),
        (CompletedRun(V, None), SECOND, (V, True)),
        (CompletedRun(V, FIRST), "yesterday", (V, True)),
    ],
)
def test_only_a_later_extraction_closes_the_next_run(run: CompletedRun | None, started_at: Any, expected: tuple[str, bool]) -> None:
    assert _projections.signal_run(run, V, started_at) == expected


@pytest.mark.asyncio
async def test_a_dead_letter_of_the_next_run_is_recorded_against_it() -> None:
    tx = ScriptedTx([completed(V)])
    await _projections.flag_contract_violation(tx, "artists", V)
    assert tx.calls[-1][1]["version"] == f"{V}+001"
    await _projections.flag_contract_violation(tx, "artists", None)
    assert tx.calls[-1][1]["version"] is None


@pytest.mark.parametrize("batched", [True, False])
@pytest.mark.asyncio
async def test_a_record_of_a_completed_dump_is_written_and_counted_as_the_next_run(batched: bool) -> None:
    tx = ScriptedTx([completed(V)])
    with patch.object(service, "graph", graph_with(tx)), patch.object(service, "BATCH_MODE", batched):
        await service.on_label_message(Delivery({"id": "mb-l", "discogs_label_id": "1", "dump_version": V}))
    [(_, write)] = [call for call in tx.calls if "MATCH (l:Label" in call[0]]
    assert (write["rows"][0] if batched else write)["mb_dump_version"] == f"{V}+001"
    [(_, mark)] = [call for call in tx.calls if call[0] == _projections.mark_applied_query("labels")]
    assert mark["rows"] == [{"id": "mb-l", "version": f"{V}+001"}]


async def signal(tx: ScriptedTx, started_at: str, **counts: int) -> Delivery:
    delivery = Delivery({**completion(V, **counts), "started_at": started_at})
    with patch.object(service, "graph", graph_with(tx)):
        await service.on_label_message(delivery)
    return delivery


def completions(tx: ScriptedTx) -> list[dict[str, Any]]:
    return [parameters for query, parameters in tx.calls if query == _projections.COMPLETE_RUN]


@pytest.mark.asyncio
async def test_a_signal_completes_its_run_once_every_record_is_in_the_ledger() -> None:
    applied = (_projections.count_applied_query("labels"), [{"applied": 2}])
    tx = ScriptedTx([applied])
    await signal(tx, FIRST, labels=2)
    assert completions(tx) == [{"stream": "labels", "version": V, "started_at": FIRST}]

    short = ScriptedTx([applied])
    assert (await signal(short, FIRST, labels=3)).settlements == [("nack", True)]
    assert completions(short) == []


@pytest.mark.asyncio
async def test_a_second_run_is_counted_and_swept_under_its_own_version() -> None:
    tx = ScriptedTx([completed(V), (_projections.count_applied_query("labels"), [{"applied": 2}])])
    await signal(tx, SECOND, labels=2)
    [(_, counted)] = [call for call in tx.calls if call[0] == _projections.count_applied_query("labels")]
    assert counted["version"] == f"{V}+001"
    assert completions(tx) == [{"stream": "labels", "version": f"{V}+001", "started_at": SECOND}]
    swept = [parameters["version"] for query, parameters in tx.calls if "WITH n LIMIT $limit" in query]
    assert swept == [f"{V}+001"]


@pytest.mark.asyncio
async def test_a_completed_runs_signal_delivered_again_does_not_recount_it() -> None:
    # A record redelivered since is in the ledger as the next run's, so a recount would fall short.
    tx = ScriptedTx([completed(V), (_projections.count_applied_query("labels"), [{"applied": 1}])])
    assert (await signal(tx, FIRST, labels=2)).settlements == [("ack", None)]
    assert completions(tx) == []
    assert [parameters["version"] for query, parameters in tx.calls if "WITH n LIMIT $limit" in query] == [V]
