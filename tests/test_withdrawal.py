"""Unit tests for dump-version stamping, older-record refusal and the withdrawal sweep.

The driver is scripted here; tests/integration/test_real_neo4j_withdrawal.py runs the same
scenarios against a real Neo4j.
"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from common import Settlement
from meteorjson import dumps

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import _projections
from tests.neo4j_doubles import execute_write_with, neo4j_driver, neo4j_session


pytestmark = pytest.mark.asyncio


class Rows:
    """An awaitable-iterable query result, like neo4j.AsyncResult."""

    def __init__(self, rows: list[dict[str, Any]], *, created: int = 0) -> None:
        self.rows = rows
        summary = MagicMock()
        summary.counters.relationships_created = created
        summary.counters.contains_updates = True
        self.summary = summary

    async def single(self) -> dict[str, Any] | None:
        return self.rows[0] if self.rows else None

    async def consume(self) -> Any:
        return self.summary

    def __aiter__(self) -> Any:
        async def gen() -> Any:
            for row in self.rows:
                yield row

        return gen()


class ScriptedTx:
    """A transaction that answers each statement from the first matching (fragment, rows) rule."""

    def __init__(self, rules: list[tuple[str, Any]] | None = None) -> None:
        self.rules = rules or []
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def run(self, query: str, **parameters: Any) -> Rows:
        self.calls.append((query, parameters))
        for fragment, answer in self.rules:
            if fragment in query:
                rows = answer(parameters) if callable(answer) else answer
                return Rows(rows)
        return Rows([])

    def queries(self, fragment: str = "") -> list[str]:
        return [query for query, _ in self.calls if fragment in query]


class Delivery:
    def __init__(self, body: dict[str, Any]) -> None:
        self.body = dumps(body)
        self.headers: dict[str, Any] = {}
        self.settlements: list[tuple[str, bool | None]] = []

    async def ack(self) -> None:
        self.settlements.append(("ack", None))

    async def nack(self, *, requeue: bool) -> None:
        self.settlements.append(("nack", requeue))


def graph_with(tx: Any) -> Any:
    session = neo4j_session(transaction=tx)
    session.execute_read.side_effect = execute_write_with(tx)
    return neo4j_driver(session=session)


@pytest.fixture(autouse=True)
def service_state(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(service, "shutdown_requested", False)
    monkeypatch.setattr(service, "completed_files", set())
    monkeypatch.setattr(service, "queues", {})
    service._write_batchers.clear()
    yield
    service._write_batchers.clear()


def stats() -> dict[str, int]:
    return dict.fromkeys(service.enrichment_stats, 0)


# ── Dump versions ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("20261201", "20261201"),
        ("20261201-001500", "20261201-001500"),
        ("2026-01", None),
        ("bench", None),
        ("", None),
        (None, None),
        (20261201, None),
    ],
)
async def test_only_dump_shaped_versions_order_anything(value: Any, expected: str | None) -> None:
    assert _projections.record_dump_version({"dump_version": value}) == expected
    assert _projections.dump_version_of(value) == expected


@pytest.mark.parametrize("batch", [False, True])
async def test_the_gate_raises_the_stamp_even_when_it_skips_the_write(batch: bool) -> None:
    query = _projections._gated_cypher("Artist", "a", _projections.ARTIST_FIELDS, batch=batch)
    gated_set, stamp = query.split("FOREACH")[1:3]

    # The stamp is its own write, outside the digest-gated SET, and is never lowered.
    assert "mb_dump_version" not in gated_set
    version = "row.mb_dump_version" if batch else "$mb_dump_version"
    assert f"SET a.mb_dump_version = {version}" in stamp
    assert "WHEN newer AND NOT ambiguous" in stamp
    assert f"({version} IS NOT NULL AND (a.mb_dump_version IS NULL OR {version} > a.mb_dump_version)) AS newer" in query
    # An older record is refused before the digest is compared.
    assert f"({version} IS NULL OR {version} < a.mb_dump_version)) AS stale" in query
    assert "(NOT stale AND NOT ambiguous AND" in query
    assert query.endswith("changed, stale, ambiguous, held_mbid")


async def test_a_per_message_write_carries_the_record_version() -> None:
    tx = ScriptedTx([("MATCH (a:Artist", [{"matched_id": "1", "changed": True, "stale": False}])])
    record = {"id": "mb-a", "discogs_artist_id": "1", "dump_version": "20261201", "relations": [{"type": "teacher", "target_discogs_artist_id": "2"}]}

    await _projections.enrich_artist(tx, record, stats())

    assert tx.calls[0][1]["mb_dump_version"] == "20261201"
    edge_query, edge_parameters = tx.calls[1]
    assert "MERGE (a)-[r:TAUGHT {source: 'musicbrainz'}]->(b) ON CREATE SET r.mb_created = true SET r.mb_owners = CASE" in edge_query
    assert ", r.mb_dump_version = CASE" in edge_query
    assert edge_parameters["dump_version"] == "20261201"
    assert edge_parameters["owner"] == "1"


@pytest.mark.parametrize("enrich", [_projections.enrich_artist, _projections.enrich_release])
async def test_a_record_older_than_the_node_projects_nothing(enrich: Any) -> None:
    tx = ScriptedTx([("MATCH (", [{"matched_id": "1", "changed": False, "stale": True}])])
    record = {
        "id": "mb-1",
        "discogs_artist_id": "1",
        "discogs_release_id": "1",
        "dump_version": "20261101",
        "relations": [{"type": "teacher", "target_discogs_artist_id": "2"}],
        "media": {"items": [{"medium": "cd", "family": "optical", "qty": 1}]},
    }
    counters = stats()

    await enrich(tx, record, counters)

    assert len(tx.calls) == 1  # the gated statement only: no relationship or media write
    assert counters["records_skipped_older"] == 1
    assert counters["entities_enriched"] == 1
    assert counters["replays_skipped_unchanged"] == 0


async def test_a_batch_applies_the_newest_duplicate_not_the_last() -> None:
    tx = ScriptedTx([("UNWIND $rows AS row MATCH (l:Label", lambda p: [{"idx": row["idx"], "changed": True, "stale": False} for row in p["rows"]])])
    newer = {"id": "mb-l", "discogs_label_id": "1", "dump_version": "20261201", "label_code": 2}
    older = {"id": "mb-l", "discogs_label_id": "1", "dump_version": "20261101", "label_code": 1}

    assert await _projections.enrich_labels_batch(tx, [newer, older], stats()) == [_projections.Match.ENRICHED] * 2

    rows = tx.calls[0][1]["rows"]
    assert [(row["idx"], row["mb_label_code"], row["mb_dump_version"]) for row in rows] == [(0, 2, "20261201")]


async def test_unchanged_relations_are_stamped_and_older_artists_skip_them() -> None:
    relations = [{"type": "member of band", "target_discogs_artist_id": "2"}]
    digest = _projections.payload_hash(relations)
    tx = ScriptedTx(
        [
            (
                "UNWIND $rows AS row MATCH (a:Artist",
                lambda p: [{"idx": row["idx"], "changed": False, "stale": row["discogs_id"] == "3", "relations_hash": digest} for row in p["rows"]],
            )
        ]
    )
    current = {"id": "mb-1", "discogs_artist_id": "1", "dump_version": "20261201", "relations": relations}
    older = {"id": "mb-3", "discogs_artist_id": "3", "dump_version": "20261101", "relations": relations}
    counters = stats()

    await _projections.enrich_artists_batch(tx, [current, older], counters)

    stamps = tx.queries("r.mb_dump_version = row.dump_version")
    assert len(stamps) == 1
    assert "MATCH (:Artist {id: row.source_id})-[r:MEMBER_OF]->(:Artist {id: row.target_id})" in stamps[0]
    assert "WHERE r.source = 'musicbrainz'" in stamps[0]
    # The owner joins an edge another artist already stamped with this dump.
    assert "row.dump_version = r.mb_dump_version AND NOT row.owner IN coalesce(r.mb_owners, [])" in stamps[0]
    stamp_rows = next(parameters["rows"] for query, parameters in tx.calls if query == stamps[0])
    assert stamp_rows == [{"owner": "1", "source_id": "1", "target_id": "2", "dump_version": "20261201"}]
    assert not tx.queries("MERGE (a)-[r:")  # nothing to create: the digest matched
    assert counters["records_skipped_older"] == 1


# ── Withdrawal sweep ─────────────────────────────────────────────────────


def sweep_rules(*, proven: bool, nodes: list[str], edges: list[str], node_type: str = "Artist") -> list[tuple[str, Any]]:
    """A graph with these stale node ids and stale MEMBER_OF edge ids, each withdrawn once."""
    pending_nodes, pending_edges = list(nodes), list(edges)

    def take(pending: list[str]) -> Any:
        def answer(parameters: dict[str, Any]) -> list[dict[str, Any]]:
            chunk = pending[: parameters["limit"]]
            del pending[: parameters["limit"]]
            return [{"id": item} for item in chunk]

        return answer

    return [
        ("WHERE n.mb_dump_version < $version RETURN n.id AS id LIMIT 1", [{"id": "old"}] if proven else []),
        (f"MATCH (n:{node_type}) WHERE", take(pending_nodes)),
        (f"UNWIND $ids AS id MATCH (n:{node_type} {{id: id}}) WHERE", lambda p: [{"id": item} for item in p["ids"]]),
        ("DELETE r RETURN count(*)", lambda p: [{"n": len(p["ids"])}]),
        ("REMOVE r.source, r.mb_dump_version, r.mb_owners RETURN count(*)", [{"n": 0}]),
        ("MATCH ()-[r:MEMBER_OF]->() WHERE", take(pending_edges)),
    ]


async def deliver(handler: Any, body: dict[str, Any], tx: Any) -> Any:
    with patch.object(service, "graph", graph_with(tx)):
        return await handler(Delivery(body))


async def test_extraction_complete_withdraws_what_the_dump_no_longer_has() -> None:
    tx = ScriptedTx(sweep_rules(proven=False, nodes=["1"], edges=["MEMBER_OF-1-2"]))

    result = await deliver(service.on_artist_message, {"type": "extraction_complete", "version": "20261201"}, tx)

    assert result.settlement is Settlement.ACK
    assert service.completed_files == {"artists"}
    removed = tx.queries("REMOVE n.mbid")
    assert len(removed) == 1
    for prop in ("mbid", "mb_type", "mb_hash", "mb_updated_at", "mb_dump_version", "mb_relations_hash"):
        assert f"n.{prop}" in removed[0]
    deleted = tx.queries("DELETE r RETURN count(*)")
    assert any("MEMBER_OF" in query and "AND NOT (r.mb_created IS NULL AND NOT EXISTS" in query for query in deleted)
    # Every version the sweep compares against is the dump's, and nothing unstamped was swept
    # without proof that an earlier dump was stamped.
    assert {parameters.get("version") for query, parameters in tx.calls if "$version" in query} == {"20261201"}
    assert not tx.queries("mb_dump_version IS NULL AND")


async def test_unstamped_data_is_withdrawn_only_once_an_earlier_dump_was_stamped() -> None:
    tx = ScriptedTx(sweep_rules(proven=True, nodes=[], edges=[]))

    await deliver(service.on_label_message, {"type": "extraction_complete", "version": "20261201"}, tx)

    selects = tx.queries("WITH n LIMIT $limit")
    assert "n.mb_dump_version IS NULL" in selects[0]  # unstamped pass first
    assert "n.mb_dump_version < $version" in selects[1]
    assert not tx.queries("MATCH ()-[r:")  # only the artists stream owns relationships


async def test_releases_lose_their_media_with_their_enrichment() -> None:
    tx = ScriptedTx(sweep_rules(proven=False, nodes=["r1"], edges=[], node_type="Release"))

    await deliver(service.on_release_message, {"type": "extraction_complete", "version": "20261201"}, tx)

    summary = [parameters for query, parameters in tx.calls if query == _projections.RELEASE_MEDIA_SUMMARY_BATCH_CYPHER]
    assert summary == [
        {"rows": [{"discogs_id": "r1", "families": None, "medium_count": None, "medium_ids": []}], "source": _projections.MEDIA_SOURCE}
    ]
    assert tx.queries(_projections.LOCK_MEDIA_FAMILIES_CYPHER)
    assert "n.mb_media_families" in tx.queries("REMOVE n.mbid")[0]


async def test_the_sweep_runs_in_chunks_until_one_comes_back_short(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_projections, "WITHDRAWAL_CHUNK", 2)
    tx = ScriptedTx(sweep_rules(proven=False, nodes=["1", "2", "3", "4", "5"], edges=[], node_type="Master"))

    await deliver(service.on_release_group_message, {"type": "extraction_complete", "version": "20261201"}, tx)

    assert len(tx.queries("MATCH (n:Master) WHERE")) == 3
    assert service.enrichment_stats["entities_withdrawn"] >= 5


@pytest.mark.parametrize("version", [None, "2026-01", "bench"])
async def test_a_signal_without_a_dump_version_sweeps_nothing(version: Any) -> None:
    tx = ScriptedTx()

    result = await deliver(service.on_artist_message, {"type": "extraction_complete", "version": version}, tx)

    assert result.settlement is Settlement.ACK
    assert tx.calls == []
    assert service.completed_files == {"artists"}


async def test_a_failed_sweep_requeues_the_signal_without_completing_the_stream() -> None:
    class Failing(ScriptedTx):
        async def run(self, query: str, **parameters: Any) -> Rows:  # noqa: ARG002
            raise RuntimeError("boom")

    result = await deliver(service.on_artist_message, {"type": "extraction_complete", "version": "20261201"}, Failing())

    assert result.settlement is Settlement.REQUEUE
    assert service.completed_files == set()


async def test_the_sweep_waits_for_records_delivered_before_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "BATCH_MODE", False)
    release = asyncio.Event()
    order: list[str] = []

    class Tx(ScriptedTx):
        async def run(self, query: str, **parameters: Any) -> Rows:  # noqa: ARG002
            if "MATCH (l:Label {id: $discogs_id})" in query:
                await release.wait()
                order.append("record")
                return Rows([{"matched_id": "1", "changed": True, "stale": False}])
            order.append("sweep")
            return Rows([])

    graph = graph_with(Tx())
    with patch.object(service, "graph", graph):
        record = asyncio.create_task(service.on_label_message(Delivery({"id": "mb-l", "discogs_label_id": "1", "dump_version": "20261201"})))
        await asyncio.sleep(0)
        signal = asyncio.create_task(service.on_label_message(Delivery({"type": "extraction_complete", "version": "20261201"})))
        await asyncio.sleep(0.01)
        assert order == []  # the sweep is waiting on the record
        release.set()
        await asyncio.gather(record, signal)

    assert order[0] == "record"
    assert set(order[1:]) == {"sweep"}
    assert service._in_flight.get("labels") == {}


async def test_a_later_delivery_does_not_hold_up_the_sweep() -> None:
    tx = ScriptedTx()
    with patch.object(service, "graph", graph_with(tx)):
        signal = asyncio.create_task(service.on_label_message(Delivery({"type": "extraction_complete", "version": "20261201"})))
        await asyncio.sleep(0)  # the signal arrives and registers first
        # A delivery that arrives after the signal and has not settled while the signal runs.
        number, token = service._begin_delivery("labels")
        try:
            result = await asyncio.wait_for(signal, 1)
        finally:
            service._end_delivery("labels", number, token)

    assert result.settlement is Settlement.ACK
    assert tx.calls  # it swept


@pytest.mark.parametrize(("edge_type", "shared"), [("MEMBER_OF", True), ("TAUGHT", False)])
async def test_relationship_withdrawal_spares_shared_edges_it_did_not_create(edge_type: str, shared: bool) -> None:
    tx = ScriptedTx(
        [
            ("DELETE r", [{"n": 1}]),
            ("REMOVE r.source", [{"n": 1}]),
            (f"MATCH ()-[r:{edge_type}]->() WHERE", [{"id": "e1"}]),
        ]
    )

    counts = await _projections.withdraw_stale_relationships(tx, edge_type, "20261201", unstamped=False)

    unclaim_only = "(r.mb_created IS NULL AND NOT EXISTS { MATCH (s)-[twin]->(t) WHERE type(twin) = type(r) AND twin.source IS NULL })"
    deletes = tx.queries("DELETE r")
    assert len(deletes) == 1
    # A shared edge is deleted when this service created it or Discogs holds its own edge beside it.
    assert (f"AND NOT {unclaim_only} DELETE r" in deletes[0]) is shared
    unclaims = tx.queries("REMOVE r.source, r.mb_dump_version, r.mb_owners")
    assert [f"AND {unclaim_only} REMOVE" in query for query in unclaims] == ([True] if shared else [])
    assert counts == ((1, 1, 1) if shared else (1, 1, 0))
    assert all(
        f"MATCH (s)-[r:{edge_type}]->(t) WHERE elementId(r) = id AND r.source = 'musicbrainz' AND r.mb_dump_version < $version" in query
        for query in tx.queries("UNWIND $ids")
    )


@pytest.mark.parametrize("edge_type", sorted(set(_projections.MB_RELATIONSHIP_MAP.values())))
async def test_every_relationship_merge_matches_only_musicbrainz_edges(edge_type: str) -> None:
    """`source` is in the MERGE pattern, so an edge another catalog wrote is never matched or relabelled."""
    relation_type = next(name for name, mapped in _projections.MB_RELATIONSHIP_MAP.items() if mapped == edge_type)
    relations = [("1", {"type": relation_type, "target_discogs_artist_id": "2"})]
    single, batch = ScriptedTx(), ScriptedTx()

    await _projections.create_relationship_edges(single, "1", [relations[0][1]], stats(), "20261201")
    await _projections.create_relationship_edges_batch(batch, relations, stats(), {"1": "20261201"})

    for tx in (single, batch):
        (query,) = tx.queries("MERGE (a)")
        assert f"MERGE (a)-[r:{edge_type} {{source: 'musicbrainz'}}]->(b) ON CREATE SET r.mb_created = true SET " in query
        assert "r.source =" not in query  # never set after the match


async def test_a_shared_membership_is_split_into_one_edge_per_catalog() -> None:
    tx = ScriptedTx([("UNWIND $ids", [{"n": 2}]), ("MATCH (s:Artist)-[r:MEMBER_OF]->(t:Artist) WHERE", [{"id": "e1"}, {"id": "e2"}])])

    assert await _projections.split_shared_memberships(tx, limit=5) == (2, 2)

    lock, split = (query for query, _ in tx.calls)
    shared = "r.source = 'musicbrainz' AND (r.mb_created IS NULL AND NOT EXISTS {"
    assert shared in lock and "LIMIT $limit SET r._split_lock = true REMOVE r._split_lock" in lock
    assert tx.calls[0][1] == {"limit": 5}
    # Re-read under the lock, then Discogs keeps the edge and MusicBrainz gets its own.
    assert shared in split and tx.calls[1][1] == {"ids": ["e1", "e2"]}
    assert "CREATE (s)-[m:MEMBER_OF {source: 'musicbrainz', mb_created: true}]->(t) " in split
    assert "SET m.mb_dump_version = r.mb_dump_version, m.mb_owners = r.mb_owners REMOVE r.source, r.mb_dump_version, r.mb_owners" in split


async def test_nothing_to_split_writes_nothing() -> None:
    tx = ScriptedTx()

    assert await _projections.split_shared_memberships(tx) == (0, 0)
    assert len(tx.calls) == 1


async def test_startup_split_runs_in_chunks_until_one_comes_back_short() -> None:
    chunks = iter([(2, 2), (1, 1)])
    calls: list[Any] = []

    async def step(tx: Any, **_kwargs: Any) -> tuple[int, int]:
        calls.append(tx)
        return next(chunks)

    with (
        patch.object(service, "graph", graph_with(ScriptedTx())),
        patch.object(_projections, "WITHDRAWAL_CHUNK", 2),
        patch.object(_projections, "split_shared_memberships", step),
    ):
        assert await service.split_shared_memberships() == 3
    assert len(calls) == 2


async def test_relationship_withdrawal_refuses_a_type_it_does_not_write() -> None:
    with pytest.raises(ValueError, match="not a MusicBrainz relationship type"):
        await _projections.withdraw_stale_relationships(ScriptedTx(), "BY", "20261201", unstamped=False)


async def test_a_candidate_restamped_under_the_lock_is_kept() -> None:
    tx = ScriptedTx([("MATCH (n:Artist) WHERE", [{"id": "1"}])])  # the re-read under the lock finds none

    assert await _projections.withdraw_stale_nodes(tx, "artists", "20261201", unstamped=False) == (1, 0)
    assert not tx.queries("REMOVE n.mbid")
    lock = tx.queries("MATCH (n:Artist) WHERE")[0]
    assert "SET n._withdraw_lock = true REMOVE n._withdraw_lock" in lock
