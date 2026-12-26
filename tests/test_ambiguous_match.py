"""Unit tests for two MusicBrainz entities resolving to one Discogs id in one dump.

Such a dump links neither entity, whatever order or batching its records arrive in. The driver is
scripted here; tests/integration/test_real_neo4j_ambiguous_match.py runs the scenarios against a
real Neo4j.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import pytest
from common import Settlement
from structlog.testing import capture_logs

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import _projections
from brainzgraphinator._projections import Match
from tests.test_withdrawal import Delivery, ScriptedTx, graph_with, stats


pytestmark = pytest.mark.asyncio

V = "20261201"
PERSON = {
    "id": "mbid-PERSON",
    "discogs_artist_id": "7",
    "dump_version": V,
    "type": "Person",
    "relations": [{"type": "member of band", "target_type": "artist", "direction": "forward", "target_discogs_artist_id": "8"}],
}
PROJECT = {
    "id": "mbid-PROJECT",
    "discogs_artist_id": "7",
    "dump_version": V,
    "type": "Group",
    "relations": [{"type": "founder", "target_type": "artist", "direction": "forward", "target_discogs_artist_id": "9"}],
}


@pytest.fixture(autouse=True)
def service_state(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(service, "shutdown_requested", False)
    monkeypatch.setattr(service, "completed_files", set())
    monkeypatch.setattr(service, "queues", {})
    service._write_batchers.clear()
    yield
    service._write_batchers.clear()


def gate(*, ambiguous_ids: set[str] = frozenset(), held: str | None = None) -> Any:
    """Answer the gated statement: rows for these ids come back ambiguous (or forced so by the batch)."""

    def answer(parameters: dict[str, Any]) -> list[dict[str, Any]]:
        if "rows" not in parameters:
            ambiguous = parameters["discogs_id"] in ambiguous_ids
            return [{"matched_id": parameters["discogs_id"], "changed": not ambiguous, "stale": False, "ambiguous": ambiguous, "held_mbid": held}]
        return [
            {
                "idx": row["idx"],
                "changed": not (row["ambiguous"] or row["discogs_id"] in ambiguous_ids),
                "stale": False,
                "ambiguous": row["ambiguous"] or row["discogs_id"] in ambiguous_ids,
                "held_mbid": held,
                "relations_hash": None,
            }
            for row in parameters["rows"]
        ]

    return answer


def refusal(held: str | None = None) -> Any:
    """Answer the ambiguity statement: the node records its held MBID plus the rows' ones."""

    def answer(parameters: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            {"discogs_id": row["discogs_id"], "mbids": sorted({*row["mbids"], *([held] if held else [])}), "changed": True}
            for row in parameters["rows"]
        ]

    return answer


def scripted(*, ambiguous_ids: set[str] = frozenset(), held: str | None = None) -> ScriptedTx:
    return ScriptedTx(
        [
            ("_ambiguity_lock", refusal(held)),
            ("AS held_mbid", gate(ambiguous_ids=ambiguous_ids, held=held)),  # the gated statements only
        ]
    )


# ── The gated statement ──────────────────────────────────────────────────


@pytest.mark.parametrize("batch", [False, True])
async def test_the_gate_refuses_another_mbid_from_the_same_dump(batch: bool) -> None:
    query = _projections._gated_cypher("Artist", "a", _projections.ARTIST_FIELDS, batch=batch)
    source = "row." if batch else "$"

    # Same dump as the node (neither newer nor older) and another MBID held, or the node already
    # found ambiguous: refused. Previously the last record overwrote the node.
    assert f"(NOT newer AND (a.mb_ambiguous_mbids IS NOT NULL OR (a.mbid IS NOT NULL AND a.mbid <> {source}mbid)))" in query
    assert "AS ambiguous, a.mbid AS held_mbid" in query
    assert "(NOT stale AND NOT ambiguous AND" in query
    # A refused record does not raise the stamp; a newer one clears an old verdict.
    assert "WHEN newer AND NOT ambiguous THEN [1]" in query
    assert "a.mb_ambiguous_mbids = null)" in query
    assert ("OR row.ambiguous" in query) is batch


async def test_the_ambiguity_statement_keeps_the_stamp_and_records_sorted_mbids() -> None:
    query = _projections._ambiguity_cypher("Artist", _projections.ambiguity_cleared_properties("artists"))

    for prop in ("mbid", "mb_type", "mb_relations_hash", "mb_hash"):
        assert f"n.{prop} = null" in query
    assert "n.mb_dump_version = null" not in query
    assert "WITH DISTINCT m ORDER BY m RETURN collect(m) AS mbids" in query
    assert "SET n._ambiguity_lock = true REMOVE n._ambiguity_lock" in query
    assert "WHERE NOT stale" in query
    # A newer dump decides from scratch; the same dump adds to what the node holds.
    assert "CASE WHEN newer THEN [] ELSE coalesce(n.mb_ambiguous_mbids, []) + [m IN [n.mbid] WHERE m IS NOT NULL] END" in query


# ── Per-message path ─────────────────────────────────────────────────────


async def test_a_second_mbid_on_a_node_links_neither_and_retracts_the_firsts_relationships() -> None:
    tx = scripted(ambiguous_ids={"7"}, held="mbid-PERSON")
    counters = stats()

    with capture_logs() as logs:
        await _projections.enrich_artist(tx, PROJECT, counters)

    assert counters[Match.AMBIGUOUS.value] == 1
    assert counters[Match.ENRICHED.value] == 0
    assert not tx.queries("MERGE (a)-[r:")  # the refused record projects no relationship
    ((_, refusal_parameters),) = [(q, p) for q, p in tx.calls if "_ambiguity_lock" in q]
    assert refusal_parameters["rows"] == [{"discogs_id": "7", "mb_dump_version": V, "mbids": ["mbid-PROJECT"]}]
    ((_, retract),) = [(q, p) for q, p in tx.calls if q == _projections.RETRACT_AMBIGUOUS_RELATIONSHIPS_CYPHER]
    assert retract["ids"] == ["7"]
    assert retract["version"] == V
    assert retract["shared"] == ["MEMBER_OF"]
    (log,) = [entry for entry in logs if entry["log_level"] == "warning"]
    assert log["mbids"] == ["mbid-PERSON", "mbid-PROJECT"]
    assert log["discogs_id"] == "7"


async def test_an_ambiguous_release_loses_its_musicbrainz_media() -> None:
    tx = scripted(ambiguous_ids={"r1"}, held="mbid-R1")
    record = {"id": "mbid-R2", "discogs_release_id": "r1", "dump_version": V, "media": {"items": [{"medium": "cd", "family": "optical", "qty": 1}]}}
    counters = stats()

    await _projections.enrich_release(tx, record, counters)

    assert counters[Match.AMBIGUOUS.value] == 1
    summaries = [p for q, p in tx.calls if q == _projections.RELEASE_MEDIA_SUMMARY_BATCH_CYPHER]
    assert summaries == [{"rows": [{"discogs_id": "r1", "families": None, "medium_count": None, "medium_ids": []}], "source": "musicbrainz"}]
    assert not tx.queries("MERGE (r)-[e:ISSUED_ON")  # the refused record's media is not projected


async def test_a_refusal_the_node_outran_counts_as_older() -> None:
    tx = ScriptedTx([("_ambiguity_lock", []), ("AS held_mbid", gate(ambiguous_ids={"1"}))])
    counters = stats()

    await _projections.enrich_label(tx, {"id": "mbid-L", "discogs_label_id": "1", "dump_version": V}, counters)

    assert counters[Match.AMBIGUOUS.value] == 1
    assert counters["records_skipped_older"] == 1


async def test_a_relation_to_the_owners_own_node_is_not_projected() -> None:
    tx = ScriptedTx()
    counters = stats()
    relations = [
        {"type": "member of band", "target_discogs_artist_id": "7"},
        {"type": "member of band", "target_discogs_artist_id": "7", "direction": "backward"},
    ]

    await _projections.create_relationship_edges(tx, "7", relations, counters, V)

    assert tx.calls == []
    assert counters["relationships_skipped_self_reference"] == 2


# ── Batched path ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("order", [(PERSON, PROJECT), (PROJECT, PERSON)], ids=["person-first", "project-first"])
async def test_one_batch_links_neither_in_either_order(order: tuple[dict[str, Any], ...]) -> None:
    tx = scripted()
    counters = stats()

    results = await _projections.enrich_artists_batch(tx, list(order), counters)

    assert results == [Match.AMBIGUOUS, Match.AMBIGUOUS]
    (rows,) = [p["rows"] for q, p in tx.calls if "AS held_mbid" in q]
    assert len(rows) == 1 and rows[0]["ambiguous"] is True
    (refused,) = [p["rows"] for q, p in tx.calls if "_ambiguity_lock" in q]
    # Exactly the same refusal whichever record came first.
    assert refused == [{"discogs_id": "7", "mb_dump_version": V, "mbids": ["mbid-PERSON", "mbid-PROJECT"]}]
    assert not tx.queries("MERGE (a)-[r:")
    assert counters[Match.AMBIGUOUS.value] == 2
    assert counters[Match.ENRICHED.value] == 0
    assert counters["replays_skipped_unchanged"] == 0


async def test_one_mbid_twice_in_a_batch_is_not_ambiguous() -> None:
    tx = scripted()

    results = await _projections.enrich_artists_batch(tx, [PERSON, dict(PERSON)], stats())

    assert results == [Match.ENRICHED, Match.ENRICHED]
    (rows,) = [p["rows"] for q, p in tx.calls if "AS held_mbid" in q]
    assert rows[0]["ambiguous"] is False
    assert not tx.queries("_ambiguity_lock")


async def test_mbids_from_different_dumps_are_a_repointing_not_an_ambiguity() -> None:
    tx = scripted()
    older = {**PROJECT, "dump_version": "20261101"}

    results = await _projections.enrich_artists_batch(tx, [PERSON, older], stats())

    assert results == [Match.ENRICHED, Match.ENRICHED]
    (rows,) = [p["rows"] for q, p in tx.calls if "AS held_mbid" in q]
    assert [(row["mbid"], row["ambiguous"]) for row in rows] == [("mbid-PERSON", False)]


async def test_a_batch_record_the_node_refuses_is_ambiguous_and_its_neighbours_are_not() -> None:
    tx = scripted(ambiguous_ids={"7"}, held="mbid-PERSON")
    other = {"id": "mbid-OTHER", "discogs_artist_id": "8", "dump_version": V, "relations": [{"type": "teacher", "target_discogs_artist_id": "9"}]}

    results = await _projections.enrich_artists_batch(tx, [PROJECT, other], stats())

    assert results == [Match.AMBIGUOUS, Match.ENRICHED]
    merged = [p["rows"] for q, p in tx.calls if "MERGE (a)-[r:" in q]
    assert merged == [[{"owner": "8", "source_id": "8", "target_id": "9", "dump_version": V}]]


async def test_a_self_reference_does_not_keep_the_relations_incomplete() -> None:
    relations = [(owner, relation) for owner, relation in [("7", {"type": "member of band", "target_discogs_artist_id": "7"})]]
    counters = stats()

    complete = await _projections.create_relationship_edges_batch(ScriptedTx(), relations, counters)

    assert complete == {}  # nothing expected of owner 7, so its relations digest can be stored
    assert counters["relationships_skipped_self_reference"] == 1


async def test_edges_record_their_owner_so_a_refusal_retracts_only_its_own() -> None:
    tx = ScriptedTx()
    relations = [("8", {"type": "member of band", "target_discogs_artist_id": "7", "direction": "backward"})]

    await _projections.create_relationship_edges_batch(tx, relations, stats(), {"8": V})

    (query,) = tx.queries("MERGE (a)-[r:MEMBER_OF {source: 'musicbrainz'}]->(b)")
    assert "r.mb_owners = CASE WHEN" in query
    assert "THEN [row.owner]" in query  # a newer dump starts the list again
    assert "[o IN coalesce(r.mb_owners, []) WHERE o <> row.owner] + [row.owner]" in query  # the same dump adds to it
    retract = _projections.RETRACT_AMBIGUOUS_RELATIONSHIPS_CYPHER
    assert "SET r.mb_owners = [o IN r.mb_owners WHERE NOT o IN $ids]" in retract
    assert "WITH r WHERE size(r.mb_owners) = 0" in retract


# ── Delivery and counters ────────────────────────────────────────────────


@pytest.mark.parametrize("batched", [True, False], ids=["batched", "per-message"])
async def test_an_ambiguous_delivery_is_acked_as_skipped_and_counted(batched: bool) -> None:
    tx = scripted(ambiguous_ids={"7"}, held="mbid-PERSON")
    before = dict(service.enrichment_stats)

    with patch.object(service, "graph", graph_with(tx)), patch.object(service, "BATCH_MODE", batched):
        result = await service.on_artist_message(Delivery(PROJECT))

    assert result.settlement is Settlement.ACK
    assert result.outcome == "skipped"
    assert service.enrichment_stats[Match.AMBIGUOUS.value] == before[Match.AMBIGUOUS.value] + 1
    assert service.enrichment_stats[Match.ENRICHED.value] == before[Match.ENRICHED.value]
    assert service.enrichment_stats[Match.NO_DISCOGS_MATCH.value] == before[Match.NO_DISCOGS_MATCH.value]


async def test_the_withdrawal_sweep_clears_the_verdict_and_the_owners() -> None:
    assert "mb_ambiguous_mbids" in _projections.withdrawn_properties("labels")
    assert "mb_ambiguous_mbids IS NOT NULL" in _projections._node_predicate("n", unstamped=True)
