"""Unit tests for dump-version stamping, older-record refusal and the withdrawal sweep.

The driver is scripted here; tests/integration/test_real_neo4j_withdrawal.py runs the same
scenarios against a real Neo4j.
"""

from __future__ import annotations

import asyncio
import re
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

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


def completion(version: Any, **counts: int) -> dict[str, Any]:
    """An extraction_complete whose record_counts match what the scripted graph applied (none, by default)."""
    record_counts = dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0)
    record_counts.update({key.replace("_", "-"): value for key, value in counts.items()})
    return {"type": "extraction_complete", "version": version, "record_counts": record_counts}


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
    assert tx.calls[1] == (_projections.LOCK_ARTIST_ENDPOINTS_CYPHER, {"ids": ["1", "2"]})
    edge_query, edge_parameters = tx.calls[2]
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
                "UNWIND $rows AS row MATCH (a:Artist {id: row.discogs_id})",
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
    assert "MATCH (a:Artist {id: row.source_id})-[r:MEMBER_OF]->(b:Artist {id: row.target_id})" in stamps[0]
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
            return [{"id": item, "source": "1", "target": "2"} for item in chunk]

        return answer

    return [
        # The plan the share guard reads: nothing in the scripted graph holds much MusicBrainz data.
        ("AS held, count(CASE WHEN", [{"held": 0, "stale": 0}]),
        ("WHERE n.mb_dump_version < $version RETURN n.id AS id LIMIT 1", [{"id": "old"}] if proven else []),
        (f"MATCH (n:{node_type}) WHERE", take(pending_nodes)),
        (
            f"UNWIND $ids AS id MATCH (n:{node_type} {{id: id}}) USING INDEX SEEK n:{node_type}(id) SET n._withdraw_lock",
            lambda p: [{"id": item} for item in p["ids"]],
        ),
        ("DELETE r RETURN count(*)", lambda p: [{"n": len(p["ids"])}]),
        ("_membership_lock", []),  # every stale edge is marked as this service's own
        ("MATCH (s)-[r:MEMBER_OF]->(t) WHERE", take(pending_edges)),
    ]


async def deliver(handler: Any, body: dict[str, Any], tx: Any) -> Any:
    with patch.object(service, "graph", graph_with(tx)):
        return await handler(Delivery(body))


async def test_extraction_complete_withdraws_what_the_dump_no_longer_has() -> None:
    tx = ScriptedTx(sweep_rules(proven=False, nodes=["1"], edges=["MEMBER_OF-1-2"]))

    result = await deliver(service.on_artist_message, completion("20261201"), tx)

    assert result.settlement is Settlement.ACK
    assert service.completed_files == {"artists"}
    removed = tx.queries("REMOVE n.mbid")
    assert len(removed) == 1
    for prop in ("mbid", "mb_type", "mb_hash", "mb_updated_at", "mb_dump_version", "mb_relations_hash"):
        assert f"n.{prop}" in removed[0]
    deleted = tx.queries("DELETE r RETURN count(*)")
    assert any("[r:MEMBER_OF]" in query for query in deleted)
    # Every version the sweep compares against is the dump's, and nothing unstamped was swept
    # without proof that an earlier dump was stamped.
    assert {parameters.get("version") for query, parameters in tx.calls if "$version" in query} == {"20261201"}
    assert not tx.queries("mb_dump_version IS NULL AND")


async def test_unstamped_data_is_withdrawn_only_once_an_earlier_dump_was_stamped() -> None:
    tx = ScriptedTx(sweep_rules(proven=True, nodes=[], edges=[]))

    await deliver(service.on_label_message, completion("20261201"), tx)

    selects = tx.queries("WITH n LIMIT $limit")
    assert "n.mb_dump_version IS NULL" in selects[0]  # unstamped pass first
    assert "n.mb_dump_version < $version" in selects[1]
    assert not tx.queries("-[r:")  # only the artists stream owns relationships


async def test_releases_lose_their_media_with_their_enrichment() -> None:
    tx = ScriptedTx(sweep_rules(proven=False, nodes=["r1"], edges=[], node_type="Release"))

    await deliver(service.on_release_message, completion("20261201"), tx)

    summary = [parameters for query, parameters in tx.calls if query == _projections.RELEASE_MEDIA_SUMMARY_BATCH_CYPHER]
    assert summary == [
        {"rows": [{"discogs_id": "r1", "families": None, "medium_count": None, "medium_ids": []}], "source": _projections.MEDIA_SOURCE}
    ]
    assert tx.queries(_projections.LOCK_MEDIA_FAMILIES_CYPHER)
    assert "n.mb_media_families" in tx.queries("REMOVE n.mbid")[0]


MASTERS_READ = "MATCH (n:Master) WHERE n.mb_dump_version < $version WITH n LIMIT $limit RETURN n.id"


def chunks(tx: ScriptedTx) -> list[list[str]]:
    """The ids each chunk of the node sweep locked."""
    return [parameters["ids"] for query, parameters in tx.calls if "SET n._withdraw_lock" in query]


async def test_the_sweep_reads_its_candidates_once_and_withdraws_them_in_chunks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_projections, "WITHDRAWAL_CHUNK", 2)
    tx = ScriptedTx(sweep_rules(proven=False, nodes=["1", "2", "3", "4", "5"], edges=[], node_type="Master"))
    before = service.enrichment_stats["entities_withdrawn"]

    await deliver(service.on_release_group_message, completion("20261201"), tx)

    assert len(tx.queries(MASTERS_READ)) == 1  # one read, however many chunks
    assert chunks(tx) == [["1", "2"], ["3", "4"], ["5"]]
    assert service.enrichment_stats["entities_withdrawn"] == before + 5


async def test_a_pass_with_more_than_one_read_holds_reads_again_once_it_withdrew_those(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_projections, "WITHDRAWAL_CHUNK", 2)
    monkeypatch.setattr(_projections, "WITHDRAWAL_READ", 3)
    tx = ScriptedTx(sweep_rules(proven=False, nodes=["1", "2", "3", "4", "5"], edges=[], node_type="Master"))

    await deliver(service.on_release_group_message, completion("20261201"), tx)

    assert [parameters["limit"] for query, parameters in tx.calls if MASTERS_READ in query] == [3, 3]
    assert chunks(tx) == [["1", "2"], ["3"], ["4", "5"]]


class StaleTx(ScriptedTx):
    """A ScriptedTx over Master nodes and their stamps, whose chunks change what the next read finds."""

    def __init__(self, stamps: dict[str, str]) -> None:
        super().__init__()
        self.stamps = stamps
        self.before_chunk: Any = lambda _number: None

    async def run(self, query: str, **parameters: Any) -> Rows:
        if "SET n._withdraw_lock" in query:
            self.before_chunk(len(chunks(self)) + 1)
        rows = await super().run(query, **parameters)
        if MASTERS_READ in query or "SET n._withdraw_lock" in query:
            ids = [key for key in parameters.get("ids", self.stamps) if self.stamps.get(key, "9") < parameters["version"]]
            return Rows([{"id": key} for key in ids[: parameters.get("limit")]])
        if "REMOVE n.mbid" in query:
            for key in parameters["ids"]:
                del self.stamps[key]
        return rows


async def test_a_node_refreshed_between_the_read_and_its_chunk_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_projections, "WITHDRAWAL_CHUNK", 2)
    tx = StaleTx(dict.fromkeys("12345", "20261101"))
    tx.before_chunk = lambda number: tx.stamps.update({"4": "20270101"}) if number == 2 else None

    await deliver(service.on_release_group_message, completion("20261201"), tx)

    assert tx.stamps == {"4": "20270101"}
    assert len(tx.queries(MASTERS_READ)) == 2  # a candidate was lost, so the pass looks once more


async def test_what_becomes_stale_in_place_of_a_lost_candidate_is_withdrawn_too() -> None:
    """As when another replica's startup split moves a stale assertion to a new edge after the read."""
    tx = StaleTx({"1": "20261101", "2": "20261101"})

    def moved(number: int) -> None:
        if number == 1:
            del tx.stamps["2"]
            tx.stamps["2b"] = "20261101"

    tx.before_chunk = moved
    await deliver(service.on_release_group_message, completion("20261201"), tx)

    assert tx.stamps == {}
    assert chunks(tx) == [["1", "2"], ["2b"]]


async def test_a_pass_that_can_withdraw_nothing_ends_and_the_sweep_counts_as_not_finished(monkeypatch: pytest.MonkeyPatch) -> None:
    """Three damaged nodes come back with every read: the sweep withdraws the rest and says so, instead of reading for ever."""
    monkeypatch.setattr(_projections, "WITHDRAWAL_CHUNK", 2)
    damaged = [{"id": None}] * 3
    pending = ["1", "2", "3"]
    tx = StateTx(
        [
            (_projections.count_applied_query("release-groups"), [{"applied": 0}]),
            (MASTERS_READ, lambda _parameters: [*damaged, *({"id": key} for key in pending)]),
            ("SET n._withdraw_lock", lambda parameters: [{"id": key} for key in parameters["ids"] if key]),
            ("REMOVE n.mbid", lambda parameters: [pending.remove(key) for key in parameters["ids"]] and []),
        ]
    )
    # Blocked by an older dump: a sweep that does not finish must not lift that either.
    tx.state["release-groups"] = {**StateTx.blank(), "blocked": True}
    refused: list[Any] = []
    monkeypatch.setattr(service.logger, "error", lambda message, **details: refused.append((message, details)))

    async with asyncio.timeout(5):
        result = await deliver(service.on_release_group_message, completion("20261201"), tx)

    assert result.settlement is Settlement.ACK  # a requeue would only find them again
    assert pending == []
    assert len(tx.queries(MASTERS_READ)) == 3  # the first withdrew three; the next two nothing
    [(_, details)] = [entry for entry in refused if "did not finish" in entry[0]]
    assert (details["data_type"], details["left"], details["nodes"]) == ("release-groups", 3, 3)
    [(_, recorded)] = [call for call in tx.calls if call[0] == _projections.REFUSE_WITHDRAWAL]
    assert (recorded["version"], recorded["reason"]) == ("20261201", "sweep_incomplete")
    assert tx.state["release-groups"]["blocked"] is True
    assert not tx.queries(_projections.LIFT_CONTRACT_BLOCK)


async def test_a_pass_goes_on_while_each_second_read_makes_progress() -> None:
    rounds = iter([0, 1, 0, 1, 0, 0])
    read, withdraw = AsyncMock(return_value=["damaged", "x"]), AsyncMock(side_effect=lambda *_args, **_options: (next(rounds), 0))

    with patch.object(service, "graph", graph_with(ScriptedTx())):
        assert await service._withdraw_stale(read, withdraw) == (2, 0, 2)
    assert next(rounds, None) is None


async def test_a_sweep_that_stops_part_way_finds_the_rest_when_it_is_delivered_again(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_projections, "WITHDRAWAL_CHUNK", 2)
    tx = StaleTx(dict.fromkeys("12345", "20261101"))

    def stop(number: int) -> None:
        if number == 2:
            raise RuntimeError("the process stops here")

    tx.before_chunk = stop
    with patch.object(service, "graph", graph_with(tx)), pytest.raises(RuntimeError, match="stops here"):
        await service.sweep_withdrawn("release-groups", "20261201", {"release-groups": 0})
    assert sorted(tx.stamps) == ["3", "4", "5"]  # the first chunk was committed

    tx.before_chunk = lambda _number: None
    tx.calls.clear()
    await deliver(service.on_release_group_message, completion("20261201"), tx)
    assert tx.stamps == {}
    assert chunks(tx) == [["3", "4"], ["5"]]


@pytest.mark.parametrize("version", [None, "2026-01", "bench"])
async def test_a_signal_without_a_dump_version_sweeps_nothing(version: Any) -> None:
    tx = ScriptedTx()

    result = await deliver(service.on_artist_message, completion(version), tx)

    assert result.settlement is Settlement.ACK
    assert tx.calls == []
    assert service.completed_files == {"artists"}


# ── Contract violations block the sweep, across restarts ─────────────────


class StateTx(ScriptedTx):
    """A ScriptedTx that also keeps the persisted contract-violation nodes, as Neo4j would.

    The state lives on the instance, not in the service module, so resetting the module state
    between deliveries is a restart against the same database.
    """

    def __init__(self, rules: list[tuple[str, Any]] | None = None) -> None:
        super().__init__(rules)
        self.state: dict[str, dict[str, Any]] = {}

    @staticmethod
    def blank() -> dict[str, Any]:
        return {
            "blocked": False,
            "violation_versions": [],
            "unversioned_violation": False,
            "blocked_version": None,
            "gated_version": None,
            "gate": None,
        }

    async def run(self, query: str, **parameters: Any) -> Rows:
        stream = parameters.get("stream")
        state = self.state
        if query == _projections.FLAG_CONTRACT_VIOLATION:
            self.calls.append((query, parameters))
            node = state.setdefault(stream, self.blank())
            node["blocked"] = True
            version = parameters["version"]
            if version is None:
                node["unversioned_violation"] = True
            elif version not in node["violation_versions"]:
                node["violation_versions"] = [*node["violation_versions"], version]
            return Rows([])
        if query == _projections.BLOCKED_STREAMS:
            self.calls.append((query, parameters))
            return Rows([{"stream": name} for name, node in state.items() if node["blocked"]])
        if query == _projections.LOCK_CONTRACT_STATE:
            self.calls.append((query, parameters))
            return Rows([dict(state.setdefault(stream, self.blank()))])
        if query == _projections.WRITE_CONTRACT_STATE:
            self.calls.append((query, parameters))
            state[stream].update({key: value for key, value in parameters.items() if key != "stream"})
            return Rows([])
        if query == _projections.LIFT_CONTRACT_BLOCK:
            self.calls.append((query, parameters))
            node = state.get(stream)
            lifted = int(node is not None and not node["violation_versions"] and not node["unversioned_violation"])
            if lifted:
                node["blocked"] = False
            return Rows([{"lifted": lifted, "remaining": int(node is not None and node["blocked"])}])
        return await super().run(query, **parameters)


V1, V2 = "20261201", "20261215"
RENAMED_ARTIST = {"id": "mb-a", "discogs_id": "1", "relations": []}  # discogs_artist_id renamed upstream


def restart() -> None:
    """A fresh process against the same database: every in-memory trace of the violation is gone."""
    service.contract_violations = dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0)
    service.contract_blocked_streams = set()
    service._violation_persisted = set()
    service._pending_violations = {}
    service._contract_state_lock = None


def swept(tx: ScriptedTx) -> bool:
    return bool(tx.queries("WITH n LIMIT $limit"))


async def test_a_violation_survives_a_restart_and_blocks_the_sweep() -> None:
    tx = StateTx(sweep_rules(proven=True, nodes=["1"], edges=["MEMBER_OF-1-2"]))

    rejected = await deliver(service.on_artist_message, RENAMED_ARTIST, tx)
    assert rejected.settlement is Settlement.REJECT
    assert tx.state["artists"]["blocked"] is True
    assert tx.state["artists"]["unversioned_violation"] is True  # the record carried no dump version

    restart()
    with patch.object(service, "graph", graph_with(tx)):
        assert await service.load_contract_state() == ["artists"]
    assert service._contract_violation_types() == ["artists"]  # health reads the persisted flag

    result = await deliver(service.on_artist_message, completion(V1), tx)

    assert result.settlement is Settlement.ACK
    assert not swept(tx)
    assert not tx.queries("REMOVE n.mbid")
    assert tx.state["artists"]["blocked"] is True
    assert tx.state["artists"]["blocked_version"] == V1
    assert tx.state["artists"]["unversioned_violation"] is False  # attributed to V1, and closed
    assert service.completed_files == {"artists"}


async def test_a_repeated_signal_of_the_violating_dump_does_not_sweep() -> None:
    tx = StateTx(sweep_rules(proven=True, nodes=["1"], edges=[]))
    await deliver(service.on_artist_message, RENAMED_ARTIST, tx)
    await deliver(service.on_artist_message, completion(V1), tx)
    restart()

    await deliver(service.on_artist_message, completion(V1), tx)

    assert not swept(tx)
    assert tx.state["artists"]["blocked"] is True


async def test_a_clean_newer_dump_sweeps_and_lifts_the_block() -> None:
    tx = StateTx(sweep_rules(proven=True, nodes=["1"], edges=["MEMBER_OF-1-2"]))
    await deliver(service.on_artist_message, RENAMED_ARTIST, tx)
    await deliver(service.on_artist_message, completion(V1), tx)
    restart()
    with patch.object(service, "graph", graph_with(tx)):
        await service.load_contract_state()

    await deliver(service.on_artist_message, completion(V2), tx)

    assert swept(tx)
    assert len(tx.queries("REMOVE n.mbid")) == 1
    assert tx.state["artists"]["blocked"] is False
    assert service._contract_violation_types() == []


async def test_a_violation_in_the_next_dump_keeps_it_blocked() -> None:
    tx = StateTx(sweep_rules(proven=True, nodes=["1"], edges=[]))
    await deliver(service.on_artist_message, RENAMED_ARTIST, tx)
    await deliver(service.on_artist_message, completion(V1), tx)

    await deliver(service.on_artist_message, RENAMED_ARTIST, tx)  # same process: the next dump's
    await deliver(service.on_artist_message, completion(V2), tx)

    assert not swept(tx)
    assert tx.state["artists"]["blocked_version"] == V2


async def test_a_rename_writes_the_state_once_per_dump() -> None:
    tx = StateTx()
    for _ in range(3):
        await deliver(service.on_artist_message, RENAMED_ARTIST, tx)

    assert len(tx.queries(_projections.FLAG_CONTRACT_VIOLATION)) == 1
    assert service.contract_violations["artists"] == 3


async def test_a_violation_recorded_after_the_gate_is_not_lifted() -> None:
    tx = StateTx()
    tx.state["artists"] = {**StateTx.blank(), "blocked": True, "violation_versions": [V2]}

    assert await _projections.lift_contract_block(tx, "artists") is False
    assert tx.state["artists"]["blocked"] is True


async def test_a_violation_that_cannot_be_persisted_is_retried_not_rejected() -> None:
    from neo4j.exceptions import ServiceUnavailable

    class Unavailable(StateTx):
        async def run(self, query: str, **parameters: Any) -> Rows:
            if query == _projections.FLAG_CONTRACT_VIOLATION:
                raise ServiceUnavailable("down")
            return await super().run(query, **parameters)

    result = await deliver(service.on_artist_message, RENAMED_ARTIST, Unavailable())

    assert result.settlement is not Settlement.REJECT
    assert service.contract_violations["artists"] == 0
    assert service._pending_violations == {"artists": {None}}  # still guards the next signal
    assert service.contract_blocked_streams == {"artists"}


async def test_a_pending_violation_is_flushed_before_the_signal_is_decided() -> None:
    from neo4j.exceptions import ServiceUnavailable

    class FailsOnce(StateTx):
        failed = False

        async def run(self, query: str, **parameters: Any) -> Rows:
            if query == _projections.FLAG_CONTRACT_VIOLATION and not self.failed:
                self.failed = True
                raise ServiceUnavailable("down")
            return await super().run(query, **parameters)

    tx = FailsOnce(sweep_rules(proven=True, nodes=["1"], edges=[]))
    await deliver(service.on_artist_message, RENAMED_ARTIST, tx)  # requeued; its retry is behind the signal

    result = await deliver(service.on_artist_message, completion(V1), tx)

    assert result.settlement is Settlement.ACK
    assert not swept(tx)
    assert tx.state["artists"]["blocked_version"] == V1
    assert service._pending_violations == {"artists": set()}


async def test_a_signal_whose_pending_violation_cannot_be_flushed_is_retried() -> None:
    from neo4j.exceptions import ServiceUnavailable

    class Unavailable(StateTx):
        async def run(self, query: str, **parameters: Any) -> Rows:
            if query == _projections.FLAG_CONTRACT_VIOLATION:
                raise ServiceUnavailable("down")
            return await super().run(query, **parameters)

    tx = Unavailable(sweep_rules(proven=True, nodes=["1"], edges=[]))
    await deliver(service.on_artist_message, RENAMED_ARTIST, tx)

    result = await deliver(service.on_artist_message, completion(V1), tx)

    assert result.settlement is not Settlement.ACK
    assert not swept(tx)
    assert "artists" not in service.completed_files


async def test_a_violation_is_attributed_to_its_records_dump() -> None:
    """A record of the next dump, handled before this dump's signal, blocks the next dump only."""
    tx = StateTx(sweep_rules(proven=True, nodes=["1"], edges=[]))
    await deliver(service.on_artist_message, {**RENAMED_ARTIST, "dump_version": V2}, tx)

    await deliver(service.on_artist_message, completion(V1), tx)
    assert swept(tx)
    assert tx.state["artists"]["violation_versions"] == [V2]

    restart()
    sweeps = len(tx.queries("WITH n LIMIT $limit"))
    await deliver(service.on_artist_message, completion(V2), tx)
    assert len(tx.queries("WITH n LIMIT $limit")) == sweeps
    assert tx.state["artists"]["blocked_version"] == V2


async def test_an_older_signal_neither_sweeps_nor_closes_a_newer_violation() -> None:
    tx = StateTx(sweep_rules(proven=True, nodes=["1"], edges=[]))
    await deliver(service.on_artist_message, completion(V2), tx)
    await deliver(service.on_artist_message, {**RENAMED_ARTIST, "dump_version": "20270101"}, tx)
    sweeps = len(tx.queries("WITH n LIMIT $limit"))

    result = await deliver(service.on_artist_message, completion(V1), tx)

    assert result.settlement is Settlement.ACK
    assert len(tx.queries("WITH n LIMIT $limit")) == sweeps
    assert tx.state["artists"]["violation_versions"] == ["20270101"]
    assert tx.state["artists"]["gated_version"] == V2


async def test_a_retried_signal_keeps_its_decision_and_a_later_dumps_violation() -> None:
    """A signal requeued after a failed sweep comes back behind the next dump's records."""
    tx = StateTx(sweep_rules(proven=True, nodes=["1"], edges=[]))
    tx.state["artists"] = {**StateTx.blank(), "gated_version": V1, "gate": "sweep"}  # V1 decided, then its sweep failed
    await deliver(service.on_artist_message, RENAMED_ARTIST, tx)  # V2's record, no dump version

    await deliver(service.on_artist_message, completion(V1), tx)
    assert swept(tx)
    assert tx.state["artists"]["unversioned_violation"] is True  # not taken by V1's retry

    sweeps = len(tx.queries("WITH n LIMIT $limit"))
    await deliver(service.on_artist_message, completion(V2), tx)
    assert len(tx.queries("WITH n LIMIT $limit")) == sweeps


async def test_a_contract_violation_on_another_stream_does_not_stop_this_sweep() -> None:
    tx = StateTx(sweep_rules(proven=True, nodes=[], edges=[]))
    tx.state["releases"] = {**StateTx.blank(), "blocked": True, "unversioned_violation": True}

    await deliver(service.on_label_message, completion(V1), tx)

    assert len(tx.queries("WITH n LIMIT $limit")) == 2  # both passes of the labels sweep ran


async def test_a_failed_sweep_requeues_the_signal_without_completing_the_stream() -> None:
    class Failing(ScriptedTx):
        async def run(self, query: str, **parameters: Any) -> Rows:  # noqa: ARG002
            raise RuntimeError("boom")

    result = await deliver(service.on_artist_message, completion("20261201"), Failing())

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
            if query == _projections.COMPLETED_RUN and not release.is_set():
                return Rows([])  # the record asks which run it belongs to before it is written
            order.append("sweep")
            return Rows([])

    graph = graph_with(Tx())
    with patch.object(service, "graph", graph):
        record = asyncio.create_task(service.on_label_message(Delivery({"id": "mb-l", "discogs_label_id": "1", "dump_version": "20261201"})))
        await asyncio.sleep(0)
        signal = asyncio.create_task(service.on_label_message(Delivery(completion("20261201"))))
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
        signal = asyncio.create_task(service.on_label_message(Delivery(completion("20261201"))))
        await asyncio.sleep(0)  # the signal arrives and registers first
        # A delivery that arrives after the signal and has not settled while the signal runs.
        number, token = service._begin_delivery("labels")
        try:
            result = await asyncio.wait_for(signal, 1)
        finally:
            service._end_delivery("labels", number, token)

    assert result.settlement is Settlement.ACK
    assert tx.calls  # it swept


STALE = "r.source = 'musicbrainz' AND r.mb_dump_version < $version"


@pytest.mark.parametrize("edge_type", sorted(set(_projections.MB_RELATIONSHIP_MAP.values()) - _projections.SHARED_EDGE_TYPES))
async def test_relationship_withdrawal_deletes_every_stale_edge_of_a_type_only_musicbrainz_writes(edge_type: str) -> None:
    found = [{"id": "e1", "source": "2", "target": "10"}, {"id": "e2", "source": "30", "target": "2"}]
    tx = ScriptedTx([("DELETE r", [{"n": 2}]), (f"MATCH (s)-[r:{edge_type}]->(t) WHERE", found)])

    edges = await _projections.stale_relationships(tx, edge_type, "20261201", unstamped=False, limit=1000)
    assert await _projections.withdraw_stale_relationships(tx, edge_type, "20261201", edges, unstamped=False) == (2, 0)

    (read, read_parameters), lock_artists, (delete, parameters) = tx.calls
    # The candidates are read without a lock: an edge lock here would come before the artists'.
    assert f"WHERE {STALE} WITH s, r, t LIMIT $limit RETURN" in read and read_parameters == {"version": "20261201", "limit": 1000}
    assert not any(write in read for write in ("SET ", "REMOVE ", "CREATE ", "DELETE "))
    # Then both ends of every edge, each once and in the order of every relationship write here.
    assert lock_artists == (_projections.LOCK_ARTIST_ENDPOINTS_CYPHER, {"ids": ["10", "2", "30"]})
    # Then the edges, which are asked for the stamp again once they are locked.
    assert delete.endswith(f"SET r._withdraw_lock = true REMOVE r._withdraw_lock WITH r WHERE {STALE} DELETE r RETURN count(*) AS n")
    assert parameters == {"ids": ["e1", "e2"], "version": "20261201"}


async def test_relationship_withdrawal_spares_shared_edges_it_did_not_create() -> None:
    # e1 is marked, e2 is unmarked beside a Discogs edge, e3 is unmarked and alone; e4 was stamped
    # by a newer dump before the sweep got its locks, which the delete and the unclaim ask again.
    found = [{"id": f"e{band}", "source": "1", "target": target} for band, target in ((1, "4"), (2, "2"), (3, "3"), (4, "10"))]
    tx = ScriptedTx(
        [
            ("DELETE r", [{"n": 2}]),
            ("REMOVE r.source", [{"n": 1}]),
            (
                "_membership_lock",
                [
                    {"id": "e1", "member": "1", "band": "4", "discogs": False, "unmarked": False},
                    {"id": "e2", "member": "1", "band": "2", "discogs": False, "unmarked": True},
                    {"id": "d2", "member": "1", "band": "2", "discogs": True, "unmarked": False},
                    {"id": "e3", "member": "1", "band": "3", "discogs": False, "unmarked": True},
                    {"id": "e4", "member": "1", "band": "10", "discogs": False, "unmarked": True},
                    {"id": "d9", "member": "1", "band": "9", "discogs": True, "unmarked": False},
                ],
            ),
            ("LIMIT $limit", found),
        ]
    )

    edges = await _projections.stale_relationships(tx, "MEMBER_OF", "20261201", unstamped=False, limit=1000)
    assert await _projections.withdraw_stale_relationships(tx, "MEMBER_OF", "20261201", edges, unstamped=False) == (2, 1)

    (read, _), lock_artists, lock_edges, (unclaim, unclaimed), (delete, deleted) = tx.calls
    assert "SET " not in read
    assert lock_artists == (_projections.LOCK_ARTIST_ENDPOINTS_CYPHER, {"ids": ["1", "10", "2", "3", "4"]})
    assert lock_edges == (_projections.LOCK_AND_READ_MEMBERSHIPS_CYPHER, {"members": ["1"], "ids": ["e1", "e2", "e3", "e4"]})
    # Only e3 and e4 are the one edge of their two artists: Discogs may hold them, so they are never
    # deleted. e3 loses the claim; e4 is no longer stale, which the statement sees under the lock.
    assert unclaimed == {"ids": ["e3", "e4"], "version": "20261201"}
    assert f"r.mb_created IS NULL AND {STALE} REMOVE r.source, r.mb_dump_version, r.mb_owners" in unclaim
    # The delete asks for `source` and the stamp, so it leaves both alone.
    assert deleted == {"ids": ["e1", "e2", "e3", "e4"], "version": "20261201"}
    assert f"WITH r WHERE {STALE} DELETE r" in delete


async def test_nothing_to_withdraw_locks_nothing() -> None:
    tx = ScriptedTx()

    await deliver(service.on_artist_message, completion("20261201"), tx)

    assert tx.queries("WITH s, r, t LIMIT $limit") and tx.queries("WITH n LIMIT $limit")
    assert not tx.queries("_withdraw_lock") and not tx.queries("_edge_lock") and not tx.queries("_membership_lock")


async def test_no_statement_looks_for_a_discogs_edge_once_per_row() -> None:
    """Neo4j runs a subquery's plan once per incoming row, and can plan it as a scan of every relationship."""
    row = {"id": "e1", "member": "1", "band": "2", "source": "1", "target": "2", "shared": True, "n": 1, "discogs": False, "unmarked": True}
    split, withdrawal, retraction = (ScriptedTx([("MATCH", [row])]) for _ in range(3))
    await _projections.split_shared_memberships(split)
    edges = await _projections.stale_relationships(withdrawal, "MEMBER_OF", "20261201", unstamped=False, limit=1000)
    await _projections.withdraw_stale_relationships(withdrawal, "MEMBER_OF", "20261201", edges, unstamped=False)
    await _projections.retract_ambiguous_relationships(retraction, ["1"], "20261201")

    for tx in (split, withdrawal, retraction):
        assert _projections.LOCK_AND_READ_MEMBERSHIPS_CYPHER in tx.queries()
        for query in tx.queries():
            assert query.count("MATCH ") == 1 and "{ MATCH" not in query and "EXISTS" not in query, query
            assert "-[r]-" not in query, query  # an untyped edge can scan every type
            # An element id is a seek only with one relationship type; with more, start from an index seek.
            assert re.search(r"-\[r:\w+\]-", query) or "USING INDEX SEEK" in query or "[r:" not in query, query
            assert "USING INDEX" not in query.replace("USING INDEX SEEK", ""), query  # the plain hint allows an index scan
            # Only the ordered artist lock takes rows, and its index hint makes each one a seek.
            assert "UNWIND" not in query or query == _projections.LOCK_ARTIST_ENDPOINTS_CYPHER, query
    assert "USING INDEX SEEK n:Artist(id)" in _projections.LOCK_ARTIST_ENDPOINTS_CYPHER
    assert "USING INDEX SEEK s:Artist(id)" in _projections.LOCK_AND_READ_MEMBERSHIPS_CYPHER
    # Both are deleted in one pass: the unclaimed edge is not among them.
    marked = ScriptedTx([("_retract_lock", [row, {**row, "id": "e2", "shared": False}]), ("_membership_lock", [row])])
    await _projections.retract_ambiguous_relationships(marked, ["1"], "20261201")
    assert marked.calls[-1] == (_projections.DELETE_RETRACTED_CYPHER, {"artists": ["1"], "ids": ["e2"]})


def test_every_match_by_id_is_hinted_to_seek() -> None:
    """Without the hint Neo4j can plan a scan of every id of the label, depending on its statistics."""
    source = Path(_projections.__file__).read_text()
    cypher = re.sub(r'"\s*\n\s*f?"', "", source).replace("{{", "{").replace("}}", "}")  # join the literals, unescape the f-strings
    clauses = re.findall(r"\bMATCH (\(.*?)(?=\b(?:MATCH|WHERE|WITH|SET|REMOVE|UNWIND|MERGE|RETURN)\b|\"|\n)", cypher)
    by_id = [(clause, *node) for clause in clauses for node in re.findall(r"\((\w*|\{var\}):(\w+|\{label\}) \{id: ", clause)]

    assert len(by_id) == cypher.count(" {id: ") - len(re.findall(r"MERGE \(\w+:[^)]*? \{id: ", cypher))  # none was missed; MERGE takes no hint
    for clause, variable, label in by_id:
        assert variable and f"USING INDEX SEEK {variable}:{label}(id) " in clause, clause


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
    # Artists 2 and 10 hold two memberships, one in each direction; 2 also has one Discogs holds its
    # own edge beside.
    found = [{"id": "e1", "member": "2", "band": "10"}, {"id": "e2", "member": "10", "band": "2"}, {"id": "e3", "member": "2", "band": "30"}]
    under_lock = [{**edge, "discogs": False, "unmarked": True} for edge in found]
    under_lock.append({"id": "d3", "member": "2", "band": "30", "discogs": True, "unmarked": False})
    tx = ScriptedTx([("CREATE (s)", [{"n": 2}]), ("_membership_lock", under_lock), ("RETURN elementId(r)", found)])

    assert await _projections.split_shared_memberships(tx, limit=5) == (3, 2)

    (read, limit), (lock_artists, artists), (lock_edges, edges), (mark, marked), (split, split_edges) = tx.calls
    unmarked = "r.source = 'musicbrainz' AND r.mb_created IS NULL"
    # The candidates are read without a lock: an edge lock here would come before the artists'.
    assert f"WHERE {unmarked} WITH s, r, t LIMIT $limit RETURN" in read and limit == {"limit": 5}
    assert not any(write in read for write in ("SET ", "REMOVE ", "CREATE ", "DELETE "))
    # Then the artists, each once and in the order of every relationship write here, whichever way
    # the memberships point; then the edges.
    assert lock_artists == _projections.LOCK_ARTIST_ENDPOINTS_CYPHER and artists == {"ids": ["10", "2", "30"]}
    # One statement locks the candidates, and only then reads them again and Discogs' edges beside them.
    assert lock_edges == _projections.LOCK_AND_READ_MEMBERSHIPS_CYPHER and edges == {"members": ["10", "2"], "ids": ["e1", "e2", "e3"]}
    assert lock_edges.index("SET r._membership_lock = true REMOVE r._membership_lock") < lock_edges.index("r.source")
    # The edge beside a Discogs one needs no split, only its mark: it is no candidate any more.
    assert f"{unmarked} SET r.mb_created = true" in mark and marked == {"ids": ["e3"]}
    # Discogs keeps a shared edge and MusicBrainz gets its own.
    assert unmarked in split and split_edges == {"ids": ["e1", "e2"]}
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
        await _projections.stale_relationships(ScriptedTx(), "BY", "20261201", unstamped=False, limit=1000)
    with pytest.raises(ValueError, match="not a MusicBrainz relationship type"):
        await _projections.withdraw_stale_relationships(ScriptedTx(), "BY", "20261201", [("e1", "1", "2")], unstamped=False)


async def test_a_candidate_restamped_under_the_lock_is_kept() -> None:
    tx = ScriptedTx()  # the read under the lock finds none

    assert await _projections.withdraw_stale_nodes(tx, "artists", "20261201", ["9", "30", "4"], unstamped=False) == (0, 0)
    [(lock, parameters)] = tx.calls
    assert lock.index("SET n._withdraw_lock = true REMOVE n._withdraw_lock") < lock.index("WHERE n.mb_dump_version < $version")
    assert parameters["ids"] == ["30", "4", "9"]  # in the order every artist lock takes


@pytest.mark.parametrize(
    ("record_counts", "expected"),
    [
        ({"artists": 3}, 3),
        ({"artists": 0}, 0),
        ({"labels": 3}, None),
        ({"artists": -1}, None),
        ({"artists": "3"}, None),
        ({"artists": True}, None),
        (None, None),
        ([3], None),
    ],
)
def test_only_a_whole_non_negative_count_for_the_stream_is_an_expected_count(record_counts: Any, expected: int | None) -> None:
    assert service.expected_record_count(record_counts, "artists") == expected


@pytest.mark.parametrize(
    ("withdrawn", "held", "refused"),
    [(100, 100, False), (101, 10000, False), (101, 2020, False), (101, 2000, True), (5000, 10000, True)],
)
def test_the_share_guard_refuses_only_past_both_the_floor_and_the_share(withdrawn: int, held: int, refused: bool) -> None:
    with patch.object(service, "WITHDRAWAL_SHARE_FLOOR", 100), patch.object(service, "WITHDRAWAL_MAX_SHARE", 0.05):
        assert service._exceeds_share(withdrawn, held) is refused


def test_every_subquery_has_a_variable_scope_clause() -> None:
    """Neo4j deprecates `CALL { WITH x ... }` for `CALL (x) { ... }`, and the driver's notices are hidden in the service."""
    for path in Path(_projections.__file__).parent.glob("*.py"):
        assert not re.findall(r"\bCALL\s*\{", path.read_text()), path
    for query in (_projections.LOCK_MEDIA_MEDIUMS_CYPHER, _projections._ambiguity_cypher("Artist", ["mbid"])):
        assert re.search(r"\bCALL \(\w+\) \{ ", query), query
