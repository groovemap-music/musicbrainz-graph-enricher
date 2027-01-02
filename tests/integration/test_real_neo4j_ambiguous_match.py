"""Live Neo4j checks that two MusicBrainz entities on one Discogs id link neither, in any order.

Nothing upstream makes the Discogs id unique, so one dump can resolve a person and their project
to the same Discogs artist. The graph must come out the same whatever order, and however batched,
their records arrive in: no MBID on the node, both MBIDs recorded as ambiguous, no MusicBrainz
relationship touching it (whichever artist's record asserted it), and no self-loop. The decision is taken inside
Cypher (stamp comparisons, the ambiguity statement, edge owners), so only a real Neo4j shows it.
"""

from __future__ import annotations

import asyncio
import itertools
import os
from typing import Any
from unittest.mock import patch

import pytest
import pytest_asyncio
from common import Settlement
from meteorjson import dumps
from neo4j import AsyncDriver, AsyncGraphDatabase

import brainzgraphinator.brainzgraphinator as service
from tests.integration import sent_records


pytestmark = pytest.mark.integration

OLD, NEW = "20261101", "20261201"

PERSON = {
    "id": "mbid-PERSON",
    "discogs_artist_id": "7",
    "type": "Person",
    "relations": [
        {"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "8", "direction": "forward"},
        # The project is the other entity on Discogs 7: projecting this would be a self-loop.
        {"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "7", "direction": "forward"},
    ],
}
PROJECT = {
    "id": "mbid-PROJECT",
    "discogs_artist_id": "7",
    "type": "Group",
    "relations": [
        {"type": "founder", "target_type": "artist", "target_discogs_artist_id": "9", "direction": "forward"},
        {"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "7", "direction": "backward"},
    ],
}
# Discogs 8's own record asserts the same membership as the person, from its side.
BAND = {
    "id": "mbid-BAND",
    "discogs_artist_id": "8",
    "type": "Group",
    "relations": [{"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "7", "direction": "backward"}],
}


class Delivery:
    def __init__(self, body: dict[str, Any]) -> None:
        self.body = dumps(body)
        self.headers: dict[str, Any] = {}

    async def ack(self) -> None: ...

    async def nack(self, *, requeue: bool) -> None:
        raise AssertionError(f"unexpected nack requeue={requeue}")


async def run(driver: AsyncDriver, query: str, **parameters: Any) -> list[dict[str, Any]]:
    async with driver.session(database="neo4j") as session:
        result = await session.run(query, **parameters)
        return [dict(record) async for record in result]


@pytest_asyncio.fixture
async def neo4j_driver() -> AsyncDriver:
    driver = AsyncGraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"]),
    )
    await driver.verify_connectivity()
    await run(driver, "MATCH (n) DETACH DELETE n")
    sent_records.reset()
    with patch.object(service, "graph", driver):
        await service.ensure_record_ledger()
    for label in ("Artist", "Label", "Master", "Release", "Medium"):
        await run(driver, f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS FOR (n:{label}) REQUIRE n.id IS UNIQUE")
    await run(driver, "CREATE CONSTRAINT family_name IF NOT EXISTS FOR (n:MediaFamily) REQUIRE n.name IS UNIQUE")
    await run(driver, "CREATE (:Artist {id: '7', name: 'seven'}), (:Artist {id: '8', name: 'eight'}), (:Artist {id: '9', name: 'nine'})")
    await run(driver, "CREATE (:Label {id: 'l1', name: 'label'})")
    try:
        yield driver
    finally:
        await run(driver, "MATCH (n) DETACH DELETE n")
        await driver.close()


@pytest.fixture(params=[True, False], ids=["batched", "per-message"])
def batched(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


HANDLERS = {"artists": service.on_artist_message, "labels": service.on_label_message}


async def deliver(driver: AsyncDriver, batched: bool, data_type: str, *bodies: dict[str, Any]) -> list[Any]:
    """Deliver the bodies together: one flush when batched, one transaction each otherwise."""
    sent_records.record_sent(data_type, *bodies)
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", driver),
        patch.object(service, "BATCH_MODE", batched),
    ):
        if batched:
            results = list(await asyncio.gather(*(HANDLERS[data_type](Delivery(body)) for body in bodies)))
        else:
            # Separate transactions for one node must not overlap here: that would race the
            # node's write lock, which this test does not measure.
            results = [await HANDLERS[data_type](Delivery(body)) for body in bodies]
    assert all(result.settlement is Settlement.ACK for result in results)
    return results


def at(version: str, *records: dict[str, Any]) -> list[dict[str, Any]]:
    return [{**record, "dump_version": version} for record in records]


async def graph_state(driver: AsyncDriver) -> dict[str, Any]:
    nodes = await run(
        driver,
        "MATCH (n:Artist) RETURN n.id AS id, [key IN keys(n) WHERE key = 'mbid' OR key STARTS WITH 'mb_' AND key <> 'mb_updated_at' | [key, n[key]]] AS props",
    )
    edges = await run(driver, "MATCH (a:Artist)-[r]->(b:Artist) RETURN a.id AS a, type(r) AS t, b.id AS b, properties(r) AS p")
    return {
        "nodes": {row["id"]: dict(row["props"]) for row in nodes},
        "edges": {(row["a"], row["t"], row["b"]): dict(row["p"]) for row in edges},
    }


EXPECTED_SEVEN = {"mb_ambiguous_mbids": ["mbid-PERSON", "mbid-PROJECT"], "mb_dump_version": NEW}


@pytest.mark.asyncio
@pytest.mark.parametrize("order", list(itertools.permutations([PERSON, PROJECT, BAND])), ids=lambda order: "-".join(r["id"][5:] for r in order))
@pytest.mark.parametrize("grouping", ["one-flush", "one-each"])
async def test_two_mbids_on_one_discogs_id_link_neither_in_any_order(
    neo4j_driver: AsyncDriver, batched: bool, order: tuple[dict[str, Any], ...], grouping: str
) -> None:
    # Evidence (F3): a person and a group on Discogs 7 gave three graphs for three orders.
    before = service.enrichment_stats["entities_skipped_ambiguous_match"]
    if grouping == "one-flush":
        await deliver(neo4j_driver, batched, "artists", *at(NEW, *order))
    else:
        for record in at(NEW, *order):
            await deliver(neo4j_driver, batched, "artists", record)

    state = await graph_state(neo4j_driver)
    assert state["nodes"]["7"] == EXPECTED_SEVEN
    assert state["nodes"]["8"]["mbid"] == "mbid-BAND"
    assert state["nodes"]["9"] == {}
    # Re-judge F3: not even the membership Discogs 8's own record asserts survives, as 7 does not
    # say which of the two entities 8's member is; nothing loops on 7.
    assert state["edges"] == {}
    assert service.enrichment_stats["entities_skipped_ambiguous_match"] > before


@pytest.mark.asyncio
async def test_a_replay_of_the_same_dump_changes_nothing(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, "artists", *at(NEW, PERSON, PROJECT))
    first = await run(neo4j_driver, "MATCH (n:Artist {id: '7'}) RETURN n.mb_updated_at AS at")

    results = await deliver(neo4j_driver, batched, "artists", *at(NEW, PROJECT, PERSON))

    assert [result.outcome for result in results] == ["skipped", "skipped"]
    assert await run(neo4j_driver, "MATCH (n:Artist {id: '7'}) RETURN n.mb_updated_at AS at") == first
    assert (await graph_state(neo4j_driver))["nodes"]["7"] == EXPECTED_SEVEN


@pytest.mark.asyncio
async def test_the_next_dump_decides_again_and_the_sweep_keeps_the_verdict(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, "artists", *at(OLD, PERSON, PROJECT))
    await deliver(neo4j_driver, True, "artists", sent_records.extraction_complete("artists", OLD))
    assert (await graph_state(neo4j_driver))["nodes"]["7"] == {"mb_ambiguous_mbids": ["mbid-PERSON", "mbid-PROJECT"], "mb_dump_version": OLD}

    # The project's link was fixed in MusicBrainz: the next dump has only the person on 7.
    await deliver(neo4j_driver, batched, "artists", *at(NEW, PERSON))
    await deliver(neo4j_driver, True, "artists", sent_records.extraction_complete("artists", NEW))

    state = await graph_state(neo4j_driver)
    assert state["nodes"]["7"]["mbid"] == "mbid-PERSON"
    assert "mb_ambiguous_mbids" not in state["nodes"]["7"]
    assert set(state["edges"]) == {("7", "MEMBER_OF", "8")}


@pytest.mark.asyncio
async def test_an_older_record_does_not_reopen_an_ambiguous_node(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, "artists", *at(NEW, PERSON, PROJECT))

    await deliver(neo4j_driver, batched, "artists", *at(OLD, PERSON))

    assert (await graph_state(neo4j_driver))["nodes"]["7"] == EXPECTED_SEVEN


@pytest.mark.asyncio
async def test_labels_link_neither_too(neo4j_driver: AsyncDriver, batched: bool) -> None:
    first = {"id": "mbid-L1", "discogs_label_id": "l1", "dump_version": NEW, "label_code": 1}
    second = {"id": "mbid-L2", "discogs_label_id": "l1", "dump_version": NEW, "label_code": 2}

    await deliver(neo4j_driver, batched, "labels", second)
    await deliver(neo4j_driver, batched, "labels", first)

    rows = await run(neo4j_driver, "MATCH (l:Label {id: 'l1'}) RETURN l.mbid AS mbid, l.mb_label_code AS code, l.mb_ambiguous_mbids AS mbids")
    assert rows == [{"mbid": None, "code": None, "mbids": ["mbid-L1", "mbid-L2"]}]


# Two MusicBrainz entities on Discogs 7, neither with relations of its own, and a third artist on
# Discogs 9 whose record says it taught the entity it links through Discogs 7.
X = {"id": "mbid-X", "discogs_artist_id": "7", "type": "Person", "relations": []}
Y = {"id": "mbid-Y", "discogs_artist_id": "7", "type": "Group", "relations": []}
TEACHER = {
    "id": "mbid-C",
    "discogs_artist_id": "9",
    "type": "Person",
    "relations": [{"type": "teacher", "target_type": "artist", "target_discogs_artist_id": "7", "direction": "forward"}],
}
NEWER = "20270101"


@pytest.mark.asyncio
@pytest.mark.parametrize("order", list(itertools.permutations([X, Y, TEACHER])), ids=lambda order: "-".join(r["id"][5:] for r in order))
@pytest.mark.parametrize("grouping", ["one-flush", "one-each"])
async def test_no_relation_is_written_to_an_ambiguous_node_in_any_order(
    neo4j_driver: AsyncDriver, batched: bool, order: tuple[dict[str, Any], ...], grouping: str
) -> None:
    # Re-judge F3: C taught 7 was written although 7 was refused as ambiguous in the same dump.
    skipped = service.enrichment_stats["relationships_skipped_ambiguous"]
    if grouping == "one-flush":
        await deliver(neo4j_driver, batched, "artists", *at(NEW, *order))
    else:
        for record in at(NEW, *order):
            await deliver(neo4j_driver, batched, "artists", record)

    state = await graph_state(neo4j_driver)
    assert state["nodes"]["7"] == {"mb_ambiguous_mbids": ["mbid-X", "mbid-Y"], "mb_dump_version": NEW}
    assert state["nodes"]["9"]["mbid"] == "mbid-C"
    assert state["edges"] == {}
    # Written before 7 was found ambiguous, it was retracted; after, it was skipped and counted. One
    # flush refuses 7 before it writes any relation; per message, each record is its own transaction.
    teacher_last = (batched and grouping == "one-flush") or order[-1] is TEACHER
    assert (service.enrichment_stats["relationships_skipped_ambiguous"] > skipped) is teacher_last

    # The next dump has only X on 7. The teacher's record is unchanged, and arrives first, while 7
    # is still ambiguous for the older dump: its relation is written all the same.
    for record in at(NEWER, TEACHER, X):
        await deliver(neo4j_driver, batched, "artists", record)
    await deliver(neo4j_driver, True, "artists", sent_records.extraction_complete("artists", NEWER))
    assert service._withdrawal_blocks_snapshot() == {}

    state = await graph_state(neo4j_driver)
    assert state["nodes"]["7"]["mbid"] == "mbid-X"
    assert state["edges"] == {("9", "TAUGHT", "7"): {"source": "musicbrainz", "mb_created": True, "mb_dump_version": NEWER, "mb_owners": ["9"]}}


@pytest.mark.asyncio
async def test_an_edge_an_earlier_dump_wrote_goes_when_its_endpoint_becomes_ambiguous(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, "artists", *at(OLD, X, TEACHER))
    assert set((await graph_state(neo4j_driver))["edges"]) == {("9", "TAUGHT", "7")}

    # The new dump brings a second entity for 7 before the teacher's record: the old edge is not
    # left for the sweep to judge at the end of the dump, it goes now.
    await deliver(neo4j_driver, batched, "artists", *at(NEW, X, Y))
    assert (await graph_state(neo4j_driver))["edges"] == {}

    # The teacher's unchanged record, later in the same dump, does not bring it back.
    await deliver(neo4j_driver, batched, "artists", *at(NEW, TEACHER))
    assert (await graph_state(neo4j_driver))["edges"] == {}


EIGHT = {"id": "mbid-EIGHT", "discogs_artist_id": "8", "type": "Group", "relations": []}


@pytest.mark.asyncio
async def test_a_dump_that_retracts_an_edge_for_ambiguity_still_sweeps_and_the_next_one_restores_it(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Where the ambiguity retraction meets the withdrawal sweep: the dump that makes 7 ambiguous
    # retracts the teacher's edge, skips it when the teacher's record arrives, and still counts every
    # record it was sent as applied, so its sweep runs (8, dropped from that dump, is withdrawn)
    # without bringing the edge back or touching 7's verdict. The next dump links 7 and the edge.
    await deliver(neo4j_driver, batched, "artists", *at(OLD, X, TEACHER, EIGHT))
    await deliver(neo4j_driver, True, "artists", sent_records.extraction_complete("artists", OLD))
    assert service._withdrawal_blocks_snapshot() == {}
    assert set((await graph_state(neo4j_driver))["edges"]) == {("9", "TAUGHT", "7")}

    skipped = service.enrichment_stats["relationships_skipped_ambiguous"]
    await deliver(neo4j_driver, batched, "artists", *at(NEW, X, Y))
    await deliver(neo4j_driver, batched, "artists", *at(NEW, TEACHER))
    assert service.enrichment_stats["relationships_skipped_ambiguous"] > skipped
    await deliver(neo4j_driver, True, "artists", sent_records.extraction_complete("artists", NEW))

    assert service._withdrawal_blocks_snapshot() == {}
    state = await graph_state(neo4j_driver)
    assert state["edges"] == {}
    assert state["nodes"]["7"] == {"mb_ambiguous_mbids": ["mbid-X", "mbid-Y"], "mb_dump_version": NEW}
    assert (state["nodes"]["9"]["mbid"], state["nodes"]["9"]["mb_dump_version"]) == ("mbid-C", NEW)
    assert state["nodes"]["8"] == {}

    await deliver(neo4j_driver, batched, "artists", *at(NEWER, X, TEACHER))
    await deliver(neo4j_driver, True, "artists", sent_records.extraction_complete("artists", NEWER))

    assert service._withdrawal_blocks_snapshot() == {}
    state = await graph_state(neo4j_driver)
    assert state["nodes"]["7"]["mbid"] == "mbid-X"
    assert "mb_ambiguous_mbids" not in state["nodes"]["7"]
    assert state["edges"] == {("9", "TAUGHT", "7"): {"source": "musicbrainz", "mb_created": True, "mb_dump_version": NEWER, "mb_owners": ["9"]}}


@pytest.mark.asyncio
async def test_a_shared_membership_on_an_ambiguous_node_keeps_only_the_discogs_assertion(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Discogs and MusicBrainz hold the membership 9 -> 7 in one edge: an older Discogs enricher's
    # MERGE took the MusicBrainz edge over. The pinned statements no longer do, so it is set here.
    member = {**TEACHER, "relations": [{"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "7", "direction": "forward"}]}
    await deliver(neo4j_driver, batched, "artists", *at(OLD, X, member))
    await run(neo4j_driver, "MATCH (:Artist {id: '9'})-[r:MEMBER_OF]->(:Artist {id: '7'}) SET r.listed_by_group = true REMOVE r.mb_created")
    assert (await graph_state(neo4j_driver))["edges"] == {
        ("9", "MEMBER_OF", "7"): {"source": "musicbrainz", "listed_by_group": True, "mb_dump_version": OLD, "mb_owners": ["9"]}
    }

    await deliver(neo4j_driver, batched, "artists", *at(NEW, X, Y))

    # The MusicBrainz claim goes; the edge stays as Discogs', with the flag its group's record set.
    assert (await graph_state(neo4j_driver))["edges"] == {("9", "MEMBER_OF", "7"): {"listed_by_group": True}}
