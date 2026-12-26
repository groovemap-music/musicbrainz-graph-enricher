"""Live Neo4j checks that two MusicBrainz entities on one Discogs id link neither, in any order.

Nothing upstream makes the Discogs id unique, so one dump can resolve a person and their project
to the same Discogs artist. The graph must come out the same whatever order, and however batched,
their records arrive in: no MBID on the node, both MBIDs recorded as ambiguous, none of the
relationships only their own records asserted, and no self-loop. The decision is taken inside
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
EXPECTED_MEMBERSHIP = {"source": "musicbrainz", "mb_owners": ["8"], "mb_dump_version": NEW, "mb_created": True}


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
    # Only the membership Discogs 8's own record asserts survives; nothing loops on 7.
    assert state["edges"] == {("7", "MEMBER_OF", "8"): EXPECTED_MEMBERSHIP}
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
    await deliver(neo4j_driver, True, "artists", {"type": "extraction_complete", "version": OLD})
    assert (await graph_state(neo4j_driver))["nodes"]["7"] == {"mb_ambiguous_mbids": ["mbid-PERSON", "mbid-PROJECT"], "mb_dump_version": OLD}

    # The project's link was fixed in MusicBrainz: the next dump has only the person on 7.
    await deliver(neo4j_driver, batched, "artists", *at(NEW, PERSON))
    await deliver(neo4j_driver, True, "artists", {"type": "extraction_complete", "version": NEW})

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
