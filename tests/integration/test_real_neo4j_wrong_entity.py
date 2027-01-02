"""Live Neo4j checks of every wrong-entity case, one per case, each asserting the final graph.

The ship-readiness review (F7) found that no real-database test started from a pre-existing Discogs
edge, a removed relation, a re-pointed Discogs id or two MBIDs on one Discogs id, and that the unit
suite's transaction doubles (tests/neo4j_doubles.py) cannot show MERGE semantics at all. The
artist and membership cases are in test_real_neo4j_withdrawal.py and
test_real_neo4j_ambiguous_match.py; this file covers the rest, for every stream and every
relationship type, on the batched and the per-message paths:

- F1, what MusicBrainz withdraws is withdrawn: a label, release group or release re-pointed to
  another Discogs id and then unlinked, an artist whose re-pointed link takes its relationships
  with it, and a removed relation of each of the eight types. A relation one end drops while the
  other end still asserts it stays.
- F3, two MBIDs on one Discogs id link neither: release groups and releases (with their media), in
  either order, and an ambiguous artist next to a Discogs membership.
- F4, another catalog's edge is never taken over: an edge of each of the eight types, with no
  `source` (as Discogs writes) or another catalog's, survives a MusicBrainz assertion of the same
  relation and its withdrawal with its properties unchanged.

Every final graph is then replayed (the same records, the same end-of-dump signal) to show it is a
fixed point: idempotency is only provable against a real MERGE.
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
from brainzgraphinator._projections import MB_RELATIONSHIP_MAP
from tests.discogs_memberships import discogs_artist, discogs_write_artists
from tests.integration import sent_records


pytestmark = pytest.mark.integration

OLD, NEW, NEWER = "20261101", "20261201", "20270101"
HANDLERS = {
    "artists": service.on_artist_message,
    "labels": service.on_label_message,
    "release-groups": service.on_release_group_message,
    "releases": service.on_release_message,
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


# What another catalog owns on each node; no MusicBrainz write or withdrawal may touch it.
DISCOGS_NODES = (
    "CREATE (:Artist {id: '1', name: 'one'}), (:Artist {id: '2', name: 'two'}), (:Artist {id: '3', name: 'three'}), "
    "(:Artist {id: '7', name: 'seven'}), (:Artist {id: '8', name: 'eight'}), "
    "(:Label {id: 'l1', name: 'label one'}), (:Label {id: 'l2', name: 'label two'}), "
    "(:Master {id: 'm1', title: 'master one'}), (:Master {id: 'm2', title: 'master two'}), "
    "(:Release {id: 'r1', title: 'release one'}), (:Release {id: 'r2', title: 'release two'})"
)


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
    await run(driver, DISCOGS_NODES)
    try:
        yield driver
    finally:
        await run(driver, "MATCH (n) DETACH DELETE n")
        await driver.close()


@pytest.fixture(params=[True, False], ids=["batched", "per-message"])
def batched(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


async def deliver(driver: AsyncDriver, batched: bool, data_type: str, *bodies: dict[str, Any]) -> list[Any]:
    """Deliver the bodies together: one flush when batched, one transaction each, in order, otherwise."""
    sent_records.record_sent(data_type, *bodies)
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", driver),
        patch.object(service, "BATCH_MODE", batched),
    ):
        if batched:
            results = list(await asyncio.gather(*(HANDLERS[data_type](Delivery(body)) for body in bodies)))
        else:
            # Overlapping transactions on one node would race its write lock, which is not what
            # these tests measure (test_real_neo4j_batching.py does).
            results = [await HANDLERS[data_type](Delivery(body)) for body in bodies]
    assert all(result.settlement is Settlement.ACK for result in results)
    return results


async def complete(driver: AsyncDriver, data_type: str, version: str) -> None:
    await deliver(driver, True, data_type, sent_records.extraction_complete(data_type, version))


async def snapshot(driver: AsyncDriver) -> dict[str, Any]:
    """The whole graph: every node's and every edge's properties, `mb_updated_at` and the run number of a stamp aside.

    Edges are a sorted list, so parallel edges between two nodes (one per catalog) all show.
    """

    def key(props: dict[str, Any]) -> str:
        return str(props.get("id", props.get("name")))

    def kept(props: dict[str, Any]) -> dict[str, Any]:
        return {
            name: service._projections.dump_of(value) if name in ("mb_dump_version", "version") else value
            for name, value in props.items()
            if name != "mb_updated_at"
        }

    # The enricher's own per-stream bookkeeping (see _projections.CONTRACT_STATE_LABEL) is not catalog data.
    nodes = await run(driver, f"MATCH (n) WHERE NOT n:{service._projections.CONTRACT_STATE_LABEL} RETURN labels(n)[0] AS label, properties(n) AS p")
    edges = await run(driver, "MATCH (a)-[r]->(b) RETURN properties(a) AS a, type(r) AS t, properties(b) AS b, properties(r) AS p")
    return {
        "nodes": {(row["label"], key(row["p"])): kept(row["p"]) for row in nodes},
        "edges": sorted(((key(row["a"]), row["t"], key(row["b"]), sorted(kept(row["p"]).items())) for row in edges), key=repr),
    }


async def assert_replay_changes_nothing(driver: AsyncDriver, batched: bool, data_type: str, version: str, *bodies: dict[str, Any]) -> None:
    """Replaying a dump's records and its end-of-dump signal changes no data.

    Once the dump is complete a replay counts as its next run, which only the stamps show.
    """
    before = await snapshot(driver)
    if bodies:
        await deliver(driver, batched, data_type, *bodies)
    await complete(driver, data_type, version)
    assert await snapshot(driver) == before


def mb_only(props: dict[str, Any]) -> dict[str, Any]:
    return {name: value for name, value in props.items() if name == "mbid" or name.startswith("mb_")}


async def node(driver: AsyncDriver, label: str, discogs_id: str) -> dict[str, Any]:
    rows = await run(driver, f"MATCH (n:{label} {{id: $id}}) RETURN properties(n) AS p", id=discogs_id)
    assert len(rows) == 1
    return {name: value for name, value in rows[0]["p"].items() if name != "mb_updated_at"}


async def media_of(driver: AsyncDriver, release_id: str) -> list[str]:
    rows = await run(driver, "MATCH (:Release {id: $id})-[e:ISSUED_ON]->(m:Medium) RETURN m.id AS m ORDER BY m", id=release_id)
    return [row["m"] for row in rows]


Edge = tuple[str, str, str, dict[str, Any]]


def in_order(edges: list[Edge]) -> list[Edge]:
    """Edges sorted by their content, so parallel edges compare whatever order Neo4j returns them in."""
    return sorted(edges, key=lambda edge: repr((*edge[:3], sorted(edge[3].items()))))


async def artist_edges(driver: AsyncDriver) -> list[Edge]:
    rows = await run(driver, "MATCH (a:Artist)-[r]->(b:Artist) RETURN a.id AS a, type(r) AS t, b.id AS b, properties(r) AS p")
    return in_order([(row["a"], row["t"], row["b"], dict(row["p"])) for row in rows])


def artist(mbid: str, discogs_id: str | None, version: str, *relations: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"id": mbid, "discogs_artist_id": discogs_id, "dump_version": version, "type": "Person", "relations": list(relations), **extra}


def relation(kind: str, target: str, direction: str = "forward") -> dict[str, Any]:
    return {"type": kind, "target_type": "artist", "target_discogs_artist_id": target, "direction": direction}


def mb_edge(version: str, *owners: str) -> dict[str, Any]:
    return {"source": "musicbrainz", "mb_created": True, "mb_dump_version": version, "mb_owners": list(owners)}


# ── F1: a re-pointed and then unlinked label, release group or release ───────

# Per stream: the Discogs label, the two Discogs ids a record is re-pointed between, how a record
# names its Discogs id, the record body, and one MusicBrainz property its node then holds.
STREAMS: dict[str, tuple[str, tuple[str, str], str, dict[str, Any], tuple[str, Any]]] = {
    "labels": ("Label", ("l1", "l2"), "discogs_label_id", {"type": "Original Production", "label_code": 7}, ("mb_label_code", 7)),
    "release-groups": (
        "Master",
        ("m1", "m2"),
        "discogs_master_id",
        {"type": "Album", "first_release_date": "1999"},
        ("mb_first_release_date", "1999"),
    ),
    "releases": (
        "Release",
        ("r1", "r2"),
        "discogs_release_id",
        {"barcode": "123", "media": {"items": [{"medium": "cd", "family": "optical", "qty": 1}]}},
        ("mb_barcode", "123"),
    ),
}
DISCOGS_PROPERTIES = {
    "Label": lambda discogs_id: {"id": discogs_id, "name": f"label {'one' if discogs_id == 'l1' else 'two'}"},
    "Master": lambda discogs_id: {"id": discogs_id, "title": f"master {'one' if discogs_id == 'm1' else 'two'}"},
    "Release": lambda discogs_id: {"id": discogs_id, "title": f"release {'one' if discogs_id == 'r1' else 'two'}"},
}


@pytest.mark.asyncio
@pytest.mark.parametrize("data_type", list(STREAMS))
async def test_a_repointed_then_unlinked_entity_leaves_nothing_behind(neo4j_driver: AsyncDriver, batched: bool, data_type: str) -> None:
    label, (first, second), id_key, body, (prop, value) = STREAMS[data_type]

    def record(discogs_id: str | None, version: str) -> dict[str, Any]:
        return {"id": "mbid-E", id_key: discogs_id, "dump_version": version, **body}

    await deliver(neo4j_driver, batched, data_type, record(first, OLD))
    await complete(neo4j_driver, data_type, OLD)
    assert (await node(neo4j_driver, label, first))[prop] == value

    # MusicBrainz moves the link to the other Discogs entity: the first node loses everything.
    await deliver(neo4j_driver, batched, data_type, record(second, NEW))
    await complete(neo4j_driver, data_type, NEW)
    assert await node(neo4j_driver, label, first) == DISCOGS_PROPERTIES[label](first)
    moved = await node(neo4j_driver, label, second)
    assert (moved["mbid"], moved[prop], moved["mb_dump_version"]) == ("mbid-E", value, NEW)
    if data_type == "releases":
        assert await media_of(neo4j_driver, first) == []
        assert await media_of(neo4j_driver, second) == ["cd"]
    await assert_replay_changes_nothing(neo4j_driver, batched, data_type, NEW, record(second, NEW))

    # Then it loses its Discogs link altogether: no node keeps it, and nothing else is touched.
    await deliver(neo4j_driver, batched, data_type, record(None, NEWER))
    await complete(neo4j_driver, data_type, NEWER)
    for discogs_id in (first, second):
        assert await node(neo4j_driver, label, discogs_id) == DISCOGS_PROPERTIES[label](discogs_id)
    assert await run(neo4j_driver, "MATCH ()-[e:ISSUED_ON]->() RETURN count(e) AS n") == [{"n": 0}]
    assert await run(neo4j_driver, "MATCH (m:Medium) RETURN count(m) AS n") == [{"n": 0}]
    await assert_replay_changes_nothing(neo4j_driver, batched, data_type, NEWER, record(None, NEWER))


# ── F1: an artist's relationships follow its link, and a removed relation goes ─


@pytest.mark.asyncio
async def test_a_repointed_artist_takes_its_relationships_with_it(neo4j_driver: AsyncDriver, batched: bool) -> None:
    member = relation("member of band", "3")
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, member))
    await complete(neo4j_driver, "artists", OLD)
    assert await artist_edges(neo4j_driver) == [("1", "MEMBER_OF", "3", mb_edge(OLD, "1"))]

    # The MusicBrainz artist was linked to the wrong Discogs artist; an editor fixes the link.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "2", NEW, member))
    await complete(neo4j_driver, "artists", NEW)

    assert await artist_edges(neo4j_driver) == [("2", "MEMBER_OF", "3", mb_edge(NEW, "2"))]
    assert mb_only(await node(neo4j_driver, "Artist", "1")) == {}
    assert (await node(neo4j_driver, "Artist", "2"))["mbid"] == "mbid-A"
    await assert_replay_changes_nothing(neo4j_driver, batched, "artists", NEW, artist("mbid-A", "2", NEW, member))


@pytest.mark.asyncio
@pytest.mark.parametrize(("kind", "edge_type"), sorted(MB_RELATIONSHIP_MAP.items()), ids=sorted(MB_RELATIONSHIP_MAP.values()))
async def test_a_removed_relation_of_any_type_is_deleted(neo4j_driver: AsyncDriver, batched: bool, kind: str, edge_type: str) -> None:
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relation(kind, "2")), artist("mbid-B", "2", OLD))
    await complete(neo4j_driver, "artists", OLD)
    assert await artist_edges(neo4j_driver) == [("1", edge_type, "2", mb_edge(OLD, "1"))]

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW), artist("mbid-B", "2", NEW))
    await complete(neo4j_driver, "artists", NEW)

    assert await artist_edges(neo4j_driver) == []
    # The artists themselves are still linked; only the relation went.
    assert (await node(neo4j_driver, "Artist", "1"))["mbid"] == "mbid-A"
    assert (await node(neo4j_driver, "Artist", "2"))["mbid"] == "mbid-B"
    await assert_replay_changes_nothing(neo4j_driver, batched, "artists", NEW, artist("mbid-A", "1", NEW), artist("mbid-B", "2", NEW))


@pytest.mark.asyncio
async def test_a_relation_one_end_drops_stays_while_the_other_end_asserts_it(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Both ends' records assert one membership; the next dump drops it from the member's record only.
    await deliver(
        neo4j_driver,
        batched,
        "artists",
        artist("mbid-A", "1", OLD, relation("member of band", "2")),
        artist("mbid-B", "2", OLD, relation("member of band", "1", "backward"), type="Group"),
    )
    await complete(neo4j_driver, "artists", OLD)
    assert await artist_edges(neo4j_driver) == [("1", "MEMBER_OF", "2", mb_edge(OLD, "1", "2"))]

    records = (artist("mbid-A", "1", NEW), artist("mbid-B", "2", NEW, relation("member of band", "1", "backward"), type="Group"))
    await deliver(neo4j_driver, batched, "artists", *records)
    await complete(neo4j_driver, "artists", NEW)

    [(start, edge_type, end, props)] = await artist_edges(neo4j_driver)
    assert (start, edge_type, end) == ("1", "MEMBER_OF", "2")
    assert props["source"] == "musicbrainz"
    assert props["mb_dump_version"] == NEW
    assert "2" in props["mb_owners"]
    await assert_replay_changes_nothing(neo4j_driver, batched, "artists", NEW, *records)


# ── F3: two MBIDs on one Discogs release group or release ────────────────────

TWINS = {
    "release-groups": (
        "Master",
        {"id": "mbid-RG-ALBUM", "discogs_master_id": "m1", "type": "Album", "first_release_date": "1999"},
        {"id": "mbid-RG-SINGLE", "discogs_master_id": "m1", "type": "Single", "first_release_date": "2001"},
    ),
    "releases": (
        "Release",
        {"id": "mbid-R-CD", "discogs_release_id": "r1", "barcode": "111", "media": {"items": [{"medium": "cd", "family": "optical", "qty": 1}]}},
        {"id": "mbid-R-LP", "discogs_release_id": "r1", "barcode": "222", "media": {"items": [{"medium": "vinyl", "family": "vinyl", "qty": 2}]}},
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("data_type", list(TWINS))
@pytest.mark.parametrize("order", ["first-second", "second-first"])
@pytest.mark.parametrize("grouping", ["one-flush", "one-each"])
async def test_two_mbids_on_one_discogs_id_link_neither(neo4j_driver: AsyncDriver, batched: bool, data_type: str, order: str, grouping: str) -> None:
    label, first, second = TWINS[data_type]
    records = [{**record, "dump_version": NEW} for record in ((first, second) if order == "first-second" else (second, first))]
    if grouping == "one-flush":
        await deliver(neo4j_driver, batched, data_type, *records)
    else:
        for record in records:
            await deliver(neo4j_driver, batched, data_type, record)

    discogs_id = str(first.get("discogs_master_id", first.get("discogs_release_id")))
    assert await node(neo4j_driver, label, discogs_id) == {
        **DISCOGS_PROPERTIES[label](discogs_id),
        "mb_ambiguous_mbids": sorted((first["id"], second["id"])),
        "mb_dump_version": NEW,
    }
    # A release keeps neither entity's media, and the media nodes they would have used are gone.
    assert await run(neo4j_driver, "MATCH ()-[e:ISSUED_ON]->() RETURN count(e) AS n") == [{"n": 0}]
    assert await run(neo4j_driver, "MATCH (m:Medium) RETURN count(m) AS n") == [{"n": 0}]
    await assert_replay_changes_nothing(neo4j_driver, batched, data_type, NEW, *records)


# ── F4: another catalog's edge of any type is never taken over ───────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(("kind", "edge_type"), sorted(MB_RELATIONSHIP_MAP.items()), ids=sorted(MB_RELATIONSHIP_MAP.values()))
@pytest.mark.parametrize("foreign", [{"weight": 1}, {"source": "discogs", "weight": 1}], ids=["no-source", "other-source"])
async def test_another_catalogs_edge_of_any_type_is_never_taken_over(
    neo4j_driver: AsyncDriver, batched: bool, kind: str, edge_type: str, foreign: dict[str, Any]
) -> None:
    await run(
        neo4j_driver,
        f"MATCH (a:Artist {{id: '1'}}), (b:Artist {{id: '2'}}) CREATE (a)-[r:{edge_type}]->(b) SET r = $props",
        props=foreign,
    )

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relation(kind, "2")))
    await complete(neo4j_driver, "artists", OLD)
    # Two edges, one per catalog: the other catalog's is exactly as it was.
    assert await artist_edges(neo4j_driver) == in_order([("1", edge_type, "2", foreign), ("1", edge_type, "2", mb_edge(OLD, "1"))])

    # MusicBrainz withdraws the relation: its own edge goes, the other catalog's stays.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)

    assert await artist_edges(neo4j_driver) == [("1", edge_type, "2", foreign)]
    await assert_replay_changes_nothing(neo4j_driver, batched, "artists", NEW, artist("mbid-A", "1", NEW))


@pytest.mark.asyncio
@pytest.mark.parametrize("order", list(itertools.permutations(["PERSON", "PROJECT"])), ids="-".join)
@pytest.mark.parametrize("grouping", ["one-flush", "one-each"])
async def test_an_ambiguous_artist_retracts_its_edges_and_leaves_a_discogs_membership_beside_them(
    neo4j_driver: AsyncDriver, batched: bool, order: tuple[str, str], grouping: str
) -> None:
    # Discogs already holds Discogs 7's membership of 8 (its pinned statements, writing 8 with
    # member 7); two MusicBrainz entities then claim 7.
    await discogs_write_artists(neo4j_driver, discogs_artist("8", members=("7",)))
    claims = {
        "PERSON": artist("mbid-PERSON", "7", NEW, relation("member of band", "8")),
        "PROJECT": artist("mbid-PROJECT", "7", NEW, relation("founder", "8"), type="Group"),
    }
    records = [claims[name] for name in order]
    if grouping == "one-flush":
        await deliver(neo4j_driver, batched, "artists", *records)
    else:
        for record in records:
            await deliver(neo4j_driver, batched, "artists", record)
    await complete(neo4j_driver, "artists", NEW)

    # Neither MBID is linked, neither entity's relationship is projected, Discogs' edge is untouched.
    assert mb_only(await node(neo4j_driver, "Artist", "7")) == {"mb_ambiguous_mbids": ["mbid-PERSON", "mbid-PROJECT"], "mb_dump_version": NEW}
    assert await artist_edges(neo4j_driver) == [("7", "MEMBER_OF", "8", {"listed_by_group": True})]
    await assert_replay_changes_nothing(neo4j_driver, batched, "artists", NEW, *records)
