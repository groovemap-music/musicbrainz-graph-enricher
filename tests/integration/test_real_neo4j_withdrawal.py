"""Live Neo4j checks that what MusicBrainz withdraws is withdrawn from the graph.

Every write stamps the record's dump version, and extraction_complete sweeps what the dump no
longer asserts. Both are decided inside Cypher (stamp comparisons, the lock-then-recheck sweep),
so only a real Neo4j shows them.
"""

from __future__ import annotations

import asyncio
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
    await run(driver, "CREATE (:Artist {id: '1', name: 'one'}), (:Artist {id: '2', name: 'two'}), (:Release {id: 'r1', title: 'kept'})")
    try:
        yield driver
    finally:
        await run(driver, "MATCH (n) DETACH DELETE n")
        await driver.close()


@pytest.fixture(params=[True, False], ids=["batched", "per-message"])
def batched(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


async def deliver(driver: AsyncDriver, batched: bool, data_type: str, *bodies: dict[str, Any]) -> list[Any]:
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", driver),
        patch.object(service, "BATCH_MODE", batched),
    ):
        results = list(await asyncio.gather(*(HANDLERS[data_type](Delivery(body)) for body in bodies)))
    assert all(result.settlement is Settlement.ACK for result in results)
    return results


async def complete(driver: AsyncDriver, data_type: str, version: str) -> None:
    await deliver(driver, True, data_type, {"type": "extraction_complete", "version": version})


def artist(mbid: str, discogs_id: str | None, version: str, **extra: Any) -> dict[str, Any]:
    return {"id": mbid, "discogs_artist_id": discogs_id, "dump_version": version, "type": "Person", "relations": [], **extra}


async def mb_properties(driver: AsyncDriver, label: str = "Artist") -> dict[str, dict[str, Any]]:
    rows = await run(
        driver,
        f"MATCH (n:{label}) RETURN n.id AS id, [key IN keys(n) WHERE key = 'mbid' OR key STARTS WITH 'mb_' | [key, n[key]]] AS props",
    )
    return {row["id"]: dict(row["props"]) for row in rows}


async def edges(driver: AsyncDriver) -> dict[tuple[str, str, str], dict[str, Any]]:
    rows = await run(driver, "MATCH (a:Artist)-[r]->(b:Artist) RETURN a.id AS a, type(r) AS t, b.id AS b, properties(r) AS p")
    return {(row["a"], row["t"], row["b"]): row["p"] for row in rows}


@pytest.mark.asyncio
async def test_a_repointed_then_unlinked_artist_leaves_no_mbid_behind(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Evidence (E): one MusicBrainz artist re-pointed from Discogs 1 to 2, then losing its link.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD))
    await complete(neo4j_driver, "artists", OLD)

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "2", NEW))
    await complete(neo4j_driver, "artists", NEW)
    props = await mb_properties(neo4j_driver)
    assert props["1"] == {}
    assert props["2"]["mbid"] == "mbid-A"
    assert props["2"]["mb_dump_version"] == NEW

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", None, NEWER))
    await complete(neo4j_driver, "artists", NEWER)
    assert await mb_properties(neo4j_driver) == {"1": {}, "2": {}}
    # Only MusicBrainz's own properties go; the Discogs node is untouched.
    assert await run(neo4j_driver, "MATCH (a:Artist) RETURN a.id AS id, a.name AS name ORDER BY id") == [
        {"id": "1", "name": "one"},
        {"id": "2", "name": "two"},
    ]


@pytest.mark.asyncio
async def test_a_removed_relation_is_deleted_and_an_unchanged_one_kept(neo4j_driver: AsyncDriver, batched: bool) -> None:
    member = {"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "2", "direction": "forward"}
    teacher = {"type": "teacher", "target_type": "artist", "target_discogs_artist_id": "2", "direction": "forward"}
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[member, teacher]), artist("mbid-B", "2", OLD))
    await complete(neo4j_driver, "artists", OLD)
    assert set(await edges(neo4j_driver)) == {("1", "MEMBER_OF", "2"), ("1", "TAUGHT", "2")}

    # Evidence (D): MusicBrainz removes the membership. The teacher relation is unchanged, so on
    # the batched path its digest skips the MERGE; it must still be stamped and survive the sweep.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW, relations=[teacher]), artist("mbid-B", "2", NEW))
    if batched:
        await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEWER, relations=[teacher]), artist("mbid-B", "2", NEWER))
        version = NEWER
    else:
        version = NEW
    await complete(neo4j_driver, "artists", version)

    assert await edges(neo4j_driver) == {
        ("1", "TAUGHT", "2"): {"source": "musicbrainz", "mb_created": True, "mb_dump_version": version, "mb_owners": ["1"]},
    }


MEMBER = {"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "2", "direction": "forward"}
# What the Discogs enricher writes and re-asserts: a MEMBER_OF MERGE with no `source` in the
# pattern, which removes `mb_created` from every edge it matches (discogs-graph-enricher q4v3).
DISCOGS_MEMBERSHIP = "MATCH (a:Artist {id: '1'}), (b:Artist {id: '2'}) MERGE (a)-[r:MEMBER_OF]->(b) REMOVE r.mb_created"


async def memberships(driver: AsyncDriver) -> list[dict[str, Any]]:
    """Every MEMBER_OF from 1 to 2, parallel edges included, Discogs' (no `source`) first."""
    rows = await run(driver, "MATCH (:Artist {id: '1'})-[r:MEMBER_OF]->(:Artist {id: '2'}) RETURN properties(r) AS p")
    return sorted((row["p"] for row in rows), key=lambda props: "source" in props)


@pytest.mark.asyncio
async def test_a_discogs_membership_is_never_taken_over(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Evidence (F4): with a Discogs edge in place, the MusicBrainz event updated it (created 0,
    # updated 1) and relabelled it `source: 'musicbrainz'`.
    await run(neo4j_driver, "MATCH (a:Artist {id: '1'}), (b:Artist {id: '2'}) CREATE (a)-[:MEMBER_OF]->(b)")  # Discogs' own edge
    created = service.enrichment_stats["relationships_created"]
    updated = service.enrichment_stats["relationships_updated"]

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))

    assert await memberships(neo4j_driver) == [
        {},
        {"source": "musicbrainz", "mb_created": True, "mb_dump_version": OLD, "mb_owners": ["1"]},
    ]
    assert service.enrichment_stats["relationships_created"] == created + 1
    assert service.enrichment_stats["relationships_updated"] == updated

    # MusicBrainz withdraws the membership: its own edge goes, Discogs' is untouched.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)

    assert await memberships(neo4j_driver) == [{}]


@pytest.mark.asyncio
async def test_a_membership_discogs_took_over_only_loses_the_musicbrainz_claim(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))
    await run(neo4j_driver, DISCOGS_MEMBERSHIP)  # Discogs' MERGE matches the MusicBrainz edge
    assert await memberships(neo4j_driver) == [{"source": "musicbrainz", "mb_dump_version": OLD, "mb_owners": ["1"]}]

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)

    assert await memberships(neo4j_driver) == [{}]


@pytest.mark.asyncio
async def test_a_musicbrainz_membership_beside_a_discogs_one_is_deleted_whatever_its_mark(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await run(neo4j_driver, DISCOGS_MEMBERSHIP)
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))
    await run(neo4j_driver, DISCOGS_MEMBERSHIP)  # a Discogs re-import matches both edges and strips the mark
    assert await memberships(neo4j_driver) == [{}, {"source": "musicbrainz", "mb_dump_version": OLD, "mb_owners": ["1"]}]

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)

    # Not two plain edges: Discogs' own edge already holds its assertion.
    assert await memberships(neo4j_driver) == [{}]


async def split(driver: AsyncDriver) -> int:
    with patch.object(service, "graph", driver):
        return await service.split_shared_memberships()


@pytest.mark.asyncio
async def test_the_startup_split_gives_a_taken_over_discogs_membership_back(neo4j_driver: AsyncDriver) -> None:
    # A Discogs membership the old MERGE took over, as the evidence left it.
    await run(
        neo4j_driver,
        "MATCH (a:Artist {id: '1'}), (b:Artist {id: '2'}) "
        "CREATE (a)-[:MEMBER_OF {source: 'musicbrainz', mb_dump_version: $version, mb_owners: ['1']}]->(b)",
        version=OLD,
    )
    await run(
        neo4j_driver,
        "MATCH (a:Artist {id: '1'}), (b:Artist {id: '2'}) CREATE (a)-[:TAUGHT {source: 'musicbrainz', mb_dump_version: $version}]->(b)",
        version=OLD,
    )

    assert await split(neo4j_driver) == 1

    expected = [{}, {"source": "musicbrainz", "mb_created": True, "mb_dump_version": OLD, "mb_owners": ["1"]}]
    assert await memberships(neo4j_driver) == expected
    assert await run(neo4j_driver, "MATCH ()-[r:TAUGHT]->() RETURN properties(r) AS p") == [{"p": {"source": "musicbrainz", "mb_dump_version": OLD}}]
    assert await split(neo4j_driver) == 0  # idempotent
    assert await memberships(neo4j_driver) == expected

    # From here on the two catalogs' assertions are separate edges.
    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]))
    assert await memberships(neo4j_driver) == [{}, {**expected[1], "mb_dump_version": NEW}]
    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", NEWER))
    await complete(neo4j_driver, "artists", NEWER)
    assert await memberships(neo4j_driver) == [{}]


@pytest.mark.asyncio
async def test_the_startup_split_runs_in_chunks(neo4j_driver: AsyncDriver) -> None:
    await run(
        neo4j_driver,
        "UNWIND range(1, 5) AS i CREATE (a:Artist {id: 'm' + i})-[:MEMBER_OF {source: 'musicbrainz', mb_dump_version: $version}]->(:Artist {id: 'g' + i})",
        version=OLD,
    )

    with patch.object(service._projections, "WITHDRAWAL_CHUNK", 2):
        assert await split(neo4j_driver) == 5

    rows = await run(neo4j_driver, "MATCH ()-[r:MEMBER_OF]->() RETURN r.source AS source, r.mb_created AS created, count(*) AS n ORDER BY source")
    assert rows == [{"source": "musicbrainz", "created": True, "n": 5}, {"source": None, "created": None, "n": 5}]


@pytest.mark.asyncio
async def test_an_older_record_writes_nothing(neo4j_driver: AsyncDriver, batched: bool) -> None:
    member = {"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "2", "direction": "forward"}
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW, type="Group"))
    before = await mb_properties(neo4j_driver)

    # A dead letter from the previous dump, replayed after the newer one loaded.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, type="Person", relations=[member]))

    assert await mb_properties(neo4j_driver) == before
    assert before["1"]["mb_type"] == "Group"
    assert await edges(neo4j_driver) == {}
    assert service.enrichment_stats["records_skipped_older"] >= 1


@pytest.mark.asyncio
async def test_unstamped_data_waits_for_proof_of_an_earlier_stamped_dump(neo4j_driver: AsyncDriver) -> None:
    # Enriched before this service stamped versions, and delivered before a mid-dump deploy.
    await run(neo4j_driver, "MATCH (a:Artist {id: '1'}) SET a.mbid = 'legacy', a.mb_type = 'Group'")
    await deliver(neo4j_driver, True, "artists", artist("mbid-B", "2", NEW))
    await complete(neo4j_driver, "artists", NEW)
    assert (await mb_properties(neo4j_driver))["1"] == {"mbid": "legacy", "mb_type": "Group"}

    # A later dump that withdraws something proves the earlier one was stamped throughout.
    await complete(neo4j_driver, "artists", NEWER)
    assert await mb_properties(neo4j_driver) == {"1": {}, "2": {}}


@pytest.mark.asyncio
async def test_a_withdrawn_release_loses_its_media_and_orphaned_medium(neo4j_driver: AsyncDriver, batched: bool) -> None:
    release = {
        "id": "mb-r1",
        "discogs_release_id": "r1",
        "dump_version": OLD,
        "barcode": "123",
        "media": {"items": [{"medium": "cd", "family": "optical", "qty": 1}]},
    }
    await deliver(neo4j_driver, batched, "releases", release)
    assert await run(neo4j_driver, "MATCH (:Release {id: 'r1'})-[e:ISSUED_ON]->(m:Medium) RETURN m.id AS m") == [{"m": "cd"}]

    await complete(neo4j_driver, "releases", NEW)

    assert (await mb_properties(neo4j_driver, "Release"))["r1"] == {}
    assert await run(neo4j_driver, "MATCH (r:Release {id: 'r1'}) RETURN r.title AS title") == [{"title": "kept"}]
    assert await run(neo4j_driver, "MATCH (:Release {id: 'r1'})-[e:ISSUED_ON]->() RETURN count(e) AS n") == [{"n": 0}]
    assert await run(neo4j_driver, "MATCH (m:Medium) RETURN count(m) AS n") == [{"n": 0}]


@pytest.mark.asyncio
async def test_a_record_redelivered_behind_the_signal_is_restored(neo4j_driver: AsyncDriver) -> None:
    # A record that failed transiently is requeued behind extraction_complete: the sweep clears
    # its node, and the redelivery writes it back, digest and all.
    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", OLD))
    await complete(neo4j_driver, "artists", NEW)
    assert (await mb_properties(neo4j_driver))["1"] == {}

    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW))
    restored = (await mb_properties(neo4j_driver))["1"]
    assert restored["mbid"] == "mbid-A"
    assert restored["mb_dump_version"] == NEW
    assert restored["mb_hash"].startswith("v1:")
