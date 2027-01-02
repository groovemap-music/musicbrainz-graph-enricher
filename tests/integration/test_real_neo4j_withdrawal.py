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
    sent_records.record_sent(data_type, *bodies)
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", driver),
        patch.object(service, "BATCH_MODE", batched),
    ):
        results = list(await asyncio.gather(*(HANDLERS[data_type](Delivery(body)) for body in bodies)))
    assert all(result.settlement is Settlement.ACK for result in results)
    return results


async def complete(driver: AsyncDriver, data_type: str, version: str) -> None:
    await deliver(driver, True, data_type, sent_records.extraction_complete(data_type, version))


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


async def discogs_lists_the_membership(driver: AsyncDriver) -> None:
    """Discogs writes artist 2 with artist 1 among its members, with its pinned statements.

    They create or claim only the MEMBER_OF from 1 to 2 without `source`, and remove `mb_created`
    from that one (contracts/discogs-memberships).
    """
    await discogs_write_artists(driver, discogs_artist("2", members=("1",)))


async def memberships(driver: AsyncDriver) -> list[dict[str, Any]]:
    """Every MEMBER_OF from 1 to 2, parallel edges included, Discogs' (no `source`) first."""
    rows = await run(driver, "MATCH (:Artist {id: '1'})-[r:MEMBER_OF]->(:Artist {id: '2'}) RETURN properties(r) AS p")
    return sorted((row["p"] for row in rows), key=lambda props: "source" in props)


@pytest.mark.asyncio
async def test_a_discogs_membership_is_never_taken_over(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Evidence (F4): with a Discogs edge in place, the MusicBrainz event updated it (created 0,
    # updated 1) and relabelled it `source: 'musicbrainz'`.
    await discogs_lists_the_membership(neo4j_driver)  # Discogs' own edge
    created = service.enrichment_stats["relationships_created"]
    updated = service.enrichment_stats["relationships_updated"]

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))

    assert await memberships(neo4j_driver) == [
        {"listed_by_group": True},
        {"source": "musicbrainz", "mb_created": True, "mb_dump_version": OLD, "mb_owners": ["1"]},
    ]
    assert service.enrichment_stats["relationships_created"] == created + 1
    assert service.enrichment_stats["relationships_updated"] == updated

    # MusicBrainz withdraws the membership: its own edge goes, Discogs' is untouched.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)

    assert await memberships(neo4j_driver) == [{"listed_by_group": True}]


MB_OLD = {"source": "musicbrainz", "mb_created": True, "mb_dump_version": OLD, "mb_owners": ["1"]}

# What a Discogs enricher up to v0.11.3 did to every MEMBER_OF between the two artists, the
# MusicBrainz one included: it set its flag and removed the mark. Graphs still hold the result.
OLD_DISCOGS_MERGE = "MATCH (:Artist {id: '1'})-[r:MEMBER_OF]->(:Artist {id: '2'}) SET r.listed_by_group = true REMOVE r.mb_created"


@pytest.mark.asyncio
async def test_a_musicbrainz_membership_is_never_taken_over(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # The other load order: MusicBrainz first.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))
    await discogs_lists_the_membership(neo4j_driver)
    assert await memberships(neo4j_driver) == [{"listed_by_group": True}, MB_OLD]

    # Discogs withdraws the membership: its own edge goes, MusicBrainz's is untouched.
    await discogs_write_artists(neo4j_driver, discogs_artist("2"))
    assert await memberships(neo4j_driver) == [MB_OLD]

    # Discogs lists it again and MusicBrainz withdraws it: the other way round.
    await discogs_lists_the_membership(neo4j_driver)
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)
    assert await memberships(neo4j_driver) == [{"listed_by_group": True}]


@pytest.mark.asyncio
async def test_a_membership_an_older_discogs_took_over_only_loses_the_musicbrainz_claim(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))
    await run(neo4j_driver, OLD_DISCOGS_MERGE)
    assert await memberships(neo4j_driver) == [{"source": "musicbrainz", "listed_by_group": True, "mb_dump_version": OLD, "mb_owners": ["1"]}]

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)

    # Unclaimed, not deleted: the flag stays, so the edge is Discogs' alone.
    assert await memberships(neo4j_driver) == [{"listed_by_group": True}]


@pytest.mark.asyncio
async def test_a_musicbrainz_membership_beside_a_discogs_one_is_deleted_whatever_its_mark(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await discogs_lists_the_membership(neo4j_driver)
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))
    await run(neo4j_driver, OLD_DISCOGS_MERGE)  # a re-import by an older Discogs enricher matched both edges
    assert await memberships(neo4j_driver) == [
        {"listed_by_group": True},
        {"source": "musicbrainz", "listed_by_group": True, "mb_dump_version": OLD, "mb_owners": ["1"]},
    ]

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    await complete(neo4j_driver, "artists", NEW)

    # Not two plain edges: Discogs' own edge already holds its assertion.
    assert await memberships(neo4j_driver) == [{"listed_by_group": True}]


@pytest.mark.asyncio
@pytest.mark.parametrize("claimed", [False, True], ids=["discogs-only", "with-a-musicbrainz-claim"])
async def test_a_membership_one_discogs_end_still_lists_survives_the_other_ends_prune(
    neo4j_driver: AsyncDriver, batched: bool, claimed: bool
) -> None:
    both_ends = (discogs_artist("2", members=("1",)), discogs_artist("1", groups=("2",)))
    await discogs_write_artists(neo4j_driver, *both_ends)
    flags = {"listed_by_group": True, "listed_by_member": True}
    assert await memberships(neo4j_driver) == [flags]
    musicbrainz = [MB_OLD] if claimed else []
    if claimed:
        await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]))
        await discogs_write_artists(neo4j_driver, *both_ends)  # again, now beside the MusicBrainz edge
        assert await memberships(neo4j_driver) == [flags, *musicbrainz]

    # The group's record drops the member: its prune clears only the group's flag. The member's
    # record still lists the group, so the edge stays.
    await discogs_write_artists(neo4j_driver, discogs_artist("2"))
    assert await memberships(neo4j_driver) == [{"listed_by_member": True}, *musicbrainz]

    # The member's record drops the group too: with no flag left, Discogs' edge is deleted.
    await discogs_write_artists(neo4j_driver, discogs_artist("1"))
    assert await memberships(neo4j_driver) == musicbrainz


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

    # The edge given back to Discogs is marked unattributed: the split cannot tell whether Discogs asserts it.
    expected = [{"mb_created": True}, {"source": "musicbrainz", "mb_created": True, "mb_dump_version": OLD, "mb_owners": ["1"]}]
    assert await memberships(neo4j_driver) == expected
    assert await run(neo4j_driver, "MATCH ()-[r:TAUGHT]->() RETURN properties(r) AS p") == [{"p": {"source": "musicbrainz", "mb_dump_version": OLD}}]
    assert await split(neo4j_driver) == 0  # idempotent
    assert await memberships(neo4j_driver) == expected

    # From here on the two catalogs' assertions are separate edges. Discogs lists the membership,
    # and its write claims the edge given back and nothing else.
    await discogs_lists_the_membership(neo4j_driver)
    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]))
    assert await memberships(neo4j_driver) == [
        {"listed_by_group": True},
        {"source": "musicbrainz", "mb_created": True, "mb_dump_version": NEW, "mb_owners": ["1"]},
    ]
    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", NEWER))
    await complete(neo4j_driver, "artists", NEWER)
    assert await memberships(neo4j_driver) == [{"listed_by_group": True}]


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
    assert rows == [{"source": "musicbrainz", "created": True, "n": 5}, {"source": None, "created": True, "n": 5}]


LEGACY_MEMBERSHIP = (
    "MATCH (a:Artist {id: $a}), (b:Artist {id: $b}) CREATE (a)-[:MEMBER_OF {source: 'musicbrainz', mb_dump_version: $version, mb_owners: [$a]}]->(b)"
)


async def all_memberships(driver: AsyncDriver) -> list[tuple[str, str, dict[str, Any]]]:
    rows = await run(driver, "MATCH (a:Artist)-[r:MEMBER_OF]->(b:Artist) RETURN a.id AS a, b.id AS b, properties(r) AS p")
    return sorted(((row["a"], row["b"], row["p"]) for row in rows), key=lambda edge: (edge[0], edge[1], "source" in edge[2]))


@pytest.mark.asyncio
async def test_after_the_split_and_a_discogs_reprojection_no_membership_is_left_that_neither_catalog_asserts(
    neo4j_driver: AsyncDriver, batched: bool
) -> None:
    # Re-judge F4: the split turned a membership only MusicBrainz asserted into an edge that
    # looked like Discogs', and it outlived MusicBrainz's own withdrawal.
    await run(neo4j_driver, "CREATE (:Artist {id: '3', name: 'three'}), (:Artist {id: '4', name: 'four'})")
    await run(neo4j_driver, LEGACY_MEMBERSHIP, a="1", b="2", version=OLD)  # only MusicBrainz ever asserted it
    await run(neo4j_driver, LEGACY_MEMBERSHIP, a="3", b="4", version=OLD)  # a Discogs membership the old MERGE took over

    assert await split(neo4j_driver) == 2

    unattributed = {"mb_created": True}
    mb_old = {"source": "musicbrainz", "mb_created": True, "mb_dump_version": OLD}
    # Until Discogs writes either artist again, the split cannot attribute either edge it gave back.
    assert await all_memberships(neo4j_driver) == [
        ("1", "2", unattributed),
        ("1", "2", {**mb_old, "mb_owners": ["1"]}),
        ("3", "4", unattributed),
        ("3", "4", {**mb_old, "mb_owners": ["3"]}),
    ]

    # A Discogs load that re-projects every artist, with the pinned statements. Discogs lists 3 in
    # 4 (from both ends) and no membership between 1 and 2.
    await discogs_write_artists(
        neo4j_driver,
        discogs_artist("1"),
        discogs_artist("2"),
        discogs_artist("3", groups=("4",)),
        discogs_artist("4", members=("3",)),
    )

    # Its prune deleted the edge it does not list; its writes claimed the one it does, from both
    # ends (so both flags). Neither touched a MusicBrainz edge.
    both = {"listed_by_group": True, "listed_by_member": True}
    assert await all_memberships(neo4j_driver) == [
        ("1", "2", {**mb_old, "mb_owners": ["1"]}),
        ("3", "4", both),
        ("3", "4", {**mb_old, "mb_owners": ["3"]}),
    ]

    # MusicBrainz no longer has either membership: what is left is exactly what Discogs asserts.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW), artist("mbid-C", "3", NEW))
    await complete(neo4j_driver, "artists", NEW)

    assert await all_memberships(neo4j_driver) == [("3", "4", both)]


@pytest.mark.asyncio
@pytest.mark.parametrize("musicbrainz_mark", [True, False], ids=["mb-edge-marked", "mb-edge-unmarked"])
async def test_an_unattributed_edge_does_not_change_the_withdrawal_of_the_musicbrainz_edge_beside_it(
    neo4j_driver: AsyncDriver, batched: bool, musicbrainz_mark: bool
) -> None:
    await run(neo4j_driver, LEGACY_MEMBERSHIP, a="1", b="2", version=OLD)
    assert await split(neo4j_driver) == 1
    # MusicBrainz asserts the membership again, before Discogs wrote either artist.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]))
    assert await memberships(neo4j_driver) == [
        {"mb_created": True},
        {"source": "musicbrainz", "mb_created": True, "mb_dump_version": NEW, "mb_owners": ["1"]},
    ]
    if not musicbrainz_mark:
        # Beside a source-less edge, the MusicBrainz edge is deleted whatever its own mark says: the
        # unattributed edge must count as that edge, or this one would only be unclaimed.
        await run(neo4j_driver, "MATCH ()-[r:MEMBER_OF {source: 'musicbrainz'}]->() REMOVE r.mb_created")

    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEWER))
    await complete(neo4j_driver, "artists", NEWER)

    # The MusicBrainz edge is deleted, not unclaimed, and the sweep leaves the marked edge as it
    # was: still there, still reading as unattributed until Discogs writes 1 or 2.
    assert await memberships(neo4j_driver) == [{"mb_created": True}]
    assert service.enrichment_stats["relationships_withdrawn"] >= 1

    # The next Discogs write of artist 2, which does not list 1, deletes it.
    await discogs_write_artists(neo4j_driver, discogs_artist("2"))
    assert await memberships(neo4j_driver) == []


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
    # Applied after the signal found the dump complete, so it counts as the dump's next run.
    assert restored["mb_dump_version"] == service._projections.next_run(NEW)
    assert restored["mb_hash"].startswith("v1:")


# ── A contract violation blocks the sweep, across a restart ──────────────


class Rejectable(Delivery):
    def __init__(self, body: dict[str, Any]) -> None:
        super().__init__(body)
        self.settlements: list[bool] = []

    async def nack(self, *, requeue: bool) -> None:
        self.settlements.append(requeue)


def restart() -> None:
    """A fresh process against the same database: every in-memory trace of the violation is gone."""
    service.contract_violations = dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0)
    service.dead_lettered = dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0)
    service.contract_blocked_streams = set()
    service.withdrawal_blocks = {}
    service._violation_persisted = set()
    service._pending_violations = {}
    service._contract_state_lock = None
    service._write_batchers.clear()


async def contract_state(driver: AsyncDriver) -> list[dict[str, Any]]:
    return await run(
        driver,
        f"MATCH (s:{service._projections.CONTRACT_STATE_LABEL}) "
        "RETURN s.stream AS stream, s.blocked AS blocked, s.blocked_version AS blocked_version, s.unversioned_violation AS unversioned",
    )


@pytest.mark.asyncio
async def test_a_rename_blocks_the_sweep_across_a_restart_until_a_clean_dump(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", OLD), artist("mbid-B", "2", OLD))
    await complete(neo4j_driver, "artists", OLD)

    # Dump NEW: the producer renamed discogs_artist_id, so every record is dead-lettered.
    renamed = [
        Rejectable({"id": mbid, "discogs_id": discogs_id, "dump_version": NEW, "relations": []})
        for mbid, discogs_id in [("mbid-A", "1"), ("mbid-B", "2")]
    ]
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", neo4j_driver),
        patch.object(service, "BATCH_MODE", batched),
    ):
        results = await asyncio.gather(*(service.on_artist_message(delivery) for delivery in renamed))  # type: ignore[arg-type]
    assert [result.error_type for result in results] == ["ContractViolation"] * 2
    assert [delivery.settlements for delivery in renamed] == [[False], [False]]

    # The violation made health unhealthy; an orchestrator restarts the service for it.
    restart()
    with patch.object(service, "graph", neo4j_driver):
        assert await service.load_contract_state() == ["artists"]
    assert service._contract_violation_types() == ["artists"]

    await complete(neo4j_driver, "artists", NEW)
    props = await mb_properties(neo4j_driver)
    assert props["1"]["mbid"] == "mbid-A"  # not withdrawn: the dump still has both artists
    assert props["2"]["mbid"] == "mbid-B"
    assert await contract_state(neo4j_driver) == [{"stream": "artists", "blocked": True, "blocked_version": NEW, "unversioned": False}]

    # A repeat of NEW's signal after another restart still sweeps nothing.
    restart()
    await complete(neo4j_driver, "artists", NEW)
    assert (await mb_properties(neo4j_driver))["2"]["mbid"] == "mbid-B"

    # Dump NEWER, from a fixed producer, no longer has artist 2: it sweeps and lifts the block.
    restart()
    with patch.object(service, "graph", neo4j_driver):
        await service.load_contract_state()
    await deliver(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEWER))
    await complete(neo4j_driver, "artists", NEWER)
    props = await mb_properties(neo4j_driver)
    assert props["1"]["mb_dump_version"] == NEWER
    assert props["2"] == {}
    assert [row["blocked"] for row in await contract_state(neo4j_driver)] == [False]
    assert service._contract_violation_types() == []


@pytest.mark.asyncio
async def test_a_versioned_violation_blocks_its_own_dump_and_an_older_signal_changes_nothing(neo4j_driver: AsyncDriver) -> None:
    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", OLD), artist("mbid-B", "2", OLD))
    await complete(neo4j_driver, "artists", OLD)
    await deliver(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW), artist("mbid-B", "2", NEW))

    # A record of dump NEWER, handled before NEW's signal, is dead-lettered: it blocks NEWER, not NEW.
    early = Rejectable({"id": "mbid-B", "discogs_id": "2", "dump_version": NEWER, "relations": []})
    with patch.object(service, "shutdown_requested", False), patch.object(service, "graph", neo4j_driver):
        assert (await service.on_artist_message(early)).error_type == "ContractViolation"  # type: ignore[arg-type]
        await service.on_artist_message(Rejectable({"id": "mbid-C", "discogs_id": "3", "dump_version": NEWER, "relations": []}))  # type: ignore[arg-type]
    state = await run(neo4j_driver, f"MATCH (s:{service._projections.CONTRACT_STATE_LABEL}) RETURN s.violation_versions AS v")
    assert state == [{"v": [NEWER]}]  # recorded once

    await complete(neo4j_driver, "artists", NEW)  # clean: sweeps (nothing is stale) and keeps NEWER's violation
    assert (await mb_properties(neo4j_driver))["2"]["mb_dump_version"] == NEW

    restart()
    await complete(neo4j_driver, "artists", OLD)  # a late, older signal: no sweep, no state change
    await complete(neo4j_driver, "artists", NEWER)
    assert (await mb_properties(neo4j_driver))["2"]["mbid"] == "mbid-B"  # NEWER dead-lettered it: kept
    assert await contract_state(neo4j_driver) == [{"stream": "artists", "blocked": True, "blocked_version": NEWER, "unversioned": False}]
