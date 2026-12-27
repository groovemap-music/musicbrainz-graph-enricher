"""Live Neo4j checks that replaying unchanged MusicBrainz data writes nothing.

The gate is a stored digest compared inside the statement itself, so only a real Neo4j can show
that a matching digest really skips the SET (and the relationship and media writes behind it).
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
from brainzgraphinator import _projections


pytestmark = pytest.mark.integration

DUMP_VERSION = "20261201"  # every record carries a usable dump version (F2)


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
    await run(
        driver,
        "CREATE (:Artist {id: 'a1'}), (:Artist {id: 'a2'}), (:Label {id: 'l1'}), (:Master {id: 'm1'}), (:Release {id: 'r1'})",
    )
    try:
        yield driver
    finally:
        await run(driver, "MATCH (n) DETACH DELETE n")
        await driver.close()


@pytest.fixture(params=[True, False], ids=["batched", "per-message"])
def batched(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


def messages(**overrides: Any) -> list[tuple[Any, Delivery]]:
    artist = {
        "id": "mb-a1",
        "dump_version": DUMP_VERSION,
        "discogs_artist_id": "a1",
        "type": "Group",
        "relations": [{"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "a2", "direction": "forward"}],
    }
    release = {
        "id": "mb-r1",
        "dump_version": DUMP_VERSION,
        "discogs_release_id": "r1",
        "barcode": "123",
        "media": {"items": [{"medium": "cd", "family": "optical", "qty": 1}]},
    }
    artist.update(overrides.get("artist", {}))
    release.update(overrides.get("release", {}))
    return [
        (service.on_artist_message, Delivery(artist)),
        (service.on_label_message, Delivery({"id": "mb-l1", "dump_version": DUMP_VERSION, "discogs_label_id": "l1", "label_code": 7})),
        (service.on_release_group_message, Delivery({"id": "mb-m1", "dump_version": DUMP_VERSION, "discogs_master_id": "m1"})),
        (service.on_release_message, Delivery(release)),
        (service.on_artist_message, Delivery({"id": "mb-x", "dump_version": DUMP_VERSION, "discogs_artist_id": "unmatched", "relations": []})),
    ]


async def deliver(driver: AsyncDriver, batched: bool, work: list[tuple[Any, Delivery]]) -> list[Any]:
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", driver),
        patch.object(service, "BATCH_MODE", batched),
    ):
        return list(await asyncio.gather(*(handler(delivery) for handler, delivery in work)))


async def stamps(driver: AsyncDriver) -> dict[str, Any]:
    rows = await run(driver, "MATCH (n) WHERE n.mb_updated_at IS NOT NULL RETURN n.id AS id, n.mb_updated_at AS ts, n.mb_hash AS hash")
    return {row["id"]: (row["ts"], row["hash"]) for row in rows}


@pytest.mark.asyncio
async def test_replay_of_unchanged_data_rewrites_no_node(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, messages())
    first = await stamps(neo4j_driver)
    assert set(first) == {"a1", "l1", "m1", "r1"}
    assert all(hash_.startswith("v1:") for _, hash_ in first.values())

    await asyncio.sleep(0.01)  # a rewrite would take a later wall-clock stamp
    service.enrichment_stats["replays_skipped_unchanged"] = 0
    results = await deliver(neo4j_driver, batched, messages())

    assert await stamps(neo4j_driver) == first
    assert service.enrichment_stats["replays_skipped_unchanged"] == 4
    assert [r.outcome for r in results] == ["processed", "processed", "processed", "processed", "skipped"]
    assert all(r.settlement is Settlement.ACK for r in results)


@pytest.mark.asyncio
async def test_a_changed_payload_is_written_with_its_relationships_and_media(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await deliver(neo4j_driver, batched, messages())
    first = await stamps(neo4j_driver)
    await asyncio.sleep(0.01)

    changed = messages(
        artist={
            "type": "Person",
            "relations": [{"type": "teacher", "target_type": "artist", "target_discogs_artist_id": "a2", "direction": "forward"}],
        },
        release={"media": {"items": [{"medium": "dvd", "family": "optical", "qty": 2}]}},
    )
    await deliver(neo4j_driver, batched, changed)
    second = await stamps(neo4j_driver)

    assert second["a1"] != first["a1"]
    assert second["r1"] != first["r1"]
    assert second["l1"] == first["l1"]
    assert second["m1"] == first["m1"]
    assert await run(neo4j_driver, "MATCH (:Artist {id: 'a1'})-[e:TAUGHT]->(:Artist {id: 'a2'}) RETURN count(e) AS n") == [{"n": 1}]
    assert await run(neo4j_driver, "MATCH (a:Artist {id: 'a1'}) RETURN a.mb_type AS t") == [{"t": "Person"}]
    assert await run(neo4j_driver, "MATCH (:Release {id: 'r1'})-[e:ISSUED_ON {source: 'musicbrainz'}]->(m) RETURN m.id AS m, e.qty AS q") == [
        {"m": "dvd", "q": 2}
    ]


@pytest.mark.asyncio
async def test_a_node_enriched_before_the_gate_is_rewritten_once(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await run(neo4j_driver, "MATCH (a:Artist {id: 'a1'}) SET a.mbid = 'mb-a1', a.mb_updated_at = 'legacy'")

    await deliver(neo4j_driver, batched, messages())
    migrated = (await stamps(neo4j_driver))["a1"]
    assert migrated[0] != "legacy"
    assert migrated[1].startswith("v1:")

    await asyncio.sleep(0.01)
    await deliver(neo4j_driver, batched, messages())
    assert (await stamps(neo4j_driver))["a1"] == migrated


async def batch(driver: AsyncDriver, function: Any, records: list[dict[str, Any]]) -> list[bool]:
    stats = dict.fromkeys(service.enrichment_stats, 0)
    async with driver.session(database="neo4j") as session:
        outcome: list[bool] = []

        async def work(tx: Any) -> None:
            outcome.extend(await function(tx, records, stats))

        await session.execute_write(work)
    return outcome


@pytest.mark.asyncio
@pytest.mark.parametrize("stored_is_last", [True, False])
async def test_duplicate_records_in_one_batch_leave_the_last_one(neo4j_driver: AsyncDriver, stored_is_last: bool) -> None:
    older = {"id": "mb-a1", "dump_version": DUMP_VERSION, "discogs_artist_id": "a1", "type": "Group"}
    newer = {"id": "mb-a1", "dump_version": DUMP_VERSION, "discogs_artist_id": "a1", "type": "Person"}
    # Seed the node with the digest of whichever record will NOT be applied last, so one of the
    # two rows is an "unchanged replay" and the other is not: the order-sensitive case.
    seeded, delivered = ([newer], [older, newer]) if stored_is_last else ([older], [newer, older])
    assert await batch(neo4j_driver, _projections.enrich_artists_batch, seeded) == [_projections.Match.ENRICHED]

    assert await batch(neo4j_driver, _projections.enrich_artists_batch, delivered) == [_projections.Match.ENRICHED] * 2

    final = delivered[-1]
    assert await run(neo4j_driver, "MATCH (a:Artist {id: 'a1'}) RETURN a.mb_type AS t, a.mb_hash AS h") == [
        {"t": final["type"], "h": _projections.payload_hash(_projections._artist_row(final), [])}
    ]


@pytest.mark.asyncio
async def test_duplicate_releases_in_one_batch_keep_only_the_last_media(neo4j_driver: AsyncDriver) -> None:
    def release(medium: str) -> dict[str, Any]:
        return {
            "id": "mb-r1",
            "dump_version": DUMP_VERSION,
            "discogs_release_id": "r1",
            "media": {"items": [{"medium": medium, "family": "optical", "qty": 1}]},
        }

    assert await batch(neo4j_driver, _projections.enrich_releases_batch, [release("cd"), release("dvd")]) == [_projections.Match.ENRICHED] * 2

    rows = await run(neo4j_driver, "MATCH (:Release {id: 'r1'})-[:ISSUED_ON {source: 'musicbrainz'}]->(m) RETURN m.id AS id")
    assert rows == [{"id": "dvd"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("batched", [True, False], ids=["batched", "per-message"])
async def test_relation_to_a_missing_target_is_retried_until_it_resolves(neo4j_driver: AsyncDriver, batched: bool) -> None:
    artist = {
        "id": "mb-a1",
        "dump_version": DUMP_VERSION,
        "discogs_artist_id": "a1",
        "relations": [{"type": "teacher", "target_type": "artist", "target_discogs_artist_id": "late", "direction": "forward"}],
    }

    def work() -> list[tuple[Any, Delivery]]:
        return [(service.on_artist_message, Delivery(dict(artist)))]

    await deliver(neo4j_driver, batched, work())
    assert await run(neo4j_driver, "MATCH (:Artist {id: 'a1'})-[e:TAUGHT]->() RETURN count(e) AS n") == [{"n": 0}]
    assert await run(neo4j_driver, "MATCH (a:Artist {id: 'a1'}) RETURN a.mb_relations_hash AS h") == [{"h": None}]

    await run(neo4j_driver, "CREATE (:Artist {id: 'late'})")  # the target now exists
    await deliver(neo4j_driver, batched, work())  # an unchanged replay must still project it

    assert await run(neo4j_driver, "MATCH (:Artist {id: 'a1'})-[e:TAUGHT]->(:Artist {id: 'late'}) RETURN count(e) AS n") == [{"n": 1}]
    if batched:
        stored = await run(neo4j_driver, "MATCH (a:Artist {id: 'a1'}) RETURN a.mb_relations_hash AS h")
        assert stored[0]["h"] is not None
        before = dict(service.enrichment_stats)
        await deliver(neo4j_driver, batched, work())
        created, updated = (service.enrichment_stats[key] for key in ("relationships_created", "relationships_updated"))
        assert (created, updated) == (before["relationships_created"], before["relationships_updated"]) or (created, updated) == (0, 0)
        assert service.enrichment_stats["replays_skipped_unchanged"] >= 1


@pytest.mark.asyncio
async def test_an_unresolved_target_does_not_keep_the_relations_gate_open(neo4j_driver: AsyncDriver) -> None:
    resolved = {"type": "teacher", "target_type": "artist", "target_discogs_artist_id": "a2", "direction": "forward"}
    unresolved = {"type": "teacher", "target_type": "artist", "target_discogs_artist_id": None, "direction": "forward"}

    def work(*relations: dict[str, Any]) -> list[tuple[Any, Delivery]]:
        return [
            (
                service.on_artist_message,
                Delivery({"id": "mb-a1", "dump_version": DUMP_VERSION, "discogs_artist_id": "a1", "relations": list(relations)}),
            )
        ]

    async def stored() -> Any:
        rows = await run(neo4j_driver, "MATCH (a:Artist {id: 'a1'}) RETURN a.mb_relations_hash AS h")
        return rows[0]["h"]

    async def edges() -> int:
        return (await run(neo4j_driver, "MATCH (:Artist {id: 'a1'})-[e:TAUGHT]->() RETURN count(e) AS n"))[0]["n"]

    # One resolved and one null target: the first delivery writes and stores the digest, replays write nothing.
    await deliver(neo4j_driver, True, work(resolved, unresolved))
    first = await stored()
    assert first is not None
    assert await edges() == 1
    before = service.enrichment_stats["replays_skipped_unchanged"]
    for _ in range(2):
        await deliver(neo4j_driver, True, work(resolved, unresolved))
    assert await stored() == first
    assert service.enrichment_stats["replays_skipped_unchanged"] >= before + 2

    # The null target later resolves: the payload and its digest change, so the new edge is written.
    await run(neo4j_driver, "CREATE (:Artist {id: 'a3'})")
    resolved_later = {**unresolved, "target_discogs_artist_id": "a3"}
    await deliver(neo4j_driver, True, work(resolved, resolved_later))
    assert await edges() == 2
    assert await stored() not in (None, first)


@pytest.mark.asyncio
async def test_all_unresolved_targets_close_the_gate_with_nothing_to_write(neo4j_driver: AsyncDriver) -> None:
    unresolved = {"type": "teacher", "target_type": "artist", "target_discogs_artist_id": None, "direction": "forward"}
    await deliver(
        neo4j_driver,
        True,
        [(service.on_artist_message, Delivery({"id": "mb-a1", "dump_version": DUMP_VERSION, "discogs_artist_id": "a1", "relations": [unresolved]}))],
    )
    assert (await run(neo4j_driver, "MATCH (a:Artist {id: 'a1'}) RETURN a.mb_relations_hash AS h"))[0]["h"] is not None
    assert await run(neo4j_driver, "MATCH (:Artist {id: 'a1'})-[e]->() RETURN count(e) AS n") == [{"n": 0}]


@pytest.mark.asyncio
async def test_the_operator_override_forces_reprojection(neo4j_driver: AsyncDriver) -> None:
    await deliver(neo4j_driver, True, messages())
    first = await stamps(neo4j_driver)
    await run(neo4j_driver, "MATCH (:Artist {id: 'a1'})-[e:MEMBER_OF]->() DELETE e")  # drift to repair
    await asyncio.sleep(0.01)

    with patch.object(_projections, "REPLAY_GATE", False):
        await deliver(neo4j_driver, True, messages())

    second = await stamps(neo4j_driver)
    assert all(second[key][0] != first[key][0] for key in first)
    assert await run(neo4j_driver, "MATCH (:Artist {id: 'a1'})-[e:MEMBER_OF]->(:Artist {id: 'a2'}) RETURN count(e) AS n") == [{"n": 1}]
