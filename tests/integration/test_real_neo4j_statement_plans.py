"""Live Neo4j profiles of the statements the service runs per batch, with the prune of orphan media first.

What a statement costs depends on the plan Neo4j picked and on what it knew when it planned, which
a mocked transaction cannot show. Each step runs the service's own function, so the statements are
the ones it sends. The memberships' statements are profiled in test_real_neo4j_split_race.
"""

from __future__ import annotations

import os
import re
from typing import Any

import pytest
import pytest_asyncio
from common.media import medium_ids
from neo4j import AsyncDriver, AsyncGraphDatabase

from brainzgraphinator import _projections
from tests.profiled_tx import ProfiledTx


pytestmark = pytest.mark.integration

OLD, NEW, NEWER = "20261101", "20261201", "20270101"
CANDIDATES, CROWD = 200, 5000
ORPHAN_EVERY = 10  # one candidate medium in ten is an orphan; the others are still in use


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
    for label in ("Artist", "Release", "Label", "Master", "Medium"):
        await run(driver, f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS FOR (n:{label}) REQUIRE n.id IS UNIQUE")
    await run(driver, "CREATE CONSTRAINT family_name IF NOT EXISTS FOR (n:MediaFamily) REQUIRE n.name IS UNIQUE")
    for statement in _projections.RECORD_LEDGER_SCHEMA:
        await run(driver, statement)
    try:
        yield driver
    finally:
        await run(driver, "MATCH (n) DETACH DELETE n")
        await driver.close()


# ── The graphs ───────────────────────────────────────────────────────────


async def seed_media(tx: Any, candidates: int, crowd: int, releases: int) -> None:
    """`releases` releases hold `candidates` MusicBrainz media between them; a Discogs crowd issues `popular`.

    Nine candidates in ten are also issued by a Discogs release. Release c0 holds `popular` too only
    in `seed_popular`. Every medium is in one family, as most are in production.
    """
    for query in (
        "UNWIND range(0, $releases - 1) AS n CREATE (:Release {id: 'c' + toString(n), mbid: 'old', mb_dump_version: $old})",
        "MERGE (f:MediaFamily {name: 'optical'}) MERGE (p:Medium {id: 'popular'}) MERGE (p)-[:IN_FAMILY]->(f)",
        "MATCH (f:MediaFamily {name: 'optical'}) UNWIND range(0, $candidates - 1) AS n "
        "MATCH (r:Release {id: 'c' + toString(n % $releases)}) "
        "CREATE (r)-[:ISSUED_ON {source: 'musicbrainz', qty: 1}]->(m:Medium {id: 'm' + toString(n)})-[:IN_FAMILY]->(f) "
        "FOREACH (_ IN CASE WHEN n % $orphan_every = 0 THEN [] ELSE [1] END | "
        "CREATE (:Release {id: 'd' + toString(n)})-[:ISSUED_ON {source: 'discogs', qty: 1}]->(m))",
        "MATCH (p:Medium {id: 'popular'}) UNWIND range(1, $crowd) AS n "
        "CREATE (:Release {id: 'x' + toString(n)})-[:ISSUED_ON {source: 'discogs', qty: 1}]->(p)",
    ):
        await (await tx.run(query, releases=releases, candidates=candidates, crowd=crowd, orphan_every=ORPHAN_EVERY, old=OLD)).consume()


async def seed_one_release(tx: Any, candidates: int, crowd: int) -> None:
    await seed_media(tx, candidates, crowd, 1)


async def seed_many_releases(tx: Any, candidates: int, crowd: int) -> None:
    await seed_media(tx, candidates, crowd, candidates)


async def seed_popular(tx: Any, _candidates: int, crowd: int) -> None:
    await seed_media(tx, 0, crowd, 1)
    await (
        await tx.run("MATCH (r:Release {id: 'c0'}), (p:Medium {id: 'popular'}) CREATE (r)-[:ISSUED_ON {source: 'musicbrainz', qty: 1}]->(p)")
    ).consume()


async def seed_artists(tx: Any, candidates: int, crowd: int) -> None:
    """`candidates` artists, and a group that `crowd` other artists are Discogs members of."""
    await (await tx.run("UNWIND range(0, $n - 1) AS n CREATE (:Artist {id: 'a' + toString(n)})", n=candidates)).consume()
    await (await tx.run("CREATE (:Artist {id: 'G'})")).consume()
    await (
        await tx.run(
            "MATCH (g:Artist {id: 'G'}) UNWIND range(1, $n) AS n CREATE (:Artist {id: 'x' + toString(n)})-[:MEMBER_OF {listed_by_group: true}]->(g)",
            n=crowd,
        )
    ).consume()


async def seed_labels_and_masters(tx: Any, candidates: int, crowd: int) -> None:
    await (
        await tx.run("UNWIND range(0, $n - 1) AS n CREATE (:Label {id: 'n' + toString(n)}), (:Master {id: 'n' + toString(n)})", n=candidates + crowd)
    ).consume()


# ── What the service does to them ────────────────────────────────────────


def stats() -> dict[str, int]:
    return dict.fromkeys(
        (
            "entities_enriched",
            "entities_skipped_no_discogs_match",
            "relationships_created",
            "relationships_updated",
            "relationships_skipped_missing_side",
        ),
        0,
    )


def release(number: int) -> dict[str, Any]:
    """A record of release c`number` that lists one new medium, so every medium it had is dropped."""
    return {
        "id": f"mb-{number}",
        "discogs_release_id": f"c{number}",
        "dump_version": NEW,
        "media": {"items": [{"medium": "kept", "family": "optical", "qty": 1}]},
    }


def artist(number: int, version: str) -> dict[str, Any]:
    return {
        "id": f"mb-{number}",
        "discogs_artist_id": f"a{number}",
        "dump_version": version,
        "relations": [{"type": "member of band", "target_discogs_artist_id": "G"}],
    }


async def release_message(tx: Any, _candidates: int) -> None:
    """One release drops every candidate, on the per-message path."""
    await _projections.enrich_release(tx, release(0), stats())


async def release_flush(tx: Any, candidates: int) -> None:
    """Each release of a batch drops one candidate."""
    records = [release(number) for number in range(candidates)]
    assert await _projections.enrich_releases_batch(tx, records, stats()) == [_projections.Match.ENRICHED] * candidates
    await _projections.mark_applied(tx, "releases", records)


async def one_release_flush(tx: Any, _candidates: int) -> None:
    """A batch of one release, which drops everything it had."""
    await _projections.enrich_releases_batch(tx, [release(0)], stats())


async def releases_withdrawn(tx: Any, candidates: int) -> None:
    """The sweep of a newer dump, which no longer has the releases."""
    found = await _projections.stale_nodes(tx, "releases", NEW, unstamped=False, limit=_projections.WITHDRAWAL_READ)
    assert len(found) == candidates
    assert await _projections.withdraw_stale_nodes(tx, "releases", NEW, found, unstamped=False) == (candidates, 0)


async def releases_ambiguous(tx: Any, candidates: int) -> None:
    rows = [{"discogs_id": f"c{number}", "mb_dump_version": NEW, "mbids": ["1", "2"], "refused": []} for number in range(candidates)]
    assert len(await _projections.refuse_ambiguous(tx, "releases", rows)) == candidates


async def artist_message(tx: Any, _candidates: int) -> None:
    await _projections.enrich_artist(tx, artist(0, NEW), stats())


async def artist_flushes(tx: Any, candidates: int) -> None:
    """A batch that writes its memberships, then the same one from the next dump, which only stamps them."""
    for version in (NEW, NEWER):
        records = [artist(number, version) for number in range(candidates)]
        assert await _projections.enrich_artists_batch(tx, records, stats()) == [_projections.Match.ENRICHED] * candidates


async def label_and_master_flushes(tx: Any, candidates: int) -> None:
    ids = [f"n{number}" for number in range(candidates)]
    await _projections.enrich_labels_batch(tx, [{"id": i, "discogs_label_id": i, "dump_version": NEW} for i in ids], stats())
    await _projections.enrich_release_groups_batch(tx, [{"id": i, "discogs_master_id": i, "dump_version": NEW} for i in ids], stats())


async def profile(driver: AsyncDriver, seed: Any, step: Any, candidates: int, statistics: str, wrap: Any = ProfiledTx) -> ProfiledTx:
    """Profile `step` on a graph of `candidates` and a crowd, planned with the given `statistics`, and print it.

    fresh: planned right after the data was written. stale: planned on a graph of at most four
    candidates with no crowd, and the cached plan kept. resampled: planned after the statistics
    were rebuilt.
    """
    await run(driver, "CALL db.clearQueryCaches()")
    primed = None
    if statistics == "stale":
        few = min(candidates, 4)
        async with driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            await seed(tx, few, 0)
            await tx.commit()
        async with driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            primed = wrap(tx)
            await step(primed, few)
            await tx.rollback()
        await run(driver, "MATCH (n) DETACH DELETE n")

    async with driver.session(database="neo4j") as session:
        async with await session.begin_transaction() as tx:
            await seed(tx, candidates, CROWD)
            await tx.commit()
        if statistics == "resampled":
            await (await session.run("CALL db.resampleOutdatedIndexes()")).consume()
            await (await session.run("CALL db.prepareForReplanning()")).consume()
        async with await session.begin_transaction() as tx:
            profiled = wrap(tx)
            await step(profiled, candidates)
            await tx.commit()

    for position, ((hits, _), plan) in enumerate(zip(profiled.profiles, profiled.plans, strict=True)):
        print(f"{statistics} statement {position}: {hits} db hits for {candidates} candidates\n{plan}\n")
    if primed is not None:
        assert len(primed.profiles) == len(profiled.profiles)  # every statement was planned and cached
    return profiled


def assert_cost(profiled: ProfiledTx, candidates: int) -> None:
    """A statement costs what its candidates do, whatever the crowd: reading the crowd once is over the limit for one candidate.

    With 200 candidates it is not over the limit, so no plan may read a whole index, label or
    relationship type either: on a real graph one such read is millions of entries. Two are accepted:

    - One pass over the media vocabulary. Neo4j starts the media summary at the index of Medium ids
      when its statistics make that look cheaper than the release's own edges, and no hint prevents
      it, as `NOT m.id IN $medium_ids` is not a seek. Every catalog takes its Medium ids from the
      canonical media taxonomy, so a real graph has at most as many as that lists, fewer than these
      graphs do, and the pass does not grow with the catalog. It must not be repeated per row, which
      the limit on the whole statement would not notice.
    - The sweep looks for its candidates by reading the label, once per pass. It has no ids to seek.
    """
    assert not profiled.deprecations
    assert len(medium_ids()) < CANDIDATES  # the taxonomy is still small; if it is not, reconsider the scan
    media = candidates + 2  # and `popular` and `kept`
    for position, ((hits, names), operators, plan) in enumerate(zip(profiled.profiles, profiled.operators, profiled.plans, strict=True)):
        sweeps = "WITH n LIMIT $limit RETURN n.id AS id" in plan.splitlines()[0]
        scans = [
            (name, cost, details)
            for name, cost, details in operators
            if name.endswith("Scan")
            and not (re.search(r":(Medium|MediaFamily)\b", details) and name.startswith("Node") and cost <= media + 1)
            and not (sweeps and name == "NodeByLabelScan")
        ]
        assert not scans, (position, scans)
        assert hits < 1000 + 200 * candidates, (position, hits, names)


@pytest.mark.asyncio
@pytest.mark.parametrize("statistics", ["fresh", "stale", "resampled"])
@pytest.mark.parametrize(
    ("seed", "step"),
    [
        (seed_one_release, release_message),
        (seed_one_release, one_release_flush),
        (seed_many_releases, release_flush),
        (seed_many_releases, releases_withdrawn),
        (seed_many_releases, releases_ambiguous),
    ],
    ids=["message", "batch-of-one", "batch", "withdrawal", "ambiguous"],
)
async def test_the_medium_prune_does_not_read_the_graph_once_per_medium(neo4j_driver: AsyncDriver, seed: Any, step: Any, statistics: str) -> None:
    """200 media lose their MusicBrainz edge, 180 of them still in use, beside 5,000 other ISSUED_ON edges."""
    profiled = await profile(neo4j_driver, seed, step, CANDIDATES, statistics)

    left = {row["id"] for row in await run(neo4j_driver, "MATCH (m:Medium) RETURN m.id AS id")}
    assert left - {"kept"} == {"popular", *(f"m{number}" for number in range(CANDIDATES) if number % ORPHAN_EVERY)}
    assert_cost(profiled, CANDIDATES)


@pytest.mark.asyncio
@pytest.mark.parametrize("statistics", ["fresh", "stale", "resampled"])
@pytest.mark.parametrize("step", [release_message, one_release_flush], ids=["message", "batch"])
async def test_dropping_a_popular_medium_does_not_read_all_its_releases(neo4j_driver: AsyncDriver, step: Any, statistics: str) -> None:
    """One release drops a medium 5,000 others are issued on: one of them is enough to keep it."""
    profiled = await profile(neo4j_driver, seed_popular, step, 1, statistics)

    assert await run(neo4j_driver, "MATCH (:Release)-[e:ISSUED_ON]->(:Medium {id: 'popular'}) RETURN count(e) AS n") == [{"n": CROWD}]
    assert_cost(profiled, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("statistics", ["fresh", "stale", "resampled"])
@pytest.mark.parametrize(
    ("seed", "step", "candidates"),
    [(seed_artists, artist_message, 1), (seed_artists, artist_flushes, CANDIDATES), (seed_labels_and_masters, label_and_master_flushes, CANDIDATES)],
    ids=["artist-message", "artist-batches", "label-and-master-batches"],
)
async def test_the_other_batch_statements_cost_what_their_records_do(
    neo4j_driver: AsyncDriver, seed: Any, step: Any, candidates: int, statistics: str
) -> None:
    """The artists all join one group that has 5,000 other members."""
    assert_cost(await profile(neo4j_driver, seed, step, candidates, statistics), candidates)


@pytest.mark.asyncio
async def test_a_deprecated_statement_is_noticed(neo4j_driver: AsyncDriver) -> None:
    """`assert_cost` finds no deprecation notice in the service's statements; this is what one looks like."""
    async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
        profiled = ProfiledTx(tx)
        await profiled.run("UNWIND [1] AS x CALL { WITH x RETURN x + 1 AS y } RETURN y")
        assert profiled.deprecations
