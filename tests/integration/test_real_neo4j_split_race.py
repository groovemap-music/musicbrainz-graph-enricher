"""Live Neo4j checks of the startup split and the withdrawal sweep beside Discogs writes.

Each of the two and a Discogs write need a membership's two artists and its edge. Which locks each
takes, in which order, and what Neo4j does when they collide, only a real Neo4j shows. Discogs'
side runs the pinned statements (tests/discogs_memberships.py). Every wait has a time limit. The
number of retried deadlocks is printed, not asserted: `just test-integration` with `-rP` shows it.
"""

from __future__ import annotations

import asyncio
import os
from functools import partial
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest
import pytest_asyncio
from neo4j import AsyncDriver, AsyncGraphDatabase, AsyncManagedTransaction

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import _projections
from tests.discogs_memberships import discogs_artist, discogs_write, discogs_write_artists


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


pytestmark = pytest.mark.integration

BY_GROUP, BY_MEMBER = {"listed_by_group": True}, {"listed_by_member": True}
BOTH = {**BY_GROUP, **BY_MEMBER}
STAMP = {"mb_dump_version": "20261101", "mb_owners": ["1"]}
SHARED = {"source": "musicbrainz", **STAMP}  # one edge for both catalogs, as an older graph holds it
MB_EDGE = {**SHARED, "mb_created": True}
NEW = "20261201"  # the dump whose sweep finds STAMP stale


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
    await run(driver, "CREATE CONSTRAINT artist_id IF NOT EXISTS FOR (n:Artist) REQUIRE n.id IS UNIQUE")
    try:
        yield driver
    finally:
        await run(driver, "MATCH (n) DETACH DELETE n")
        await driver.close()


async def seed(driver: AsyncDriver, *edges: tuple[str, str, dict[str, Any]], edge_type: str = "MEMBER_OF") -> None:
    """The edges given as (member, group, properties), and their artists."""
    await run(
        driver,
        "UNWIND $rows AS row MERGE (m:Artist {id: row.member}) MERGE (g:Artist {id: row.band}) "
        f"CREATE (m)-[r:{edge_type}]->(g) SET r = row.props",
        rows=[{"member": member, "band": band, "props": props} for member, band, props in edges],
    )


async def memberships(driver: AsyncDriver) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Each pair's MEMBER_OF edges, Discogs' (no `source`) first. A list, so a doubled edge shows."""
    rows = await run(
        driver,
        "MATCH (m:Artist)-[r:MEMBER_OF]->(g:Artist) WITH m, g, r ORDER BY coalesce(r.source, '') "
        "RETURN m.id AS member, g.id AS band, collect(properties(r)) AS edges",
    )
    return {(row["member"], row["band"]): row["edges"] for row in rows}


class PausedTx:
    """A transaction that stops once, after its `pause_after`-th statement, so that a Discogs write can start."""

    def __init__(self, tx: AsyncManagedTransaction, started: asyncio.Event, pause_after: int) -> None:
        self.tx, self.started, self.pause_after = tx, started, pause_after
        self.statements = 0

    async def run(self, query: str, **parameters: Any) -> Any:
        result = await self.tx.run(query, **parameters)
        self.statements += 1
        if self.started.is_set() or self.statements != self.pause_after:
            return result
        rows = [record async for record in result]
        summary = await result.consume()
        self.started.set()
        await asyncio.sleep(1)  # Time for the write to take the locks it can get.
        return Buffered(rows, summary)


class Buffered:
    """A result already read from the server."""

    def __init__(self, rows: list[Any], summary: Any) -> None:
        self.rows, self.summary = rows, summary

    async def single(self) -> Any:
        return self.rows[0] if self.rows else None

    async def consume(self) -> Any:
        return self.summary

    async def __aiter__(self) -> Any:
        for row in self.rows:
            yield row


@pytest.mark.asyncio
async def test_the_split_holds_no_edge_while_it_waits_for_an_artist(neo4j_driver: AsyncDriver) -> None:
    """Neither transaction is managed, so a deadlock fails this test instead of being retried.

    Discogs holds artist 1, its record, before the split starts, and then wants the shared edge. A
    split that locked the edge first would hold it while it waits for artist 1: a deadlock. Artist 1
    is the first in the split's order, so this holds whatever order Discogs takes the others in.
    """
    await seed(neo4j_driver, ("1", "2", {**SHARED, **BY_GROUP}))

    async def split() -> tuple[int, int]:
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            counts = await _projections.split_shared_memberships(tx)
            await tx.commit()
            return counts

    async with asyncio.timeout(60):
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            await (await tx.run("MATCH (a:Artist {id: '1'}) SET a.name = 'one'")).consume()
            splitting = asyncio.create_task(split())
            try:
                done, _ = await asyncio.wait({splitting}, timeout=2)
                assert not done, "the split did not wait for the artist Discogs holds"
                await discogs_write(tx, discogs_artist("1", groups=("2",)))
                await tx.commit()
            except BaseException:
                splitting.cancel()
                await asyncio.gather(splitting, return_exceptions=True)
                raise
        # It found the edge before Discogs separated it, and read it again once it had the locks.
        assert await splitting == (1, 0)

    assert await memberships(neo4j_driver) == {("1", "2"): [BOTH, MB_EDGE]}


def report_retries(caplog: pytest.LogCaptureFixture) -> None:
    """Print how many transactions the driver ran again. How many is not asserted: see the lock order in _projections."""
    retried = [record.getMessage() for record in caplog.records if "will be retried" in record.getMessage()]
    deadlocks = [message for message in retried if "Deadlock" in message]
    print(f"transactions retried: {len(retried)}, of them deadlocks: {len(deadlocks)}")


async def overlap(driver: AsyncDriver, pause_after: int, step: Callable[[Any], Awaitable[Any]], *writes: Callable[[], Awaitable[None]]) -> Any:
    """Run `writes` while `step` pauses, all in managed transactions: an error one gives up on is raised. Returns what `step` did."""
    started = asyncio.Event()

    async def paused() -> Any:
        try:
            async with driver.session(database="neo4j") as session:
                return await session.execute_write(lambda tx: step(PausedTx(tx, started, pause_after)))
        finally:
            started.set()

    async def write(run_write: Callable[[], Awaitable[None]]) -> None:
        await started.wait()
        await run_write()

    async with asyncio.timeout(60):
        result, *_ = await asyncio.gather(paused(), *(write(run_write) for run_write in writes))
    return result


async def race(driver: AsyncDriver, pause_after: int, *batches: list[dict[str, Any]]) -> None:
    """Split while Discogs writes `batches`."""
    await overlap(
        driver, pause_after, _projections.split_shared_memberships, *(partial(discogs_write_artists, driver, *records) for records in batches)
    )


# The split's statements: read the candidates, lock the artists, lock the edges.
PAUSES = pytest.mark.parametrize("pause_after", [1, 2, 3], ids=["after-the-read", "holding-the-artists", "holding-artists-and-edges"])


@pytest.mark.asyncio
@PAUSES
@pytest.mark.parametrize(
    ("records", "expected"),
    [
        ([discogs_artist("1", groups=("2",))], BOTH),
        ([discogs_artist("2", members=("1",))], BY_GROUP),
        ([discogs_artist("2", members=("1",)), discogs_artist("1", groups=("2",))], BOTH),
    ],
    ids=["member", "group", "both-ends"],
)
async def test_a_discogs_write_during_the_split_gives_one_edge_per_catalog(
    neo4j_driver: AsyncDriver, caplog: pytest.LogCaptureFixture, pause_after: int, records: list[dict[str, Any]], expected: dict[str, Any]
) -> None:
    await seed(neo4j_driver, ("1", "2", {**SHARED, **BY_GROUP}))

    await race(neo4j_driver, pause_after, records)

    assert await memberships(neo4j_driver) == {("1", "2"): [expected, MB_EDGE]}
    report_retries(caplog)


@pytest.mark.asyncio
@PAUSES
async def test_two_memberships_of_the_same_artists_in_opposite_directions_are_both_split(
    neo4j_driver: AsyncDriver, caplog: pytest.LogCaptureFixture, pause_after: int
) -> None:
    await seed(neo4j_driver, ("1", "2", SHARED), ("2", "1", SHARED))

    await race(
        neo4j_driver,
        pause_after,
        [discogs_artist("1", members=("2",), groups=("2",))],
        [discogs_artist("2", members=("1",), groups=("1",))],
    )

    assert await memberships(neo4j_driver) == {("1", "2"): [BOTH, MB_EDGE], ("2", "1"): [BOTH, MB_EDGE]}
    report_retries(caplog)


@pytest.mark.asyncio
async def test_two_splits_and_many_discogs_writers_together_keep_every_membership(
    neo4j_driver: AsyncDriver, caplog: pytest.LogCaptureFixture
) -> None:
    """300 shared memberships between 100 artists, every artist delivered while two replicas split.

    Artists 20, 30 or 50 apart have a membership, and the ones 50 apart have one in each direction.
    """
    listings = (BOTH, BY_GROUP, BY_MEMBER)
    members: dict[str, list[str]] = {f"a{number}": [] for number in range(100)}
    groups: dict[str, list[str]] = {f"a{number}": [] for number in range(100)}
    stored: list[tuple[str, str, dict[str, Any]]] = []
    expected: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for number in range(300):
        member, band = f"a{number % 100}", f"a{(number % 100 + (20, 50, 30)[number // 100]) % 100}"
        # What the records list now, against every set of flags an older write can have left.
        listed = listings[number % 3]
        stored.append((member, band, {**SHARED, **({}, BY_GROUP, BY_MEMBER, BOTH)[number % 4]}))
        expected[member, band] = [listed, MB_EDGE]
        if "listed_by_group" in listed:
            members[band].append(member)
        if "listed_by_member" in listed:
            groups[member].append(band)
    assert len(expected) == 300
    await seed(neo4j_driver, *stored)
    records = [discogs_artist(name, members=tuple(members[name]), groups=tuple(groups[name])) for name in members]
    writers = asyncio.Semaphore(16)

    async def write(record: dict[str, Any]) -> None:
        async with writers:
            await discogs_write_artists(neo4j_driver, record)

    async with asyncio.timeout(120):
        with patch.object(service, "graph", neo4j_driver), patch.object(_projections, "WITHDRAWAL_CHUNK", 20):
            await asyncio.gather(service.split_shared_memberships(), service.split_shared_memberships(), *(write(record) for record in records))

    assert await memberships(neo4j_driver) == expected
    report_retries(caplog)


# ── The withdrawal sweep ─────────────────────────────────────────────────


async def withdraw(tx: Any, edge_type: str = "MEMBER_OF") -> tuple[int, int, int]:
    return await _projections.withdraw_stale_relationships(tx, edge_type, NEW, unstamped=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("edge", [{**MB_EDGE, **BY_MEMBER}, {**SHARED, **BY_MEMBER}], ids=["marked", "shared"])
async def test_the_withdrawal_holds_no_edge_while_it_waits_for_an_artist(neo4j_driver: AsyncDriver, edge: dict[str, Any]) -> None:
    """Neither transaction is managed, so a deadlock fails this test instead of being retried.

    Discogs holds artist 1, its record, and its prune then wants the edge MusicBrainz withdraws. A
    withdrawal that locked the edge first held it while it waited for artist 1: a deadlock.
    """
    await seed(neo4j_driver, ("1", "2", edge))

    async def withdrawal() -> tuple[int, int, int]:
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            counts = await withdraw(tx)
            await tx.commit()
            return counts

    async with asyncio.timeout(60):
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            await (await tx.run("MATCH (a:Artist {id: '1'}) SET a.name = 'one'")).consume()
            withdrawing = asyncio.create_task(withdrawal())
            try:
                done, _ = await asyncio.wait({withdrawing}, timeout=2)
                assert not done, "the withdrawal did not wait for the artist Discogs holds"
                await discogs_write(tx, discogs_artist("1"))  # lists no group any more
                await tx.commit()
            except BaseException:
                withdrawing.cancel()
                await asyncio.gather(withdrawing, return_exceptions=True)
                raise
        # The prune handed a shared edge back to MusicBrainz meanwhile. Read again under the locks,
        # it is MusicBrainz's alone: deleted, not unclaimed.
        assert await withdrawing == (1, 1, 0)

    assert await memberships(neo4j_driver) == {}


@pytest.mark.asyncio
async def test_withdrawing_a_type_discogs_never_writes_waits_for_the_artists_in_order(neo4j_driver: AsyncDriver) -> None:
    """Discogs never touches a TAUGHT edge, but it locks the same artists; unmanaged, as above.

    It holds artist 1 and goes on to 2. The withdrawal must wait at 1 and not hold 2 meanwhile.
    """
    await seed(neo4j_driver, ("2", "1", MB_EDGE), edge_type="TAUGHT")

    async def withdrawal() -> tuple[int, int, int]:
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            counts = await withdraw(tx, "TAUGHT")
            await tx.commit()
            return counts

    async with asyncio.timeout(60):
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            await (await tx.run("MATCH (a:Artist {id: '1'}) SET a.name = 'one'")).consume()
            withdrawing = asyncio.create_task(withdrawal())
            try:
                done, _ = await asyncio.wait({withdrawing}, timeout=2)
                assert not done, "the withdrawal did not wait for the artist Discogs holds"
                await discogs_write(tx, discogs_artist("1", groups=("2",)))
                await tx.commit()
            except BaseException:
                withdrawing.cancel()
                await asyncio.gather(withdrawing, return_exceptions=True)
                raise
        assert await withdrawing == (1, 1, 0)

    assert await run(neo4j_driver, "MATCH ()-[r:TAUGHT]->() RETURN count(r) AS n") == [{"n": 0}]
    assert await memberships(neo4j_driver) == {("1", "2"): [BY_MEMBER]}


@pytest.mark.asyncio
@PAUSES
@pytest.mark.parametrize(
    ("record", "expected"),
    [
        (discogs_artist("1", groups=("2",)), [BOTH]),
        (discogs_artist("2", members=("1",)), [BY_GROUP]),
        (discogs_artist("1"), [BY_GROUP]),
        (discogs_artist("2"), None),
    ],
    ids=["member-lists-it", "group-lists-it", "member-drops-it", "group-drops-it"],
)
async def test_a_discogs_write_during_the_withdrawal_leaves_what_discogs_asserts(
    neo4j_driver: AsyncDriver, caplog: pytest.LogCaptureFixture, pause_after: int, record: dict[str, Any], expected: list[dict[str, Any]] | None
) -> None:
    """The group listed the member before. Whichever of the two commits first, MusicBrainz's claim goes."""
    await seed(neo4j_driver, ("1", "2", {**SHARED, **BY_GROUP}))

    await overlap(neo4j_driver, pause_after, withdraw, partial(discogs_write_artists, neo4j_driver, record))

    assert await memberships(neo4j_driver) == ({} if expected is None else {("1", "2"): expected})
    report_retries(caplog)


@pytest.mark.asyncio
@PAUSES
@pytest.mark.parametrize("edge_type", ["MEMBER_OF", "TAUGHT"])
async def test_an_edge_stamped_during_the_withdrawal_is_kept(
    neo4j_driver: AsyncDriver, caplog: pytest.LogCaptureFixture, pause_after: int, edge_type: str
) -> None:
    """A record of the new dump asserts the edge after the sweep read it: kept, or written back behind the sweep."""
    await seed(neo4j_driver, ("1", "2", MB_EDGE), edge_type=edge_type)
    relation = {"type": {"MEMBER_OF": "member of band", "TAUGHT": "teacher"}[edge_type], "target_discogs_artist_id": "2"}

    async def assert_it_again() -> None:
        async with neo4j_driver.session(database="neo4j") as session:
            counters = dict.fromkeys(service.enrichment_stats, 0)
            await session.execute_write(lambda tx: _projections.create_relationship_edges(tx, "1", [relation], counters, NEW))

    counts = await overlap(neo4j_driver, pause_after, partial(withdraw, edge_type=edge_type), assert_it_again)

    print(f"candidates, deleted, unclaimed: {counts}")
    rows = await run(neo4j_driver, f"MATCH (:Artist {{id: '1'}})-[r:{edge_type}]->(:Artist {{id: '2'}}) RETURN properties(r) AS props")
    assert rows == [{"props": {**MB_EDGE, "mb_dump_version": NEW, "mb_owners": ["1"]}}]
    report_retries(caplog)


@pytest.mark.asyncio
async def test_two_withdrawals_and_many_discogs_writers_together_leave_what_discogs_asserts(
    neo4j_driver: AsyncDriver, caplog: pytest.LogCaptureFixture
) -> None:
    """300 stale memberships between 100 artists, every artist delivered while two replicas sweep in chunks of 20.

    Both ends list two in three of them and neither end the rest, so Discogs' prunes run on edges the
    sweeps want. Half are shared, half MusicBrainz's alone beside Discogs' own edge.
    """
    members: dict[str, list[str]] = {f"a{number}": [] for number in range(100)}
    groups: dict[str, list[str]] = {f"a{number}": [] for number in range(100)}
    stored: list[tuple[str, str, dict[str, Any]]] = []
    expected: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for number in range(300):
        member, band = f"a{number % 100}", f"a{(number % 100 + (20, 50, 30)[number // 100]) % 100}"
        stored += [(member, band, {**SHARED, **BOTH})] if number % 2 else [(member, band, MB_EDGE), (member, band, BOTH)]
        if number % 3:
            members[band].append(member)
            groups[member].append(band)
            expected[member, band] = [BOTH]
    await seed(neo4j_driver, *stored)
    records = [discogs_artist(name, members=tuple(members[name]), groups=tuple(groups[name])) for name in members]
    writers = asyncio.Semaphore(16)

    async def write(record: dict[str, Any]) -> None:
        async with writers:
            await discogs_write_artists(neo4j_driver, record)

    async def sweep() -> None:
        while True:
            async with neo4j_driver.session(database="neo4j") as session:
                found, _, _ = await session.execute_write(
                    lambda tx: _projections.withdraw_stale_relationships(tx, "MEMBER_OF", NEW, unstamped=False, limit=20)
                )
            if not found:
                return

    async with asyncio.timeout(120):
        await asyncio.gather(sweep(), sweep(), *(write(record) for record in records))

    assert await memberships(neo4j_driver) == expected
    report_retries(caplog)


class ProfiledTx:
    """A transaction that profiles each statement and keeps its database hits and plan operators."""

    def __init__(self, tx: AsyncManagedTransaction) -> None:
        self.tx = tx
        self.profiles: list[tuple[int, list[str]]] = []

    async def run(self, query: str, **parameters: Any) -> Buffered:
        result = await self.tx.run("PROFILE " + query, **parameters)
        rows = [record async for record in result]
        summary = await result.consume()
        operators, pending = [], [summary.profile]
        while pending:
            operator = pending.pop()
            operators.append(operator)
            pending.extend(operator.get("children", []))
        hits = sum(operator.get("dbHits", 0) for operator in operators)
        self.profiles.append((hits, [operator["operatorType"].split("@")[0] for operator in operators]))
        return Buffered(rows, summary)


@pytest.mark.asyncio
async def test_edges_that_need_no_split_neither_end_the_split_early_nor_repeat(neo4j_driver: AsyncDriver) -> None:
    """Chunks of 2 over 7 unmarked edges beside a Discogs one, which are only marked, and 5 shared ones."""
    beside = [(f"m{number}", "G", props) for number in range(7) for props in (BY_GROUP, {**SHARED, **BY_GROUP})]
    await seed(neo4j_driver, *beside, *((f"m{number}", "H", SHARED) for number in range(5)))

    async with asyncio.timeout(60):
        with patch.object(service, "graph", neo4j_driver), patch.object(_projections, "WITHDRAWAL_CHUNK", 2):
            assert await service.split_shared_memberships() == 5
            assert await service.split_shared_memberships() == 0

    assert await memberships(neo4j_driver) == {
        **{(f"m{number}", "G"): [BY_GROUP, {**MB_EDGE, **BY_GROUP}] for number in range(7)},
        **{(f"m{number}", "H"): [{"mb_created": True}, MB_EDGE] for number in range(5)},
    }


CANDIDATES, CROWD = 200, 5000
RETRACTED = 20


async def split_step(tx: Any, members: int) -> None:
    assert await _projections.split_shared_memberships(tx) == (members, members // 2)


async def withdraw_step(tx: Any, members: int) -> None:
    assert await withdraw(tx) == (members, members // 2, members // 2)


async def withdraw_taught_step(tx: Any, members: int) -> None:
    assert await withdraw(tx, "TAUGHT") == (members, members, 0)


async def retract_step(tx: Any, members: int) -> None:
    await _projections.retract_ambiguous_relationships(tx, [f"m{number}" for number in range(min(members, RETRACTED))], "20261201")


async def seed_crowd(tx: Any, candidates: int, crowd: int, edge_type: str = "MEMBER_OF") -> None:
    """One group with `candidates` unmarked MusicBrainz members, every other one beside a Discogs edge, and a Discogs crowd."""
    await (
        await tx.run(
            "MERGE (g:Artist {id: 'G'}) WITH g UNWIND range(0, $candidates - 1) AS n MERGE (m:Artist {id: 'm' + toString(n)}) "
            f"CREATE (m)-[r:{edge_type}]->(g) SET r = $shared "
            f"FOREACH (_ IN CASE WHEN n % 2 = 1 THEN [1] ELSE [] END | CREATE (m)-[:{edge_type} {{listed_by_group: true}}]->(g))",
            candidates=candidates,
            shared=SHARED,
        )
    ).consume()
    await (
        await tx.run(
            "MATCH (g:Artist {id: 'G'}) UNWIND range(1, $crowd) AS n "
            f"CREATE (:Artist {{id: 'x' + toString(n)}})-[:{edge_type} {{listed_by_group: true}}]->(g)",
            crowd=crowd,
        )
    ).consume()


@pytest.mark.asyncio
@pytest.mark.parametrize("statistics", ["fresh", "stale", "resampled"])
@pytest.mark.parametrize(
    ("step", "candidates", "scans_first", "edge_type"),
    [
        (split_step, CANDIDATES, True, "MEMBER_OF"),
        (withdraw_step, CANDIDATES, True, "MEMBER_OF"),
        (withdraw_taught_step, CANDIDATES, True, "TAUGHT"),
        (retract_step, RETRACTED, False, "MEMBER_OF"),
    ],
    ids=["split", "withdrawal", "withdrawal-of-another-type", "retraction"],
)
async def test_no_statement_reads_the_graph_once_per_candidate(
    neo4j_driver: AsyncDriver, step: Any, candidates: int, scans_first: bool, edge_type: str, statistics: str
) -> None:
    """200 candidates in a group with 5,000 other members, whatever Neo4j knew when it planned.

    fresh: planned right after the data was written, in the same session. stale: planned on a graph of
    four memberships, and the cached plan kept. resampled: planned after the statistics were rebuilt.
    The cost of every statement is printed; `-rP` shows it. With plans made for this graph, a
    statement costs what its candidates' own neighbourhood does, whatever the crowd; only the first
    one of a sweep passes over the memberships, once. A plan made for a tiny graph may make any
    statement pass over them once, and never once per candidate (that is over 1,000,000 hits).
    """
    await run(neo4j_driver, "CALL db.clearQueryCaches()")
    if statistics == "stale":
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            await seed_crowd(tx, 4, 0, edge_type)
            await tx.commit()
        async with neo4j_driver.session(database="neo4j") as session, await session.begin_transaction() as tx:
            primed = ProfiledTx(tx)
            await step(primed, 4)
            await tx.rollback()
        await run(neo4j_driver, "MATCH (n) DETACH DELETE n")

    async with neo4j_driver.session(database="neo4j") as session:
        async with await session.begin_transaction() as tx:
            await seed_crowd(tx, CANDIDATES, CROWD, edge_type)
            await tx.commit()
        if statistics == "resampled":
            await (await session.run("CALL db.resampleOutdatedIndexes()")).consume()
            await (await session.run("CALL db.prepareForReplanning()")).consume()
        async with await session.begin_transaction() as tx:
            profiled = ProfiledTx(tx)
            await step(profiled, CANDIDATES)
            await tx.commit()
    if statistics == "stale":
        assert len(primed.profiles) == len(profiled.profiles)  # every statement was planned and cached

    for position, (hits, names) in enumerate(profiled.profiles):
        print(f"{statistics} statement {position}: {hits} db hits for {candidates} candidates, {names}")
    one_pass = 10 * (CROWD + 2 * CANDIDATES)
    for position, (hits, names) in enumerate(profiled.profiles):
        # Not one of these in any plan: every relationship, every node, or every entry of an index.
        assert not [name for name in names if name.endswith(("AllRelationshipsScan", "AllNodesScan", "IndexScan"))], (position, names)
        passes = statistics == "stale" or (scans_first and position == 0)
        assert hits < 200 * candidates + (one_pass if passes else 0), (position, hits, names)


@pytest.mark.asyncio
async def test_a_start_with_nothing_to_split_passes_over_the_memberships_once(neo4j_driver: AsyncDriver) -> None:
    async with neo4j_driver.session(database="neo4j") as session:
        async with await session.begin_transaction() as tx:
            await seed_crowd(tx, CANDIDATES, CROWD)
            await _projections.split_shared_memberships(tx)
            await tx.commit()
        async with await session.begin_transaction() as tx:
            profiled = ProfiledTx(tx)
            assert await _projections.split_shared_memberships(profiled) == (0, 0)
            await tx.commit()
        [total] = await run(neo4j_driver, "MATCH ()-[r:MEMBER_OF]->() RETURN count(r) AS n")

    [(hits, names)] = profiled.profiles
    print(f"nothing to split: {hits} db hits for {total['n']} memberships, {names}")
    assert not [name for name in names if "AllRelationshipsScan" in name], names
    assert hits < 10 * total["n"]
