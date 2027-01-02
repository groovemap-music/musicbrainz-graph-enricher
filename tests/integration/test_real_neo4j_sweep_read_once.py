"""Live Neo4j checks of what can change between the sweep's one read and the chunk that withdraws.

A pass reads its stale ids in one transaction and withdraws them in later ones. Each test makes its
change exactly there: after the read committed, as a chunk's transaction begins and holds no lock yet.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import _projections
from tests.integration.test_real_neo4j_withdrawal import (  # noqa: F401 - the fixture
    LEGACY_MEMBERSHIP,
    MEMBER,
    NEW,
    NEWER,
    OLD,
    artist,
    deliver,
    edges,
    mb_properties,
    memberships,
    neo4j_driver,
    run,
    split,
)


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from neo4j import AsyncDriver


pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def sweep(driver: AsyncDriver, version: str, **before_chunk: Callable[[int], Awaitable[None]]) -> None:
    """Sweep the artists in chunks of one, calling `before_chunk[<projection>]` with each chunk's number first."""
    with patch.object(service, "graph", driver), pytest.MonkeyPatch.context() as patched:
        patched.setattr(_projections, "WITHDRAWAL_CHUNK", 1)
        for name, act in before_chunk.items():
            patched.setattr(_projections, name, preceded(getattr(_projections, name), act))
        await service.sweep_withdrawn("artists", version, {"artists": 0})


def preceded(withdraw: Any, act: Callable[[int], Awaitable[None]]) -> Any:
    started = 0

    async def step(tx: Any, **arguments: Any) -> Any:
        nonlocal started
        started += 1
        await act(started)
        return await withdraw(tx, **arguments)

    return step


async def load(driver: AsyncDriver) -> None:
    """Three artists of dump OLD; 1 and 3 are members of 2."""
    await run(driver, "CREATE (:Artist {id: '3', name: 'three'})")
    await deliver(
        driver, True, "artists", artist("A", "1", OLD, relations=[MEMBER]), artist("B", "2", OLD), artist("C", "3", OLD, relations=[MEMBER])
    )
    assert set(await edges(driver)) == {("1", "MEMBER_OF", "2"), ("3", "MEMBER_OF", "2")}


async def test_what_a_record_refreshes_after_the_read_is_kept(neo4j_driver: AsyncDriver) -> None:  # noqa: F811
    await load(neo4j_driver)

    async def refresh_membership(number: int) -> None:
        if number == 1:
            await deliver(neo4j_driver, True, "artists", artist("A", "1", NEWER, relations=[MEMBER]))

    async def refresh_node(number: int) -> None:
        if number == 1:
            await deliver(neo4j_driver, True, "artists", artist("B", "2", NEWER), artist("C", "3", NEWER))

    await sweep(neo4j_driver, NEW, withdraw_stale_relationships=refresh_membership, withdraw_stale_nodes=refresh_node)

    assert {key: edge["mb_dump_version"] for key, edge in (await edges(neo4j_driver)).items()} == {("1", "MEMBER_OF", "2"): NEWER}
    assert {key: node.get("mb_dump_version") for key, node in (await mb_properties(neo4j_driver)).items()} == dict.fromkeys("123", NEWER)


@pytest.mark.parametrize("stops_in", ["withdraw_stale_relationships", "withdraw_stale_nodes"])
async def test_a_sweep_that_stops_between_two_chunks_withdraws_the_rest_when_it_runs_again(neo4j_driver: AsyncDriver, stops_in: str) -> None:  # noqa: F811
    await load(neo4j_driver)

    async def stop(number: int) -> None:
        if number == 2:
            raise RuntimeError("the process stops here")

    with pytest.raises(RuntimeError, match="stops here"):
        await sweep(neo4j_driver, NEW, **{stops_in: stop})
    left = len(await edges(neo4j_driver)), sum(bool(node) for node in (await mb_properties(neo4j_driver)).values())
    assert left == ((1, 3) if stops_in == "withdraw_stale_relationships" else (0, 2))

    await sweep(neo4j_driver, NEW)
    assert await edges(neo4j_driver) == {}
    assert await mb_properties(neo4j_driver) == {"1": {}, "2": {}, "3": {}}


async def test_a_membership_another_replica_splits_after_the_read_is_withdrawn_all_the_same(neo4j_driver: AsyncDriver) -> None:  # noqa: F811
    """The split moves the stale assertion to a new edge, which the read cannot have returned."""
    await run(neo4j_driver, LEGACY_MEMBERSHIP, a="1", b="2", version=OLD)

    async def split_it(number: int) -> None:
        if number == 1:
            assert await split(neo4j_driver) == 1

    await sweep(neo4j_driver, NEW, withdraw_stale_relationships=split_it)
    assert await memberships(neo4j_driver) == [{"mb_created": True}]


async def test_an_older_record_replayed_after_the_read_is_withdrawn_by_the_next_dump(neo4j_driver: AsyncDriver) -> None:  # noqa: F811
    await run(neo4j_driver, "CREATE (:Artist {id: '3', name: 'three'})")
    await deliver(neo4j_driver, True, "artists", artist("A", "1", OLD))

    async def replay(number: int) -> None:
        if number == 1:
            await deliver(neo4j_driver, True, "artists", artist("C", "3", OLD))

    await sweep(neo4j_driver, NEW, withdraw_stale_nodes=replay)
    after = await mb_properties(neo4j_driver)
    assert after["1"] == {}
    assert after["3"]["mb_dump_version"] == OLD

    await sweep(neo4j_driver, NEWER)
    assert await mb_properties(neo4j_driver) == {"1": {}, "2": {}, "3": {}}
