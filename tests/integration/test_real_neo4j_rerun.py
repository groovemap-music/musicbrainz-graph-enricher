"""Live Neo4j checks that running a completed dump again can correct a Discogs link.

The corrected run replaces what the completed one wrote, while two entities that claim one id within
a run stay ambiguous, in any order and however often a message is delivered. Both follow from how
Cypher compares the stamps of two runs, so only a real Neo4j shows them.
"""

from __future__ import annotations

import itertools
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator._projections import next_run
from tests.integration import sent_records
from tests.integration.test_real_neo4j_withdrawal import (  # noqa: F401 - fixtures
    Rejectable,
    artist,
    batched,
    complete,
    deliver,
    edges,
    mb_properties,
    neo4j_driver,
    restart,
)


if TYPE_CHECKING:
    from neo4j import AsyncDriver


pytestmark = pytest.mark.integration

OLD, NEW = "20261101", "20261201"
RERUN = next_run(NEW)
FIRST, SECOND = "2026-12-02T08:00:00Z", "2026-12-09T08:00:00Z"
TO_TWO = {"type": "teacher", "target_type": "artist", "target_discogs_artist_id": "2", "direction": "forward"}


def wrong(discogs_id: str | None, **extra: Any) -> dict[str, Any]:
    return artist("mbid-WRONG", discogs_id, NEW, **extra)


def right(discogs_id: str | None, **extra: Any) -> dict[str, Any]:
    return artist("mbid-RIGHT", discogs_id, NEW, **extra)


async def end_run(driver: AsyncDriver, started_at: str) -> None:
    await deliver(driver, True, "artists", sent_records.extraction_complete("artists", NEW, started_at=started_at))


async def each(driver: AsyncDriver, batched: bool, *records: dict[str, Any]) -> None:  # noqa: F811
    for record in records:
        await deliver(driver, batched, "artists", record)


@pytest.fixture(autouse=True)
def no_blocks() -> Any:
    restart()
    yield
    restart()


@pytest.mark.parametrize("right_first", [True, False])
@pytest.mark.asyncio
async def test_a_corrected_run_of_the_same_dump_replaces_the_wrong_link(neo4j_driver: AsyncDriver, batched: bool, right_first: bool) -> None:  # noqa: F811
    # Evidence (F6): {'id': '7', 'mb_ambiguous_mbids': ['mbid-RIGHT', 'mbid-WRONG'], ...} until the next dump.
    await each(neo4j_driver, batched, wrong("1", relations=[TO_TWO]), right(None))
    await end_run(neo4j_driver, FIRST)
    assert (await mb_properties(neo4j_driver))["1"]["mbid"] == "mbid-WRONG"

    corrected = [right("1"), wrong(None, relations=[TO_TWO])]
    await each(neo4j_driver, batched, *(corrected if right_first else reversed(corrected)))
    await end_run(neo4j_driver, SECOND)

    one = (await mb_properties(neo4j_driver))["1"]
    assert (one["mbid"], one["mb_dump_version"]) == ("mbid-RIGHT", RERUN)
    assert "mb_ambiguous_mbids" not in one
    assert await edges(neo4j_driver) == {}  # the wrong entity's relation went with its link


@pytest.mark.asyncio
async def test_a_corrected_run_withdraws_a_link_that_it_only_moves_away(neo4j_driver: AsyncDriver, batched: bool) -> None:  # noqa: F811
    await each(neo4j_driver, batched, wrong("1"))
    await end_run(neo4j_driver, FIRST)

    await each(neo4j_driver, batched, wrong("2"))
    await end_run(neo4j_driver, SECOND)

    props = await mb_properties(neo4j_driver)
    assert props["1"] == {}
    assert props["2"]["mbid"] == "mbid-WRONG"

    # The next dump is newer than any run of this one.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-WRONG", "1", "20261202"))
    assert (await mb_properties(neo4j_driver))["1"]["mb_dump_version"] == "20261202"


@pytest.mark.parametrize("order", list(itertools.permutations(["WRONG", "RIGHT", "WRONG again"])), ids="-".join)
@pytest.mark.asyncio
async def test_two_entities_within_a_later_run_are_ambiguous_in_any_order(neo4j_driver: AsyncDriver, batched: bool, order: tuple[str, ...]) -> None:  # noqa: F811
    await each(neo4j_driver, batched, wrong("1"), right(None))
    await end_run(neo4j_driver, FIRST)

    # The second run still has the first link, unchanged, and a second entity beside it. This is also
    # what an old message looks like that the broker delivers again during the corrected run: it
    # cannot be told from a claim of that run, so it makes the node ambiguous; it never wins.
    await each(neo4j_driver, batched, *(right("1") if name == "RIGHT" else wrong("1") for name in order))

    assert (await mb_properties(neo4j_driver))["1"] | {"mb_updated_at": None} == {
        "mb_ambiguous_mbids": ["mbid-RIGHT", "mbid-WRONG"],
        "mb_dump_version": RERUN,
        "mb_updated_at": None,
    }


@pytest.mark.asyncio
async def test_before_the_dump_is_complete_a_second_entity_is_ambiguous(neo4j_driver: AsyncDriver, batched: bool) -> None:  # noqa: F811
    await each(neo4j_driver, batched, wrong("1"), right("1"))
    await end_run(neo4j_driver, FIRST)
    assert (await mb_properties(neo4j_driver))["1"]["mb_ambiguous_mbids"] == ["mbid-RIGHT", "mbid-WRONG"]

    # The corrected run has one of them.
    await each(neo4j_driver, batched, right("1"), wrong(None))
    await end_run(neo4j_driver, SECOND)
    one = (await mb_properties(neo4j_driver))["1"]
    assert one["mbid"] == "mbid-RIGHT"
    assert "mb_ambiguous_mbids" not in one


@pytest.mark.asyncio
async def test_messages_of_a_completed_run_delivered_again_do_not_unsettle_it(neo4j_driver: AsyncDriver, batched: bool) -> None:  # noqa: F811
    # A connection lost right after the sweep: the broker delivers the records and the signal again.
    await deliver(neo4j_driver, batched, "artists", artist("mbid-GONE", "3", OLD))
    await complete(neo4j_driver, "artists", OLD)
    await each(neo4j_driver, batched, wrong("1"), artist("mbid-B", "2", NEW))
    await end_run(neo4j_driver, FIRST)

    await each(neo4j_driver, batched, wrong("1"))
    await end_run(neo4j_driver, FIRST)

    props = await mb_properties(neo4j_driver)
    assert (props["1"]["mbid"], props["2"]["mbid"]) == ("mbid-WRONG", "mbid-B")
    assert service._withdrawal_blocks_snapshot() == {}


@pytest.mark.asyncio
async def test_a_dead_letter_of_the_second_run_blocks_its_sweep(neo4j_driver: AsyncDriver, batched: bool) -> None:  # noqa: F811
    await each(neo4j_driver, batched, wrong("1"), artist("mbid-B", "2", NEW))
    await end_run(neo4j_driver, FIRST)

    rejected = Rejectable({"id": "mbid-B", "discogs_id": "2", "dump_version": NEW, "relations": []})
    with patch.object(service, "shutdown_requested", False), patch.object(service, "graph", neo4j_driver):
        assert (await service.on_artist_message(rejected)).error_type == "ContractViolation"  # type: ignore[arg-type]
    await each(neo4j_driver, batched, wrong("1"))
    await end_run(neo4j_driver, SECOND)

    assert (await mb_properties(neo4j_driver))["2"]["mbid"] == "mbid-B"
    assert service._withdrawal_blocks_snapshot() == {"artists": {"version": RERUN, "reason": "dead_lettered"}}
