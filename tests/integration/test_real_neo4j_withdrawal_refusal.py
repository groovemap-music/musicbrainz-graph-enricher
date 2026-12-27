"""Live Neo4j checks that the withdrawal sweep removes nothing its dump was not seen to apply.

The 2026-12-26 re-judge (F1, F2) drove the real handlers against a real Neo4j and found that the
sweep deleted on trust: a signal with no records behind it, or a dump whose record for a node was
dead-lettered for any reason but a missing match key, or a record with no usable `dump_version`,
erased MusicBrainz data the dump still had, while every delivery was acked and health stayed
healthy. Each of those cases is here, on the batched and the per-message write paths, with what
must still happen: a genuine removal in a dump applied in full is withdrawn.
"""

from __future__ import annotations

import asyncio
import os
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from common import DEFAULT_MAX_REQUEUES, MIN_PACED_WAIT_S, OutageBackoff, Settlement
from meteorjson import dumps
from neo4j import AsyncDriver, AsyncGraphDatabase

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import _projections


pytestmark = pytest.mark.integration

OLD, NEW, NEWER = "20261101", "20261201", "20270101"
HANDLERS = {"artists": service.on_artist_message, "labels": service.on_label_message}
MEMBER = {"type": "member of band", "target_type": "artist", "target_discogs_artist_id": "2", "direction": "forward"}


class Delivery:
    def __init__(self, body: dict[str, Any] | bytes, headers: dict[str, Any] | None = None) -> None:
        self.body = body if isinstance(body, bytes) else dumps(body)
        self.headers: dict[str, Any] = dict(headers or {})
        self.settlements: list[tuple[str, bool | None]] = []

    async def ack(self) -> None:
        self.settlements.append(("ack", None))

    async def nack(self, *, requeue: bool) -> None:
        self.settlements.append(("nack", requeue))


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
    with patch.object(service, "graph", driver):
        await service.ensure_record_ledger()  # what main() does before any consumer starts
    await run(driver, "CREATE (:Artist {id: '1', name: 'one'}), (:Artist {id: '2', name: 'two'}), (:Artist {id: '3', name: 'three'})")
    service._write_batchers.clear()
    try:
        yield driver
    finally:
        service._write_batchers.clear()
        await run(driver, "MATCH (n) DETACH DELETE n")
        await driver.close()


@pytest.fixture(params=[True, False], ids=["batched", "per-message"])
def batched(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


def artist(mbid: str, discogs_id: str | None, version: Any, **extra: Any) -> dict[str, Any]:
    record = {"id": mbid, "discogs_artist_id": discogs_id, "dump_version": version, "type": "Person", "relations": [], **extra}
    if version is ...:
        del record["dump_version"]
    return record


async def deliver(driver: AsyncDriver, batched: bool, data_type: str, *deliveries: Delivery) -> list[Any]:
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "graph", driver),
        patch.object(service, "BATCH_MODE", batched),
    ):
        return list(await asyncio.gather(*(HANDLERS[data_type](delivery) for delivery in deliveries)))  # type: ignore[arg-type]


async def apply(driver: AsyncDriver, batched: bool, data_type: str, *bodies: dict[str, Any]) -> None:
    """Deliver records that must be applied and acked."""
    results = await deliver(driver, batched, data_type, *(Delivery(body) for body in bodies))
    assert [result.settlement for result in results] == [Settlement.ACK] * len(bodies)


async def signal(driver: AsyncDriver, data_type: str, version: str, count: int | None, *, handouts: int = service.SHORTFALL_REDELIVERIES) -> Delivery:
    """Deliver extraction_complete, by default as a redelivery that may no longer wait for records."""
    body: dict[str, Any] = {"type": "extraction_complete", "version": version}
    if count is not None:
        body["record_counts"] = {data_type: count}
    delivery = Delivery(body, {"x-delivery-count": handouts} if handouts else None)
    await deliver(driver, True, data_type, delivery)
    return delivery


async def mb_properties(driver: AsyncDriver, label: str = "Artist") -> dict[str, dict[str, Any]]:
    rows = await run(
        driver,
        f"MATCH (n:{label}) RETURN n.id AS id, [key IN keys(n) WHERE key = 'mbid' OR key STARTS WITH 'mb_' AND key <> 'mb_updated_at' | [key, n[key]]] AS props",
    )
    return {row["id"]: dict(row["props"]) for row in rows}


async def edges(driver: AsyncDriver) -> set[tuple[str, str, str]]:
    rows = await run(driver, "MATCH (a:Artist)-[r]->(b:Artist) WHERE r.source = 'musicbrainz' RETURN a.id AS a, type(r) AS t, b.id AS b")
    return {(row["a"], row["t"], row["b"]) for row in rows}


async def state(driver: AsyncDriver, stream: str = "artists") -> dict[str, Any]:
    rows = await run(driver, f"MATCH (s:{_projections.CONTRACT_STATE_LABEL} {{stream: $stream}}) RETURN properties(s) AS p", stream=stream)
    return rows[0]["p"] if rows else {}


def restart() -> None:
    """A fresh process against the same database: every in-memory trace is gone."""
    service.contract_violations = dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0)
    service.dead_lettered = dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0)
    service.contract_blocked_streams = set()
    service.withdrawal_blocks = {}
    service._violation_persisted = set()
    service._pending_violations = {}
    service._contract_state_lock = None
    service._write_batchers.clear()


def health() -> dict[str, Any]:
    """The health payload of a started service with every consumer registered."""
    with (
        patch.object(service, "startup_complete", True),
        patch.object(service, "graph", object()),
        patch.object(service, "_neo4j_circuit_state", lambda: None),
        patch.object(service, "consumer_tags", dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, "tag")),
        patch.object(service, "consumer_watch_started_at", 0.0),
        patch.object(service, "consumer_recovery_requested", False),
    ):
        return service.get_health_data()


async def enriched_by_old(driver: AsyncDriver, batched: bool) -> dict[str, dict[str, Any]]:
    """Artists 1, 2 and 3 enriched by dump OLD, with a membership 1 -> 2, OLD swept clean."""
    await apply(driver, batched, "artists", artist("mbid-A", "1", OLD, relations=[MEMBER]), artist("mbid-B", "2", OLD), artist("mbid-C", "3", OLD))
    assert (await signal(driver, "artists", OLD, 3)).settlements == [("ack", None)]
    before = await mb_properties(driver)
    assert {node: props.get("mbid") for node, props in before.items()} == {"1": "mbid-A", "2": "mbid-B", "3": "mbid-C"}
    assert await edges(driver) == {("1", "MEMBER_OF", "2")}
    assert health()["status"] == "healthy"
    return before


async def assert_refused(driver: AsyncDriver, version: str, reason: str, kept: dict[str, dict[str, Any]]) -> None:
    """Nothing was withdrawn, the refusal is persisted, and health shows it, also after a restart."""
    props = await mb_properties(driver)
    for node, expected in kept.items():
        assert props[node] == expected, node
    assert ("1", "MEMBER_OF", "2") in await edges(driver)
    persisted = await state(driver)
    assert (persisted["blocked"], persisted["blocked_version"], persisted["blocked_reason"]) == (True, version, reason)
    data = health()
    assert data["status"] == "unhealthy"
    assert data["withdrawal_blocked"] == {"artists": {"version": version, "reason": reason}}
    restart()
    with patch.object(service, "graph", driver):
        assert await service.load_contract_state() == ["artists"]
    assert health()["withdrawal_blocked"] == {"artists": {"version": version, "reason": reason}}


# ── F1: a dump the service did not fully apply ───────────────────────────


@pytest.mark.asyncio
async def test_a_signal_with_no_records_behind_it_withdraws_nothing(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Evidence: "enriched artists before=3 after=0 edges=0 settle=[('ACK', 'control', None)] health=healthy".
    before = await enriched_by_old(neo4j_driver, batched)
    service.completed_files.discard("artists")  # a new extraction started

    first = await signal(neo4j_driver, "artists", NEW, 2400000, handouts=0)
    assert first.settlements == [("nack", True)]  # first it waits for records that may be behind it
    assert await mb_properties(neo4j_driver) == before
    assert "artists" not in service.completed_files

    last = await signal(neo4j_driver, "artists", NEW, 2400000)
    assert last.settlements == [("ack", None)]  # then refuses, and the stream completes
    assert "artists" in service.completed_files
    await assert_refused(neo4j_driver, NEW, "record_count_shortfall", before)

    # A redelivery of the refused signal, after the restart, is refused again.
    await signal(neo4j_driver, "artists", NEW, 2400000)
    assert await mb_properties(neo4j_driver) == before


@pytest.mark.asyncio
async def test_a_signal_without_a_count_for_its_stream_withdraws_nothing(neo4j_driver: AsyncDriver) -> None:
    before = await enriched_by_old(neo4j_driver, True)
    await apply(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]))

    await signal(neo4j_driver, "artists", NEW, None)

    await assert_refused(neo4j_driver, NEW, "no_record_count", {"2": before["2"], "3": before["3"]})


async def requeues_used_up(driver: AsyncDriver, batched: bool, body: dict[str, Any]) -> Any:
    """Deliver `body` on its last allowed requeue while every write fails for an unknown reason."""
    failing = patch.object(service.WriteBatcher, "submit", AsyncMock(side_effect=RuntimeError("boom")))
    if not batched:
        failing = patch.object(service, "_write_single", AsyncMock(side_effect=RuntimeError("boom")))
    paced = OutageBackoff("test", initial_delay=MIN_PACED_WAIT_S + 0.05, max_delay=MIN_PACED_WAIT_S + 0.05)
    with failing, patch.object(service, "outage_backoff", paced):
        [result] = await deliver(driver, batched, "artists", delivery := Delivery(body, {"x-acquired-count": DEFAULT_MAX_REQUEUES}))
    assert result.outcome == "redelivery_exhausted"
    return delivery


# Each way a record of the new dump for artist 1 ends in the dead-letter queue, and what it settles as.
DEAD_LETTERS = {
    "missing id": ({k: v for k, v in artist("mbid-A", "1", NEW).items() if k != "id"}, "ValidationError"),
    "value neo4j rejects": (artist("mbid-A", "1", NEW, area={"name": "Liverpool"}), "CypherTypeError"),
    "malformed json": (b'{"id": "mbid-A", "discogs_artist_id": "1", "dump_ver', "JSONDecodeError"),
    "requeues used up": (artist("mbid-A", "1", NEW), "RuntimeError"),
}


@pytest.mark.parametrize("cause", list(DEAD_LETTERS))
@pytest.mark.asyncio
async def test_a_dead_lettered_record_keeps_its_data_across_a_restart_until_a_clean_dump(
    neo4j_driver: AsyncDriver, batched: bool, cause: str
) -> None:
    # Evidence: missing id, CypherTypeError and JSONDecodeError each left node 1 as {'id': '1', 'name': 'one'}.
    before = await enriched_by_old(neo4j_driver, batched)
    body, error_type = DEAD_LETTERS[cause]

    if cause == "requeues used up":
        delivery = await requeues_used_up(neo4j_driver, batched, body)  # type: ignore[arg-type]
    else:
        [result] = await deliver(neo4j_driver, batched, "artists", delivery := Delivery(body))
        assert (result.settlement, result.error_type) == (Settlement.REJECT, error_type)
    assert delivery.settlements == [("nack", False)]
    assert service.dead_lettered["artists"] == 1
    await apply(neo4j_driver, batched, "artists", artist("mbid-B", "2", NEW), artist("mbid-C", "3", NEW))

    restart()  # the dead letter is persisted, not only remembered
    await signal(neo4j_driver, "artists", NEW, 3)

    await assert_refused(neo4j_driver, NEW, "dead_lettered", {"1": before["1"]})

    # A clean dump from a fixed producer no longer has artist 3: that genuine removal goes.
    await apply(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEWER, relations=[MEMBER]), artist("mbid-B", "2", NEWER))
    await signal(neo4j_driver, "artists", NEWER, 2)
    props = await mb_properties(neo4j_driver)
    assert (props["1"]["mbid"], props["1"]["mb_dump_version"]) == ("mbid-A", NEWER)
    assert props["3"] == {}
    assert await edges(neo4j_driver) == {("1", "MEMBER_OF", "2")}
    assert (await state(neo4j_driver))["blocked"] is False
    assert health()["status"] == "healthy"


@pytest.mark.asyncio
async def test_a_changed_value_shape_dead_letters_the_stream_and_withdraws_none_of_it(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # The judge's scaling case: the producer turns `area` into an object, Neo4j rejects every record.
    before = await enriched_by_old(neo4j_driver, batched)
    reshaped = [artist(mbid, node, NEW, area={"name": "x"}) for mbid, node in (("mbid-A", "1"), ("mbid-B", "2"), ("mbid-C", "3"))]

    results = await deliver(neo4j_driver, batched, "artists", *(Delivery(body) for body in reshaped))
    assert {result.error_type for result in results} == {"CypherTypeError"}
    await signal(neo4j_driver, "artists", NEW, 3)

    await assert_refused(neo4j_driver, NEW, "dead_lettered", before)


@pytest.mark.asyncio
async def test_a_redelivered_record_does_not_count_for_a_lost_one(neo4j_driver: AsyncDriver, batched: bool) -> None:
    before = await enriched_by_old(neo4j_driver, batched)

    # Artist 1's record is delivered twice (an ack lost after its write), artist 3's never arrives.
    await apply(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]), artist("mbid-B", "2", NEW))
    await apply(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]))
    await signal(neo4j_driver, "artists", NEW, 3)

    await assert_refused(neo4j_driver, NEW, "record_count_shortfall", {"3": before["3"]})


@pytest.mark.asyncio
async def test_a_resumed_extraction_across_a_restart_counts_each_record_once(neo4j_driver: AsyncDriver, batched: bool) -> None:
    await enriched_by_old(neo4j_driver, batched)

    # The producer stops part-way through the file and sends it again from the start after a restart.
    await apply(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]))
    restart()
    await apply(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]), artist("mbid-B", "2", NEW))
    rows = await run(neo4j_driver, _projections.count_applied_query("artists"), version=NEW)
    assert rows == [{"applied": 2}]

    # Two records were sent; artist 3 was genuinely removed from MusicBrainz, and is withdrawn.
    await signal(neo4j_driver, "artists", NEW, 2)

    props = await mb_properties(neo4j_driver)
    assert props["3"] == {}
    assert props["1"]["mb_dump_version"] == props["2"]["mb_dump_version"] == NEW
    assert health()["status"] == "healthy"
    # The ledger keeps only the latest dump's records, one marker each, holding nothing else.
    label = _projections.RECORD_LEDGER_LABELS["artists"]
    assert await run(neo4j_driver, f"MATCH (m:{label}) RETURN m.version AS v, count(*) AS n") == [{"v": NEW, "n": 2}]
    assert {frozenset(row["k"]) for row in await run(neo4j_driver, f"MATCH (m:{label}) RETURN keys(m) AS k")} == {frozenset({"id", "version"})}


@pytest.mark.asyncio
async def test_a_signal_ahead_of_a_requeued_record_waits_for_it(neo4j_driver: AsyncDriver) -> None:
    await enriched_by_old(neo4j_driver, True)
    await apply(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]))

    # Artist 2's record failed transiently and sits behind the signal; artist 3 left MusicBrainz.
    first = await signal(neo4j_driver, "artists", NEW, 2, handouts=0)
    assert first.settlements == [("nack", True)]
    await apply(neo4j_driver, True, "artists", artist("mbid-B", "2", NEW))
    second = await signal(neo4j_driver, "artists", NEW, 2, handouts=1)

    assert second.settlements == [("ack", None)]
    props = await mb_properties(neo4j_driver)
    assert props["2"]["mbid"] == "mbid-B"
    assert props["3"] == {}


@pytest.mark.asyncio
async def test_a_sweep_larger_than_the_configured_share_is_refused(neo4j_driver: AsyncDriver) -> None:
    before = await enriched_by_old(neo4j_driver, True)
    await apply(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW))  # 2 and 3 not in the dump, nor the relation

    with patch.object(service, "WITHDRAWAL_SHARE_FLOOR", 0), patch.object(service, "WITHDRAWAL_MAX_SHARE", 0.5):
        await signal(neo4j_driver, "artists", NEW, 1)
    await assert_refused(neo4j_driver, NEW, "withdrawal_share", {"2": before["2"], "3": before["3"]})

    # Under the default floor a dump this small may lose a few entries: the next one sweeps.
    await apply(neo4j_driver, True, "artists", artist("mbid-A", "1", NEWER))
    await signal(neo4j_driver, "artists", NEWER, 1)
    props = await mb_properties(neo4j_driver)
    assert (props["1"]["mbid"], props["1"]["mb_dump_version"], props["2"], props["3"]) == ("mbid-A", NEWER, {}, {})
    assert await edges(neo4j_driver) == set()
    assert (await state(neo4j_driver))["blocked"] is False


@pytest.mark.asyncio
async def test_relations_a_dump_no_longer_projects_are_not_all_withdrawn(neo4j_driver: AsyncDriver) -> None:
    await run(neo4j_driver, "UNWIND range(10, 13) AS i CREATE (:Artist {id: toString(i)})")
    bands = [{**MEMBER, "target_discogs_artist_id": str(i)} for i in range(10, 14)]
    await apply(neo4j_driver, True, "artists", artist("mbid-A", "1", OLD, relations=bands))
    await signal(neo4j_driver, "artists", OLD, 1)
    assert len(await edges(neo4j_driver)) == 4

    # The producer renames the relation type: every record still applies, no relation projects.
    renamed = [{**relation, "type": "member_of_band"} for relation in bands]
    await apply(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW, relations=renamed))
    with patch.object(service, "WITHDRAWAL_SHARE_FLOOR", 0):
        await signal(neo4j_driver, "artists", NEW, 1)

    assert len(await edges(neo4j_driver)) == 4
    assert (await state(neo4j_driver))["blocked_reason"] == "withdrawal_share"


@pytest.mark.parametrize("mode", ["false", "log-only"])
@pytest.mark.asyncio
async def test_withdrawal_can_be_turned_off_or_only_logged(neo4j_driver: AsyncDriver, mode: str) -> None:
    before = await enriched_by_old(neo4j_driver, True)
    await apply(neo4j_driver, True, "artists", artist("mbid-A", "1", NEW, relations=[MEMBER]), artist("mbid-B", "2", NEW))

    with patch.object(service, "WITHDRAWAL_MODE", mode), patch.object(service, "logger") as logger:
        await signal(neo4j_driver, "artists", NEW, 2)

    assert (await mb_properties(neo4j_driver))["3"] == before["3"]
    assert (await state(neo4j_driver)).get("gated_version") == OLD  # no decision about NEW was recorded
    assert health()["status"] == "healthy"
    if mode == "log-only":
        [(message, details)] = [(call.args[0], call.kwargs) for call in logger.warning.call_args_list if "log-only" in call.args[0]]
        assert "would run" in message
        assert (details["nodes"], details["nodes_held"], details["applied"]) == (1, 3, 2)

    # Turned back on, the same signal sweeps.
    await signal(neo4j_driver, "artists", NEW, 2)
    assert (await mb_properties(neo4j_driver))["3"] == {}


# ── F2: a record without a usable dump_version ───────────────────────────


@pytest.mark.parametrize("version", [..., None, "2026-12-01", "20261201-001"], ids=["absent", "null", "dashed-date", "short-time"])
@pytest.mark.asyncio
async def test_a_record_without_a_usable_dump_version_is_dead_lettered_and_withdraws_nothing(
    neo4j_driver: AsyncDriver, batched: bool, version: Any
) -> None:
    # Evidence: "settle=[('ACK', 'processed', None), ...] ... after=({'id': '1', 'name': 'one'}, []) health=healthy".
    before = await enriched_by_old(neo4j_driver, batched)

    [result] = await deliver(neo4j_driver, batched, "artists", delivery := Delivery(artist("mbid-A", "1", version, relations=[MEMBER])))
    assert (result.settlement, result.outcome, result.error_type) == (Settlement.REJECT, "failed", "ContractViolation")
    assert delivery.settlements == [("nack", False)]
    await apply(neo4j_driver, batched, "artists", artist("mbid-B", "2", NEW), artist("mbid-C", "3", NEW))
    await signal(neo4j_driver, "artists", NEW, 3)

    await assert_refused(neo4j_driver, NEW, "dead_lettered", {"1": before["1"]})


@pytest.mark.asyncio
async def test_an_unversioned_record_cannot_lock_a_never_stamped_node(neo4j_driver: AsyncDriver, batched: bool) -> None:
    # Evidence: "dump 2 (no version) Y->7, X no longer linked: {'id': '7', 'mb_ambiguous_mbids': ['mbid-X', 'mbid-Y'], ...}".
    await run(neo4j_driver, "CREATE (:Artist {id: '7', name: 'seven', mbid: 'mbid-X', mb_type: 'Group'})")

    [result] = await deliver(neo4j_driver, batched, "artists", Delivery(artist("mbid-Y", "7", ...)))

    assert result.error_type == "ContractViolation"
    assert (await mb_properties(neo4j_driver))["7"] == {"mbid": "mbid-X", "mb_type": "Group"}


# ── Upgrading from a release that wrote no stamps ────────────────────────


@pytest.mark.parametrize("first_dump_by", ["v0.7.0", "this release"])
@pytest.mark.parametrize("second_dump", ["loads it", "fails it again"])
@pytest.mark.asyncio
async def test_a_record_dead_lettered_in_the_first_stamped_dump_keeps_its_unstamped_data(
    neo4j_driver: AsyncDriver, batched: bool, first_dump_by: str, second_dump: str
) -> None:
    # The graph as v0.6.1 left it: enriched, nothing stamped.
    await run(neo4j_driver, "MATCH (a:Artist) SET a.mbid = 'legacy-' + a.id, a.mb_type = 'Group', a.mb_hash = 'v1:old'")
    legacy = (await mb_properties(neo4j_driver))["1"]
    rejected = artist("mbid-A", "1", OLD, area={"name": "x"})  # Neo4j rejects it

    # First stamped dump: artists 2 and 3 load, artist 1's record is dead-lettered and not replayed.
    if first_dump_by == "v0.7.0":
        # v0.7.0 stamped what loaded, recorded nothing for the dead letter, and swept nothing
        # unstamped (no older stamp proved the graph yet): this is what it left behind.
        await run(neo4j_driver, "MATCH (a:Artist) WHERE a.id IN ['2', '3'] SET a.mbid = 'mbid-' + a.id, a.mb_dump_version = $v", v=OLD)
    else:
        await apply(neo4j_driver, batched, "artists", artist("mbid-2", "2", OLD), artist("mbid-3", "3", OLD))
        [result] = await deliver(neo4j_driver, batched, "artists", Delivery(rejected))
        assert result.error_type == "CypherTypeError"
        await signal(neo4j_driver, "artists", OLD, 3)
    assert (await mb_properties(neo4j_driver))["1"] == legacy
    restart()  # the upgrade, or a restart of this release

    # Second dump, handled by this release: artist 3 left MusicBrainz, so its OLD stamp is stale
    # and proves the graph, which brings unstamped data into the sweep.
    await apply(neo4j_driver, batched, "artists", artist("mbid-2", "2", NEW))
    if second_dump == "loads it":
        await apply(neo4j_driver, batched, "artists", artist("mbid-A", "1", NEW))
    else:
        [result] = await deliver(neo4j_driver, batched, "artists", Delivery({**rejected, "dump_version": NEW}))
        assert result.error_type == "CypherTypeError"
    await signal(neo4j_driver, "artists", NEW, 2)

    props = await mb_properties(neo4j_driver)
    if second_dump == "loads it":
        assert (props["1"]["mbid"], props["1"]["mb_dump_version"]) == ("mbid-A", NEW)
        assert props["3"] == {}  # the genuine removal is withdrawn
        assert health()["status"] == "healthy"
    else:
        assert props["1"] == legacy
        assert props["3"]["mbid"] == "mbid-3"  # the whole sweep was refused
        assert (await state(neo4j_driver))["blocked_reason"] == "dead_lettered"
