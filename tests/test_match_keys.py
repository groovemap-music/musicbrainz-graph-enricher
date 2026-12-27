"""A producer field rename is a contract violation, not a dump that matched nothing.

Every projection matched on `record.get("discogs_<entity>_id")`, so a record whose key was renamed
upstream was acked and counted as `entities_skipped_no_discogs_match`, "the common case", and the
service stayed healthy at a 100% skip rate. These tests pin the intended contract: a match key
that is present with a null value is a real "no cross-reference" and is acked as skipped; a match
key that is absent dead-letters the record as a `ContractViolation`, counted per type, recorded in
the consumed-message metric, and kept visible as `unhealthy` in the health payload.
"""

from __future__ import annotations

import copy
import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from common import DeliveryResult, Settlement
from meteorjson import dumps

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import match_keys
from brainzgraphinator.match_keys import CONTRACT_VIOLATION, missing_match_keys
from tests.neo4j_doubles import neo4j_driver
from tests.test_delivery_contract import StrictDelivery, _writing_driver
from tests.test_health_readiness import ALL_CONSUMERS, service_state
from tests.test_telemetry import collector  # noqa: F401 - pytest fixture


if TYPE_CHECKING:
    from tests.test_telemetry import Collector


ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "contracts" / "catalog-events" / "v1"
DECLARATION = json.loads((CATALOG / "match-keys.json").read_text())
ENTITIES = ["artists", "labels", "release-groups", "releases"]
MATCH_KEY = {"artists": "discogs_artist_id", "labels": "discogs_label_id", "release-groups": "discogs_master_id", "releases": "discogs_release_id"}
HANDLERS = {
    "artists": service.on_artist_message,
    "labels": service.on_label_message,
    "release-groups": service.on_release_group_message,
    "releases": service.on_release_message,
}


def fixture(entity: str) -> dict[str, Any]:
    """The promoted full fixture: the producer's payload shape at the pinned commit."""
    return json.loads((CATALOG / DECLARATION["fixtures"][entity]).read_text())


def renamed(record: dict[str, Any], key: str, new_key: str) -> dict[str, Any]:
    """`record` with `key` renamed, as an upstream field rename would deliver it."""
    record = copy.deepcopy(record)
    record[new_key] = record.pop(key)
    return record


# ── The declaration is the code's ────────────────────────────────────────


def test_the_published_declaration_is_the_validators_own() -> None:
    assert {entity: tuple(keys) for entity, keys in DECLARATION["record_keys"].items()} == match_keys.RECORD_KEYS
    assert tuple(DECLARATION["relation_keys"]) == match_keys.RELATION_KEYS
    assert DECLARATION["artist_target_type"] == match_keys.ARTIST_TARGET_TYPE
    assert tuple(DECLARATION["artist_relation_keys"]) == match_keys.ARTIST_RELATION_KEYS
    assert frozenset(DECLARATION["relation_entity_types"]) == match_keys.RELATION_ENTITY_TYPES
    assert sorted(match_keys.RECORD_KEYS) == sorted(service.MUSICBRAINZ_DATA_TYPES)


def test_every_projection_matches_on_its_declared_key() -> None:
    for entity, key in MATCH_KEY.items():
        assert match_keys.RECORD_KEYS[entity][0] == key


def test_the_vendored_event_schema_is_the_one_the_contract_pins() -> None:
    from hashlib import sha256

    contract = json.loads((CATALOG / "contract.json").read_text())
    assert sha256((CATALOG / contract["event_schema"]).read_bytes()).hexdigest() == contract["event_schema_sha256"]


# ── The validator ────────────────────────────────────────────────────────


@pytest.mark.parametrize("entity", ENTITIES)
def test_the_current_full_fixtures_pass(entity: str) -> None:
    assert missing_match_keys(entity, fixture(entity)) == []


def test_the_artist_fixture_exercises_every_relation_rule() -> None:
    relations = fixture("artists")["relations"]
    artist_targets = [r for r in relations if r["target_type"] == "artist"]
    assert {r["target_discogs_artist_id"] is None for r in artist_targets} == {True, False}
    assert any(r["target_type"] != "artist" and "target_discogs_artist_id" not in r for r in relations)


@pytest.mark.parametrize("entity", ENTITIES)
def test_a_renamed_match_key_is_reported(entity: str) -> None:
    key = MATCH_KEY[entity]
    assert missing_match_keys(entity, renamed(fixture(entity), key, f"{key}_v2")) == [key]


@pytest.mark.parametrize("entity", ENTITIES)
def test_a_null_match_key_is_accepted(entity: str) -> None:
    record = {**fixture(entity), MATCH_KEY[entity]: None}
    assert missing_match_keys(entity, record) == []


def test_artists_must_carry_relations_but_null_is_accepted() -> None:
    record = fixture("artists")
    del record["relations"]
    assert missing_match_keys("artists", record) == ["relations"]
    assert missing_match_keys("artists", {**record, "relations": None}) == []
    assert missing_match_keys("artists", {**record, "relations": []}) == []


@pytest.mark.parametrize("key", ["target_discogs_artist_id", "direction", "type", "target_type"])
def test_a_renamed_artist_relation_key_is_reported(key: str) -> None:
    record = fixture("artists")
    record["relations"][0] = renamed(record["relations"][0], key, f"{key}_v2")
    missing = missing_match_keys("artists", record)
    if key == "target_type":
        # Without its target type the relation cannot be known to name an artist.
        assert missing == ["relations[0].target_type"]
    else:
        assert missing == [f"relations[0].{key}"]


def test_a_null_relation_key_is_accepted() -> None:
    record = fixture("artists")
    record["relations"][0].update(target_discogs_artist_id=None, direction=None)
    assert missing_match_keys("artists", record) == []


def test_a_relation_to_another_entity_type_needs_no_discogs_artist_id() -> None:
    relation = {"type": "recording contract", "target_type": "label", "target_mbid": "m", "direction": "forward"}
    assert missing_match_keys("artists", {**fixture("artists"), "relations": [relation]}) == []


def test_relations_that_cannot_carry_the_keys_are_reported() -> None:
    record = fixture("artists")
    assert missing_match_keys("artists", {**record, "relations": {"type": "member of band"}}) == ["relations[]"]
    assert missing_match_keys("artists", {**record, "relations": ["member of band"]}) == ["relations[0]"]


def test_only_artists_relations_are_checked() -> None:
    assert missing_match_keys("labels", {**fixture("labels"), "relations": [{"type": "anything"}]}) == []


# ── The delivery ─────────────────────────────────────────────────────────


async def deliver(entity: str, record: dict[str, Any]) -> tuple[DeliveryResult, StrictDelivery]:
    delivery = StrictDelivery(dumps(record))
    result = await HANDLERS[entity](delivery)  # type: ignore[arg-type]
    return result, delivery


@pytest.fixture
def running(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "shutdown_requested", False)
    monkeypatch.setattr(service, "graph", _writing_driver())
    monkeypatch.setattr(service, "enrichment_stats", dict(service.enrichment_stats, contract_violations=0))


@pytest.mark.asyncio
@pytest.mark.parametrize("entity", ENTITIES)
@pytest.mark.usefixtures("running")
async def test_a_renamed_key_is_dead_lettered_as_a_contract_violation(entity: str) -> None:
    key = MATCH_KEY[entity]
    result, delivery = await deliver(entity, renamed(fixture(entity), key, f"{key}_v2"))

    assert result == DeliveryResult(Settlement.REJECT, "failed", CONTRACT_VIOLATION)
    assert delivery.settlements == [("nack", False)]  # requeue=False: the queue's DLX takes it
    assert service.contract_violations[entity] == 1
    assert service.enrichment_stats["contract_violations"] == 1
    assert service.enrichment_stats["entities_skipped_no_discogs_match"] == 0  # not mistaken for a skip


@pytest.mark.asyncio
@pytest.mark.usefixtures("running")
async def test_a_renamed_relation_key_is_dead_lettered() -> None:
    record = fixture("artists")
    record["relations"][0] = renamed(record["relations"][0], "target_discogs_artist_id", "target_discogs_id")

    result, _ = await deliver("artists", record)

    assert result == DeliveryResult(Settlement.REJECT, "failed", CONTRACT_VIOLATION)
    assert service.contract_violations["artists"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("entity", ENTITIES)
@pytest.mark.usefixtures("running")
async def test_a_null_key_is_acked_as_an_unmatched_skip(entity: str) -> None:
    result, delivery = await deliver(entity, {**fixture(entity), MATCH_KEY[entity]: None})

    assert result == DeliveryResult(Settlement.ACK, "skipped")
    assert delivery.settlements == [("ack", None)]
    assert service.contract_violations[entity] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("entity", ENTITIES)
@pytest.mark.usefixtures("running")
async def test_the_current_full_fixtures_are_acked(entity: str) -> None:
    result, delivery = await deliver(entity, fixture(entity))

    assert result.settlement is Settlement.ACK
    assert delivery.settlements == [("ack", None)]
    assert service.contract_violations == dict.fromkeys(ENTITIES, 0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("running")
async def test_a_violation_is_recorded_in_the_consumed_message_metric(collector: Collector) -> None:  # noqa: F811
    await deliver("artists", renamed(fixture("artists"), "discogs_artist_id", "discogs_id"))

    point = collector.point_for(
        "messaging.client.consumed.messages",
        **{"messaging.destination.name": "groovemap-musicbrainz-brainzgraphinator-artists", "error.type": CONTRACT_VIOLATION},
    )
    assert point.value == 1
    assert collector.point_for("groovemap.pipeline.messages", entity="artists", outcome="failed").value == 1


# ── Health ───────────────────────────────────────────────────────────────


def test_a_persisted_contract_violation_keeps_the_service_unhealthy() -> None:
    with service_state(graph=neo4j_driver(), consumers=ALL_CONSUMERS, started=True):
        assert get_health()["status"] == "healthy"
        service.contract_blocked_streams.add("releases")
        service.contract_violations["releases"] = 3
        data = get_health()

    assert data["status"] == "unhealthy"
    assert data["contract_violation_types"] == ["releases"]
    assert data["contract_violations"]["releases"] == 3
    assert data["current_task"].startswith("WITHDRAWAL BLOCKED")
    # Not yet decided by a signal: a dead letter is the only thing that blocks before one.
    assert data["withdrawal_blocked"] == {"releases": {"version": None, "reason": "dead_lettered"}}


def test_health_follows_the_persisted_flag_not_the_process_count() -> None:
    """A count from earlier in this process, once a clean dump lifted the block, is history."""
    with service_state(graph=neo4j_driver(), consumers=ALL_CONSUMERS, started=True):
        service.contract_violations["labels"] = 2
        data = get_health()

    assert data["status"] == "healthy"
    assert data["contract_violation_types"] == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("running")
async def test_a_delivered_violation_reaches_health() -> None:
    await deliver("labels", renamed(fixture("labels"), "discogs_label_id", "discogs_id"))
    with service_state(graph=neo4j_driver(), consumers=ALL_CONSUMERS, started=True):
        data = get_health()

    assert data["status"] == "unhealthy"
    assert data["contract_violation_types"] == ["labels"]
    assert data["enrichment_stats"]["contract_violations"] == 1


def get_health() -> dict[str, Any]:
    return service.get_health_data()


# ── check-contracts.py ───────────────────────────────────────────────────


def contract_tree(tmp_path: Path) -> Path:
    """A copy of everything scripts/check-contracts.py reads, to break one piece of."""
    for relative in [
        "contracts",
        "scripts/check-contracts.py",
        "scripts/test-integration.sh",
        "brainzgraphinator/catalog_contract.py",
        "pyproject.toml",
    ]:
        source, target = ROOT / relative, tmp_path / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if source.is_dir():
            shutil.copytree(source, target)
        else:
            shutil.copy2(source, target)
    return tmp_path


def check_contracts(tree: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 -- runs the repository's own script on a copied tree
        [sys.executable, str(tree / "scripts/check-contracts.py")], capture_output=True, text=True, check=False
    )


def test_check_contracts_passes_on_the_current_fixtures(tmp_path: Path) -> None:
    result = check_contracts(contract_tree(tmp_path))
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("entity", "edit", "reported"),
    [
        ("releases", lambda r: renamed(r, "discogs_release_id", "discogs_id"), "discogs_release_id"),
        ("artists", lambda r: {**r, "relations": [renamed(r["relations"][0], "direction", "dir")]}, "relations[0].direction"),
        ("artists", lambda r: {**r, "relations": [rel for rel in r["relations"] if rel["target_type"] != "artist"]}, "target_type 'artist'"),
    ],
)
def test_check_contracts_fails_when_a_promoted_fixture_lacks_a_match_key(tmp_path: Path, entity: str, edit: Any, reported: str) -> None:
    tree = contract_tree(tmp_path)
    path = tree / "contracts/catalog-events/v1" / DECLARATION["fixtures"][entity]
    path.write_text(json.dumps(edit(json.loads(path.read_text())), indent=2, sort_keys=True) + "\n")

    result = check_contracts(tree)

    assert result.returncode != 0
    assert "lacks match keys" in result.stderr
    assert reported in result.stderr


def test_check_contracts_fails_when_the_vendored_schema_drifts(tmp_path: Path) -> None:
    tree = contract_tree(tmp_path)
    schema = tree / "contracts/catalog-events/v1/schemas/event.schema.json"
    schema.write_text(schema.read_text().replace('"minLength": 1', '"minLength": 2', 1))

    assert check_contracts(tree).returncode != 0
