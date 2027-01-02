"""The pinned Discogs MEMBER_OF statements: how they are extracted, and how the tests run them."""

from __future__ import annotations

import importlib.util
import json
import subprocess
from hashlib import sha256
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from tests.discogs_memberships import CONTRACT, DISCOGS_MEMBERSHIPS, LOCK_ARTISTS, discogs_artist, discogs_write, statement_parameters


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("pin_discogs_memberships", ROOT / "scripts/pin-discogs-memberships.py")
assert spec is not None and spec.loader is not None
pin = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pin)

BATCH_PROJECTION = """
async def write_artists(tx, artists):
    for cypher, records in artist_prunes(artists):
        await tx.run(cypher, records=records)
    if members := []:
        await tx.run(WRITE_MEMBERS_CYPHER, members=members)
    if groups := []:
        await tx.run(WRITE_GROUPS_CYPHER, groups=groups)
"""
RELATIONSHIP_PROJECTION = """
from graphinator.reference_id import reference_ids

def _prune(pattern):
    return f"MATCH (n){pattern}(t) DELETE rel"

PRUNE_MEMBERS_CYPHER = _prune("<-[rel:MEMBER_OF]-")
PRUNE_GROUPS_CYPHER = _prune("-[rel:MEMBER_OF]->")
WRITE_MEMBERS_CYPHER = "UNWIND $members AS rel"
WRITE_GROUPS_CYPHER = "UNWIND $groups AS rel"
"""
PRUNES = "    for cypher, records in artist_prunes(artists):\n        await tx.run(cypher, records=records)\n"
GROUPS = "    if groups := []:\n        await tx.run(WRITE_GROUPS_CYPHER, groups=groups)\n"


def test_a_writer_that_prunes_then_writes_is_accepted() -> None:
    pin.check_writer(BATCH_PROJECTION)


def test_a_writer_that_writes_before_it_prunes_is_refused() -> None:
    with pytest.raises(SystemExit, match="no longer prunes, then writes members, then groups"):
        pin.check_writer(BATCH_PROJECTION.replace(PRUNES, "") + PRUNES)


def test_a_writer_without_a_pinned_statement_is_refused() -> None:
    with pytest.raises(SystemExit, match="use WRITE_GROUPS_CYPHER once, found 0"):
        pin.check_writer(BATCH_PROJECTION.replace(GROUPS, ""))


def test_a_writer_with_a_membership_statement_of_its_own_is_refused() -> None:
    with pytest.raises(SystemExit, match="a statement of its own"):
        pin.check_writer(BATCH_PROJECTION + '    await tx.run("MERGE (m)-[:MEMBER_OF]->(g)")\n')


def test_the_statements_are_built_as_the_module_builds_them() -> None:
    assert pin.membership_statements(RELATIONSHIP_PROJECTION) == {
        "prune_members": "MATCH (n)<-[rel:MEMBER_OF]-(t) DELETE rel",
        "prune_groups": "MATCH (n)-[rel:MEMBER_OF]->(t) DELETE rel",
        "merge_members": "UNWIND $members AS rel",
        "merge_groups": "UNWIND $groups AS rel",
    }


def test_a_module_without_a_pinned_statement_is_refused() -> None:
    with pytest.raises(SystemExit, match="no WRITE_GROUPS_CYPHER"):
        pin.membership_statements(RELATIONSHIP_PROJECTION.replace("WRITE_GROUPS_CYPHER", "RENAMED"))


def test_a_pin_is_written_from_the_commit_not_the_working_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    producer = tmp_path / "discogs-graph-enricher"
    (producer / "graphinator").mkdir(parents=True)
    git = ["git", "-C", str(producer), "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
    subprocess.run([*git, "init", "-q"], check=True)  # noqa: S603
    (producer / pin.BATCH_PROJECTION).write_text(BATCH_PROJECTION)
    (producer / pin.RELATIONSHIP_PROJECTION).write_text(RELATIONSHIP_PROJECTION)
    subprocess.run([*git, "add", "."], check=True)  # noqa: S603
    subprocess.run([*git, "commit", "-q", "-m", "pin me"], check=True)  # noqa: S603
    commit = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()  # noqa: S603
    (producer / pin.RELATIONSHIP_PROJECTION).write_text("raise SystemExit('the working tree was read')\n")
    monkeypatch.setattr(pin, "CONTRACT_DIR", tmp_path / "contract")

    assert pin.main(["pin", str(producer), "HEAD"]) == 0

    source = json.loads((tmp_path / "contract/source.json").read_text())
    assert source["producer_commit"] == commit
    assert source["contract_sha256"] == sha256((tmp_path / "contract/contract.json").read_bytes()).hexdigest()
    assert source["producer_files_sha256"][pin.RELATIONSHIP_PROJECTION] == sha256(RELATIONSHIP_PROJECTION.encode()).hexdigest()
    contract = json.loads((tmp_path / "contract/contract.json").read_text())
    assert contract["statements"]["prune_groups"]["cypher"] == "MATCH (n)-[rel:MEMBER_OF]->(t) DELETE rel"


def test_the_tests_run_the_pinned_statements_in_the_enricher_order() -> None:
    source = json.loads((ROOT / "contracts/discogs-memberships/v1/source.json").read_text())

    assert sha256((ROOT / "contracts/discogs-memberships/v1/contract.json").read_bytes()).hexdigest() == source["contract_sha256"]
    assert CONTRACT["order"] == ["prune_members", "prune_groups", "merge_members", "merge_groups"]
    assert DISCOGS_MEMBERSHIPS["merge_members"] == CONTRACT["statements"]["merge_members"]["cypher"]


def test_the_parameters_are_the_shape_each_pinned_statement_reads() -> None:
    parameters: dict[str, Any] = statement_parameters([discogs_artist("2", members=("1",)), discogs_artist("1", groups=("2", "3"))])

    for name, entry in CONTRACT["statements"].items():
        assert list(parameters[name]) == [entry["parameter"]]
        assert f"${entry['parameter']}" in entry["cypher"]
    assert parameters["prune_members"]["records"] == [{"key": "2", "keep": ["1"]}, {"key": "1", "keep": []}]
    assert parameters["merge_groups"]["groups"] == [{"artist_id": "1", "group_id": "2"}, {"artist_id": "1", "group_id": "3"}]


@pytest.mark.asyncio
async def test_a_discogs_write_first_locks_every_artist_it_writes_or_lists_in_string_order() -> None:
    tx = AsyncMock()

    await discogs_write(tx, discogs_artist("9", members=("2", "10")), discogs_artist("2", groups=("9", "1")))

    statements = [call.args[0] for call in tx.run.await_args_list]
    assert statements == [LOCK_ARTISTS, *(DISCOGS_MEMBERSHIPS[name] for name in CONTRACT["order"])]
    assert tx.run.await_args_list[0].kwargs == {"ids": ["1", "10", "2", "9"]}
