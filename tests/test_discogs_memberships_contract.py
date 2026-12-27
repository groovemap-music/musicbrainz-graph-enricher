"""The pinned Discogs MEMBER_OF statements: how they are extracted, and how the tests run them."""

from __future__ import annotations

import importlib.util
import json
import subprocess
from hashlib import sha256
from pathlib import Path
from typing import Any

import pytest

from tests.discogs_memberships import CONTRACT, DISCOGS_MEMBERSHIPS, discogs_artist, statement_parameters


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("pin_discogs_memberships", ROOT / "scripts/pin-discogs-memberships.py")
assert spec is not None and spec.loader is not None
pin = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pin)

BATCH_PROJECTION = '''
async def write_artists(tx, artists):
    for cypher, records in artist_prunes(artists):
        await tx.run(cypher, records=records)
    await tx.run(
        """
        UNWIND $members AS rel
        MERGE (m)-[r:MEMBER_OF]->(a)
        REMOVE r.mb_created
        """,
        members=[],
    )
    await tx.run(
        """
        UNWIND $groups AS rel
        MERGE (a)-[r:MEMBER_OF]->(g)
        REMOVE r.mb_created
        """,
        groups=[],
    )
'''
RELATIONSHIP_PROJECTION = """
def _prune(pattern):
    return f"MATCH (n){pattern}(t) DELETE rel"

PRUNE_MEMBERS_CYPHER = _prune("<-[rel:MEMBER_OF]-")
PRUNE_GROUPS_CYPHER = _prune("-[rel:MEMBER_OF]->")
"""


def test_the_merges_are_read_from_write_artists_without_running_it() -> None:
    found = pin.merge_statements(BATCH_PROJECTION)

    assert sorted(found) == ["groups", "members"]
    assert found["members"]["cypher"].startswith("\n        UNWIND $members AS rel\n        MERGE (m)-[r:MEMBER_OF]->(a)")
    assert found["groups"]["line"] > found["members"]["line"]


def test_a_writer_that_merges_before_it_prunes_is_refused() -> None:
    reordered = BATCH_PROJECTION.replace("    for cypher, records in artist_prunes(artists):\n        await tx.run(cypher, records=records)\n", "")
    reordered += "    for cypher, records in artist_prunes(artists):\n        await tx.run(cypher, records=records)\n"

    with pytest.raises(SystemExit, match="no longer prunes before it merges"):
        pin.merge_statements(reordered)


def test_a_missing_merge_is_refused() -> None:
    with pytest.raises(SystemExit, match="expected the members and groups MERGE"):
        pin.merge_statements(BATCH_PROJECTION.split('    await tx.run(\n        """\n        UNWIND $groups')[0])


def test_the_prunes_are_built_as_the_module_builds_them() -> None:
    assert pin.prune_statements(RELATIONSHIP_PROJECTION) == {
        "members": "MATCH (n)<-[rel:MEMBER_OF]-(t) DELETE rel",
        "groups": "MATCH (n)-[rel:MEMBER_OF]->(t) DELETE rel",
    }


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
