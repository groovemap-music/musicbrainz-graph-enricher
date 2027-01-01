"""Pin the Discogs enricher's MEMBER_OF statements from a discogs-graph-enricher commit.

Usage: uv run python scripts/pin-discogs-memberships.py <discogs-graph-enricher checkout> <commit>

Reads the files at <commit> with `git show` (the checkout's working tree is not used), extracts
the membership MERGE and prune statements byte for byte, and writes
contracts/discogs-memberships/v1/contract.json and source.json. `just contract-check` then checks
the pinned statements still carry the rules this service's withdrawal relies on.

The prune statements are built by a function, so graphinator/relationship_projection.py is
executed in a fresh namespace. It imports `typing` and `graphinator.reference_id`; the latter is
replaced by a stub for the run, because only the statement constants are read. The MERGE statements are string literals
in graphinator/batch_projection.py and are read from its syntax tree, without running it.
"""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
import types
from hashlib import sha256
from pathlib import Path
from typing import Any
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
CONTRACT_DIR = ROOT / "contracts/discogs-memberships/v1"
PRODUCER_REPOSITORY = "https://github.com/groovemap-music/discogs-graph-enricher"
BATCH_PROJECTION = "graphinator/batch_projection.py"
RELATIONSHIP_PROJECTION = "graphinator/relationship_projection.py"
WRITER = "write_artists"


def show(checkout: Path, commit: str, path: str) -> bytes:
    """The bytes of `path` at `commit`."""
    return subprocess.run(  # noqa: S603
        ["git", "-C", str(checkout), "show", f"{commit}:{path}"],  # noqa: S607
        check=True,
        capture_output=True,
    ).stdout


def resolve(checkout: Path, commit: str) -> str:
    """The full commit id `commit` names."""
    return subprocess.run(  # noqa: S603
        ["git", "-C", str(checkout), "rev-parse", "--verify", f"{commit}^{{commit}}"],  # noqa: S607
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def merge_statements(source: str) -> dict[str, dict[str, Any]]:
    """The two MEMBER_OF MERGE literals of `write_artists`, keyed by the parameter they unwind."""
    tree = ast.parse(source)
    (writer,) = [node for node in ast.walk(tree) if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef) and node.name == WRITER]
    found: dict[str, dict[str, Any]] = {}
    for node in ast.walk(writer):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and "MERGE" in node.value and ":MEMBER_OF]" in node.value:
            match = re.search(r"UNWIND \$(\w+) AS", node.value)
            if match is None:
                raise SystemExit(f"{BATCH_PROJECTION}: a MEMBER_OF MERGE in {WRITER} unwinds no parameter")
            found[match.group(1)] = {"cypher": node.value, "line": node.lineno}
    if sorted(found) != ["groups", "members"]:
        raise SystemExit(f"{BATCH_PROJECTION}: expected the members and groups MERGE in {WRITER}, found {sorted(found)}")
    prunes = [node.lineno for node in ast.walk(writer) if isinstance(node, ast.Name) and node.id == "artist_prunes"]
    if not prunes or min(prunes) > min(entry["line"] for entry in found.values()):
        raise SystemExit(f"{BATCH_PROJECTION}: {WRITER} no longer prunes before it merges")
    return found


def prune_statements(source: str) -> dict[str, str]:
    """PRUNE_MEMBERS_CYPHER and PRUNE_GROUPS_CYPHER, as the module builds them."""
    namespace: dict[str, Any] = {"__name__": "discogs_relationship_projection"}
    stub = types.ModuleType("graphinator.reference_id")
    stub.reference_ids = lambda _references: []  # type: ignore[attr-defined]  # never called: only the constants are read
    package = types.ModuleType("graphinator")
    package.__path__ = []  # type: ignore[attr-defined]
    with patch.dict(sys.modules, {"graphinator": package, "graphinator.reference_id": stub}):
        exec(compile(source, RELATIONSHIP_PROJECTION, "exec"), namespace)  # noqa: S102
    return {"members": namespace["PRUNE_MEMBERS_CYPHER"], "groups": namespace["PRUNE_GROUPS_CYPHER"]}


def main(argv: list[str]) -> int:
    """Write the pinned contract and its source record."""
    if len(argv) != 3:
        print(__doc__.split("\n\n")[1], file=sys.stderr)
        return 2
    checkout, commit = Path(argv[1]), resolve(Path(argv[1]), argv[2])
    batch_bytes = show(checkout, commit, BATCH_PROJECTION)
    relationship_bytes = show(checkout, commit, RELATIONSHIP_PROJECTION)
    merges = merge_statements(batch_bytes.decode())
    prunes = prune_statements(relationship_bytes.decode())
    contract = {
        "contract": "groovemap.discogs-graph-enricher.memberships",
        "version": 1,
        "description": (
            "The statements the Discogs enricher writes and prunes MEMBER_OF with, byte for byte from "
            "source.json's producer_commit. Each artist batch runs both prunes, then both merges, in one "
            "transaction. This service's withdrawal relies on them: a Discogs MERGE matches any MEMBER_OF "
            "between the two artists and removes mb_created, and a prune marks an edge with source "
            "'musicbrainz' mb_created and deletes every other edge once neither end's flag is left: each end of a "
            "membership writes its own flag (listed_by_group, listed_by_member) and a prune clears only its own end's."
        ),
        "order": ["prune_members", "prune_groups", "merge_members", "merge_groups"],
        "statements": {
            "prune_members": {
                "source": f"{RELATIONSHIP_PROJECTION} PRUNE_MEMBERS_CYPHER",
                "parameter": "records",
                "row": {"key": "the record's artist id", "keep": "the ids its members list"},
                "cypher": prunes["members"],
            },
            "prune_groups": {
                "source": f"{RELATIONSHIP_PROJECTION} PRUNE_GROUPS_CYPHER",
                "parameter": "records",
                "row": {"key": "the record's artist id", "keep": "the ids its groups list"},
                "cypher": prunes["groups"],
            },
            "merge_members": {
                "source": f"{BATCH_PROJECTION} {WRITER}, line {merges['members']['line']}",
                "parameter": "members",
                "row": {"artist_id": "the record's artist id (the group)", "member_id": "a listed member's id"},
                "cypher": merges["members"]["cypher"],
            },
            "merge_groups": {
                "source": f"{BATCH_PROJECTION} {WRITER}, line {merges['groups']['line']}",
                "parameter": "groups",
                "row": {"artist_id": "the record's artist id (the member)", "group_id": "a listed group's id"},
                "cypher": merges["groups"]["cypher"],
            },
        },
    }
    CONTRACT_DIR.mkdir(parents=True, exist_ok=True)
    contract_path = CONTRACT_DIR / "contract.json"
    contract_path.write_text(json.dumps(contract, indent=2) + "\n")
    source = {
        "contract_sha256": sha256(contract_path.read_bytes()).hexdigest(),
        "producer_commit": commit,
        "producer_files_sha256": {
            BATCH_PROJECTION: sha256(batch_bytes).hexdigest(),
            RELATIONSHIP_PROJECTION: sha256(relationship_bytes).hexdigest(),
        },
        "producer_repository": PRODUCER_REPOSITORY,
        "refresh": "uv run python scripts/pin-discogs-memberships.py <discogs-graph-enricher checkout> <commit>",
    }
    (CONTRACT_DIR / "source.json").write_text(json.dumps(source, indent=2, sort_keys=True) + "\n")
    print(f"pinned {PRODUCER_REPOSITORY} at {commit}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
