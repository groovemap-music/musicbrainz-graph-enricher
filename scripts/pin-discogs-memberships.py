"""Pin the Discogs enricher's MEMBER_OF statements from a discogs-graph-enricher commit.

Usage: uv run python scripts/pin-discogs-memberships.py <discogs-graph-enricher checkout> <commit>

Reads the files at <commit> with `git show` (the checkout's working tree is not used), extracts
the membership write and prune statements byte for byte, and writes
contracts/discogs-memberships/v1/contract.json and source.json. `just contract-check` then checks
the pinned statements still carry the rules this service's withdrawal relies on.

The statements are built by functions, so graphinator/relationship_projection.py is executed in a
fresh namespace. It imports `typing` and `graphinator.reference_id`; the latter is replaced by a
stub for the run, because only the statement constants are read. That `write_artists` in
graphinator/batch_projection.py runs them, prunes first, is read from its syntax tree, without
running it.
"""

from __future__ import annotations

import ast
import json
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
# Each pinned statement and the constant of RELATIONSHIP_PROJECTION that holds it.
STATEMENTS = {
    "prune_members": "PRUNE_MEMBERS_CYPHER",
    "prune_groups": "PRUNE_GROUPS_CYPHER",
    "merge_members": "WRITE_MEMBERS_CYPHER",
    "merge_groups": "WRITE_GROUPS_CYPHER",
}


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


def check_writer(source: str) -> None:
    """Refuse a `write_artists` that does not run the prunes, then the members write, then the groups write."""
    (writer,) = [node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef) and node.name == WRITER]
    lines: dict[str, list[int]] = {"artist_prunes": [], STATEMENTS["merge_members"]: [], STATEMENTS["merge_groups"]: []}
    for node in ast.walk(writer):
        if isinstance(node, ast.Name) and node.id in lines:
            lines[node.id].append(node.lineno)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and ":MEMBER_OF" in node.value:
            raise SystemExit(f"{BATCH_PROJECTION}: {WRITER} writes MEMBER_OF with a statement of its own, which this script does not pin")
    for name, found in lines.items():
        if len(found) != 1:
            raise SystemExit(f"{BATCH_PROJECTION}: expected {WRITER} to use {name} once, found {len(found)}")
    if [line for found in lines.values() for line in found] != sorted(line for found in lines.values() for line in found):
        raise SystemExit(f"{BATCH_PROJECTION}: {WRITER} no longer prunes, then writes members, then groups")


def membership_statements(source: str) -> dict[str, str]:
    """The pinned statements, as the module builds them."""
    namespace: dict[str, Any] = {"__name__": "discogs_relationship_projection"}
    stub = types.ModuleType("graphinator.reference_id")
    stub.reference_ids = lambda _references: []  # type: ignore[attr-defined]  # never called: only the constants are read
    package = types.ModuleType("graphinator")
    package.__path__ = []  # type: ignore[attr-defined]
    with patch.dict(sys.modules, {"graphinator": package, "graphinator.reference_id": stub}):
        exec(compile(source, RELATIONSHIP_PROJECTION, "exec"), namespace)  # noqa: S102
    missing = [constant for constant in STATEMENTS.values() if constant not in namespace]
    if missing:
        raise SystemExit(f"{RELATIONSHIP_PROJECTION}: no {', '.join(missing)}")
    return {name: namespace[constant] for name, constant in STATEMENTS.items()}


def main(argv: list[str]) -> int:
    """Write the pinned contract and its source record."""
    if len(argv) != 3:
        print(__doc__.split("\n\n")[1], file=sys.stderr)
        return 2
    checkout, commit = Path(argv[1]), resolve(Path(argv[1]), argv[2])
    batch_bytes = show(checkout, commit, BATCH_PROJECTION)
    relationship_bytes = show(checkout, commit, RELATIONSHIP_PROJECTION)
    check_writer(batch_bytes.decode())
    statements = membership_statements(relationship_bytes.decode())
    contract = {
        "contract": "groovemap.discogs-graph-enricher.memberships",
        "version": 1,
        "description": (
            "The statements the Discogs enricher writes and prunes MEMBER_OF with, byte for byte from "
            "source.json's producer_commit. Each artist batch runs both prunes, then both writes (merge_members, "
            "merge_groups), in one transaction. This service's withdrawal and startup split rely on them: a Discogs "
            "write creates or claims only the MEMBER_OF without source and removes mb_created from it. It locks both "
            "artists, then an edge both catalogs still share (source 'musicbrainz' with a Discogs flag or without "
            "mb_created), moves that edge's flags to the Discogs edge and leaves it to MusicBrainz, marked mb_created. "
            "A prune marks an edge with source 'musicbrainz' mb_created and deletes every other edge once neither "
            "end's flag is left: each end of a membership writes its own flag (listed_by_group, listed_by_member) and "
            "a prune clears only its own end's."
        ),
        "order": ["prune_members", "prune_groups", "merge_members", "merge_groups"],
        "statements": {
            "prune_members": {
                "source": f"{RELATIONSHIP_PROJECTION} PRUNE_MEMBERS_CYPHER",
                "parameter": "records",
                "row": {"key": "the record's artist id", "keep": "the ids its members list"},
                "cypher": statements["prune_members"],
            },
            "prune_groups": {
                "source": f"{RELATIONSHIP_PROJECTION} PRUNE_GROUPS_CYPHER",
                "parameter": "records",
                "row": {"key": "the record's artist id", "keep": "the ids its groups list"},
                "cypher": statements["prune_groups"],
            },
            "merge_members": {
                "source": f"{RELATIONSHIP_PROJECTION} WRITE_MEMBERS_CYPHER",
                "parameter": "members",
                "row": {"artist_id": "the record's artist id (the group)", "member_id": "a listed member's id"},
                "cypher": statements["merge_members"],
            },
            "merge_groups": {
                "source": f"{RELATIONSHIP_PROJECTION} WRITE_GROUPS_CYPHER",
                "parameter": "groups",
                "row": {"artist_id": "the record's artist id (the member)", "group_id": "a listed group's id"},
                "cypher": statements["merge_groups"],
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
