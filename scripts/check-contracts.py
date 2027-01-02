"""Verify promoted contracts, generated binding, and immutable dependency pins."""

import json
import re
import tomllib
from hashlib import sha256
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def digest(path: Path) -> str:
    """Return the hexadecimal SHA-256 digest for a file."""
    return sha256(path.read_bytes()).hexdigest()


catalog_source = json.loads((ROOT / "contracts/catalog-events/v1/source.json").read_text())
persistence_source = json.loads((ROOT / "contracts/persistence/v1/source.json").read_text())
compatibility = json.loads((ROOT / "contracts/persistence/v1/compatibility.json").read_text())
integration = json.loads((ROOT / "contracts/integration-testing/v1/contract.json").read_text())
with (ROOT / "pyproject.toml").open("rb") as source:
    pyproject = tomllib.load(source)

assert digest(ROOT / "contracts/catalog-events/v1/contract.json") == catalog_source["contract_sha256"]
catalog_contract = json.loads((ROOT / "contracts/catalog-events/v1/contract.json").read_text())
catalog_dir = ROOT / "contracts/catalog-events/v1"
# The event schema is vendored, not only referenced by digest, so the digest is checked against bytes.
assert digest(catalog_dir / catalog_contract["event_schema"]) == catalog_contract["event_schema_sha256"]
assert digest(ROOT / "brainzgraphinator/catalog_contract.py") == catalog_source["binding_sha256"]
assert digest(ROOT / "contracts/persistence/v1/compatibility.json") == persistence_source["contract_sha256"]
relationship_types_source = json.loads((ROOT / "contracts/projections/v1/source.json").read_text())
relationship_types = json.loads((ROOT / "contracts/projections/v1/relationship-types.json").read_text())
assert digest(ROOT / "contracts/projections/v1/relationship-types.json") == relationship_types_source["contract_sha256"]
assert relationship_types["contract"] == "groovemap.musicbrainz-graph-enricher.relationship-types"
assert relationship_types["version"] == 1
assert relationship_types["edge_types"] == sorted(set(relationship_types["relationship_types"].values()))
assert compatibility["contract"] == "groovemap.persistence"
assert compatibility["version"] == 1
assert compatibility["application_runtime"]["tested_version"] == "0.1.0"
runtime_source = pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]
consumer_runtime = json.loads((ROOT / "contracts/persistence/v1/consumer-runtime.json").read_text())
assert consumer_runtime["consumer"] == "musicbrainz-graph-enricher"
assert consumer_runtime["producer_compatibility_sha256"] == persistence_source["contract_sha256"]
assert consumer_runtime["application_runtime"]["package"] == "groovemap-runtime"
# The producer contract records the runtime it was written against; this service's own promotion is the
# version its dependency line pins, which must be the release the source rev builds.
dependency_pins = [line for line in pyproject["project"]["dependencies"] if line.startswith("groovemap-runtime")]
assert len(dependency_pins) == 1
assert dependency_pins[0].endswith(f"=={consumer_runtime['application_runtime']['tested_version']}")
assert runtime_source["rev"] == consumer_runtime["application_runtime"]["tested_commit"]
assert integration["contract"] == "groovemap.musicbrainz-graph-enricher.integration-testing"
assert integration["version"] == 1
assert integration["database"]["engine"] == "neo4j"
assert "@sha256:" in integration["database"]["image"]
assert integration["network"] == {"bind": "127.0.0.1", "bolt_port": "ephemeral"}
assert integration["command"] == "just test-integration"
assert integration["database"]["image"] in (ROOT / "scripts/test-integration.sh").read_text()


def missing_match_keys(entity: str, payload: dict[str, object]) -> list[str]:
    """The match keys a fixture lacks, read from match-keys.json alone (not the package's copy)."""
    missing = [key for key in match_keys["record_keys"][entity] if key not in payload]
    if entity not in match_keys["relation_entity_types"]:
        return missing
    relations = payload.get("relations")
    if not isinstance(relations, list) or not relations:
        return [*missing, "relations[] (a non-empty list, so the relation keys are checked)"]
    if not any(isinstance(r, dict) and r.get("target_type") == match_keys["artist_target_type"] for r in relations):
        missing.append(f"relations[] entry with target_type {match_keys['artist_target_type']!r}")
    for index, relation in enumerate(relations):
        if not isinstance(relation, dict):
            missing.append(f"relations[{index}]")
            continue
        required = list(match_keys["relation_keys"])
        if relation.get("target_type") == match_keys["artist_target_type"]:
            required += match_keys["artist_relation_keys"]
        missing += [f"relations[{index}].{key}" for key in required if key not in relation]
    return missing


# A producer field rename must not read as "nothing matched": every promoted full fixture carries
# every key the enricher matches on (null allowed), and is the shape the event schema requires.
match_keys = json.loads((catalog_dir / "match-keys.json").read_text())
assert match_keys["contract"] == "groovemap.musicbrainz-graph-enricher.catalog-event-match-keys"
assert match_keys["version"] == 1
assert digest(catalog_dir / "match-keys.json") == catalog_source["match_keys"]["contract_sha256"]
event_schema = json.loads((catalog_dir / catalog_contract["event_schema"]).read_text())
data_required = event_schema["$defs"]["data"]["required"]
entities = catalog_contract["sources"]["musicbrainz"]["entities"]
assert sorted(match_keys["record_keys"]) == sorted(entities) == sorted(match_keys["fixtures"])
assert all("dump_version" in keys for keys in match_keys["record_keys"].values()), "every entity must require dump_version"
for entity in entities:
    fixture_path = catalog_dir / match_keys["fixtures"][entity]
    fixture = json.loads(fixture_path.read_text())
    assert fixture.get("type") == "data", f"{fixture_path}: not a data event"
    assert all(key in fixture for key in data_required), f"{fixture_path}: lacks a key event.schema.json requires"
    promoted = catalog_contract["fixture_payloads"]["musicbrainz"][entity]
    assert set(promoted) <= set(fixture), f"{fixture_path}: lacks keys of the promoted fixture payload: {sorted(set(promoted) - set(fixture))}"
    absent = missing_match_keys(entity, fixture)
    if absent:
        raise SystemExit(f"ERROR {fixture_path.relative_to(ROOT)} lacks match keys: {', '.join(absent)}")
    # dump_version decides what the withdrawal sweep keeps, so it must be a dump version, not only present.
    dump_version = fixture.get("dump_version")
    if not isinstance(dump_version, str) or not re.fullmatch(match_keys["dump_version_pattern"], dump_version):
        raise SystemExit(f"ERROR {fixture_path.relative_to(ROOT)} carries dump_version {dump_version!r}, not {match_keys['dump_version_pattern']}")
    assert digest(fixture_path) == catalog_source["match_keys"]["fixtures_sha256"][entity], f"{fixture_path}: not the recorded fixture"


# The Discogs enricher's MEMBER_OF statements, pinned at a commit (scripts/pin-discogs-memberships.py).
# This service's withdrawal and startup split rely on the rules below; a re-pin that breaks one
# fails here, so the rules here change with it (docs/graph-enrichment.md, "Memberships Discogs
# also asserts"). The integration tests run these exact statements.
discogs_dir = ROOT / "contracts/discogs-memberships/v1"
discogs_source = json.loads((discogs_dir / "source.json").read_text())
discogs = json.loads((discogs_dir / "contract.json").read_text())
assert digest(discogs_dir / "contract.json") == discogs_source["contract_sha256"]
assert discogs["contract"] == "groovemap.discogs-graph-enricher.memberships"
assert discogs["version"] == 1
assert discogs_source["producer_repository"] == "https://github.com/groovemap-music/discogs-graph-enricher"
assert re.fullmatch(r"[0-9a-f]{40}", discogs_source["producer_commit"]), "the Discogs statements must be pinned to a full commit id"
assert discogs["order"] == ["prune_members", "prune_groups", "merge_members", "merge_groups"]
assert sorted(discogs["statements"]) == sorted(discogs["order"])


def cypher_of(name: str) -> str:
    """A pinned statement with its whitespace collapsed, for the rule checks."""
    return " ".join(discogs["statements"][name]["cypher"].split())


SEPARATED = "FOREACH (e IN shared | SET e.mb_created = true REMOVE e.listed_by_group, e.listed_by_member)"
for name, own, other in (("merge_members", "listed_by_group", "listed_by_member"), ("merge_groups", "listed_by_member", "listed_by_group")):
    write = cypher_of(name)
    # Discogs writes only the edge without source: it creates that one or claims it, which removes the
    # split's mark. Each end writes only its own flag, so a record can never claim the other end's listing.
    assert "CREATE (m)-[:MEMBER_OF]->(g)" in write and f"WHERE r.source IS NULL SET r.{own} = true REMOVE r.mb_created" in write, (
        f"{name}: the Discogs write no longer creates or claims exactly the edge without source"
    )
    assert not re.search(r"MERGE \([^)]*\)-|DELETE|(?:SET|REMOVE|,) \w+\.source\b", write), (
        f"{name}: the Discogs write now merges or deletes an edge, or writes source; revisit SHARED_EDGE_TYPES"
    )
    # An edge both catalogs still share keeps its source, and so stays MusicBrainz's, in the shape this
    # service gives its own; the other end's listing moves to the Discogs edge.
    assert write.endswith(f"SET r.{other} = true) {SEPARATED}"), f"{name}: the Discogs write no longer leaves a shared edge to MusicBrainz"
    # split_shared_memberships locks in this order too.
    artists, edge = write.find("SET m._membership_lock = true, g._membership_lock = true"), write.find("SET held._membership_lock = true")
    assert 0 <= artists < edge, f"{name}: the Discogs write no longer locks both artists before the shared edge"
for name, own, other in (("prune_members", "listed_by_group", "listed_by_member"), ("prune_groups", "listed_by_member", "listed_by_group")):
    prune = cypher_of(name)
    # A prune clears only its own end's flag and goes on only when the other end's flag is not set.
    assert f"REMOVE rel._prune_lock, rel.{own} WITH rel WHERE coalesce(rel.{other}, false) = false FOREACH" in prune, (
        f"{name}: the prune no longer clears only its own end's flag and stops while the other end lists the edge"
    )
    assert "WHERE NOT t.id IN record.keep" in prune, f"{name}: the prune no longer covers only what the record stopped listing"
    assert "FOREACH (_ IN CASE WHEN rel.source = 'musicbrainz' THEN [1] ELSE [] END | SET rel.mb_created = true)" in prune, (
        f"{name}: the prune no longer hands a MusicBrainz edge back with mb_created"
    )
    assert prune.endswith("WITH rel WHERE coalesce(rel.source, '') <> 'musicbrainz' DELETE rel"), (
        f"{name}: the prune no longer deletes every edge without source 'musicbrainz' (the split's unattributed edges)"
    )
