"""Verify promoted contracts, generated binding, and immutable dependency pins."""

import json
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
assert consumer_runtime["application_runtime"]["tested_version"] == compatibility["application_runtime"]["tested_version"]
assert runtime_source["rev"] == consumer_runtime["application_runtime"]["tested_commit"]
assert integration["contract"] == "groovemap.musicbrainz-graph-enricher.integration-testing"
assert integration["version"] == 1
assert integration["database"]["engine"] == "neo4j"
assert "@sha256:" in integration["database"]["image"]
assert integration["network"] == {"bind": "127.0.0.1", "bolt_port": "ephemeral"}
assert integration["command"] == "just test-integration"
assert integration["database"]["image"] in (ROOT / "scripts/test-integration.sh").read_text()
