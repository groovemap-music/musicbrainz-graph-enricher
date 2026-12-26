"""Import and promoted catalog-contract smoke tests."""

import ast
import re
from pathlib import Path

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator._projections import MB_RELATIONSHIP_MAP
from brainzgraphinator.catalog_contract import AMQP_EXCHANGE_TYPE, ENTITY_TYPES, EXCHANGE_PREFIX
from brainzgraphinator.queue_names import (
    dead_letter_exchange_name,
    dead_letter_queue_name,
    exchange_name,
    queue_name,
)


ROOT = Path(__file__).parent.parent
PACKAGE = ROOT / "brainzgraphinator"
# Callables that read one environment variable named by their first argument.
_ENV_READERS = {"getenv", "get_secret"}


def _is_environ(node: ast.expr) -> bool:
    return (isinstance(node, ast.Name) and node.id == "environ") or (isinstance(node, ast.Attribute) and node.attr == "environ")


def _env_reads() -> tuple[dict[str, str | None], list[str]]:
    """Every environment variable the package reads, with its literal default (None when it has none).

    The second value lists reads whose name is not a string literal: those cannot be checked
    against the documentation, so the contract test rejects them.
    """
    reads: dict[str, str | None] = {}
    unchecked: list[str] = []
    for source in sorted(PACKAGE.rglob("*.py")):
        for node in ast.walk(ast.parse(source.read_text(), str(source))):
            if isinstance(node, ast.Subscript) and _is_environ(node.value):
                key = node.slice
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "Setting" and node.args:
                # A definition in brainzgraphinator.config: the one place the name, default and meaning live.
                key = node.args[0]
                if isinstance(key, ast.Constant) and isinstance(key.value, str):
                    # Defaults are only documented in README rows for the validated numeric settings (those with a kind).
                    numeric_default = node.args[2] if len(node.args) > 4 else None
                    reads[key.value] = str(numeric_default.value) if isinstance(numeric_default, ast.Constant) else None
                    continue
                unchecked.append(f"{source.relative_to(ROOT)}:{node.lineno}")
                continue
            elif isinstance(node, ast.Call) and (
                (isinstance(node.func, ast.Name) and node.func.id in _ENV_READERS)
                or (isinstance(node.func, ast.Attribute) and node.func.attr in _ENV_READERS)
                or (isinstance(node.func, ast.Attribute) and node.func.attr == "get" and _is_environ(node.func.value))
            ):
                if not node.args:
                    continue
                key = node.args[0]
                if isinstance(key, ast.Attribute) and key.attr == "name":
                    continue  # Driven by a Setting definition, which is scanned itself.
            else:
                continue
            if not (isinstance(key, ast.Constant) and isinstance(key.value, str)):
                unchecked.append(f"{source.relative_to(ROOT)}:{node.lineno}")
                continue
            default = None
            if isinstance(node, ast.Call) and len(node.args) > 1 and isinstance(node.args[1], ast.Constant):
                default = str(node.args[1].value)
            reads[key.value] = default
    return reads, unchecked


def test_service_import_exposes_entry_point() -> None:
    assert callable(service.main)


def test_public_service_identity_matches_repository() -> None:
    assert service.SERVICE_NAME == "musicbrainz-graph-enricher"
    assert service.SERVICE_NAME in service.STARTUP_BANNER


def test_legacy_consumer_identity_remains_a_wire_compatibility_boundary() -> None:
    assert service.WIRE_CONSUMER_NAME == "brainzgraphinator"


def test_catalog_contract_matches_musicbrainz_stream() -> None:
    assert EXCHANGE_PREFIX == "groovemap-musicbrainz"
    assert AMQP_EXCHANGE_TYPE == "fanout"
    assert ENTITY_TYPES == ["artists", "labels", "release-groups", "releases"]


def test_documentation_matches_the_source_specific_runtime_contract() -> None:
    readme = (ROOT / "README.md").read_text()
    event_flow = (ROOT / "docs/musicbrainz-sync.md").read_text()
    enrichment = (ROOT / "docs/graph-enrichment.md").read_text()

    for entity in ENTITY_TYPES:
        assert exchange_name(entity) in event_flow
        assert queue_name(service.WIRE_CONSUMER_NAME, entity) in event_flow
        assert dead_letter_exchange_name(service.WIRE_CONSUMER_NAME, entity) in event_flow
        assert dead_letter_queue_name(service.WIRE_CONSUMER_NAME, entity) in event_flow
    for relation, edge in MB_RELATIONSHIP_MAP.items():
        assert relation in enrichment
        assert f"`{edge}`" in enrichment
    for variable in (
        "NEO4J_HOST",
        "NEO4J_PORT",
        "NEO4J_USERNAME",
        "NEO4J_PASSWORD",
        "RABBITMQ_HOST",
        "RABBITMQ_PORT",
        "RABBITMQ_USERNAME",
        "RABBITMQ_PASSWORD",
        "MUSICBRAINZ_EXCHANGE_PREFIX",
        "CONSUMER_CANCEL_DELAY",
        "QUEUE_CHECK_INTERVAL",
        "STUCK_CHECK_INTERVAL",
        "STARTUP_IDLE_TIMEOUT",
        "IDLE_LOG_INTERVAL",
        "STARTUP_DELAY",
    ):
        assert f"`{variable}`" in readme
    for metric in (
        service.PIPELINE_MESSAGES,
        service.PIPELINE_MESSAGE_DURATION,
        service.PIPELINE_BATCH_SIZE,
        service.PIPELINE_BATCH_FLUSH_DURATION,
        service.PIPELINE_CONSUMERS_ACTIVE,
    ):
        assert f"`{metric}`" in readme
    for recipe in ("just check", "just audit", "just image", "just release-dry-run"):
        assert recipe in readme


def test_environment_scan_finds_the_package_reads() -> None:
    reads, _ = _env_reads()
    assert {
        "NEO4J_HOST",
        "NEO4J_USERNAME",
        "HEALTH_PORT",
        "MUSICBRAINZ_EXCHANGE_PREFIX",
        "STARTUP_DELAY",
        "NEO4J_BATCH_MODE",
        "NEO4J_BATCH_LINGER",
        "MB_REPLAY_GATE",
    } <= reads.keys()
    assert reads["NEO4J_BATCH_SIZE"] == "100"


def test_every_environment_variable_the_package_reads_is_documented_with_its_default() -> None:
    readme = (ROOT / "README.md").read_text()
    reads, unchecked = _env_reads()

    assert unchecked == [], "environment reads must name their variable with a string literal"
    for variable, default in sorted(reads.items()):
        assert f"`{variable}`" in readme, f"{variable} is read but not documented in README.md"
        if default is not None:
            row = f"| `{variable}` | `{default}` |"
            assert row in readme, f"README.md needs a configuration row starting {row!r}"


def test_retired_batch_flush_interval_is_neither_read_nor_documented() -> None:
    reads, _ = _env_reads()
    docs = [ROOT / "README.md", *(ROOT / "docs").glob("*.md")]

    assert "NEO4J_BATCH_FLUSH_INTERVAL" not in reads
    assert not hasattr(service, "BATCH_FLUSH_INTERVAL")
    assert [path.name for path in docs if "NEO4J_BATCH_FLUSH_INTERVAL" in path.read_text()] == []


def test_event_flow_documents_the_cross_message_write_batching() -> None:
    event_flow = (ROOT / "docs/musicbrainz-sync.md").read_text()

    for variable in ("NEO4J_BATCH_MODE", "NEO4J_BATCH_SIZE", "NEO4J_BATCH_LINGER", "NEO4J_SERIALIZE_FLUSHES"):
        assert f"`{variable}" in event_flow, f"docs/musicbrainz-sync.md does not mention {variable}"
    # The pre-v0.5.0 write model: one transaction per delivery, batching knobs as no-ops.
    readme = (ROOT / "README.md").read_text()
    for stale in (
        "does not aggregate records into a shared transaction",
        "per-delivery transaction model",
        "do not enable batching",
        "Each delivery writes exactly one record",
    ):
        assert stale not in event_flow
        assert stale not in readme


def test_public_docs_exclude_private_planning_material() -> None:
    assert not (ROOT / "docs" / "extraction.md").exists()
    assert not any(item.is_file() for item in (ROOT / "docs" / "superpowers").rglob("*"))
    assert not any(item.is_file() for item in (ROOT / "docs" / "specs").rglob("*"))
    docs = "\n".join(path.read_text() for path in [ROOT / "README.md", *(ROOT / "docs").glob("*.md")])
    assert "Python 3.14" in docs


def test_release_and_history_docs_keep_remote_mutations_separately_approved() -> None:
    release = (ROOT / "docs" / "release-compliance.md").read_text()
    history = (ROOT / "docs" / "history-rewrite-gate.md").read_text()
    assert "Dependabot-authored pull requests run the same required" in release
    assert "explicit operator" in release
    assert "approval. Visibility, tags" in release
    assert "Explicit operator approval" in history
    assert "visibility, tags, releases, packages, and container publication" in history
    assert "daf82a149aaa382b3cebbd4b43d3c82e53d4128e" in history


def test_documented_health_counters_equal_enrichment_stats() -> None:
    """The "Health counters" section names exactly the counters the health response exposes."""
    text = (ROOT / "docs/graph-enrichment.md").read_text()
    section = text.split("## Health counters", 1)[1].split("\n## ", 1)[0]
    listing = section.split("The service merges", 1)[0]
    documented = set(re.findall(r"`([a-z_]+)`", listing))
    assert documented == set(service.enrichment_stats)
