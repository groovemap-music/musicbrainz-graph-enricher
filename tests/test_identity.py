"""Publication identity and documentation regressions."""

from pathlib import Path

import brainzgraphinator
import brainzgraphinator.brainzgraphinator as service


ROOT = Path(__file__).parent.parent
PUBLIC_DOCS = (
    ROOT / "README.md",
    ROOT / "brainzgraphinator/README.md",
    ROOT / "docs/README.md",
    ROOT / "docs/consumer-cancellation.md",
    ROOT / "docs/database-resilience.md",
    ROOT / "docs/file-completion-tracking.md",
    ROOT / "docs/graph-enrichment.md",
    ROOT / "docs/musicbrainz-sync.md",
)


def test_runtime_identity_uses_repository_name() -> None:
    assert service.SERVICE_NAME == "musicbrainz-graph-enricher"
    assert "musicbrainz-graph-enricher" in (brainzgraphinator.__doc__ or "")
    assert service.get_health_data()["service"] == service.SERVICE_NAME
    assert service.SERVICE_NAME in service.STARTUP_BANNER


def test_active_documentation_does_not_use_retired_producer_name() -> None:
    for path in PUBLIC_DOCS:
        text = path.read_text()
        assert "catalog-ingestion" not in text


def test_active_documentation_names_the_musicbrainz_producer() -> None:
    readme = (ROOT / "README.md").read_text()
    event_flow = (ROOT / "docs/musicbrainz-sync.md").read_text()
    cancellation = (ROOT / "docs/consumer-cancellation.md").read_text()
    assert "Producer[musicbrainz-ingestion]" in readme
    assert "Producer[musicbrainz-ingestion]" in event_flow
    assert "participant Producer as musicbrainz-ingestion" in cancellation


def test_readme_covers_the_service_operating_contract() -> None:
    readme = (ROOT / "README.md").read_text()
    for required in (
        "## Data flow",
        "```mermaid",
        "## Processing and shutdown",
        "Transient",
        "## Configuration",
        "NEO4J_PORT",
        "Only the credential variables",
        "unexpected errors that follow the generic requeue path",
        "## Development",
        "## Contracts and compatibility",
        "brainzgraphinator",
    ):
        assert required in readme


def test_legacy_name_is_explicitly_limited_to_compatibility() -> None:
    assert service.WIRE_CONSUMER_NAME == "brainzgraphinator"
    compatibility_docs = "\n".join(
        (ROOT / path).read_text()
        for path in (
            "README.md",
            "brainzgraphinator/README.md",
            "docs/musicbrainz-sync.md",
        )
    )
    assert "wire-compatibility identifier" in compatibility_docs
    assert "not the public service identity" in compatibility_docs


def test_readme_documents_the_telemetry_service_name_the_code_sets() -> None:
    readme = (ROOT / "README.md").read_text()
    assert f"| `OTEL_SERVICE_NAME` | Overrides the `service.name` resource attribute | `{service.SERVICE_NAME}` |" in readme
    identity = readme[readme.index("## Contracts and compatibility") : readme.index("## Documentation")]
    assert "the `service.name` resource attribute" in identity
    assert f"`{service.INSTRUMENTATION_SCOPE}`" in identity
