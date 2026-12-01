#!/usr/bin/env bash
set -euo pipefail

# The build runs against a throwaway Docker config so the operator's credential store (auths,
# credHelpers, credsStore) never reaches it. Docker only searches <config>/cli-plugins for CLI
# plugins, so the throwaway config also names the operator's plugin directory in cliPluginsExtraDirs.
# Without that, buildx is "unknown command", and docker quietly falls back to the legacy builder,
# which cannot cross-build (DOCKER_DEFAULT_PLATFORM=linux/amd64 on an arm64 Mac).
operator_config="${DOCKER_CONFIG:-${HOME}/.docker}"
docker_config="$(mktemp -d)"
trap 'rm -rf "${docker_config}"' EXIT

python3 - "${docker_config}/config.json" "${operator_config}/cli-plugins" <<'PY'
import json
import sys

config_path, plugin_dir = sys.argv[1], sys.argv[2]
with open(config_path, "w", encoding="utf-8") as handle:
    json.dump({"cliPluginsExtraDirs": [plugin_dir]}, handle)
PY

# Fail here, loudly, if buildx is not discoverable: never fall back to the legacy builder.
docker --config "${docker_config}" buildx version >/dev/null

active_context="$(docker context ls --format '{{if .Current}}{{.Name}}{{end}}' | sed -n '1p')"
docker_host="$(docker context inspect "${active_context}" --format '{{.Endpoints.docker.Host}}')"

# Call buildx explicitly: it builds with BuildKit, and --load puts the image in the local daemon.
DOCKER_HOST="${docker_host}" docker --config "${docker_config}" buildx build --load --tag musicbrainz-graph-enricher:local .
