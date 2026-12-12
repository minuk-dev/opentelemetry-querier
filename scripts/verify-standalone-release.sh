#!/usr/bin/env bash
# Verify a published version from an external consumer, without workspace replacements.
set -euo pipefail

version=${1:?Usage: verify-standalone-release.sh vX.Y.Z}
repo=$(cd "$(dirname "$0")/.." && pwd -P)
consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' EXIT
consumer=$(cd "$consumer" && pwd -P)
export GOWORK=off

cp "$repo/examples/standalone/config.yaml" "$consumer/"
pins="$repo/scripts/release_pins.py"
python3 "$pins" prepare "$version" "$repo/examples/standalone/builder.yaml" > "$consumer/builder.yaml"
cd "$consumer"
GOBIN="$consumer/bin" go install "github.com/minuk-dev/opentelemetry-querier/cmd/builder@$version"
./bin/builder --build --config builder.yaml
(cd dist && go list -m -f '{{.Path}} {{.Version}} {{if .Replace}}replaced{{end}}' all) |
  python3 "$pins" verify "$version" builder.yaml
python3 "$repo/scripts/smoke-standalone.py"
