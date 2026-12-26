#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE_TAG="${TESTER_IMAGE:-restic-proxy-tester:local}"

command -v docker >/dev/null 2>&1 || { echo "ERROR: docker CLI required" >&2; exit 1; }

echo "==> Building tester image ($IMAGE_TAG) from Dockerfile --target tester"
docker build --target tester -t "$IMAGE_TAG" "$ROOT_DIR"

if [[ $# -eq 0 ]]; then
  set -- ./scripts/test_v0.sh
fi

echo "==> Running in container: $*"
exec docker run --rm \
  -e SKIP_CARGO_CHECKS="${SKIP_CARGO_CHECKS:-0}" \
  -e CARGO_TARGET_DIR=/target \
  -v "$ROOT_DIR:/app:ro" \
  -v restic-proxy-cargo-registry:/usr/local/cargo/registry \
  -v restic-proxy-cargo-git:/usr/local/cargo/git \
  -v restic-proxy-target:/target \
  "$IMAGE_TAG" "$@"
