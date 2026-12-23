#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT_DIR"

cargo fmt --check
cargo check --workspace --all-targets
cargo clippy --workspace --all-targets --features tessera/it-sqs -- -D warnings
exec "$ROOT_DIR/scripts/local/test-it.sh" "$@"
