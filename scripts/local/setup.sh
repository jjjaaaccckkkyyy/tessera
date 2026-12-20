#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
git -C "${SCRIPT_DIR}/../.." config core.hooksPath .githooks
"${SCRIPT_DIR}/setup-localstack.sh"
"${SCRIPT_DIR}/setup-auth-config.sh"
