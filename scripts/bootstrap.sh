#!/usr/bin/env bash
# Thin wrapper delegating to the canonical packaged bootstrapper at fulcrum/bootstrap.sh.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "${SCRIPT_DIR}/../fulcrum/bootstrap.sh" "$@"
