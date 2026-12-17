#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
exec "${SENTINEL_PYTHON:-python3}" -m ai.training.coordinator "$@"
