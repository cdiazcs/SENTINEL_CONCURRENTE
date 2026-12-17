#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
exec "${SENTINEL_PYTHON:-python3}" -m unittest tests.python.test_hashgraph tests.python.test_hashgraph_legacy tests.integration.test_hashgraph -v "$@"
