#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
exec "${SENTINEL_PYTHON:-python3}" -m unittest tests.python.test_training tests.integration.test_training -v "$@"
