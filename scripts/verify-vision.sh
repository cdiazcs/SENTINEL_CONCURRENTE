#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
exec "${SENTINEL_PYTHON:-python3}" -m unittest tests.python.test_vision tests.python.test_vision_storage tests.integration.test_vision -v "$@"
