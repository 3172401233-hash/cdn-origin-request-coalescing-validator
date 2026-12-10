#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q cdn_coalescing_validator tests run_validator.py
python3 -m unittest discover -s tests -v
python3 run_validator.py --quick --fail-on-failure
