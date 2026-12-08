#!/usr/bin/env bash

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." || exit

./scripts/run_robustness_test.sh -d skitters -t 900 -q "3 4" \
  -o robustness-test/results-skitters-q3-q4.tsv.temp
