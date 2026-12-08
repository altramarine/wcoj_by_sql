#!/usr/bin/env bash

# Compatibility entry point for the robustness benchmark.
exec "$(dirname -- "${BASH_SOURCE[0]}")/../benchmarks/robustness/run_berkstan_5cycle.sh" "$@"
