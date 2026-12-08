#!/usr/bin/env bash

set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd -- "$script_dir/../.." && pwd)
cd "$repo_root"

# These result files have already been generated. Uncomment to regenerate them.
# for dataset in skitters topcats uspatent; do
#   ./benchmarks/robustness/run.sh \
#     -d "$dataset" \
#     -t 900 \
#     -o "robustness-test/results-${dataset}-15min.tsv"
# done

datasets=(epinions livejournal berkstan google amazon)

./benchmarks/robustness/run.sh \
  -b \
  -d "${datasets[*]}" \
  -t 900

for dataset in "${datasets[@]}"; do
  ./benchmarks/robustness/run.sh \
    -d "$dataset" \
    -t 900 \
    -o "robustness-test/results-${dataset}-15min.tsv"
done
