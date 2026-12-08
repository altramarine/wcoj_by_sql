#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

if [[ ! -d /data ]]; then
  sudo install -d -m 0755 -- /data
fi
if ! mountpoint -q /data && findmnt --fstab --mountpoint /data >/dev/null; then
  sudo mount /data
fi
export DATASET_DIR="${DATASET_DIR:-/data/wcoj_by_sql/datasets}"
if [[ ! -d "$DATASET_DIR" ]] && ! mkdir -p -- "$DATASET_DIR" 2>/dev/null; then
  sudo install -d -m 0755 -o "$(id -u)" -g "$(id -g)" -- "$DATASET_DIR"
fi
if [[ ! -w "$DATASET_DIR" || ! -x "$DATASET_DIR" ]]; then
  printf 'Write and search access required in %s\n' "$DATASET_DIR" >&2
  exit 1
fi

sudo apt-get update
sudo apt-get install -y build-essential ca-certificates cmake curl default-jre \
  gzip liblog4j2-java numactl pkg-config tar tmux tree util-linux wget
export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$HOME/.local/bin:$PATH"
if ! command -v rustup >/dev/null; then
  curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs |
    sh -s -- -y --default-toolchain stable --profile minimal
fi
if ! command -v just >/dev/null; then
  rustup toolchain install stable --profile minimal
  cargo +stable install --locked just
fi
if ! command -v uv >/dev/null; then
  curl -fsSL https://astral.sh/uv/install.sh | env UV_NO_MODIFY_PATH=1 sh
fi
uv python install 3.12
uv sync --locked --python 3.12
uv run --no-sync python -c 'import duckdb; assert duckdb.sql("SELECT 1").fetchone() == (1,)'

(
  flock -x 9
  bash scripts/load_datasets.sh --local-only
  ./download.sh skitters topcats gplus uspatent
  ./download.sh epinions google amazon
) 9<"$DATASET_DIR"
