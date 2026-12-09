#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

data_devices=()
mapfile -t data_devices < <(
  lsblk --bytes --pairs --paths --output PATH,TYPE,SIZE,TRAN,PKNAME,RO |
    awk -F'"' '
      $4 == "disk" && $6 + 0 > 800000000000 && $8 == "nvme" && $12 == "0" {
        drives[$2] = 1
        print $2
      }
      $4 == "part" && $12 == "0" { parents[$2] = $10 }
      END {
        for (partition in parents)
          if (parents[partition] in drives)
            print partition
      }
    '
)

is_data_nvme() {
  local device
  for device in "${data_devices[@]}"; do
    if [[ "$device" == "$1" ]]; then
      return 0
    fi
  done
  return 1
}

if [[ -L /data ]]; then
  printf 'Expected /data to be a mount directory.\n' >&2
  exit 1
fi
if ! mountpoint -q /data; then
  if [[ -d /data ]]; then
    data_contents=$(sudo find /data -mindepth 1 -maxdepth 1 -print -quit)
    if [[ -n "$data_contents" ]]; then
      printf 'Move existing files out of the unmounted /data directory before mounting a device.\n' >&2
      exit 1
    fi
  fi

  if data_source=$(findmnt --fstab --evaluate --noheadings --raw --mountpoint /data --output SOURCE); then
    if ! is_data_nvme "$data_source"; then
      printf 'The /data fstab entry must name a filesystem on a writable NVMe disk larger than 800 GB.\n' >&2
      exit 1
    fi
    mount_args=(/data)
  else
    filesystems=()
    for device in "${data_devices[@]}"; do
      if findmnt --noheadings --source "$device" >/dev/null ||
         findmnt --fstab --evaluate --noheadings --source "$device" >/dev/null; then
        continue
      fi
      if [[ "$(sudo blkid --probe --match-tag USAGE --output value -- "$device" || true)" == filesystem ]]; then
        filesystems+=("$device")
      fi
    done
    if (( ${#filesystems[@]} != 1 )); then
      printf 'Expected one available filesystem on an NVMe disk larger than 800 GB, found %s. Configure /data in /etc/fstab if needed.\n' "${#filesystems[@]}" >&2
      exit 1
    fi
    mount_args=("${filesystems[0]}" /data)
  fi
  if [[ ! -d /data ]]; then
    sudo install -d -m 0755 -- /data
  fi
  sudo mount -- "${mount_args[@]}"
fi
data_source=$(findmnt --nofsroot --noheadings --raw --mountpoint /data --output SOURCE)
if ! is_data_nvme "$data_source"; then
  printf '/data is mounted from %s. Use a filesystem on a writable NVMe disk larger than 800 GB.\n' "$data_source" >&2
  exit 1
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
