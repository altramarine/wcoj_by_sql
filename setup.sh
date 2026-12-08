#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

DATA_DEVICE="${DATA_DEVICE:-/dev/nvme0n1}"

if ! mountpoint -q /data; then
  sudo mkdir -p /data
  if findmnt --fstab --mountpoint /data >/dev/null; then
    sudo mount /data
  else
    if [[ ! -b "$DATA_DEVICE" ]]; then
      printf 'Cannot mount /data: block device %s is unavailable. Set DATA_DEVICE or configure /data in /etc/fstab.\n' "$DATA_DEVICE" >&2
      exit 1
    fi
    if ! sudo blkid --probe --match-tag TYPE --match-tag USAGE --output export "$DATA_DEVICE" | grep -Fx 'USAGE=filesystem' >/dev/null; then
      printf 'Cannot mount /data: no mountable filesystem detected on %s. Select the existing filesystem device or initialize a confirmed new disk separately.\n' "$DATA_DEVICE" >&2
      exit 1
    fi
    sudo mount "$DATA_DEVICE" /data
  fi
fi

if ! mountpoint -q /data; then
  echo 'Cannot continue: /data is not mounted.' >&2
  exit 1
fi
sudo chmod 777 /data

bash "$REPO_DIR/scripts/load_datasets.sh"

curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

curl -LsSf https://astral.sh/uv/install.sh | sh
source $HOME/.local/bin/env

cd "$REPO_DIR"
uv python install 3.12
uv sync


wget -qO - 'https://proget.makedeb.org/debian-feeds/prebuilt-mpr.pub' | gpg --dearmor | sudo tee /usr/share/keyrings/prebuilt-mpr-archive-keyring.gpg 1> /dev/null
echo "deb [arch=all,$(dpkg --print-architecture) signed-by=/usr/share/keyrings/prebuilt-mpr-archive-keyring.gpg] https://proget.makedeb.org prebuilt-mpr $(lsb_release -cs)" | sudo tee /etc/apt/sources.list.d/prebuilt-mpr.list


sudo apt update
sudo apt install tree default-jre liblog4j2-java cmake numactl tmux

cargo install just

curl -fsSL https://chatgpt.com/codex/install.sh | sh
