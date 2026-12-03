#!/usr/bin/env bash
set -euo pipefail

if ! command -v dockerd >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1; then
  sudo apt-get update
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y docker.io docker-compose-v2
fi
if id ubuntu >/dev/null 2>&1 && ! id -nG ubuntu | grep -qw docker; then
  sudo usermod -aG docker ubuntu
fi

python3 -m pip install --user --disable-pip-version-check \
  duckdb==1.2.1 \
  pyyaml==6.0.2 \
  sqlglot==26.12.1 \
  pytest==8.3.5 \
  numpy==2.2.3 \
  pandas==2.2.3 \
  pyarrow==19.0.1 \
  harbor==0.27.0
