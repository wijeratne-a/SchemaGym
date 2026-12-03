#!/usr/bin/env bash
set -euo pipefail

ready() { sudo docker info >/dev/null 2>&1; }

if ready; then
  exit 0
fi

for _ in $(seq 1 60); do
  if ready; then
    exit 0
  fi
  if ! pgrep -x dockerd >/dev/null 2>&1; then
    sudo rm -f /var/run/docker.pid /var/run/docker.sock
    sudo dockerd >/tmp/dockerd.log 2>&1 &
  fi
  sleep 1
done

echo "dockerd did not become ready" >&2
exit 1
