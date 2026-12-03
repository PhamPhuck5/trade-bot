#!/usr/bin/env bash
set -euo pipefail

release_dir=${1:?Pass the extracted release directory}
data_dir=/srv/trade-bot-data
env_file=/srv/trade-bot/historian.env

if ! mountpoint -q "$data_dir"; then
  echo "Mount the data disk at $data_dir before deploying." >&2
  exit 1
fi
if ! sudo -n test -r "$env_file"; then
  echo "Create $env_file and give the deployment identity sudo access." >&2
  exit 1
fi

sudo -n mkdir -p "$data_dir/db" \
  "$data_dir/historian/archive-tmp" "$data_dir/historian/exports"
cd "$release_dir/historian"

compose() {
  sudo -n docker compose -p historian-training --env-file "$env_file" \
    -f compose.yaml -f compose.training.yaml -f compose.gce.yaml --profile app "$@"
}

compose config --quiet
compose build historian
compose run --rm --no-deps --user 0 --entrypoint chown historian \
  historian:historian /data/archive-tmp /data/exports
compose up -d --wait --wait-timeout 240 timescaledb historian
compose ps
