#!/usr/bin/env bash
set -euo pipefail

: "${GCP_PROJECT_ID:?Set GCP_PROJECT_ID in GitLab CI/CD Variables}"
: "${GCE_ZONE:?Set GCE_ZONE in GitLab CI/CD Variables}"
: "${GCE_INSTANCE:?Set GCE_INSTANCE in GitLab CI/CD Variables}"
: "${GCP_WIF_PROVIDER:?Set GCP_WIF_PROVIDER in GitLab CI/CD Variables}"
: "${GCP_DEPLOY_SERVICE_ACCOUNT:?Set GCP_DEPLOY_SERVICE_ACCOUNT in GitLab CI/CD Variables}"
: "${GCE_SSH_HOST_PUBLIC_KEY:?Set GCE_SSH_HOST_PUBLIC_KEY in GitLab CI/CD Variables}"

umask 077
work_dir=$(mktemp -d)
trap 'rm -rf -- "$work_dir"' EXIT
export CLOUDSDK_CONFIG="$work_dir/gcloud"

printf '%s' "$GCP_ID_TOKEN" > "$work_dir/gitlab.jwt"
gcloud iam workload-identity-pools create-cred-config "$GCP_WIF_PROVIDER" \
  --service-account="$GCP_DEPLOY_SERVICE_ACCOUNT" \
  --credential-source-file="$work_dir/gitlab.jwt" \
  --output-file="$work_dir/credentials.json"
gcloud auth login --cred-file="$work_dir/credentials.json" --quiet

# This dedicated file pins the VM's key even when gcloud uses its own host alias.
printf '* %s\n' "$GCE_SSH_HOST_PUBLIC_KEY" > "$work_dir/known_hosts"
tar -czf "$work_dir/release.tar.gz" historian .gitlab/deploy-on-vm.sh

gcloud compute ssh "$GCE_INSTANCE" \
  --project="$GCP_PROJECT_ID" --zone="$GCE_ZONE" --tunnel-through-iap \
  --ssh-key-file="$work_dir/ssh_key" --ssh-key-expire-after=10m \
  --strict-host-key-checking=yes \
  --ssh-flag="-oGlobalKnownHostsFile=$work_dir/known_hosts" \
  --ssh-flag=-oHostKeyAlgorithms=ssh-ed25519 --ssh-flag=-T --quiet \
  --command='set -eu
    mkdir -p "$HOME/historian-releases"
    release=$(mktemp -d "$HOME/historian-releases/release.XXXXXXXX")
    tar -xzf - -C "$release"
    bash "$release/.gitlab/deploy-on-vm.sh" "$release"' \
  < "$work_dir/release.tar.gz"
