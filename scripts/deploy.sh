#!/usr/bin/env bash
# Build locally and ship only the Linux binary, installer and systemd unit.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077

source ./scripts/credentials.sh
host=${DEPLOY_HOST:-${PULSE_DEPLOY_HOST:-}}
if [[ -z $host && -f secrets/local.enc.yaml ]]; then
    host=$(sops decrypt --extract '["PULSE_DEPLOY_HOST"]' secrets/local.enc.yaml)
fi
if [[ ! $host =~ ^[a-z0-9][a-z0-9-]*\.exe\.xyz$ ]]; then
    echo 'Run make deploy DEPLOY_HOST=your-vm.exe.xyz or export PULSE_DEPLOY_HOST' >&2
    exit 1
fi

ssh_opts=(-o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=10 -o ConnectionAttempts=3)
echo "Checking $host"
machine=$(ssh "${ssh_opts[@]}" "$host" 'sudo -n true && uname -sm')
case "$machine" in
    "Linux x86_64") arch=amd64 ;;
    "Linux aarch64") arch=arm64 ;;
    *) echo "Unsupported deployment host: $machine" >&2; exit 1 ;;
esac

feed_key=$(pulse_feed_key)
unset PULSE_TD_API_KEY
# The feed key travels on one line over SSH and becomes an unquoted systemd value.
if [[ ! $feed_key =~ ^[A-Za-z0-9_./+=:~-]+$ ]]; then
    echo 'Invalid Twelve Data key' >&2
    exit 1
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
version=$(date -u +%Y%m%dT%H%M%SZ)
echo "Building Pulse $version for linux/$arch"
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" "${GO:-go}" build -mod=vendor -buildvcs=false \
    -trimpath -ldflags="-s -w -X main.version=$version" -o "$work/pulse" ./cmd/pulse

echo "Uploading to $host"
stage=$(ssh "${ssh_opts[@]}" "$host" 'mktemp -d /tmp/pulse.XXXXXXXXXX')
[[ $stage =~ ^/tmp/pulse\.[a-zA-Z0-9]+$ ]] || exit 1
if ! scp -qC "${ssh_opts[@]}" "$work/pulse" deploy/pulse.service deploy/install.sh "$host:$stage/"; then
    ssh "${ssh_opts[@]}" "$host" "rm -rf $stage" || true
    exit 1
fi
printf '%s\n' "$feed_key" | ssh -T "${ssh_opts[@]}" "$host" \
    "trap 'rm -rf $stage' EXIT; cd $stage && sudo -n /bin/sh ./install.sh"
echo "Pulse $version is ready on https://$host/ (sharing settings unchanged)"
