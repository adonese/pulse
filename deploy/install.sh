#!/bin/sh
# Run by scripts/deploy.sh as root in a private staging directory on the VM.
set -eu
umask 077
exec 9>/run/pulse-deploy.lock
flock -n 9 || { echo 'Another Pulse deployment is running' >&2; exit 1; }
IFS= read -r feed_key
test -n "$feed_key"

if ! id pulse >/dev/null 2>&1; then
    useradd --system --user-group --home-dir /var/lib/pulse --no-create-home --shell /usr/sbin/nologin pulse
fi
install -d -m 0755 /opt/pulse
mkdir -p /etc/pulse
config=/etc/pulse/pulse.env
unit=/etc/systemd/system/pulse.service
binary=/opt/pulse/pulse

# Preserve the operator token and database path when updating the feed key.
tmp=$(mktemp /etc/pulse/.pulse.env.XXXXXXXXXX)
trap 'rm -f "$tmp" "$binary.new"' EXIT
if [ -f "$config" ]; then
    sed '/^PULSE_TD_API_KEY=/d' "$config" > "$tmp"
else
    token=$(openssl rand -hex 24)
    cat > "$tmp" <<CONFIG
PULSE_API_TOKEN=$token
PULSE_FEED=twelve
PULSE_ADDR=127.0.0.1:8000
PULSE_DATA=/var/lib/pulse/pulse.db
PULSE_MAX_INSTRUMENTS=4096
CONFIG
fi
printf 'PULSE_TD_API_KEY=%s\n' "$feed_key" >> "$tmp"

install -m 0755 pulse "$binary.new"
install -m 0644 pulse.service "$unit"
mv -f "$tmp" "$config"
mv -f "$binary.new" "$binary"
systemctl daemon-reload
systemctl enable pulse.service
echo 'Restarting pulse.service and waiting for the live feed'
systemctl restart pulse.service
for attempt in $(seq 1 30); do
    if systemctl is-active --quiet pulse.service && curl -fs --max-time 2 http://127.0.0.1:8000/readyz >/dev/null; then
        exit 0
    fi
    sleep 1
done
echo 'Readiness failed. Check sudo journalctl -u pulse.service -n 50 on the VM.' >&2
exit 1
