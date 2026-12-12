# Source from the repository root. Explicit credentials always win.
export SOPS_AGE_KEY_FILE="${SOPS_AGE_KEY_FILE:-$HOME/.config/sops/age/pulse.txt}"

pulse_credentials() {
    if [ -z "${PULSE_API_TOKEN:-}" ]; then
        if [ -f secrets/local.enc.yaml ]; then
            PULSE_API_TOKEN=$(sops decrypt --extract '["PULSE_API_TOKEN"]' secrets/local.enc.yaml) || return 1
        else
            PULSE_API_TOKEN=$(openssl rand -hex 24) || return 1
            echo 'Using a temporary operator token. Set PULSE_API_TOKEN to reuse a token across runs.' >&2
        fi
    fi
    export PULSE_API_TOKEN

    if [ "${1:-${PULSE_FEED:-}}" = twelve ]; then
        PULSE_TD_API_KEY=$(pulse_feed_key) || return 1
        export PULSE_TD_API_KEY
    fi
}

pulse_feed_key() {
    if [ -n "${PULSE_TD_API_KEY:-}" ]; then
        printf '%s\n' "$PULSE_TD_API_KEY"
    else
        sops decrypt --extract '["PULSE_TD_API_KEY"]' secrets/feed.enc.yaml
    fi
}
