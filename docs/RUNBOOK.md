# Operations

## Deployment

Run a single Pulse process per database on persistent local storage. The operator token protects `/v1/` and `/metrics`. The challenge routes under `/users/` allow anyone with a user ID to read and change that user’s rules. Use a dedicated instance for public evaluation. Keep private data off it.

### exe.dev

For a new deployment, create a dedicated Linux VM with systemd and passwordless sudo. Replace `your-vm` with its name. Connect once to verify the SSH host key.

```sh
ssh exe.dev new --name=your-vm
ssh your-vm.exe.xyz uname -sm
make deploy DEPLOY_HOST=your-vm.exe.xyz
```

The deploy script checks `DEPLOY_HOST`, then `PULSE_DEPLOY_HOST`, then the host saved in [local SOPS credentials](#credentials). Once a host is saved, run `make deploy`. The feed key comes from an exported `PULSE_TD_API_KEY` or SOPS.

The [deploy script](../scripts/deploy.sh) builds a Linux binary locally for amd64 or arm64. It uploads the binary, [installer](../deploy/install.sh) and systemd unit. The feed key travels over SSH on standard input. On first install, the VM generates a dedicated operator token and stores the settings in the root-only `/etc/pulse/pulse.env`. The service uses the live feed, port 8000, a 4,096-stream limit and `/var/lib/pulse/pulse.db`. Later deployments preserve the database and operator token.

Deployments check readiness inside the VM and preserve the current [HTTPS sharing settings](https://exe.dev/docs/proxy). For the judges, enable public access once and check the endpoint from outside the VM.

```sh
ssh exe.dev share port your-vm 8000
ssh exe.dev share set-public your-vm
curl -fsS https://your-vm.exe.xyz/readyz
curl -fsS https://your-vm.exe.xyz/users/check/rules
```

Use `ssh exe.dev share set-private your-vm` to end public access. To inspect a failed deployment, run `ssh your-vm.exe.xyz sudo journalctl -u pulse.service -n 50 --no-pager`.

### Docker Compose

Run `make docker` to load credentials and start Pulse in the background. To use Compose directly, load the [operator token](#credentials) in your shell first.

```sh
. ./scripts/credentials.sh
pulse_credentials && docker compose up --build -d
docker compose logs -f pulse
```

Compose forwards the listed variables from your shell. If you already exported the credentials, run `docker compose up --build -d` directly. The [image](../Dockerfile) sets the container address and database path. Compose binds the host port to `127.0.0.1:8080` and stores `/data/pulse.db` in the `pulse-data` volume. The container runs as UID 65532 with a read-only root filesystem, two CPUs and 1 GiB of memory. For remote access, terminate HTTPS at a reverse proxy. The [Caddy example](../deploy/Caddyfile) expects a `DOMAIN` environment variable and flushes streaming responses.

For a live instance with its own volume, stop any service using the host port and run

```sh
PULSE_FEED=twelve COMPOSE_PROJECT_NAME=pulse-live make docker
```

Use the same command when recreating the live container. Docker administrators can read container environment variables. Use `docker compose config -q` for validation and avoid sharing environment dumps or decrypted files.

### Manual systemd installation

For systemd, run `make build`, install `bin/pulse` at `/opt/pulse/pulse` and create the `pulse` user and group. Copy settings to `/etc/pulse/pulse.env` with restricted permissions and set `PULSE_DATA=/var/lib/pulse/pulse.db`. Install the [service unit](../deploy/pulse.service), reload systemd and start `pulse.service`.

## Credentials

Make uses exported credentials first. For a session with a known operator token and no SOPS dependency, run

```sh
export PULSE_API_TOKEN="$(openssl rand -hex 24)"
make run
```

Otherwise, the [credential helper](../scripts/credentials.sh) reads `PULSE_API_TOKEN` from the optional, Git-ignored `secrets/local.enc.yaml`. If that file is absent, the helper generates a random token for the process. A failed decryption stops startup. To reuse the same token in a shell for API calls, run `. ./scripts/credentials.sh && pulse_credentials` before starting Pulse in that shell.

For SOPS, create a local `.sops.yaml` in the repository root with your own public age recipient. Git ignores that file and the entire `secrets/` directory. Keep the matching private identity outside the repository, with mode 0600 and a secure backup. The default local location is `~/.config/sops/age/pulse.txt`. Use an editor configured to avoid plaintext backups.

```yaml
creation_rules:
  - path_regex: '^secrets/.*[.]enc[.]yaml$'
    age: 'REPLACE_WITH_YOUR_PUBLIC_AGE_RECIPIENT'
```

```sh
export SOPS_AGE_KEY_FILE="$HOME/.config/sops/age/pulse.txt"
mkdir -p secrets
sops edit secrets/local.enc.yaml
```

Store `PULSE_API_TOKEN` as a random string and `PULSE_DEPLOY_HOST` as the dedicated VM hostname in the local file. Only deployment reads the hostname. Use `sops edit secrets/feed.enc.yaml` to set `PULSE_TD_API_KEY`. The helper loads that key for live mode and deployment.

## Configuration

The binary reads the process environment once at startup. [Go configuration](../internal/config/config.go) and [engine options](../internal/engine/engine.go) define the defaults. Export only the settings you want to override. For example, run `PULSE_MAX_INSTRUMENTS=4096 make run` for a larger local database.

| Setting | Meaning |
|---|---|
| `PULSE_ADDR` | Listen address, normally `127.0.0.1:8080` locally. |
| `PULSE_DATA` | Database file, normally `./data/pulse.db`. `make live` defaults to `./data/live.db`. |
| `PULSE_API_TOKEN` | Operator bearer token, at least 24 bytes. |
| `PULSE_TD_API_KEY` | Enables REST backtests, warm-up and news. Required for the live WebSocket feed. |
| `PULSE_FEED` | `manual` (default) or `twelve`. The tick API remains available in both modes. |
| `PULSE_TD_SYMBOLS` | Baseline subscriptions such as `AAPL,RY:TSX,BTC/USD`. Trader rules add and remove live symbols automatically. |
| `PULSE_TD_URL` | WebSocket endpoint that receives the API key. Use a trusted endpoint. |
| `PULSE_TD_READ_TIMEOUT` | Wait for any incoming frame, greater than 10 seconds and at most 10 minutes. |
| `PULSE_QUEUE_SIZE` | Number of requests waiting for the writer. |
| `PULSE_MAX_BATCH_TICKS` | Manual and WebSocket batch limit. Evaluation requests have a 1 MiB body limit. |
| `PULSE_MAX_ALERTS_PER_BATCH` | Limit on generated alerts per transaction. HTTP requests above it roll back. Internal feeds split large batches in order. |
| `PULSE_MAX_RULES` | Trader and operator rules combined, including spent one-shot rules. |
| `PULSE_MAX_INSTRUMENTS` | Distinct source and instrument pairs retained by the database. The default is 1,024. Allow space for live and evaluation streams together. Daily REST backtests do not consume these slots. |
| `PULSE_MAX_RULE_STATES` | Operator rule/source and trader rule/symbol states. |
| `PULSE_MAX_HISTORY_POINTS` | Total retained samples, including one latest price per stream. |

Set `PULSE_WEBHOOK_URL` and `PULSE_WEBHOOK_SECRET` together to enable [signed webhooks](API.md#webhooks). Changing the URL also redirects pending deliveries. Check the backlog before switching destinations.

## Health and recovery

`/livez` checks the process. `/readyz` checks database reads and, in live mode, the subscription and latest submission result. Check `/v1/status` for details and scrape `/metrics` using the operator token. Check price age separately from readiness.

The judges call `POST /eval/ticks` without authentication. To check access without writing any ticks, run the following command. Expect HTTP 400 with the error `ticks must be nonempty`. A login redirect or HTTP 401 indicates that authentication is blocking evaluation.

```sh
curl -i https://your-vm.exe.xyz/eval/ticks \
  -H 'Content-Type: application/json' -d '{"ticks":[]}'
```

For an end-to-end check, use a unique `EVAL:` symbol and follow the [evaluation example](TRADERS.md#evaluation-ticks). Anyone can advance the clock for a shared evaluation symbol.

- `pulse_feed_arrival_lag_seconds` measures the age of the provider's minute label at WebSocket receipt. It includes elapsed time within that minute and can be larger for corrections. For live alert latency use `detected_at - triggered_at` in the trader API.
- `pulse_feed_commit_lag_seconds` measures the time from receipt of the oldest tick in a batch to successful submission, including queueing, retries and database commit.
- Append `_max` to either metric for the largest observed delay since startup.

### Troubleshooting

- **Feed paused** — Read `feed.last_submit_error`. Remove unnecessary rules or raise the relevant limit after checking memory. The adapter retains the pending batch in memory and retries. Restarting loses uncommitted WebSocket data.
- **Stale ticks** — Check the time unit and sequence scope. Reuse the same source name across reconnects.
- **Growing webhook backlog** — Check receiver latency and `/v1/deliveries`. Failed deliveries stay in the database after the final attempt.
- **Restart** — Send SIGTERM for a graceful shutdown. Committed tick counts, journal cursors and delivery state survive. Queue, timing, rejection and worker metrics are per process.

Tick identities, alerts, press release IDs, deleted operator rule IDs and delivery records accumulate. Monitor filesystem free space and database size. For a consistent backup, stop Pulse, copy the database and restart. Test restores on an isolated path in manual mode with webhooks disabled.
