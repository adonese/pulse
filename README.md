# Pulse

Pulse is a Go alert engine for the [Twelve Data backend challenge](https://github.com/twelvedata/hackathon-backend). Traders can watch prices and indicators, subscribe to company press releases and backtest daily rules against market and fundamental data. One process serves the UI and HTTP API and stores committed state in bbolt.

[Live trading desk](https://pulse-alerts.exe.xyz/traders.html) · [API base](https://pulse-alerts.exe.xyz/) · [OpenAPI](https://pulse-alerts.exe.xyz/openapi.json) · [Readiness](https://pulse-alerts.exe.xyz/readyz)

## Try it locally

Install Go 1.26+ and OpenSSL. Go dependencies are vendored. For live prices, export your own `PULSE_TD_API_KEY` or set up a [local SOPS file](docs/RUNBOOK.md#credentials).

```sh
make live
```

Open the [trading desk](http://127.0.0.1:8080/traders.html) and create a rule for `BTC/USD`. The live database defaults to `./data/live.db`. If port 8080 is in use, run `PULSE_ADDR=127.0.0.1:8081 make live` and open [port 8081](http://127.0.0.1:8081/traders.html).

Without a provider key, use `make run` for manual input or `make docker` for [Docker Compose](docs/RUNBOOK.md#docker-compose). Try the [API example](#api) to trigger an alert or [replay a fixture](docs/API.md#replay-a-fixture) to check duplicate handling.

For the [operator dashboard](http://127.0.0.1:8080/), export `PULSE_API_TOKEN` before starting Pulse or use a [local SOPS token](docs/RUNBOOK.md#credentials). Without either, Make generates a temporary token for that run and never prints or saves it.

After `make build`, use `bin/pulse --help` to list commands. The binary reads exported [settings](docs/RUNBOOK.md#configuration) and requires `PULSE_API_TOKEN` to serve requests. Both `bin/pulse` and `bin/pulse serve` use `PULSE_FEED` (default `manual`). `bin/pulse live` selects Twelve Data.

### Deploy to exe.dev

Run `make deploy DEPLOY_HOST=your-vm.exe.xyz` to build for the VM, upload the service, restart it and wait for the feed to be ready. [First-time setup](docs/RUNBOOK.md#exedev) covers credentials, a saved deployment host and public HTTPS.

## API

The [OpenAPI schema](internal/httpapi/web/openapi.json) is served at `/openapi.json`. User IDs are public. Anyone with an ID can view alerts and edit that user's rules. Use aliases and keep sensitive data out of the trading desk.

On a fresh local database, the second tick below crosses 101 and fires one alert in either feed mode.

```sh
base=http://127.0.0.1:8080
curl --fail-with-body "$base/users/alice/rules" \
  -H 'Content-Type: application/json' \
  -d '{"name":"Breakout","symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":101}}}'
curl --fail-with-body "$base/eval/ticks" \
  -H 'Content-Type: application/json' \
  -d '{"ticks":[{"symbol":"EVAL:A","price":99,"timestamp":"2026-12-12T10:00:00Z"},{"symbol":"EVAL:A","price":102,"timestamp":"2026-12-12T10:01:00Z"}]}'
curl --fail-with-body "$base/users/alice/alerts"
```

- The [trader API](docs/TRADERS.md) is public. Send `POST /eval/ticks` with `Content-Type: application/json` and no token. Only `EVAL:` symbols are accepted, as specified in the [evaluation protocol](https://github.com/twelvedata/hackathon-backend#eval-ticks).
- The [operator API](docs/API.md) covers manual replay, quotes, the operator alert stream and webhooks. All `/v1/` routes and `/metrics` require the operator token.

## How the engine works

**Finding rules.** The writer indexes stream rules by symbol. A tick visits the matching symbol and exchange aliases. Identical indicators share rolling state within that symbol. Live subscriptions follow active rules. Evaluation symbols never subscribe or fetch history.

**Preventing repeats.** Pulse stores the last condition result per rule and symbol. An alert fires on the first true observation and rearms after a false one. Crossings also require a previous observation. Each batch commits the previous values, candle state, rule state and alerts together. Restart restores this state before accepting ticks. [Architecture](docs/ARCHITECTURE.md) describes the write path and reconnect limits.

**Spending credits.** A shared REST client combines concurrent identical requests and caches results. A daily backtest typically costs one call for prices plus one per distinct indicator query and fundamentals endpoint per symbol on a cold cache. Daily data expires at midnight UTC. Warm-up uses one price series per symbol and interval. News costs one request per watched symbol per poll. The client budgets 610 REST requests per UTC minute and waits for the next minute after a 429.

## Challenge coverage

The [public evaluator](https://github.com/twelvedata/hackathon-backend/tree/main/evals) ran with live data on 12 December 2026. It reported 25/25 for levels 1–2 and 15/15 for restart, both locally and over the public HTTPS proxy from the deployment VM. The local restart used SIGKILL. The VM restarted through `make deploy`. A separate HTTPS run from the development machine encountered intermittent connection timeouts. The fixtures are date-sensitive. Hidden evaluation remains outstanding.

| Level | Implementation and evidence |
| --- | --- |
| 1 · Daily data | 13/13 public backtests passed. Daily rules run on demand and exclude the current UTC date. |
| 2 · Stream | 9/9 public WebSocket checks passed locally and over HTTPS. |
| 3 · Restart | 3/3 public checks passed after a forced stop and relaunch on the same database. |
| 4 · Indicators | SMA, EMA, RSI, MACD, Bollinger Bands and ROC matched Twelve Data within 0.5% on sampled closed BTC/USD candles at 1min, 5min and 1h. |
| 5 · Stream load | 200 traders, 2,000 rules and 2,000 EVAL symbols produced 10,000 distinct alerts across a forced restart. Two runs of 80 local HTTP batches had maximum durations of 37.0 ms and 33.1 ms. Live latency at scale still needs verification. |
| 6 · Fundamentals | 3/3 public cases passed, including earnings and missing fields. |
| 7 · REST load | A simulated provider handled 4,000 requests for 2,000 instruments across seven UTC minute windows. No window exceeded 610 calls. The second pass used the cache. Live scale remains unverified. |
| 8 · News and earnings | Earnings fields and press release polling are implemented. Deduplication is tested with sample releases. |
| 9 · UI | Rule creation, backtests and deletion were exercised in Chromium at desktop and mobile widths. |

**Live latency.** For WebSocket alerts, `triggered_at` is the local receipt time before queueing, and `detected_at` is when the engine finds the match. Earlier measurements of 24–44 s used the provider's minute label as the start time and included time elapsed within the minute. Three local mock WebSocket runs measured 5.2–6.2 ms from receipt to detection. Reproduce with `go test -count=3 -run TestWebSocketReceiptToTraderAlert -v ./internal/feed`. [Feed metrics](docs/RUNBOOK.md#health-and-recovery) also track the time through durable commit.

## Development

```sh
make build test race vet
golangci-lint run ./...
python3 scripts/verify.py --traders
```

The verification script checks operator replay, forced restarts and stream resumption against a temporary database. The optional `--traders` run sets `PULSE_MAX_INSTRUMENTS=4096` for that process and checks each trader's alerts and timestamps. Run `make bench` for engine benchmarks.

The optional indicator comparison uses 21 REST requests on a successful run. With `PULSE_TD_API_KEY` exported, run

```sh
PULSE_TEST_LIVE=1 go test -count=1 -run '^TestLiveIndicatorParity$' -v ./internal/market
```

For the challenge checks, run `python3 run_evals.py --url http://127.0.0.1:8080` from the upstream `evals` directory with a fresh live database. Follow the upstream restart instructions using that same database.
