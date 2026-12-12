# Operator HTTP API

For the public user routes, backtests and evaluation ticks, see the [trader API](TRADERS.md).

The local server listens on `http://127.0.0.1:8080`. Send `Authorization: Bearer <PULSE_API_TOKEN>` to every `/v1/` endpoint and to `/metrics`. Requests with a body require `Content-Type: application/json`. Pulse accepts one JSON value up to 1 MiB and rejects unknown fields.

## Rules

```sh
curl --fail-with-body -X PUT http://127.0.0.1:8080/v1/rules/btc-breakout \
  -H "Authorization: Bearer $PULSE_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"name":"BTC breakout","instrument":"BTC/USD","kind":"cross_up","threshold":"101","mode":"edge"}'
```

Choose a unique ID of up to 128 bytes and a name of up to 200 bytes. Both are required and reject control characters and surrounding whitespace. The ID in the URL is enough. A body ID must match it. The server sets `created_at`.

Repeating the same PUT preserves rule state. Changing the configuration returns 409. `DELETE /v1/rules/{id}` removes the rule and its evaluation state, retains its alerts and reserves the ID. Use a fresh ID to change or rearm a rule.

Rules begin on the next accepted tick for their exact instrument. Use the uppercase key from `GET /v1/quotes`, including any exchange suffix. Each source has its own price history and cooldown.

| Kind | When it fires |
|---|---|
| `above`, `below` | Price enters the range strictly above or below `threshold`. The first observation can fire. |
| `cross_up`, `cross_down` | Same strict range, with a previous observation outside it. Equality rearms the rule. |
| `percent_up`, `percent_down` | The move reaches or exceeds `change_bps` over `window_seconds`. |

The default `once` mode fires once across all sources. Use `edge` for repeated entries. A new entry during `cooldown_seconds` (0–86,400 seconds of event time) is suppressed. Expiry alone never fires an alert.

For a 1% rise over one minute, omit `threshold` and send this body to `PUT /v1/rules/btc-rise`.

```json
{"name":"BTC up 1%","instrument":"BTC/USD","kind":"percent_up","change_bps":100,"window_seconds":60,"mode":"edge"}
```

Windows span 1–86,400 seconds. A basis point is 0.01%. The range is 1–1,000,000 for rises and 1–9,999 for falls. The baseline is the last retained price at or before the start of the window, even across a gap. The rule waits until a baseline exists. Longer windows cannot recover discarded samples.

## Ticks

`POST /v1/ticks` processes 1–256 ticks per batch by default. The response includes `accepted`, `duplicates`, `stale`, `alerts`, `last_cursor` and an ordered `results` array with each tick's ID, status and optional reason.

```json
{"ticks":[{"id":"q17","source":"replay","instrument":"BTC/USD","price":"101.00000001","time":"2026-12-12T08:12:00Z","sequence":17}]}
```

- `id` is 1–256 bytes, without surrounding whitespace or control characters. `source` is 1–64 ASCII letters, digits or `._:-`.
- `instrument` is 1–128 printable uppercase ASCII characters, excluding double quotes, backslashes and surrounding whitespace. The `EVAL:` prefix is reserved for `/eval/ticks`.
- Prices and thresholds are positive decimals up to `92233720368.54775807`. Numbers and strings must be exactly representable with eight decimal places. Responses use strings.
- `time` is RFC 3339 with optional fractional seconds. The UTC year must be 1970–9999. Equal times are processed in arrival order.
- `sequence` is an optional unsigned integer. Zero means absent and preserves the highest accepted sequence.

Pulse identifies ticks by source, instrument and ID. An identical normalized replay returns `duplicate`. Reusing the identity with a different payload aborts the whole batch. Older times and non-increasing nonzero sequences on the same stream return `stale`. Pulse records stale IDs without changing prices or rule state.

## Reading results

| GET endpoint | Response |
|---|---|
| `/v1/rules?after_id=...` | Rules in ID order with `total`, `has_more` and `next_after_id` |
| `/v1/alerts?after=0` | Committed alerts in cursor order |
| `/v1/deliveries?after=0` | Webhook attempts and delivery state by alert cursor |
| `/v1/status` | Engine, feed, delivery, uptime and database size |
| `/metrics` | Prometheus metrics |
| `/livez`, `/readyz` | Public process and readiness checks |

List rules, alerts and deliveries with `limit` from 1 to 500 (default 100). Cursors are exclusive. Use `next_cursor` for the next page of alerts or deliveries.

`GET /v1/events?after=42` streams journal entries as server-sent events. Each `alert` event uses its cursor as the event ID and the alert JSON as data. Reconnect with the last processed cursor in `Last-Event-ID` or `after`. The header takes precedence. A stream cursor ahead of the journal returns 400. The dashboard uses streaming `fetch` to send the bearer token.

## Webhooks

Set `PULSE_WEBHOOK_URL` to an HTTPS destination and `PULSE_WEBHOOK_SECRET` to a secret of at least 24 bytes. Optionally restrict destinations with a comma-separated list of exact hosts in `PULSE_WEBHOOK_ALLOWED_HOSTS`. Setting `PULSE_WEBHOOK_ALLOW_PRIVATE=true` allows private and loopback HTTPS destinations and loopback HTTP.

Pulse posts one alert per request. Both `Idempotency-Key` and `X-Alert-ID` carry the stable alert ID. Deduplicate by that ID. To verify `X-Pulse-Signature`, compute HMAC-SHA256 over the ASCII `X-Pulse-Timestamp` (Unix seconds), a period and the raw request body. Compare `sha256=` plus the lowercase hex digest in constant time and check the timestamp against your clock.

A 2xx response succeeds. Transport errors, timeouts, 408, 425, 429 and 5xx responses retry with jitter and a one-minute cap, including `Retry-After`. Other responses, including redirects, are terminal. Pulse marks terminal failures and deliveries that fail 12 attempts as dead. They stay in the database without automatic retries. A new URL applies to pending deliveries.

## Errors

Errors include an `error` code and a `message`. Fix invalid input (400), credentials (401), missing resources (404), oversized bodies (413) or content types (415) before retrying.

- **409** indicates a conflicting tick or rule ID. Check the original payload.
- **422** rolls back the request on a capacity limit. If a batch exceeds the default 50,000 alerts, split it in order. A single tick over the limit requires a configuration or rule change.
- **503** can mean overload, shutdown or an unknown outcome after timeout. Back off and retry with the same IDs. Admitted writes may already have committed.

## Replay a fixture

Stop any service using the same port. Use the same exported `PULSE_API_TOKEN` in both terminals. If you have a [local SOPS token](RUNBOOK.md#credentials), run `. ./scripts/credentials.sh && pulse_credentials` in each terminal to load it. In the first terminal, start a manual feed with a fresh database.

```sh
make build
PULSE_FEED=manual PULSE_DATA="$(mktemp -d)/replay.db" bin/pulse
```

In a second terminal, run the [BTC breakout rule command](#rules), then submit the same six prices twice.

```sh
bin/replay -file fixtures/crossings.ndjson
bin/replay -file fixtures/crossings.ndjson
```

The first run fires on ticks 3 and 6. The second reports six duplicates and no new alerts. The first three prices share a timestamp. Their IDs distinguish them.
