# Trader API

Use JSON bodies up to 1 MiB. See [OpenAPI](../internal/httpapi/web/openapi.json) for schemas and the [README](../README.md#api) for a runnable example. A user ID groups rules and alerts. All routes listed here are public.

| Request | Result |
| --- | --- |
| `POST /users/{user_id}/rules` | 201 with a new `rule_id`. Each POST creates a separate rule. |
| `GET /users/{user_id}/rules` | The user's current rules in `rules`. |
| `DELETE /users/{user_id}/rules/{rule_id}` | 204. Past alerts remain available. |
| `GET /users/{user_id}/alerts?since=2026-12-12T10:00:00Z` | Alerts in detection order. The optional RFC 3339 lower bound includes equal detection times. Deduplicate overlapping reads by `alert_id`. |
| `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` | Historical alerts for the most recent 1–4,998 trading days. Default 30. Leaves live state untouched. |
| `POST /eval/ticks` | 200 with an `accepted` count after the batch commits. Accepts only `EVAL:` symbols. |

## Conditions

```json
{
  "name": "Break above average on positive earnings",
  "symbols": ["AAPL", "MSFT"],
  "condition": {
    "all": [
      {
        "left": {"price": {}},
        "op": "crosses_above",
        "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}
      },
      {
        "left": {"field": "earnings.earnings.0.surprise_prc"},
        "op": "gt",
        "right": {"value": 0}
      }
    ]
  }
}
```

Use one comparison or nest nonempty `all` and `any` groups. Either operand can be a price, a number, an indicator or a field. Operators are `gt`, `gte`, `lt`, `lte`, `crosses_above` and `crosses_below`. Crossing above requires a previous value at or below the other operand and a current value strictly above it. Each symbol rearms independently when the whole condition becomes false.

- **Stream** — Price is the current tick. Intraday indicators use closed candles at `1min`, `5min` or `1h`. Supported names are `sma`, `ema`, `rsi`, `roc`, `macd` and `bbands`. WebSocket alerts use local receipt time for `triggered_at`. The provider minute determines candle membership. A correction updates closed indicator history without generating an alert or changing the current price.
- **Indicator outputs** — On all intervals, MACD accepts `macd` (default), `macd_signal` and `macd_hist`. Bollinger Bands accept `upper_band` (default), `middle_band` and `lower_band`. Omit `output` for the default. An empty, non-string or unknown output returns HTTP 400.
- **Daily** — A field or `1day` indicator selects daily backtesting. Price-only rules can also be backtested. Each trading day has a daily close from the provider. Pulse excludes the current UTC date and evaluates preceding history to establish the initial state. Fields use the current response throughout the window. A numeric path segment indexes an array from zero. Comparisons with missing values are false. Mixing daily and intraday operands is invalid.
- **News** — Use `"condition":{"news":{}}` alone for new company press releases. Pulse checks the latest ten releases per watched symbol about once a minute. It records each release ID once per rule and symbol. Long outages or more than ten new releases between polls can cause gaps.

## Evaluation ticks

Create a stream rule on `EVAL:A` first, then send the following JSON to `POST /eval/ticks` with `Content-Type: application/json`. No authorization header is needed. On a shared server, choose a unique symbol for your test because all users watching the same symbol receive the same ticks.

```json
{
  "ticks": [
    {"symbol": "EVAL:A", "price": 99, "timestamp": "2026-12-12T10:00:00Z"},
    {"symbol": "EVAL:A", "price": 102, "timestamp": "2026-12-12T10:01:00Z"}
  ]
}
```

Only this endpoint can feed `EVAL:` symbols. Their alerts use the supplied tick timestamp for `triggered_at`. They start with no history, so comparisons involving an indicator are false until enough candles have closed. The first tick of a later interval closes the last populated candle. Empty intervals are skipped. An indicator crossing against a constant is true only on the tick that closes the crossing candle.

An earlier timestamp for the same symbol returns 400 and rolls back the entire request. Equal timestamps are allowed. A successful submission is immediately visible in the alert journal. Each submission supplies new ticks, so avoid blindly replaying a successful batch.
