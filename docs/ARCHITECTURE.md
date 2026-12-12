# How Pulse processes a price

[Cobra commands](../cmd/pulse/command.go) select the feed and validate configuration before [starting the service](../cmd/pulse/serve.go). A shared context stops the HTTP server, the feed and background workers. All input paths submit batches of [ticks](../internal/domain/domain.go) to the same engine.

## HTTP requests

The [Gin router](../internal/httpapi/server.go) starts with `gin.New()`. Its [middleware](../internal/httpapi/middleware.go) sets response headers, handles panics and decodes path segments. Operator routes and metrics check the bearer token before taking a request slot. The trader API is public. Both the HTTP handler and the engine restrict evaluation ticks to `EVAL:` symbols.

Quick requests, rule creation and backtests each have 32 slots. Up to 256 additional backtests can wait. The 115-second timeout for backtests includes queue time and any wait for REST credits. Excess work returns HTTP 503 with `Retry-After`. The operator event stream has 16 independent slots.

## One writer

[Engine.write](../internal/engine/engine.go) queues mutations on a bounded channel. One goroutine processes them in order, including rule edits and delivery acknowledgements. HTTP readers use independent bbolt read transactions.

Once a request enters the queue, the writer finishes it even if the caller disconnects. Operator clients can retry with the same rule or tick IDs. Trader rule creation and evaluation batches use server-generated IDs. Check the journal before resubmitting after a timeout. Shutdown closes admission and drains the queue before closing the database.

## One batch

[Engine.process](../internal/engine/evaluate.go) runs the following steps inside a bbolt write transaction.

1. Look up the hash of the source, instrument and tick ID. A matching payload is a duplicate. A changed payload aborts the batch.
2. Check event time and sequence against the last accepted tick for this stream. Record stale operator IDs without changing the quote. An out-of-order evaluation tick aborts the entire batch.
3. Look up trader rules by symbol and operator rules by exact instrument. Evaluate them against the previous observation. Update the staged state before processing the next tick.
4. Write each alert with a stable ID derived from the rule and tick identity. Trader alerts are ordered by user, detection time and sequence. Operator alerts get a journal cursor and optionally a pending webhook delivery.
5. Save quotes, histories, rule state and counters. Publish staged changes to memory only after commit.

A rejected transaction leaves the journal, input identities and in-memory rule state unchanged. A retry can reuse its tick IDs.

## Trader rules

[The trader index](../internal/engine/users.go) maps symbols to active stream rules and shared indicators. A qualified Twelve Data tick also matches the bare symbol and its exchange-qualified alias. The first tick of a new interval closes the previous candle. The engine persists partial candles, rolling indicator state, the previous observation and each rule’s truth value in the same transaction as its alerts.

The WebSocket reader timestamps each frame before queueing. That receipt time survives retries and becomes the live alert's `triggered_at`. The provider minute determines candle membership. Evaluation ticks use the supplied timestamp for both purposes.

Each shared live indicator has a [journal of closed prices](../internal/engine/candles.go) in bbolt. A price for an older minute corrects only the candles whose closing price came from that minute. A correction rebuilds the affected rolling state and previous indicator value in chronological order. It leaves the open candle, latest quote and alert journal intact. Rebuilding scans the indicator's stored closes with bounded memory. Normal ticks still advance each indicator incrementally. Deleting the last rule using an indicator removes its journal.

On upgrade, existing rolling state is the starting point for new history. Earlier versions stored no individual closes, so candles closed before the upgrade cannot be corrected.

[Daily backtests](../internal/market/history.go) use the same [condition evaluator](../internal/rules/condition.go) with daily observations. The operator table defines the current comparison and the previous comparison required for a crossing. Rule compilation resolves both once. REST warm-up and history requests run outside the writer. A separate poller submits press releases to the writer, which stores seen IDs alongside alerts.

## Operator rules

[The index](../internal/engine/rules.go) groups rules by instrument. The first tick for a stream and the first tick after adding a rule initialize all applicable rules. Subsequent price changes use binary search to find thresholds between the old and new prices, including both endpoints. Touching a threshold can rearm a rule.

Percentage rules run on every accepted tick. The engine keeps the longest active window plus the last observation at or before its cutoff. Ticks at the same timestamp are all evaluated, then only the last price is kept for future baselines. Deleting or spending the longest rule shortens the histories for all sources of that instrument.

Prices use eight decimal places in an `int64`. Percentage comparisons use integer products to avoid rounding and overflow. The engine copies and writes the entire retained history of a touched stream once per batch. Long, high-resolution windows cost more than threshold-only workloads.

## Recovery and delivery

The [Twelve Data adapter](../internal/feed/feed.go) gives each received price a session prefix and counter. Retrying a batch reuses the same IDs. After a disconnect, a repeated upstream event gets a fresh ID. The WebSocket buffer and queued work are volatile. Check `possible_gaps` after reconnects.

The dashboard reads committed alerts by cursor. The [webhook worker](../internal/delivery/delivery.go) sends pending items sequentially and records each result. A crash between receiver success and local acknowledgement can repeat a request. Receivers should store the alert ID with their business changes.
