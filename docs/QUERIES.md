# Query and Aggregate Semantics

This page documents the behaviour of the public read API in package `wisptrace`. It is the
reference behind the examples in the [README](../README.md).

## Time ranges

```go
wisptrace.Last(24 * time.Hour)          // from 24h ago until now
wisptrace.Between(from, to)             // [from, to]
wisptrace.TimeRange{}                   // everything
```

A zero `From` means "from the beginning"; a zero `To` means "no upper bound".

## Point and trace reads

```go
sp, err := db.Span(ctx, traceID, spanID) // ErrNotFound if absent or deleted
tr, err := db.Trace(ctx, traceID)        // live spans in start-time order
```

`Trace` returns `ErrNotFound` when the trace has no live spans.

## Filtering with Query

```go
type Query struct {
	Range       TimeRange
	Agent       string
	Model       string
	Tool        string
	Team        string
	Status      Status
	NewestFirst bool
	Limit       int    // default 100, at most 1000
	Cursor      string // from a previous Page.NextCursor
}
```

Filters are exact matches. Results are ordered by start time, then trace ID, then span ID, so the
order is total and repeatable. `NewestFirst` reverses the time order.

`Query` evaluates the whole range on every call, then returns one page of it. The cost follows the
number of spans in the range, not the page size, so keep the range bounded.

**Keyset pagination.** Pass the opaque `Page.NextCursor` as `Query.Cursor` with the same range,
filters and direction. An empty `NextCursor` marks the last page. The next page starts strictly
after the last returned (start time, trace ID, span ID), even if that span has expired or been
deleted. Inserting a span before that key cannot repeat a result. Each call reads current data,
so a new span after the key can appear on a later page.

Malformed cursors, old numeric offsets and cursors from the opposite direction return
`ErrInvalidCursor`. To start over, clear `Query.Cursor`.

## What counts as a failure

A span is a failure unless its status is `ok`, `unset`, `success`, or empty.
OpenTelemetry leaves successful spans `unset`, so they are not errors.

```go
failed, err := db.FailedSpans(ctx, wisptrace.Last(time.Hour), 50) // newest first
```

## Totals and rankings

These read the matching spans, so they slow down as the range grows.

```go
costs, err  := db.Costs(ctx, wisptrace.ByTeam, r)             // ByModel or ByTeam
tokens, err := db.TokensByModel(ctx, r)                       // in / out / total per model
rate, err   := db.ErrorRate(ctx, "gpt-4", r)                  // 0.0 to 1.0; "" = all models

teams, err  := db.TopTeamsByCost(ctx, 5, r)                   // most expensive first
models, err := db.TopModelsBySpanCount(ctx, 5, r)             // most used first
names, err  := db.Distinct(ctx, wisptrace.DimModel, r, 0)     // DimTeam, DimAgent too

ids, err    := db.Traces(ctx, wisptrace.Query{Range: r, Team: "platform"})
```

- `ErrorRate` returns a fraction, not a percentage, and is `0` when no spans match.
- `Top*` returns at most 100 by default and 1000 at most; ties break by name.
- `Distinct` returns sorted values, 1000 by default and 10000 at most.
- `Traces` ignores `Query.Cursor` and returns distinct IDs in first-match order.

## Aggregates (precomputed buckets)

```go
buckets, err := db.Aggregates(ctx, wisptrace.WindowHour, r)
```

Windows are `WindowMinute`, `WindowFiveMinutes`, `WindowHour`, and `WindowDay`; any other value
returns `ErrUnsupportedWindow`. Each `Bucket` holds:

```go
type Bucket struct {
	Start      time.Time
	Window     Window
	Model      string
	Spans      int64
	CostUSD    float64
	TokensIn   int64
	TokensOut  int64
	LatencyAvg time.Duration
	LatencyMin time.Duration
	LatencyMax time.Duration
}
```

The rules are deliberate:

- **Grouped by model only.** There are no per-team, per-agent, or per-tool buckets. Spans without a
  model are grouped under the empty model name `""`. Use `Costs`, `Query`, and friends for other
  dimensions.
- **Whole windows aligned to the Unix epoch in UTC.** A bucket is returned when its start is in
  `[From, To)`. A bucket that starts before `From` is omitted even if part of it is in range; one
  that starts inside the range is returned whole. Truncate the range to the window size to get
  complete buckets.
- **Last write wins per (trace ID, span ID).** A retry counts once. An update replaces the
  earlier contribution even if its model, timestamp or latency changed.
- **Cost is kept to a millionth of a dollar per span.** Smaller costs round to zero.
- **Latency is whole milliseconds** (average, minimum, maximum).
- **Old buckets are dropped** with the retention window.
- **Visibility applies.** A span appears in a bucket only once it is visible to reads (see `Sync`).

## Visibility, Sync, and Flush

A span is durable when `Ingest`, `End`, `IngestBatch`, or `IngestOTLP` returns, but reads and
aggregates may not see it until a background loop processes it.

```go
db.Sync(ctx)                    // wait until acknowledged spans are visible
db.Flush(ctx)                   // write buffered spans now (not needed for durability)
```

Open with `wisptrace.WithReadYourWrites()` to make `Ingest`, `IngestBatch`, `DeleteSpan` and
`DeleteTrace` wait until the write is visible. `Flush` is useful before copying the data directory.

## Deleting

```go
db.DeleteSpan(ctx, traceID, spanID) // idempotent; no-op if absent
db.DeleteTrace(ctx, traceID)
```

Deletion removes a span from reads and aggregates. Reinserting the same key contributes once.

## Errors

All are checked with `errors.Is`:

| Error | Meaning |
|---|---|
| `ErrNotFound` | The span or trace does not exist, or was deleted |
| `ErrInvalidSpan` | A span failed validation (details in `*ValidationError`) |
| `ErrInvalidCursor` | Malformed cursor, legacy offset or mismatched sort direction |
| `ErrInvalidOTLP` | The OTLP request was not valid OTLP/JSON; nothing was stored |
| `ErrTooLarge` | The OTLP request exceeded `MaxOTLPBytes` (16 MiB) |
| `ErrUnsupportedWindow` | `Aggregates` got a window other than the four constants |
| `ErrEnded` | `End` was called twice on one span |
| `ErrClosed` | The database was already closed |

Every method takes a `context.Context`. Cancellation is honoured between operations and between
spans in a batch, but a disk sync already in flight cannot be interrupted.
