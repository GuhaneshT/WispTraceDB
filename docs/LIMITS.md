# Limits

This is the single source of truth for WispTraceDB's caveats. The [README](../README.md) summarises
these; this page states them fully.

## Durability and visibility

- **Durability is immediate; visibility is not.** `Ingest`, `End`, `IngestBatch`, and `IngestOTLP`
  return only after the span's WAL record is fsynced. Reads and aggregates may not see it until a
  background loop processes it. Call `db.Sync(ctx)` to wait, or open with
  `wisptrace.WithReadYourWrites()`.
- **Writes are fsync-bound.** Each span waits for a disk sync. Batch ingestion does not combine
  syncs yet, and parallel writers do not scale (measured at roughly 0.74x sequential). Faster
  ingestion is planned (WAL group commit).
- **Context cancellation** is honoured between operations and between spans in a batch, but an fsync
  already in flight cannot be interrupted.

## Retention

- **Retention defaults to 7 days, judged by span start time.** A background pass runs about every 10
  minutes and removes spans whose start is older than the window, whenever they were written. This
  matters for backfill: spans stamped more than 7 days ago are stored, readable for a while, then
  dropped. Change it with `wisptrace.WithRetention(d)` and set it above the age of anything you plan
  to load.
- **Removal is segment-granular**, so some spans older than the cutoff can outlive it.

## Validation

A span is rejected (not stored) when:

- `TraceID` or `SpanID` is empty.
- `Start` is zero or outside the years 2000 to 2100 (catches milliseconds sent where nanoseconds are
  expected).
- `Duration`, `TokensIn`, or `TokensOut` is negative.
- `CostUSD` is negative, NaN, or infinite.
- An ID, model, agent, tool, team, or status string exceeds 256 bytes (`MaxDimensionLen`).
- `Payload` is not valid JSON or exceeds 64 KiB (`MaxPayloadBytes`).

The error is a `*ValidationError` naming the field and matches `wisptrace.ErrInvalidSpan`. Sending the
same `(trace ID, span ID)` twice replaces the first; the last write wins.

## Query and aggregate behaviour

- **Most aggregates scan the requested range** (`Costs`, `TokensByModel`, `ErrorRate`, `Top*`,
  `Distinct`). Their cost grows with the number of spans in the range. There is no time index or
  secondary index.
- **Paging is positional.** A cursor is a position in a fixed order. New spans arriving after it do
  not disturb later pages, but a span inserted, deleted, or expired earlier in the order shifts
  later pages by one. A client can see a span twice or miss one. Use a bounded range and fetch pages
  promptly.
- **`Aggregates` is model-only by design.** There are no per-team, per-agent, or per-tool buckets.
- **`Aggregates` can over-count.** Buckets are counted at ingest: deleting a span keeps its
  contribution until the bucket expires, and ingesting the same span ID twice counts it twice. The
  span-reading queries are unaffected.
- **`Aggregates` buckets are whole and epoch-aligned.** A bucket is returned when its start is in
  `[From, To)`; a partially covered bucket is either returned whole or omitted, never truncated.
- **Cost precision is one millionth of a dollar per span** in rollups; smaller costs round to zero.
- **Latency is stored in whole milliseconds.** Sub-millisecond durations are truncated.

## Storage and consistency

- **Row-oriented segments.** The columnar encoding in the architecture document is a target, not
  what ships. Segments are row-oriented with bloom sections and a timestamp zone map.
- **Root-attributed rollups are not implemented.** Rollup dimensions are model only.
- **Unaligned aggregation windows have no fallback.** `Aggregates` supports the four fixed windows
  only; there is no columnar scan for arbitrary windows.
- **`Check` cannot detect every lost index write.** A span deleted after its segment was written is
  structurally indistinguishable from a lost index entry, so that case is a warning rather than an
  error. Dangling index entries are still hard errors.
- **Tombstones store a full span body in the WAL.** This is a known inefficiency, not a correctness
  issue.

## Deployment

- **Single machine, one process per directory.** There is no replication, clustering, or multi-writer
  support. Close the database before opening it elsewhere.
- **Not a server.** The library ships no HTTP server, CLI, or dashboard. OTLP/protobuf and gRPC are
  not supported; OTLP/JSON is ingested through `IngestOTLP`, behind a transport you provide.
- **No full SQL.** Query planning, joins, and subqueries are out of scope.
