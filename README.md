# WispTraceDB

**Embedded, crash-safe trace storage for LLM agents in Go.**

[![Go Reference](https://pkg.go.dev/badge/github.com/GuhaneshT/WispTraceDB.svg)](https://pkg.go.dev/github.com/GuhaneshT/WispTraceDB)
[![CI](https://github.com/GuhaneshT/WispTraceDB/actions/workflows/ci.yml/badge.svg)](https://github.com/GuhaneshT/WispTraceDB/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

WispTraceDB stores model calls, tool calls, and agent steps as spans in a local directory. Every
acknowledged span is fsynced before the call returns. There is no server, no external database, and
no hosted service: it is a Go package your application links in.

```go
ctx := context.Background()
db, err := wisptrace.Open("./traces")
if err != nil { log.Fatal(err) }
defer db.Close()

ctx, span := db.StartSpan(ctx, "summarize")
span.SetModel("gpt-4")
span.SetTokens(812, 164)
span.SetCost(0.0213)
if err := span.End(ctx); err != nil { log.Fatal(err) }
```

**Status:** pre-1.0. The API may change before `v1.0`, and there is no tagged release yet. The
storage and durability design is tested, but treat production use as an evaluation, not a promise.
One process per directory, single machine only.

## Why this exists

Most trace stores assume a server, a separate database, or a hosted platform. If you run an LLM
agent inside a Go service and want its execution history to live next to that service, those
options are disproportionate.

WispTraceDB is the storage layer for that case:

- durable spans in one directory
- point reads and full trace reconstruction
- filters by time, model, team, agent, tool, and status
- cost and token totals, plus fast per-model rollup buckets
- OTLP/JSON ingestion for existing OpenTelemetry exporters
- no server, no UI, no clustering

It is **not** a general observability platform, a SQL database, a dashboard, or a replacement for
Tempo/ClickHouse/Langfuse at scale.

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"log"

	wisptrace "github.com/GuhaneshT/WispTraceDB"
)

func main() {
	ctx := context.Background()

	db, err := wisptrace.Open("./traces")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx, span := db.StartSpan(ctx, "answer-question")
	span.SetAgent("support-bot")
	span.SetModel("gpt-4")
	span.SetTeam("platform")
	span.SetTokens(812, 164)
	span.SetCost(0.0213)
	if err := span.End(ctx); err != nil {
		log.Fatal(err)
	}

	// Spans are durable when End returns but become visible shortly after.
	// Sync waits until they are visible to reads and aggregates.
	if err := db.Sync(ctx); err != nil {
		log.Fatal(err)
	}

	trace, err := db.Trace(ctx, span.TraceID())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("trace %s has %d span(s)\n", span.TraceID(), len(trace))
}
```

## Record a real agent trace

A span started from a context that already carries one becomes its child and joins the same trace.

```go
func runAgent(ctx context.Context, db *wisptrace.DB) error {
	ctx, root := db.StartSpan(ctx, "agent-run")
	root.SetAgent("support-bot")
	root.SetTeam("platform")
	defer func() { _ = root.End(context.WithoutCancel(ctx)) }()

	ctx, call := db.StartSpan(ctx, "llm-call")
	call.SetModel("gpt-4")
	call.SetTokens(812, 164)
	call.SetCost(0.0213)
	if err := call.End(ctx); err != nil {
		return err
	}

	ctx, tool := db.StartSpan(ctx, "tool-call")
	tool.SetTool("search")
	if err := tool.End(ctx); err != nil {
		return err
	}
	return nil
}
```

`SetError(err)` marks a span failed and stores the error message. `End` records `ok` by default and
takes the duration from the clock. Pass `End` a live context; `context.WithoutCancel(ctx)` is the
safe choice when the operation may have been cancelled. To join a trace that started elsewhere, use
`wisptrace.WithTraceID` and `wisptrace.WithParentSpanID`.

## Read it back

```go
sp, err := db.Span(ctx, traceID, spanID) // errors.Is(err, wisptrace.ErrNotFound)
tr, err := db.Trace(ctx, traceID)        // live spans in start-time order

page, err := db.Query(ctx, wisptrace.Query{
	Range:  wisptrace.Last(24 * time.Hour),
	Model:  "gpt-4",
	Status: wisptrace.StatusError,
})
for _, s := range page.Spans {
	fmt.Println(s.TraceID, s.SpanID, s.Model, s.CostUSD)
}

costs, err := db.Costs(ctx, wisptrace.ByTeam, wisptrace.Last(24*time.Hour))
tokens, err := db.TokensByModel(ctx, wisptrace.Last(24*time.Hour))
rate, err := db.ErrorRate(ctx, "gpt-4", wisptrace.Last(24*time.Hour)) // 0..1; "" = all models
```

Results come back oldest first, or newest first with `Query.NewestFirst`. Ties use ascending trace
ID and span ID in either direction. To continue, pass the opaque `Page.NextCursor` as `Query.Cursor`
with the same range, filters and direction. Stop when `NextCursor` is empty.

Each page resumes after the last returned key. Earlier inserts, deletes and expiry no longer shift
the next page. Malformed cursors, old numeric offsets and changes of direction return
`ErrInvalidCursor`. Restart with an empty cursor when upgrading from numeric offsets.

A span counts as failed unless its status is `ok`, `unset`, `success`, or empty.
See [docs/QUERIES.md](docs/QUERIES.md) for filters, paging, ordering, and deletion.

## Cost, tokens, and latency

`Costs`, `TokensByModel`, `ErrorRate`, `Top*`, and `Distinct` read the matching spans, so they get
slower as the window grows. `Aggregates` reads precomputed buckets maintained as spans arrive, so it
costs the same however much data you have. It is also the only aggregate with latency:

```go
last := wisptrace.Last(24 * time.Hour)

buckets, err := db.Aggregates(ctx, wisptrace.WindowHour,
	wisptrace.Between(last.From.Truncate(time.Hour), last.To.Truncate(time.Hour)))
for _, b := range buckets {
	fmt.Println(b.Start, b.Model, b.Spans, b.CostUSD, b.LatencyAvg)
}
```

Windows are `WindowMinute`, `WindowFiveMinutes`, `WindowHour`, and `WindowDay`. Buckets are
grouped by model and aligned to whole UTC windows. Each live (trace ID, span ID) contributes once.
A retry leaves the totals unchanged. An update replaces the earlier contribution, even across
models or windows. Deleting the span removes it, and reinserting it counts it once again.
See [docs/QUERIES.md](docs/QUERIES.md) for the exact bucket rules.

## Ingest paths

| Path | Use when | API |
|---|---|---|
| Manual span | You are instrumenting code you control | `StartSpan` + setters + `End` |
| Finished span | You already have complete span values | `Ingest`, `IngestBatch` |
| OTLP/JSON | An OpenTelemetry exporter sends `http/json` | `IngestOTLP(ctx, reader)` |

There is no HTTP server in the library. Mount your own handler:

```go
http.HandleFunc("/v1/traces", func(w http.ResponseWriter, r *http.Request) {
	if _, err := db.IngestOTLP(r.Context(), r.Body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	fmt.Fprint(w, "{}")
})
```

Point your exporter at `OTEL_EXPORTER_OTLP_PROTOCOL=http/json`. Protobuf and gRPC are not supported.
Decompress gzip bodies yourself. See [docs/OTLP.md](docs/OTLP.md) for the field mapping and limits.

## What is shipped

| Capability | Status |
|---|---|
| Segmented WAL, fsync before acknowledgement | Shipped |
| Crash recovery and fault-injection tests | Shipped |
| Immutable row-oriented segments | Shipped |
| Bloom filters and timestamp zone maps | Shipped |
| Pebble point index | Shipped |
| Point reads and trace reconstruction | Shipped |
| Time/dimension filters, paging | Shipped, positional paging |
| Tombstones and deletion | Shipped |
| Compaction and segment-granular retention | Shipped |
| Per-model rollup aggregates | Shipped, model-only |
| OTLP/JSON ingestion | Shipped |
| Manual spans | Shipped |
| Native OpenTelemetry Go SDK exporter | Not shipped |
| Columnar segments | Not shipped |
| Root-attributed rollups | Not shipped |
| HTTP server, CLI, dashboard | Not shipped, out of scope |

## How it works

```mermaid
flowchart LR
    A[Ingest / End / OTLP] --> B[Validate]
    B --> C[WAL append + fsync]
    C --> D[Ack]
    C --> E[Ingest queue]
    E --> F[Rollups]
    E --> G[Per-trace session buffer]
    G --> H[Immutable segment]
    H --> I[Pebble index: trace||span -> segment, offset]
    H --> J[Manifest]
    H --> K[Checkpoint]
    I --> L[GetSpan / GetTrace]
    H --> M[RangeQuery: zone map + bloom + scan]
    F --> N[Aggregates]
```

The WAL is the source of truth. Segments, the Pebble index, the manifest, the checkpoint, and rollup
snapshots are derived state. A crash may leave them temporarily disagreeing; the next `Open` replays
the WAL tail, skips records already indexed, flushes the rest, and reconciles the manifest.

## Limits

- Writes are fsync-bound. Each span waits for a disk sync, batch ingestion does not combine syncs
  yet, and parallel writers do not speed things up.
- Most aggregates scan the range you ask for. There is no time index or secondary index.
- Each page scans and sorts the matching range again, so keep it bounded. New spans after the
  cursor can appear on later pages and deleted spans can disappear.
- Rollups keep one set of metrics per retained span plus latency counts per bucket. On the first
  open of an older database, the engine reads live indexed spans to rebuild the rollups. Keep
  `segments/rollup_live_v2/` and all numbered WAL files together in backups, including the empty
  active WAL. Opening a snapshot ahead of the available WAL fails to prevent missed writes.
  Avoid switching back to an older writer.
- Retention is segment-granular, so some old spans can outlive the cutoff.
- Durations are stored in whole milliseconds; timestamps must be between the years 2000 and 2100.
- One process per directory. There is no replication or clustering.

See [docs/LIMITS.md](docs/LIMITS.md) for the full list, including validation and consistency-checker
caveats.

## Why not SQLite, Postgres, Tempo, or Langfuse?

| If you need | Use |
|---|---|
| A general relational database, joins, existing SQL tooling | PostgreSQL or SQLite |
| A distributed tracing backend with a UI and sampling | Jaeger, Tempo, or an OTel backend |
| High-volume columnar analytics across services | ClickHouse or a managed warehouse |
| A hosted LLM observability platform with evaluation, prompts, and dashboards | Langfuse, LangSmith, or similar |
| Local, durable span storage and basic cost/token analytics inside a Go process | WispTraceDB |

Wisp is intentionally the narrow last row. If you need the other rows, use the other tools.

## Performance

Benchmarks live in [docs/benchmarks/](docs/benchmarks/). They are recorded on a laptop, are not part
of CI, and should be reproduced on your hardware:

```bash
go test ./internal/engine -run '^$' -bench . -benchmem -timeout 30m
```

Do not treat the committed numbers as a service-level guarantee. Point lookups are well below the
target; inserts are disk-bound and do not scale in parallel; range queries are the known hotspot.
See [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md) for the current numbers and caveats.

## Install

```bash
go get github.com/GuhaneshT/WispTraceDB
```

Requires Go 1.23 or newer. Pure Go; no cgo.

## Documentation

- [docs/TECHNICAL-GUIDE.md](docs/TECHNICAL-GUIDE.md): as-built engine walkthrough
- [docs/OTLP.md](docs/OTLP.md): OTLP/JSON mapping and handler example
- [docs/QUERIES.md](docs/QUERIES.md): query and aggregate semantics
- [docs/LIMITS.md](docs/LIMITS.md): the full limit list
- [docs/PAD1.md](docs/PAD1.md) and [docs/PDD1.md](docs/PDD1.md): architecture and design
- [docs/V1-API-DESIGN.md](docs/V1-API-DESIGN.md): public API design
- [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md): build, test, benchmarks, status

## Roadmap

Near term: tag `v0.1.0`, add compilable examples and `Example` tests, an OpenTelemetry Go SDK
exporter, an OTLP handler with gzip and a current benchmark run. See [ROADMAP.md](ROADMAP.md).

## Contributing

```bash
go build ./...
go vet ./...
go test ./... -timeout 15m
```

Add tests for new behaviour. Discuss new dependencies first. The fault-injection suite is the most
important test in the repository; keep it green. See [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md) for
the full development guide.

## License

MIT. See [LICENSE](LICENSE).
