# OTLP/JSON Ingestion

`(*DB).IngestOTLP` parses an OTLP/JSON `ExportTraceServiceRequest`, the body an OpenTelemetry
exporter sends when configured for `http/json`, and ingests its spans through `IngestBatch`.

```go
res, err := db.IngestOTLP(ctx, r) // r is an io.Reader over the request body
```

The library has no HTTP server. You decide how requests reach it. To accept exporters over HTTP,
mount a handler in your own service:

```go
http.HandleFunc("/v1/traces", func(w http.ResponseWriter, r *http.Request) {
	_, err := db.IngestOTLP(r.Context(), r.Body)
	switch {
	case errors.Is(err, wisptrace.ErrInvalidOTLP):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case errors.Is(err, wisptrace.ErrTooLarge):
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	default:
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, "{}")
	}
})
```

Point your exporter at it with `OTEL_EXPORTER_OTLP_PROTOCOL=http/json`.

## Status codes

- Malformed OTLP/JSON returns `ErrInvalidOTLP` and stores nothing.
- A body larger than `MaxOTLPBytes` (16 MiB) returns `ErrTooLarge`.
- Spans that fail validation are reported in `BatchResult.Rejected`, in request order. Each
  `Rejection.Err` matches `ErrInvalidSpan`. The rest of the request is still ingested.

## Field mapping

| OTLP | Stored as |
|---|---|
| `traceId`, `spanId`, `parentSpanId` | Trace ID, span ID, parent ID, exactly as sent |
| `startTimeUnixNano`, `endTimeUnixNano` | Start time, and duration (end minus start) |
| `status.code` | `ok`, `error`, or `unset` |
| `gen_ai.request.model` / `gen_ai.response.model` | Model |
| `gen_ai.usage.input_tokens` / `output_tokens` | Input and output tokens |
| `gen_ai.agent.id` or `gen_ai.agent.name` | Agent |
| `gen_ai.tool.name` | Tool |
| `wisp.team`, or resource `service.namespace` | Team |
| `wisp.cost_usd` | Cost in US dollars |
| span name, status message, all other attributes | The span's JSON payload |

String and numeric `int64` fields are accepted; unknown fields are ignored. OpenTelemetry defines no
cost or team attribute, so set `wisp.cost_usd` and `wisp.team` yourself if you want them.

## Not supported

- OTLP/protobuf and gRPC. Use `http/json`.
- Automatic gzip decompression. Decompress the body yourself before calling `IngestOTLP`.
- A bundled HTTP server or exporter. See the [README](../README.md#ingest-paths) for the three
  ingest paths.
