---
source_type: document
title: "WispTraceDB OTLP/JSON ingestion"
provided_by_role: Solution Architect
date: 2026-12-07
classification: public
supersedes: null
---

# OTLP/JSON ingestion

## Supported path

Point an OpenTelemetry exporter at `OTEL_EXPORTER_OTLP_PROTOCOL=http/json`. Call `IngestOTLP(ctx, reader)` from an application-owned HTTP handler. The library does not ship an HTTP server.

## Unsupported

| Item ID | Unsupported |
| --- | --- |
| OTLP-X-01 | Protobuf OTLP |
| OTLP-X-02 | gRPC OTLP |
| OTLP-X-03 | Built-in gzip decompression (caller must decompress) |
| OTLP-X-04 | Native OpenTelemetry Go SDK exporter (not shipped) |

## System claims

The product supports OTLP/JSON ingestion only. Callers mount their own `/v1/traces` (or equivalent) handler. Invalid bodies must be rejected without acknowledging durability.
