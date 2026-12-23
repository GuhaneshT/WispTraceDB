---
source_type: decision
date: 2026-12-07
decided_by_role: Solution Architect
decision_status: Resolved
affects: [US-09, OTLP-X-01, OTLP-X-02]
classification: public
---

# OTLP support is http/json only

## Decision

Supported OTLP ingestion is HTTP JSON only via `IngestOTLP`. Protobuf and gRPC are not supported. Callers own the HTTP handler and any gzip decompression.

## Context

OTLP documentation and capability table (OTLP/JSON shipped; native Go SDK exporter not shipped).

## Rejected

Claiming general OTLP compatibility, including protobuf or gRPC, in the current release train.
