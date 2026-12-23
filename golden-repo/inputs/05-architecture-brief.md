---
source_type: document
title: "WispTraceDB architecture brief"
provided_by_role: Solution Architect
date: 2026-12-07
classification: public
supersedes: null
---

# Architecture brief

## Shape

Pure Go library (no cgo). Requires Go 1.23 or newer. Embeds in a single process. Storage lives in one directory chosen by the caller.

## Write path

Ingest / End / OTLP validates, appends to the WAL with fsync, then acknowledges. An ingest queue updates rollups and a per-trace session buffer that flushes to immutable segments. Segments feed the Pebble index (trace||span → segment, offset), manifest, and checkpoint.

## Read path

Point reads use the Pebble index. Range queries use zone maps and bloom filters then scan. Aggregates for precomputed windows read rollup buckets; other cost/token helpers scan the requested window.

## System claims

| Claim ID | Claim | Evidence expected in code |
| --- | --- | --- |
| CL-SYS-01 | Every acknowledged End is durable after fsync | WAL / End path |
| CL-SYS-02 | Open recovers from crash by replaying WAL | Open / recovery tests |
| CL-SYS-03 | Query supports model and status filters | query API |
| CL-SYS-04 | Aggregates windows are model-only | aggregates implementation |
