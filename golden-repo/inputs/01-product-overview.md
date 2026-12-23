---
source_type: document
title: "WispTraceDB product overview"
provided_by_role: Product Owner
date: 2026-12-07
classification: public
supersedes: null
---

# WispTraceDB product overview

## Purpose

WispTraceDB is embeddable, crash-safe trace storage for LLM agent spans in pure Go. It stores model calls, tool calls, and agent steps as spans in a local directory. Every acknowledged span is fsynced before the call returns. There is no server, no external database, and no hosted service: it is a Go package the application links in.

## In scope

Durable spans in one directory; point reads and full trace reconstruction; filters by time, model, team, agent, tool, and status; cost and token totals plus per-model rollup buckets; OTLP/JSON ingestion for existing OpenTelemetry exporters.

## Out of scope

Not a general observability platform, SQL database, dashboard, or replacement for Tempo, ClickHouse, or Langfuse at scale. No HTTP server, CLI, clustering, or native OpenTelemetry Go SDK exporter in the current ship set.

## Status

Pre-1.0. The API may change before v1.0. There is no tagged release yet. Treat production use as evaluation, not a promise. One process per directory, single machine only.

## Capabilities

| Capability ID | Capability | Status |
| --- | --- | --- |
| CAP-01 | Segmented WAL, fsync before acknowledgement | Shipped |
| CAP-02 | Crash recovery and fault-injection tests | Shipped |
| CAP-03 | Immutable row-oriented segments | Shipped |
| CAP-04 | Bloom filters and timestamp zone maps | Shipped |
| CAP-05 | Pebble point index | Shipped |
| CAP-06 | Point reads and trace reconstruction | Shipped |
| CAP-07 | Time and dimension filters, paging | Shipped |
| CAP-08 | Tombstones and deletion | Shipped |
| CAP-09 | Compaction and segment-granular retention | Shipped |
| CAP-10 | Per-model rollup aggregates | Shipped |
| CAP-11 | OTLP/JSON ingestion | Shipped |
| CAP-12 | Manual spans | Shipped |
| CAP-13 | Native OpenTelemetry Go SDK exporter | Not shipped |
| CAP-14 | Columnar segments | Not shipped |
| CAP-15 | Root-attributed rollups | Not shipped |
| CAP-16 | HTTP server, CLI, dashboard | Not shipped, out of scope |
