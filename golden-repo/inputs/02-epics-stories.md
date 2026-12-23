---
source_type: document
title: "WispTraceDB epics and stories (demo pack)"
provided_by_role: Product Owner
date: 2026-12-23
classification: internal
supersedes: null
---

# Epics and stories

Demo requirements pack derived from the public product scope. IDs are stable for this golden-repo pilot.

## Epics

| Epic ID | Name | Priority |
| --- | --- | --- |
| E-01 | Durable local span storage | H |
| E-02 | Query and reconstruct traces | H |
| E-03 | Cost and token analytics | M |
| E-04 | OTLP/JSON ingest | M |
| E-05 | Retention and compaction | M |

## User stories

| Story ID | Epic ID | Title | Acceptance |
| --- | --- | --- | --- |
| US-01 | E-01 | Open a store in one directory | Open returns a DB; Close releases resources |
| US-02 | E-01 | Record a span with fsync ack | End returns only after durable write |
| US-03 | E-01 | Nested spans share a trace | Child started from parent context joins same TraceID |
| US-04 | E-02 | Point-read a span | Span(ctx, traceID, spanID) returns stored fields or ErrNotFound |
| US-05 | E-02 | Reconstruct a full trace | Trace returns live spans in start-time order |
| US-06 | E-02 | Filter spans by model and status | Query with Range, Model, Status returns matching page |
| US-07 | E-03 | Cost totals by team | Costs(ByTeam, window) returns aggregates |
| US-08 | E-03 | Fast per-model rollup buckets | Aggregates(WindowHour, range) reads precomputed buckets |
| US-09 | E-04 | Ingest OTLP/JSON body | IngestOTLP accepts http/json exporter payload |
| US-10 | E-05 | Expire old segments | Retention removes eligible segments without breaking open process rules |

## UAT cases

| UAT ID | Story ID | Steps | Expected |
| --- | --- | --- | --- |
| UAT-01 | US-02 | Open DB; StartSpan; SetModel; End; kill process; reopen | Span visible after recovery |
| UAT-02 | US-05 | Write parent and two children; Sync; Trace | Three spans, same TraceID |
| UAT-03 | US-06 | Write ok and error spans; Query StatusError | Only failed spans returned |
| UAT-04 | US-09 | POST sample OTLP/JSON via handler using IngestOTLP | Spans stored; invalid body rejected |
