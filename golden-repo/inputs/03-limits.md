---
source_type: document
title: "WispTraceDB limits and constraints"
provided_by_role: Product Owner
date: 2026-12-07
classification: public
supersedes: null
---

# Limits and constraints

## Hard limits

| Limit ID | Constraint |
| --- | --- |
| LIM-01 | Writes are fsync-bound; each span waits for a disk sync |
| LIM-02 | Batch ingestion does not combine syncs yet |
| LIM-03 | Parallel writers do not speed up durable writes |
| LIM-04 | Most aggregates scan the requested range; no secondary time index |
| LIM-05 | Paging is positional; concurrent inserts or deletes can shift later pages |
| LIM-06 | Rollups are model-only, counted at ingest, and can over-count retries or later-deleted spans |
| LIM-07 | Retention is segment-granular; some old spans can outlive the cutoff |
| LIM-08 | Durations are stored in whole milliseconds |
| LIM-09 | Timestamps must be between the years 2000 and 2100 |
| LIM-10 | One process per directory; no replication or clustering |

## Design stance

The WAL is the source of truth. Segments, the Pebble index, the manifest, the checkpoint, and rollup snapshots are derived state. A crash may leave them temporarily disagreeing; the next Open replays the WAL tail and reconciles.
