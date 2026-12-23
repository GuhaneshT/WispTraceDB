---
source_type: decision
date: 2026-12-07
decided_by_role: Product Owner
decision_status: Resolved
affects: [CAP-16, US-09]
classification: public
---

# Server, CLI, dashboard, and clustering stay out of scope

## Decision

HTTP server, CLI, dashboard, and clustering are out of scope for WispTraceDB. The product remains an embeddable library for one process and one directory.

## Context

Product overview capability table and "Why this exists" positioning versus Tempo, Langfuse, and hosted platforms.

## Rejected

Shipping a built-in HTTP server or multi-node clustering as part of the library's near-term scope.
