# Golden repo inputs (demo)

Markdown sources for the **golden-repo-builder** plugin demo of WispTraceDB.

These are the four input types (`document`, `decision`, `reference`) with front matter ready for `/gr-intake`.

## Files

| File | Type | Role |
| --- | --- | --- |
| `01-product-overview.md` | document | Product scope and capabilities |
| `02-epics-stories.md` | document | Epics, stories, UAT |
| `03-limits.md` | document | Limits / NFRs |
| `04-otlp.md` | document | OTLP/JSON ingest |
| `05-architecture-brief.md` | document | Architecture + system claims |
| `06-personas.md` | document | Personas |
| `07-decision-pre-1.0.md` | decision | Pre-1.0 / no tag |
| `08-decision-out-of-scope.md` | decision | No server/CLI/dashboard/cluster |
| `09-decision-otlp-json-only.md` | decision | OTLP http/json only |
| `10-reference-pkg-go-dev.md` | reference | pkg.go.dev snapshot |

## Suggested agent run

1. Enable the `golden-repo-builder` plugin.
2. `/gr-init` a dest (e.g. sibling `wisptrace-golden`).
3. `/gr-intake` pointing at this folder (and pin this repo at a full 40-char SHA).
4. Continue `/gr-explore` → `/gr-decisions` → `/gr-synthesize` → `/gr-gaps` → `/gr-verify`.

Pin commit for the clone used when these inputs were prepared: `9ecae5fe9e33fd5ec0f628cafa83b5c4656437cf` (re-pin HEAD if you prefer current tip).
