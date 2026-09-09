**One decision core.** The Rust library owns league rules, identities, scoring,
roster and draft actions, evidence, strategy evaluation, and historical replay.
The analysis CLI, management CLI, and Axum API call the same operations. The
SvelteKit/Bun/TypeScript app provides the human decision board.

**Prepare before the clock.** Source adapters retain hashed raw snapshots and
normalize timestamped inputs. Analysis indexes available evidence and reuses
lineup work across candidates. Draft search, sorting, and assignment feedback
run locally; persistence and revised analysis follow asynchronously.

**State has provenance.** Canonical player IDs survive team and jersey changes;
team-number shorthands describe current identities only. Atomic commands carry
retry IDs, expected revisions, sources, effective times, and recorded times.
An ordered event history preserves acquisitions, lineups, draft corrections,
and trades. A local file store serializes concurrent writers and publishes
complete revisions atomically.

**Evidence has a clock.** Projection targets are distinct from when information
became available. Replay reconstructs knowledge at each cutoff, chooses a
lineup, then evaluates later outcomes separately. Missing projections and
unsupported scoring categories remain unavailable. Explicit partial forecasts
identify omitted scoring inputs. Season totals remain distinct from weekly
forecasts; season lineup estimates never imply weekly substitution forecasts.
Strategy estimates expose
assumptions; they do not imply demonstrated championship gains.

**Interfaces serve both audiences.** Humans scan compact rankings, compare
teams, capture draft picks, repair history, and plan moves. Agents discover the
same capabilities through JSON commands and HTTP, including batch operations,
scenario evaluation, export, and replay. Raw data remains directly queryable
with DuckDB outside the product CLI. Compact browser responses keep bulk
research evidence off the interactive path; complete exports preserve it.

**Measure → trace → decide.** Release benchmarks measure analysis, serialization,
persistence, latency, and memory. Historical scoring reconciliation and temporal
regression tests protect decision meaning. Reproducible evidence and choices
live in runes, and every architectural boundary remains replaceable on merit.
