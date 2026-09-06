Documentation belongs in one of two places:

- `docs/` contains only concise `PRINCIPLES.md`, `ARCHITECTURE.md`, and `DESIGN.md`.
  Architecture explains major ideas and boundaries, not code details. Design
  records the design language and applies the agreed project principles.
- Research, strategy assessments, detailed proposals, and other long-form
  documentation belong in rune docs created with `runes new --kind doc --json`.

The agreed principles are **blazing fast**, **human and agent design**,
**measure everything**, and **nothing is sacred**.
Preserve first-class human experiences and agent interfaces for every capability,
including composition into agentic systems. Add principles only when agreed
with the user.

Follow **measure → trace → decide**. Benchmark latency and memory utilization;
evaluate strategies against historical data without future information. Measure
competing options when a decision is ambiguous, retain reproducible evidence,
and record the choice and rationale in a decision rune
(`runes new --kind decision --json`).

Choose on merit. Any existing design, architecture, interface, implementation,
tool, or strategy may be replaced by a better one. Compatibility is never a
concern: do not retain legacy behavior or add compatibility layers to preserve
an inferior approach. Update affected consumers as part of the change.
