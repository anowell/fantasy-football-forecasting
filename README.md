# Fantasy Football Foresights

Tempo is a local fantasy-football decision workspace: a shared Rust core, human
analysis and management CLIs, an Axum API, and a SvelteKit draft/roster app.

Run `just setup`, then `just import-nflverse 2026 2025` to load real 2026 NFL
players, team defenses, and 2025 recorded stats. Run `just api` and `just web` in separate
terminals, then configure your fantasy teams in Settings. Projections and your
fantasy platform's team rosters require separate imports.

`just demo` creates synthetic players and projections for experimentation.
Imports merge into the selected store: if you already loaded the demo, keep real
data separate with `just run --store data/real.json data import
data/nflverse-import.json`, then `just api --store data/real.json`. Reload the
browser after changing stores. Use `just run --help`, `just manage --help`, and
`just run --json data schema` for import and agent interfaces.

Project direction: [principles](docs/PRINCIPLES.md),
[architecture](docs/ARCHITECTURE.md), [design](docs/DESIGN.md).
Detailed setup, evidence, limitations, and acceptance: `runes show fff-cwq`.
