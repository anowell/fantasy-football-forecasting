# Fantasy Football Foresights

Tempo is a local fantasy-football decision workspace: a shared Rust core, human
analysis and management CLIs, an Axum API, and a SvelteKit draft/roster app.

Run `just setup`, `just demo`, then `just api` and `just web` in separate terminals.
The demo is explicitly synthetic. Use `just run --help`, `just manage --help`, and
`just run --json data schema` for real-data imports and agent interfaces.

Project direction: [principles](docs/PRINCIPLES.md),
[architecture](docs/ARCHITECTURE.md), [design](docs/DESIGN.md).
Detailed setup, evidence, limitations, and acceptance: `runes show fff-cwq`.
