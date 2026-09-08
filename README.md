# Fantasy Football Foresights

Tempo is a local fantasy-football decision workspace: a shared Rust core, human
analysis and management CLIs, an Axum API, and a SvelteKit draft/roster app.

Run `just setup`, then `just import-nflverse 2026 2025` to load real 2026 NFL
players, team defenses, and 2025 recorded stats. Run `just import-espn 2026` to load
real weekly projections from ESPN's public feed; no account or API key is needed.
Run `just api` and `just web` in separate terminals, then configure your fantasy
teams in Settings. Your fantasy platform's team rosters require a separate import.

Repeat `just import-espn 2026` to capture updated forecasts. For another store,
use `just import-espn 2026 data/real.json`. Settings shows imported source coverage
and dates; agents can use `just run --json data sources`. The adapter preserves
hashed raw snapshots and scores supplied weekly stats under your league rules.
Missing weeks and unsupported scoring categories remain unavailable. ESPN's
endpoint is undocumented; this integration does not use the preseason Clay PDF.
On the Draft room, choose a projection source (or the explicit equal-weight
blend) for Projected, lineup gain, and VOR. Source columns are optional comparisons.
All raw stats, including last season's actual points, use your saved league
scoring. Settings offers PPR, Half PPR, and Non-PPR presets with advanced custom
weights; the API schema exposes the same preset values. When your rules differ
from the app's PPR preset, the draft table shows a dimmed PPR reference below
league points for forecasts, lineup gain, VOR, and prior-season actuals. Both
rulesets are calculated directly from eligible evidence; no historical ratio is
applied. This reference is not a claim about ESPN's published scoring totals.
Agents can request `reference_scoring=ppr` on the board API or use
`fff draft --reference-scoring ppr`. Points-only imports must
match the league scoring fingerprint to remain usable after scoring changes.

If ESPN stops returning a forecast, its last imported forecast remains until
replaced; inspect source timestamps when using older forecasts.

`just demo` creates synthetic players and projections for experimentation.
Imports merge into the selected store: if you already loaded the demo, keep real
data separate with `just run --store data/real.json data import
data/nflverse-import.json`, then `just api --store data/real.json`. Reload the
browser after changing stores. Use `just run --help`, `just manage --help`, and
`just run --json data schema` for import and agent interfaces.

Project direction: [principles](docs/PRINCIPLES.md),
[architecture](docs/ARCHITECTURE.md), [design](docs/DESIGN.md).
Detailed setup, evidence, limitations, and acceptance: `runes show fff-cwq`.
