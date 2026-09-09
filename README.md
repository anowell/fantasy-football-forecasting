# Fantasy Football Foresights

Tempo is a local fantasy-football decision workspace: a shared Rust core, human
analysis and management CLIs, an Axum API, and a SvelteKit draft/roster app.

Run `just setup`, then `just import-nflverse 2026 2025` to load real 2026 NFL
players, team defenses, and 2025 recorded stats. Load projections with
`just import-espn 2026`, `just import-sleeper 2026`, and `just import-fftoday 2026`.
These public sources need no account or API key.
Run `just api` and `just web` in separate terminals, then configure your fantasy
teams in Settings. Your fantasy platform's team rosters require a separate import.

Repeat an import command to capture updated forecasts. For another store,
append its path, for example `just import-sleeper 2026 data/real.json`. Settings shows imported source coverage
and dates; agents can use `just run --json data sources`. The adapter preserves
hashed raw snapshots and scores supplied stats under your league rules.
Sleeper supplies RotoWire forecasts. Sleeper and FFToday import explicit season
totals and available weekly forecasts; a season total is never divided into weeks.
Season analysis prefers each source’s season total, falling back to its supplied
weekly forecasts. Weekly analysis uses only forecasts for that week. When season
totals contribute, Lineup gain compares one feasible season-total starting lineup
rather than predicting weekly substitutions. With only weekly forecasts, Lineup
gain retains week-by-week lineup optimization.
Missing weeks and unsupported bonus categories remain unavailable. Explicitly
partial forecasts omit unavailable standard stat contributions and show a
tooltip with the omitted categories; derived values retain that qualification.
Draft table cells show plain numbers. FFToday, for example, does not publish
fumbles lost. ESPN's endpoint is undocumented; this integration does not use the
preseason Clay PDF.
In the Draft room, select projection sources in Columns. Projected averages
those sources; lineup gain and VOR use the same selection. Selecting none leaves
forecast values unavailable. Missing provider values are excluded from the
average, not replaced with zero.
All raw stats, including last season's actual points, use your saved league
scoring. Settings offers PPR, Half PPR, and Non-PPR presets with advanced custom
weights; the API schema exposes the same preset values. When your rules differ
from the app's PPR preset, the draft table shows a dimmed PPR reference below
league points for forecasts, lineup gain, VOR, and prior-season actuals. Both
rulesets are calculated directly from eligible evidence; no historical ratio is
applied. This reference is not a claim about a provider’s published scoring totals.
Agents can request `reference_scoring=ppr` on the board API or use
`fff draft --reference-scoring ppr`. Points-only imports must
match the league scoring fingerprint to remain usable after scoring changes.

If a provider stops returning a forecast, its last imported forecast remains until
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
