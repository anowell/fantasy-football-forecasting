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
those sources; select one to see its forecast. Upside appears beside Projected.
Its optimism slider blends the average toward the highest available selected-source
forecast: 0% uses the average, 100% uses the highest. This is an optimistic
scenario, not a measured breakout probability or ceiling. One source gives no
uplift; selecting none leaves both values unavailable. Missing provider values
are excluded from the average, not replaced with zero.
Value-based drafting has a separate Projection basis: the selected-source average,
Upside, or any individual imported source. VOR, VONA and Lineup gain use that basis;
Projected remains the average. An explicit source works independently of the
source checkboxes, and missing values remain unavailable. Opponent projection
policies continue using the ordinary selected-source average. Seasonal upside
Lineup gain uses one lineup of season totals to avoid combining different sources'
weekly highs; it does not model bench insurance or breakout likelihood.
Columns also configures VOR's shared positional baseline: the last starter in a
feasible league-wide lineup (including flex), estimated waiver depth including
bench allocation, or custom positional ranks. VONA compares each player with the
best same-position survivor at your next turn under a selectable opponent policy:
roster needs by projected lineup gain, roster needs by ESPN rank, highest projected
points, highest ESPN rank, or a same-position run stress scenario.
The scenario accounts for snake order and assumes waiting instead of picking now;
it is not an ADP-based probability. Earlier empty history slots are not replayed.
Metric checkboxes are independent; value tooltips identify replacement players
and the VONA scenario details show intervening picks. Record actual draft choices;
opponent simulations are generated automatically from the selected policy and
recomputed as the real draft changes.

ESPN imports also capture separate overall draft ranks; Settings JSON import accepts
the same optional `rankings` array as the CLI. Enable ESPN rank in
Columns and choose the published list: PPR, Standard, Superflex, or Elimination.
Lower ranks mean earlier draft preference, not more projected points or ADP.
The list is not rescored for custom league settings and does not enter the
selected-source projection average. The roster-needs rank policy fills feasible
starting slots before selecting bench players by rank; both rank policies respect
roster limits. Missing ranks remain unavailable and incomplete scenarios are
disclosed. The source metadata identifies format, season and retrieval time.
Ranks are ESPN provider defaults, which can differ from a personal draft queue
or the selected sort in an ESPN league. Re-run `just import-espn 2026` to refresh
forecasts and rankings together.
All raw stats, including last season's actual points, use your saved league
scoring. Settings offers PPR, Half PPR, and Non-PPR presets with advanced custom
weights; the API schema exposes the same preset values. When your rules differ
from the app's PPR preset, the draft table shows a dimmed PPR reference below
league points for forecasts, lineup gain, VOR, VONA and prior-season actuals. Both
rulesets are calculated directly from eligible evidence; no historical ratio is
applied. This reference is not a claim about a provider’s published scoring totals.
Agents can request `reference_scoring=ppr` on the board API or use
`fff draft --reference-scoring ppr`. Points-only imports must
match the league scoring fingerprint to remain usable after scoring changes.
Agent configuration exposes `upside_optimism` (0–1), `show_upside`, and
`value_projection` (`"average"`, `"upside"`, or `{"source":"FFToday"}`).
Use `fff draft --sort upside_points` for upside ordering; JSON includes the
chosen basis, scenario description, and reference-scored upside.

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

Breakout research uses a separate Python environment: create one with
`python3 -m venv .venv-breakout`, then install
`scripts/breakout/requirements.txt` with its pip. Run
`just breakout-research .venv-breakout/bin/python ''` for the first download;
omit the final argument to reproduce from verified local snapshots offline.
`just breakout-check .venv-breakout/bin/python` tests cohort integrity and temporal
separation. Tables, figures, hashes, and runtime measurements are written under
`data/research/breakouts/`; these research outputs do not affect the draft board.
The study and literature ledgers are linked from `runes show fff-33z`.
