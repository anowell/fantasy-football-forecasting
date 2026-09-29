use clap::Args;
use fff::{Action, CommandRequest, Database, LeagueState, Query, Transfer};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    io::Read,
    path::{Path, PathBuf},
};

#[derive(Args, Debug)]
pub struct Common {
    #[arg(long, global = true, default_value = "data/league.json")]
    pub store: PathBuf,
    #[arg(long, global = true)]
    pub json: bool,
    #[arg(long, global = true)]
    pub as_of: Option<i64>,
    #[arg(long, global = true)]
    pub expected_revision: Option<u64>,
    #[arg(long, global = true)]
    pub id: Option<String>,
    #[arg(long, global = true)]
    pub reason: Option<String>,
}

impl Common {
    pub fn request(&self, action: Action, revision: u64) -> CommandRequest {
        CommandRequest {
            id: self.id.clone().unwrap_or_else(|| {
                format!(
                    "cli-{}-{}",
                    std::process::id(),
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_nanos()
                )
            }),
            expected_revision: Some(self.expected_revision.unwrap_or(revision)),
            effective_at: self.as_of.unwrap_or_else(fff::now),
            source: "cli".into(),
            reason: self.reason.clone(),
            action,
        }
    }
    pub fn execute(&self, action: Action) -> fff::Result<LeagueState> {
        let store = fff::store::Store::new(&self.store);
        let revision = store.read()?.state.revision;
        store.execute(self.request(action, revision))
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AnalysisParams {
    pub after: Option<u64>,
    pub season: Option<u16>,
    pub week: Option<u8>,
    pub as_of: Option<i64>,
    pub team: Option<String>,
    pub player: Option<String>,
    pub strategy: Option<String>,
    pub projection_source: Option<String>,
    pub position: Option<String>,
    pub reference_scoring: Option<String>,
    pub sort: Option<String>,
    pub q: Option<String>,
    pub limit: Option<usize>,
    pub through_week: Option<u8>,
    pub horizon: Option<fff::analysis::WaiverHorizon>,
    pub optimism: Option<f64>,
}
impl AnalysisParams {
    pub fn limit(&self) -> fff::Result<usize> {
        let limit = self.limit.unwrap_or(30);
        if !(1..=1000).contains(&limit) {
            return Err(fff::Error::Invalid("limit must be in 1..=1000".into()));
        }
        Ok(limit)
    }
    pub fn query(&self, state: &LeagueState) -> Query {
        Query {
            season: self.season.unwrap_or(state.config.season),
            week: self.week,
            as_of: self.as_of.unwrap_or_else(fff::now),
        }
    }
    pub fn team<'a>(&'a self, state: &'a LeagueState) -> fff::Result<&'a str> {
        self.team
            .as_deref()
            .or(state.config.my_team.as_deref())
            .ok_or_else(|| {
                fff::Error::Invalid("Choose a team with --team or league my_team".into())
            })
    }
}

pub fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> fff::Result<T> {
    let bytes = if path == Path::new("-") {
        let mut bytes = Vec::new();
        std::io::stdin().read_to_end(&mut bytes)?;
        bytes
    } else {
        std::fs::read(path)?
    };
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn transfer(text: &str) -> Result<Transfer, String> {
    let (from_player, to) = text.split_once('=').ok_or("Use FROM/PLAYER=TO")?;
    let (from, player) = team_player(from_player)?;
    if to.is_empty() {
        return Err("Destination team is required".into());
    }
    Ok(Transfer {
        player,
        from,
        to: to.into(),
    })
}

pub fn team_player(text: &str) -> Result<(String, String), String> {
    let (team, player) = text.split_once('/').ok_or("Use TEAM/PLAYER")?;
    if team.is_empty() || player.is_empty() {
        return Err("Use TEAM/PLAYER".into());
    }
    Ok((team.into(), player.into()))
}

pub fn emit<T: Serialize>(value: &T, structured: bool) -> fff::Result<()> {
    let value = serde_json::to_value(value)?;
    if structured {
        println!("{}", serde_json::to_string_pretty(&value)?);
    } else {
        human(&value, 0);
    }
    Ok(())
}

fn human(value: &Value, depth: usize) {
    if human_analysis(value) {
        return;
    }
    match value {
        Value::Array(rows) => {
            if rows.is_empty() {
                println!("No results.");
            }
            for row in rows {
                if human_analysis(row) {
                    continue;
                }
                if let Some(obj) = row.as_object() {
                    let simple = obj
                        .iter()
                        .filter(|(_, v)| !v.is_array() && !v.is_object())
                        .map(|(k, v)| format!("{}: {}", k.replace('_', " "), scalar(v)))
                        .collect::<Vec<_>>();
                    println!("{}{}", "  ".repeat(depth), simple.join("  ·  "));
                    for (key, nested) in obj.iter().filter(|(_, v)| v.is_array() || v.is_object()) {
                        println!("{}{}", "  ".repeat(depth + 1), key.replace('_', " "));
                        human(nested, depth + 2);
                    }
                } else {
                    human(row, depth);
                }
            }
        }
        Value::Object(obj) => {
            for (key, child) in obj {
                if child.is_array() || child.is_object() {
                    println!("{}{}", "  ".repeat(depth), key.replace('_', " "));
                    human(child, depth + 1);
                } else {
                    println!(
                        "{}{}: {}",
                        "  ".repeat(depth),
                        key.replace('_', " "),
                        scalar(child)
                    );
                }
            }
        }
        _ => println!("{}{}", "  ".repeat(depth), scalar(value)),
    }
}
fn scalar(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => "—".into(),
        Value::Number(n) if n.is_f64() => format!("{:.2}", n.as_f64().unwrap_or_default()),
        _ => value.to_string(),
    }
}

pub fn fail(error: fff::Error, structured: bool) -> ! {
    let code = match &error {
        fff::Error::Conflict { .. } => "revision_conflict",
        fff::Error::Io(_) => "store_error",
        _ => "invalid_request",
    };
    if structured {
        eprintln!(
            "{}",
            json!({"error":{"code":code, "message":error.to_string()}})
        );
    } else {
        eprintln!("Error: {error}");
    }
    std::process::exit(1)
}

pub fn schema() -> Value {
    let scoring_presets = [("non-ppr", "Non-PPR", 0.0), ("half-ppr", "Half PPR", 0.5), ("ppr", "PPR", 1.0)]
        .map(|(id, label, receptions)| json!({"id":id,"label":label,"scoring":fff::Scoring {receptions,..Default::default()}}));
    json!({
        "schema_version":1,
        "endpoints": [
            {"method":"GET","path":"/api/snapshot","response":"LeagueState with evidence and rankings omitted (empty arrays); use /api/export for raw data"}, {"method":"GET","path":"/api/export","response":"complete Database"}, {"method":"GET","path":"/api/events","query":["after"],"response":"Compact events; import arrays empty, player_count/evidence_count and summary included. Full canonical history: /api/export"},
            {"method":"GET","path":"/api/search","query":["q"]}, {"method":"GET","path":"/api/strategies"}, {"method":"GET","path":"/api/issues"},
            {"method":"GET","path":"/api/data/sources","query":["season","week","as_of"],"response":"SourceReport: revision, as_of, sources grouped by source/kind/season with weeks, players, records, earliest_known_at, latest_known_at, latest_effective_at. Omitted season includes all seasons. Counts include eligible revisions and unscoreable rows."},
            {"method":"GET","path":"/api/analysis/view","query":["season","week","as_of"]},
            {"method":"GET","path":"/api/analysis/board","query":["season","week","as_of","team","strategy","projection_source","sort","reference_scoring"]},
            {"method":"GET","path":"/api/sync/espn","response":"Local ESPN sync status and last successful observation; credentials never returned"},
            {"method":"POST","path":"/api/sync/espn","response":"Read-only ESPN fetch and atomic local roster reconciliation; private leagues need local ESPN_SWID/ESPN_S2"},
            {"method":"GET","path":"/api/analysis/decisions","query":["season","week","as_of","team"]},
            {"method":"GET","path":"/api/analysis/team","query":["season","week","as_of","team"]},
            {"method":"GET","path":"/api/analysis/markets","query":["season","week"],"response":"Observed ESPN game markets: opening/latest totals, signed home spread, moneylines, implied game points, provider and fetch time. Five-minute cache, stale last-good data on failure; no projection adjustment or historical as_of support."},
            {"method":"GET","path":"/api/analysis/player","query":["season","week","as_of","player"]},
            {"method":"GET","path":"/api/analysis/waivers","query":["season","week","as_of","team","limit","through_week","horizon","optimism","projection_source","position"]},
            {"method":"GET","path":"/api/analysis/trades","query":["season","week","as_of","team","strategy","limit"]},
            {"method":"GET","path":"/api/analysis/opponent","query":["season","week","as_of","team"]},
            {"method":"POST","path":"/api/analysis/trade","body":{"team":"string","transfers":[{"player":"id","from":"team","to":"team"}],"query":{"season":2026,"week":1,"as_of":0}}},
            {"method":"POST","path":"/api/analysis/replay","body":{"team":"string","queries":[]}},
            {"method":"POST","path":"/api/commands","body":"CommandRequest"}, {"method":"GET","path":"/api/schema"}
        ],
        "batch_operations":["configure","import","import_rankings","add","drop","set_slot","set_reserve","trade"],
        "command_request":{"id":"unique retry-stable string","expected_revision":"optional integer, conflicts return HTTP 409","effective_at":"Unix UTC seconds","source":"string","reason":"optional string","action":"tagged action object"},
        "actions":[
            {"action":"configure","config":"LeagueConfig"}, {"action":"import","players":[],"evidence":[]}, {"action":"import_rankings","rankings":[]},
            {"action":"create_team","id":"team","name":"Team name"}, {"action":"remove_team","team":"team"},
            {"action":"add","team":"team","player":"canonical ID or current shorthand","slot":null,"source":"waivers"},
            {"action":"drop","team":"team","player":"id"}, {"action":"set_slot","team":"team","player":"id","slot":null},
            {"action":"set_reserve","team":"team","player":"id","reserve":true},
            {"action":"trade","transfers":[{"player":"id","from":"team","to":"other"}]},
            {"action":"batch","actions":[{"action":"drop","team":"team","player":"outgoing"},{"action":"add","team":"team","player":"incoming","slot":null,"source":"waivers"}]},
            {"action":"draft","team":"team","player":"id","pick":null},
            {"action":"insert_draft_slot","pick":1}, {"action":"remove_draft_slot","pick":1}, {"action":"move_pick","from":1,"to":2},
            {"action":"correct_pick","pick":1,"team":"team","player":"id"}, {"action":"remove_pick","pick":1}
        ],
        "reserve":"LeagueConfig.reserve_slots defaults to 0. RosterEntry.reserve defaults to false. Reserve players remain owned, consume reserve capacity instead of active capacity, and cannot start or enter optimized lineups. set_reserve clears the starter slot; activate with reserve=false before set_slot. Atomic batches validate final capacities. Trades preserve reserve placement; reserve-asset trade analysis requires a separate activation scenario. CLI: fffmgr reserve TEAM/PLAYER; fffmgr activate TEAM/PLAYER.",
        "draft_repairs":"insert_draft_slot shifts occupied picks at/after pick later; remove_draft_slot deletes the occupant and shifts later picks earlier; move_pick moves to a hole or swaps occupants. All require draft unlocked and indices 1–10000. Affected pick teams follow the draft schedule; subsequent roster acquisitions and drops are preserved. remove_pick only clears a slot. correct_pick assigns a player to a slot.",
        "projection_columns":"LeagueConfig.projection_columns controls visible provider columns, the Projected average, the Upside scenario, ordinary team/player forecasts and moves. Draft VOR, VONA and lineup gain use the independent value_projection setting. null selects all imported sources; [] selects none and forecasts are unavailable; a name array selects exactly those sources. Missing or unscoreable player/source values are excluded from the mean, never replaced with zero or an unselected provider. Analysis-column visibility remains presentation-only.",
        "bench_upside":{"config":"upside_optimism: finite number 0..1 (default 0.5); show_upside: boolean (default true, presentation only).", "formula":"Upside = mean + upside_optimism * (maximum - mean), over usable selected-source forecasts. Zero is consensus; one is the highest selected forecast. One source gives no uplift; none gives null. This is an optimistic scenario, not calibrated probability, confidence, percentile or a learned breakout multiplier.", "board":"upside_points and reference_upside_points are independent of value_projection. sort=upside_points / fff draft --sort upside_points sorts descending, unknown last. value_projected_points exposes the input used by draft value metrics. upside_basis describes the scenario."},
        "value_based_drafting":{"value_projection":"average (default), upside, or {source: provider_name}. Average and upside use projection_columns; an explicit source is usable even if its comparison column is hidden. Missing source values stay unknown; no fallback. This controls draft VOR, VONA and lineup gain, not Projected, ordinary team/player projections or waiver/trade analysis. Opponent projection policies always use the ordinary selected-source average; survivor comparisons use the chosen value basis.","vor_baseline":["last_starter","waiver"],"vor_depth_overrides":"Map uppercase position to positive positional rank. Overrides either default; missing rank remains unknown.","last_starter":"Shared positional cutoff from highest-valued feasible league-wide starter allocation, including flex and position limits; rostered players remain in the pool.","waiver":"First position rank beyond estimated starter-plus-bench depth. Bench capacity is allocated proportionally to feasible starter demand, capped by position limits.","vona_model":["roster_marginal","roster_needs_espn_rank","projected","espn_rank","same_position_run"],"vona":"Conditional wait scenario: skip your current turn; simulate intervening scheduled picks from the next append cursor (historical holes remain empty) to your next turn, respecting snake, recorded slots, capacity and position limits. Off-clock includes the current opponent. Compare with the best same-position survivor. A surviving leader has zero urgency. No ADP/probability inferred."},
        "projection_selection":"DraftBoard and AnalysisMeta.selected_projection_sources report the configured source selection; visible_projection_sources lists selected sources present at the cutoff. All provider metadata and source_projections remain available for source selection. Source selection never filters actuals. The board query projection_source sorts by a comparison column and does not change the configured source selection.",
        "espn_rank":{"config":"espn_rank_format: ppr (default), standard, superflex or elimination. This is ESPN's pre-draft overall ordinal, not ADP, weekly expert rank or fantasy points. It is independent of league scoring and projection-source selection.","import":"fff data import accepts rankings[] beside players[] and evidence[], atomically. Each row: player_id, season, source='ESPN draft rankings', format, rank (1–10000), known_at, effective_at. Rankings have a pre_draft season horizon; no weekly rank is inferred. Both timestamps must satisfy the query cutoff; the import event must also have been known.","board":"Rows expose espn_rank, espn_rank_known_at and espn_rank_effective_at. Board espn_rank_source identifies format, season, horizon, raw field, source URL and freshness even when the rank column is hidden. sort=espn_rank / fff draft --sort espn_rank sorts ascending with unknown ranks last. analysis_columns may include espn_rank for column visibility.","rank_policy":"espn_rank chooses the best legal ranked candidate. roster_needs_espn_rank first prioritizes increasing feasible starter coverage by eligibility alone, then rank; it fills configured DST/K starter slots before bench depth. Ranked candidates need no points. Missing ranks are excluded; if the scenario runs out of legal ranked choices, VONA is unknown rather than simulating a pass. Reference scoring reuses the same ranking list; ranks are never transformed arithmetically."},
        "last_season_points":"Board last_season is the previous year. Rows include last_season_points and last_season_covered_weeks from that full season's actuals, independent of the current query week. Latest eligible known/effective/source revision wins per player/week; league scoring applies. Unknown totals remain null; partial totals retain coverage. Use sort=last_season_points or fff draft --sort last_season_points.",
        "reference_scoring":"Optional board query reference_scoring=ppr|half-ppr|non-ppr (CLI --reference-scoring) adds reference_projected_points, reference_upside_points, reference_scores and last_season_reference_points. Every score is recomputed using the same evidence, selected source, roster and cutoff under the full reference preset, including replacement pools and feasible lineups. Primary ordering stays in league scoring. Equal full scoring rules skip comparison and return reference_scoring=null. Unavailable categories and mismatched scoring-bound points remain unavailable. These are app-calculated references, not provider-published totals or historical ratios.",
        "scoring_presets": scoring_presets,
        "batch_limits":"1–100 import/import_rankings/add/drop/set_slot/set_reserve/trade actions; final roster is validated atomically",
        "roster_slots":"slot=null means bench or reserve according to reserve flag. Active capacity is starters plus bench_slots; reserve capacity is reserve_slots; draft picks begin unassigned. Locked starter assignments enforce eligibility and one player per slot.",
        "default_config":fff::LeagueConfig::default(),
        "import_example":{"players":[{"id":"00-example","name":"Example Player","nfl_team":"SEA","number":32,"position":"RB","status":"active","bye_week":9}],"evidence":[{"player_id":"00-example","season":2026,"week":1,"kind":"projection","source":"your-provider","known_at":1788652800_i64,"effective_at":1788652800_i64,"stats":{"rushing_yards":75.0,"rushing_tds":0.5},"points":null,"opportunity":15.0,"unavailable_stats":[]}]},
        "stat_fields":fff::StatLine::schema(),
        "unavailable_stats":"List StatLine field names the provider cannot supply. Analysis rejects scoring that needs unavailable components; missing data is not zero.",
        "estimated_stats":"Explicit partial projection estimates may list known zero-valued raw-stat fields in estimated_stats. Their omitted contributions are treated as zero and disclosed when the current scoring weight is nonzero. Actuals and supplied-point rows cannot use this flag. unavailable_stats remains a hard scoring block. Board player projected_estimated_stats lists local omissions; board estimated_stats lists omissions affecting replacement and lineup comparisons. Reference scoring has separate omission arrays.",
        "projection_horizons":"Evidence.week=null explicitly means a full-season projection; numeric weeks 1–22 remain weekly and actuals require a numeric week. Season queries prefer each player's latest seasonal row per source, otherwise sum that source's available weekly rows; seasonal rows are never added to their weekly rows or divided into fabricated weeks. If selected evidence includes season totals, all candidate lineup gains use one season-total starter proxy, not a weekly simulation. Weekly queries and replay ignore season totals. SourceProjection.horizon identifies season_total or weekly; season coverage counts are null, not zero. SourceSummary.season_total_records counts seasonal rows separately from its numeric weeks array.",
        "waiver_context":"candidates has one row per available player with weekly forecasts, including zero/negative/unknown gain; alternatives holds other drop packages for displayed players; total_candidates is the unique count before limit. weekly.conditional_gain explicitly assumes weekly.missing_forecast_players sit and never qualifies a recommendation. position=QB|RB|WR|TE|K|DST filters candidates before limit. recommendations contains up to three distinct positions before candidate truncation, requires known nonnegative current gain and positive start/bye/backup lift without modeled cover loss. weekly.projected is the candidate forecast and weekly.starts its optimized role, both under selected optimism; gain is team starting-total change. backup_gain/loss are the best/worst additional lift if a named current starter is absent, beyond normal gain. Recent opportunities are carries+targets, not QB pass attempts. missing_forecast_players lists roster players preventing complete comparisons. No market boost is inferred.",
        "roster_contribution":"decisions.weekly_contributions separates forecast, optimized starts, marginal points lost if removed and named bye coverage. Unknown competing forecasts leave starts/contribution null. recorded_slot is a saved assignment, not a confirmed submission for the target week. Reserve players remain excluded.",
        "withdrawn":"Projection withdrawals have withdrawn=true and no points, stats, opportunity or stat annotations. Latest withdrawal suppresses older rows for that source/player/horizon; historical cutoffs still see the earlier forecast.",
        "source_summary":"fff data sources [--season YEAR] [--week WEEK] [--as-of UNIX]. known_at records evidence availability/import time; effective_at records projection issue/valid-from time or actual observation time. Both must be at or before the cutoff. Player counts are distinct; record counts include revisions. Timestamps do not imply a provider publication date.",
        "bonus_counts":"Bonus fields are explicit counts for actuals and expected counts/probabilities for projections. Never apply yardage thresholds to mean projected yards. Long-TD counts use inclusive league thresholds.",
        "raw_quickstart":{"export":"fff --json data export > league.json","duckdb":"SELECT p.key AS player_id, p.value FROM read_json_auto('league.json', maximum_object_size=268435456) AS db, LATERAL json_each(to_json(db.state.players)) AS p;","keys":{"players":"canonical provider ID","evidence":"player_id + season + week + kind + source + known_at","events":"revision, unique command id"},"time":"All times are Unix UTC seconds. known_at is when evidence was available; projection effective_at is its issue/valid-from time, not future kickoff. Actual effective_at is the observed event time. Exported corrected actuals do not prove historical availability.","points":"points must already use this league's scoring. Prefer stats for rescoring; never import ranking/ECR as points."}
    })
}

pub fn state_at(db: &Database, at: Option<i64>) -> fff::Result<LeagueState> {
    match at {
        Some(at) => fff::engine::snapshot(db, at),
        None => Ok(db.state.clone()),
    }
}

pub fn read_operation(
    db: &Database,
    operation: &str,
    params: &AnalysisParams,
) -> fff::Result<Value> {
    if operation == "events" {
        return Ok(serde_json::to_value(&db.events)?);
    }
    if operation == "strategies" {
        return Ok(serde_json::to_value(fff::analysis::strategies())?);
    }
    let state = state_at(db, params.as_of)?;
    let query = params.query(&state);
    let result = match operation {
        "sources" => serde_json::to_value(fff::sources::data_sources(
            &state,
            params.season,
            params.week,
            query.as_of,
        ))?,
        "snapshot" => serde_json::to_value(&state)?,
        "issues" => serde_json::to_value(fff::engine::issues(&state))?,
        "search" => serde_json::to_value(fff::engine::search(
            &state,
            params.q.as_deref().unwrap_or(""),
        ))?,
        "view" => {
            let rows = state
                .players
                .keys()
                .map(|player| fff::analysis::player_analysis(&state, player, &query))
                .collect::<fff::Result<Vec<_>>>()?;
            serde_json::to_value(rows)?
        }
        "board" => {
            let mut board = if let Some(preset) = &params.reference_scoring {
                fff::analysis::draft_board_comparison(
                    &state,
                    params.team(&state)?,
                    &query,
                    preset,
                    &fff::analysis::StrategyRegistry::default(),
                )?
            } else {
                fff::analysis::draft_board(&state, params.team(&state)?, &query)?
            };
            if usize::from(params.strategy.is_some())
                + usize::from(params.projection_source.is_some())
                + usize::from(params.sort.is_some())
                > 1
            {
                return Err(fff::Error::Invalid(
                    "Choose one of strategy, projection_source, or sort".into(),
                ));
            }
            if let Some(sort) = &params.sort {
                match sort.as_str() {
                    "upside_points" => board.players.sort_by(|a, b| {
                        b.upside_points
                            .partial_cmp(&a.upside_points)
                            .unwrap_or(std::cmp::Ordering::Equal)
                            .then(a.player.id.cmp(&b.player.id))
                    }),
                    "last_season_points" => board.players.sort_by(|a, b| {
                        b.last_season_points
                            .partial_cmp(&a.last_season_points)
                            .unwrap_or(std::cmp::Ordering::Equal)
                            .then(a.player.id.cmp(&b.player.id))
                    }),
                    "espn_rank" => board.players.sort_by(|a, b| {
                        a.espn_rank
                            .unwrap_or(u32::MAX)
                            .cmp(&b.espn_rank.unwrap_or(u32::MAX))
                            .then(a.player.id.cmp(&b.player.id))
                    }),
                    _ => return Err(fff::Error::Invalid(format!("Unknown board sort {sort}"))),
                }
            }
            if let Some(source) = &params.projection_source {
                if !board.projection_sources.iter().any(|s| &s.source == source) {
                    return Err(fff::Error::Invalid(format!(
                        "Unknown projection source {source}"
                    )));
                }
                board.players.sort_by(|a, b| {
                    let score = |row: &fff::analysis::DraftRow| {
                        row.source_projections
                            .iter()
                            .find(|p| &p.source == source)
                            .and_then(|p| p.points)
                    };
                    score(b)
                        .partial_cmp(&score(a))
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then(a.player.id.cmp(&b.player.id))
                });
            }
            if let Some(strategy) = &params.strategy {
                if !board.strategies.iter().any(|s| &s.id == strategy) {
                    return Err(fff::Error::Invalid(format!("Unknown strategy {strategy}")));
                }
                board.players.sort_by(|a, b| {
                    let score = |r: &fff::analysis::DraftRow| {
                        r.scores
                            .iter()
                            .find(|s| &s.strategy == strategy)
                            .and_then(|s| s.value)
                    };
                    score(b)
                        .partial_cmp(&score(a))
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then(a.player.id.cmp(&b.player.id))
                });
            }
            serde_json::to_value(board)?
        }
        "decisions" => serde_json::to_value(fff::inseason::decisions(
            &state,
            params.team(&state)?,
            &query,
        )?)?,
        "team" => serde_json::to_value(fff::analysis::team_analysis(
            &state,
            params.team(&state)?,
            &query,
        )?)?,
        "player" => {
            let identity = params
                .player
                .as_deref()
                .ok_or_else(|| fff::Error::Invalid("Player is required".into()))?;
            let id = fff::engine::resolve_player(&state, identity)?;
            serde_json::to_value(fff::analysis::player_analysis(&state, &id, &query)?)?
        }
        "waivers" => serde_json::to_value(fff::analysis::waiver_outlook(
            &state,
            params.team(&state)?,
            &query,
            &fff::analysis::WaiverOptions {
                through_week: params
                    .through_week
                    .unwrap_or(17.max(query.week.unwrap_or(1))),
                horizon: params.horizon.unwrap_or_default(),
                optimism: params.optimism.unwrap_or(0.),
                limit: params.limit()?,
                projection_source: params.projection_source.clone(),
                position: params.position.clone(),
            },
        )?)?,
        "trades" => {
            let strategy = params
                .strategy
                .as_deref()
                .or_else(|| state.config.strategies.first().map(String::as_str))
                .unwrap_or("projected");
            serde_json::to_value(fff::analysis::search_trades_with_strategy(
                &state,
                params.team(&state)?,
                &query,
                strategy,
                params.limit()?,
            )?)?
        }
        "opponent" => serde_json::to_value(fff::analysis::opponent_profile(
            db,
            params.team(&state)?,
            &query,
        )?)?,
        _ => {
            return Err(fff::Error::Invalid(format!(
                "Unknown read operation {operation}"
            )))
        }
    };
    Ok(result)
}

pub fn trade_operation(
    db: &Database,
    team: &str,
    transfers: &[Transfer],
    query: &Query,
) -> fff::Result<Value> {
    let state = state_at(db, Some(query.as_of))?;
    if !state.config.teams.iter().any(|t| t.id == team) {
        return Err(fff::Error::Invalid(format!("Unknown team {team}")));
    }
    let transfers = transfers
        .iter()
        .map(|t| {
            Ok(Transfer {
                player: fff::engine::resolve_player(&state, &t.player)?,
                from: t.from.clone(),
                to: t.to.clone(),
            })
        })
        .collect::<fff::Result<Vec<_>>>()?;
    Ok(serde_json::to_value(fff::analysis::evaluate_trade(
        &state, &transfers, query,
    )?)?)
}

pub fn replay_operation(db: &Database, team: &str, queries: &[Query]) -> fff::Result<Value> {
    Ok(serde_json::to_value(fff::replay::replay(
        db, team, queries,
    )?)?)
}

fn human_analysis(value: &Value) -> bool {
    if let Some(candidates) = value.get("candidates").and_then(Value::as_array) {
        println!(
            "Waivers · week {} through {} · ranking {} · optimism {}",
            scalar(&value["week"]),
            scalar(&value["through_week"]),
            scalar(&value["horizon"]),
            scalar(&value["optimism"])
        );
        println!(
            "{} of {} available players",
            candidates.len(),
            scalar(&value["total_candidates"])
        );
        println!("Add / drop                         This week     Later weeks     Remaining     Coverage");
        for candidate in candidates {
            println!(
                "{} / {}     {}     {}     {}     {}/{}",
                scalar(&candidate["add"]),
                scalar(&candidate["drop"]),
                scalar(&candidate["this_week_gain"]),
                scalar(&candidate["later_weeks_gain"]),
                scalar(&candidate["remaining_gain"]),
                scalar(&candidate["covered_weeks"]),
                scalar(&candidate["total_weeks"])
            );
            println!("  Forecast {} · recent {} pts / {} carries+targets · {} · backup extra {} ({}), loss {} ({})",
                scalar(&candidate["projected"]), scalar(&candidate["recent_average"]), scalar(&candidate["recent_opportunities"]),
                scalar(&candidate["recommendation_reason"]), scalar(&candidate["backup_gain"]), scalar(&candidate["backup_for"]),
                scalar(&candidate["backup_loss"]), scalar(&candidate["backup_loss_for"]));
            let current = &candidate["weekly"][0];
            if candidate["this_week_gain"].is_null() && current["conditional_gain"].is_number() {
                println!(
                    "  Conditional lift {} if these unprojected players sit: {}",
                    scalar(&current["conditional_gain"]),
                    current["missing_forecast_players"]
                );
            }
            if let Some(alternatives) = value["alternatives"].as_array() {
                for alternative in alternatives
                    .iter()
                    .filter(|row| row["add"] == candidate["add"])
                {
                    println!(
                        "  Alternative drop {}: weekly lift {}",
                        scalar(&alternative["drop"]),
                        scalar(&alternative["this_week_gain"])
                    );
                }
            }
        }
        if candidates.is_empty() {
            println!("No available players have usable weekly forecasts in the selected scope.");
        }
        if let Some(warnings) = value["warnings"].as_array() {
            for warning in warnings {
                println!("{}", scalar(warning));
            }
        }
        return true;
    }
    if let Some(sources) = value.get("sources").and_then(Value::as_array) {
        println!(
            "Imported sources · cutoff {} · revision {}",
            scalar(&value["as_of"]),
            scalar(&value["revision"])
        );
        if sources.is_empty() {
            println!("No imported evidence was available at this cutoff.");
        }
        for source in sources {
            let weeks = source["weeks"]
                .as_array()
                .map(|weeks| weeks.iter().map(scalar).collect::<Vec<_>>().join(", "))
                .unwrap_or_default();
            println!(
                "{} · {} · season {} · weeks {} · {} players · {} records",
                scalar(&source["source"]),
                scalar(&source["kind"]),
                scalar(&source["season"]),
                weeks,
                scalar(&source["players"]),
                scalar(&source["records"])
            );
            println!(
                "  First/last known: {} / {} · latest effective: {}",
                scalar(&source["earliest_known_at"]),
                scalar(&source["latest_known_at"]),
                scalar(&source["latest_effective_at"])
            );
            println!(
                "  {} · {} season-total rows",
                scalar(&source["scoring_basis"]),
                scalar(&source["season_total_records"])
            );
            if source["estimated_stats"]
                .as_array()
                .is_some_and(|fields| !fields.is_empty())
            {
                println!(
                    "  Partial estimate: omitted stat contributions are zero for {}.",
                    source["estimated_stats"]
                );
            }
        }
        println!("Times are Unix UTC seconds. Known means evidence availability/import; effective means projection valid-from or actual observation. Records include revisions and unscoreable rows.");
        return true;
    }
    if value.get("revision").is_some() && value.get("config").is_some() {
        println!(
            "Saved revision {} · {} players · {} roster entries.",
            value["revision"],
            value["players"].as_object().map_or(0, |x| x.len()),
            value["rosters"].as_array().map_or(0, |x| x.len())
        );
        return true;
    }
    if let Some(rows) = value.as_array() {
        if rows
            .first()
            .is_some_and(|r| r.get("player").is_some() || r.get("nfl_team").is_some())
        {
            player_table(rows);
            return true;
        }
        if rows.first().is_some_and(|r| r.get("add").is_some()) {
            println!("{:<20} {:<20} {:>10}", "ADD", "DROP", "GAIN");
            for row in rows {
                println!(
                    "{:<20} {:<20} {:>10}",
                    scalar(&row["add"]),
                    scalar(&row["drop"]),
                    scalar(&row["projected_gain"])
                );
                show_strategy_gains(&row["strategy_gains"]);
                println!("  {}", scalar(&row["explanation"]));
            }
            return true;
        }
        if rows.first().is_some_and(|r| r.get("recorded_at").is_some()) {
            for row in rows {
                println!(
                    "r{}  {}  {}  {}",
                    row["revision"],
                    scalar(&row["action"]["action"]),
                    scalar(&row["source"]),
                    scalar(&row["effective_at"])
                );
            }
            return true;
        }
    }
    if value.get("teams").is_some() && value.get("transfers").is_some() {
        if let Some(transfers) = value["transfers"].as_array() {
            for transfer in transfers {
                println!(
                    "{}: {} → {}",
                    scalar(&transfer["player"]),
                    scalar(&transfer["from"]),
                    scalar(&transfer["to"])
                );
            }
        }
        if let Some(teams) = value["teams"].as_array() {
            for team in teams {
                println!(
                    "{}  {} → {} starting points ({:+.2})",
                    scalar(&team["team_id"]),
                    scalar(&team["before_points"]),
                    scalar(&team["after_points"]),
                    team["projected_gain"].as_f64().unwrap_or_default()
                );
                show_strategy_gains(&team["strategy_gains"]);
            }
        }
        lines(&value["warnings"]);
        return true;
    }
    if let Some(players) = value.get("players").and_then(Value::as_array) {
        if value.get("meta").is_some() {
            println!(
                "{} · season {} · week {}",
                scalar(&value["team_id"]),
                scalar(&value["meta"]["season"]),
                scalar(&value["meta"]["week"])
            );
            if value["season_total_starting_points"].is_number() {
                println!("Season-total starter proxy: {} · one feasible lineup; weekly performance is not simulated.", scalar(&value["season_total_starting_points"]));
            } else if value.get("projected_starting_points").is_some() {
                println!(
                    "Projected starting points: {}",
                    scalar(&value["projected_starting_points"])
                );
            }
            if let Some(season) = value.get("last_season") {
                println!("Last-season points: {season} actuals, rescored with league rules; coverage is known weeks.");
            }
            let selected = value["meta"]["selected_projection_sources"]
                .as_array()
                .map(|sources| {
                    if sources.is_empty() {
                        "None selected".into()
                    } else {
                        sources.iter().map(scalar).collect::<Vec<_>>().join(", ")
                    }
                })
                .unwrap_or_else(|| "All imported sources".into());
            println!("Projection sources: {selected} · equal-weight average of available selected values");
            if value.get("value_projection").is_some() {
                let basis = match value["value_projection"].as_str() {
                    Some("average") => "Selected-source average".to_owned(),
                    Some("upside") => "Upside".to_owned(),
                    _ => scalar(&value["value_projection"]["source"]),
                };
                println!("Draft value basis: {basis} · applies to VOR, VONA and Lineup gain");
                println!("Upside: {}", scalar(&value["upside_basis"]));
            }
            if value["espn_rank_source"].is_object() {
                let ranks = &value["espn_rank_source"];
                println!("ESPN rank: {} · pre-draft season {} · {} ranked players · latest known {} · independent of league scoring", scalar(&ranks["format"]), scalar(&ranks["season"]), scalar(&ranks["players"]), scalar(&ranks["latest_known_at"]));
            }
            if let Some(baselines) = value["vor_baselines"].as_array() {
                println!("VOR baselines (shared league-wide cutoffs):");
                for baseline in baselines {
                    println!(
                        "  {} rank {} · {} · {} points · {}",
                        scalar(&baseline["position"]),
                        scalar(&baseline["rank"]),
                        scalar(&baseline["player_id"]),
                        scalar(&baseline["points"]),
                        scalar(&baseline["basis"])
                    );
                }
                let vona = &value["vona"];
                println!(
                    "VONA: {} · current pick {} → next pick {} · {} intervening picks",
                    scalar(&vona["model"]),
                    scalar(&vona["current_pick"]),
                    scalar(&vona["next_pick"]),
                    vona["intervening_picks"].as_array().map_or(0, Vec::len)
                );
                println!("{}", scalar(&vona["assumption"]));
                lines(&vona["warnings"]);
            }
            let sources = value["visible_projection_sources"]
                .as_array()
                .map(|sources| sources.iter().filter_map(Value::as_str).collect::<Vec<_>>())
                .unwrap_or_default();
            if value["reference_scoring"].is_object() {
                println!(
                    "Reference: {} · {}",
                    scalar(&value["reference_scoring"]["label"]),
                    scalar(&value["reference_scoring"]["basis"])
                );
            }
            player_table_with_sources(players, &sources);
            if !sources.is_empty() {
                println!("* Partial weekly coverage; missing points are unavailable. Selected sources control Projected and Upside; draft value metrics use their configured projection basis.");
                if let Some(metadata) = value["projection_sources"].as_array() {
                    for source in metadata.iter().filter(|source| {
                        source["horizons"].as_array().is_some_and(|horizons| {
                            horizons.iter().any(|horizon| horizon == "season_total")
                        })
                    }) {
                        println!("  {} includes explicit season totals; no weekly allocation is inferred.", scalar(&source["source"]));
                    }
                }
            }
            if let Some(lineups) = value["lineups"].as_array() {
                for lineup in lineups {
                    println!(
                        "Week {} lineup · {} points{}",
                        lineup["week"],
                        scalar(&lineup["projected_points"]),
                        if lineup["complete"] == true {
                            ""
                        } else {
                            " · incomplete"
                        }
                    );
                    if let Some(starters) = lineup["starters"].as_array() {
                        for slot in starters {
                            println!(
                                "  {:<8} {:<22} {:>8}",
                                scalar(&slot["slot"]),
                                scalar(&slot["player_id"]),
                                scalar(&slot["projected_points"])
                            );
                        }
                    }
                }
            }
            lines(&value["signals"]);
            meta_line(&value["meta"]);
            return true;
        }
    }
    if value.get("player").is_some() && value.get("weeks").is_some() {
        player_table(std::slice::from_ref(value));
        println!(
            "{:<8} {:>12} {:>12} {:>12}",
            "WEEK", "PROJECTED", "ACTUAL", "DIFFERENCE"
        );
        if let Some(weeks) = value["weeks"].as_array() {
            for week in weeks {
                println!(
                    "{:<8} {:>12} {:>12} {:>12}",
                    scalar(&week["week"]),
                    scalar(&week["projected"]),
                    scalar(&week["actual"]),
                    scalar(&week["actual_minus_projected"])
                );
            }
        }
        lines(&value["signals"]);
        meta_line(&value["meta"]);
        return true;
    }
    false
}
fn player_table(rows: &[Value]) {
    player_table_with_sources(rows, &[]);
}

fn player_table_with_sources(rows: &[Value], sources: &[&str]) {
    let board = rows.first().is_some_and(|row| row.get("scores").is_some());
    let scored = rows
        .first()
        .is_some_and(|row| row.get("projected_points").is_some());
    let actual = rows
        .first()
        .is_some_and(|row| row.get("actual_points").is_some());
    let roster = rows.first().is_some_and(|row| row.get("slot").is_some());
    let mut header = format!("{:<25} {:<18} {:<5} {:<5}", "PLAYER", "ID", "TEAM", "POS");
    if scored {
        header.push_str(&format!(" {:>10}", "PROJECTED"));
        if board {
            header.push_str(&format!(" {:>10}", "UPSIDE"));
        }
        header.push_str(&format!(" {:>10}", "RECENT"));
    }
    if actual {
        header.push_str(&format!(" {:>10}", "ACTUAL"));
    }
    if board {
        header
            .push_str("  ESPN RANK       VOR      VONA   MARGINAL  LAST YEAR  WEEKS  OWNER / PICK");
    }
    if roster {
        header.push_str("  SLOT          SOURCE");
    }
    for source in sources {
        header.push_str(&format!("  {source:>14}"));
    }
    println!("{header}");
    for row in rows {
        let player = row.get("player").unwrap_or(row);
        let id = match (player["nfl_team"].as_str(), player["number"].as_u64()) {
            (Some(team), Some(number)) => format!("{}{number}", team.to_lowercase()),
            _ => scalar(&player["id"]),
        };
        let mut line = format!(
            "{:<25} {:<18} {:<5} {:<5}",
            scalar(&player["name"]),
            id,
            scalar(&player["nfl_team"]),
            scalar(&player["position"])
        );
        if scored {
            line.push_str(&format!(
                " {:>10}",
                estimate_scalar(&row["projected_points"], &row["projected_estimated_stats"])
            ));
            if board {
                line.push_str(&format!(" {:>10}", scalar(&row["upside_points"])));
            }
            line.push_str(&format!(" {:>10}", scalar(&row["recent_points"])));
        }
        if actual {
            line.push_str(&format!(" {:>10}", scalar(&row["actual_points"])));
        }
        if board {
            let score = |id: &str| {
                row["scores"]
                    .as_array()
                    .and_then(|scores| scores.iter().find(|s| s["strategy"] == id))
                    .map(score_scalar)
                    .unwrap_or_else(|| "—".into())
            };
            line.push_str(&format!(
                " {:>10} {:>9} {:>9} {:>10} {:>10} {:>6}  {} / {}",
                scalar(&row["espn_rank"]),
                score("vor"),
                score("vona"),
                score("roster_marginal"),
                scalar(&row["last_season_points"]),
                scalar(&row["last_season_covered_weeks"]),
                scalar(&row["owner"]),
                scalar(&row["pick"])
            ));
        }
        if roster {
            line.push_str(&format!(
                "  {:<13} {}",
                if row["reserve"].as_bool() == Some(true) {
                    "reserve"
                } else {
                    row["slot"].as_str().unwrap_or("bench")
                },
                scalar(&row["source"])
            ));
        }
        for source in sources {
            let entry = row["source_projections"]
                .as_array()
                .and_then(|projections| projections.iter().find(|p| p["source"] == *source));
            let points = entry
                .map(|p| {
                    let partial = p["points"].is_number()
                        && p["covered_weeks"].as_u64() < p["expected_weeks"].as_u64();
                    format!(
                        "{}{}",
                        estimate_scalar(&p["points"], &p["estimated_stats"]),
                        if partial { "*" } else { "" }
                    )
                })
                .unwrap_or_else(|| "—".into());
            line.push_str(&format!("  {points:>14}"));
        }
        println!("{line}");
        if row["reference_scores"]
            .as_array()
            .is_some_and(|scores| !scores.is_empty())
        {
            let reference_score = |id: &str| {
                row["reference_scores"]
                    .as_array()
                    .and_then(|scores| scores.iter().find(|score| score["strategy"] == id))
                    .map(score_scalar)
                    .unwrap_or_else(|| "—".into())
            };
            println!(
                "  Reference · projected {} · upside {} · VOR {} · VONA {} · lineup gain {} · last season {} ({} weeks)",
                estimate_scalar(
                    &row["reference_projected_points"],
                    &row["reference_projected_estimated_stats"]
                ),
                scalar(&row["reference_upside_points"]),
                reference_score("vor"),
                reference_score("vona"),
                reference_score("roster_marginal"),
                scalar(&row["last_season_reference_points"]),
                scalar(&row["last_season_reference_covered_weeks"])
            );
        }
    }
}

fn estimate_scalar(value: &Value, fields: &Value) -> String {
    let estimated = value.is_number() && fields.as_array().is_some_and(|fields| !fields.is_empty());
    format!("{}{}", if estimated { "≈" } else { "" }, scalar(value))
}
fn score_scalar(score: &Value) -> String {
    let estimated = score["value"].is_number()
        && score["explanation"]
            .as_str()
            .is_some_and(|text| text.contains("Partial estimate"));
    format!(
        "{}{}",
        if estimated { "≈" } else { "" },
        scalar(&score["value"])
    )
}

fn lines(value: &Value) {
    if let Some(lines) = value.as_array() {
        for line in lines {
            println!("  • {}", scalar(line));
        }
    }
}
fn meta_line(meta: &Value) {
    println!(
        "Evidence: {} · latest known: {} · revision {}",
        scalar(&meta["evidence_count"]),
        scalar(&meta["latest_known_at"]),
        scalar(&meta["revision"])
    );
    lines(&meta["warnings"]);
}

fn show_strategy_gains(value: &Value) {
    if let Some(gains) = value.as_array() {
        let summary = gains
            .iter()
            .map(|gain| format!("{} {}", scalar(&gain["strategy"]), scalar(&gain["value"])))
            .collect::<Vec<_>>()
            .join(" · ");
        if !summary.is_empty() {
            println!("  {summary}");
        }
    }
}
