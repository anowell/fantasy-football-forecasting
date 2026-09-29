use crate::{analysis, Evidence, EvidenceKind, LeagueState, Query, Result};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct Observation {
    pub week: u8,
    pub points: Option<f64>,
    pub opportunities: Option<f64>,
}
#[derive(Serialize)]
pub struct Forecast {
    pub excluded_stats: Vec<String>,
    pub source: String,
    pub points: Option<f64>,
    pub change: Option<f64>,
    pub observed_at: i64,
    pub withdrawn: bool,
}
#[derive(Serialize)]
pub struct BenchCover {
    pub unavailable_player_id: String,
    pub gain: f64,
}
#[derive(Serialize)]
pub struct WeeklyContribution {
    pub week: u8,
    pub projected: Option<f64>,
    pub starts: Option<bool>,
    pub contribution: Option<f64>,
    pub bye_cover_for: Vec<String>,
}
#[derive(Clone, Debug, Default)]
pub(crate) struct UsageSummary {
    pub observations: Vec<Observation>,
    pub recent_average: Option<f64>,
    pub recent_opportunities: Option<f64>,
    pub opportunity_change: Option<f64>,
}
pub(crate) fn recent_usage(
    state: &LeagueState,
    query: &Query,
    week: u8,
) -> BTreeMap<String, UsageSummary> {
    let mut latest = BTreeMap::<(&str, u8), &Evidence>::new();
    for e in state.evidence.iter().filter(|e| {
        e.kind == EvidenceKind::Actual
            && e.season == query.season
            && e.known_at <= query.as_of
            && e.effective_at <= query.as_of
            && e.week
                .is_some_and(|w| w < week && w >= week.saturating_sub(3).max(1))
    }) {
        let key = (e.player_id.as_str(), e.week.unwrap());
        if latest
            .get(&key)
            .is_none_or(|old| (e.known_at, e.effective_at) >= (old.known_at, old.effective_at))
        {
            latest.insert(key, e);
        }
    }
    let average = |values: Vec<f64>| {
        (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
    };
    let mut result = BTreeMap::new();
    for player in state.players.keys() {
        let observations: Vec<_> = (week.saturating_sub(3).max(1)..week)
            .map(|w| {
                let e = latest.get(&(player.as_str(), w));
                Observation {
                    week: w,
                    points: e.and_then(|e| e.scored(&state.config.scoring)),
                    opportunities: e.and_then(|e| e.opportunity),
                }
            })
            .collect();
        let recent_average = average(observations.iter().filter_map(|o| o.points).collect());
        let recent_opportunities = average(
            observations
                .iter()
                .filter_map(|o| o.opportunities)
                .collect(),
        );
        let opportunity_change = observations
            .last()
            .and_then(|o| o.opportunities)
            .zip(average(
                observations
                    .iter()
                    .take(observations.len().saturating_sub(1))
                    .filter_map(|o| o.opportunities)
                    .collect(),
            ))
            .map(|(a, b)| a - b);
        result.insert(
            player.clone(),
            UsageSummary {
                observations,
                recent_average,
                recent_opportunities,
                opportunity_change,
            },
        );
    }
    result
}
#[derive(Serialize)]
pub struct PlayerDecision {
    pub recent_opportunities: Option<f64>,
    pub contribution_status: String,
    pub recorded_slot: Option<String>,
    pub reserve: bool,
    pub weekly_contributions: Vec<WeeklyContribution>,
    pub bench_cover: Vec<BenchCover>,
    pub player_id: String,
    pub owner: Option<String>,
    pub observations: Vec<Observation>,
    pub games_observed: usize,
    pub recent_average: Option<f64>,
    pub opportunity_change: Option<f64>,
    pub projected: Option<f64>,
    pub forecasts: Vec<Forecast>,
    pub forecast_change: Option<f64>,
    pub starter: bool,
    pub injury_replacement_gain: Option<f64>,
}
#[derive(Serialize)]
pub struct Decisions {
    pub missing_forecast_players: Vec<String>,
    pub revision: u64,
    pub season: u16,
    pub week: u8,
    pub as_of: i64,
    pub team: String,
    pub warnings: Vec<String>,
    pub players: Vec<PlayerDecision>,
}

pub(crate) fn scoring_ready_state(state: &LeagueState, query: &Query) -> LeagueState {
    scoring_ready_through(state, query, query.week.unwrap_or(1))
}
fn scoring_ready_through(state: &LeagueState, query: &Query, through: u8) -> LeagueState {
    let week = query.week.unwrap_or(1);
    let weights = serde_json::to_value(&state.config.scoring).unwrap_or_default();
    LeagueState {
        revision: state.revision,
        config: state.config.clone(),
        players: state.players.clone(),
        rosters: state.rosters.clone(),
        evidence: state
            .evidence
            .iter()
            .filter(|e| {
                e.season == query.season
                    && e.week
                        .is_some_and(|w| w <= through && w >= week.saturating_sub(3).max(1))
            })
            .cloned()
            .map(|mut e| {
                for field in &e.estimated_stats {
                    if (field.starts_with("field_goals_") || field.starts_with("points_allowed_"))
                        && weights
                            .get(field)
                            .and_then(serde_json::Value::as_f64)
                            .is_none_or(|v| v != 0.)
                        && !e.unavailable_stats.contains(field)
                    {
                        e.unavailable_stats.push(field.clone());
                    }
                }
                e
            })
            .collect(),
        ..Default::default()
    }
}

pub fn decisions(state: &LeagueState, team: &str, query: &Query) -> Result<Decisions> {
    if !state.config.teams.iter().any(|t| t.id == team) {
        return Err(crate::Error::Invalid(format!("Unknown team: {team}")));
    }
    let week = query.week.unwrap_or_else(|| {
        state
            .evidence
            .iter()
            .filter(|e| {
                e.season == query.season
                    && e.kind == EvidenceKind::Actual
                    && e.known_at <= query.as_of
                    && e.effective_at <= query.as_of
            })
            .filter_map(|e| e.week)
            .max()
            .unwrap_or(0)
            .saturating_add(1)
            .min(18)
    });
    if !(1..=18).contains(&week) {
        return Err(crate::Error::Invalid("Decision week must be 1..18".into()));
    }
    let query = Query {
        week: Some(week),
        ..*query
    };
    let weights = serde_json::to_value(&state.config.scoring)?;
    let scoped = scoring_ready_through(state, &query, 18);
    let state = &scoped;
    let prepared = analysis::PreparedAnalysis::new(state, &query);
    let mut usage = recent_usage(state, &query, week);
    let roster: Vec<_> = state
        .rosters
        .iter()
        .filter(|r| r.team_id == team && !r.reserve)
        .map(|r| r.player_id.clone())
        .collect();
    let lineup = analysis::optimize_lineup_prepared(state, &roster, &prepared, week)?;
    let starters: Vec<_> = lineup
        .starters
        .iter()
        .filter_map(|s| s.player_id.as_ref())
        .collect();
    let mut relief = BTreeMap::<String, f64>::new();
    let mut scenarios = BTreeMap::<String, Vec<BenchCover>>::new();
    for absent in &starters {
        let remaining: Vec<_> = roster.iter().filter(|id| id != absent).cloned().collect();
        let replacement = analysis::optimize_lineup_prepared(state, &remaining, &prepared, week)?;
        for slot in replacement.starters.iter().filter(|s| {
            s.player_id
                .as_ref()
                .is_some_and(|id| !starters.contains(&id))
        }) {
            let Some(id) = &slot.player_id else { continue };
            let without: Vec<_> = remaining.iter().filter(|p| *p != id).cloned().collect();
            let empty = analysis::optimize_lineup_prepared(state, &without, &prepared, week)?;
            let positions = analysis::affected_positions(state, id, None);
            if !analysis::known_roster(state, &remaining, &prepared, week, &positions) {
                continue;
            }
            let gain = replacement.projected_points - empty.projected_points;
            scenarios.entry(id.clone()).or_default().push(BenchCover {
                unavailable_player_id: (*absent).clone(),
                gain,
            });
            relief
                .entry(id.clone())
                .and_modify(|v| *v = v.max(gain))
                .or_insert(gain);
        }
    }
    let mut contributions = BTreeMap::<String, Vec<WeeklyContribution>>::new();
    let mut future = analysis::PreparedAnalysis::new(
        state,
        &Query {
            week: None,
            ..query
        },
    );
    future.target_week = Some(week);
    for w in week..=18 {
        let optimal = analysis::optimize_lineup_prepared(state, &roster, &future, w)?;
        for id in &roster {
            let positions = analysis::affected_positions(state, id, None);
            let known = analysis::known_roster(state, &roster, &future, w, &positions);
            let starts = known.then(|| {
                optimal
                    .starters
                    .iter()
                    .any(|s| s.player_id.as_ref() == Some(id))
            });
            let contribution = if known {
                let without: Vec<_> = roster.iter().filter(|p| *p != id).cloned().collect();
                Some(
                    optimal.projected_points
                        - analysis::optimize_lineup_prepared(state, &without, &future, w)?
                            .projected_points,
                )
            } else {
                None
            };
            let bye_cover_for = if starts == Some(true) && !starters.contains(&id) {
                starters
                    .iter()
                    .filter(|s| {
                        state.players[s.as_str()].bye_week == Some(w)
                            && positions
                                .contains(&state.players[s.as_str()].position.to_uppercase())
                    })
                    .map(|s| (*s).clone())
                    .collect()
            } else {
                Vec::new()
            };
            contributions
                .entry(id.clone())
                .or_default()
                .push(WeeklyContribution {
                    week: w,
                    projected: future.projection(id, w),
                    starts,
                    contribution,
                    bye_cover_for,
                });
        }
    }
    let mut projections = BTreeMap::<(&str, &str), Vec<&Evidence>>::new();
    for entry in state.evidence.iter().filter(|e| {
        e.season == query.season && e.known_at <= query.as_of && e.effective_at <= query.as_of
    }) {
        match (entry.kind, entry.week) {
            (EvidenceKind::Projection, Some(w))
                if w == week
                    && state
                        .config
                        .projection_columns
                        .as_ref()
                        .is_none_or(|sources| sources.contains(&entry.source)) =>
            {
                projections
                    .entry((&entry.player_id, &entry.source))
                    .or_default()
                    .push(entry);
            }
            _ => {}
        }
    }
    let average = |values: Vec<f64>| {
        (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
    };
    let mut forecasts_by_player = BTreeMap::<&str, Vec<Forecast>>::new();
    for ((player, source), mut entries) in projections {
        entries.sort_by_key(|e| (e.known_at, e.effective_at));
        let latest = entries[entries.len() - 1];
        let points = latest.scored(&state.config.scoring);
        let previous = entries
            .iter()
            .rev()
            .skip(1)
            .find(|e| e.known_at < latest.known_at);
        let change = points
            .zip(previous.and_then(|e| e.scored(&state.config.scoring)))
            .map(|(a, b)| a - b);
        forecasts_by_player
            .entry(player)
            .or_default()
            .push(Forecast {
                excluded_stats: latest
                    .unavailable_stats
                    .iter()
                    .filter(|field| {
                        weights
                            .get(field.as_str())
                            .and_then(serde_json::Value::as_f64)
                            .is_none_or(|v| v != 0.)
                    })
                    .cloned()
                    .collect(),
                source: source.into(),
                points,
                change,
                observed_at: latest.known_at,
                withdrawn: latest.withdrawn,
            });
    }
    let mut players = Vec::new();
    for player in state.players.values() {
        let owner = state
            .rosters
            .iter()
            .find(|r| r.player_id == player.id)
            .map(|r| r.team_id.clone());
        let forecasts = forecasts_by_player
            .remove(player.id.as_str())
            .unwrap_or_default();
        let UsageSummary {
            observations,
            recent_average,
            recent_opportunities,
            opportunity_change,
        } = usage.remove(&player.id).unwrap_or_default();
        if forecasts.is_empty()
            && observations.iter().all(|o| o.points.is_none())
            && owner.is_none()
        {
            continue;
        }
        let games_observed = observations.iter().filter(|o| o.points.is_some()).count();
        let projected = average(forecasts.iter().filter_map(|f| f.points).collect());
        let forecast_change = average(forecasts.iter().filter_map(|f| f.change).collect());
        let entry = state.rosters.iter().find(|r| r.player_id == player.id);
        let reserve = entry.is_some_and(|r| r.reserve);
        let weekly_contributions = contributions.remove(&player.id).unwrap_or_default();
        let starter = starters.contains(&&player.id);
        let known = weekly_contributions
            .first()
            .is_some_and(|w| w.contribution.is_some());
        let injury_replacement_gain = relief
            .get(&player.id)
            .copied()
            .or_else(|| (known && !starter && !reserve).then_some(0.));
        let contribution_status = if reserve {
            "reserve"
        } else if starter {
            "optimized_starter"
        } else if owner.as_deref() != Some(team) {
            "not_on_roster"
        } else if !analysis::available_for_week(player, Some(week), &prepared) {
            "unavailable"
        } else if !known {
            "unknown"
        } else if injury_replacement_gain.is_some_and(|v| v > 0.) {
            "backup"
        } else if weekly_contributions
            .iter()
            .any(|w| !w.bye_cover_for.is_empty())
        {
            "bye_cover"
        } else if weekly_contributions.iter().any(|w| w.starts == Some(true)) {
            "future_starter"
        } else {
            "depth"
        };
        players.push(PlayerDecision {
            recent_opportunities,
            recorded_slot: entry.and_then(|r| r.slot.clone()),
            reserve,
            weekly_contributions,
            contribution_status: contribution_status.into(),
            bench_cover: scenarios.remove(&player.id).unwrap_or_default(),
            player_id: player.id.clone(),
            owner,
            observations,
            games_observed,
            recent_average,
            opportunity_change,
            projected,
            forecasts,
            forecast_change,
            starter,
            injury_replacement_gain,
        });
    }
    players.sort_by(|a, b| {
        b.projected
            .unwrap_or(f64::NEG_INFINITY)
            .total_cmp(&a.projected.unwrap_or(f64::NEG_INFINITY))
            .then(a.player_id.cmp(&b.player_id))
    });
    Ok(Decisions { missing_forecast_players: roster.iter().filter(|id| analysis::available_for_week(&state.players[*id],Some(week),&prepared) && prepared.projection(id,week).is_none()).cloned().collect(), revision:state.revision, season:query.season, week, as_of:query.as_of, team:team.into(), warnings:vec![
        "Recent results cover observed rows in the prior three weeks. Missing games remain unknown; the most recent NFL week may still be incomplete.".into(),
        "Volume is carries + targets, not snap share; QB volume omits pass attempts. Small samples and projection changes are investigation signals, not calibrated future gains.".into(),
        "Forecast change compares each provider's latest two observations for this same target week. It is not actual-minus-pregame projection accuracy.".into(),
        "Starter and weekly contribution refer to optimized lineups, not submitted assignments. recorded_slot is the stored assignment; its NFL week is not captured. Weekly contribution is the change if that player is removed, with current reserve placement held fixed.".into(),
        "Bench cover measures starting points retained if one current projected starter is unavailable, using only this roster. It is not an injury probability, waiver-adjusted insurance value or expected gain.".into(),
    ], players })
}
