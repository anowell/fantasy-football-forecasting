use crate::{analysis, Evidence, EvidenceKind, LeagueState, Query, Result};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Serialize)]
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
pub struct PlayerDecision {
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
    pub revision: u64,
    pub season: u16,
    pub week: u8,
    pub as_of: i64,
    pub team: String,
    pub warnings: Vec<String>,
    pub players: Vec<PlayerDecision>,
}

pub(crate) fn scoring_ready_state(state: &LeagueState, query: &Query) -> LeagueState {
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
                        .is_some_and(|w| w <= week && w >= week.saturating_sub(3).max(1))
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
    let scoped = scoring_ready_state(state, &query);
    let state = &scoped;
    let prepared = analysis::PreparedAnalysis::new(state, &query);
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
    let mut actuals = BTreeMap::<(&str, u8), &Evidence>::new();
    let mut projections = BTreeMap::<(&str, &str), Vec<&Evidence>>::new();
    for entry in state.evidence.iter().filter(|e| {
        e.season == query.season && e.known_at <= query.as_of && e.effective_at <= query.as_of
    }) {
        match (entry.kind, entry.week) {
            (EvidenceKind::Actual, Some(w)) if w < week && w >= week.saturating_sub(3).max(1) => {
                let key = (entry.player_id.as_str(), w);
                if actuals.get(&key).is_none_or(|old| {
                    (entry.known_at, entry.effective_at) >= (old.known_at, old.effective_at)
                }) {
                    actuals.insert(key, entry);
                }
            }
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
        let observations: Vec<_> = (week.saturating_sub(3).max(1)..week)
            .map(|w| {
                let entry = actuals.get(&(player.id.as_str(), w));
                Observation {
                    week: w,
                    points: entry.and_then(|e| e.scored(&state.config.scoring)),
                    opportunities: entry.and_then(|e| e.opportunity),
                }
            })
            .collect();
        if forecasts.is_empty()
            && observations.iter().all(|o| o.points.is_none())
            && owner.is_none()
        {
            continue;
        }
        let games_observed = observations.iter().filter(|o| o.points.is_some()).count();
        let recent_average = average(observations.iter().filter_map(|o| o.points).collect());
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
        let projected = average(forecasts.iter().filter_map(|f| f.points).collect());
        let forecast_change = average(forecasts.iter().filter_map(|f| f.change).collect());
        players.push(PlayerDecision {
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
            starter: starters.contains(&&player.id),
            injury_replacement_gain: relief.get(&player.id).copied(),
        });
    }
    players.sort_by(|a, b| {
        b.projected
            .unwrap_or(f64::NEG_INFINITY)
            .total_cmp(&a.projected.unwrap_or(f64::NEG_INFINITY))
            .then(a.player_id.cmp(&b.player_id))
    });
    Ok(Decisions { revision:state.revision, season:query.season, week, as_of:query.as_of, team:team.into(), warnings:vec![
        "Recent results cover observed rows in the prior three weeks. Missing games remain unknown; the most recent NFL week may still be incomplete.".into(),
        "Volume is carries + targets, not snap share; QB volume omits pass attempts. Small samples and projection changes are investigation signals, not calibrated future gains.".into(),
        "Forecast change compares each provider's latest two observations for this same target week. It is not actual-minus-pregame projection accuracy.".into(),
        "Bench cover measures starting points retained if one current projected starter is unavailable, using only this roster. It is not an injury probability, waiver-adjusted insurance value or expected gain.".into(),
    ], players })
}
