//! Deterministic, timestamp-aware analysis shared by human and agent clients.
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::model::*;
pub use crate::vbd::{PositionalBaseline, SimulatedTurn, VonaContext};
use crate::{Error, Result};

mod waivers;
pub use waivers::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StrategyDefinition {
    pub id: String,
    pub version: String,
    pub label: String,
    pub unit: String,
    pub higher_is_better: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StrategyScore {
    pub strategy: String,
    pub value: Option<f64>,
    pub explanation: String,
}

pub struct StrategyContext<'a> {
    pub state: &'a LeagueState,
    pub team: &'a str,
    pub query: &'a Query,
    pub prepared: PreparedAnalysis,
    value_prepared: Option<PreparedAnalysis>,
    roster: PreparedRoster,
    vona: std::sync::OnceLock<VonaPrepared>,
    rankings: crate::rankings::PreparedRankings,
}

impl<'a> StrategyContext<'a> {
    pub fn new(state: &'a LeagueState, team: &'a str, query: &'a Query) -> Result<Self> {
        let prepared = PreparedAnalysis::new(state, query);
        let roster = PreparedRoster::new(state, team, &prepared)?;
        Ok(Self {
            state,
            team,
            query,
            prepared,
            value_prepared: None,
            roster,
            vona: std::sync::OnceLock::new(),
            rankings: crate::rankings::PreparedRankings::new(state, query),
        })
    }

    fn for_draft(state: &'a LeagueState, team: &'a str, query: &'a Query) -> Result<Self> {
        let mut context = Self::new(state, team, query)?;
        context.value_prepared = match &state.config.value_projection {
            ValueProjection::Average => None,
            ValueProjection::Upside => {
                let mut value = context.prepared.clone();
                value.projections.clone_from(&value.upside_projections);
                value.season_total_context = query.week.is_none();
                value.totals.clone_from(&value.upside_totals);
                value.baselines = crate::vbd::positional_baselines(state, &value.totals);
                Some(value)
            }
            ValueProjection::Source(source) => {
                Some(PreparedAnalysis::for_source(state, query, Some(source)))
            }
        };
        if context.value_prepared.is_some() {
            context.roster = PreparedRoster::new(state, team, context.value_prepared())?;
        }
        Ok(context)
    }

    fn value_prepared(&self) -> &PreparedAnalysis {
        self.value_prepared.as_ref().unwrap_or(&self.prepared)
    }
}

/// A query's evidence is reconciled once, outside per-candidate scoring.
#[derive(Clone, Default)]
pub struct PreparedAnalysis {
    pub weeks: Vec<u8>,
    pub(crate) target_week: Option<u8>,
    projections: BTreeMap<(String, Option<u8>), f64>,
    upside_projections: BTreeMap<(String, Option<u8>), f64>,
    upside_totals: BTreeMap<String, f64>,
    season_total_context: bool,
    season_players: BTreeSet<String>,
    seasonal_week_coverage: BTreeMap<String, BTreeSet<u8>>,
    player_estimates: BTreeMap<String, BTreeSet<String>>,
    estimates: BTreeSet<String>,
    totals: BTreeMap<String, f64>,
    recent: BTreeMap<String, f64>,
    baselines: BTreeMap<String, PositionalBaseline>,
}

impl PreparedAnalysis {
    pub fn new(state: &LeagueState, query: &Query) -> Self {
        Self::for_source(state, query, None)
    }

    fn for_source(state: &LeagueState, query: &Query, source: Option<&str>) -> Self {
        let selected = |entry: &Evidence| {
            source.map_or_else(
                || selected_projection(state, entry),
                |source| matches!(entry.kind, EvidenceKind::Actual) || entry.source == source,
            )
        };
        let weeks = query.week.map(|week| vec![week]).unwrap_or_else(|| {
            state
                .evidence
                .iter()
                .filter(|entry| eligible(entry, query) && selected(entry))
                .filter_map(|entry| entry.week)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        });
        let scoring = PreparedScoring::new(&state.config.scoring);
        let season_total_context = query.week.is_none()
            && state.evidence.iter().any(|entry| {
                entry.week.is_none()
                    && matches!(entry.kind, EvidenceKind::Projection)
                    && eligible(entry, query)
                    && selected(entry)
            });
        let mut sources: BTreeMap<(&str, Option<u8>, &str, bool), &Evidence> = BTreeMap::new();
        for entry in state
            .evidence
            .iter()
            .filter(|entry| eligible(entry, query) && selected(entry))
        {
            let key = (
                entry.player_id.as_str(),
                entry.week,
                entry.source.as_str(),
                matches!(entry.kind, EvidenceKind::Projection),
            );
            if sources.get(&key).is_none_or(|old| {
                (entry.known_at, entry.effective_at) >= (old.known_at, old.effective_at)
            }) {
                sources.insert(key, entry);
            }
        }
        let mut projection_sums: BTreeMap<(String, Option<u8>), (f64, usize, f64)> =
            BTreeMap::new();
        let mut projection_groups: BTreeMap<(&str, &str), Vec<&Evidence>> = BTreeMap::new();
        let mut actuals: BTreeMap<(&str, u8), &Evidence> = BTreeMap::new();
        for ((player, week, source, projection), entry) in sources {
            if projection {
                projection_groups
                    .entry((player, source))
                    .or_default()
                    .push(entry);
                if week.is_some() {
                    if let Some(points) = scoring.score(entry) {
                        let value = projection_sums.entry((player.into(), week)).or_insert((
                            0.0,
                            0,
                            f64::NEG_INFINITY,
                        ));
                        value.0 += points;
                        value.1 += 1;
                        value.2 = value.2.max(points);
                    }
                }
            } else if let Some(week) = week {
                if actuals.get(&(player, week)).is_none_or(|old| {
                    (entry.known_at, entry.effective_at, &entry.source)
                        >= (old.known_at, old.effective_at, &old.source)
                }) {
                    actuals.insert((player, week), entry);
                }
            }
        }
        let mut season_players = BTreeSet::new();
        let mut seasonal_candidates = BTreeSet::new();
        let mut seasonal_week_coverage: BTreeMap<String, BTreeSet<u8>> = BTreeMap::new();
        let mut player_estimates: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        if query.week.is_none() {
            for ((player, _), entries) in &projection_groups {
                let points = if let Some(season) = entries.iter().find(|entry| entry.week.is_none())
                {
                    seasonal_candidates.insert((*player).to_owned());
                    let points = scoring.score(season);
                    if points.is_some() {
                        season_players.insert((*player).to_owned());
                    }
                    points
                } else {
                    sum_known(entries.iter().map(|entry| {
                        let points = scoring.score(entry);
                        if points.is_some() {
                            if let Some(week) = entry.week {
                                seasonal_week_coverage
                                    .entry((*player).into())
                                    .or_default()
                                    .insert(week);
                            }
                        }
                        points
                    }))
                };
                if let Some(points) = points {
                    let value = projection_sums.entry(((*player).into(), None)).or_insert((
                        0.0,
                        0,
                        f64::NEG_INFINITY,
                    ));
                    value.0 += points;
                    value.1 += 1;
                    value.2 = value.2.max(points);
                }
            }
        }
        for ((player, _), entries) in projection_groups {
            let seasonal = season_total_context && entries.iter().any(|entry| entry.week.is_none());
            for entry in entries.into_iter().filter(|entry| {
                if seasonal {
                    entry.week.is_none()
                } else {
                    entry.week.is_some_and(|week| weeks.contains(&week))
                }
            }) {
                if !entry.estimated_stats.is_empty() && scoring.score(entry).is_some() {
                    player_estimates
                        .entry(player.into())
                        .or_default()
                        .extend(scoring.estimates(entry));
                }
            }
        }
        let estimates = player_estimates
            .values()
            .flat_map(|fields| fields.iter().cloned())
            .collect();
        let upside_projections: BTreeMap<_, _> = projection_sums
            .iter()
            .map(|(key, (sum, count, max))| {
                let mean = sum / *count as f64;
                (
                    key.clone(),
                    mean + state.config.upside_optimism * (max - mean),
                )
            })
            .collect();
        let upside_totals = upside_projections
            .iter()
            .filter(|((_, week), _)| *week == query.week)
            .map(|((player, _), points)| (player.clone(), *points))
            .collect();
        let projections: BTreeMap<_, _> = projection_sums
            .into_iter()
            .map(|(key, (sum, count, _))| (key, sum / count as f64))
            .collect();
        let mut totals = BTreeMap::new();
        for ((player, week), points) in &projections {
            if if query.week.is_none() {
                week.is_none()
            } else {
                week.is_some_and(|week| weeks.contains(&week))
            } {
                *totals.entry(player.clone()).or_default() += points;
            }
        }
        for player in seasonal_candidates {
            if !totals.contains_key(&player) {
                season_players.insert(player);
            }
        }
        let mut recent_games: BTreeMap<String, Vec<(u8, f64)>> = BTreeMap::new();
        for ((player, week), entry) in actuals {
            if query.week.is_none_or(|target| week < target) {
                if let Some(points) = scoring.score(entry) {
                    recent_games
                        .entry(player.into())
                        .or_default()
                        .push((week, points));
                }
            }
        }
        let recent = recent_games
            .into_iter()
            .map(|(player, mut games)| {
                games.sort_by_key(|(week, _)| std::cmp::Reverse(*week));
                games.truncate(3);
                (
                    player,
                    games.iter().map(|(_, points)| points).sum::<f64>() / games.len() as f64,
                )
            })
            .collect();
        let baselines = crate::vbd::positional_baselines(state, &totals);
        Self {
            weeks,
            target_week: query.week,
            season_total_context,
            season_players,
            seasonal_week_coverage,
            player_estimates,
            estimates,
            projections,
            upside_projections,
            upside_totals,
            totals,
            recent,
            baselines,
        }
    }

    pub fn projection(&self, player: &str, week: u8) -> Option<f64> {
        self.period_projection(player, Some(week))
    }
    pub fn projected_total(&self, player: &str) -> Option<f64> {
        self.totals.get(player).copied()
    }
    pub fn projected_covered_weeks(&self, player: &str) -> Option<usize> {
        if self.season_total_context {
            return (!self.season_players.contains(player)).then(|| {
                self.seasonal_week_coverage
                    .get(player)
                    .map_or(0, BTreeSet::len)
            });
        }
        (!self.season_players.contains(player)).then(|| {
            self.weeks
                .iter()
                .filter(|week| {
                    self.projections
                        .contains_key(&(player.into(), Some(**week)))
                })
                .count()
        })
    }
    fn periods(&self) -> Vec<Option<u8>> {
        if self.season_total_context {
            vec![None]
        } else {
            self.weeks.iter().copied().map(Some).collect()
        }
    }
    fn period_projection(&self, player: &str, week: Option<u8>) -> Option<f64> {
        self.projections.get(&(player.into(), week)).copied()
    }
    pub fn recent_mean(&self, player: &str) -> Option<f64> {
        self.recent.get(player).copied()
    }
}

struct PreparedScoring<'a> {
    scoring: &'a crate::Scoring,
    fingerprint: String,
    weights: serde_json::Value,
}

impl<'a> PreparedScoring<'a> {
    fn new(scoring: &'a crate::Scoring) -> Self {
        Self {
            scoring,
            fingerprint: scoring.fingerprint(),
            weights: serde_json::to_value(scoring).unwrap_or_default(),
        }
    }

    fn estimates(&self, evidence: &Evidence) -> impl Iterator<Item = String> + '_ {
        evidence
            .estimated_stats
            .clone()
            .into_iter()
            .filter(|field| {
                self.weights
                    .get(field)
                    .and_then(serde_json::Value::as_f64)
                    .is_some_and(|weight| weight != 0.)
            })
    }

    fn score(&self, evidence: &Evidence) -> Option<f64> {
        if evidence.withdrawn {
            return None;
        }
        if evidence.stats.is_none()
            && evidence
                .scoring_fingerprint
                .as_ref()
                .is_some_and(|fingerprint| fingerprint != &self.fingerprint)
        {
            return None;
        }
        if evidence.unavailable_stats.iter().any(|field| {
            self.weights
                .get(field)
                .and_then(serde_json::Value::as_f64)
                .is_none_or(|weight| weight != 0.0)
        }) {
            return None;
        }
        evidence
            .stats
            .as_ref()
            .map(|stats| self.scoring.score(stats))
            .or(evidence.points)
            .filter(|points| points.is_finite())
    }
}

struct PreparedAddition {
    drop: Option<String>,
    roster: Vec<String>,
    weekly: Vec<(Option<u8>, Vec<f64>)>,
}

struct PreparedRoster {
    before_points: f64,
    additions: Vec<PreparedAddition>,
}

impl PreparedRoster {
    fn new(state: &LeagueState, team: &str, prepared: &PreparedAnalysis) -> Result<Self> {
        Self::from_roster(state, active_roster_ids(state, team), prepared, true)
    }

    fn from_roster(
        state: &LeagueState,
        roster: Vec<String>,
        prepared: &PreparedAnalysis,
        allow_drops: bool,
    ) -> Result<Self> {
        let before_points = utility_prepared(state, &roster, prepared)?;
        let mut alternatives = vec![(None, roster.clone())];
        // Avoid drop preparation while an unconstrained draft roster has open space.
        if allow_drops
            && (roster.len() >= state.config.starters.len() + state.config.bench_slots
                || !state.config.position_limits.is_empty())
        {
            for player in &roster {
                alternatives.push((
                    Some(player.clone()),
                    roster.iter().filter(|id| *id != player).cloned().collect(),
                ));
            }
        }
        let mut additions = Vec::new();
        for (drop, roster) in alternatives {
            let weekly = prepared
                .periods()
                .into_iter()
                .map(|week| {
                    lineup_values(state, &roster, prepared, week).map(|values| (week, values))
                })
                .collect::<Result<_>>()?;
            additions.push(PreparedAddition {
                drop,
                roster,
                weekly,
            });
        }
        Ok(Self {
            before_points,
            additions,
        })
    }

    fn best_add(
        &self,
        state: &LeagueState,
        prepared: &PreparedAnalysis,
        player: &str,
    ) -> Result<(Option<String>, Option<f64>)> {
        let record = require_player(state, player)?;
        let mut best = None;
        for alternative in &self.additions {
            let mut roster = alternative.roster.clone();
            roster.push(player.into());
            if !legal_roster(state, &roster) {
                continue;
            }
            // When adding without a drop is feasible, preserve roster depth on ties.
            let mut points = 0.0;
            for (week, values) in &alternative.weekly {
                let mut best_week = best_assignment(values);
                if available_for_week(record, *week, prepared) {
                    if let Some(projected) = prepared.period_projection(player, *week) {
                        for (index, _) in
                            state
                                .config
                                .starters
                                .iter()
                                .enumerate()
                                .filter(|(_, slot)| {
                                    slot.positions.iter().any(|position| {
                                        position.eq_ignore_ascii_case(&record.position)
                                    })
                                })
                        {
                            for (mask, value) in
                                values.iter().enumerate().filter(|(mask, value)| {
                                    mask & (1 << index) == 0 && value.is_finite()
                                })
                            {
                                let candidate =
                                    ((mask | (1 << index)).count_ones(), value + projected);
                                if candidate.0 > best_week.0
                                    || candidate.0 == best_week.0 && candidate.1 > best_week.1
                                {
                                    best_week = candidate;
                                }
                            }
                        }
                    }
                }
                points += best_week.1;
            }
            let gain = points - self.before_points;
            if best.as_ref().is_none_or(|(_, old)| gain > *old) {
                best = Some((alternative.drop.clone(), gain));
            }
        }
        Ok(best
            .map(|(drop, gain)| (drop, Some(gain)))
            .unwrap_or((None, None)))
    }
}

fn lineup_values(
    state: &LeagueState,
    roster: &[String],
    prepared: &PreparedAnalysis,
    week: Option<u8>,
) -> Result<Vec<f64>> {
    if state.config.starters.len() > 18 {
        return Err(Error::Invalid(
            "lineup optimization supports at most 18 starting slots".into(),
        ));
    }
    let mut values = vec![f64::NEG_INFINITY; 1 << state.config.starters.len()];
    values[0] = 0.0;
    for player in roster.iter().collect::<BTreeSet<_>>() {
        let record = require_player(state, player)?;
        if !available_for_week(record, week, prepared) {
            continue;
        }
        let Some(points) = prepared.period_projection(player, week) else {
            continue;
        };
        for mask in (0..values.len()).rev() {
            if !values[mask].is_finite() {
                continue;
            }
            for (index, slot) in state.config.starters.iter().enumerate() {
                if mask & (1 << index) == 0
                    && slot
                        .positions
                        .iter()
                        .any(|position| position.eq_ignore_ascii_case(&record.position))
                {
                    let next = mask | (1 << index);
                    values[next] = values[next].max(values[mask] + points);
                }
            }
        }
    }
    Ok(values)
}

fn best_assignment(values: &[f64]) -> (u32, f64) {
    values
        .iter()
        .enumerate()
        .filter(|(_, points)| points.is_finite())
        .map(|(mask, points)| (mask.count_ones(), *points))
        .max_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.total_cmp(&right.1))
        })
        .unwrap_or((0, 0.0))
}

pub(crate) fn available_for_week(
    player: &Player,
    week: Option<u8>,
    prepared: &PreparedAnalysis,
) -> bool {
    let Some(week) = week else { return true };
    player.bye_week != Some(week)
        && !(prepared.target_week == Some(week)
            && player
                .status_week
                .is_none_or(|status_week| status_week == week)
            && matches!(
                player.status.to_lowercase().as_str(),
                "out" | "inactive" | "ir" | "injured reserve" | "reserve/injured" | "suspended"
            ))
}

fn utility_prepared(
    state: &LeagueState,
    roster: &[String],
    prepared: &PreparedAnalysis,
) -> Result<f64> {
    prepared
        .periods()
        .into_iter()
        .map(|week| {
            lineup_values(state, roster, prepared, week).map(|values| best_assignment(&values).1)
        })
        .sum()
}

struct VonaPrepared {
    context: VonaContext,
    baselines: BTreeMap<String, PositionalBaseline>,
}

fn starter_coverage_needs(state: &LeagueState, roster: &[String]) -> BTreeSet<String> {
    let mut reachable = vec![false; 1 << state.config.starters.len()];
    reachable[0] = true;
    for id in roster {
        let position = &state.players[id].position;
        for mask in (0..reachable.len()).rev() {
            if !reachable[mask] {
                continue;
            }
            for (index, slot) in state.config.starters.iter().enumerate() {
                if mask & (1 << index) == 0
                    && slot
                        .positions
                        .iter()
                        .any(|p| p.eq_ignore_ascii_case(position))
                {
                    reachable[mask | (1 << index)] = true;
                }
            }
        }
    }
    let coverage = reachable
        .iter()
        .enumerate()
        .filter(|(_, filled)| **filled)
        .map(|(mask, _)| mask.count_ones())
        .max()
        .unwrap_or(0);
    let mut needs = BTreeSet::new();
    for (mask, filled) in reachable.iter().enumerate() {
        if !filled || mask.count_ones() != coverage {
            continue;
        }
        for (index, slot) in state.config.starters.iter().enumerate() {
            if mask & (1 << index) == 0 {
                needs.extend(
                    slot.positions
                        .iter()
                        .map(|position| position.to_uppercase()),
                );
            }
        }
    }
    needs
}

fn prepare_vona(context: &StrategyContext<'_>) -> VonaPrepared {
    let state = context.state;
    let model = state.config.vona_model;
    let capacity = state.config.starters.len() + state.config.bench_slots;
    let end = (state.config.draft_order.len() * capacity).min(10000) as u32;
    let occupied: BTreeSet<_> = state.draft.iter().map(|pick| pick.pick).collect();
    let current = crate::engine::next_pick(state)
        .map(|turn| turn.pick)
        .filter(|pick| *pick <= end);
    let mut info = VonaContext {
        model, current_pick: current, next_pick: None, intervening_picks: Vec::new(),
        assumption: match model {
            VonaModel::RosterMarginal => "Conditional wait scenario: skip your current turn, then opponents select the greatest feasible projected starter gain, breaking ties by projected total and player ID. Compare each player with the best same-position survivor at your next turn; a surviving leader has zero urgency.",
            VonaModel::Projected => "Conditional wait scenario: skip your current turn, then opponents select the highest projected total they can legally roster. Compare each player with the best same-position survivor at your next turn; a surviving leader has zero urgency.",
            VonaModel::EspnRank => "Conditional wait scenario: skip your current turn, then opponents choose the lowest ESPN pre-draft ordinal among legal ranked candidates. Ranks are not point estimates or ADP; missing ranks are excluded. No projection is required to select a ranked player.",
            VonaModel::RosterNeedsEspnRank => "Conditional wait scenario: skip your current turn, then opponents prioritize candidates that increase feasible starter coverage by position eligibility, choosing the lowest ESPN pre-draft ordinal within that group. Once starters are covered, choose the lowest legal rank for the bench. This explicitly fills every starter slot before bench depth, including DST/K when configured. No projection is required; missing ranks are excluded.",
            VonaModel::SamePositionRun => "Position-run stress scenario: for each position, skip your current turn and assume intervening opponents prefer that position whenever legal, otherwise highest projected total. Compare with its best survivor; this is a stress case, not a probability.",
        }.into(), warnings: Vec::new(),
    };
    info.assumption.push_str(" Opponent projected choices use the selected-source mean; survivor values use the configured value projection basis. The cursor follows the latest recorded pick; historical holes remain empty. Simulation ends at configured draft capacity even when editing is unlocked. No ADP or survival probability is inferred.");
    let rank_model = matches!(model, VonaModel::EspnRank | VonaModel::RosterNeedsEspnRank);
    if rank_model {
        info.assumption.push_str(&format!(
            " Ranking basis: {} ({}); it is independent of league scoring and reference rescoring.",
            context.rankings.source.source, context.rankings.source.field
        ));
        if context.rankings.rows.len() < state.players.len() {
            info.warnings.push("Some players have no eligible ESPN rank in the selected format; they are excluded from opponent choices. If ranked choices run out, VONA becomes unavailable.".into());
        }
    }
    let mut baselines = BTreeMap::new();
    let Some(current) = current else {
        info.warnings
            .push("No remaining scheduled draft slot.".into());
        return VonaPrepared {
            context: info,
            baselines,
        };
    };
    let on_clock =
        crate::engine::draft_turn(state, current).is_some_and(|turn| turn.team_id == context.team);
    if !on_clock {
        info.warnings.push("Selected team is off the clock: simulate from the current draft slot through its upcoming turn, including the current opponent pick.".into());
    }
    for pick in current..=end {
        if occupied.contains(&pick) || (on_clock && pick == current) {
            continue;
        }
        let Some(turn) = crate::engine::draft_turn(state, pick) else {
            break;
        };
        if turn.team_id == context.team {
            info.next_pick = Some(pick);
            break;
        }
        info.intervening_picks.push(SimulatedTurn {
            pick,
            team_id: turn.team_id,
        });
    }
    if info.next_pick.is_none() {
        info.warnings
            .push("No subsequent scheduled turn for this team; VONA is unavailable.".into());
        return VonaPrepared {
            context: info,
            baselines,
        };
    }
    let positions: BTreeSet<_> = state
        .config
        .starters
        .iter()
        .flat_map(|slot| slot.positions.iter().map(|p| p.to_uppercase()))
        .collect();
    let scenarios: Vec<_> = if model == VonaModel::SamePositionRun {
        positions.iter().map(|p| Some(p.as_str())).collect()
    } else {
        vec![None]
    };
    for position_run in scenarios {
        let mut rosters: BTreeMap<_, _> = state
            .config
            .teams
            .iter()
            .map(|team| (team.id.clone(), active_roster_ids(state, &team.id)))
            .collect();
        let mut taken: BTreeSet<_> = state
            .rosters
            .iter()
            .map(|row| row.player_id.clone())
            .chain(state.draft.iter().map(|row| row.player_id.clone()))
            .collect();
        for turn in &info.intervening_picks {
            let roster = rosters.entry(turn.team_id.clone()).or_default();
            if roster.len() >= capacity {
                continue;
            }
            if rank_model {
                let needed = if model == VonaModel::RosterNeedsEspnRank {
                    starter_coverage_needs(state, roster)
                } else {
                    BTreeSet::new()
                };
                let choice = context
                    .rankings
                    .rows
                    .iter()
                    .filter(|(id, _)| {
                        if taken.contains(*id)
                            || !positions.contains(&state.players[*id].position.to_uppercase())
                        {
                            return false;
                        }
                        let mut next = roster.clone();
                        next.push((*id).clone());
                        legal_roster(state, &next)
                    })
                    .max_by(|(a, ar), (b, br)| {
                        let an = needed.contains(&state.players[*a].position.to_uppercase());
                        let bn = needed.contains(&state.players[*b].position.to_uppercase());
                        an.cmp(&bn)
                            .then_with(|| br.rank.cmp(&ar.rank))
                            .then_with(|| b.cmp(a))
                    })
                    .map(|(id, _)| id.clone());
                if let Some(id) = choice {
                    taken.insert(id.clone());
                    roster.push(id);
                    continue;
                }
                info.warnings.push(format!("No legal ranked candidate for {} at pick {}; the ranking scenario cannot be completed, so VONA is unavailable.", turn.team_id, turn.pick));
                return VonaPrepared {
                    context: info,
                    baselines: BTreeMap::new(),
                };
            }
            let prepared_roster = if model == VonaModel::RosterMarginal {
                PreparedRoster::from_roster(state, roster.clone(), &context.prepared, false).ok()
            } else {
                None
            };
            let mut best: Option<(String, bool, f64, f64)> = None;
            for (id, points) in &context.prepared.totals {
                if taken.contains(id) {
                    continue;
                }
                let player = &state.players[id];
                if !positions.contains(&player.position.to_uppercase()) {
                    continue;
                }
                roster.push(id.clone());
                let legal = legal_roster(state, roster);
                roster.pop();
                if !legal {
                    continue;
                }
                let gain = if model == VonaModel::RosterMarginal {
                    prepared_roster
                        .as_ref()
                        .and_then(|prepared| prepared.best_add(state, &context.prepared, id).ok())
                        .and_then(|(_, gain)| gain)
                } else {
                    Some(*points)
                };
                let Some(gain) = gain else {
                    continue;
                };
                let preferred = position_run
                    .is_some_and(|position| player.position.eq_ignore_ascii_case(position));
                if best
                    .as_ref()
                    .is_none_or(|(old, old_preferred, old_gain, old_points)| {
                        preferred
                            .cmp(old_preferred)
                            .then_with(|| gain.total_cmp(old_gain))
                            .then_with(|| points.total_cmp(old_points))
                            .then_with(|| old.cmp(id))
                            .is_gt()
                    })
                {
                    best = Some((id.clone(), preferred, gain, *points));
                }
            }
            if let Some((id, _, _, _)) = best {
                taken.insert(id.clone());
                roster.push(id);
            }
        }
        for position in &positions {
            if position_run.is_some_and(|target| target != position) {
                continue;
            }
            let roster = rosters.get(context.team).cloned().unwrap_or_default();
            let survivor = context
                .value_prepared()
                .totals
                .iter()
                .filter(|(id, _)| {
                    if taken.contains(*id)
                        || !state.players[*id].position.eq_ignore_ascii_case(position)
                    {
                        return false;
                    }
                    let mut next = roster.clone();
                    next.push((*id).clone());
                    legal_roster(state, &next)
                })
                .max_by(|(a, ap), (b, bp)| ap.total_cmp(bp).then_with(|| b.cmp(a)));
            baselines.insert(position.clone(), PositionalBaseline { position: position.clone(), player_id: survivor.map(|(id,_)| id.clone()), rank: None, points: survivor.map(|(_,points)| *points), basis: "Best legally rosterable same-position survivor in the conditional wait scenario".into() });
        }
    }
    if baselines.values().any(|baseline| baseline.points.is_none()) {
        info.warnings.push("Some positions have no projected legal survivor; their VONA is unknown, not a zero-point replacement.".into());
    }
    VonaPrepared {
        context: info,
        baselines,
    }
}

/// Implement and register a strategy to expose it in every draft-board client.
pub trait Strategy: Send + Sync {
    fn definition(&self) -> StrategyDefinition;
    fn score(&self, context: &StrategyContext<'_>, player: &str) -> Result<StrategyScore>;
}

pub struct StrategyRegistry {
    implementations: BTreeMap<String, Box<dyn Strategy>>,
}

impl Default for StrategyRegistry {
    fn default() -> Self {
        let mut registry = Self {
            implementations: BTreeMap::new(),
        };
        for kind in [
            Baseline::Projected,
            Baseline::Recent,
            Baseline::Vor,
            Baseline::RosterGain,
            Baseline::Vona,
        ] {
            registry
                .register(Box::new(kind))
                .expect("unique built-in strategy");
        }
        registry
    }
}

impl StrategyRegistry {
    pub fn register(&mut self, strategy: Box<dyn Strategy>) -> Result<()> {
        let id = strategy.definition().id;
        if id.is_empty() || self.implementations.contains_key(&id) {
            return Err(Error::Invalid(format!(
                "strategy ID is empty or already registered: {id}"
            )));
        }
        self.implementations.insert(id, strategy);
        Ok(())
    }

    pub fn definitions(&self) -> Vec<StrategyDefinition> {
        self.implementations
            .values()
            .map(|strategy| strategy.definition())
            .collect()
    }

    pub fn score(
        &self,
        id: &str,
        context: &StrategyContext<'_>,
        player: &str,
    ) -> Result<StrategyScore> {
        self.implementations
            .get(id)
            .ok_or_else(|| Error::Invalid(format!("unknown strategy: {id}")))?
            .score(context, player)
    }
}

#[derive(Clone, Copy)]
enum Baseline {
    Projected,
    Recent,
    Vor,
    RosterGain,
    Vona,
}

impl Strategy for Baseline {
    fn definition(&self) -> StrategyDefinition {
        let (id, label, unit) = match self {
            Self::Projected => ("projected", "Projected points", "points"),
            Self::Recent => ("recent", "Recent performance", "points per game"),
            Self::Vona => (
                "vona",
                "Value over next available",
                "points above next available",
            ),
            Self::Vor => ("vor", "Value over replacement", "points above replacement"),
            Self::RosterGain => (
                "roster_marginal",
                "Roster-aware value",
                "starting points gained",
            ),
        };
        StrategyDefinition {
            id: id.into(),
            version: "1".into(),
            label: label.into(),
            unit: unit.into(),
            higher_is_better: true,
        }
    }

    fn score(&self, context: &StrategyContext<'_>, player: &str) -> Result<StrategyScore> {
        let state = context.state;
        require_player(state, player)?;
        let (value, mut explanation): (Option<f64>, String) = match self {
            Self::Projected => (context.prepared.projected_total(player), "Equal-weight mean of selected sources' latest eligible projections, summed across selected weeks. Missing values are excluded.".into()),
            Self::Recent => (context.prepared.recent_mean(player), "Mean of the last three observed games before the selected week; no future outcomes.".into()),
            Self::Vor => {
                let position = &require_player(state, player)?.position;
                let replacement = context.value_prepared().baselines.get(&position.to_uppercase()).and_then(|baseline| baseline.points);
                (context.value_prepared().projected_total(player).zip(replacement).map(|(points,replacement)| points-replacement),
                    "Difference from one shared positional baseline for all players; the configured league-wide starter or waiver-depth allocation includes flex. Baseline identity and rank are included with the board.".into())
            }
            Self::Vona => {
                if state.draft.iter().any(|pick| pick.player_id == player) {
                    return Ok(StrategyScore { strategy: "vona".into(), value: None, explanation: "Player already appears in draft history and cannot be selected again without a history repair.".into() });
                }
                let vona = context.vona.get_or_init(|| prepare_vona(context));
                let baseline = vona.baselines.get(&require_player(state, player)?.position.to_uppercase());
                (context.value_prepared().projected_total(player).zip(baseline.and_then(|b| b.points)).map(|(p,b)| p-b), "Difference from the best same-position survivor under the board’s explicit waiting scenario; a surviving leader scores zero.".into())
            }
            Self::RosterGain => {
                let roster = active_roster_ids(state, context.team);
                if roster.iter().any(|id| id == player) {
                    (Some(0.0), "Already on this roster.".into())
                } else if context.value_prepared().projected_total(player).is_none() {
                    (None, "No eligible projection for this player.".into())
                } else {
                    let (_, delta) = context.roster.best_add(state,context.value_prepared(),player)?;
                    (delta, "Change in the best feasible projected starting lineups, including a required drop; bench points are not counted as starter points.".into())
                }
            }
        };
        if matches!(self, Self::Projected) && context.query.week.is_none() {
            explanation = "Equal-weight mean of selected sources' latest season totals, or their available weekly sums when no season total exists. Missing values are excluded.".into();
        }
        if matches!(self, Self::Vor | Self::Vona | Self::RosterGain)
            && context.value_prepared.is_some()
        {
            explanation.push_str(&format!(
                " Value projection basis: {}.",
                match &state.config.value_projection {
                    ValueProjection::Average => "selected-source average".to_owned(),
                    ValueProjection::Upside => format!(
                        "heuristic upside at {:.0}% optimism",
                        state.config.upside_optimism * 100.
                    ),
                    ValueProjection::Source(source) =>
                        format!("source {source}; missing forecasts remain unknown"),
                }
            ));
        }
        if !matches!(self, Self::Recent) {
            if context.value_prepared().season_total_context && !matches!(self, Self::Projected) {
                explanation.push_str(" Season-total starter proxy; season evidence is never divided into weekly forecasts.");
            }
            if if matches!(self, Self::Projected) {
                context
                    .prepared
                    .player_estimates
                    .get(player)
                    .is_some_and(|fields| !fields.is_empty())
            } else {
                !context.value_prepared().estimates.is_empty()
            } {
                explanation.push_str(
                    " Partial estimate; omitted stat categories are listed with the result.",
                );
            }
        }
        Ok(StrategyScore {
            strategy: self.definition().id,
            value,
            explanation,
        })
    }
}

pub fn strategies() -> Vec<StrategyDefinition> {
    StrategyRegistry::default().definitions()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AnalysisMeta {
    pub lineup_basis: String,
    pub as_of: i64,
    pub revision: u64,
    pub season: u16,
    pub week: Option<u8>,
    pub selected_projection_sources: Option<Vec<String>>,
    pub scoring_fingerprint: String,
    pub evidence_count: usize,
    pub latest_known_at: Option<i64>,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WeekMetrics {
    pub week: u8,
    pub projected: Option<f64>,
    pub actual: Option<f64>,
    pub actual_minus_projected: Option<f64>,
    pub opportunity: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlayerAnalysis {
    pub player: Player,
    pub team_id: Option<String>,
    pub source: Option<String>,
    pub acquired_at: Option<i64>,
    pub draft_pick: Option<u32>,
    pub projected_points: Option<f64>,
    pub actual_points: Option<f64>,
    pub recent_points: Option<f64>,
    pub recent_minus_projection: Option<f64>,
    pub opportunity_change: Option<f64>,
    pub weeks: Vec<WeekMetrics>,
    pub signals: Vec<String>,
    pub meta: AnalysisMeta,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LineupSlot {
    pub slot: String,
    pub player_id: Option<String>,
    pub projected_points: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LineupEvaluation {
    pub week: u8,
    pub starters: Vec<LineupSlot>,
    pub projected_points: f64,
    pub complete: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TeamAnalysis {
    pub team_id: String,
    pub players: Vec<PlayerAnalysis>,
    pub lineups: Vec<LineupEvaluation>,
    pub projected_starting_points: f64,
    pub season_total_starting_points: Option<f64>,
    pub projected_roster_points: Option<f64>,
    pub actual_roster_points: Option<f64>,
    pub position_points: BTreeMap<String, f64>,
    pub signals: Vec<String>,
    pub meta: AnalysisMeta,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DraftRow {
    pub espn_rank: Option<u32>,
    pub espn_rank_known_at: Option<i64>,
    pub espn_rank_effective_at: Option<i64>,
    pub vona_baseline_player_id: Option<String>,
    pub vona_baseline_points: Option<f64>,
    pub reference_vona_baseline_player_id: Option<String>,
    pub reference_vona_baseline_points: Option<f64>,
    pub projected_estimated_stats: Vec<String>,
    pub reference_projected_estimated_stats: Vec<String>,
    pub player: Player,
    pub owner: Option<String>,
    pub pick: Option<u32>,
    pub projected_points: Option<f64>,
    pub projected_covered_weeks: Option<usize>,
    pub upside_points: Option<f64>,
    pub reference_upside_points: Option<f64>,
    pub value_projected_points: Option<f64>,
    pub recent_points: Option<f64>,
    pub last_season_points: Option<f64>,
    pub last_season_covered_weeks: usize,
    pub reference_projected_points: Option<f64>,
    pub reference_projected_covered_weeks: Option<usize>,
    pub reference_scores: Vec<StrategyScore>,
    pub last_season_reference_points: Option<f64>,
    pub last_season_reference_covered_weeks: usize,
    pub scores: Vec<StrategyScore>,
    pub source_projections: Vec<SourceProjection>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionHorizon {
    Weekly,
    SeasonTotal,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SourceProjection {
    pub estimated_stats: Vec<String>,
    pub horizon: ProjectionHorizon,
    pub source: String,
    pub points: Option<f64>,
    pub covered_weeks: Option<usize>,
    pub expected_weeks: Option<usize>,
    pub latest_known_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectionSource {
    pub horizons: Vec<ProjectionHorizon>,
    pub source: String,
    pub scoring_basis: String,
    pub latest_known_at: i64,
    pub players: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DraftBoard {
    pub value_projection: ValueProjection,
    pub upside_optimism: f64,
    pub upside_basis: String,
    pub espn_rank_source: crate::rankings::EspnRankSource,
    pub vor_baselines: Vec<PositionalBaseline>,
    pub reference_vor_baselines: Vec<PositionalBaseline>,
    pub vona: VonaContext,
    pub estimated_stats: Vec<String>,
    pub reference_estimated_stats: Vec<String>,
    pub team_id: String,
    pub selected_projection_sources: Option<Vec<String>>,
    pub last_season: u16,
    pub reference_scoring: Option<ReferenceScoring>,
    pub strategies: Vec<StrategyDefinition>,
    pub projection_sources: Vec<ProjectionSource>,
    pub visible_projection_sources: Vec<String>,
    pub players: Vec<DraftRow>,
    pub rosters_by_position: BTreeMap<String, Vec<RosterEntry>>,
    pub meta: AnalysisMeta,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReferenceScoring {
    pub id: String,
    pub label: String,
    pub scoring: crate::Scoring,
    pub scoring_fingerprint: String,
    pub basis: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaiverEvaluation {
    pub team_id: String,
    pub add: String,
    pub drop: Option<String>,
    pub projected_gain: f64,
    pub before_points: f64,
    pub after_points: f64,
    pub explanation: String,
    pub strategy_gains: Vec<StrategyScore>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TeamTradeValue {
    pub team_id: String,
    pub before_points: f64,
    pub after_points: f64,
    pub projected_gain: f64,
    pub recent_points_change: Option<f64>,
    pub required_drops: Vec<String>,
    pub strategy_gains: Vec<StrategyScore>,
}

struct StrategyModel {
    id: String,
    prepared: PreparedAnalysis,
    explanation: String,
}

fn strategy_models(
    state: &LeagueState,
    team: &str,
    query: &Query,
    registry: &StrategyRegistry,
) -> Result<Vec<StrategyModel>> {
    let context = StrategyContext::new(state, team, query)?;
    let mut models = Vec::new();
    for definition in registry.definitions() {
        let mut prepared = context.prepared.clone();
        let mut explanation = match definition.id.as_str() {
            "projected" | "roster_marginal" => {
                "Change in feasible projected starting-lineup points; bench production is excluded."
                    .to_owned()
            }
            "recent" => {
                let week = query.week;
                prepared.weeks = week.into_iter().collect();
                prepared.season_total_context = week.is_none();
                prepared.projections = prepared
                    .recent
                    .iter()
                    .map(|(player, points)| ((player.clone(), week), *points))
                    .collect();
                "Change in feasible starting-lineup points per game using the last three observed games. A season view measures one representative week.".to_owned()
            }
            "vor" => {
                let period = query.week;
                prepared.weeks = period.into_iter().collect();
                prepared.season_total_context = period.is_none();
                prepared.projections = prepared
                    .totals
                    .iter()
                    .filter_map(|(player, points)| {
                        let position = state.players.get(player)?.position.to_uppercase();
                        let replacement = prepared.baselines.get(&position)?.points?;
                        Some(((player.clone(), period), points - replacement))
                    })
                    .collect();
                "Change in feasible starter value above the configured shared positional baseline, held fixed across the comparison; bench VOR is excluded.".to_owned()
            }
            _ => {
                let week = query.week;
                prepared.weeks = week.into_iter().collect();
                prepared.season_total_context = week.is_none();
                prepared.projections.clear();
                for player in state.players.keys() {
                    if let Some(value) = registry.score(&definition.id, &context, player)?.value {
                        prepared.projections.insert(
                            (player.clone(), week),
                            if definition.higher_is_better {
                                value
                            } else {
                                -value
                            },
                        );
                    }
                }
                format!("Change in feasible starting-lineup utility using {} scores; lower-is-better scores are inverted into improvement units.",definition.label)
            }
        };
        if definition.id != "recent" {
            if context.prepared.season_total_context {
                explanation
                    .push_str(" Season-total starter proxy; weekly performance is not simulated.");
            }
            if !context.prepared.estimates.is_empty() {
                explanation.push_str(" Partial estimate; omitted stat contributions are zero.");
            }
        }
        prepared.totals.clear();
        for ((player, week), points) in &prepared.projections {
            if prepared.periods().contains(week) {
                *prepared.totals.entry(player.clone()).or_default() += points;
            }
        }
        models.push(StrategyModel {
            id: definition.id,
            prepared,
            explanation,
        });
    }
    Ok(models)
}

fn strategy_deltas(
    state: &LeagueState,
    before: &[String],
    after: &[String],
    models: &[StrategyModel],
) -> Result<Vec<StrategyScore>> {
    models
        .iter()
        .map(|model| {
            let has_values = before
                .iter()
                .chain(after)
                .any(|player| model.prepared.projected_total(player).is_some());
            let value = if has_values {
                Some(
                    utility_prepared(state, after, &model.prepared)?
                        - utility_prepared(state, before, &model.prepared)?,
                )
            } else {
                None
            };
            Ok(StrategyScore {
                strategy: model.id.clone(),
                value,
                explanation: model.explanation.clone(),
            })
        })
        .collect()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TradeEvaluation {
    pub transfers: Vec<Transfer>,
    pub teams: Vec<TeamTradeValue>,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StrategyAlignment {
    pub action: String,
    pub strategy: String,
    pub comparable_decisions: usize,
    pub top_choice_count: usize,
    pub mean_chosen_percentile: f64,
    pub shrunk_alignment: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpponentProfile {
    pub team_id: String,
    pub observations: usize,
    pub excluded_observations: usize,
    pub alignments: Vec<StrategyAlignment>,
    pub explanation: String,
}

fn require_player<'a>(state: &'a LeagueState, player: &str) -> Result<&'a Player> {
    state
        .players
        .get(player)
        .ok_or_else(|| Error::Invalid(format!("unknown player: {player}")))
}

fn require_team(state: &LeagueState, team: &str) -> Result<()> {
    if state
        .config
        .teams
        .iter()
        .any(|candidate| candidate.id == team)
    {
        Ok(())
    } else {
        Err(Error::Invalid(format!("unknown team: {team}")))
    }
}

fn eligible(evidence: &Evidence, query: &Query) -> bool {
    evidence.season == query.season
        && evidence.known_at <= query.as_of
        && evidence.effective_at <= query.as_of
}

fn selected_projection(state: &LeagueState, evidence: &Evidence) -> bool {
    matches!(evidence.kind, EvidenceKind::Actual)
        || state
            .config
            .projection_columns
            .as_ref()
            .is_none_or(|sources| sources.contains(&evidence.source))
}

fn uses_season_totals(state: &LeagueState, query: &Query) -> bool {
    query.week.is_none()
        && state.evidence.iter().any(|entry| {
            entry.week.is_none()
                && matches!(entry.kind, EvidenceKind::Projection)
                && eligible(entry, query)
                && selected_projection(state, entry)
        })
}

fn same_kind(left: &EvidenceKind, right: &EvidenceKind) -> bool {
    matches!(
        (left, right),
        (EvidenceKind::Projection, EvidenceKind::Projection)
            | (EvidenceKind::Actual, EvidenceKind::Actual)
    )
}

fn evidence_points(state: &LeagueState, evidence: &Evidence) -> Option<f64> {
    evidence
        .scored(&state.config.scoring)
        .filter(|points| points.is_finite())
}

pub(crate) fn points_at(
    state: &LeagueState,
    player: &str,
    week: u8,
    query: &Query,
    kind: EvidenceKind,
) -> Option<f64> {
    let mut sources: BTreeMap<&str, &Evidence> = BTreeMap::new();
    for evidence in &state.evidence {
        if evidence.player_id != player
            || evidence.week != Some(week)
            || !same_kind(&evidence.kind, &kind)
            || !eligible(evidence, query)
            || !selected_projection(state, evidence)
        {
            continue;
        }
        let replace = sources.get(evidence.source.as_str()).is_none_or(|old| {
            (evidence.known_at, evidence.effective_at) >= (old.known_at, old.effective_at)
        });
        if replace {
            sources.insert(&evidence.source, evidence);
        }
    }
    if matches!(kind, EvidenceKind::Actual) {
        return sources
            .values()
            .max_by_key(|entry| (entry.known_at, entry.effective_at, &entry.source))
            .and_then(|entry| evidence_points(state, entry));
    }
    let values: Vec<f64> = sources
        .values()
        .filter_map(|entry| evidence_points(state, entry))
        .collect();
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

pub(crate) fn selected_weeks(state: &LeagueState, query: &Query) -> Vec<u8> {
    query.week.map(|week| vec![week]).unwrap_or_else(|| {
        state
            .evidence
            .iter()
            .filter(|entry| eligible(entry, query) && selected_projection(state, entry))
            .filter_map(|entry| entry.week)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    })
}

fn sum_known(values: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    let values: Vec<f64> = values.flatten().collect();
    (!values.is_empty()).then(|| values.iter().sum())
}

fn recent_mean(state: &LeagueState, player: &str, query: &Query) -> Option<f64> {
    let weeks: BTreeSet<_> = state
        .evidence
        .iter()
        .filter(|entry| {
            eligible(entry, query)
                && entry.player_id == player
                && matches!(entry.kind, EvidenceKind::Actual)
                && query
                    .week
                    .is_none_or(|week| entry.week.is_some_and(|value| value < week))
        })
        .filter_map(|entry| entry.week)
        .collect();
    let values: Vec<_> = weeks
        .into_iter()
        .rev()
        .filter_map(|week| points_at(state, player, week, query, EvidenceKind::Actual))
        .take(3)
        .collect();
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

pub(crate) fn metadata(state: &LeagueState, query: &Query) -> AnalysisMeta {
    metadata_for_player(state, query, None)
}

fn metadata_for_player(state: &LeagueState, query: &Query, player: Option<&str>) -> AnalysisMeta {
    let evidence: Vec<_> = state
        .evidence
        .iter()
        .filter(|entry| {
            eligible(entry, query)
                && selected_projection(state, entry)
                && query.week.is_none_or(|week| entry.week == Some(week))
                && player.is_none_or(|player| entry.player_id == player)
        })
        .collect();
    let mut warnings = Vec::new();
    if evidence.is_empty() {
        warnings.push("No evidence was available at this cutoff.".into());
    }
    if let Some(sources) = &state.config.projection_columns {
        if sources.is_empty() {
            warnings.push("No projection sources selected; forecasts are unavailable.".into());
        } else if !evidence
            .iter()
            .any(|entry| matches!(entry.kind, EvidenceKind::Projection))
        {
            warnings.push("No eligible projections from selected sources; other providers are not substituted.".into());
        }
    }
    if uses_season_totals(state, query) {
        warnings.push("Season-total starter proxy: candidates use season totals or available weekly sums in one feasible lineup; this is not a simulation of weekly starters, byes, or injuries.".into());
    }
    let scoring = PreparedScoring::new(&state.config.scoring);
    let estimated: BTreeSet<_> = evidence
        .iter()
        .flat_map(|entry| scoring.estimates(entry))
        .collect();
    if !estimated.is_empty() {
        warnings.push(format!(
            "Partial estimate: omitted stat contributions are zero for {}.",
            estimated.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    AnalysisMeta {
        lineup_basis: if uses_season_totals(state, query) {
            "season_total_proxy"
        } else {
            "weekly_lineups"
        }
        .into(),
        as_of: query.as_of,
        revision: state.revision,
        season: query.season,
        week: query.week,
        selected_projection_sources: state.config.projection_columns.clone(),
        scoring_fingerprint: state.config.scoring.fingerprint(),
        evidence_count: evidence.len(),
        latest_known_at: evidence.iter().map(|entry| entry.known_at).max(),
        warnings,
    }
}

fn season_points_at(state: &LeagueState, player: &str, query: &Query) -> Option<f64> {
    let mut latest: BTreeMap<(&str, Option<u8>), &Evidence> = BTreeMap::new();
    for entry in state.evidence.iter().filter(|entry| {
        entry.player_id == player
            && matches!(entry.kind, EvidenceKind::Projection)
            && eligible(entry, query)
            && selected_projection(state, entry)
    }) {
        let key = (entry.source.as_str(), entry.week);
        if latest.get(&key).is_none_or(|old| {
            (entry.known_at, entry.effective_at) >= (old.known_at, old.effective_at)
        }) {
            latest.insert(key, entry);
        }
    }
    let mut sources: BTreeMap<&str, Vec<&Evidence>> = BTreeMap::new();
    for ((source, _), entry) in latest {
        sources.entry(source).or_default().push(entry);
    }
    let scoring = PreparedScoring::new(&state.config.scoring);
    let values: Vec<_> = sources
        .into_values()
        .filter_map(|entries| {
            if let Some(season) = entries.iter().find(|entry| entry.week.is_none()) {
                scoring.score(season)
            } else {
                sum_known(entries.iter().map(|entry| scoring.score(entry)))
            }
        })
        .collect();
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

pub fn player_analysis(state: &LeagueState, player: &str, query: &Query) -> Result<PlayerAnalysis> {
    let player_record = require_player(state, player)?.clone();
    let roster = state.rosters.iter().find(|entry| entry.player_id == player);
    let weeks: Vec<_> = selected_weeks(state, query)
        .into_iter()
        .map(|week| {
            let outcome_time = state
                .evidence
                .iter()
                .filter(|entry| {
                    eligible(entry, query)
                        && entry.player_id == player
                        && entry.week == Some(week)
                        && matches!(entry.kind, EvidenceKind::Actual)
                })
                .map(|entry| entry.effective_at)
                .min();
            let projection_query = Query {
                as_of: outcome_time
                    .map_or(query.as_of, |time| query.as_of.min(time.saturating_sub(1))),
                ..*query
            };
            let projected = points_at(
                state,
                player,
                week,
                &projection_query,
                EvidenceKind::Projection,
            );
            let actual = points_at(state, player, week, query, EvidenceKind::Actual);
            let opportunity = state
                .evidence
                .iter()
                .filter(|entry| {
                    eligible(entry, query)
                        && entry.player_id == player
                        && entry.week == Some(week)
                        && matches!(entry.kind, EvidenceKind::Actual)
                })
                .max_by_key(|entry| (entry.known_at, entry.effective_at))
                .and_then(|entry| entry.opportunity);
            WeekMetrics {
                week,
                projected,
                actual,
                actual_minus_projected: actual.zip(projected).map(|(a, p)| a - p),
                opportunity,
            }
        })
        .collect();
    let projected_points = if query.week.is_none() {
        season_points_at(state, player, query)
    } else {
        sum_known(weeks.iter().map(|week| week.projected))
    };
    let actual_points = sum_known(weeks.iter().map(|week| week.actual));
    let recent_points = recent_mean(state, player, query);
    let projection_count = weeks.iter().filter(|week| week.projected.is_some()).count();
    let recent_minus_projection = recent_points
        .zip(sum_known(weeks.iter().map(|week| week.projected)))
        .filter(|_| projection_count > 0 && !uses_season_totals(state, query))
        .map(|(recent, projected)| recent - projected / projection_count as f64);
    let mut usage: BTreeMap<u8, &Evidence> = BTreeMap::new();
    for entry in state.evidence.iter().filter(|entry| {
        eligible(entry, query)
            && entry.player_id == player
            && matches!(entry.kind, EvidenceKind::Actual)
            && entry.opportunity.is_some()
            && query
                .week
                .is_none_or(|week| entry.week.is_some_and(|value| value < week))
    }) {
        let Some(week) = entry.week else { continue };
        if usage.get(&week).is_none_or(|old| {
            (entry.known_at, entry.effective_at) >= (old.known_at, old.effective_at)
        }) {
            usage.insert(week, entry);
        }
    }
    let last_two: Vec<_> = usage
        .values()
        .rev()
        .take(2)
        .filter_map(|entry| entry.opportunity)
        .collect();
    let opportunity_change = (last_two.len() == 2).then(|| last_two[0] - last_two[1]);
    let mut signals = Vec::new();
    if !matches!(
        player_record.status.to_lowercase().as_str(),
        "active" | "healthy" | ""
    ) {
        signals.push(format!("Status: {}", player_record.status));
    }
    if player_record.status.is_empty() {
        signals.push("Availability status is unknown.".into());
    }
    if query.week.is_some() && player_record.bye_week == query.week {
        signals.push("Bye this week.".into());
    }
    if let Some(delta) = recent_minus_projection {
        if delta.abs() >= 3.0 {
            signals.push(format!("Recent performance differs from forward projection by {delta:+.1} points per game; this does not establish a market price."));
        }
    }
    if let Some(change) = opportunity_change {
        signals.push(format!("Latest observed opportunity changed by {change:+.1}; units follow the imported source."));
    }
    let mut meta = metadata_for_player(state, query, Some(player));
    if projected_points.is_none() {
        meta.warnings.push("No eligible numeric projection.".into());
    }
    Ok(PlayerAnalysis {
        player: player_record,
        team_id: roster.map(|entry| entry.team_id.clone()),
        source: roster.map(|entry| entry.source.clone()),
        acquired_at: roster.map(|entry| entry.acquired_at),
        draft_pick: roster.and_then(|entry| entry.draft_pick),
        projected_points,
        actual_points,
        recent_points,
        recent_minus_projection,
        opportunity_change,
        weeks,
        signals,
        meta,
    })
}

pub(crate) fn active_roster_ids(state: &LeagueState, team: &str) -> Vec<String> {
    state
        .rosters
        .iter()
        .filter(|entry| entry.team_id == team && !entry.reserve)
        .map(|entry| entry.player_id.clone())
        .collect()
}

/// Exact small-roster assignment: each player can occupy at most one eligible slot.
pub fn optimize_lineup(
    state: &LeagueState,
    roster: &[String],
    query: &Query,
    week: u8,
) -> Result<LineupEvaluation> {
    let active: Vec<_> = roster
        .iter()
        .filter(|id| {
            !state
                .rosters
                .iter()
                .any(|entry| entry.player_id == **id && entry.reserve)
        })
        .cloned()
        .collect();
    optimize_lineup_prepared(state, &active, &PreparedAnalysis::new(state, query), week)
}

pub(crate) fn optimize_lineup_prepared(
    state: &LeagueState,
    roster: &[String],
    prepared: &PreparedAnalysis,
    week: u8,
) -> Result<LineupEvaluation> {
    let slots = &state.config.starters;
    if slots.len() > 18 {
        return Err(Error::Invalid(
            "lineup optimization supports at most 18 starting slots".into(),
        ));
    }
    let mut values = vec![f64::NEG_INFINITY; 1 << slots.len()];
    let mut choices: Vec<Vec<Option<String>>> = vec![Vec::new(); values.len()];
    values[0] = 0.0;
    choices[0] = vec![None; slots.len()];
    for player in roster.iter().collect::<BTreeSet<_>>() {
        let record = require_player(state, player)?;
        if !available_for_week(record, Some(week), prepared) {
            continue;
        }
        let Some(points) = prepared.projection(player, week) else {
            continue;
        };
        for mask in (0..values.len()).rev() {
            if !values[mask].is_finite() {
                continue;
            }
            for (index, slot) in slots.iter().enumerate() {
                if mask & (1 << index) != 0
                    || !slot
                        .positions
                        .iter()
                        .any(|position| position.eq_ignore_ascii_case(&record.position))
                {
                    continue;
                }
                let next = mask | (1 << index);
                let proposed = values[mask] + points;
                if proposed > values[next] {
                    values[next] = proposed;
                    choices[next] = choices[mask].clone();
                    choices[next][index] = Some(player.clone());
                }
            }
        }
    }
    // Fill as many legal slots as possible, even when all choices have negative forecasts.
    let best = (0..values.len())
        .filter(|mask| values[*mask].is_finite())
        .max_by(|left, right| {
            left.count_ones()
                .cmp(&right.count_ones())
                .then_with(|| values[*left].total_cmp(&values[*right]))
        })
        .unwrap_or(0);
    let starters = slots
        .iter()
        .enumerate()
        .map(|(index, slot)| {
            let player_id = choices[best][index].clone();
            let projected_points = player_id
                .as_deref()
                .and_then(|player| prepared.projection(player, week));
            LineupSlot {
                slot: slot.id.clone(),
                player_id,
                projected_points,
            }
        })
        .collect();
    Ok(LineupEvaluation {
        week,
        starters,
        projected_points: values[best],
        complete: best.count_ones() as usize == slots.len(),
    })
}

pub fn team_analysis(state: &LeagueState, team: &str, query: &Query) -> Result<TeamAnalysis> {
    let reliable = query
        .week
        .map(|_| crate::inseason::scoring_ready_state(state, query));
    let state = reliable.as_ref().unwrap_or(state);
    require_team(state, team)?;
    let roster = active_roster_ids(state, team);
    let players: Vec<_> = state
        .rosters
        .iter()
        .filter(|entry| entry.team_id == team)
        .map(|entry| player_analysis(state, &entry.player_id, query))
        .collect::<Result<_>>()?;
    let prepared = PreparedAnalysis::new(state, query);
    let lineups: Vec<_> = prepared
        .weeks
        .iter()
        .map(|week| optimize_lineup_prepared(state, &roster, &prepared, *week))
        .collect::<Result<_>>()?;
    let mut position_points = BTreeMap::new();
    for player in &players {
        if let Some(points) = player.projected_points {
            *position_points
                .entry(player.player.position.clone())
                .or_default() += points;
        }
    }
    let mut signals = Vec::new();
    for lineup in &lineups {
        if !lineup.complete {
            signals.push(format!("Week {} has unfilled projected starting slots; check eligibility, byes, and missing forecasts.", lineup.week));
        }
    }
    let mut bye_counts = BTreeMap::<u8, usize>::new();
    for player in &players {
        if let Some(week) = player.player.bye_week {
            *bye_counts.entry(week).or_default() += 1;
        }
    }
    for (week, count) in bye_counts {
        if count >= 2 {
            signals.push(format!("{count} rostered players share a week {week} bye."));
        }
    }
    Ok(TeamAnalysis {
        team_id: team.into(),
        projected_starting_points: lineups.iter().map(|lineup| lineup.projected_points).sum(),
        season_total_starting_points: prepared
            .season_total_context
            .then(|| utility_prepared(state, &roster, &prepared))
            .transpose()?,
        projected_roster_points: sum_known(players.iter().map(|player| player.projected_points)),
        actual_roster_points: sum_known(players.iter().map(|player| player.actual_points)),
        players,
        lineups,
        position_points,
        signals,
        meta: metadata(state, query),
    })
}

pub fn draft_board(state: &LeagueState, team: &str, query: &Query) -> Result<DraftBoard> {
    draft_board_with_registry(state, team, query, &StrategyRegistry::default())
}

fn projection_columns(
    state: &LeagueState,
    query: &Query,
) -> (
    Vec<ProjectionSource>,
    BTreeMap<String, Vec<SourceProjection>>,
) {
    let mut latest: BTreeMap<(&str, &str, Option<u8>), &Evidence> = BTreeMap::new();
    for entry in state.evidence.iter().filter(|entry| {
        eligible(entry, query)
            && matches!(entry.kind, EvidenceKind::Projection)
            && query.week.is_none_or(|week| entry.week == Some(week))
    }) {
        let key = (entry.source.as_str(), entry.player_id.as_str(), entry.week);
        if latest.get(&key).is_none_or(|old| {
            (entry.known_at, entry.effective_at) >= (old.known_at, old.effective_at)
        }) {
            latest.insert(key, entry);
        }
    }
    let expected_weeks = query.week.map_or_else(
        || {
            latest
                .keys()
                .filter_map(|(_, _, week)| *week)
                .max()
                .unwrap_or(18)
                .max(18) as usize
        },
        |_| 1,
    );
    let mut groups: BTreeMap<(&str, &str), Vec<&Evidence>> = BTreeMap::new();
    for ((source, player, _), entry) in latest {
        groups.entry((source, player)).or_default().push(entry);
    }
    let scoring = PreparedScoring::new(&state.config.scoring);
    let mut sources: BTreeMap<String, ProjectionSource> = BTreeMap::new();
    let mut bases: BTreeMap<&str, (bool, bool)> = BTreeMap::new();
    let mut players: BTreeMap<String, Vec<SourceProjection>> = BTreeMap::new();
    for ((source, player), mut entries) in groups {
        let seasonal = entries.iter().any(|entry| entry.week.is_none());
        if seasonal {
            entries.retain(|entry| entry.week.is_none());
        }
        let scored: Vec<_> = entries
            .iter()
            .filter_map(|entry| scoring.score(entry).map(|points| (*entry, points)))
            .collect();
        let points = sum_known(scored.iter().map(|(_, points)| Some(*points)));
        let covered = scored.len();
        let latest_known_at = entries.iter().map(|entry| entry.known_at).max().unwrap();
        let horizon = if seasonal {
            ProjectionHorizon::SeasonTotal
        } else {
            ProjectionHorizon::Weekly
        };
        let estimated_stats = scored
            .iter()
            .flat_map(|(entry, _)| scoring.estimates(entry))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let total = SourceProjection {
            estimated_stats,
            source: source.into(),
            points,
            horizon,
            covered_weeks: (!seasonal).then_some(covered),
            expected_weeks: (!seasonal).then_some(expected_weeks),
            latest_known_at,
        };
        let metadata = sources
            .entry(source.into())
            .or_insert_with(|| ProjectionSource {
                source: source.into(),
                scoring_basis: String::new(),
                horizons: Vec::new(),
                players: 0,
                latest_known_at,
            });
        metadata.latest_known_at = metadata.latest_known_at.max(latest_known_at);
        metadata.players += usize::from(points.is_some());
        if !metadata.horizons.contains(&horizon) {
            metadata.horizons.push(horizon);
            metadata.horizons.sort();
        }
        let basis = bases.entry(source).or_default();
        for entry in entries {
            basis.0 |= entry.stats.is_some();
            basis.1 |= entry.stats.is_none() && entry.points.is_some();
        }
        players.entry(player.into()).or_default().push(total);
    }
    for (source, metadata) in &mut sources {
        let basis = bases[source.as_str()];
        metadata.scoring_basis = crate::sources::scoring_basis(basis.0, basis.1);
    }
    (sources.into_values().collect(), players)
}

fn last_season_totals(state: &LeagueState, query: &Query) -> BTreeMap<String, (f64, usize)> {
    let Some(season) = query.season.checked_sub(1) else {
        return BTreeMap::new();
    };
    let mut latest: BTreeMap<(&str, u8), &Evidence> = BTreeMap::new();
    for entry in state.evidence.iter().filter(|entry| {
        entry.season == season
            && matches!(entry.kind, EvidenceKind::Actual)
            && entry.known_at <= query.as_of
            && entry.effective_at <= query.as_of
    }) {
        let Some(week) = entry.week else { continue };
        let key = (entry.player_id.as_str(), week);
        if latest.get(&key).is_none_or(|old| {
            (entry.known_at, entry.effective_at, &entry.source)
                >= (old.known_at, old.effective_at, &old.source)
        }) {
            latest.insert(key, entry);
        }
    }
    let scoring = PreparedScoring::new(&state.config.scoring);
    let mut totals: BTreeMap<String, (f64, usize)> = BTreeMap::new();
    for ((player, _), entry) in latest {
        if let Some(points) = scoring.score(entry) {
            let total = totals.entry(player.into()).or_default();
            total.0 += points;
            total.1 += 1;
        }
    }
    totals
}

pub fn draft_board_with_registry(
    state: &LeagueState,
    team: &str,
    query: &Query,
    registry: &StrategyRegistry,
) -> Result<DraftBoard> {
    require_team(state, team)?;
    let definitions = registry.definitions();
    let context = StrategyContext::for_draft(state, team, query)?;
    let (projection_sources, mut source_projections) = projection_columns(state, query);
    let last_season = last_season_totals(state, query);
    let visible_projection_sources = projection_sources
        .iter()
        .filter(|source| {
            state
                .config
                .projection_columns
                .as_ref()
                .is_none_or(|columns| columns.contains(&source.source))
        })
        .map(|source| source.source.clone())
        .collect();
    let mut rows = Vec::new();
    for player in state.players.values() {
        let owner = state
            .rosters
            .iter()
            .find(|entry| entry.player_id == player.id);
        let scores = definitions
            .iter()
            .map(|definition| {
                if owner.is_some() {
                    Ok(StrategyScore {
                        strategy: definition.id.clone(),
                        value: None,
                        explanation: "Player already rostered.".into(),
                    })
                } else {
                    registry.score(&definition.id, &context, &player.id)
                }
            })
            .collect::<Result<_>>()?;
        let vona = context.vona.get_or_init(|| prepare_vona(&context));
        let next = vona.baselines.get(&player.position.to_uppercase());
        let rank = context.rankings.rows.get(&player.id);
        rows.push(DraftRow {
            espn_rank: rank.map(|entry| entry.rank),
            espn_rank_known_at: rank.map(|entry| entry.known_at),
            espn_rank_effective_at: rank.map(|entry| entry.effective_at),
            vona_baseline_player_id: next.and_then(|baseline| baseline.player_id.clone()),
            vona_baseline_points: next.and_then(|baseline| baseline.points),
            reference_vona_baseline_player_id: None,
            reference_vona_baseline_points: None,
            projected_estimated_stats: context
                .prepared
                .player_estimates
                .get(&player.id)
                .map(|fields| fields.iter().cloned().collect())
                .unwrap_or_default(),
            reference_projected_estimated_stats: Vec::new(),
            player: player.clone(),
            owner: owner.map(|entry| entry.team_id.clone()),
            pick: state
                .draft
                .iter()
                .find(|pick| pick.player_id == player.id)
                .map(|pick| pick.pick),
            projected_points: context.prepared.projected_total(&player.id),
            upside_points: context.prepared.upside_totals.get(&player.id).copied(),
            reference_upside_points: None,
            value_projected_points: context.value_prepared().projected_total(&player.id),
            projected_covered_weeks: context.prepared.projected_covered_weeks(&player.id),
            recent_points: context.prepared.recent_mean(&player.id),
            last_season_points: last_season.get(&player.id).map(|total| total.0),
            last_season_covered_weeks: last_season.get(&player.id).map_or(0, |total| total.1),
            reference_projected_points: None,
            reference_projected_covered_weeks: Some(0),
            reference_scores: Vec::new(),
            last_season_reference_points: None,
            last_season_reference_covered_weeks: 0,
            scores,
            source_projections: source_projections.remove(&player.id).unwrap_or_default(),
        });
    }
    rows.sort_by(|left, right| {
        right
            .projected_points
            .unwrap_or(f64::NEG_INFINITY)
            .total_cmp(&left.projected_points.unwrap_or(f64::NEG_INFINITY))
            .then_with(|| left.player.id.cmp(&right.player.id))
    });
    let mut rosters_by_position: BTreeMap<String, Vec<RosterEntry>> = BTreeMap::new();
    for entry in &state.rosters {
        if let Some(player) = state.players.get(&entry.player_id) {
            rosters_by_position
                .entry(player.position.clone())
                .or_default()
                .push(entry.clone());
        }
    }
    let mut meta = metadata(state, query);
    meta.lineup_basis = if context.value_prepared().season_total_context {
        "season_total_proxy"
    } else {
        "weekly_lineups"
    }
    .into();
    meta.warnings.push("Roster gain measures projected starting points. It does not model future pick survival, championship probability, or bench injury insurance.".into());
    let missing = rows
        .iter()
        .filter(|row| row.projected_points.is_none())
        .count();
    if missing > 0 {
        meta.warnings.push(format!("{missing} players have no usable numeric projection; unknown production is not a zero-point forecast."));
    }
    Ok(DraftBoard {
        value_projection: state.config.value_projection.clone(),
        upside_optimism: state.config.upside_optimism,
        upside_basis: "Heuristic scenario: selected-source mean + optimism × (highest selected-source total − mean). Zero optimism is consensus; one is the highest eligible forecast. One source gives no increase; no usable source remains unknown. Season totals take precedence over weekly sums per source. Season-view upside lineup gain uses these totals as a starter proxy, avoiding compounded weekly source highs. This is not an empirical probability or calibrated ceiling.".into(),
        espn_rank_source: context.rankings.source.clone(),
        vor_baselines: context.value_prepared().baselines.values().cloned().collect(),
        reference_vor_baselines: Vec::new(),
        vona: context
            .vona
            .get_or_init(|| prepare_vona(&context))
            .context
            .clone(),
        estimated_stats: context.prepared.estimates.union(&context.value_prepared().estimates).cloned().collect(),
        reference_estimated_stats: Vec::new(),
        team_id: team.into(),
        strategies: definitions,
        selected_projection_sources: state.config.projection_columns.clone(),
        last_season: query.season.saturating_sub(1),
        reference_scoring: None,
        projection_sources,
        visible_projection_sources,
        players: rows,
        rosters_by_position,
        meta,
    })
}

pub fn draft_board_comparison(
    state: &LeagueState,
    team: &str,
    query: &Query,
    preset: &str,
    registry: &StrategyRegistry,
) -> Result<DraftBoard> {
    let scoring = crate::Scoring::preset(preset)?;
    let mut board = draft_board_with_registry(state, team, query, registry)?;
    if scoring == state.config.scoring {
        return Ok(board);
    }
    let mut reference = state.clone();
    reference.config.scoring = scoring.clone();
    let context = StrategyContext::for_draft(&reference, team, query)?;
    let last_season = last_season_totals(&reference, query);
    board.reference_estimated_stats = context
        .prepared
        .estimates
        .union(&context.value_prepared().estimates)
        .cloned()
        .collect();
    board.reference_vor_baselines = context
        .value_prepared()
        .baselines
        .values()
        .cloned()
        .collect();
    let vona = context.vona.get_or_init(|| prepare_vona(&context));
    for row in &mut board.players {
        let next = vona.baselines.get(&row.player.position.to_uppercase());
        row.reference_vona_baseline_player_id =
            next.and_then(|baseline| baseline.player_id.clone());
        row.reference_vona_baseline_points = next.and_then(|baseline| baseline.points);
        row.reference_projected_estimated_stats = context
            .prepared
            .player_estimates
            .get(&row.player.id)
            .map(|fields| fields.iter().cloned().collect())
            .unwrap_or_default();
        row.reference_projected_points = context.prepared.projected_total(&row.player.id);
        row.reference_upside_points = context.prepared.upside_totals.get(&row.player.id).copied();
        row.reference_projected_covered_weeks =
            context.prepared.projected_covered_weeks(&row.player.id);
        row.last_season_reference_points = last_season.get(&row.player.id).map(|total| total.0);
        row.last_season_reference_covered_weeks =
            last_season.get(&row.player.id).map_or(0, |total| total.1);
        row.reference_scores = board
            .strategies
            .iter()
            .map(|definition| {
                if row.owner.is_some() {
                    Ok(StrategyScore {
                        strategy: definition.id.clone(),
                        value: None,
                        explanation: "Player already rostered.".into(),
                    })
                } else {
                    registry.score(&definition.id, &context, &row.player.id)
                }
            })
            .collect::<Result<_>>()?;
    }
    board.reference_scoring = Some(ReferenceScoring {
        id: preset.into(),
        label: match preset { "non-ppr" => "Non-PPR", "half-ppr" => "Half PPR", _ => "PPR" }.into(),
        scoring_fingerprint: scoring.fingerprint(),
        scoring,
        basis: "Comparison under reference scoring rules; raw stats are rescored and supplied points require matching rules.".into(),
    });
    Ok(board)
}

fn legal_roster(state: &LeagueState, roster: &[String]) -> bool {
    if roster.len() > state.config.starters.len() + state.config.bench_slots {
        return false;
    }
    state
        .config
        .position_limits
        .iter()
        .all(|(position, limit)| {
            roster
                .iter()
                .filter(|id| {
                    state
                        .players
                        .get(*id)
                        .is_some_and(|player| player.position.eq_ignore_ascii_case(position))
                })
                .count()
                <= *limit
        })
}

pub fn waiver_candidates(
    state: &LeagueState,
    team: &str,
    query: &Query,
    limit: usize,
) -> Result<Vec<WaiverEvaluation>> {
    waiver_candidates_with_strategy(
        state,
        team,
        query,
        state
            .config
            .strategies
            .first()
            .map(String::as_str)
            .unwrap_or("projected"),
        limit,
    )
}

pub fn waiver_candidates_with_strategy(
    state: &LeagueState,
    team: &str,
    query: &Query,
    strategy: &str,
    limit: usize,
) -> Result<Vec<WaiverEvaluation>> {
    require_team(state, team)?;
    let models = strategy_models(state, team, query, &StrategyRegistry::default())?;
    let primary = models
        .iter()
        .find(|model| model.id == strategy)
        .ok_or_else(|| Error::Invalid(format!("unknown strategy: {strategy}")))?;
    let before = active_roster_ids(state, team);
    let prepared = PreparedAnalysis::new(state, query);
    let primary_roster = PreparedRoster::new(state, team, &primary.prepared)?;
    let before_points = utility_prepared(state, &before, &prepared)?;
    let mut opportunities = Vec::new();
    for player in state.players.keys() {
        if state.rosters.iter().any(|entry| &entry.player_id == player)
            || primary.prepared.projected_total(player).is_none()
        {
            continue;
        }
        let (drop, gain) = primary_roster.best_add(state, &primary.prepared, player)?;
        if gain.is_some_and(|gain| gain > 0.0) {
            let mut after: Vec<_> = before
                .iter()
                .filter(|id| Some(*id) != drop.as_ref())
                .cloned()
                .collect();
            after.push(player.clone());
            let after_points = utility_prepared(state, &after, &prepared)?;
            opportunities.push(WaiverEvaluation {
                team_id: team.into(),
                add: player.clone(),
                drop,
                projected_gain: after_points - before_points,
                before_points,
                after_points,
                strategy_gains: strategy_deltas(state, &before, &after, &models)?,
                explanation: format!(
                    "{} Projected gain uses {}{}. Acquisition probability and bid price are not estimated.",
                    primary.explanation,
                    if prepared.season_total_context { "a season-total starter proxy" } else { "weekly starting-lineup forecasts" },
                    if prepared.estimates.is_empty() { "" } else { " and is a partial estimate" }
                ),
            });
        }
    }
    opportunities.sort_by(|left, right| {
        let score = |value: &WaiverEvaluation| {
            value
                .strategy_gains
                .iter()
                .find(|gain| gain.strategy == strategy)
                .and_then(|gain| gain.value)
                .unwrap_or(f64::NEG_INFINITY)
        };
        score(right)
            .total_cmp(&score(left))
            .then_with(|| left.add.cmp(&right.add))
    });
    opportunities.truncate(limit.min(1000));
    Ok(opportunities)
}

/// Pure simultaneous simulation; any necessary drops are returned explicitly.
pub fn evaluate_trade(
    state: &LeagueState,
    transfers: &[Transfer],
    query: &Query,
) -> Result<TradeEvaluation> {
    let team = transfers
        .first()
        .ok_or_else(|| Error::Invalid("trade requires at least one transfer".into()))?
        .from
        .as_str();
    let models = strategy_models(state, team, query, &StrategyRegistry::default())?;
    let prepared = PreparedAnalysis::new(state, query);
    evaluate_trade_prepared(state, transfers, &prepared, &models, &prepared)
}

fn evaluate_trade_prepared(
    state: &LeagueState,
    transfers: &[Transfer],
    prepared: &PreparedAnalysis,
    models: &[StrategyModel],
    drop_prepared: &PreparedAnalysis,
) -> Result<TradeEvaluation> {
    if transfers.is_empty() {
        return Err(Error::Invalid(
            "trade requires at least one transfer".into(),
        ));
    }
    if transfers.iter().any(|transfer| {
        state
            .rosters
            .iter()
            .any(|entry| entry.player_id == transfer.player && entry.reserve)
    }) {
        return Err(Error::Invalid("Reserve-player trade analysis requires a separate activation scenario; reserve assets are not projected active starters".into()));
    }
    let mut seen = BTreeSet::new();
    let mut affected = BTreeSet::new();
    for transfer in transfers {
        require_player(state, &transfer.player)?;
        require_team(state, &transfer.from)?;
        require_team(state, &transfer.to)?;
        if transfer.from == transfer.to || !seen.insert(&transfer.player) {
            return Err(Error::Invalid(
                "trade must move each player once to a different team".into(),
            ));
        }
        if !state
            .rosters
            .iter()
            .any(|entry| entry.player_id == transfer.player && entry.team_id == transfer.from)
        {
            return Err(Error::Invalid(format!(
                "{} does not own {}",
                transfer.from, transfer.player
            )));
        }
        affected.insert(transfer.from.clone());
        affected.insert(transfer.to.clone());
    }
    let mut teams = Vec::new();
    for team in affected {
        let before = active_roster_ids(state, &team);
        let mut after: Vec<_> = before
            .iter()
            .filter(|player| {
                !transfers
                    .iter()
                    .any(|transfer| transfer.from == team && &transfer.player == *player)
            })
            .cloned()
            .collect();
        after.extend(
            transfers
                .iter()
                .filter(|transfer| transfer.to == team)
                .map(|transfer| transfer.player.clone()),
        );
        let mut required_drops = Vec::new();
        while !legal_roster(state, &after) {
            let mut best = None;
            for (index, player) in after.iter().enumerate() {
                let mut candidate = after.clone();
                candidate.remove(index);
                let position = &require_player(state, player)?.position;
                let over_positions: Vec<_> = state
                    .config
                    .position_limits
                    .iter()
                    .filter(|(position, limit)| {
                        after
                            .iter()
                            .filter(|id| {
                                state.players.get(*id).is_some_and(|player| {
                                    player.position.eq_ignore_ascii_case(position)
                                })
                            })
                            .count()
                            > **limit
                    })
                    .map(|(position, _)| position)
                    .collect();
                if !over_positions.is_empty()
                    && !over_positions
                        .iter()
                        .any(|over| over.eq_ignore_ascii_case(position))
                {
                    continue;
                }
                let points = utility_prepared(state, &candidate, drop_prepared)?;
                if best
                    .as_ref()
                    .is_none_or(|(_, old): &(usize, f64)| points > *old)
                {
                    best = Some((index, points));
                }
            }
            let Some((index, _)) = best else {
                return Err(Error::Invalid(
                    "trade has no feasible roster completion".into(),
                ));
            };
            required_drops.push(after.remove(index));
        }
        let before_points = utility_prepared(state, &before, prepared)?;
        let after_points = utility_prepared(state, &after, prepared)?;
        let recent_before = sum_known(before.iter().map(|player| prepared.recent_mean(player)));
        let recent_after = sum_known(after.iter().map(|player| prepared.recent_mean(player)));
        teams.push(TeamTradeValue {
            team_id: team,
            before_points,
            after_points,
            projected_gain: after_points - before_points,
            recent_points_change: recent_after
                .zip(recent_before)
                .map(|(after, before)| after - before),
            required_drops,
            strategy_gains: strategy_deltas(state, &before, &after, models)?,
        });
    }
    let mut warnings = vec!["Partner value is an estimate of roster fit, not a trade acceptance probability. No trade is executed by this analysis.".into()];
    if prepared.season_total_context {
        warnings.push("Season-total starter proxy; weekly performance is not simulated.".into());
    }
    if !prepared.estimates.is_empty() {
        warnings.push(format!(
            "Partial estimate; omitted contributions are zero for {}.",
            prepared
                .estimates
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if transfers
        .iter()
        .any(|transfer| prepared.projected_total(&transfer.player).is_none())
    {
        warnings.push("At least one transferred player lacks a numeric projection; totals are incomplete and unknown production is not zero.".into());
    }
    if teams.iter().any(|team| !team.required_drops.is_empty()) {
        warnings.push("Complete the listed drops when executing this proposal. Multiple required drops are chosen sequentially.".into());
    }
    Ok(TradeEvaluation {
        transfers: transfers.to_vec(),
        teams,
        warnings,
    })
}

pub fn search_trades(
    state: &LeagueState,
    team: &str,
    query: &Query,
    limit: usize,
) -> Result<Vec<TradeEvaluation>> {
    search_trades_with_strategy(
        state,
        team,
        query,
        state
            .config
            .strategies
            .first()
            .map(String::as_str)
            .unwrap_or("projected"),
        limit,
    )
}

pub fn search_trades_with_strategy(
    state: &LeagueState,
    team: &str,
    query: &Query,
    strategy: &str,
    limit: usize,
) -> Result<Vec<TradeEvaluation>> {
    require_team(state, team)?;
    let prepared = PreparedAnalysis::new(state, query);
    let models = strategy_models(state, team, query, &StrategyRegistry::default())?;
    let primary = models
        .iter()
        .find(|model| model.id == strategy)
        .ok_or_else(|| Error::Invalid(format!("unknown strategy: {strategy}")))?;
    let mine = trade_candidates(state, team, &primary.prepared);
    let mut results = Vec::new();
    for partner in state
        .config
        .teams
        .iter()
        .filter(|candidate| candidate.id != team)
    {
        let theirs = trade_candidates(state, &partner.id, &primary.prepared);
        let mine_bundles = bundles(&mine);
        let their_bundles = bundles(&theirs);
        for outgoing in &mine_bundles {
            for incoming in &their_bundles {
                if outgoing.len() > 1 && incoming.len() > 1 {
                    continue;
                }
                let mut transfers: Vec<_> = outgoing
                    .iter()
                    .map(|player| Transfer {
                        player: player.clone(),
                        from: team.into(),
                        to: partner.id.clone(),
                    })
                    .collect();
                transfers.extend(incoming.iter().map(|player| Transfer {
                    player: player.clone(),
                    from: partner.id.clone(),
                    to: team.into(),
                }));
                if let Ok(evaluation) = evaluate_trade_prepared(
                    state,
                    &transfers,
                    &prepared,
                    std::slice::from_ref(primary),
                    &primary.prepared,
                ) {
                    if evaluation
                        .teams
                        .iter()
                        .find(|value| value.team_id == team)
                        .is_some_and(|value| {
                            value.strategy_gains.iter().any(|gain| {
                                gain.strategy == strategy
                                    && gain.value.is_some_and(|value| value > 0.0)
                            })
                        })
                    {
                        results.push(evaluation);
                    }
                }
            }
        }
    }
    let gain = |evaluation: &TradeEvaluation| {
        evaluation
            .teams
            .iter()
            .find(|value| value.team_id == team)
            .and_then(|value| {
                value
                    .strategy_gains
                    .iter()
                    .find(|gain| gain.strategy == strategy)
            })
            .and_then(|gain| gain.value)
            .unwrap_or(f64::NEG_INFINITY)
    };
    results.sort_by(|left, right| gain(right).total_cmp(&gain(left)));
    results.truncate(limit.min(100));
    for result in &mut results {
        for team in &mut result.teams {
            let before = active_roster_ids(state, &team.team_id);
            let mut after: Vec<_> = before
                .iter()
                .filter(|player| {
                    !result.transfers.iter().any(|transfer| {
                        transfer.from == team.team_id && &transfer.player == *player
                    })
                })
                .cloned()
                .collect();
            after.extend(
                result
                    .transfers
                    .iter()
                    .filter(|transfer| transfer.to == team.team_id)
                    .map(|transfer| transfer.player.clone()),
            );
            after.retain(|player| !team.required_drops.contains(player));
            team.strategy_gains = strategy_deltas(state, &before, &after, &models)?;
        }
        result.warnings.push(format!("Search covers up to eight {strategy}-ranked assets per team and 1-for-1 / 2-for-1 exchanges. Partner gains are shown separately."));
    }
    Ok(results)
}

fn trade_candidates(state: &LeagueState, team: &str, prepared: &PreparedAnalysis) -> Vec<String> {
    let mut players = active_roster_ids(state, team);
    players.sort_by(|left, right| {
        prepared
            .projected_total(right)
            .unwrap_or(f64::NEG_INFINITY)
            .total_cmp(&prepared.projected_total(left).unwrap_or(f64::NEG_INFINITY))
            .then_with(|| left.cmp(right))
    });
    players.truncate(8);
    players
}

fn bundles(players: &[String]) -> Vec<Vec<String>> {
    let mut result: Vec<_> = players.iter().map(|player| vec![player.clone()]).collect();
    for left in 0..players.len() {
        for right in left + 1..players.len() {
            result.push(vec![players[left].clone(), players[right].clone()]);
        }
    }
    result
}

/// Descriptive alignment, with five neutral pseudo-observations for sparse history.
pub fn opponent_profile(db: &Database, team: &str, query: &Query) -> Result<OpponentProfile> {
    let state = crate::engine::snapshot(db, query.as_of)?;
    require_team(&state, team)?;
    let registry = StrategyRegistry::default();
    let mut aggregates: BTreeMap<(String, String), (usize, usize, f64)> = BTreeMap::new();
    let mut observations = 0;
    let mut excluded_observations = 0;
    for event in db
        .events
        .iter()
        .filter(|event| event.recorded_at <= query.as_of && event.effective_at <= query.as_of)
    {
        let (action, player) = match &event.action {
            Action::Draft {
                team: actor,
                player,
                ..
            } if actor == team => ("draft", player),
            Action::Add {
                team: actor,
                player,
                ..
            } if actor == team => ("add", player),
            Action::Drop {
                team: actor,
                player,
            } if actor == team => ("drop", player),
            _ => continue,
        };
        observations += 1;
        let cutoff = event.recorded_at.min(event.effective_at);
        // Prefix excludes this decision and later same-second events, but retains earlier imports.
        let mut prefix = db.clone();
        prefix
            .events
            .retain(|prior| prior.revision < event.revision);
        let Ok(before) = crate::engine::snapshot(&prefix, cutoff) else {
            excluded_observations += 1;
            continue;
        };
        if before.config.season != query.season || !before.players.contains_key(player) {
            excluded_observations += 1;
            continue;
        }
        let decision_query = Query {
            season: query.season,
            week: None,
            as_of: cutoff,
        };
        let context = StrategyContext::new(&before, team, &decision_query)?;
        let options: Vec<_> = if action == "drop" {
            active_roster_ids(&before, team)
        } else {
            before
                .players
                .keys()
                .filter(|player| {
                    !before
                        .rosters
                        .iter()
                        .any(|entry| &entry.player_id == *player)
                })
                .cloned()
                .collect()
        };
        let mut included = false;
        for definition in registry.definitions() {
            // The acquisition-value strategy is not a drop policy.
            if action == "drop" && definition.id == "roster_marginal" {
                continue;
            }
            let scored: Vec<_> = options
                .iter()
                .filter_map(|candidate| {
                    registry
                        .score(&definition.id, &context, candidate)
                        .ok()
                        .and_then(|score| score.value)
                        .map(|value| (candidate, value))
                })
                .collect();
            let Some((_, chosen)) = scored.iter().find(|(candidate, _)| *candidate == player)
            else {
                continue;
            };
            if scored.len() < 2 {
                continue;
            }
            let better = scored
                .iter()
                .filter(|(_, value)| {
                    if action == "drop" {
                        value < chosen
                    } else {
                        value > chosen
                    }
                })
                .count();
            let tied = scored
                .iter()
                .filter(|(_, value)| (*value - *chosen).abs() < 1e-9)
                .count();
            let percentile = 1.0
                - (better as f64 + (tied.saturating_sub(1)) as f64 / 2.0)
                    / (scored.len() - 1) as f64;
            let entry = aggregates
                .entry((action.into(), definition.id))
                .or_default();
            entry.0 += 1;
            entry.1 += usize::from(better == 0);
            entry.2 += percentile;
            included = true;
        }
        if !included {
            excluded_observations += 1;
        }
    }
    let alignments = aggregates
        .into_iter()
        .map(
            |((action, strategy), (count, top, total))| StrategyAlignment {
                action,
                strategy,
                comparable_decisions: count,
                top_choice_count: top,
                mean_chosen_percentile: total / count as f64,
                shrunk_alignment: (total + 2.5) / (count as f64 + 5.0),
            },
        )
        .collect();
    Ok(OpponentProfile { team_id:team.into(),observations,excluded_observations,alignments,
        explanation:"Observed choices ranked against contemporaneously available alternatives. Alignment shrinks toward 0.5 using five neutral observations; it is not a probability of manager intent or trade acceptance. Actions can align with several strategies.".into() })
}
