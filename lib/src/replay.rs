//! Historical roster evaluation. Outcomes never enter a decision snapshot.
use serde::{Deserialize, Serialize};

use crate::analysis::{
    self, AnalysisMeta, LineupEvaluation, StrategyContext, StrategyDefinition, StrategyRegistry,
};
use crate::model::*;
use crate::{Error, Result};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayStrategy {
    pub strategy: String,
    pub recommended_available: Option<String>,
    pub recommendation_score: Option<f64>,
    pub lineup: LineupEvaluation,
    pub actual_starting_points: Option<f64>,
    pub actual_minus_projected: Option<f64>,
    pub outcome_player_count: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayWeek {
    pub week: u8,
    pub meta: AnalysisMeta,
    pub comparisons: Vec<ReplayStrategy>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayReport {
    pub team_id: String,
    pub strategies: Vec<StrategyDefinition>,
    pub weeks: Vec<ReplayWeek>,
    pub warnings: Vec<String>,
}

pub fn replay(db: &Database, team: &str, queries: &[Query]) -> Result<ReplayReport> {
    replay_with_registry(db, team, queries, &StrategyRegistry::default())
}

pub fn replay_with_registry(
    db: &Database,
    team: &str,
    queries: &[Query],
    registry: &StrategyRegistry,
) -> Result<ReplayReport> {
    let definitions = registry.definitions();
    let mut weeks = Vec::new();
    for query in queries {
        let week = query
            .week
            .ok_or_else(|| Error::Invalid("replay requires explicit weekly cutoffs".into()))?;
        let state = crate::engine::snapshot(db, query.as_of)?;
        if !state
            .config
            .teams
            .iter()
            .any(|candidate| candidate.id == team)
        {
            return Err(Error::Invalid(format!(
                "team {team} did not exist at cutoff {}",
                query.as_of
            )));
        }
        let roster = analysis::active_roster_ids(&state, team);
        let context = StrategyContext::new(&state, team, query)?;
        let mut comparisons = Vec::new();
        for definition in &definitions {
            let mut best: Option<(String, f64)> = None;
            for player in state.players.keys().filter(|player| {
                !state
                    .rosters
                    .iter()
                    .any(|entry| &entry.player_id == *player)
            }) {
                if let Some(score) = registry.score(&definition.id, &context, player)?.value {
                    if best.as_ref().is_none_or(|(_, old)| {
                        if definition.higher_is_better {
                            score > *old
                        } else {
                            score < *old
                        }
                    }) {
                        best = Some((player.clone(), score));
                    }
                }
            }
            // Acquisition marginal value shares the projected-points lineup objective.
            let lineup = if definition.id == "projected" || definition.id == "roster_marginal" {
                analysis::optimize_lineup(&state, &roster, query, week)?
            } else {
                let mut scored = state.clone();
                scored.config.projection_columns = None;
                scored.evidence.retain(|entry| {
                    !(matches!(entry.kind, EvidenceKind::Projection)
                        && entry.week == Some(week)
                        && entry.season == query.season)
                });
                for player in &roster {
                    if let Some(value) = registry.score(&definition.id, &context, player)?.value {
                        scored.evidence.push(Evidence {
                            withdrawn: false,
                            player_id: player.clone(),
                            season: query.season,
                            week: Some(week),
                            kind: EvidenceKind::Projection,
                            source: format!("replay:{}", definition.id),
                            known_at: query.as_of,
                            effective_at: query.as_of,
                            points: Some(if definition.higher_is_better {
                                value
                            } else {
                                -value
                            }),
                            stats: None,
                            opportunity: None,
                            unavailable_stats: Vec::new(),
                            estimated_stats: Vec::new(),
                            scoring_fingerprint: None,
                        });
                    }
                }
                let mut selected = analysis::optimize_lineup(&scored, &roster, query, week)?;
                // Display genuine forecast points, not the policy's ranking units.
                for starter in &mut selected.starters {
                    starter.projected_points = starter.player_id.as_deref().and_then(|player| {
                        analysis::points_at(&state, player, week, query, EvidenceKind::Projection)
                    });
                }
                selected.projected_points = selected
                    .starters
                    .iter()
                    .filter_map(|starter| starter.projected_points)
                    .sum();
                selected
            };
            // Outcomes are loaded only after selection and retain historical scoring.
            let mut outcome_state = state.clone();
            outcome_state.evidence = db.state.evidence.clone();
            let outcome_query = Query {
                as_of: i64::MAX,
                ..*query
            };
            let values: Vec<_> = lineup
                .starters
                .iter()
                .filter_map(|starter| {
                    starter.player_id.as_deref().and_then(|player| {
                        analysis::points_at(
                            &outcome_state,
                            player,
                            week,
                            &outcome_query,
                            EvidenceKind::Actual,
                        )
                    })
                })
                .collect();
            let actual_starting_points = (lineup.complete && values.len() == lineup.starters.len())
                .then(|| values.iter().sum::<f64>());
            let complete_projection = lineup
                .starters
                .iter()
                .all(|starter| starter.projected_points.is_some());
            let actual_minus_projected = actual_starting_points
                .filter(|_| complete_projection)
                .map(|actual| actual - lineup.projected_points);
            comparisons.push(ReplayStrategy {
                strategy: definition.id.clone(),
                recommended_available: best.as_ref().map(|(player, _)| player.clone()),
                recommendation_score: best.map(|(_, score)| score),
                lineup,
                actual_starting_points,
                actual_minus_projected,
                outcome_player_count: values.len(),
            });
        }
        weeks.push(ReplayWeek {
            week,
            meta: analysis::metadata(&state, query),
            comparisons,
        });
    }
    Ok(ReplayReport { team_id:team.into(),strategies:definitions,weeks,warnings:vec![
        "Evaluates recorded historical rosters and recommendations using evidence known at each cutoff; it does not simulate downstream acquisitions or alternate draft histories.".into(),
        "Actual outcomes use the latest imported actuals and may include later corrections. They never enter the decision snapshot.".into(),
        "Choose cutoffs before kickoff. Game-level lock times are not recorded, so this report cannot certify pre-kickoff lineup availability.".into(),
        "Roster-aware value and projected points share a starting-lineup objective; differences concern acquisition recommendations. Synthetic data verifies mechanics, not strategy outperformance.".into(),
    ] })
}
