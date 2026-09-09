use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{EvidenceKind, LeagueState};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SourceSummary {
    pub estimated_stats: Vec<String>,
    pub source: String,
    pub scoring_basis: String,
    pub kind: EvidenceKind,
    pub season: u16,
    pub weeks: Vec<u8>,
    pub players: usize,
    pub records: usize,
    pub season_total_records: usize,
    pub earliest_known_at: i64,
    pub latest_known_at: i64,
    pub latest_effective_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SourceReport {
    pub revision: u64,
    pub as_of: i64,
    pub scoring_fingerprint: String,
    pub sources: Vec<SourceSummary>,
}

pub fn data_sources(
    state: &LeagueState,
    season: Option<u16>,
    week: Option<u8>,
    as_of: i64,
) -> SourceReport {
    let mut groups = BTreeMap::new();
    let weights = serde_json::to_value(&state.config.scoring).unwrap_or_default();
    for entry in state.evidence.iter().filter(|entry| {
        entry.known_at <= as_of
            && entry.effective_at <= as_of
            && season.is_none_or(|season| entry.season == season)
            && week.is_none_or(|week| entry.week == Some(week))
    }) {
        let key = (
            entry.source.as_str(),
            matches!(entry.kind, EvidenceKind::Projection),
            entry.season,
        );
        let (summary, players, weeks, has_stats, has_points) =
            groups.entry(key).or_insert_with(|| {
                (
                    SourceSummary {
                        estimated_stats: Vec::new(),
                        source: entry.source.clone(),
                        scoring_basis: String::new(),
                        kind: entry.kind,
                        season: entry.season,
                        weeks: Vec::new(),
                        players: 0,
                        records: 0,
                        season_total_records: 0,
                        earliest_known_at: entry.known_at,
                        latest_known_at: entry.known_at,
                        latest_effective_at: entry.effective_at,
                    },
                    BTreeSet::new(),
                    BTreeSet::new(),
                    false,
                    false,
                )
            });
        summary.records += 1;
        for field in &entry.estimated_stats {
            if weights
                .get(field)
                .and_then(serde_json::Value::as_f64)
                .is_some_and(|weight| weight != 0.)
                && !summary.estimated_stats.contains(field)
            {
                summary.estimated_stats.push(field.clone());
                summary.estimated_stats.sort();
            }
        }
        summary.earliest_known_at = summary.earliest_known_at.min(entry.known_at);
        summary.latest_known_at = summary.latest_known_at.max(entry.known_at);
        summary.latest_effective_at = summary.latest_effective_at.max(entry.effective_at);
        players.insert(entry.player_id.as_str());
        if let Some(week) = entry.week {
            weeks.insert(week);
        } else {
            summary.season_total_records += 1;
        }
        *has_stats |= entry.stats.is_some();
        *has_points |= entry.stats.is_none() && entry.points.is_some();
    }
    SourceReport {
        revision: state.revision,
        as_of,
        scoring_fingerprint: state.config.scoring.fingerprint(),
        sources: groups
            .into_values()
            .map(|(mut summary, players, weeks, has_stats, has_points)| {
                summary.players = players.len();
                summary.weeks = weeks.into_iter().collect();
                summary.scoring_basis = scoring_basis(has_stats, has_points);
                summary
            })
            .collect(),
    }
}

pub(crate) fn scoring_basis(has_stats: bool, has_points: bool) -> String {
    match (has_stats, has_points) {
        (true, true) => "Mixed raw stats and scoring-bound supplied points",
        (true, false) => "Raw stats rescored with league rules",
        (false, true) => "Supplied points bound to their imported scoring configuration",
        (false, false) => "No numeric stats or supplied points",
    }
    .into()
}
