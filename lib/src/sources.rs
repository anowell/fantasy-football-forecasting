use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{EvidenceKind, LeagueState};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SourceSummary {
    pub source: String,
    pub kind: EvidenceKind,
    pub season: u16,
    pub weeks: Vec<u8>,
    pub players: usize,
    pub records: usize,
    pub earliest_known_at: i64,
    pub latest_known_at: i64,
    pub latest_effective_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SourceReport {
    pub revision: u64,
    pub as_of: i64,
    pub sources: Vec<SourceSummary>,
}

pub fn data_sources(
    state: &LeagueState,
    season: Option<u16>,
    week: Option<u8>,
    as_of: i64,
) -> SourceReport {
    let mut groups = BTreeMap::new();
    for entry in state.evidence.iter().filter(|entry| {
        entry.known_at <= as_of
            && entry.effective_at <= as_of
            && season.is_none_or(|season| entry.season == season)
            && week.is_none_or(|week| entry.week == week)
    }) {
        let key = (
            entry.source.as_str(),
            matches!(entry.kind, EvidenceKind::Projection),
            entry.season,
        );
        let (summary, players, weeks) = groups.entry(key).or_insert_with(|| {
            (
                SourceSummary {
                    source: entry.source.clone(),
                    kind: entry.kind,
                    season: entry.season,
                    weeks: Vec::new(),
                    players: 0,
                    records: 0,
                    earliest_known_at: entry.known_at,
                    latest_known_at: entry.known_at,
                    latest_effective_at: entry.effective_at,
                },
                BTreeSet::new(),
                BTreeSet::new(),
            )
        });
        summary.records += 1;
        summary.earliest_known_at = summary.earliest_known_at.min(entry.known_at);
        summary.latest_known_at = summary.latest_known_at.max(entry.known_at);
        summary.latest_effective_at = summary.latest_effective_at.max(entry.effective_at);
        players.insert(entry.player_id.as_str());
        weeks.insert(entry.week);
    }
    SourceReport {
        revision: state.revision,
        as_of,
        sources: groups
            .into_values()
            .map(|(mut summary, players, weeks)| {
                summary.players = players.len();
                summary.weeks = weeks.into_iter().collect();
                summary
            })
            .collect(),
    }
}
