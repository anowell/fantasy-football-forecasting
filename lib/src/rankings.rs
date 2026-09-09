use crate::{Error, LeagueState, PlayerRanking, Query, RankingFormat, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const ESPN_SOURCE: &str = "ESPN draft rankings";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EspnRankSource {
    pub source: String,
    pub format: RankingFormat,
    pub season: u16,
    pub horizon: String,
    pub source_url: String,
    pub field: String,
    pub players: usize,
    pub latest_known_at: Option<i64>,
    pub latest_effective_at: Option<i64>,
}

pub(crate) struct PreparedRankings {
    pub rows: BTreeMap<String, PlayerRanking>,
    pub source: EspnRankSource,
}

impl PreparedRankings {
    pub fn new(state: &LeagueState, query: &Query) -> Self {
        let mut rows: BTreeMap<String, PlayerRanking> = BTreeMap::new();
        for entry in state.rankings.iter().filter(|entry| {
            entry.source == ESPN_SOURCE
                && entry.format == state.config.espn_rank_format
                && entry.season == query.season
                && entry.known_at <= query.as_of
                && entry.effective_at <= query.as_of
        }) {
            if rows.get(&entry.player_id).is_none_or(|old| {
                (entry.known_at, entry.effective_at) > (old.known_at, old.effective_at)
            }) {
                rows.insert(entry.player_id.clone(), entry.clone());
            }
        }
        let format = match state.config.espn_rank_format {
            RankingFormat::Ppr => "PPR",
            RankingFormat::Standard => "STANDARD",
            RankingFormat::Superflex => "SUPERFLEX",
            RankingFormat::Elimination => "ELIMINATION",
        };
        let source = EspnRankSource {
            source: ESPN_SOURCE.into(), format: state.config.espn_rank_format,
            season: query.season, horizon: "pre_draft".into(),
            source_url: format!("https://lm-api-reads.fantasy.espn.com/apis/v3/games/ffl/seasons/{}/players?view=kona_player_info", query.season),
            field: format!("draftRanksByRankType.{format}.rank"),
            players: rows.len(), latest_known_at: rows.values().map(|entry|entry.known_at).max(),
            latest_effective_at: rows.values().map(|entry|entry.effective_at).max(),
        };
        Self { rows, source }
    }
}

pub(crate) fn validate(state: &LeagueState, entry: &PlayerRanking) -> Result<()> {
    if !state.players.contains_key(&entry.player_id)
        || !(1900..=2200).contains(&entry.season)
        || entry.source != ESPN_SOURCE
        || !(1..=10000).contains(&entry.rank)
        || entry.known_at < entry.effective_at
    {
        return Err(Error::Invalid("Rankings require a known canonical player, season 1900–2200, source 'ESPN draft rankings', ordinal 1–10000 and known_at >= effective_at".into()));
    }
    Ok(())
}

pub(crate) fn import(state: &mut LeagueState, entries: &[PlayerRanking]) -> Result<()> {
    let key = |entry: &PlayerRanking| {
        (
            entry.player_id.clone(),
            entry.season,
            entry.format,
            entry.known_at,
            entry.effective_at,
        )
    };
    let mut existing: BTreeMap<_, _> = state
        .rankings
        .iter()
        .enumerate()
        .map(|(index, entry)| (key(entry), index))
        .collect();
    for entry in entries {
        validate(state, entry)?;
        let key = key(entry);
        if let Some(index) = existing.get(&key) {
            if state.rankings[*index] != *entry {
                return Err(Error::Invalid("Conflicting ranking at the same source timestamp; use a new known_at for corrections".into()));
            }
        } else {
            existing.insert(key, state.rankings.len());
            state.rankings.push(entry.clone());
        }
    }
    Ok(())
}
