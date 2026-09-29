use crate::{Scoring, StatLine};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Team {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Slot {
    pub id: String,
    pub positions: Vec<String>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VorBaseline {
    LastStarter,
    Waiver,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VonaModel {
    RosterMarginal,
    Projected,
    SamePositionRun,
    RosterNeedsEspnRank,
    EspnRank,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ValueProjection {
    #[default]
    Average,
    Upside,
    Source(String),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum RankingFormat {
    Ppr,
    Standard,
    Superflex,
    Elimination,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PlayerRanking {
    pub player_id: String,
    pub season: u16,
    pub source: String,
    pub format: RankingFormat,
    pub rank: u32,
    pub known_at: i64,
    pub effective_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(deny_unknown_fields)]
pub struct LeagueConfig {
    pub espn_rank_format: RankingFormat,
    pub vor_baseline: VorBaseline,
    pub vor_depth_overrides: BTreeMap<String, usize>,
    pub vona_model: VonaModel,
    pub name: String,
    pub season: u16,
    pub teams: Vec<Team>,
    pub my_team: Option<String>,
    pub starters: Vec<Slot>,
    pub bench_slots: usize,
    pub reserve_slots: usize,
    pub scoring: Scoring,
    pub strategies: Vec<String>,
    pub projection_columns: Option<Vec<String>>,
    pub value_projection: ValueProjection,
    pub upside_optimism: f64,
    pub show_upside: bool,
    pub analysis_columns: Option<Vec<String>>,
    pub draft_order: Vec<String>,
    pub snake: bool,
    pub roster_locked: bool,
    pub draft_locked: bool,
    pub position_limits: BTreeMap<String, usize>,
    pub rival_team: Option<String>,
}

impl Default for LeagueConfig {
    fn default() -> Self {
        Self {
            espn_rank_format: RankingFormat::Ppr,
            vor_baseline: VorBaseline::LastStarter,
            vor_depth_overrides: BTreeMap::new(),
            vona_model: VonaModel::RosterMarginal,
            name: "My league".into(),
            season: 2026,
            teams: vec![],
            my_team: None,
            starters: [
                ("qb", vec!["QB"]),
                ("rb1", vec!["RB"]),
                ("rb2", vec!["RB"]),
                ("wr1", vec!["WR"]),
                ("wr2", vec!["WR"]),
                ("te", vec!["TE"]),
                ("flex1", vec!["RB", "WR", "TE"]),
            ]
            .into_iter()
            .map(|(id, positions)| Slot {
                id: id.into(),
                positions: positions.into_iter().map(String::from).collect(),
            })
            .collect(),
            bench_slots: 6,
            reserve_slots: 0,
            scoring: Scoring::default(),
            strategies: vec!["projected".into(), "vor".into(), "roster_marginal".into()],
            projection_columns: None,
            value_projection: ValueProjection::Average,
            upside_optimism: 0.5,
            show_upside: true,
            analysis_columns: None,
            draft_order: vec![],
            snake: true,
            roster_locked: true,
            draft_locked: true,
            position_limits: BTreeMap::new(),
            rival_team: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Player {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_week: Option<u8>,
    pub id: String,
    pub name: String,
    pub nfl_team: String,
    #[serde(default)]
    pub number: Option<u16>,
    pub position: String,
    #[serde(default)]
    pub bye_week: Option<u8>,
    #[serde(default = "unknown_status")]
    pub status: String,
}
fn unknown_status() -> String {
    "unknown".into()
}
impl Player {
    pub fn shorthand(&self) -> Option<String> {
        self.number
            .map(|number| format!("{}{number}", self.nfl_team.to_lowercase()))
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceKind {
    Projection,
    Actual,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub withdrawn: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scoring_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable_stats: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub estimated_stats: Vec<String>,
    pub player_id: String,
    pub season: u16,
    pub week: Option<u8>,
    pub kind: EvidenceKind,
    pub source: String,
    pub known_at: i64,
    pub effective_at: i64,
    #[serde(default)]
    pub points: Option<f64>,
    #[serde(default)]
    pub stats: Option<StatLine>,
    #[serde(default)]
    pub opportunity: Option<f64>,
}
impl Evidence {
    pub fn scored(&self, scoring: &Scoring) -> Option<f64> {
        if self.withdrawn {
            return None;
        }
        if self.stats.is_none()
            && self
                .scoring_fingerprint
                .as_ref()
                .is_some_and(|fingerprint| fingerprint != &scoring.fingerprint())
        {
            return None;
        }
        if !self.unavailable_stats.is_empty() {
            let weights = serde_json::to_value(scoring).ok()?;
            if self.unavailable_stats.iter().any(|field| {
                weights
                    .get(field)
                    .and_then(|v| v.as_f64())
                    .is_none_or(|weight| weight != 0.)
            }) {
                return None;
            }
        }
        self.stats
            .as_ref()
            .map(|s| scoring.score(s))
            .or(self.points)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RosterEntry {
    #[serde(default)]
    pub reserve: bool,
    pub player_id: String,
    pub team_id: String,
    pub slot: Option<String>,
    pub acquired_at: i64,
    pub source: String,
    pub draft_pick: Option<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DraftPick {
    pub pick: u32,
    pub player_id: String,
    pub team_id: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct LeagueState {
    pub revision: u64,
    pub config: LeagueConfig,
    pub players: BTreeMap<String, Player>,
    pub evidence: Vec<Evidence>,
    #[serde(default)]
    pub rankings: Vec<PlayerRanking>,
    pub rosters: Vec<RosterEntry>,
    pub draft: Vec<DraftPick>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Database {
    pub state: LeagueState,
    pub events: Vec<Event>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub season: u16,
    pub week: Option<u8>,
    pub as_of: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Transfer {
    pub player: String,
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
#[allow(clippy::large_enum_variant)]
pub enum Action {
    Batch {
        actions: Vec<Action>,
    },
    Configure {
        config: LeagueConfig,
    },
    Import {
        #[serde(default)]
        players: Vec<Player>,
        #[serde(default)]
        evidence: Vec<Evidence>,
    },
    ImportRankings {
        rankings: Vec<PlayerRanking>,
    },
    CreateTeam {
        id: String,
        name: String,
    },
    RemoveTeam {
        team: String,
    },
    Add {
        team: String,
        player: String,
        #[serde(default)]
        slot: Option<String>,
        source: String,
    },
    Drop {
        team: String,
        player: String,
    },
    SetReserve {
        team: String,
        player: String,
        reserve: bool,
    },
    SetSlot {
        team: String,
        player: String,
        #[serde(default)]
        slot: Option<String>,
    },
    Trade {
        transfers: Vec<Transfer>,
    },
    Draft {
        team: String,
        player: String,
        #[serde(default)]
        pick: Option<u32>,
    },
    InsertDraftSlot {
        pick: u32,
    },
    RemoveDraftSlot {
        pick: u32,
    },
    MovePick {
        from: u32,
        to: u32,
    },
    CorrectPick {
        pick: u32,
        team: String,
        player: String,
    },
    RemovePick {
        pick: u32,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CommandRequest {
    pub id: String,
    #[serde(default)]
    pub expected_revision: Option<u64>,
    pub effective_at: i64,
    pub source: String,
    #[serde(default)]
    pub reason: Option<String>,
    pub action: Action,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Event {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_action: Option<Action>,
    pub revision: u64,
    pub id: String,
    pub recorded_at: i64,
    pub effective_at: i64,
    pub source: String,
    pub reason: Option<String>,
    pub action: Action,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftTurn {
    pub pick: u32,
    pub round: u32,
    pub position: u32,
    pub team_id: String,
}
