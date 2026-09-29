use crate::*;
use std::collections::{BTreeMap, BTreeSet};

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}
fn team_exists(state: &LeagueState, team: &str) -> Result<()> {
    if state.config.teams.iter().any(|t| t.id == team) {
        Ok(())
    } else {
        Err(invalid(format!("Unknown team: {team}")))
    }
}

pub fn resolve_player(state: &LeagueState, identity: &str) -> Result<String> {
    if state.players.contains_key(identity) {
        return Ok(identity.into());
    }
    let found: Vec<_> = state
        .players
        .values()
        .filter(|p| {
            p.shorthand()
                .is_some_and(|s| s.eq_ignore_ascii_case(identity))
        })
        .collect();
    match found.as_slice() {
        [player] => Ok(player.id.clone()),
        [] => Err(invalid(format!(
            "Unknown player: {identity}; use search to find a canonical ID"
        ))),
        _ => Err(invalid(format!(
            "Ambiguous current shorthand: {identity}; use a canonical ID"
        ))),
    }
}

pub fn search(state: &LeagueState, terms: &str) -> Vec<Player> {
    let terms: Vec<_> = terms.split_whitespace().map(str::to_lowercase).collect();
    let mut matches: Vec<_> = state
        .players
        .values()
        .filter_map(|p| {
            let fields = [
                p.name.to_lowercase(),
                p.nfl_team.to_lowercase(),
                team_search_aliases(&p.nfl_team).into(),
                p.position.to_lowercase(),
                p.id.to_lowercase(),
                p.shorthand().unwrap_or_default(),
            ];
            let mut score = 0;
            for term in &terms {
                if fields.iter().any(|f| f == term) {
                    score += 4;
                } else if fields.iter().any(|f| f.contains(term)) {
                    score += 2;
                } else if fields.iter().any(|f| subsequence(term, f)) {
                    score += 1;
                } else {
                    return None;
                }
            }
            Some((score, p.clone()))
        })
        .collect();
    matches.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.name.cmp(&b.1.name))
            .then_with(|| a.1.id.cmp(&b.1.id))
    });
    matches.into_iter().map(|(_, p)| p).collect()
}
fn subsequence(needle: &str, haystack: &str) -> bool {
    let mut chars = haystack.chars();
    needle.chars().all(|c| chars.by_ref().any(|h| h == c))
}

pub fn draft_turn(state: &LeagueState, pick: u32) -> Option<DraftTurn> {
    let order = &state.config.draft_order;
    let count = order.len() as u32;
    if count == 0 || pick == 0 {
        return None;
    }
    if state.config.draft_locked
        && pick as usize > order.len() * (state.config.starters.len() + state.config.bench_slots)
    {
        return None;
    }
    let round = (pick - 1) / count + 1;
    let position = (pick - 1) % count + 1;
    let index = if state.config.snake && round.is_multiple_of(2) {
        count - position
    } else {
        position - 1
    };
    Some(DraftTurn {
        pick,
        round,
        position,
        team_id: order[index as usize].clone(),
    })
}
pub fn next_pick(state: &LeagueState) -> Option<DraftTurn> {
    draft_turn(
        state,
        state
            .draft
            .iter()
            .map(|p| p.pick)
            .max()
            .unwrap_or(0)
            .saturating_add(1),
    )
}

pub fn issues(state: &LeagueState) -> Vec<String> {
    let mut issues = vec![];
    for team in &state.config.teams {
        if let Err(error) = validate_roster(state, &team.id) {
            issues.push(error.to_string());
        }
    }
    for pick in &state.draft {
        if let Some(turn) = draft_turn(state, pick.pick) {
            if turn.team_id != pick.team_id {
                issues.push(format!(
                    "Pick {} belongs to {}, expected {}",
                    pick.pick, pick.team_id, turn.team_id
                ));
            }
        }
    }
    if let Some(max) = state.draft.iter().map(|p| p.pick).max() {
        for pick in 1..=max {
            if !state.draft.iter().any(|p| p.pick == pick) {
                issues.push(format!("Missing draft pick {pick}"));
            }
        }
    }
    issues
}

pub fn validate_config(config: &LeagueConfig) -> Result<()> {
    if !config.upside_optimism.is_finite() || !(0.0..=1.0).contains(&config.upside_optimism) {
        return Err(invalid(
            "Upside optimism must be finite and between 0 and 1",
        ));
    }
    if let ValueProjection::Source(source) = &config.value_projection {
        if source.trim().is_empty() || source.len() > 256 {
            return Err(invalid(
                "Value projection source must contain 1 to 256 bytes",
            ));
        }
    }
    if !(1900..=2200).contains(&config.season) {
        return Err(invalid("Season must be between 1900 and 2200"));
    }
    if config.starters.len() > 16 || config.starters.is_empty() {
        return Err(invalid("Configure between 1 and 16 starting slots"));
    }
    if config.bench_slots > 100 || config.reserve_slots > 100 || config.teams.len() > 64 {
        return Err(invalid("League exceeds supported roster/team limits"));
    }
    for (position, rank) in &config.vor_depth_overrides {
        if position.is_empty()
            || position != &position.to_uppercase()
            || *rank == 0
            || *rank > 10000
        {
            return Err(invalid(
                "VOR depth overrides require uppercase positions and ranks from 1 to 10000",
            ));
        }
    }
    let mut ids = BTreeSet::new();
    for team in &config.teams {
        if team.id.is_empty()
            || !team
                .id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            || team.name.trim().is_empty()
            || !ids.insert(&team.id)
        {
            return Err(invalid(
                "Team IDs must be unique nonempty alphanumeric identifiers; names must be nonempty",
            ));
        }
    }
    for team in config.my_team.iter().chain(config.rival_team.iter()) {
        if !ids.contains(team) {
            return Err(invalid(format!("Unknown configured team: {team}")));
        }
    }
    if config.my_team.is_some() && config.my_team == config.rival_team {
        return Err(invalid("My team and rival must differ"));
    }
    let order: BTreeSet<_> = config.draft_order.iter().collect();
    for columns in config
        .projection_columns
        .iter()
        .chain(config.analysis_columns.iter())
    {
        let distinct: BTreeSet<_> = columns.iter().collect();
        if distinct.len() != columns.len() || columns.iter().any(|source| source.trim().is_empty())
        {
            return Err(invalid("Column names must be nonempty and unique"));
        }
    }
    if order != ids || order.len() != config.draft_order.len() {
        return Err(invalid("Draft order must list each team exactly once"));
    }
    let mut slots = BTreeSet::new();
    for slot in &config.starters {
        if slot.id.is_empty()
            || !slots.insert(&slot.id)
            || slot.positions.is_empty()
            || slot.positions.iter().any(|p| p.is_empty())
        {
            return Err(invalid(
                "Starting slots need unique IDs and eligible positions",
            ));
        }
    }
    let scoring = serde_json::to_value(&config.scoring)?;
    if scoring
        .as_object()
        .unwrap()
        .values()
        .any(|v| !v.as_f64().is_some_and(f64::is_finite))
    {
        return Err(invalid("Scoring weights must be finite"));
    }
    Ok(())
}

fn validate_roster(state: &LeagueState, team: &str) -> Result<()> {
    let roster: Vec<_> = state.rosters.iter().filter(|r| r.team_id == team).collect();
    if roster.iter().filter(|r| r.reserve).count() > state.config.reserve_slots {
        return Err(invalid(format!("{team} exceeds reserve capacity")));
    }
    if roster.iter().filter(|r| !r.reserve).count()
        > state.config.starters.len() + state.config.bench_slots
    {
        return Err(invalid(format!("{team} exceeds roster capacity")));
    }
    let mut occupied = BTreeSet::new();
    for entry in &roster {
        if entry.reserve && entry.slot.is_some() {
            return Err(invalid("Reserve players cannot occupy starter slots"));
        }
        if let Some(slot_id) = &entry.slot {
            let slot = state
                .config
                .starters
                .iter()
                .find(|s| &s.id == slot_id)
                .ok_or_else(|| invalid(format!("Unknown slot: {slot_id}")))?;
            if !occupied.insert(slot_id) {
                return Err(invalid(format!(
                    "{team} has more than one starter in {slot_id}"
                )));
            }
            let player = &state.players[&entry.player_id];
            if !slot
                .positions
                .iter()
                .any(|p| p.eq_ignore_ascii_case(&player.position))
            {
                return Err(invalid(format!(
                    "{} is not eligible for {slot_id}",
                    player.name
                )));
            }
        }
    }
    for (position, limit) in &state.config.position_limits {
        if roster
            .iter()
            .filter(|r| {
                !r.reserve
                    && state.players[&r.player_id]
                        .position
                        .eq_ignore_ascii_case(position)
            })
            .count()
            > *limit
        {
            return Err(invalid(format!("{team} exceeds its {position} limit")));
        }
    }
    Ok(())
}

pub fn apply(db: &mut Database, request: CommandRequest, now: i64) -> Result<LeagueState> {
    if request.id.trim().is_empty() || request.source.trim().is_empty() {
        return Err(invalid("Command ID and source are required"));
    }
    if request.effective_at > now {
        return Err(invalid("Roster commands cannot take effect in the future"));
    }
    if let Some(event) = db.events.iter().find(|e| e.id == request.id) {
        if event.requested_action.as_ref().unwrap_or(&event.action) != &request.action
            || event.effective_at != request.effective_at
            || event.source != request.source
            || event.reason != request.reason
        {
            return Err(invalid(
                "Command ID was already used for a different operation",
            ));
        }
        return Ok(db.state.clone());
    }
    if let Some(expected) = request.expected_revision {
        if expected != db.state.revision {
            return Err(Error::Conflict {
                expected,
                actual: db.state.revision,
            });
        }
    }
    let action = canonical_action(&db.state, &request.action)?;
    let requested_action = (action != request.action).then_some(request.action);
    let mut next = db.state.clone();
    apply_action(&mut next, &action, request.effective_at, true)?;
    next.revision += 1;
    db.events.push(Event {
        revision: next.revision,
        id: request.id,
        recorded_at: now,
        effective_at: request.effective_at,
        source: request.source,
        reason: request.reason,
        action,
        requested_action,
    });
    db.state = next;
    Ok(db.state.clone())
}

pub fn snapshot(db: &Database, as_of: i64) -> Result<LeagueState> {
    let mut state = LeagueState::default();
    for event in &db.events {
        if event.recorded_at <= as_of && event.effective_at <= as_of {
            apply_action(&mut state, &event.action, event.effective_at, false)?;
            state.revision = event.revision;
        }
    }
    state
        .evidence
        .retain(|e| e.known_at <= as_of && e.effective_at <= as_of);
    state
        .rankings
        .retain(|row| row.known_at <= as_of && row.effective_at <= as_of);
    Ok(state)
}

fn apply_action(
    state: &mut LeagueState,
    action: &Action,
    effective_at: i64,
    validate: bool,
) -> Result<()> {
    match action {
        Action::Batch { actions } => {
            if actions.is_empty() || actions.len() > 100 {
                return Err(invalid(
                    "Batch requires 1–100 configuration, roster or import operations",
                ));
            }
            for action in actions {
                if !matches!(
                    action,
                    Action::Configure { .. }
                        | Action::Import { .. }
                        | Action::ImportRankings { .. }
                        | Action::Add { .. }
                        | Action::Drop { .. }
                        | Action::SetSlot { .. }
                        | Action::SetReserve { .. }
                        | Action::Trade { .. }
                ) {
                    return Err(invalid(
                        "Batches support configure, import, import_rankings, add, drop, set_slot, set_reserve and trade",
                    ));
                }
                if let Action::Add { source, .. } = action {
                    if validate && state.config.roster_locked && source.trim().is_empty() {
                        return Err(invalid("Acquisition source is required in locked mode"));
                    }
                }
                apply_action(state, action, effective_at, false)?;
            }
            if validate && state.config.roster_locked {
                for team in &state.config.teams {
                    validate_roster(state, &team.id)?;
                }
            }
        }
        Action::Configure { config } => {
            validate_config(config)?;
            if state
                .rosters
                .iter()
                .any(|r| !config.teams.iter().any(|t| t.id == r.team_id))
                || state
                    .draft
                    .iter()
                    .any(|p| !config.teams.iter().any(|t| t.id == p.team_id))
            {
                return Err(invalid(
                    "Teams referenced by rosters or draft history cannot be removed",
                ));
            }
            state.config = config.clone();
            if validate && state.config.roster_locked {
                for team in &state.config.teams {
                    validate_roster(state, &team.id)?;
                }
            }
        }
        Action::Import { players, evidence } => {
            let mut seen = BTreeSet::new();
            for player in players {
                if player.id.trim().is_empty()
                    || player.name.trim().is_empty()
                    || player.position.trim().is_empty()
                    || !seen.insert(&player.id)
                {
                    return Err(invalid(
                        "Imported players need unique canonical IDs, names and positions",
                    ));
                }
                if player
                    .status_week
                    .is_some_and(|week| !(1..=22).contains(&week))
                {
                    return Err(invalid("Player status week must be between 1 and 22"));
                }
                if player.bye_week.is_some_and(|w| !(1..=18).contains(&w)) {
                    return Err(invalid("Bye week must be between 1 and 18"));
                }
                state.players.insert(player.id.clone(), player.clone());
            }
            let key = |item: &Evidence| {
                (
                    item.player_id.clone(),
                    item.season,
                    item.week,
                    match item.kind {
                        EvidenceKind::Projection => 0,
                        EvidenceKind::Actual => 1,
                    },
                    item.source.clone(),
                    item.known_at,
                    item.effective_at,
                )
            };
            let mut existing: BTreeMap<_, _> = state
                .evidence
                .iter()
                .enumerate()
                .map(|(i, e)| (key(e), i))
                .collect();
            for item in evidence {
                let mut item = item.clone();
                if item.points.is_some() && item.scoring_fingerprint.is_none() {
                    item.scoring_fingerprint = Some(state.config.scoring.fingerprint());
                }
                if !state.players.contains_key(&item.player_id) {
                    return Err(invalid(format!(
                        "Evidence has unknown player {}",
                        item.player_id
                    )));
                }
                if !(1900..=2200).contains(&item.season)
                    || item.week.is_some_and(|week| !(1..=22).contains(&week))
                    || item.week.is_none() && matches!(item.kind, EvidenceKind::Actual)
                    || item.source.trim().is_empty()
                    || item.known_at < item.effective_at
                {
                    return Err(invalid(
                        "Evidence requires season 1900–2200, week 1–22, source, and known_at >= effective_at",
                    ));
                }
                if !item.withdrawn && item.points.is_some() == item.stats.is_some() {
                    return Err(invalid(
                        "Supply exactly one of stats or league-scored points for each evidence row",
                    ));
                }
                if !item.withdrawn
                    && !item
                        .stats
                        .as_ref()
                        .map(|s| state.config.scoring.score(s))
                        .or(item.points)
                        .is_some_and(f64::is_finite)
                    || item.opportunity.is_some_and(|p| !p.is_finite())
                {
                    return Err(invalid("Evidence values must be finite"));
                }
                let item_key = key(&item);
                validate_estimates(&item)?;
                if let Some(index) = existing.get(&item_key) {
                    if state.evidence[*index] != item {
                        return Err(invalid("Conflicting evidence at the same source timestamp; use a new known_at for corrections"));
                    }
                } else {
                    existing.insert(item_key, state.evidence.len());
                    state.evidence.push(item);
                }
            }
            if validate && state.config.roster_locked && state.config.draft_locked {
                for team in &state.config.teams {
                    validate_roster(state, &team.id)?;
                }
            }
        }
        Action::ImportRankings { rankings } => {
            crate::rankings::import(state, rankings)?;
        }
        Action::CreateTeam { id, name } => {
            let mut config = state.config.clone();
            config.teams.push(Team {
                id: id.clone(),
                name: name.clone(),
            });
            config.draft_order.push(id.clone());
            if config.my_team.is_none() {
                config.my_team = Some(id.clone());
            }
            validate_config(&config)?;
            state.config = config;
        }
        Action::RemoveTeam { team } => {
            team_exists(state, team)?;
            if state.rosters.iter().any(|r| &r.team_id == team)
                || state.draft.iter().any(|r| &r.team_id == team)
            {
                return Err(invalid("Team still has roster entries or draft picks"));
            }
            state.config.teams.retain(|t| &t.id != team);
            state.config.draft_order.retain(|t| t != team);
            if state.config.my_team.as_ref() == Some(team) {
                state.config.my_team = None;
            }
            if state.config.rival_team.as_ref() == Some(team) {
                state.config.rival_team = None;
            }
        }
        Action::Add {
            team,
            player,
            slot,
            source,
        } => {
            team_exists(state, team)?;
            let player = resolve_player(state, player)?;
            if state.rosters.iter().any(|r| r.player_id == player) {
                return Err(invalid(
                    "Player is already rostered; use a trade or explicit draft correction",
                ));
            }
            if validate && state.config.roster_locked && source.trim().is_empty() {
                return Err(invalid("Acquisition source is required in locked mode"));
            }
            state.rosters.push(RosterEntry {
                reserve: false,
                player_id: player,
                team_id: team.clone(),
                slot: slot.clone(),
                acquired_at: effective_at,
                source: source.clone(),
                draft_pick: None,
            });
            if validate && state.config.roster_locked {
                validate_roster(state, team)?;
            }
        }
        Action::Drop { team, player } => {
            let player = resolve_player(state, player)?;
            let index = state
                .rosters
                .iter()
                .position(|r| r.player_id == player && &r.team_id == team)
                .ok_or_else(|| invalid("Player is not on that team"))?;
            state.rosters.remove(index);
        }
        Action::SetReserve {
            team,
            player,
            reserve,
        } => {
            let player = resolve_player(state, player)?;
            let entry = state
                .rosters
                .iter_mut()
                .find(|r| r.player_id == player && &r.team_id == team)
                .ok_or_else(|| invalid("Player is not on that team"))?;
            entry.reserve = *reserve;
            entry.slot = None;
            if validate && state.config.roster_locked {
                validate_roster(state, team)?;
            }
        }
        Action::SetSlot { team, player, slot } => {
            let player = resolve_player(state, player)?;
            let entry = state
                .rosters
                .iter_mut()
                .find(|r| r.player_id == player && &r.team_id == team)
                .ok_or_else(|| invalid("Player is not on that team"))?;
            if entry.reserve && slot.is_some() {
                return Err(invalid(
                    "Activate reserve player before assigning a starter slot",
                ));
            }
            entry.slot = slot.clone();
            if validate && state.config.roster_locked {
                validate_roster(state, team)?;
            }
        }
        Action::Trade { transfers } => {
            if transfers.is_empty() {
                return Err(invalid("Trade needs at least one transfer"));
            }
            let mut players = BTreeSet::new();
            let mut affected = BTreeSet::new();
            let mut resolved = vec![];
            for transfer in transfers {
                team_exists(state, &transfer.to)?;
                if transfer.from == transfer.to {
                    return Err(invalid("Trade source and destination must differ"));
                }
                let player = resolve_player(state, &transfer.player)?;
                if !players.insert(player.clone()) {
                    return Err(invalid("A player can only be transferred once per trade"));
                }
                if !state
                    .rosters
                    .iter()
                    .any(|r| r.player_id == player && r.team_id == transfer.from)
                {
                    return Err(invalid(format!(
                        "{} is not owned by {}",
                        player, transfer.from
                    )));
                }
                affected.insert(transfer.from.clone());
                affected.insert(transfer.to.clone());
                resolved.push((player, transfer.to.clone()));
            }
            for (player, to) in resolved {
                let entry = state
                    .rosters
                    .iter_mut()
                    .find(|r| r.player_id == player)
                    .unwrap();
                entry.team_id = to;
                entry.slot = None;
                entry.source = "trade".into();
                entry.acquired_at = effective_at;
                entry.draft_pick = None;
            }
            if validate && state.config.roster_locked {
                for team in affected {
                    validate_roster(state, &team)?;
                }
            }
        }
        Action::Draft { team, player, pick } => {
            let pick = pick
                .or_else(|| next_pick(state).map(|p| p.pick))
                .ok_or_else(|| invalid("Configure teams and draft order before drafting"))?;
            if pick == 0 || pick > 10000 {
                return Err(invalid("Draft pick must be between 1 and 10000"));
            }
            if state.draft.iter().any(|p| p.pick == pick) {
                return Err(invalid("Pick is already filled; use correct_pick"));
            }
            if validate && state.config.draft_locked {
                let expected = next_pick(state).ok_or_else(|| invalid("No draft order"))?;
                if pick != expected.pick || team != &expected.team_id {
                    return Err(invalid(format!(
                        "Next pick is {} by {}",
                        expected.pick, expected.team_id
                    )));
                }
            }
            draft_assign(state, team, player, pick, effective_at, validate)?;
        }
        Action::InsertDraftSlot { pick } => {
            validate_draft_repair(state, &[*pick], validate)?;
            if state
                .draft
                .iter()
                .any(|p| p.pick >= *pick && p.pick == 10000)
            {
                return Err(invalid("Inserting a slot would exceed draft pick 10000"));
            }
            let mapping = state
                .draft
                .iter()
                .filter(|p| p.pick >= *pick)
                .map(|p| (p.pick, Some(p.pick + 1)))
                .collect();
            remap_draft(state, &mapping)?;
        }
        Action::RemoveDraftSlot { pick } => {
            validate_draft_repair(state, &[*pick], validate)?;
            let mapping = state
                .draft
                .iter()
                .filter(|p| p.pick >= *pick)
                .map(|p| {
                    (
                        p.pick,
                        if p.pick == *pick {
                            None
                        } else {
                            Some(p.pick - 1)
                        },
                    )
                })
                .collect();
            remap_draft(state, &mapping)?;
        }
        Action::MovePick { from, to } => {
            validate_draft_repair(state, &[*from, *to], validate)?;
            if !state.draft.iter().any(|p| p.pick == *from) {
                return Err(invalid("No player occupies the source draft slot"));
            }
            if from != to {
                let mut mapping = BTreeMap::from([(*from, Some(*to))]);
                if state.draft.iter().any(|p| p.pick == *to) {
                    mapping.insert(*to, Some(*from));
                }
                remap_draft(state, &mapping)?;
            }
        }
        Action::CorrectPick { pick, team, player } => {
            if *pick == 0 || *pick > 10000 {
                return Err(invalid("Draft pick must be between 1 and 10000"));
            }
            if validate && state.config.draft_locked {
                return Err(invalid("Unlock draft to correct or insert a pick"));
            }
            team_exists(state, team)?;
            let id = resolve_player(state, player)?;
            let previously_drafted = state.draft.iter().any(|p| p.player_id == id);
            let current = state.rosters.iter().find(|r| r.player_id == id).cloned();
            let preserve_later_acquisition =
                current.as_ref().is_some_and(|r| r.draft_pick.is_none());
            let preserve_later_drop = previously_drafted && current.is_none();
            let replaced = state
                .draft
                .iter()
                .find(|p| p.pick == *pick)
                .map(|p| p.player_id.clone());
            if let Some(replaced) = replaced {
                state
                    .rosters
                    .retain(|r| !(r.player_id == replaced && r.draft_pick == Some(*pick)));
            }
            state.draft.retain(|p| p.pick != *pick && p.player_id != id);
            state.draft.push(DraftPick {
                pick: *pick,
                player_id: id.clone(),
                team_id: team.clone(),
            });
            state.draft.sort_by_key(|p| p.pick);
            if !preserve_later_acquisition && !preserve_later_drop {
                state.rosters.retain(|r| r.player_id != id);
                state.rosters.push(RosterEntry {
                    reserve: current.as_ref().is_some_and(|r| r.reserve),
                    player_id: id,
                    team_id: team.clone(),
                    slot: None,
                    acquired_at: current.as_ref().map_or(effective_at, |r| r.acquired_at),
                    source: "draft".into(),
                    draft_pick: Some(*pick),
                });
            }
        }
        Action::RemovePick { pick } => {
            if validate && state.config.draft_locked {
                return Err(invalid("Unlock draft to remove a pick"));
            }
            if !state.draft.iter().any(|p| p.pick == *pick) {
                return Err(invalid("No such draft pick"));
            }
            state.draft.retain(|p| p.pick != *pick);
            state.rosters.retain(|r| r.draft_pick != Some(*pick));
        }
    }
    Ok(())
}
fn validate_draft_repair(state: &LeagueState, picks: &[u32], validate: bool) -> Result<()> {
    if validate && state.config.draft_locked {
        return Err(invalid("Unlock draft to repair draft slots"));
    }
    if picks.iter().any(|pick| !(1..=10000).contains(pick)) {
        return Err(invalid("Draft pick must be between 1 and 10000"));
    }
    if state.config.draft_order.is_empty() {
        return Err(invalid(
            "Configure teams and draft order before repairing slots",
        ));
    }
    Ok(())
}

fn remap_draft(state: &mut LeagueState, mapping: &BTreeMap<u32, Option<u32>>) -> Result<()> {
    let mut draft = Vec::with_capacity(state.draft.len());
    let mut acquisitions = BTreeMap::new();
    for original in &state.draft {
        match mapping.get(&original.pick) {
            None => draft.push(original.clone()),
            Some(None) => {
                acquisitions.insert(original.player_id.clone(), (original.pick, None));
            }
            Some(Some(destination)) => {
                let turn = draft_turn(state, *destination)
                    .ok_or_else(|| invalid("No scheduled team for draft slot"))?;
                acquisitions.insert(
                    original.player_id.clone(),
                    (original.pick, Some((*destination, turn.team_id.clone()))),
                );
                draft.push(DraftPick {
                    pick: *destination,
                    player_id: original.player_id.clone(),
                    team_id: turn.team_id,
                });
            }
        }
    }
    state.rosters.retain_mut(|entry| {
        let Some((old_pick, replacement)) = acquisitions.get(&entry.player_id) else {
            return true;
        };
        if entry.draft_pick != Some(*old_pick) {
            return true;
        }
        let Some((pick, team)) = replacement else {
            return false;
        };
        if entry.team_id != *team {
            entry.slot = None;
        }
        entry.team_id = team.clone();
        entry.draft_pick = Some(*pick);
        true
    });
    draft.sort_by_key(|pick| pick.pick);
    state.draft = draft;
    Ok(())
}

fn draft_assign(
    state: &mut LeagueState,
    team: &str,
    player: &str,
    pick: u32,
    at: i64,
    validate: bool,
) -> Result<()> {
    team_exists(state, team)?;
    let id = resolve_player(state, player)?;
    if state.rosters.iter().any(|r| r.player_id == id)
        || state.draft.iter().any(|p| p.player_id == id)
    {
        return Err(invalid(
            "Player is already assigned; use correct_pick to move them",
        ));
    }
    state.draft.push(DraftPick {
        pick,
        player_id: id.clone(),
        team_id: team.into(),
    });
    state.draft.sort_by_key(|p| p.pick);
    state.rosters.push(RosterEntry {
        reserve: false,
        player_id: id,
        team_id: team.into(),
        slot: None,
        acquired_at: at,
        source: "draft".into(),
        draft_pick: Some(pick),
    });
    if validate && state.config.draft_locked {
        validate_roster(state, team)?;
    }
    Ok(())
}

fn canonical_action(state: &LeagueState, action: &Action) -> Result<Action> {
    let mut action = action.clone();
    match &mut action {
        Action::Batch { actions } => {
            if actions.len() > 100 || actions.iter().any(|a| matches!(a, Action::Batch { .. })) {
                return Err(invalid("Nested or oversized batches are not supported"));
            }
            for action in actions {
                *action = canonical_action(state, action)?;
            }
        }
        Action::Add { player, .. }
        | Action::Drop { player, .. }
        | Action::SetSlot { player, .. }
        | Action::SetReserve { player, .. }
        | Action::Draft { player, .. }
        | Action::CorrectPick { player, .. } => {
            *player = resolve_player(state, player)?;
        }
        Action::Trade { transfers } => {
            for transfer in transfers {
                transfer.player = resolve_player(state, &transfer.player)?;
            }
        }
        _ => {}
    }
    Ok(action)
}

pub fn validate_database(db: &Database) -> Result<()> {
    let state = &db.state;
    validate_config(&state.config)?;
    if state.revision != db.events.len() as u64 {
        return Err(invalid("Stored revision does not match the event log"));
    }
    if db.events.is_empty() && state != &LeagueState::default() {
        return Err(invalid("Initialized state requires its event history"));
    }
    let mut event_ids = BTreeSet::new();
    for (index, event) in db.events.iter().enumerate() {
        if event.revision != index as u64 + 1
            || event.id.trim().is_empty()
            || !event_ids.insert(&event.id)
            || event.source.trim().is_empty()
            || event.effective_at > event.recorded_at
        {
            return Err(invalid(
                "Event log has invalid revisions, IDs, source, or timestamps",
            ));
        }
    }
    for (id, player) in &state.players {
        if id != &player.id
            || id.trim().is_empty()
            || player.name.trim().is_empty()
            || player.position.trim().is_empty()
            || player
                .status_week
                .is_some_and(|week| !(1..=22).contains(&week))
            || player
                .bye_week
                .is_some_and(|week| !(1..=18).contains(&week))
        {
            return Err(invalid("Stored player identities or fields are invalid"));
        }
    }
    let mut players = BTreeSet::new();
    for entry in &state.rosters {
        team_exists(state, &entry.team_id)?;
        if !state.players.contains_key(&entry.player_id) || !players.insert(&entry.player_id) {
            return Err(invalid("Roster contains an unknown or duplicate player"));
        }
        if let Some(pick) = entry.draft_pick {
            if !state.draft.iter().any(|p| {
                p.pick == pick && p.player_id == entry.player_id && p.team_id == entry.team_id
            }) {
                return Err(invalid(
                    "Roster acquisition references a different or missing draft pick",
                ));
            }
        }
    }
    let mut picks = BTreeSet::new();
    let mut drafted = BTreeSet::new();
    for pick in &state.draft {
        team_exists(state, &pick.team_id)?;
        if pick.pick == 0
            || pick.pick > 10000
            || !picks.insert(pick.pick)
            || !drafted.insert(&pick.player_id)
            || !state.players.contains_key(&pick.player_id)
        {
            return Err(invalid(
                "Draft contains invalid or duplicate picks or players",
            ));
        }
    }
    for ranking in &state.rankings {
        crate::rankings::validate(state, ranking)?;
    }
    for evidence in &state.evidence {
        validate_estimates(evidence)?;
        if !state.players.contains_key(&evidence.player_id)
            || !(1900..=2200).contains(&evidence.season)
            || evidence.week.is_some_and(|week| !(1..=22).contains(&week))
            || evidence.week.is_none() && matches!(evidence.kind, EvidenceKind::Actual)
            || evidence.source.trim().is_empty()
            || evidence.known_at < evidence.effective_at
            || !evidence.withdrawn && evidence.points.is_some() == evidence.stats.is_some()
            || !evidence.withdrawn
                && !evidence
                    .stats
                    .as_ref()
                    .map(|s| state.config.scoring.score(s))
                    .or(evidence.points)
                    .is_some_and(f64::is_finite)
            || evidence.opportunity.is_some_and(|p| !p.is_finite())
        {
            return Err(invalid(
                "Stored evidence has invalid identity, time, or values",
            ));
        }
    }
    if state.config.roster_locked && state.config.draft_locked {
        for team in &state.config.teams {
            validate_roster(state, &team.id)?;
        }
    }
    Ok(())
}

pub fn team_search_aliases(team: &str) -> &'static str {
    match team.to_ascii_uppercase().as_str() {
        "ARI" => "arizona cardinals",
        "ATL" => "atlanta falcons",
        "BAL" => "baltimore ravens",
        "BUF" => "buffalo bills",
        "CAR" => "carolina panthers",
        "CHI" => "chicago bears",
        "CIN" => "cincinnati bengals",
        "CLE" => "cleveland browns",
        "DAL" => "dallas cowboys",
        "DEN" => "denver broncos",
        "DET" => "detroit lions",
        "GB" => "green bay packers",
        "HOU" => "houston texans",
        "IND" => "indianapolis colts",
        "JAX" | "JAC" => "jacksonville jaguars",
        "KC" => "kansas city chiefs",
        "LV" | "OAK" => "las vegas oakland raiders",
        "LAC" | "SD" => "los angeles san diego chargers",
        "LA" | "LAR" | "STL" => "los angeles st louis rams",
        "MIA" => "miami dolphins",
        "MIN" => "minnesota vikings",
        "NE" => "new england patriots",
        "NO" => "new orleans saints",
        "NYG" => "new york giants",
        "NYJ" => "new york jets",
        "PHI" => "philadelphia eagles",
        "PIT" => "pittsburgh steelers",
        "SEA" => "seattle seahawks",
        "SF" => "san francisco 49ers niners",
        "TB" => "tampa bay buccaneers bucs",
        "TEN" => "tennessee titans",
        "WAS" | "WSH" => "washington commanders football team",
        _ => "",
    }
}

fn validate_estimates(evidence: &Evidence) -> Result<()> {
    if evidence.withdrawn
        && (evidence.kind != EvidenceKind::Projection
            || evidence.points.is_some()
            || evidence.stats.is_some()
            || evidence.opportunity.is_some()
            || !evidence.estimated_stats.is_empty()
            || !evidence.unavailable_stats.is_empty())
    {
        return Err(invalid(
            "Withdrawals must be projections without values or stat annotations",
        ));
    }
    if evidence.estimated_stats.is_empty() {
        return Ok(());
    }
    if !matches!(evidence.kind, EvidenceKind::Projection) || evidence.stats.is_none() {
        return Err(invalid("Estimated omissions require raw projection stats"));
    }
    let weights = serde_json::to_value(crate::Scoring::default())?;
    let stats = serde_json::to_value(&evidence.stats)?;
    let mut seen = BTreeSet::new();
    for field in &evidence.estimated_stats {
        if weights.get(field).is_none()
            || !seen.insert(field)
            || evidence.unavailable_stats.contains(field)
            || stats
                .get(field)
                .and_then(serde_json::Value::as_f64)
                .unwrap_or(0.)
                != 0.
        {
            return Err(invalid("Estimated omissions must be unique known zero-valued stat fields, separate from unavailable stats"));
        }
    }
    Ok(())
}
