use clap::{Parser, Subcommand};
use fff::{Action, CommandRequest};
use fff_cli::{emit, read_json, team_player, transfer, Common};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "fffmgr",
    about = "Manage league teams, rosters, trades, and draft picks"
)]
struct Args {
    #[command(flatten)]
    common: Common,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// List roster and draft inconsistencies that need repair.
    Issues,
    Create {
        id: String,
        #[arg(long)]
        name: Option<String>,
    },
    Rm {
        team: String,
    },
    Ls {
        team: Option<String>,
    },
    Add {
        assignment: String,
        #[arg(long, conflicts_with = "bench")]
        starter: bool,
        #[arg(long)]
        bench: bool,
        #[arg(long, conflicts_with = "bench")]
        pos: Option<String>,
        #[arg(long, default_value = "manual")]
        from: String,
    },
    Drop {
        assignment: String,
    },
    Start {
        assignment: String,
        /// Starter slot; defaults to the first eligible open slot.
        #[arg(long)]
        pos: Option<String>,
    },
    Bench {
        assignment: String,
    },
    /// Move an owned player into a reserve slot.
    Reserve {
        assignment: String,
    },
    /// Move a reserve player back to the active bench.
    Activate {
        assignment: String,
    },
    /// Atomic multi-party trade: TEAM/PLAYER=DESTINATION [TEAM/PLAYER=DESTINATION ...]
    Trade {
        #[arg(required=true, value_parser=transfer)]
        transfers: Vec<fff::Transfer>,
    },
    #[command(subcommand)]
    Draft(Draft),
    Lock {
        #[arg(value_parser=["roster", "draft", "all"], default_value="all")]
        scope: String,
    },
    Unlock {
        #[arg(value_parser=["roster", "draft", "all"], default_value="all")]
        scope: String,
    },
    /// Apply a complete CommandRequest from JSON; use - for stdin.
    Apply {
        file: PathBuf,
    },
    /// Apply an atomic roster transaction from a JSON array of actions.
    Batch {
        file: PathBuf,
    },
}
#[derive(Subcommand)]
enum Draft {
    /// Insert an empty slot and shift following picks later.
    InsertSlot {
        pick: u32,
    },
    /// Remove a slot and shift following picks earlier.
    RemoveSlot {
        pick: u32,
    },
    /// Move to an empty slot or swap with its occupant.
    Move {
        from: u32,
        to: u32,
    },
    Pick {
        assignment: String,
        #[arg(long)]
        pick: Option<u32>,
    },
    Correct {
        pick: u32,
        assignment: String,
    },
    Remove {
        pick: u32,
    },
}
fn pair(text: &str) -> fff::Result<(String, String)> {
    team_player(text).map_err(fff::Error::Invalid)
}
fn starter_slot(state: &fff::LeagueState, team: &str, identity: &str) -> fff::Result<String> {
    if !state.config.teams.iter().any(|t| t.id == team) {
        return Err(fff::Error::Invalid(format!("Unknown team {team}")));
    }
    let player_id = fff::engine::resolve_player(state, identity)?;
    let player = &state.players[&player_id];
    let eligible = |slot: &&fff::Slot| {
        slot.positions
            .iter()
            .any(|p| p.eq_ignore_ascii_case(&player.position))
            && !state.rosters.iter().any(|entry| {
                entry.team_id == team
                    && entry.player_id != player_id
                    && entry.slot.as_deref() == Some(slot.id.as_str())
            })
    };
    let current = state
        .rosters
        .iter()
        .find(|entry| entry.team_id == team && entry.player_id == player_id)
        .and_then(|entry| entry.slot.as_deref());
    if let Some(slot) = state
        .config
        .starters
        .iter()
        .filter(eligible)
        .find(|slot| Some(slot.id.as_str()) == current)
    {
        return Ok(slot.id.clone());
    }
    state
        .config
        .starters
        .iter()
        .find(eligible)
        .map(|slot| slot.id.clone())
        .ok_or_else(|| {
            fff::Error::Invalid(format!(
                "No eligible open starter slot for {} on {team}",
                player.name
            ))
        })
}
fn run(args: &Args) -> fff::Result<()> {
    let store = fff::store::Store::new(&args.common.store);
    let db = store.read()?;
    let action = match &args.command {
        Command::Issues => {
            return emit(
                &fff::engine::issues(&fff_cli::state_at(&db, args.common.as_of)?),
                args.common.json,
            )
        }
        Command::Create { id, name } => Action::CreateTeam {
            id: id.clone(),
            name: name.clone().unwrap_or_else(|| id.clone()),
        },
        Command::Rm { team } => Action::RemoveTeam { team: team.clone() },
        Command::Ls { team } => {
            let state = fff_cli::state_at(&db, args.common.as_of)?;
            if let Some(team) = team {
                if !state.config.teams.iter().any(|t| &t.id == team) {
                    return Err(fff::Error::Invalid(format!("Unknown team {team}")));
                }
                let rows = state.rosters.iter().filter(|r| &r.team_id==team).map(|r| serde_json::json!({"player":state.players.get(&r.player_id),"slot":r.slot,"reserve":r.reserve,"source":r.source,"acquired_at":r.acquired_at,"draft_pick":r.draft_pick})).collect::<Vec<_>>();
                return emit(&rows, args.common.json);
            }
            return emit(&state.config.teams, args.common.json);
        }
        Command::Add {
            assignment,
            starter,
            bench: _,
            pos,
            from,
        } => {
            let (team, player) = pair(assignment)?;
            let slot = if *starter && pos.is_none() {
                Some(starter_slot(&db.state, &team, &player)?)
            } else {
                pos.clone()
            };
            Action::Add {
                team,
                player,
                slot,
                source: from.clone(),
            }
        }
        Command::Drop { assignment } => {
            let (team, player) = pair(assignment)?;
            Action::Drop { team, player }
        }
        Command::Start { assignment, pos } => {
            let (team, player) = pair(assignment)?;
            let slot = match pos {
                Some(slot) => slot.clone(),
                None => starter_slot(&db.state, &team, &player)?,
            };
            Action::SetSlot {
                team,
                player,
                slot: Some(slot),
            }
        }
        Command::Bench { assignment } => {
            let (team, player) = pair(assignment)?;
            Action::SetSlot {
                team,
                player,
                slot: None,
            }
        }
        Command::Reserve { assignment } | Command::Activate { assignment } => {
            let (team, player) = pair(assignment)?;
            Action::SetReserve {
                team,
                player,
                reserve: matches!(&args.command, Command::Reserve { .. }),
            }
        }
        Command::Trade { transfers } => Action::Trade {
            transfers: transfers.clone(),
        },
        Command::Draft(draft) => match draft {
            Draft::InsertSlot { pick } => Action::InsertDraftSlot { pick: *pick },
            Draft::RemoveSlot { pick } => Action::RemoveDraftSlot { pick: *pick },
            Draft::Move { from, to } => Action::MovePick {
                from: *from,
                to: *to,
            },
            Draft::Pick { assignment, pick } => {
                let (team, player) = pair(assignment)?;
                Action::Draft {
                    team,
                    player,
                    pick: *pick,
                }
            }
            Draft::Correct { pick, assignment } => {
                let (team, player) = pair(assignment)?;
                Action::CorrectPick {
                    pick: *pick,
                    team,
                    player,
                }
            }
            Draft::Remove { pick } => Action::RemovePick { pick: *pick },
        },
        Command::Lock { scope } | Command::Unlock { scope } => {
            let mut config = db.state.config.clone();
            let locked = matches!(&args.command, Command::Lock { .. });
            if scope == "all" || scope == "roster" {
                config.roster_locked = locked;
            }
            if scope == "all" || scope == "draft" {
                config.draft_locked = locked;
            }
            Action::Configure { config }
        }
        Command::Batch { file } => Action::Batch {
            actions: read_json(file)?,
        },
        Command::Apply { file } => {
            let request: CommandRequest = read_json(file)?;
            return emit(&store.execute(request)?, args.common.json);
        }
    };
    let state = store.execute(args.common.request(action, db.state.revision))?;
    if args.common.json {
        emit(&state, true)
    } else {
        println!("Saved revision {}.", state.revision);
        Ok(())
    }
}
fn main() {
    let args = Args::parse();
    if let Err(error) = run(&args) {
        fff_cli::fail(error, args.common.json)
    }
}
