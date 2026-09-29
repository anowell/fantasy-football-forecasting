use clap::{Args as ClapArgs, Parser, Subcommand};
use fff::{Action, Evidence, Player};
use fff_cli::{emit, read_json, AnalysisParams, Common};
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "fff",
    about = "Fantasy football evidence, analysis, and league configuration"
)]
struct Args {
    #[command(flatten)]
    common: Common,
    #[command(subcommand)]
    command: Command,
}
#[derive(ClapArgs, Clone, Default)]
struct Window {
    #[arg(long)]
    season: Option<u16>,
    #[arg(long)]
    week: Option<u8>,
}
impl Window {
    fn params(&self, common: &Common) -> AnalysisParams {
        AnalysisParams {
            season: self.season,
            week: self.week,
            as_of: common.as_of,
            ..Default::default()
        }
    }
}
#[derive(Subcommand)]
enum Command {
    /// Summarize players. Omitted week uses latest known actual week, then earliest known projection, then 1.
    View {
        #[arg(value_parser=["season","week"],default_value="season")]
        period: String,
        number: Option<u16>,
    },
    Search {
        terms: Vec<String>,
    },
    Analyze {
        #[arg(long, conflicts_with = "player")]
        decisions: bool,
        #[arg(short, long, conflicts_with = "player")]
        team: Option<String>,
        #[arg(short, long)]
        player: Option<String>,
        #[command(flatten)]
        window: Window,
    },
    Draft {
        #[arg(short, long)]
        team: Option<String>,
        #[arg(long)]
        strategy: Option<String>,
        #[arg(long, conflicts_with_all = ["strategy", "sort"], help = "Sort by one provider column without changing the configured source selection")]
        projection_source: Option<String>,
        #[arg(long, value_parser = ["last_season_points", "espn_rank", "upside_points"], conflicts_with_all = ["strategy", "projection_source"])]
        sort: Option<String>,
        #[arg(long, value_parser = ["ppr", "half-ppr", "non-ppr"])]
        reference_scoring: Option<String>,
        #[command(flatten)]
        window: Window,
    },
    #[command(subcommand)]
    Moves(Moves),
    #[command(subcommand)]
    Config(Config),
    #[command(subcommand)]
    Data(Data),
    History,
    /// Evaluate queries using only evidence available at each query cutoff.
    Replay {
        #[arg(short, long)]
        team: String,
        file: PathBuf,
    },
    Strategies,
}
#[derive(Subcommand)]
enum Moves {
    Waivers {
        #[arg(short, long)]
        team: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long)]
        through_week: Option<u8>,
        #[arg(long, value_parser = ["week", "remaining"])]
        horizon: Option<String>,
        #[arg(long)]
        optimism: Option<f64>,
        #[arg(long)]
        projection_source: Option<String>,
        #[arg(long, value_parser=["QB","RB","WR","TE","K","DST"])]
        position: Option<String>,
        #[command(flatten)]
        window: Window,
    },
    Trades {
        #[arg(short, long)]
        team: Option<String>,
        #[arg(long)]
        strategy: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[command(flatten)]
        window: Window,
    },
    Opponent {
        #[arg(short, long)]
        team: String,
        #[command(flatten)]
        window: Window,
    },
    Trade {
        #[arg(short, long)]
        team: String,
        #[arg(required=true,value_parser=fff_cli::transfer)]
        transfers: Vec<fff::Transfer>,
        #[command(flatten)]
        window: Window,
    },
}
#[derive(Subcommand)]
enum Config {
    Show,
    Set { file: PathBuf },
}
#[derive(Subcommand)]
enum Data {
    /// List imported evidence sources and available weeks, including unscoreable rows.
    Sources {
        #[command(flatten)]
        window: Window,
    },
    /// Import timestamped players and evidence JSON; use - for stdin.
    Import { file: PathBuf },
    /// Export state plus event provenance as JSON.
    Export,
    /// Discover operations, input schemas, units, and DuckDB quickstart.
    Schema,
    /// Initialize an explicitly synthetic, reproducible sample league.
    Demo,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
    #[serde(default)]
    players: Vec<Player>,
    #[serde(default)]
    evidence: Vec<Evidence>,
    #[serde(default)]
    rankings: Vec<fff::PlayerRanking>,
}

fn run(args: &Args) -> fff::Result<()> {
    let store = fff::store::Store::new(&args.common.store);
    if matches!(&args.command, Command::Data(Data::Schema)) {
        return emit(&fff_cli::schema(), args.common.json);
    }
    if matches!(&args.command, Command::Data(Data::Demo)) {
        store.initialize(fff::demo::database())?;
        if args.common.json {
            emit(&store.read()?.state, true)?;
        } else {
            println!(
                "Initialized synthetic demo at {}.",
                args.common.store.display()
            );
        }
        return Ok(());
    }
    let db = store.read()?;
    let mut params = AnalysisParams {
        as_of: args.common.as_of,
        ..Default::default()
    };
    let result = match &args.command {
        Command::View { period, number } => {
            if period == "week" {
                params.week = Some(match number {
                    Some(number) => u8::try_from(*number)
                        .map_err(|_| fff::Error::Invalid("Week must fit in 1..=255".into()))?,
                    None => {
                        let at = args.common.as_of.unwrap_or_else(fff::now);
                        let state = fff_cli::state_at(&db, args.common.as_of)?;
                        let eligible = |kind| {
                            state
                                .evidence
                                .iter()
                                .filter(move |e| {
                                    e.kind == kind
                                        && e.season == state.config.season
                                        && e.known_at <= at
                                        && e.effective_at <= at
                                })
                                .filter_map(|e| e.week)
                        };
                        eligible(fff::EvidenceKind::Actual)
                            .max()
                            .or_else(|| eligible(fff::EvidenceKind::Projection).min())
                            .unwrap_or(1)
                    }
                });
            } else {
                params.season = *number;
            }
            fff_cli::read_operation(&db, "view", &params)?
        }
        Command::Search { terms } => {
            params.q = Some(terms.join(" "));
            fff_cli::read_operation(&db, "search", &params)?
        }
        Command::Analyze {
            decisions,
            team,
            player,
            window,
        } => {
            params = window.params(&args.common);
            params.team = team.clone();
            params.player = player.clone();
            fff_cli::read_operation(
                &db,
                if *decisions {
                    "decisions"
                } else if player.is_some() {
                    "player"
                } else {
                    "team"
                },
                &params,
            )?
        }
        Command::Draft {
            team,
            strategy,
            projection_source,
            sort,
            reference_scoring,
            window,
        } => {
            params = window.params(&args.common);
            params.team = team.clone();
            params.strategy = strategy.clone();
            params.projection_source = projection_source.clone();
            params.sort = sort.clone();
            params.reference_scoring = reference_scoring.clone();
            fff_cli::read_operation(&db, "board", &params)?
        }
        Command::Moves(moves) => match moves {
            Moves::Waivers {
                team,
                limit,
                through_week,
                horizon,
                optimism,
                projection_source,
                position,
                window,
            } => {
                params = window.params(&args.common);
                params.team = team.clone();
                params.limit = *limit;
                params.through_week = *through_week;
                params.horizon = horizon.as_deref().map(|value| {
                    if value == "remaining" {
                        fff::analysis::WaiverHorizon::Remaining
                    } else {
                        fff::analysis::WaiverHorizon::Week
                    }
                });
                params.optimism = *optimism;
                params.projection_source = projection_source.clone();
                params.position = position.clone();
                fff_cli::read_operation(&db, "waivers", &params)?
            }
            Moves::Trades {
                team,
                strategy,
                limit,
                window,
            } => {
                params = window.params(&args.common);
                params.team = team.clone();
                params.strategy = strategy.clone();
                params.limit = *limit;
                fff_cli::read_operation(&db, "trades", &params)?
            }
            Moves::Opponent { team, window } => {
                params = window.params(&args.common);
                params.team = Some(team.clone());
                fff_cli::read_operation(&db, "opponent", &params)?
            }
            Moves::Trade {
                team,
                transfers,
                window,
            } => {
                params = window.params(&args.common);
                fff_cli::trade_operation(&db, team, transfers, &params.query(&db.state))?
            }
        },
        Command::Config(Config::Show) => serde_json::to_value(&db.state.config)?,
        Command::Config(Config::Set { file }) => {
            serde_json::to_value(store.execute(args.common.request(
                Action::Configure {
                    config: read_json(file)?,
                },
                db.state.revision,
            ))?)?
        }
        Command::Data(Data::Import { file }) => {
            let import: Import = read_json(file)?;
            serde_json::to_value(store.execute(args.common.request(
                if import.rankings.is_empty() {
                    Action::Import {
                        players: import.players,
                        evidence: import.evidence,
                    }
                } else {
                    Action::Batch {
                        actions: vec![
                            Action::Import {
                                players: import.players,
                                evidence: import.evidence,
                            },
                            Action::ImportRankings {
                                rankings: import.rankings,
                            },
                        ],
                    }
                },
                db.state.revision,
            ))?)?
        }
        Command::Data(Data::Export) => return emit(&db, true),
        Command::Data(Data::Sources { window }) => {
            fff_cli::read_operation(&db, "sources", &window.params(&args.common))?
        }
        Command::Data(Data::Demo | Data::Schema) => unreachable!(),
        Command::History => serde_json::to_value(&db.events)?,
        Command::Replay { team, file } => {
            fff_cli::replay_operation(&db, team, &read_json::<Vec<fff::Query>>(file)?)?
        }
        Command::Strategies => fff_cli::read_operation(&db, "strategies", &params)?,
    };
    emit(&result, args.common.json)
}
fn main() {
    let args = Args::parse();
    if let Err(error) = run(&args) {
        fff_cli::fail(error, args.common.json)
    }
}
