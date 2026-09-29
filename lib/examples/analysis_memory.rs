use fff::{analysis, demo, Query, Result, RosterEntry};
use std::{hint::black_box, time::Instant};

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let players = args
        .get(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(500);
    let teams = args
        .get(2)
        .and_then(|value| value.parse().ok())
        .unwrap_or(8);
    let bound_points = args.get(3).is_some_and(|value| value == "bound");
    let sources = args
        .get(4)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1);
    let reference = args
        .get(5)
        .map(String::as_str)
        .filter(|preset| *preset != "none");
    let historical = args.get(6).is_some_and(|value| value == "history");
    if !(1..=16).contains(&sources) {
        return Err(fff::Error::Invalid(
            "Benchmark source count must be 1–16".into(),
        ));
    }
    let preparation = Instant::now();
    let mut db = demo::sized_database(teams, players);
    if reference.is_some() {
        db.state.config.scoring.receptions = 0.5;
    }
    if bound_points {
        let fingerprint = db.state.config.scoring.fingerprint();
        for entry in &mut db.state.evidence {
            entry.points = entry
                .stats
                .take()
                .map(|stats| db.state.config.scoring.score(&stats));
            entry.scoring_fingerprint = Some(fingerprint.clone());
        }
    }
    let original_rows = db.state.evidence.len();
    for source in 1..sources {
        for index in 0..original_rows {
            let mut entry = db.state.evidence[index].clone();
            entry.source = format!("synthetic-provider-{source}");
            db.state.evidence.push(entry);
        }
    }
    if historical {
        let actuals: Vec<_> = db
            .state
            .evidence
            .iter()
            .map(|entry| {
                let mut actual = entry.clone();
                actual.kind = fff::EvidenceKind::Actual;
                actual.season -= 1;
                actual
            })
            .collect();
        db.state.evidence.extend(actuals);
    }
    for index in 0..(teams * 10).min(players) {
        db.state.rosters.push(RosterEntry {
            reserve: false,
            player_id: format!("demo-{index:04}"),
            team_id: db.state.config.teams[index / 10].id.clone(),
            slot: None,
            acquired_at: demo::DEMO_TIME,
            source: "synthetic-memory-benchmark".into(),
            draft_pick: Some(index as u32 + 1),
        });
    }
    let preparation_ms = preparation.elapsed().as_secs_f64() * 1000.0;
    let query = Query {
        season: 2026,
        week: None,
        as_of: demo::DEMO_TIME,
    };
    let mut samples_ms = Vec::new();
    let mut checksum = 0.0;
    for _ in 0..5 {
        let start = Instant::now();
        let board = if let Some(preset) = reference {
            analysis::draft_board_comparison(
                &db.state,
                "brc",
                &query,
                preset,
                &analysis::StrategyRegistry::default(),
            )?
        } else {
            analysis::draft_board(&db.state, "brc", &query)?
        };
        samples_ms.push(start.elapsed().as_secs_f64() * 1000.0);
        checksum += board
            .players
            .iter()
            .flat_map(|row| &row.scores)
            .filter_map(|score| score.value)
            .sum::<f64>();
        black_box(board);
    }
    println!(
        "{}",
        serde_json::json!({"players":players,"teams":teams,"weeks":18,"sources":sources,"target_roster":10,"bound_points":bound_points,
        "events_retained":db.events.len(),"evidence_rows":db.state.evidence.len(),"reference":reference,"historical_actuals":historical,"preparation_ms":preparation_ms,"board_samples_ms":samples_ms,"checksum":checksum})
    );
    Ok(())
}
