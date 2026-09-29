use crate::*;

pub const DEMO_TIME: i64 = 1_788_652_800;

pub fn database() -> Database {
    sized_database(4, 120)
}

pub fn sized_database(teams: usize, players: usize) -> Database {
    let mut db = Database::default();
    let teams: Vec<Team> = (0..teams)
        .map(|i| Team {
            id: if i == 0 {
                "brc".into()
            } else {
                format!("t{}", i + 1)
            },
            name: if i == 0 {
                "Broc's team".into()
            } else {
                format!("Team {}", i + 1)
            },
        })
        .collect();
    let config = LeagueConfig {
        name: "Demo league · synthetic data".into(),
        draft_order: teams.iter().map(|t| t.id.clone()).collect(),
        teams,
        my_team: Some("brc".into()),
        ..LeagueConfig::default()
    };
    let command = |id: &str, at: i64, action: Action| CommandRequest {
        id: id.into(),
        expected_revision: None,
        effective_at: at,
        source: "synthetic-demo".into(),
        reason: Some("Deterministic synthetic fixture; not NFL forecasts".into()),
        action,
    };
    engine::apply(
        &mut db,
        command(
            "demo-config",
            DEMO_TIME - 1000,
            Action::Configure { config },
        ),
        DEMO_TIME - 1000,
    )
    .unwrap();
    let positions = ["QB", "RB", "WR", "TE", "RB", "WR"];
    let nfl_teams = ["SEA", "BUF", "NE", "KC", "SF", "PHI", "BAL", "DET"];
    let given = [
        "Jordan", "Alex", "Casey", "Morgan", "Taylor", "Drew", "Sam", "Cameron",
    ];
    let family = [
        "Reed", "Brooks", "Hayes", "Parker", "Wells", "Ellis", "Cole", "Lane",
    ];
    let mut imported = vec![];
    let mut evidence = vec![];
    for i in 0..players {
        let id = format!("demo-{i:04}");
        let position = positions[i % positions.len()];
        imported.push(Player {
            status_week: None,
            id: id.clone(),
            name: format!(
                "{} {} {}",
                given[i % given.len()],
                family[(i / given.len()) % family.len()],
                i + 1
            ),
            nfl_team: nfl_teams[i % nfl_teams.len()].into(),
            number: Some(((i / nfl_teams.len()) % 100) as u16),
            position: position.into(),
            bye_week: Some(5 + (i % 10) as u8),
            status: if i % 17 == 0 {
                "questionable"
            } else {
                "active"
            }
            .into(),
        });
        for week in 1..=18 {
            let base =
                (26. - (i as f64 / 9.)).max(2.) + ((i * 17 + week as usize * 7) % 13) as f64 / 5.;
            let stats = match position {
                "QB" => StatLine {
                    passing_yards: base * 8.,
                    passing_tds: base / 15.,
                    rushing_yards: base,
                    ..StatLine::default()
                },
                "RB" => StatLine {
                    rushing_yards: base * 4.,
                    rushing_tds: base / 28.,
                    receiving_yards: base,
                    receptions: base / 7.,
                    ..StatLine::default()
                },
                _ => StatLine {
                    receiving_yards: base * 4.5,
                    receiving_tds: base / 28.,
                    receptions: base / 3.5,
                    ..StatLine::default()
                },
            };
            evidence.push(Evidence {
                withdrawn: false,
                scoring_fingerprint: None,
                unavailable_stats: vec![],
                estimated_stats: Vec::new(),
                player_id: id.clone(),
                season: 2026,
                week: Some(week),
                kind: EvidenceKind::Projection,
                source: "synthetic-projections".into(),
                known_at: DEMO_TIME - 500,
                effective_at: DEMO_TIME - 500,
                points: None,
                stats: Some(stats),
                opportunity: Some(base / 2.),
            });
        }
    }
    engine::apply(
        &mut db,
        command(
            "demo-inputs",
            DEMO_TIME - 500,
            Action::Import {
                players: imported,
                evidence,
            },
        ),
        DEMO_TIME - 500,
    )
    .unwrap();
    db
}
