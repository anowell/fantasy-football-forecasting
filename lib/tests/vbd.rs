use fff::{analysis::*, *};

fn league(teams: usize) -> LeagueState {
    let mut state = LeagueState::default();
    state.config.teams = (0..teams)
        .map(|i| Team {
            id: format!("t{i}"),
            name: format!("Team {i}"),
        })
        .collect();
    state.config.draft_order = state.config.teams.iter().map(|t| t.id.clone()).collect();
    state.config.starters = vec![
        Slot {
            id: "rb".into(),
            positions: vec!["RB".into()],
        },
        Slot {
            id: "flex".into(),
            positions: vec!["RB".into(), "WR".into()],
        },
    ];
    state.config.bench_slots = 1;
    state
}
fn add(state: &mut LeagueState, id: &str, position: &str, points: f64) {
    state.players.insert(
        id.into(),
        Player {
            id: id.into(),
            name: id.into(),
            position: position.into(),
            nfl_team: "TEST".into(),
            number: None,
            bye_week: None,
            status: "active".into(),
        },
    );
    state.evidence.push(Evidence {
        player_id: id.into(),
        season: 2026,
        week: Some(1),
        source: "A".into(),
        kind: EvidenceKind::Projection,
        known_at: 1,
        effective_at: 1,
        points: None,
        stats: Some(StatLine {
            receptions: points,
            ..Default::default()
        }),
        opportunity: None,
        scoring_fingerprint: None,
        unavailable_stats: vec![],
        estimated_stats: vec![],
    });
}
fn query() -> Query {
    Query {
        season: 2026,
        week: None,
        as_of: 10,
    }
}
fn score(board: &DraftBoard, id: &str, strategy: &str) -> Option<f64> {
    board
        .players
        .iter()
        .find(|r| r.player.id == id)
        .unwrap()
        .scores
        .iter()
        .find(|s| s.strategy == strategy)
        .unwrap()
        .value
}
fn pick(state: &mut LeagueState, index: u32, team: &str, player: &str) {
    state.draft.push(DraftPick {
        pick: index,
        team_id: team.into(),
        player_id: player.into(),
    });
    state.rosters.push(RosterEntry {
        team_id: team.into(),
        player_id: player.into(),
        slot: None,
        acquired_at: 1,
        source: "draft".into(),
        draft_pick: Some(index),
    });
}
#[test]
fn shared_starter_baseline_allocates_four_teams_flex_and_waiver_bench_by_demand() {
    let mut state = league(4);
    for (position, values) in [
        ("RB", vec![100., 90., 80., 70., 60., 50., 40., 30., 20.]),
        ("WR", vec![95., 85., 75., 65., 55., 45., 35., 25.]),
    ] {
        for (index, points) in values.into_iter().enumerate() {
            add(
                &mut state,
                &format!("{position}{}", index + 1),
                position,
                points,
            );
        }
    }
    add(&mut state, "k", "K", 999.);
    let board = draft_board(&state, "t0", &query()).unwrap();
    for (position, expected, rank) in [("RB", 70., 4), ("WR", 65., 4)] {
        let base = board
            .vor_baselines
            .iter()
            .find(|b| b.position == position)
            .unwrap();
        assert_eq!(base.points, Some(expected));
        assert_eq!(base.rank, Some(rank));
    }
    assert_eq!(score(&board, "RB1", "vor"), Some(30.));
    assert_eq!(score(&board, "RB2", "vor"), Some(20.));
    assert_eq!(score(&board, "RB4", "vor"), Some(0.));
    assert_eq!(score(&board, "RB5", "vor"), Some(-10.));
    assert_eq!(score(&board, "k", "vor"), None);
    state.config.position_limits.insert("WR".into(), 0);
    let limited = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(
        limited
            .vor_baselines
            .iter()
            .find(|b| b.position == "RB")
            .unwrap()
            .rank,
        Some(8)
    );
    assert_eq!(score(&limited, "WR1", "vor"), None);
    state.config.position_limits.clear();
    pick(&mut state, 1, "t0", "RB1");
    assert_eq!(
        draft_board(&state, "t0", &query())
            .unwrap()
            .vor_baselines
            .iter()
            .find(|b| b.position == "RB")
            .unwrap()
            .points,
        Some(70.)
    );
    state.config.vor_baseline = VorBaseline::Waiver;
    let board = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(
        board
            .vor_baselines
            .iter()
            .find(|b| b.position == "RB")
            .unwrap()
            .rank,
        Some(7)
    );
    assert_eq!(
        board
            .vor_baselines
            .iter()
            .find(|b| b.position == "WR")
            .unwrap()
            .rank,
        Some(7)
    );
    state.config.vor_depth_overrides.insert("RB".into(), 2);
    assert_eq!(
        draft_board(&state, "t0", &query())
            .unwrap()
            .vor_baselines
            .iter()
            .find(|b| b.position == "RB")
            .unwrap()
            .points,
        Some(90.)
    );
    state.config.vor_depth_overrides.insert("RB".into(), 100);
    assert_eq!(
        score(&draft_board(&state, "t0", &query()).unwrap(), "RB1", "vor"),
        None
    );
    state.config.vor_depth_overrides.insert("RB".into(), 0);
    assert!(engine::validate_config(&state.config).is_err());
}
#[test]
fn vona_uses_snake_holes_boundaries_and_explicit_policy_without_mutating_state() {
    let mut state = league(4);
    for i in 0..20 {
        add(
            &mut state,
            &format!("p{i:02}"),
            if i % 2 == 0 { "RB" } else { "WR" },
            100. - i as f64,
        );
    }
    state.config.vona_model = VonaModel::Projected;
    let before = serde_json::to_value(&state).unwrap();
    let board = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(board.vona.current_pick, Some(1));
    assert_eq!(board.vona.next_pick, Some(8));
    assert_eq!(
        board
            .vona
            .intervening_picks
            .iter()
            .map(|p| p.pick)
            .collect::<Vec<_>>(),
        [2, 3, 4, 5, 6, 7]
    );
    assert_eq!(score(&board, "p00", "vona"), Some(6.));
    assert_eq!(serde_json::to_value(&state).unwrap(), before);
    for (index, team) in [(1, "t0"), (2, "t1"), (3, "t2")] {
        pick(&mut state, index, team, &format!("p{:02}", index + 10));
    }
    let turn = draft_board(&state, "t3", &query()).unwrap();
    assert_eq!(turn.vona.current_pick, Some(4));
    assert_eq!(turn.vona.next_pick, Some(5));
    assert!(turn.vona.intervening_picks.is_empty());
    assert_eq!(score(&turn, "p00", "vona"), Some(0.));
    pick(&mut state, 6, "t2", "p18");
    let off_clock = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(off_clock.vona.current_pick, Some(7));
    assert_eq!(off_clock.vona.next_pick, Some(8));
    assert_eq!(
        off_clock
            .vona
            .intervening_picks
            .iter()
            .map(|p| p.pick)
            .collect::<Vec<_>>(),
        [7]
    );
    assert!(off_clock
        .vona
        .warnings
        .iter()
        .any(|w| w.contains("off the clock")));
    let mut final_round = league(2);
    final_round.config.bench_slots = 0;
    for i in 0..4 {
        add(&mut final_round, &format!("p{i}"), "RB", 10. - i as f64);
    }
    pick(&mut final_round, 1, "t0", "p0");
    pick(&mut final_round, 2, "t1", "p1");
    pick(&mut final_round, 3, "t1", "p2");
    let last = draft_board(&final_round, "t0", &query()).unwrap();
    assert_eq!(last.vona.current_pick, Some(4));
    assert_eq!(last.vona.next_pick, None);
    assert_eq!(score(&last, "p3", "vona"), None);
}
#[test]
fn vona_models_respect_roster_needs_caps_selected_sources_and_reference_scoring() {
    let mut state = league(2);
    state.config.starters = vec![
        Slot {
            id: "qb".into(),
            positions: vec!["QB".into()],
        },
        Slot {
            id: "rb".into(),
            positions: vec!["RB".into()],
        },
    ];
    for (id, pos, points) in [
        ("owned", "QB", 100.),
        ("qb1", "QB", 90.),
        ("qb2", "QB", 80.),
        ("qb3", "QB", 70.),
        ("rb1", "RB", 60.),
        ("rb2", "RB", 50.),
        ("rb3", "RB", 40.),
    ] {
        add(&mut state, id, pos, points);
    }
    state.rosters.push(RosterEntry {
        team_id: "t1".into(),
        player_id: "owned".into(),
        slot: None,
        acquired_at: 1,
        source: "manual".into(),
        draft_pick: None,
    });
    state.config.vona_model = VonaModel::Projected;
    let projected = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(score(&projected, "rb1", "vona"), Some(0.));
    state.config.vona_model = VonaModel::RosterMarginal;
    let needs = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(score(&needs, "rb1", "vona"), Some(10.));
    state.config.vona_model = VonaModel::SamePositionRun;
    let run = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(score(&run, "rb1", "vona"), Some(20.));
    state.config.position_limits.insert("RB".into(), 1);
    let capped = draft_board(&state, "t0", &query()).unwrap();
    assert_eq!(score(&capped, "rb1", "vona"), Some(10.));
    state.config.projection_columns = Some(vec!["A".into()]);
    state.config.scoring.receptions = 0.5;
    let compared =
        draft_board_comparison(&state, "t0", &query(), "ppr", &StrategyRegistry::default())
            .unwrap();
    let row = compared
        .players
        .iter()
        .find(|r| r.player.id == "rb1")
        .unwrap();
    assert_eq!(row.vona_baseline_points, Some(25.));
    assert_eq!(row.reference_vona_baseline_points, Some(50.));
    state.config.projection_columns = Some(vec![]);
    let none = draft_board(&state, "t0", &query()).unwrap();
    assert!(none.players.iter().all(|r| r
        .scores
        .iter()
        .filter(|s| ["vor", "vona"].contains(&s.strategy.as_str()))
        .all(|s| s.value.is_none())));
}
