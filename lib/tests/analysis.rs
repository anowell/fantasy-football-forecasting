use fff::{analysis::*, replay, *};

fn player(id: &str, position: &str) -> Player {
    Player {
        status_week: None,
        id: id.into(),
        name: id.into(),
        nfl_team: "TEST".into(),
        number: None,
        position: position.into(),
        bye_week: None,
        status: "active".into(),
    }
}

fn evidence(id: &str, week: u8, points: f64, kind: EvidenceKind, time: i64) -> Evidence {
    Evidence {
        withdrawn: false,
        player_id: id.into(),
        season: 2026,
        week: Some(week),
        kind,
        source: "synthetic".into(),
        known_at: time,
        effective_at: time,
        points: Some(points),
        stats: None,
        opportunity: None,
        unavailable_stats: Vec::new(),
        estimated_stats: Vec::new(),
        scoring_fingerprint: None,
    }
}

fn query() -> Query {
    Query {
        season: 2026,
        week: Some(2),
        as_of: 10,
    }
}

fn fixture() -> LeagueState {
    let mut state = LeagueState::default();
    state.config.starters = vec![
        Slot {
            id: "rb".into(),
            positions: vec!["RB".into()],
        },
        Slot {
            id: "flex".into(),
            positions: vec!["RB".into(), "WR".into(), "TE".into()],
        },
    ];
    state.config.bench_slots = 1;
    state.config.teams = ["a", "b", "c"]
        .into_iter()
        .map(|id| Team {
            id: id.into(),
            name: id.into(),
        })
        .collect();
    state.config.draft_order = vec!["a".into(), "b".into(), "c".into()];
    for (id, position, points) in [
        ("rb", "RB", 10.0),
        ("wr", "WR", 20.0),
        ("te", "TE", 30.0),
        ("rb2", "RB", 15.0),
        ("wr2", "WR", 25.0),
    ] {
        state.players.insert(id.into(), player(id, position));
        state
            .evidence
            .push(evidence(id, 2, points, EvidenceKind::Projection, 1));
    }
    for id in ["rb", "wr", "te"] {
        state.rosters.push(RosterEntry {
            reserve: false,
            player_id: id.into(),
            team_id: "a".into(),
            slot: None,
            acquired_at: 1,
            source: "synthetic".into(),
            draft_pick: None,
        });
    }
    state
}

#[test]
fn seasonal_average_uses_provider_totals_with_unequal_weekly_coverage() {
    let mut state = fixture();
    state.evidence.clear();
    state.rosters.clear();
    state.config.scoring.receptions = 0.5;
    state.config.projection_columns = Some(vec!["Alpha".into(), "Beta".into()]);
    for (id, source, week, receptions) in [
        ("rb", "Alpha", 1, 20.),
        ("rb", "Alpha", 2, 40.),
        ("rb", "Beta", 1, 60.),
        ("rb", "Excluded", 1, 1000.),
        ("rb2", "Alpha", 1, 50.),
    ] {
        let mut row = evidence(id, week, 0., EvidenceKind::Projection, 1);
        row.source = source.into();
        row.points = None;
        row.stats = Some(StatLine {
            receptions,
            ..Default::default()
        });
        state.evidence.push(row);
    }
    let season = Query {
        week: None,
        ..query()
    };
    let board =
        draft_board_comparison(&state, "a", &season, "ppr", &StrategyRegistry::default()).unwrap();
    let row = board
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    let selected: Vec<_> = row
        .source_projections
        .iter()
        .filter(|source| ["Alpha", "Beta"].contains(&source.source.as_str()))
        .collect();
    assert_eq!(
        selected
            .iter()
            .map(|source| source.points)
            .collect::<Vec<_>>(),
        vec![Some(30.), Some(30.)]
    );
    assert_eq!(
        selected
            .iter()
            .map(|source| source.covered_weeks)
            .collect::<Vec<_>>(),
        vec![Some(2), Some(1)]
    );
    assert_eq!(row.projected_points, Some(30.));
    assert_eq!(row.reference_projected_points, Some(60.));
    assert_eq!(row.projected_covered_weeks, Some(2));
    assert_eq!(
        row.scores
            .iter()
            .find(|score| score.strategy == "vor")
            .unwrap()
            .value,
        Some(5.)
    );
    assert_eq!(
        row.reference_scores
            .iter()
            .find(|score| score.strategy == "vor")
            .unwrap()
            .value,
        Some(10.)
    );
    assert_eq!(board.meta.lineup_basis, "weekly_lineups");
    assert_eq!(
        player_analysis(&state, "rb", &season)
            .unwrap()
            .projected_points,
        Some(30.)
    );
    let week_one = Query {
        week: Some(1),
        ..query()
    };
    assert_eq!(
        PreparedAnalysis::new(&state, &week_one).projected_total("rb"),
        Some(20.)
    );
    assert_eq!(
        PreparedAnalysis::new(&state, &query()).projected_total("rb"),
        Some(20.)
    );
    // Real weekly lineup utility retains weekly averages, independently of season column totals.
    let ids = vec!["rb".into()];
    assert_eq!(
        optimize_lineup(&state, &ids, &season, 1)
            .unwrap()
            .projected_points
            + optimize_lineup(&state, &ids, &season, 2)
                .unwrap()
                .projected_points,
        40.
    );
}

#[test]
fn selected_source_set_averages_available_values_and_keeps_reference_strategies_consistent() {
    let mut state = fixture();
    state.rosters.clear();
    state.config.scoring.receptions = 0.5;
    state.config.projection_columns = Some(vec!["Alpha".into(), "Beta".into()]);
    state.players.insert("wr3".into(), player("wr3", "WR"));
    for (source, id, receptions, receiving_yards, rushing_yards) in [
        ("Alpha", "rb", 0., 0., 100.),
        ("Beta", "rb", 0., 0., 200.),
        ("Alpha", "te", 0., 300., 0.),
        ("Beta", "te", 0., 200., 0.),
        ("Alpha", "wr", 10., 0., 0.),
        ("Beta", "wr", 2., 0., 0.),
        ("Alpha", "wr2", 12., 0., 0.),
        ("Beta", "wr2", 8., 0., 0.),
        ("Alpha", "wr3", 0., 70., 0.),
    ] {
        let mut row = evidence(id, 2, 0., EvidenceKind::Projection, 1);
        row.source = source.into();
        row.points = None;
        row.stats = Some(StatLine {
            receptions,
            receiving_yards,
            rushing_yards,
            ..Default::default()
        });
        state.evidence.push(row);
    }
    state
        .evidence
        .push(evidence("rb", 1, 3., EvidenceKind::Actual, 1));
    let board =
        draft_board_comparison(&state, "a", &query(), "ppr", &StrategyRegistry::default()).unwrap();
    assert_eq!(
        board.selected_projection_sources,
        Some(vec!["Alpha".into(), "Beta".into()])
    );
    assert_eq!(board.visible_projection_sources, ["Alpha", "Beta"]);
    assert_eq!(board.projection_sources.len(), 3);
    let wr2 = board
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(wr2.projected_points, Some(5.));
    assert_eq!(wr2.reference_projected_points, Some(10.));
    let value = |scores: &[StrategyScore], strategy| {
        scores
            .iter()
            .find(|score| score.strategy == strategy)
            .unwrap()
            .value
    };
    assert_eq!(value(&wr2.scores, "vor"), Some(0.));
    assert_eq!(value(&wr2.reference_scores, "vor"), Some(3.));
    assert_eq!(value(&wr2.scores, "roster_marginal"), Some(5.));
    assert_eq!(value(&wr2.reference_scores, "roster_marginal"), Some(10.));
    assert_eq!(
        board
            .players
            .iter()
            .find(|row| row.player.id == "wr3")
            .unwrap()
            .projected_points,
        Some(7.)
    );
    let lineup = optimize_lineup(
        &state,
        &["rb".into(), "wr".into(), "te".into()],
        &query(),
        2,
    )
    .unwrap();
    assert_eq!(lineup.projected_points, 40.);
    state.config.projection_columns = Some(vec![]);
    let none =
        draft_board_comparison(&state, "a", &query(), "ppr", &StrategyRegistry::default()).unwrap();
    assert!(none.players.iter().all(|row| row.projected_points.is_none()
        && row.reference_projected_points.is_none()
        && value(&row.scores, "vor").is_none()));
    assert!(none
        .meta
        .warnings
        .iter()
        .any(|warning| warning.contains("No projection sources selected")));
    assert_eq!(
        player_analysis(
            &state,
            "rb",
            &Query {
                week: Some(1),
                ..query()
            }
        )
        .unwrap()
        .actual_points,
        Some(3.)
    );
    state.config.projection_columns = Some(vec!["unknown".into()]);
    let unknown = draft_board(&state, "a", &query()).unwrap();
    assert!(unknown
        .players
        .iter()
        .all(|row| row.projected_points.is_none()));
    assert!(unknown.visible_projection_sources.is_empty());
    assert_eq!(unknown.projection_sources.len(), 3);
    state.config.projection_columns = None;
    let all = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(
        all.players
            .iter()
            .find(|row| row.player.id == "wr2")
            .unwrap()
            .projected_points,
        Some(35. / 3.)
    );
    state.config.projection_columns = Some(vec!["Alpha".into(), "Beta".into()]);
    for row in &mut state.evidence {
        if row.kind == EvidenceKind::Projection && ["Alpha", "Beta"].contains(&row.source.as_str())
        {
            row.week = None;
        }
    }
    let seasonal = draft_board_comparison(
        &state,
        "a",
        &Query {
            week: None,
            ..query()
        },
        "ppr",
        &StrategyRegistry::default(),
    )
    .unwrap();
    let wr2 = seasonal
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(wr2.projected_points, Some(5.));
    assert_eq!(wr2.reference_projected_points, Some(10.));
    assert_eq!(wr2.projected_covered_weeks, None);
    assert_eq!(value(&wr2.scores, "vor"), Some(0.));
    assert_eq!(value(&wr2.reference_scores, "vor"), Some(3.));
}

#[test]
fn explicit_season_totals_win_without_double_counting_or_entering_weekly_queries() {
    let mut state = fixture();
    for (id, points) in [
        ("rb", 100.),
        ("wr", 200.),
        ("te", 300.),
        ("rb2", 150.),
        ("wr2", 250.),
    ] {
        let mut row = evidence(id, 2, points, EvidenceKind::Projection, 1);
        row.week = None;
        state.evidence.push(row);
    }
    let season = Query {
        week: None,
        ..query()
    };
    let board = draft_board(&state, "a", &season).unwrap();
    let wr = board
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(wr.projected_points, Some(250.));
    assert_eq!(wr.projected_covered_weeks, None);
    assert_eq!(
        wr.source_projections[0].horizon,
        ProjectionHorizon::SeasonTotal
    );
    assert_eq!(wr.source_projections[0].covered_weeks, None);
    assert_eq!(wr.source_projections[0].expected_weeks, None);
    assert_eq!(board.meta.lineup_basis, "season_total_proxy");
    assert_eq!(
        player_analysis(&state, "wr2", &season)
            .unwrap()
            .projected_points,
        Some(250.)
    );
    assert_eq!(
        team_analysis(&state, "a", &season)
            .unwrap()
            .season_total_starting_points,
        Some(400.)
    );
    let rb = board
        .players
        .iter()
        .find(|row| row.player.id == "rb2")
        .unwrap();
    assert_eq!(
        rb.scores
            .iter()
            .find(|score| score.strategy == "roster_marginal")
            .unwrap()
            .value,
        Some(50.)
    );
    assert_eq!(
        draft_board(&state, "a", &query())
            .unwrap()
            .players
            .iter()
            .find(|row| row.player.id == "wr2")
            .unwrap()
            .projected_points,
        Some(25.)
    );
    for (week, points) in [(1, 20.), (2, 30.)] {
        let mut row = evidence("wr2", week, points, EvidenceKind::Projection, 1);
        row.source = "weekly source".into();
        state.evidence.push(row);
    }
    let mut late = evidence("wr2", 2, 9999., EvidenceKind::Projection, 11);
    late.week = None;
    state.evidence.push(late);
    let blended = draft_board(&state, "a", &season).unwrap();
    let wr = blended
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(wr.projected_points, Some(150.));
    assert_eq!(wr.source_projections[1].covered_weeks, Some(2));
    assert_eq!(
        draft_board(&state, "a", &query())
            .unwrap()
            .players
            .iter()
            .find(|row| row.player.id == "wr2")
            .unwrap()
            .projected_points,
        Some(27.5)
    );
    let mut missing = evidence("rb2", 2, 999., EvidenceKind::Projection, 5);
    missing.week = None;
    missing.unavailable_stats = vec!["rushing_yards".into()];
    state.evidence.push(missing);
    assert_eq!(
        draft_board(&state, "a", &season)
            .unwrap()
            .players
            .iter()
            .find(|row| row.player.id == "rb2")
            .unwrap()
            .projected_points,
        None
    );
    assert_eq!(
        player_analysis(&state, "rb2", &query())
            .unwrap()
            .projected_points,
        Some(15.)
    );
    let mut weekly = evidence("rb2", 1, 7., EvidenceKind::Projection, 1);
    weekly.source = "weekly-only usable".into();
    state.evidence.push(weekly);
    let mixed = draft_board(&state, "a", &season).unwrap();
    let rb = mixed
        .players
        .iter()
        .find(|row| row.player.id == "rb2")
        .unwrap();
    assert_eq!(rb.projected_points, Some(7.));
    assert_eq!(rb.projected_covered_weeks, Some(1));
}

#[test]
fn partial_season_estimates_follow_scoring_and_mark_derived_reference_context() {
    let mut state = fixture();
    let mut estimate = evidence("wr2", 2, 0., EvidenceKind::Projection, 1);
    estimate.week = None;
    estimate.points = None;
    estimate.stats = Some(StatLine {
        receptions: 100.,
        receiving_yards: 1000.,
        ..Default::default()
    });
    estimate.estimated_stats = vec!["fumbles_lost".into()];
    state.evidence.push(estimate);
    let query = Query {
        week: None,
        ..query()
    };
    let board = draft_board(&state, "a", &query).unwrap();
    let wr = board
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(wr.projected_points, Some(200.));
    assert_eq!(wr.projected_estimated_stats, ["fumbles_lost"]);
    assert_eq!(board.estimated_stats, ["fumbles_lost"]);
    assert_eq!(wr.source_projections[0].estimated_stats, ["fumbles_lost"]);
    assert!(wr
        .scores
        .iter()
        .find(|score| score.strategy == "roster_marginal")
        .unwrap()
        .explanation
        .contains("Partial estimate"));
    let waivers = waiver_candidates(&state, "a", &query, 5).unwrap();
    assert!(waivers.iter().any(|row| row.add == "wr2"
        && row.explanation.contains("Partial estimate")
        && row.explanation.contains("Season-total starter proxy")));
    let mut trade_state = state.clone();
    trade_state.rosters.push(RosterEntry {
        reserve: false,
        player_id: "wr2".into(),
        team_id: "b".into(),
        slot: None,
        acquired_at: 1,
        source: "fixture".into(),
        draft_pick: None,
    });
    let trade = evaluate_trade(
        &trade_state,
        &[
            Transfer {
                player: "wr2".into(),
                from: "b".into(),
                to: "a".into(),
            },
            Transfer {
                player: "wr".into(),
                from: "a".into(),
                to: "b".into(),
            },
        ],
        &query,
    )
    .unwrap();
    assert!(trade
        .warnings
        .iter()
        .any(|warning| warning.contains("Partial estimate")));
    assert!(trade
        .warnings
        .iter()
        .any(|warning| warning.contains("Season-total starter proxy")));
    state.config.scoring.fumbles_lost = 0.;
    let compared =
        draft_board_comparison(&state, "a", &query, "ppr", &StrategyRegistry::default()).unwrap();
    let wr = compared
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert!(wr.projected_estimated_stats.is_empty());
    assert!(compared.estimated_stats.is_empty());
    assert_eq!(wr.reference_projected_estimated_stats, ["fumbles_lost"]);
    assert_eq!(compared.reference_estimated_stats, ["fumbles_lost"]);
    assert_eq!(wr.reference_projected_points, Some(200.));
    assert_eq!(wr.reference_projected_covered_weeks, None);
}

#[test]
fn import_rejects_season_actuals_and_invalid_omissions_but_accepts_explicit_partial_projection() {
    let mut db = historical();
    let mut row = evidence("rb", 2, 0., EvidenceKind::Projection, 5);
    row.week = None;
    row.points = None;
    row.stats = Some(StatLine {
        rushing_yards: 100.,
        ..Default::default()
    });
    row.estimated_stats = vec!["fumbles_lost".into()];
    let request = |row: Evidence| CommandRequest {
        id: "season".into(),
        expected_revision: None,
        effective_at: 5,
        source: "test".into(),
        reason: None,
        action: Action::Import {
            players: vec![],
            evidence: vec![row],
        },
    };
    let mut invalid = row.clone();
    invalid.kind = EvidenceKind::Actual;
    assert!(engine::apply(&mut db, request(invalid), 5).is_err());
    let mut invalid = row.clone();
    invalid.estimated_stats = vec!["typo".into()];
    assert!(engine::apply(&mut db, request(invalid), 5).is_err());
    let mut invalid = row.clone();
    invalid.estimated_stats = vec!["rushing_yards".into()];
    assert!(engine::apply(&mut db, request(invalid), 5).is_err());
    engine::apply(&mut db, request(row), 5).unwrap();
    let report = fff::sources::data_sources(&db.state, Some(2026), None, 10);
    assert_eq!(report.sources[0].season_total_records, 1);
    assert_eq!(report.sources[0].estimated_stats, ["fumbles_lost"]);
    assert_eq!(report.sources[0].weeks, [2]);
}

#[test]
fn selected_source_controls_projected_vor_and_lineups_but_not_actuals_or_columns() {
    let mut state = fixture();
    state.rosters.clear();
    for (id, points) in [
        ("rb", 10.),
        ("wr", 100.),
        ("te", 1.),
        ("rb2", 5.),
        ("wr2", 5.),
    ] {
        let mut row = evidence(id, 2, points, EvidenceKind::Projection, 5);
        row.source = "Alternative".into();
        state.evidence.push(row);
    }
    state
        .evidence
        .push(evidence("wr", 1, 7., EvidenceKind::Actual, 1));
    state.config.projection_columns = Some(vec!["synthetic".into()]);
    let first = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(first.meta.latest_known_at, Some(1));
    let row = first
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(row.projected_points, Some(25.));
    assert_eq!(
        row.scores
            .iter()
            .find(|score| score.strategy == "vor")
            .unwrap()
            .value,
        Some(5.)
    );
    let roster = vec!["rb".into(), "wr".into(), "te".into()];
    assert_eq!(
        optimize_lineup(&state, &roster, &query(), 2)
            .unwrap()
            .projected_points,
        40.
    );
    state.config.projection_columns = Some(vec!["Alternative".into()]);
    let second = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(second.meta.latest_known_at, Some(5));
    let row = second
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(
        second.selected_projection_sources,
        Some(vec!["Alternative".into()])
    );
    assert_eq!(row.projected_points, Some(5.));
    assert_eq!(row.source_projections.len(), 2);
    assert_eq!(
        row.scores
            .iter()
            .find(|score| score.strategy == "vor")
            .unwrap()
            .value,
        Some(0.)
    );
    assert_eq!(
        optimize_lineup(&state, &roster, &query(), 2)
            .unwrap()
            .projected_points,
        110.
    );
    assert_eq!(
        player_analysis(&state, "wr", &query())
            .unwrap()
            .recent_points,
        Some(7.)
    );
    assert_eq!(
        player_analysis(
            &state,
            "wr",
            &Query {
                week: Some(1),
                ..query()
            }
        )
        .unwrap()
        .actual_points,
        Some(7.)
    );
    state.config.projection_columns = None;
    assert_eq!(
        player_analysis(&state, "wr", &query())
            .unwrap()
            .projected_points,
        Some(60.)
    );
    state.config.projection_columns = Some(vec!["No imported forecasts".into()]);
    assert!(player_analysis(&state, "wr", &query())
        .unwrap()
        .projected_points
        .is_none());
}

#[test]
fn last_season_actuals_deduplicate_rescore_and_keep_full_season_cutoff_coverage() {
    let mut state = fixture();
    let historical = |id, week, receptions, source: &str, at| {
        let mut row = evidence(id, week, 0., EvidenceKind::Actual, at);
        row.season = 2025;
        row.source = source.into();
        row.points = None;
        row.stats = Some(StatLine {
            receptions,
            ..Default::default()
        });
        row
    };
    let mut bound = evidence("wr", 2, 5., EvidenceKind::Actual, 1);
    bound.season = 2025;
    bound.scoring_fingerprint = Some(state.config.scoring.fingerprint());
    let mut future_effective = historical("wr", 1, 888., "new", 5);
    future_effective.effective_at = 11;
    let mut projected = historical("wr", 3, 999., "new", 1);
    projected.kind = EvidenceKind::Projection;
    state.evidence.extend([
        historical("wr", 1, 4., "Alpha", 1),
        historical("wr", 1, 6., "Zeta", 1),
        historical("wr", 18, 10., "Alpha", 2),
        historical("wr", 1, 999., "new", 11),
        historical("rb", 1, 0., "Alpha", 1),
        future_effective,
        projected,
        bound,
    ]);
    let first = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(first.last_season, 2025);
    let wr = first
        .players
        .iter()
        .find(|row| row.player.id == "wr")
        .unwrap();
    assert_eq!(wr.last_season_points, Some(21.));
    assert_eq!(wr.last_season_covered_weeks, 3);
    let rb = first
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(rb.last_season_points, Some(0.));
    assert_eq!(rb.last_season_covered_weeks, 1);
    assert!(first
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap()
        .last_season_points
        .is_none());
    state.config.scoring.receptions = 0.5;
    state.config.projection_columns = Some(vec!["unrelated".into()]);
    let rescored = draft_board(&state, "a", &query()).unwrap();
    let wr = rescored
        .players
        .iter()
        .find(|row| row.player.id == "wr")
        .unwrap();
    assert_eq!(wr.last_season_points, Some(8.));
    assert_eq!(wr.last_season_covered_weeks, 2);
}

#[test]
fn scoring_reference_rebuilds_replacement_and_lineup_values_without_reordering() {
    let mut state = fixture();
    state.config.scoring.receptions = 2.;
    state.config.projection_columns = Some(vec!["selected".into()]);
    state.evidence.clear();
    state.rosters.retain(|row| row.player_id != "wr");
    state.players.insert("wr3".into(), player("wr3", "WR"));
    for (id, receptions, receiving_yards, rushing_yards) in [
        ("rb", 0., 0., 100.),
        ("te", 2., 100., 0.),
        ("wr", 10., 0., 0.),
        ("wr2", 8., 0., 0.),
        ("wr3", 0., 150., 0.),
    ] {
        let mut row = evidence(id, 2, 0., EvidenceKind::Projection, 1);
        row.source = "selected".into();
        row.points = None;
        row.stats = Some(StatLine {
            receptions,
            receiving_yards,
            rushing_yards,
            ..Default::default()
        });
        state.evidence.push(row);
    }
    let mut historical = evidence("wr", 18, 0., EvidenceKind::Actual, 1);
    historical.season = 2025;
    historical.stats = Some(StatLine {
        receptions: 50.,
        receiving_yards: 1000.,
        ..Default::default()
    });
    let mut excluded = evidence("wr", 2, 999., EvidenceKind::Projection, 1);
    excluded.source = "not selected".into();
    let mut late = state.evidence[2].clone();
    late.known_at = 11;
    late.stats.as_mut().unwrap().receptions = 999.;
    state.evidence.extend([historical, excluded, late]);
    let registry = StrategyRegistry::default();
    let primary = draft_board(&state, "a", &query()).unwrap();
    let board = draft_board_comparison(&state, "a", &query(), "ppr", &registry).unwrap();
    assert_eq!(
        board
            .players
            .iter()
            .map(|row| &row.player.id)
            .collect::<Vec<_>>(),
        primary
            .players
            .iter()
            .map(|row| &row.player.id)
            .collect::<Vec<_>>()
    );
    let wr = board
        .players
        .iter()
        .find(|row| row.player.id == "wr")
        .unwrap();
    assert_eq!(wr.projected_points, Some(20.));
    assert_eq!(wr.reference_projected_points, Some(10.));
    assert_eq!(wr.projected_covered_weeks, Some(1));
    assert_eq!(wr.reference_projected_covered_weeks, Some(1));
    assert_eq!(wr.last_season_points, Some(200.));
    assert_eq!(wr.last_season_reference_points, Some(150.));
    assert_eq!(wr.last_season_reference_covered_weeks, 1);
    let score = |scores: &[StrategyScore], id| {
        scores
            .iter()
            .find(|score| score.strategy == id)
            .unwrap()
            .value
    };
    assert_eq!(score(&wr.scores, "vor"), Some(5.));
    assert_eq!(score(&wr.reference_scores, "vor"), Some(0.));
    assert_eq!(score(&wr.scores, "roster_marginal"), Some(6.));
    assert_eq!(score(&wr.reference_scores, "roster_marginal"), Some(0.));
    let reference = board.reference_scoring.unwrap();
    assert_eq!(reference.scoring_fingerprint, Scoring::ppr().fingerprint());
    assert_eq!(reference.label, "PPR");
    assert_eq!(state.config.scoring.receptions, 2.);
    state.config.scoring = Scoring::ppr();
    let same = draft_board_comparison(&state, "a", &query(), "ppr", &registry).unwrap();
    assert!(same.reference_scoring.is_none());
    assert!(same
        .players
        .iter()
        .all(|row| row.reference_scores.is_empty()
            && row.reference_projected_points.is_none()
            && row.last_season_reference_points.is_none()));
}

#[test]
fn reference_scoring_preserves_bound_points_and_latest_unavailable_rows() {
    let mut state = fixture();
    state.config.scoring.receptions = 0.5;
    state.evidence.clear();
    let mut league_bound = evidence("wr", 2, 100., EvidenceKind::Projection, 1);
    league_bound.scoring_fingerprint = Some(state.config.scoring.fingerprint());
    let mut ppr_bound = evidence("wr2", 2, 50., EvidenceKind::Projection, 1);
    ppr_bound.scoring_fingerprint = Some(Scoring::ppr().fingerprint());
    let mut prior_usable = evidence("rb", 2, 200., EvidenceKind::Projection, 1);
    prior_usable.scoring_fingerprint = Some(Scoring::ppr().fingerprint());
    let mut latest = prior_usable.clone();
    latest.known_at = 2;
    latest.unavailable_stats = vec!["receptions".into()];
    let mut history_bound = league_bound.clone();
    history_bound.season = 2025;
    history_bound.kind = EvidenceKind::Actual;
    let mut history_stats = history_bound.clone();
    history_stats.week = Some(18);
    history_stats.points = None;
    history_stats.stats = Some(StatLine {
        receptions: 4.,
        ..Default::default()
    });
    state.evidence = vec![
        league_bound,
        ppr_bound,
        prior_usable,
        latest,
        history_bound,
        history_stats,
    ];
    let report =
        draft_board_comparison(&state, "a", &query(), "ppr", &StrategyRegistry::default()).unwrap();
    let wr = report
        .players
        .iter()
        .find(|row| row.player.id == "wr")
        .unwrap();
    assert_eq!(wr.projected_points, Some(100.));
    assert_eq!(wr.reference_projected_points, None);
    assert_eq!(wr.projected_covered_weeks, Some(1));
    assert_eq!(wr.reference_projected_covered_weeks, Some(0));
    assert_eq!(wr.last_season_covered_weeks, 2);
    assert_eq!(wr.last_season_reference_covered_weeks, 1);
    assert_eq!(wr.last_season_reference_points, Some(4.));
    let wr2 = report
        .players
        .iter()
        .find(|row| row.player.id == "wr2")
        .unwrap();
    assert_eq!(wr2.projected_points, None);
    assert_eq!(wr2.reference_projected_points, Some(50.));
    let rb = report
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(rb.reference_projected_points, None);
    assert!(draft_board_comparison(
        &state,
        "a",
        &query(),
        "unknown",
        &StrategyRegistry::default()
    )
    .is_err());
}

#[test]
fn flex_assignment_is_exact_and_uses_each_player_once() {
    let state = fixture();
    let lineup = optimize_lineup(
        &state,
        &["wr".into(), "rb".into(), "te".into(), "te".into()],
        &query(),
        2,
    )
    .unwrap();
    assert!(lineup.complete);
    assert_eq!(lineup.projected_points, 40.0);
    assert_eq!(lineup.starters[0].player_id.as_deref(), Some("rb"));
    assert_eq!(lineup.starters[1].player_id.as_deref(), Some("te"));
}

#[test]
fn prepared_marginal_value_matches_full_lineup_and_required_drop() {
    let state = fixture();
    let board = draft_board(&state, "a", &query()).unwrap();
    let row = board
        .players
        .iter()
        .find(|row| row.player.id == "rb2")
        .unwrap();
    assert_eq!(
        row.scores
            .iter()
            .find(|score| score.strategy == "roster_marginal")
            .unwrap()
            .value,
        Some(5.0)
    );
    let waivers = waiver_candidates(&state, "a", &query(), 5).unwrap();
    assert_eq!(waivers[0].add, "rb2");
    assert_eq!(waivers[0].projected_gain, 5.0);
    assert!(waivers[0].drop.is_some());
    let mut roster = vec!["rb".into(), "wr".into(), "te".into(), "rb2".into()];
    roster.retain(|id| Some(id) != waivers[0].drop.as_ref());
    assert_eq!(
        optimize_lineup(&state, &roster, &query(), 2)
            .unwrap()
            .projected_points,
        waivers[0].after_points
    );
}

#[test]
fn late_revision_does_not_change_old_scores_or_forecast_residual() {
    let mut state = fixture();
    state
        .evidence
        .push(evidence("rb", 2, 1000.0, EvidenceKind::Projection, 30));
    let mut late_actual = evidence("rb", 2, 8.0, EvidenceKind::Actual, 20);
    late_actual.known_at = 25;
    state.evidence.push(late_actual);
    let before = player_analysis(&state, "rb", &query()).unwrap();
    assert_eq!(before.projected_points, Some(10.0));
    assert_eq!(before.actual_points, None);
    let after = player_analysis(
        &state,
        "rb",
        &Query {
            as_of: 40,
            ..query()
        },
    )
    .unwrap();
    assert_eq!(after.weeks[0].actual_minus_projected, Some(-2.0));
}

#[test]
fn incomplete_projection_keeps_unknown_explicit() {
    let mut state = fixture();
    state.evidence.retain(|entry| entry.player_id != "rb");
    let analysis = player_analysis(&state, "rb", &query()).unwrap();
    assert!(analysis.projected_points.is_none());
    assert!(!analysis.meta.warnings.is_empty());
    let lineup = optimize_lineup(&state, &["rb".into(), "te".into()], &query(), 2).unwrap();
    assert!(!lineup.complete);
    assert!(lineup.starters[0].projected_points.is_none());
}

#[test]
fn player_freshness_does_not_inherit_another_players_new_evidence() {
    let mut state = fixture();
    state
        .evidence
        .push(evidence("wr", 2, 21.0, EvidenceKind::Projection, 30));
    let query = Query {
        as_of: 40,
        ..query()
    };
    let stale = player_analysis(&state, "rb", &query).unwrap();
    let fresh = player_analysis(&state, "wr", &query).unwrap();
    assert_eq!(stale.meta.latest_known_at, Some(1));
    assert_eq!(stale.meta.evidence_count, 1);
    assert_eq!(fresh.meta.latest_known_at, Some(30));
    assert_eq!(
        draft_board(&state, "a", &query)
            .unwrap()
            .meta
            .latest_known_at,
        Some(30)
    );
}

#[test]
fn simultaneous_multi_team_trade_is_pure() {
    let mut state = fixture();
    state.rosters[1].team_id = "b".into();
    state.rosters[2].team_id = "c".into();
    let original = state.clone();
    let transfers = vec![
        Transfer {
            player: "rb".into(),
            from: "a".into(),
            to: "b".into(),
        },
        Transfer {
            player: "wr".into(),
            from: "b".into(),
            to: "c".into(),
        },
        Transfer {
            player: "te".into(),
            from: "c".into(),
            to: "a".into(),
        },
    ];
    let evaluation = evaluate_trade(&state, &transfers, &query()).unwrap();
    assert_eq!(evaluation.teams.len(), 3);
    assert_eq!(
        evaluation
            .teams
            .iter()
            .find(|value| value.team_id == "a")
            .unwrap()
            .projected_gain,
        20.0
    );
    assert_eq!(state, original);
    let duplicate = vec![transfers[0].clone(), transfers[0].clone()];
    assert!(evaluate_trade(&state, &duplicate, &query()).is_err());
}

fn apply(db: &mut Database, action: Action, recorded: i64, effective: i64) {
    engine::apply(
        db,
        CommandRequest {
            id: format!("e{}", db.events.len()),
            expected_revision: None,
            effective_at: effective,
            source: "synthetic".into(),
            reason: None,
            action,
        },
        recorded,
    )
    .unwrap();
}

fn historical() -> Database {
    let source = fixture();
    let mut db = Database::default();
    apply(
        &mut db,
        Action::Configure {
            config: source.config.clone(),
        },
        0,
        0,
    );
    apply(
        &mut db,
        Action::Import {
            players: source.players.values().cloned().collect(),
            evidence: source.evidence.clone(),
        },
        1,
        1,
    );
    for entry in source.rosters {
        apply(
            &mut db,
            Action::Add {
                team: entry.team_id,
                player: entry.player_id,
                slot: None,
                source: "synthetic".into(),
            },
            2,
            2,
        );
    }
    db
}

#[test]
fn replay_does_not_use_future_outcomes_or_late_backdated_roster_changes() {
    let mut db = historical();
    let baseline = replay::replay(&db, "a", &[query()]).unwrap();
    apply(
        &mut db,
        Action::Import {
            players: vec![],
            evidence: vec![
                evidence("rb", 2, 2.0, EvidenceKind::Actual, 20),
                evidence("te", 2, 50.0, EvidenceKind::Actual, 20),
                evidence("wr", 2, 99.0, EvidenceKind::Actual, 20),
            ],
        },
        20,
        20,
    );
    apply(
        &mut db,
        Action::Import {
            players: vec![],
            evidence: vec![evidence("wr", 2, 1000.0, EvidenceKind::Projection, 30)],
        },
        30,
        30,
    );
    apply(
        &mut db,
        Action::Drop {
            team: "a".into(),
            player: "te".into(),
        },
        40,
        3,
    );
    let after = replay::replay(&db, "a", &[query()]).unwrap();
    for (old, new) in baseline.weeks[0]
        .comparisons
        .iter()
        .zip(&after.weeks[0].comparisons)
    {
        assert_eq!(old.recommended_available, new.recommended_available);
        assert_eq!(old.lineup.projected_points, new.lineup.projected_points);
        assert_eq!(
            serde_json::to_value(&old.lineup).unwrap(),
            serde_json::to_value(&new.lineup).unwrap()
        );
    }
    let projected = after.weeks[0]
        .comparisons
        .iter()
        .find(|comparison| comparison.strategy == "projected")
        .unwrap();
    assert_eq!(projected.actual_starting_points, Some(52.0));
    assert_eq!(projected.lineup.projected_points, 40.0);
}

#[test]
fn opponent_alignment_reconstructs_choice_set_and_shrinks_sparse_history() {
    let mut db = historical();
    apply(
        &mut db,
        Action::Add {
            team: "b".into(),
            player: "wr2".into(),
            slot: None,
            source: "waivers".into(),
        },
        5,
        5,
    );
    let profile = opponent_profile(&db, "b", &query()).unwrap();
    let projected = profile
        .alignments
        .iter()
        .find(|alignment| alignment.strategy == "projected")
        .unwrap();
    assert_eq!(projected.comparable_decisions, 1);
    assert_eq!(projected.top_choice_count, 1);
    assert!(
        projected.shrunk_alignment > 0.5
            && projected.shrunk_alignment < projected.mean_chosen_percentile
    );
    apply(
        &mut db,
        Action::Import {
            players: vec![],
            evidence: vec![evidence("rb2", 2, 999.0, EvidenceKind::Projection, 30)],
        },
        30,
        30,
    );
    let later = opponent_profile(
        &db,
        "b",
        &Query {
            as_of: 40,
            ..query()
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&profile.alignments).unwrap(),
        serde_json::to_value(&later.alignments).unwrap()
    );
}

#[test]
fn unavailable_scoring_category_is_not_silently_zeroed() {
    let mut state = fixture();
    state.evidence.retain(|entry| entry.player_id != "rb");
    let mut row = evidence("rb", 2, 0.0, EvidenceKind::Projection, 1);
    row.points = None;
    row.stats = Some(StatLine {
        rushing_yards: 100.0,
        ..StatLine::default()
    });
    row.unavailable_stats = vec!["rushing_long_td_count".into()];
    state.evidence.push(row);
    assert_eq!(
        player_analysis(&state, "rb", &query())
            .unwrap()
            .projected_points,
        Some(10.0)
    );
    state.config.scoring.rushing_long_td_count = 3.0;
    assert_eq!(
        player_analysis(&state, "rb", &query())
            .unwrap()
            .projected_points,
        None
    );
    let board = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(
        board
            .players
            .iter()
            .find(|row| row.player.id == "rb")
            .unwrap()
            .projected_points,
        None
    );
}

#[test]
fn prepared_bound_points_become_unavailable_when_scoring_changes() {
    let mut state = fixture();
    let fingerprint = state.config.scoring.fingerprint();
    for row in &mut state.evidence {
        row.scoring_fingerprint = Some(fingerprint.clone());
    }
    assert_eq!(
        PreparedAnalysis::new(&state, &query()).projected_total("rb"),
        Some(10.0)
    );
    state.config.scoring.receptions = 0.5;
    assert_eq!(
        PreparedAnalysis::new(&state, &query()).projected_total("rb"),
        None
    );
}

struct NegativeStrategy;
impl Strategy for NegativeStrategy {
    fn definition(&self) -> StrategyDefinition {
        StrategyDefinition {
            id: "negative".into(),
            version: "test".into(),
            label: "Negative scores".into(),
            unit: "points".into(),
            higher_is_better: true,
        }
    }
    fn score(&self, context: &StrategyContext<'_>, player: &str) -> Result<StrategyScore> {
        Ok(StrategyScore {
            strategy: "negative".into(),
            value: context.prepared.projected_total(player).map(|value| -value),
            explanation: "Negative values exercise lineup cardinality.".into(),
        })
    }
}

#[test]
fn registered_strategy_appears_in_board_and_negative_scores_still_fill_lineup() {
    let mut db = historical();
    let mut config = db.state.config.clone();
    config.projection_columns = Some(vec!["synthetic".into()]);
    apply(&mut db, Action::Configure { config }, 3, 3);
    let mut registry = StrategyRegistry::default();
    registry.register(Box::new(NegativeStrategy)).unwrap();
    let board = draft_board_with_registry(&db.state, "a", &query(), &registry).unwrap();
    assert!(board
        .strategies
        .iter()
        .any(|definition| definition.id == "negative"));
    assert!(board
        .players
        .iter()
        .find(|row| row.player.id == "rb2")
        .unwrap()
        .scores
        .iter()
        .any(|score| score.strategy == "negative" && score.value == Some(-15.0)));
    let report = replay::replay_with_registry(&db, "a", &[query()], &registry).unwrap();
    let policy = report.weeks[0]
        .comparisons
        .iter()
        .find(|comparison| comparison.strategy == "negative")
        .unwrap();
    assert!(policy.lineup.complete);
    assert!(policy
        .lineup
        .starters
        .iter()
        .all(|starter| starter.player_id.is_some()));
    assert_eq!(policy.lineup.projected_points, 30.0);
    assert!(registry.register(Box::new(NegativeStrategy)).is_err());
}

#[test]
fn selected_recent_strategy_can_find_different_waivers() {
    let mut state = fixture();
    for (player, points) in [
        ("rb", 5.0),
        ("wr", 5.0),
        ("te", 5.0),
        ("rb2", 1.0),
        ("wr2", 40.0),
    ] {
        state
            .evidence
            .push(evidence(player, 1, points, EvidenceKind::Actual, 1));
    }
    let projected =
        waiver_candidates_with_strategy(&state, "a", &query(), "projected", 10).unwrap();
    let recent = waiver_candidates_with_strategy(&state, "a", &query(), "recent", 10).unwrap();
    assert_eq!(projected[0].add, "rb2");
    assert_eq!(recent[0].add, "wr2");
    assert_eq!(
        recent[0]
            .strategy_gains
            .iter()
            .find(|gain| gain.strategy == "recent")
            .unwrap()
            .value,
        Some(35.0)
    );
    assert_eq!(recent[0].projected_gain, 0.0);
}

#[test]
fn definite_inactive_players_are_excluded_from_explicit_week() {
    let mut state = fixture();
    state.players.get_mut("te").unwrap().status = "out".into();
    let roster = vec!["rb".into(), "wr".into(), "te".into()];
    let weekly = optimize_lineup(&state, &roster, &query(), 2).unwrap();
    assert_eq!(weekly.projected_points, 30.0);
    let season = optimize_lineup(
        &state,
        &roster,
        &Query {
            week: None,
            ..query()
        },
        2,
    )
    .unwrap();
    assert_eq!(season.projected_points, 40.0);
}

#[test]
#[ignore = "reproducible release benchmark; run with --ignored --nocapture"]
fn draft_board_benchmark() {
    for teams in [4, 8, 14] {
        for count in [500, 2000] {
            let mut state = LeagueState::default();
            state.config.teams = (0..teams)
                .map(|index| Team {
                    id: format!("t{index}"),
                    name: format!("Team {index}"),
                })
                .collect();
            for index in 0..count {
                let id = format!("p{index:04}");
                state.players.insert(
                    id.clone(),
                    player(&id, ["QB", "RB", "RB", "WR", "WR", "TE"][index % 6]),
                );
                for week in 1..=18 {
                    state.evidence.push(evidence(
                        &id,
                        week,
                        ((count - index) % 35 + 1) as f64,
                        EvidenceKind::Projection,
                        1,
                    ));
                }
                if index < teams * 10 {
                    state.rosters.push(RosterEntry {
                        reserve: false,
                        player_id: id,
                        team_id: format!("t{}", index / 10),
                        slot: None,
                        acquired_at: 1,
                        source: "synthetic".into(),
                        draft_pick: Some(index as u32 + 1),
                    });
                }
            }
            let query = Query {
                season: 2026,
                week: None,
                as_of: 10,
            };
            let start = std::time::Instant::now();
            let board = draft_board(&state, "t0", &query).unwrap();
            let elapsed = start.elapsed();
            assert_eq!(board.players.len(), count);
            eprintln!(
                "draft_board teams={teams} players={count} weeks=18 rows={} elapsed_ms={:.3}",
                board.players.len(),
                elapsed.as_secs_f64() * 1000.0
            );
        }
    }
}

#[test]
fn draft_source_columns_keep_latest_eligible_provider_values_and_do_not_fall_back() {
    let mut state = fixture();
    state.evidence.clear();
    let mut alpha = evidence("rb", 2, 10., EvidenceKind::Projection, 1);
    alpha.source = "Alpha".into();
    let mut beta = alpha.clone();
    beta.source = "Beta".into();
    beta.points = Some(20.);
    let mut future = beta.clone();
    future.known_at = 11;
    future.points = Some(999.);
    let mut incompatible = alpha.clone();
    incompatible.known_at = 5;
    incompatible.scoring_fingerprint = Some("different-scoring-rules".into());
    let mut actual = alpha.clone();
    actual.source = "Actuals only".into();
    actual.kind = EvidenceKind::Actual;
    let mut future_source = future.clone();
    future_source.source = "Future provider".into();
    state.evidence = vec![alpha, beta, future, incompatible, actual, future_source];
    let before = draft_board(
        &state,
        "a",
        &Query {
            as_of: 3,
            ..query()
        },
    )
    .unwrap();
    let row = before
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(
        row.source_projections
            .iter()
            .map(|p| (p.source.as_str(), p.points))
            .collect::<Vec<_>>(),
        [("Alpha", Some(10.)), ("Beta", Some(20.))]
    );
    assert_eq!(row.projected_points, Some(15.));
    let after = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(
        after
            .projection_sources
            .iter()
            .map(|s| s.source.as_str())
            .collect::<Vec<_>>(),
        ["Alpha", "Beta"]
    );
    let row = after
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(row.source_projections[0].points, None);
    assert_eq!(row.source_projections[0].covered_weeks, Some(0));
    assert_eq!(row.source_projections[0].latest_known_at, 5);
    assert_eq!(row.source_projections[1].points, Some(20.));
    assert_eq!(row.projected_points, Some(20.));
    assert_eq!(after.projection_sources[0].players, 0);
    assert!(after
        .players
        .iter()
        .find(|row| row.player.id == "wr")
        .unwrap()
        .source_projections
        .is_empty());
}

#[test]
fn selected_provider_columns_rescore_stats_report_coverage_and_control_analysis() {
    let mut state = fixture();
    state.evidence.clear();
    let mut stats = evidence("rb", 1, 0., EvidenceKind::Projection, 1);
    stats.source = "Stat provider".into();
    stats.points = None;
    stats.stats = Some(StatLine {
        receptions: 4.,
        ..Default::default()
    });
    let mut points = evidence("rb", 1, 12., EvidenceKind::Projection, 1);
    points.source = "Point provider".into();
    state.evidence = vec![stats, points];
    let season = Query {
        week: None,
        ..query()
    };
    let initial = draft_board(&state, "a", &season).unwrap();
    let row = initial
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(row.projected_points, Some(8.));
    assert_eq!(
        initial.projection_sources[0].scoring_basis,
        "Supplied points bound to their imported scoring configuration"
    );
    assert_eq!(
        initial.projection_sources[1].scoring_basis,
        "Raw stats rescored with league rules"
    );
    assert_eq!(row.source_projections[1].points, Some(4.));
    assert_eq!(row.source_projections[1].covered_weeks, Some(1));
    assert_eq!(row.source_projections[1].expected_weeks, Some(18));
    state.config.projection_columns = Some(vec!["Stat provider".into()]);
    let selected = draft_board(&state, "a", &season).unwrap();
    assert_eq!(selected.visible_projection_sources, ["Stat provider"]);
    let selected_row = selected
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(selected_row.projected_points, Some(4.));
    assert_eq!(selected_row.source_projections.len(), 2);
    state.config.projection_columns = Some(vec![]);
    state.config.scoring.receptions = 0.5;
    let rescored = draft_board(
        &state,
        "a",
        &Query {
            week: Some(1),
            ..query()
        },
    )
    .unwrap();
    assert!(rescored.visible_projection_sources.is_empty());
    let row = rescored
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(row.source_projections[1].points, Some(2.));
    assert_eq!(row.source_projections[1].expected_weeks, Some(1));
}

#[test]
fn withdrawn_forecast_remains_unknown_without_resurrecting_previous_value() {
    let mut state = fixture();
    let mut withdrawn = evidence("rb", 2, 0., EvidenceKind::Projection, 5);
    withdrawn.withdrawn = true;
    withdrawn.points = None;
    state.evidence.push(withdrawn);
    assert_eq!(
        player_analysis(&state, "rb", &query())
            .unwrap()
            .projected_points,
        None
    );
    let before = Query {
        as_of: 4,
        ..query()
    };
    assert_eq!(
        player_analysis(&state, "rb", &before)
            .unwrap()
            .projected_points,
        Some(10.)
    );
    let mut other = evidence("rb", 2, 14., EvidenceKind::Projection, 2);
    other.source = "another provider".into();
    state.evidence.push(other);
    assert_eq!(
        player_analysis(&state, "rb", &query())
            .unwrap()
            .projected_points,
        Some(14.)
    );
}
