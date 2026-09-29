use fff::{analysis::*, *};

fn league() -> LeagueState {
    let mut state = LeagueState::default();
    state.config.teams = ["a", "b"]
        .into_iter()
        .map(|id| Team {
            id: id.into(),
            name: id.into(),
        })
        .collect();
    state.config.draft_order = vec!["a".into(), "b".into()];
    state.config.snake = false;
    state.config.starters = vec![Slot {
        id: "rb".into(),
        positions: vec!["RB".into()],
    }];
    state.config.bench_slots = 1;
    state.config.projection_columns = Some(vec!["one".into(), "two".into()]);
    state
}

fn add(state: &mut LeagueState, player: &str, source: &str, week: Option<u8>, points: f64) {
    state
        .players
        .entry(player.into())
        .or_insert_with(|| Player {
            status_week: None,
            id: player.into(),
            name: player.into(),
            position: "RB".into(),
            nfl_team: "TEST".into(),
            number: None,
            bye_week: None,
            status: "active".into(),
        });
    state.evidence.push(Evidence {
        withdrawn: false,
        player_id: player.into(),
        season: 2026,
        week,
        source: source.into(),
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
fn row<'a>(board: &'a DraftBoard, id: &str) -> &'a DraftRow {
    board
        .players
        .iter()
        .find(|row| row.player.id == id)
        .unwrap()
}
fn score(board: &DraftBoard, id: &str, strategy: &str) -> Option<f64> {
    row(board, id)
        .scores
        .iter()
        .find(|score| score.strategy == strategy)
        .unwrap()
        .value
}

#[test]
fn upside_endpoints_missing_sources_and_negative_forecasts() {
    let mut state = league();
    for (id, one, two) in [("positive", 100., 200.), ("negative", -100., -20.)] {
        add(&mut state, id, "one", None, one);
        add(&mut state, id, "two", None, two);
    }
    add(&mut state, "single", "one", None, 80.);
    add(&mut state, "hidden", "other", None, 999.);
    for (optimism, expected, negative) in [(0., 150., -60.), (0.5, 175., -40.), (1., 200., -20.)] {
        state.config.upside_optimism = optimism;
        let board = draft_board(&state, "a", &query()).unwrap();
        assert_eq!(row(&board, "positive").projected_points, Some(150.));
        assert_eq!(row(&board, "positive").upside_points, Some(expected));
        assert_eq!(row(&board, "negative").upside_points, Some(negative));
        assert_eq!(row(&board, "single").upside_points, Some(80.));
        assert_eq!(row(&board, "hidden").upside_points, None);
    }
    state.config.projection_columns = Some(vec![]);
    state.config.value_projection = ValueProjection::Upside;
    let board = draft_board(&state, "a", &query()).unwrap();
    assert!(board
        .players
        .iter()
        .all(|row| row.upside_points.is_none() && row.value_projected_points.is_none()));
}

#[test]
fn draft_values_change_but_opponents_and_ordinary_forecasts_keep_consensus() {
    let mut state = league();
    for (id, one, two) in [
        ("alpha", 100., 100.),
        ("beta", 30., 150.),
        ("gamma", 80., 80.),
    ] {
        add(&mut state, id, "one", None, one);
        add(&mut state, id, "two", None, two);
    }
    state.rankings = ["alpha", "beta", "gamma"]
        .into_iter()
        .enumerate()
        .map(|(index, id)| PlayerRanking {
            player_id: id.into(),
            season: 2026,
            source: "ESPN draft rankings".into(),
            format: RankingFormat::Ppr,
            rank: index as u32 + 1,
            known_at: 1,
            effective_at: 1,
        })
        .collect();
    for model in [
        VonaModel::Projected,
        VonaModel::RosterMarginal,
        VonaModel::SamePositionRun,
        VonaModel::EspnRank,
        VonaModel::RosterNeedsEspnRank,
    ] {
        state.config.vona_model = model;
        state.config.value_projection = ValueProjection::Average;
        let average = draft_board(&state, "a", &query()).unwrap();
        assert_eq!(score(&average, "alpha", "vor"), Some(10.));
        assert_eq!(score(&average, "alpha", "vona"), Some(10.));
        assert_eq!(score(&average, "beta", "roster_marginal"), Some(90.));
        state.config.value_projection = ValueProjection::Upside;
        state.config.upside_optimism = 1.;
        let upside = draft_board(&state, "a", &query()).unwrap();
        assert_eq!(row(&upside, "beta").projected_points, Some(90.));
        assert_eq!(row(&upside, "beta").value_projected_points, Some(150.));
        assert_eq!(score(&upside, "beta", "vor"), Some(50.));
        assert_eq!(score(&upside, "alpha", "vona"), Some(-50.));
        assert_eq!(
            row(&upside, "alpha").vona_baseline_player_id.as_deref(),
            Some("beta")
        );
        assert_eq!(score(&upside, "beta", "roster_marginal"), Some(150.));
        assert_eq!(
            PreparedAnalysis::new(&state, &query()).projected_total("beta"),
            Some(90.)
        );
        let q = query();
        let ordinary = StrategyContext::new(&state, "a", &q).unwrap();
        assert_eq!(
            StrategyRegistry::default()
                .score("roster_marginal", &ordinary, "beta")
                .unwrap()
                .value,
            Some(90.)
        );
    }
}

#[test]
fn hidden_source_is_independent_and_does_not_fill_missing_values() {
    let mut state = league();
    add(&mut state, "alpha", "one", Some(1), 100.);
    add(&mut state, "beta", "one", Some(1), 90.);
    add(&mut state, "gamma", "one", Some(1), 80.);
    add(&mut state, "alpha", "hidden", Some(2), 5.);
    add(&mut state, "beta", "hidden", Some(2), 20.);
    state.config.value_projection = ValueProjection::Source("hidden".into());
    let board = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(row(&board, "alpha").projected_points, Some(100.));
    assert_eq!(row(&board, "alpha").value_projected_points, Some(5.));
    assert_eq!(row(&board, "alpha").upside_points, Some(100.));
    assert_eq!(score(&board, "beta", "roster_marginal"), Some(20.));
    assert_eq!(score(&board, "alpha", "vona"), Some(-15.));
    assert_eq!(row(&board, "gamma").value_projected_points, None);
    assert_eq!(score(&board, "gamma", "vor"), None);
    assert_eq!(score(&board, "gamma", "roster_marginal"), None);
    state.config.value_projection = ValueProjection::Source("not-imported".into());
    assert!(engine::validate_config(&state.config).is_ok());
    let board = draft_board(&state, "a", &query()).unwrap();
    assert!(board
        .players
        .iter()
        .all(|row| row.value_projected_points.is_none()));
}

#[test]
fn upside_reconciles_horizons_timestamps_and_partial_scoring_before_interpolation() {
    let mut state = league();
    add(&mut state, "alpha", "one", None, 100.);
    add(&mut state, "alpha", "one", Some(1), 500.);
    add(&mut state, "alpha", "two", Some(1), 80.);
    add(&mut state, "alpha", "two", Some(2), 120.);
    state.evidence.last_mut().unwrap().estimated_stats = vec!["rushing_yards".into()];
    add(&mut state, "alpha", "two", Some(2), 999.);
    state.evidence.last_mut().unwrap().known_at = 11;
    add(&mut state, "alpha", "two", Some(2), 888.);
    state.evidence.last_mut().unwrap().effective_at = 11;
    let board = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(row(&board, "alpha").projected_points, Some(150.));
    assert_eq!(row(&board, "alpha").upside_points, Some(175.));
    assert_eq!(
        row(&board, "alpha").projected_estimated_stats,
        vec!["rushing_yards"]
    );
    let weekly = draft_board(
        &state,
        "a",
        &Query {
            week: Some(1),
            ..query()
        },
    )
    .unwrap();
    assert_eq!(row(&weekly, "alpha").upside_points, Some(395.));
    state.evidence[3].unavailable_stats = vec!["receptions".into()];
    let partial = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(row(&partial, "alpha").upside_points, Some(95.));
}

#[test]
fn reference_scoring_rescores_the_scenario_and_value_baselines() {
    let mut state = league();
    state.config.scoring = Scoring::preset("half-ppr").unwrap();
    state.config.value_projection = ValueProjection::Upside;
    for (id, one, two) in [("alpha", 100., 200.), ("beta", 80., 80.)] {
        add(&mut state, id, "one", None, one);
        add(&mut state, id, "two", None, two);
    }
    add(&mut state, "locked", "one", None, 900.);
    let fingerprint = state.config.scoring.fingerprint();
    let entry = state.evidence.last_mut().unwrap();
    entry.stats = None;
    entry.points = Some(900.);
    entry.scoring_fingerprint = Some(fingerprint);
    let board =
        draft_board_comparison(&state, "a", &query(), "ppr", &StrategyRegistry::default()).unwrap();
    assert_eq!(row(&board, "alpha").upside_points, Some(87.5));
    assert_eq!(row(&board, "alpha").reference_upside_points, Some(175.));
    assert_eq!(row(&board, "alpha").reference_projected_points, Some(150.));
    assert_eq!(row(&board, "locked").reference_upside_points, None);
    assert_eq!(board.reference_vor_baselines[0].points, Some(80.));
}

#[test]
fn value_config_defaults_roundtrip_and_validates_bounds() {
    let mut config: LeagueConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(config.value_projection, ValueProjection::Average);
    assert_eq!(config.upside_optimism, 0.5);
    assert!(config.show_upside);
    for optimism in [-0.1, 1.1, f64::NAN, f64::INFINITY] {
        config.upside_optimism = optimism;
        assert!(engine::validate_config(&config).is_err());
    }
    config.upside_optimism = 0.5;
    for source in ["".to_owned(), " ".into(), "s".repeat(257)] {
        config.value_projection = ValueProjection::Source(source);
        assert!(engine::validate_config(&config).is_err());
    }
    config.value_projection = ValueProjection::Source("provider".into());
    assert!(engine::validate_config(&config).is_ok());
    assert_eq!(
        serde_json::to_value(&config.value_projection).unwrap(),
        serde_json::json!({"source":"provider"})
    );
    assert_eq!(
        serde_json::from_value::<LeagueConfig>(serde_json::to_value(&config).unwrap()).unwrap(),
        config
    );
}

#[test]
fn season_upside_does_not_compound_opposing_weekly_source_highs() {
    let mut state = league();
    state.config.value_projection = ValueProjection::Upside;
    state.config.upside_optimism = 1.;
    for (source, first, second) in [("one", 100., 0.), ("two", 0., 100.)] {
        add(&mut state, "alpha", source, Some(1), first);
        add(&mut state, "alpha", source, Some(2), second);
    }
    let board = draft_board(&state, "a", &query()).unwrap();
    assert_eq!(row(&board, "alpha").upside_points, Some(100.));
    assert_eq!(score(&board, "alpha", "roster_marginal"), Some(100.));
    assert_eq!(board.meta.lineup_basis, "season_total_proxy");
    let weekly = draft_board(
        &state,
        "a",
        &Query {
            week: Some(1),
            ..query()
        },
    )
    .unwrap();
    assert_eq!(score(&weekly, "alpha", "roster_marginal"), Some(100.));
}
