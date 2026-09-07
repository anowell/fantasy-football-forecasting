use fff::{analysis::*, replay, *};

fn player(id: &str, position: &str) -> Player {
    Player {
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
        player_id: id.into(),
        season: 2026,
        week,
        kind,
        source: "synthetic".into(),
        known_at: time,
        effective_at: time,
        points: Some(points),
        stats: None,
        opportunity: None,
        unavailable_stats: Vec::new(),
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
    let db = historical();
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
    assert_eq!(row.source_projections[0].covered_weeks, 0);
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
fn provider_columns_rescore_stats_report_partial_coverage_and_only_hide_presentation() {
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
    assert_eq!(row.source_projections[1].points, Some(4.));
    assert_eq!(row.source_projections[1].covered_weeks, 1);
    assert_eq!(row.source_projections[1].expected_weeks, 18);
    state.config.projection_columns = Some(vec!["Stat provider".into()]);
    let selected = draft_board(&state, "a", &season).unwrap();
    assert_eq!(selected.visible_projection_sources, ["Stat provider"]);
    let selected_row = selected
        .players
        .iter()
        .find(|row| row.player.id == "rb")
        .unwrap();
    assert_eq!(selected_row.projected_points, row.projected_points);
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
    assert_eq!(row.source_projections[1].expected_weeks, 1);
}
