use fff::{inseason, *};

fn fixture() -> LeagueState {
    let mut state = LeagueState::default();
    state.config.teams = vec![Team {
        id: "a".into(),
        name: "Ant".into(),
    }];
    state.config.starters = vec![Slot {
        id: "rb".into(),
        positions: vec!["RB".into()],
    }];
    state.config.bench_slots = 2;
    for id in ["starter", "cover", "depth"] {
        state.players.insert(
            id.into(),
            Player {
                id: id.into(),
                name: id.into(),
                nfl_team: "TEST".into(),
                position: "RB".into(),
                number: None,
                bye_week: None,
                status: "active".into(),
                status_week: None,
            },
        );
        state.rosters.push(RosterEntry {
            reserve: false,
            player_id: id.into(),
            team_id: "a".into(),
            slot: None,
            acquired_at: 1,
            source: "test".into(),
            draft_pick: None,
        });
    }
    state
}

fn evidence(id: &str, week: u8, kind: EvidenceKind, points: f64, time: i64) -> Evidence {
    Evidence {
        player_id: id.into(),
        season: 2026,
        week: Some(week),
        kind,
        source: "alpha".into(),
        known_at: time,
        effective_at: time,
        points: Some(points),
        stats: None,
        opportunity: None,
        withdrawn: false,
        scoring_fingerprint: None,
        unavailable_stats: vec![],
        estimated_stats: vec![],
    }
}

fn query() -> Query {
    Query {
        season: 2026,
        week: Some(4),
        as_of: 100,
    }
}

fn row<'a>(report: &'a inseason::Decisions, id: &str) -> &'a inseason::PlayerDecision {
    report.players.iter().find(|p| p.player_id == id).unwrap()
}

#[test]
fn observed_zero_is_a_game_but_missing_and_future_actuals_are_not() {
    let mut state = fixture();
    state
        .evidence
        .push(evidence("starter", 1, EvidenceKind::Actual, 0., 1));
    state
        .evidence
        .push(evidence("starter", 2, EvidenceKind::Actual, 12., 1));
    state
        .evidence
        .push(evidence("starter", 2, EvidenceKind::Actual, 90., 101));
    let mut not_effective = evidence("starter", 3, EvidenceKind::Actual, 80., 1);
    not_effective.effective_at = 101;
    state.evidence.push(not_effective);
    state
        .evidence
        .push(evidence("starter", 4, EvidenceKind::Actual, 70., 1));
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    let player = row(&report, "starter");
    assert_eq!(player.games_observed, 2);
    assert_eq!(player.recent_average, Some(6.));
    assert_eq!(
        player
            .observations
            .iter()
            .map(|o| (o.week, o.points))
            .collect::<Vec<_>>(),
        vec![(1, Some(0.)), (2, Some(12.)), (3, None)]
    );
    let no_games = row(&report, "cover");
    assert_eq!(no_games.recent_average, None);
    assert_eq!(no_games.games_observed, 0);
    assert_eq!(no_games.projected, None);
}

#[test]
fn withdrawn_latest_source_never_resurrects_its_previous_forecast() {
    let mut state = fixture();
    state
        .evidence
        .push(evidence("starter", 4, EvidenceKind::Projection, 30., 1));
    let mut withdrawn = evidence("starter", 4, EvidenceKind::Projection, 30., 2);
    withdrawn.withdrawn = true;
    withdrawn.points = None;
    state.evidence.push(withdrawn);
    let mut other = evidence("starter", 4, EvidenceKind::Projection, 10., 1);
    other.source = "beta".into();
    state.evidence.push(other);
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    let player = row(&report, "starter");
    assert_eq!(player.projected, Some(10.));
    let removed = player
        .forecasts
        .iter()
        .find(|f| f.source == "alpha")
        .unwrap();
    assert!(removed.withdrawn);
    assert_eq!(removed.points, None);
    assert_eq!(removed.change, None);
    state.config.projection_columns = Some(vec!["alpha".into()]);
    let only_withdrawn = inseason::decisions(&state, "a", &query()).unwrap();
    assert_eq!(row(&only_withdrawn, "starter").projected, None);
}

#[test]
fn forecast_revision_compares_same_source_and_target_week_not_actual_error() {
    let mut state = fixture();
    state.config.projection_columns = Some(vec!["alpha".into(), "beta".into()]);
    for (week, points, time) in [(4, 10., 1), (4, 14., 2), (3, 90., 3), (4, 100., 101)] {
        state.evidence.push(evidence(
            "starter",
            week,
            EvidenceKind::Projection,
            points,
            time,
        ));
    }
    let mut beta = evidence("starter", 4, EvidenceKind::Projection, 20., 2);
    beta.source = "beta".into();
    state.evidence.push(beta);
    let mut excluded = evidence("starter", 4, EvidenceKind::Projection, 500., 2);
    excluded.source = "unselected".into();
    state.evidence.push(excluded);
    let mut not_effective = evidence("starter", 4, EvidenceKind::Projection, 999., 99);
    not_effective.effective_at = 101;
    state.evidence.push(not_effective);
    state
        .evidence
        .push(evidence("starter", 3, EvidenceKind::Actual, 1., 3));
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    let player = row(&report, "starter");
    assert_eq!(player.projected, Some(17.));
    assert_eq!(player.forecast_change, Some(4.));
    assert_eq!(player.recent_average, Some(1.));
    assert_eq!(player.forecasts.len(), 2);
    assert_eq!(
        player
            .forecasts
            .iter()
            .find(|f| f.source == "beta")
            .unwrap()
            .change,
        None
    );
}

#[test]
fn bench_cover_is_increment_over_next_backup_not_full_bench_score() {
    let mut state = fixture();
    for (id, points) in [("starter", 20.), ("cover", 12.), ("depth", 5.)] {
        state
            .evidence
            .push(evidence(id, 4, EvidenceKind::Projection, points, 1));
    }
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    assert!(row(&report, "starter").starter);
    assert!(!row(&report, "cover").starter);
    assert_eq!(row(&report, "cover").injury_replacement_gain, Some(7.));
    assert_eq!(row(&report, "cover").bench_cover.len(), 1);
    assert_eq!(
        row(&report, "cover").bench_cover[0].unavailable_player_id,
        "starter"
    );
    assert_eq!(row(&report, "cover").bench_cover[0].gain, 7.);
    assert_eq!(row(&report, "depth").injury_replacement_gain, Some(0.));
    assert_eq!(row(&report, "starter").injury_replacement_gain, None);

    state.config.starters.push(Slot {
        id: "flex".into(),
        positions: vec!["RB".into(), "WR".into()],
    });
    state.players.get_mut("depth").unwrap().position = "WR".into();
    let mut receiver = state.players["depth"].clone();
    receiver.id = "receiver".into();
    receiver.name = "receiver".into();
    state.players.insert(receiver.id.clone(), receiver);
    let mut owned = state.rosters[0].clone();
    owned.player_id = "receiver".into();
    state.rosters.push(owned);
    state
        .evidence
        .push(evidence("receiver", 4, EvidenceKind::Projection, 30., 1));
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    let cover = row(&report, "cover");
    let scenarios: std::collections::BTreeMap<_, _> = cover
        .bench_cover
        .iter()
        .map(|s| (s.unavailable_player_id.as_str(), s.gain))
        .collect();
    assert_eq!(scenarios["starter"], 12.);
    assert_eq!(scenarios["receiver"], 7.);
    assert_eq!(cover.injury_replacement_gain, Some(12.));
}

#[test]
fn opportunity_change_needs_latest_observation_and_uses_prior_observed_games() {
    let mut state = fixture();
    let mut first = evidence("starter", 1, EvidenceKind::Actual, 40., 1);
    first.opportunity = Some(20.);
    state.evidence.push(first);
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    assert_eq!(row(&report, "starter").opportunity_change, None);
    let mut last = evidence("starter", 3, EvidenceKind::Actual, 1., 1);
    last.opportunity = Some(25.);
    state.evidence.push(last);
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    assert_eq!(row(&report, "starter").opportunity_change, Some(5.));
}

#[test]
fn default_week_follows_latest_known_actual_not_latest_projection() {
    let mut state = fixture();
    let default_query = Query {
        week: None,
        ..query()
    };
    assert_eq!(
        inseason::decisions(&state, "a", &default_query)
            .unwrap()
            .week,
        1
    );
    state
        .evidence
        .push(evidence("starter", 3, EvidenceKind::Actual, 1., 1));
    state
        .evidence
        .push(evidence("starter", 18, EvidenceKind::Projection, 20., 1));
    state
        .evidence
        .push(evidence("starter", 9, EvidenceKind::Actual, 30., 101));
    let mut next_season = evidence("starter", 12, EvidenceKind::Actual, 40., 1);
    next_season.season = 2027;
    state.evidence.push(next_season);
    assert_eq!(
        inseason::decisions(&state, "a", &default_query)
            .unwrap()
            .week,
        4
    );
    assert!(inseason::decisions(
        &state,
        "a",
        &Query {
            week: Some(0),
            ..query()
        }
    )
    .is_err());
    assert!(inseason::decisions(
        &state,
        "a",
        &Query {
            week: Some(19),
            ..query()
        }
    )
    .is_err());
}

#[test]
fn prior_week_inactive_status_does_not_exclude_next_week_starter() {
    let mut state = fixture();
    let player = state.players.get_mut("starter").unwrap();
    player.status = "inactive".into();
    player.status_week = Some(3);
    for week in [3, 4] {
        state
            .evidence
            .push(evidence("starter", week, EvidenceKind::Projection, 20., 1));
        state
            .evidence
            .push(evidence("cover", week, EvidenceKind::Projection, 12., 1));
    }
    let third = inseason::decisions(
        &state,
        "a",
        &Query {
            week: Some(3),
            ..query()
        },
    )
    .unwrap();
    assert!(!row(&third, "starter").starter);
    assert!(row(&third, "cover").starter);
    let fourth = inseason::decisions(&state, "a", &query()).unwrap();
    assert!(row(&fourth, "starter").starter);
    assert!(!row(&fourth, "cover").starter);
    assert!(inseason::decisions(&state, "unknown", &query()).is_err());
}

#[test]
fn missing_required_special_teams_buckets_remain_unknown() {
    for (position, field, stats) in [
        (
            "DST",
            "points_allowed_14_20",
            StatLine {
                defensive_sacks: 3.,
                ..Default::default()
            },
        ),
        (
            "K",
            "field_goals_50_plus",
            StatLine {
                extra_points: 3.,
                ..Default::default()
            },
        ),
    ] {
        let mut state = fixture();
        state.players.get_mut("starter").unwrap().position = position.into();
        state.config.starters[0].positions = vec![position.into()];
        let mut incomplete = evidence("starter", 4, EvidenceKind::Projection, 0., 1);
        incomplete.points = None;
        incomplete.stats = Some(stats);
        incomplete.estimated_stats = vec![field.into()];
        state.evidence.push(incomplete);
        let report = inseason::decisions(&state, "a", &query()).unwrap();
        assert_eq!(row(&report, "starter").projected, None);
        assert!(!row(&report, "starter").starter);
        let team = fff::analysis::team_analysis(&state, "a", &query()).unwrap();
        assert!(!team.lineups[0].complete);
        assert_eq!(
            team.players
                .iter()
                .find(|p| p.player.id == "starter")
                .unwrap()
                .projected_points,
            None
        );
    }
}

#[test]
fn weekly_contribution_shows_bye_starts_and_keeps_missing_future_unknown() {
    let mut state = fixture();
    state.players.get_mut("starter").unwrap().bye_week = Some(5);
    state.rosters[0].slot = Some("rb".into());
    for (id, points) in [("starter", 20.), ("cover", 12.), ("depth", 5.)] {
        state
            .evidence
            .push(evidence(id, 4, EvidenceKind::Projection, points, 1));
        if id != "starter" {
            state
                .evidence
                .push(evidence(id, 5, EvidenceKind::Projection, points, 1));
        }
    }
    let report = inseason::decisions(&state, "a", &query()).unwrap();
    let cover = row(&report, "cover");
    let now = &cover.weekly_contributions[0];
    assert_eq!(now.projected, Some(12.));
    assert_eq!(now.starts, Some(false));
    assert_eq!(now.contribution, Some(0.));
    let bye = &cover.weekly_contributions[1];
    assert_eq!(bye.week, 5);
    assert_eq!(bye.starts, Some(true));
    assert_eq!(bye.contribution, Some(7.));
    assert_eq!(bye.bye_cover_for, vec!["starter"]);
    assert_eq!(cover.weekly_contributions[2].starts, None);
    assert_eq!(cover.weekly_contributions[2].contribution, None);
    assert_eq!(row(&report, "starter").recorded_slot.as_deref(), Some("rb"));
}
