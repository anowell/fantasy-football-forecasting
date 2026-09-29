use fff::{analysis::*, *};

fn fixture(rows: &[(&str, &str, bool, f64, f64)]) -> LeagueState {
    let mut state = LeagueState::default();
    state.config.starters = vec![Slot {
        id: "RB".into(),
        positions: vec!["RB".into()],
    }];
    state.config.bench_slots = 0;
    state.config.teams = vec![Team {
        id: "a".into(),
        name: "a".into(),
    }];
    for (id, position, rostered, first, second) in rows {
        state.players.insert(
            (*id).into(),
            Player {
                status_week: None,
                id: (*id).into(),
                name: (*id).into(),
                nfl_team: "TEST".into(),
                number: None,
                position: (*position).into(),
                bye_week: None,
                status: "active".into(),
            },
        );
        if *rostered {
            state.rosters.push(RosterEntry {
                reserve: false,
                player_id: (*id).into(),
                team_id: "a".into(),
                slot: None,
                acquired_at: 1,
                source: "test".into(),
                draft_pick: None,
            });
        }
        for (week, points) in [(1, first), (2, second)] {
            state.evidence.push(Evidence {
                withdrawn: false,
                player_id: (*id).into(),
                season: 2026,
                week: Some(week),
                kind: EvidenceKind::Projection,
                source: "test".into(),
                known_at: 1,
                effective_at: 1,
                points: Some(*points),
                stats: None,
                opportunity: None,
                unavailable_stats: vec![],
                estimated_stats: vec![],
                scoring_fingerprint: None,
            });
        }
    }
    state
}

fn query() -> Query {
    Query {
        season: 2026,
        week: Some(1),
        as_of: 10,
    }
}
fn options(horizon: WaiverHorizon) -> WaiverOptions {
    WaiverOptions {
        through_week: 2,
        horizon,
        optimism: 0.,
        limit: 30,
        projection_source: None,
    }
}

#[test]
fn horizon_ranking_preserves_required_drop_cost_and_opposite_weekly_gains() {
    let state = fixture(&[
        ("owned", "RB", true, 10., 10.),
        ("now", "RB", false, 20., 1.),
        ("later", "RB", false, 5., 30.),
    ]);
    let weekly = waiver_outlook(&state, "a", &query(), &options(WaiverHorizon::Week)).unwrap();
    assert_eq!(weekly.candidates[0].add, "now");
    assert_eq!(weekly.candidates[0].drop.as_deref(), Some("owned"));
    assert_eq!(weekly.candidates[0].this_week_gain, Some(10.));
    assert_eq!(weekly.candidates[0].later_weeks_gain, Some(-9.));
    assert_eq!(weekly.candidates[0].remaining_gain, Some(1.));
    let remaining =
        waiver_outlook(&state, "a", &query(), &options(WaiverHorizon::Remaining)).unwrap();
    assert_eq!(remaining.candidates[0].add, "later");
    assert_eq!(remaining.candidates[0].this_week_gain, Some(-5.));
    assert_eq!(remaining.candidates[0].remaining_gain, Some(15.));
}

#[test]
fn week_ties_preserve_future_starter_instead_of_arbitrary_drop() {
    let mut state = fixture(&[
        ("a_future", "RB", true, 0., 30.),
        ("b_starter", "RB", true, 20., 15.),
        ("z_kicker", "K", true, 1., 1.),
        ("new_kicker", "K", false, 10., 10.),
    ]);
    state.config.starters.push(Slot {
        id: "K".into(),
        positions: vec!["K".into()],
    });
    state.config.bench_slots = 1;
    let report = waiver_outlook(&state, "a", &query(), &options(WaiverHorizon::Week)).unwrap();
    assert_eq!(report.candidates[0].drop.as_deref(), Some("z_kicker"));
    assert_eq!(report.candidates[0].remaining_gain, Some(18.));
}

#[test]
fn optimism_reranks_provider_disagreement_without_changing_mean_comparison() {
    let mut state = fixture(&[
        ("owned", "RB", true, 10., 10.),
        ("steady", "RB", false, 15., 15.),
        ("uncertain", "RB", false, 1., 1.),
    ]);
    let mut high = state
        .evidence
        .iter()
        .find(|entry| entry.player_id == "uncertain")
        .unwrap()
        .clone();
    high.source = "other".into();
    high.points = Some(25.);
    state.evidence.push(high);
    let mut opts = options(WaiverHorizon::Week);
    let mean = waiver_outlook(&state, "a", &query(), &opts).unwrap();
    assert_eq!(mean.candidates[0].add, "steady");
    opts.optimism = 1.;
    let upside = waiver_outlook(&state, "a", &query(), &opts).unwrap();
    assert_eq!(upside.candidates[0].add, "uncertain");
    assert_eq!(upside.candidates[0].this_week_gain, Some(15.));
    assert_eq!(upside.candidates[0].mean_this_week_gain, Some(3.));
}

#[test]
fn sparse_evidence_stays_unknown_and_obeys_source_and_time_cutoffs() {
    let mut state = fixture(&[
        ("owned", "RB", true, 10., 10.),
        ("candidate", "RB", false, 20., 30.),
    ]);
    for entry in &mut state.evidence {
        if entry.player_id == "candidate" && entry.week == Some(2) {
            entry.known_at = 20;
        }
    }
    let mut seasonal = state.evidence.last().unwrap().clone();
    seasonal.week = None;
    seasonal.known_at = 1;
    seasonal.points = Some(999.);
    state.evidence.push(seasonal);
    let opts = options(WaiverHorizon::Remaining);
    let report = waiver_outlook(&state, "a", &query(), &opts).unwrap();
    assert_eq!(report.candidates[0].weekly[1].gain, None);
    assert_eq!(report.candidates[0].remaining_gain, None);
    assert_eq!(report.candidates[0].known_remaining_gain, 10.);
    assert_eq!(report.candidates[0].covered_weeks, 1);
    let later = waiver_outlook(
        &state,
        "a",
        &Query {
            as_of: 20,
            ..query()
        },
        &opts,
    )
    .unwrap();
    assert_eq!(later.candidates[0].remaining_gain, Some(30.));
    let filtered = waiver_outlook(
        &state,
        "a",
        &query(),
        &WaiverOptions {
            projection_source: Some("missing".into()),
            ..opts
        },
    )
    .unwrap();
    assert!(filtered.candidates.is_empty());
}

#[test]
fn unchanged_missing_dst_does_not_hide_kicker_gain_but_partial_candidates_are_excluded() {
    let mut state = fixture(&[
        ("rb", "RB", true, 20., 20.),
        ("old_k", "K", true, 1., 1.),
        ("new_k", "K", false, 10., 10.),
        ("partial_k", "K", false, 50., 50.),
        ("dst", "DST", true, 20., 20.),
        ("partial_dst", "DST", false, 80., 80.),
    ]);
    state.config.starters.extend([
        Slot {
            id: "K".into(),
            positions: vec!["K".into()],
        },
        Slot {
            id: "DST".into(),
            positions: vec!["DST".into()],
        },
    ]);
    for entry in &mut state.evidence {
        if entry.player_id.contains("dst") {
            entry.estimated_stats.push("points_allowed_0".into());
        }
        if entry.player_id == "partial_k" {
            entry.estimated_stats.push("field_goals_0_39".into());
        }
    }
    let report = waiver_outlook(&state, "a", &query(), &options(WaiverHorizon::Week)).unwrap();
    assert_eq!(report.candidates.len(), 1);
    assert_eq!(report.candidates[0].add, "new_k");
    assert_eq!(report.candidates[0].drop.as_deref(), Some("old_k"));
    assert_eq!(report.candidates[0].remaining_gain, Some(18.));
}

#[test]
fn cached_addition_matches_full_flex_lineups_with_byes_and_negative_scores() {
    let mut state = fixture(&[
        ("rb", "RB", true, 10., 20.),
        ("wr", "WR", true, 15., 15.),
        ("te", "TE", true, -2., -1.),
        ("bench", "RB", true, 3., 30.),
        ("new_wr", "WR", false, 40., 35.),
        ("new_te", "TE", false, 30., 40.),
    ]);
    state.config.starters.extend([
        Slot {
            id: "WR".into(),
            positions: vec!["WR".into()],
        },
        Slot {
            id: "TE".into(),
            positions: vec!["TE".into()],
        },
        Slot {
            id: "FLEX".into(),
            positions: vec!["RB".into(), "WR".into(), "TE".into()],
        },
    ]);
    state.players.get_mut("rb").unwrap().bye_week = Some(1);
    state
        .evidence
        .retain(|entry| !(entry.player_id == "rb" && entry.week == Some(1)));
    let report = waiver_outlook(&state, "a", &query(), &options(WaiverHorizon::Remaining)).unwrap();
    assert_eq!(
        report
            .candidates
            .iter()
            .map(|candidate| &candidate.add)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        2
    );
    let before: Vec<_> = state
        .rosters
        .iter()
        .map(|entry| entry.player_id.clone())
        .collect();
    for candidate in report.candidates {
        let mut after: Vec<_> = before
            .iter()
            .filter(|id| Some(*id) != candidate.drop.as_ref())
            .cloned()
            .collect();
        after.push(candidate.add);
        for weekly in candidate.weekly {
            let query = Query {
                week: Some(weekly.week),
                ..query()
            };
            let expected = optimize_lineup(&state, &after, &query, weekly.week)
                .unwrap()
                .projected_points
                - optimize_lineup(&state, &before, &query, weekly.week)
                    .unwrap()
                    .projected_points;
            assert_eq!(weekly.gain, Some(expected));
        }
    }
}

#[test]
fn includes_meaningful_same_position_drop_alongside_best_package_without_duplicates() {
    let mut state = fixture(&[
        ("starter", "RB", true, 20., 20.),
        ("bench", "RB", true, 10., 10.),
        ("old_k", "K", true, 10., 5.),
        ("new_k", "K", false, 0., 20.),
    ]);
    state.config.starters.push(Slot {
        id: "K".into(),
        positions: vec!["K".into()],
    });
    state.config.bench_slots = 1;
    state.players.get_mut("new_k").unwrap().bye_week = Some(1);
    let report = waiver_outlook(&state, "a", &query(), &options(WaiverHorizon::Remaining)).unwrap();
    assert_eq!(report.candidates.len(), 2);
    assert_eq!(report.candidates[0].drop.as_deref(), Some("bench"));
    assert_eq!(report.candidates[0].remaining_gain, Some(15.));
    assert_eq!(report.candidates[1].drop.as_deref(), Some("old_k"));
    assert_eq!(report.candidates[1].this_week_gain, Some(-10.));
    assert_eq!(report.candidates[1].remaining_gain, Some(5.));
    let limited = waiver_outlook(
        &state,
        "a",
        &query(),
        &WaiverOptions {
            limit: 1,
            ..options(WaiverHorizon::Remaining)
        },
    )
    .unwrap();
    assert_eq!(limited.candidates.len(), 1);
    assert_eq!(limited.candidates[0].drop.as_deref(), Some("bench"));
    state.players.get_mut("new_k").unwrap().bye_week = None;
    for entry in &mut state.evidence {
        if entry.player_id == "new_k" {
            entry.points = Some(30.);
        }
        if entry.player_id == "bench" && entry.week == Some(2) {
            entry.points = Some(30.);
        }
    }
    let report = waiver_outlook(&state, "a", &query(), &options(WaiverHorizon::Remaining)).unwrap();
    assert_eq!(report.candidates.len(), 1);
    assert_eq!(report.candidates[0].drop.as_deref(), Some("old_k"));
}
