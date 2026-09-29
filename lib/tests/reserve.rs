use fff::*;

fn apply(db: &mut Database, action: Action) -> Result<LeagueState> {
    engine::apply(
        db,
        CommandRequest {
            id: format!("reserve-{}", db.state.revision + 1),
            expected_revision: Some(db.state.revision),
            effective_at: 100,
            source: "test".into(),
            reason: None,
            action,
        },
        100,
    )
}

fn add(team: &str, player: &str) -> Action {
    Action::Add {
        team: team.into(),
        player: player.into(),
        slot: None,
        source: "test".into(),
    }
}

fn reserve(team: &str, player: &str, reserve: bool) -> Action {
    Action::SetReserve {
        team: team.into(),
        player: player.into(),
        reserve,
    }
}

fn fixture() -> Database {
    let mut db = Database::default();
    let config = LeagueConfig {
        teams: ["a", "b"]
            .into_iter()
            .map(|id| Team {
                id: id.into(),
                name: id.into(),
            })
            .collect(),
        starters: vec![Slot {
            id: "rb".into(),
            positions: vec!["RB".into()],
        }],
        bench_slots: 0,
        draft_order: vec!["a".into(), "b".into()],
        reserve_slots: 1,
        ..Default::default()
    };
    apply(&mut db, Action::Configure { config }).unwrap();
    let players = ["active", "injured", "free", "other"]
        .into_iter()
        .map(|id| Player {
            id: id.into(),
            name: id.into(),
            nfl_team: "TEST".into(),
            number: None,
            position: "RB".into(),
            bye_week: None,
            status: "active".into(),
            status_week: None,
        })
        .collect();
    let evidence = [
        ("active", 20.),
        ("injured", 100.),
        ("free", 30.),
        ("other", 10.),
    ]
    .into_iter()
    .map(|(id, points)| Evidence {
        player_id: id.into(),
        season: 2026,
        week: Some(4),
        kind: EvidenceKind::Projection,
        source: "test".into(),
        known_at: 1,
        effective_at: 1,
        points: Some(points),
        stats: None,
        opportunity: None,
        withdrawn: false,
        scoring_fingerprint: None,
        unavailable_stats: vec![],
        estimated_stats: vec![],
    })
    .collect();
    apply(&mut db, Action::Import { players, evidence }).unwrap();
    apply(&mut db, add("a", "active")).unwrap();
    apply(
        &mut db,
        Action::Batch {
            actions: vec![add("a", "injured"), reserve("a", "injured", true)],
        },
    )
    .unwrap();
    db
}

fn query() -> Query {
    Query {
        season: 2026,
        week: Some(4),
        as_of: 100,
    }
}

#[test]
fn reserve_keeps_ownership_and_replay_without_consuming_active_capacity() {
    let mut db = fixture();
    assert_eq!(db.state.rosters.len(), 2);
    assert!(
        db.state
            .rosters
            .iter()
            .find(|r| r.player_id == "injured")
            .unwrap()
            .reserve
    );
    assert!(engine::issues(&db.state).is_empty());
    assert_eq!(engine::snapshot(&db, 100).unwrap(), db.state);
    let before = db.clone();
    assert!(apply(&mut db, add("b", "injured")).is_err());
    assert_eq!(db, before);
    assert!(apply(
        &mut db,
        Action::Batch {
            actions: vec![add("a", "free"), reserve("a", "free", true)]
        }
    )
    .is_err());
    assert_eq!(db, before);
}

#[test]
fn reserve_activation_and_slot_assignment_enforce_final_capacity_atomically() {
    let mut db = fixture();
    let before = db.clone();
    assert!(apply(&mut db, reserve("a", "injured", false)).is_err());
    assert_eq!(db, before);
    assert!(apply(
        &mut db,
        Action::SetSlot {
            team: "a".into(),
            player: "injured".into(),
            slot: Some("rb".into())
        }
    )
    .is_err());
    assert_eq!(db, before);
    apply(
        &mut db,
        Action::Batch {
            actions: vec![
                Action::Drop {
                    team: "a".into(),
                    player: "active".into(),
                },
                reserve("a", "injured", false),
                Action::SetSlot {
                    team: "a".into(),
                    player: "injured".into(),
                    slot: Some("rb".into()),
                },
            ],
        },
    )
    .unwrap();
    assert!(!db.state.rosters[0].reserve);
    assert_eq!(db.state.rosters[0].slot.as_deref(), Some("rb"));
    apply(&mut db, reserve("a", "injured", true)).unwrap();
    assert_eq!(db.state.rosters[0].slot, None);
}

#[test]
fn reserve_player_with_high_forecast_cannot_start_or_be_claimed_as_free() {
    let mut db = fixture();
    let ids = db
        .state
        .rosters
        .iter()
        .map(|r| r.player_id.clone())
        .collect::<Vec<_>>();
    let lineup = analysis::optimize_lineup(&db.state, &ids, &query(), 4).unwrap();
    assert_eq!(lineup.projected_points, 20.);
    let decisions = inseason::decisions(&db.state, "a", &query()).unwrap();
    let injured = decisions
        .players
        .iter()
        .find(|p| p.player_id == "injured")
        .unwrap();
    assert_eq!(injured.owner.as_deref(), Some("a"));
    assert!(!injured.starter);
    assert!(injured.bench_cover.is_empty());
    let candidates = analysis::waiver_candidates(&db.state, "a", &query(), 100).unwrap();
    assert!(candidates
        .iter()
        .all(|c| c.add != "injured" && c.drop.as_deref() != Some("injured")));
    let free = candidates.iter().find(|c| c.add == "free").unwrap();
    assert_eq!(free.drop.as_deref(), Some("active"));
    apply(
        &mut db,
        Action::Drop {
            team: "a".into(),
            player: "active".into(),
        },
    )
    .unwrap();
    let candidates = analysis::waiver_candidates(&db.state, "a", &query(), 100).unwrap();
    assert_eq!(
        candidates.iter().find(|c| c.add == "free").unwrap().drop,
        None
    );
}

#[test]
fn transfers_preserve_reserve_placement_and_validate_recipient_reserve_capacity() {
    let mut db = fixture();
    apply(&mut db, add("b", "other")).unwrap();
    let transfer = Transfer {
        player: "injured".into(),
        from: "a".into(),
        to: "b".into(),
    };
    assert!(
        analysis::evaluate_trade(&db.state, std::slice::from_ref(&transfer), &query()).is_err()
    );
    apply(
        &mut db,
        Action::Trade {
            transfers: vec![transfer],
        },
    )
    .unwrap();
    let entry = db
        .state
        .rosters
        .iter()
        .find(|r| r.player_id == "injured")
        .unwrap();
    assert_eq!(entry.team_id, "b");
    assert!(entry.reserve);
    apply(
        &mut db,
        Action::Batch {
            actions: vec![add("a", "free"), reserve("a", "free", true)],
        },
    )
    .unwrap();
    let before = db.clone();
    assert!(apply(
        &mut db,
        Action::Trade {
            transfers: vec![Transfer {
                player: "free".into(),
                from: "a".into(),
                to: "b".into()
            }]
        }
    )
    .is_err());
    assert_eq!(db, before);
}

#[test]
fn active_trade_analysis_does_not_drop_or_count_existing_reserves() {
    let mut db = fixture();
    apply(&mut db, add("b", "other")).unwrap();
    let report = analysis::evaluate_trade(
        &db.state,
        &[Transfer {
            player: "other".into(),
            from: "b".into(),
            to: "a".into(),
        }],
        &query(),
    )
    .unwrap();
    let team = report.teams.iter().find(|t| t.team_id == "a").unwrap();
    assert_eq!(team.before_points, 20.);
    assert_eq!(team.after_points, 20.);
    assert_eq!(team.required_drops, vec!["other"]);
}
