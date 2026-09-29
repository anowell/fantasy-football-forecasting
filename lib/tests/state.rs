use fff::*;

fn command(id: &str, action: Action) -> CommandRequest {
    CommandRequest {
        id: id.into(),
        expected_revision: None,
        effective_at: demo::DEMO_TIME,
        source: "test".into(),
        reason: None,
        action,
    }
}
fn run(db: &mut Database, id: &str, action: Action) -> Result<LeagueState> {
    engine::apply(db, command(id, action), demo::DEMO_TIME)
}
fn draft(team: &str, player: &str, pick: Option<u32>) -> Action {
    Action::Draft {
        team: team.into(),
        player: player.into(),
        pick,
    }
}

#[test]
fn commands_are_atomic_idempotent_and_revision_checked() {
    let mut db = demo::database();
    let before = db.clone();
    assert!(run(&mut db, "wrong", draft("t2", "demo-0000", None)).is_err());
    assert_eq!(db, before);
    let request = command("pick", draft("brc", "demo-0000", None));
    engine::apply(&mut db, request.clone(), demo::DEMO_TIME).unwrap();
    let once = db.clone();
    engine::apply(&mut db, request.clone(), demo::DEMO_TIME).unwrap();
    assert_eq!(db, once);
    let mut changed = request;
    changed.action = draft("t2", "demo-0001", None);
    assert!(engine::apply(&mut db, changed, demo::DEMO_TIME).is_err());
    let mut stale = command("stale", draft("t2", "demo-0001", None));
    stale.expected_revision = Some(0);
    assert!(matches!(
        engine::apply(&mut db, stale, demo::DEMO_TIME),
        Err(Error::Conflict { .. })
    ));
}

#[test]
fn snake_draft_and_missing_pick_repairs_preserve_explicit_positions() {
    let mut db = demo::database();
    for (i, team) in ["brc", "t2", "t3", "t4", "t4", "t3", "t2", "brc"]
        .iter()
        .enumerate()
    {
        run(
            &mut db,
            &format!("p{i}"),
            draft(team, &format!("demo-{i:04}"), None),
        )
        .unwrap();
    }
    assert_eq!(engine::next_pick(&db.state).unwrap().team_id, "brc");
    let mut config = db.state.config.clone();
    config.draft_locked = false;
    run(&mut db, "unlock", Action::Configure { config }).unwrap();
    run(&mut db, "gap", draft("t4", "demo-0010", Some(11))).unwrap();
    assert!(engine::issues(&db.state)
        .iter()
        .any(|i| i.contains("Missing draft pick 9")));
    run(
        &mut db,
        "repair",
        Action::CorrectPick {
            pick: 9,
            team: "brc".into(),
            player: "demo-0009".into(),
        },
    )
    .unwrap();
    assert_eq!(
        db.state
            .draft
            .iter()
            .find(|p| p.pick == 11)
            .unwrap()
            .player_id,
        "demo-0010"
    );
    run(
        &mut db,
        "move",
        Action::CorrectPick {
            pick: 10,
            team: "t2".into(),
            player: "demo-0010".into(),
        },
    )
    .unwrap();
    assert!(!db.state.draft.iter().any(|p| p.pick == 11));
    assert_eq!(
        db.state
            .rosters
            .iter()
            .filter(|r| r.player_id == "demo-0010")
            .count(),
        1
    );
}

#[test]
fn three_way_trade_validates_before_any_transfer() {
    let mut db = demo::database();
    for (i, team) in ["brc", "t2", "t3"].iter().enumerate() {
        run(
            &mut db,
            &format!("p{i}"),
            draft(team, &format!("demo-{i:04}"), None),
        )
        .unwrap();
    }
    let mut transfers: Vec<_> = [
        ("demo-0000", "brc", "t2"),
        ("demo-0001", "t2", "t3"),
        ("demo-0002", "t3", "brc"),
    ]
    .into_iter()
    .map(|(player, from, to)| Transfer {
        player: player.into(),
        from: from.into(),
        to: to.into(),
    })
    .collect();
    let before = db.clone();
    transfers[2].from = "t4".into();
    assert!(run(
        &mut db,
        "bad",
        Action::Trade {
            transfers: transfers.clone()
        }
    )
    .is_err());
    assert_eq!(db, before);
    transfers[2].from = "t3".into();
    run(&mut db, "trade", Action::Trade { transfers }).unwrap();
    assert_eq!(
        db.state
            .rosters
            .iter()
            .find(|r| r.player_id == "demo-0000")
            .unwrap()
            .team_id,
        "t2"
    );
    assert_eq!(
        db.state
            .rosters
            .iter()
            .find(|r| r.player_id == "demo-0002")
            .unwrap()
            .source,
        "trade"
    );
}

#[test]
fn late_known_transactions_do_not_rewrite_historical_knowledge() {
    let mut db = demo::database();
    let cutoff = demo::DEMO_TIME;
    let before = engine::snapshot(&db, cutoff).unwrap();
    let request = command("late", draft("brc", "demo-0000", None));
    engine::apply(&mut db, request, cutoff + 100).unwrap();
    assert_eq!(engine::snapshot(&db, cutoff).unwrap(), before);
    assert_eq!(
        engine::snapshot(&db, cutoff + 100).unwrap().rosters.len(),
        1
    );
}

#[test]
fn slot_eligibility_and_capacity_are_locked_but_identity_is_always_unique() {
    let mut db = demo::database();
    run(&mut db, "p", draft("brc", "demo-0000", None)).unwrap();
    assert!(run(
        &mut db,
        "slot",
        Action::SetSlot {
            team: "brc".into(),
            player: "demo-0000".into(),
            slot: Some("rb1".into())
        }
    )
    .is_err());
    let mut config = db.state.config.clone();
    config.roster_locked = false;
    run(&mut db, "unlock", Action::Configure { config }).unwrap();
    run(
        &mut db,
        "slot",
        Action::SetSlot {
            team: "brc".into(),
            player: "demo-0000".into(),
            slot: Some("rb1".into()),
        },
    )
    .unwrap();
    assert!(!engine::issues(&db.state).is_empty());
    assert!(run(
        &mut db,
        "duplicate",
        Action::Add {
            team: "t2".into(),
            player: "demo-0000".into(),
            slot: None,
            source: "manual".into()
        }
    )
    .is_err());
}

#[test]
fn aliases_are_current_and_ambiguous_aliases_require_canonical_ids() {
    let mut db = demo::database();
    assert_eq!(
        engine::resolve_player(&db.state, "SEA0").unwrap(),
        "demo-0000"
    );
    let mut duplicate = db.state.players["demo-0000"].clone();
    duplicate.id = "another".into();
    run(
        &mut db,
        "alias",
        Action::Import {
            players: vec![duplicate],
            evidence: vec![],
        },
    )
    .unwrap();
    assert!(engine::resolve_player(&db.state, "sea0").is_err());
    assert_eq!(
        engine::resolve_player(&db.state, "demo-0000").unwrap(),
        "demo-0000"
    );
    assert!(!engine::search(&db.state, "jrd sea qb").is_empty());
}

#[test]
fn persistence_survives_reopen_and_rejects_overwrite() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("league.json");
    let store = store::Store::new(&path);
    store.initialize(demo::database()).unwrap();
    assert!(store.initialize(Database::default()).is_err());
    store
        .execute(command("first", draft("brc", "demo-0000", None)))
        .unwrap();
    assert_eq!(
        store::Store::new(path).read().unwrap().state.rosters.len(),
        1
    );
}

#[test]
fn simultaneous_writers_preserve_every_event() {
    let temp = tempfile::tempdir().unwrap();
    let store = store::Store::new(temp.path().join("league.json"));
    store.initialize(demo::database()).unwrap();
    std::thread::scope(|scope| {
        for i in 0..8 {
            let store = store.clone();
            scope.spawn(move || {
                store
                    .execute(command(
                        &format!("team-{i}"),
                        Action::CreateTeam {
                            id: format!("x{i}"),
                            name: format!("Extra {i}"),
                        },
                    ))
                    .unwrap()
            });
        }
    });
    let db = store.read().unwrap();
    assert_eq!(db.state.config.teams.len(), 12);
    assert_eq!(db.state.revision, 10);
}

#[test]
fn explicit_bonus_counts_do_not_apply_thresholds_to_mean_projections() {
    let scoring = Scoring {
        passing_300_bonus_count: 3.,
        passing_400_bonus_count: 2.,
        ..Scoring::no_ppr()
    };
    let projected = StatLine {
        passing_yards: 300.,
        passing_300_bonus_count: 0.4,
        ..StatLine::default()
    };
    assert!((scoring.score(&projected) - 13.2).abs() < 1e-9);
    let actual = StatLine {
        passing_yards: 400.,
        passing_300_bonus_count: 1.,
        passing_400_bonus_count: 1.,
        two_point_conversions: 2.,
        fumbles_lost: 1.,
        fumble_recovery_tds: 1.,
        ..StatLine::default()
    };
    assert_eq!(scoring.score(&actual), 29.);
}

#[test]
fn invalid_import_cannot_poison_the_next_store_read() {
    let temp = tempfile::tempdir().unwrap();
    let store = store::Store::new(temp.path().join("league.json"));
    let db = demo::database();
    store.initialize(db.clone()).unwrap();
    let mut invalid_player = db.state.players["demo-0000"].clone();
    invalid_player.id = "   ".into();
    assert!(store
        .execute(command(
            "bad-player",
            Action::Import {
                players: vec![invalid_player],
                evidence: vec![]
            }
        ))
        .is_err());
    let mut invalid_evidence = db.state.evidence[0].clone();
    invalid_evidence.season = 0;
    assert!(store
        .execute(command(
            "bad-season",
            Action::Import {
                players: vec![],
                evidence: vec![invalid_evidence]
            }
        ))
        .is_err());
    assert_eq!(store.read().unwrap(), db);
}

#[test]
fn scoring_and_import_commit_together_or_leave_the_database_unchanged() {
    let mut db = demo::database();
    let before = db.clone();
    let mut config = db.state.config.clone();
    config.scoring.field_goals_60_plus = 6.;
    let mut imported = db.state.players.values().next().unwrap().clone();
    imported.id = "new-import".into();
    let make_batch = |players| Action::Batch {
        actions: vec![
            Action::Configure {
                config: config.clone(),
            },
            Action::Import {
                players,
                evidence: vec![],
            },
        ],
    };
    assert!(run(
        &mut db,
        "bad-scoring-import",
        make_batch(vec![imported.clone(), imported.clone()])
    )
    .is_err());
    assert_eq!(db, before);
    run(&mut db, "scoring-import", make_batch(vec![imported])).unwrap();
    assert_eq!(db.state.config.scoring.field_goals_60_plus, 6.);
    assert!(db.state.players.contains_key("new-import"));
    assert_eq!(db.state.revision, before.state.revision + 1);
}
