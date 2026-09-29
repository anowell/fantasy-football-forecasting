use fff::*;

fn apply(db: &mut Database, id: &str, action: Action, at: i64) -> Result<LeagueState> {
    engine::apply(db, request(id, action, at), at)
}
fn request(id: &str, action: Action, at: i64) -> CommandRequest {
    CommandRequest {
        id: id.into(),
        expected_revision: None,
        effective_at: at,
        source: "integrity-test".into(),
        reason: None,
        action,
    }
}
fn setup() -> Database {
    let mut db = Database::default();
    let config = LeagueConfig {
        teams: vec![
            Team {
                id: "a".into(),
                name: "A".into(),
            },
            Team {
                id: "b".into(),
                name: "B".into(),
            },
        ],
        draft_order: vec!["a".into(), "b".into()],
        my_team: Some("a".into()),
        starters: vec![Slot {
            id: "rb".into(),
            positions: vec!["RB".into()],
        }],
        bench_slots: 1,
        ..Default::default()
    };
    apply(&mut db, "config", Action::Configure { config }, 1).unwrap();
    let players = (1..=6)
        .map(|i| Player {
            status_week: None,
            id: format!("p{i}"),
            name: format!("Player {i}"),
            nfl_team: "SEA".into(),
            number: Some(i),
            position: "RB".into(),
            bye_week: None,
            status: "active".into(),
        })
        .collect();
    apply(
        &mut db,
        "players",
        Action::Import {
            players,
            evidence: vec![],
        },
        2,
    )
    .unwrap();
    db
}
fn draft(team: &str, player: &str) -> Action {
    Action::Draft {
        team: team.into(),
        player: player.into(),
        pick: None,
    }
}
fn unlock(db: &mut Database) {
    let mut config = db.state.config.clone();
    config.draft_locked = false;
    apply(db, "unlock", Action::Configure { config }, 20).unwrap();
}

#[test]
fn shorthand_retry_preserves_original_identity_after_reassignment() {
    let mut db = setup();
    let first = request("pick", draft("a", "sea1"), 10);
    engine::apply(&mut db, first.clone(), 10).unwrap();
    let mut changed = db.state.players["p1"].clone();
    changed.number = Some(99);
    let mut successor = db.state.players["p2"].clone();
    successor.number = Some(1);
    apply(
        &mut db,
        "identity-update",
        Action::Import {
            players: vec![changed, successor],
            evidence: vec![],
        },
        11,
    )
    .unwrap();
    let before = db.clone();
    engine::apply(&mut db, first, 12).unwrap();
    assert_eq!(db, before);
    let past = engine::snapshot(&db, 10).unwrap();
    assert_eq!(engine::resolve_player(&past, "sea1").unwrap(), "p1");
    assert_eq!(past.rosters[0].player_id, "p1");
    assert_eq!(engine::resolve_player(&db.state, "sea1").unwrap(), "p2");
}

#[test]
fn draft_correction_cannot_erase_a_later_trade() {
    let mut db = setup();
    apply(&mut db, "pick", draft("a", "p1"), 10).unwrap();
    apply(
        &mut db,
        "trade",
        Action::Trade {
            transfers: vec![Transfer {
                player: "p1".into(),
                from: "a".into(),
                to: "b".into(),
            }],
        },
        15,
    )
    .unwrap();
    unlock(&mut db);
    let before = db.state.rosters.clone();
    let _ = apply(
        &mut db,
        "repair",
        Action::CorrectPick {
            pick: 1,
            team: "a".into(),
            player: "p1".into(),
        },
        21,
    );
    assert_eq!(
        db.state.rosters, before,
        "Correct history or reject the correction; never overwrite later ownership"
    );
}

#[test]
fn draft_correction_cannot_resurrect_a_later_dropped_player() {
    let mut db = setup();
    apply(&mut db, "pick", draft("a", "p1"), 10).unwrap();
    apply(
        &mut db,
        "drop",
        Action::Drop {
            team: "a".into(),
            player: "p1".into(),
        },
        15,
    )
    .unwrap();
    unlock(&mut db);
    let _ = apply(
        &mut db,
        "repair",
        Action::CorrectPick {
            pick: 1,
            team: "a".into(),
            player: "p1".into(),
        },
        21,
    );
    assert!(
        db.state.rosters.is_empty(),
        "A historical correction must not reverse a subsequent drop"
    );
}

#[test]
fn locked_draft_ends_at_configured_round_count_even_after_a_drop() {
    let mut db = setup();
    for (i, team) in ["a", "b", "b", "a"].into_iter().enumerate() {
        apply(
            &mut db,
            &format!("pick-{i}"),
            draft(team, &format!("p{}", i + 1)),
            10 + i as i64,
        )
        .unwrap();
    }
    assert!(
        engine::next_pick(&db.state).is_none(),
        "Draft completion depends on configured rounds, not available current roster space"
    );
    apply(
        &mut db,
        "drop",
        Action::Drop {
            team: "a".into(),
            player: "p1".into(),
        },
        15,
    )
    .unwrap();
    let before = db.clone();
    assert!(apply(&mut db, "extra", draft("a", "p5"), 16).is_err());
    assert_eq!(db, before);
}

#[test]
fn locked_configuration_cannot_shrink_below_existing_roster() {
    let mut db = setup();
    apply(
        &mut db,
        "add1",
        Action::Add {
            team: "a".into(),
            player: "p1".into(),
            slot: Some("rb".into()),
            source: "manual".into(),
        },
        10,
    )
    .unwrap();
    apply(
        &mut db,
        "add2",
        Action::Add {
            team: "a".into(),
            player: "p2".into(),
            slot: None,
            source: "manual".into(),
        },
        11,
    )
    .unwrap();
    let mut config = db.state.config.clone();
    config.bench_slots = 0;
    let before = db.clone();
    assert!(apply(&mut db, "shrink", Action::Configure { config }, 12).is_err());
    assert_eq!(db, before);
}

#[test]
fn locking_rosters_requires_resolving_illegal_starting_slots() {
    let mut db = setup();
    let mut config = db.state.config.clone();
    config.roster_locked = false;
    apply(&mut db, "unlock-rosters", Action::Configure { config }, 10).unwrap();
    apply(
        &mut db,
        "bad-slot",
        Action::Add {
            team: "a".into(),
            player: "p1".into(),
            slot: Some("missing".into()),
            source: "manual".into(),
        },
        11,
    )
    .unwrap();
    let mut config = db.state.config.clone();
    config.roster_locked = true;
    let before = db.clone();
    assert!(apply(&mut db, "relock", Action::Configure { config }, 12).is_err());
    assert_eq!(db, before);
}

#[test]
fn configure_cannot_remove_team_still_referenced_by_draft_history() {
    let mut db = setup();
    apply(&mut db, "pick", draft("a", "p1"), 10).unwrap();
    apply(
        &mut db,
        "drop",
        Action::Drop {
            team: "a".into(),
            player: "p1".into(),
        },
        11,
    )
    .unwrap();
    let mut config = db.state.config.clone();
    config.teams.retain(|t| t.id != "a");
    config.draft_order.retain(|t| t != "a");
    config.my_team = Some("b".into());
    let before = db.clone();
    assert!(apply(&mut db, "remove", Action::Configure { config }, 12).is_err());
    assert_eq!(db, before);
}

#[test]
fn serialized_state_with_invalid_revision_is_rejected_on_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let mut db = setup();
    db.state.revision = 900;
    std::fs::write(&path, serde_json::to_vec(&db).unwrap()).unwrap();
    assert!(
        store::Store::new(path).read().is_err(),
        "Stored revision must agree with its event log"
    );
}

#[test]
fn initializing_dangling_roster_reference_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let mut db = setup();
    db.state.rosters.push(RosterEntry {
        reserve: false,
        player_id: "missing".into(),
        team_id: "a".into(),
        slot: Some("rb".into()),
        acquired_at: 10,
        source: "manual".into(),
        draft_pick: None,
    });
    assert!(
        store::Store::new(path).initialize(db).is_err(),
        "Invalid references must be rejected before later operations can panic"
    );
}

#[test]
fn misspelled_action_and_configuration_fields_are_rejected() {
    let action =
        serde_json::json!({"action":"add","team":"a","player":"p1","slto":"rb","source":"manual"});
    assert!(
        serde_json::from_value::<Action>(action).is_err(),
        "A typo in slot must not silently create a bench assignment"
    );
    let config = serde_json::json!({"bench_slot":0});
    assert!(
        serde_json::from_value::<LeagueConfig>(config).is_err(),
        "A misspelled configuration field must not silently apply defaults"
    );
}

#[test]
fn search_matches_team_nicknames_and_position_name_combinations() {
    let mut db = setup();
    let players = vec![
        Player {
            status_week: None,
            id: "josh".into(),
            name: "Josh Allen".into(),
            nfl_team: "BUF".into(),
            number: Some(17),
            position: "QB".into(),
            bye_week: None,
            status: "active".into(),
        },
        Player {
            status_week: None,
            id: "drake".into(),
            name: "Drake Maye".into(),
            nfl_team: "NE".into(),
            number: Some(10),
            position: "QB".into(),
            bye_week: None,
            status: "active".into(),
        },
    ];
    apply(
        &mut db,
        "quarterbacks",
        Action::Import {
            players,
            evidence: vec![],
        },
        10,
    )
    .unwrap();
    assert_eq!(
        engine::search(&db.state, "josh bills")
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        ["josh"]
    );
    assert_eq!(
        engine::search(&db.state, "qb drake")
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        ["drake"]
    );
}

#[test]
fn league_scored_points_bind_original_rules_while_stats_rescore() {
    let mut db = setup();
    let points = Evidence {
        withdrawn: false,
        player_id: "p1".into(),
        season: 2026,
        week: Some(1),
        kind: EvidenceKind::Projection,
        source: "provider".into(),
        known_at: 3,
        effective_at: 3,
        points: Some(10.),
        stats: None,
        opportunity: None,
        unavailable_stats: vec![],
        estimated_stats: Vec::new(),
        scoring_fingerprint: None,
    };
    let mut stats = points.clone();
    stats.player_id = "p2".into();
    stats.points = None;
    stats.stats = Some(StatLine {
        receptions: 2.,
        ..Default::default()
    });
    apply(
        &mut db,
        "evidence",
        Action::Import {
            players: vec![],
            evidence: vec![points, stats],
        },
        3,
    )
    .unwrap();
    assert!(db.state.evidence[0].scoring_fingerprint.is_some());
    let mut config = db.state.config.clone();
    config.scoring.receptions = 2.;
    apply(&mut db, "scoring", Action::Configure { config }, 4).unwrap();
    assert_eq!(db.state.evidence[0].scored(&db.state.config.scoring), None);
    assert_eq!(
        db.state.evidence[1].scored(&db.state.config.scoring),
        Some(4.)
    );
    let old = engine::snapshot(&db, 3).unwrap();
    assert_eq!(old.evidence[0].scored(&old.config.scoring), Some(10.));
    assert_eq!(old.evidence[1].scored(&old.config.scoring), Some(2.));
}
