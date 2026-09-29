use fff::*;

fn request(id: &str, action: Action, at: i64) -> CommandRequest {
    CommandRequest {
        id: id.into(),
        expected_revision: None,
        effective_at: at,
        source: "draft-repair-test".into(),
        reason: None,
        action,
    }
}
fn run(db: &mut Database, id: &str, action: Action, at: i64) -> Result<LeagueState> {
    engine::apply(db, request(id, action, at), at)
}
fn setup(snake: bool) -> Database {
    let mut db = Database::default();
    let config = LeagueConfig {
        teams: ["a", "b", "c"]
            .into_iter()
            .map(|id| Team {
                id: id.into(),
                name: id.into(),
            })
            .collect(),
        draft_order: vec!["a".into(), "b".into(), "c".into()],
        starters: vec![
            Slot {
                id: "rb1".into(),
                positions: vec!["RB".into()],
            },
            Slot {
                id: "rb2".into(),
                positions: vec!["RB".into()],
            },
        ],
        bench_slots: 2,
        snake,
        ..Default::default()
    };
    run(&mut db, "config", Action::Configure { config }, 1).unwrap();
    let players = (1..=10)
        .map(|n| Player {
            status_week: None,
            id: format!("p{n}"),
            name: format!("Player {n}"),
            nfl_team: "SEA".into(),
            number: Some(n),
            position: "RB".into(),
            bye_week: None,
            status: "active".into(),
        })
        .collect();
    run(
        &mut db,
        "players",
        Action::Import {
            players,
            evidence: vec![],
        },
        2,
    )
    .unwrap();
    for pick in 1..=6 {
        let team = engine::next_pick(&db.state).unwrap().team_id;
        run(
            &mut db,
            &format!("pick{pick}"),
            Action::Draft {
                team,
                player: format!("p{pick}"),
                pick: None,
            },
            pick as i64 + 2,
        )
        .unwrap();
    }
    db
}
fn unlock(db: &mut Database) {
    let mut config = db.state.config.clone();
    config.draft_locked = false;
    run(db, "unlock", Action::Configure { config }, 20).unwrap();
}
fn entry<'a>(state: &'a LeagueState, player: &str) -> &'a RosterEntry {
    state
        .rosters
        .iter()
        .find(|r| r.player_id == player)
        .unwrap()
}
fn assign(db: &mut Database, player: &str, slot: &str, at: i64) {
    let team = entry(&db.state, player).team_id.clone();
    run(
        db,
        &format!("start-{player}"),
        Action::SetSlot {
            team,
            player: player.into(),
            slot: Some(slot.into()),
        },
        at,
    )
    .unwrap();
}

#[test]
fn inserting_and_removing_a_hole_crosses_snake_rounds_without_losing_acquisition_history() {
    let mut db = setup(true);
    assign(&mut db, "p3", "rb1", 10);
    assign(&mut db, "p4", "rb2", 11);
    assign(&mut db, "p5", "rb2", 12);
    unlock(&mut db);
    let original = db.state.clone();
    run(&mut db, "insert", Action::InsertDraftSlot { pick: 3 }, 21).unwrap();
    assert!(!db.state.draft.iter().any(|p| p.pick == 3));
    assert_eq!(
        db.state
            .draft
            .iter()
            .map(|p| (p.pick, p.team_id.as_str()))
            .collect::<Vec<_>>(),
        [(1, "a"), (2, "b"), (4, "c"), (5, "b"), (6, "a"), (7, "a")]
    );
    assert_eq!(
        entry(&db.state, "p3").slot.as_deref(),
        Some("rb1"),
        "Keep lineups when the scheduled team stays the same"
    );
    assert_eq!(entry(&db.state, "p4").slot, None);
    assert_eq!(entry(&db.state, "p5").slot, None);
    assert_eq!(entry(&db.state, "p4").draft_pick, Some(5));
    assert_eq!(
        entry(&db.state, "p4").acquired_at,
        entry(&original, "p4").acquired_at
    );
    run(
        &mut db,
        "remove-hole",
        Action::RemoveDraftSlot { pick: 3 },
        22,
    )
    .unwrap();
    assert_eq!(db.state.draft, original.draft);
    engine::validate_database(&db).unwrap();
}

#[test]
fn occupied_move_swaps_and_empty_move_leaves_a_hole() {
    let mut db = setup(true);
    assign(&mut db, "p2", "rb1", 10);
    assign(&mut db, "p4", "rb2", 11);
    unlock(&mut db);
    let original = db.state.clone();
    run(&mut db, "swap", Action::MovePick { from: 2, to: 4 }, 21).unwrap();
    assert_eq!(entry(&db.state, "p2").team_id, "c");
    assert_eq!(entry(&db.state, "p2").draft_pick, Some(4));
    assert_eq!(entry(&db.state, "p4").team_id, "b");
    assert_eq!(entry(&db.state, "p4").draft_pick, Some(2));
    assert_eq!(entry(&db.state, "p2").slot, None);
    assert_eq!(entry(&db.state, "p4").slot, None);
    assert_eq!(
        entry(&db.state, "p2").acquired_at,
        entry(&original, "p2").acquired_at
    );
    run(
        &mut db,
        "move-hole",
        Action::MovePick { from: 1, to: 8 },
        22,
    )
    .unwrap();
    assert!(!db.state.draft.iter().any(|p| p.pick == 1));
    assert_eq!(entry(&db.state, "p1").team_id, "b");
    assert_eq!(entry(&db.state, "p1").draft_pick, Some(8));
    let before = db.state.clone();
    run(&mut db, "same", Action::MovePick { from: 8, to: 8 }, 23).unwrap();
    assert_eq!(db.state.draft, before.draft);
    assert_eq!(db.state.rosters, before.rosters);
    engine::validate_database(&db).unwrap();
}

#[test]
fn repairs_preserve_later_trade_waiver_and_drop_outcomes() {
    let mut db = setup(true);
    run(
        &mut db,
        "trade",
        Action::Trade {
            transfers: vec![Transfer {
                player: "p2".into(),
                from: "b".into(),
                to: "c".into(),
            }],
        },
        10,
    )
    .unwrap();
    run(
        &mut db,
        "drop3",
        Action::Drop {
            team: "c".into(),
            player: "p3".into(),
        },
        11,
    )
    .unwrap();
    run(
        &mut db,
        "drop4",
        Action::Drop {
            team: "c".into(),
            player: "p4".into(),
        },
        12,
    )
    .unwrap();
    run(
        &mut db,
        "waiver4",
        Action::Add {
            team: "a".into(),
            player: "p4".into(),
            slot: None,
            source: "waivers".into(),
        },
        13,
    )
    .unwrap();
    unlock(&mut db);
    let trade = entry(&db.state, "p2").clone();
    let waiver = entry(&db.state, "p4").clone();
    run(&mut db, "insert", Action::InsertDraftSlot { pick: 2 }, 21).unwrap();
    run(
        &mut db,
        "remove-traded-pick",
        Action::RemoveDraftSlot { pick: 3 },
        22,
    )
    .unwrap();
    run(
        &mut db,
        "move-waiver-pick",
        Action::MovePick { from: 4, to: 1 },
        23,
    )
    .unwrap();
    assert_eq!(entry(&db.state, "p2"), &trade);
    assert_eq!(entry(&db.state, "p4"), &waiver);
    assert!(!db.state.rosters.iter().any(|r| r.player_id == "p3"));
    assert!(!db.state.draft.iter().any(|p| p.player_id == "p2"));
    engine::validate_database(&db).unwrap();
}

#[test]
fn deleting_an_occupied_slot_removes_only_its_active_acquisition_and_uses_linear_schedule() {
    let mut db = setup(false);
    unlock(&mut db);
    run(&mut db, "remove", Action::RemoveDraftSlot { pick: 3 }, 21).unwrap();
    assert!(!db.state.rosters.iter().any(|r| r.player_id == "p3"));
    assert_eq!(
        db.state
            .draft
            .iter()
            .map(|p| (p.pick, p.player_id.as_str(), p.team_id.as_str()))
            .collect::<Vec<_>>(),
        [
            (1, "p1", "a"),
            (2, "p2", "b"),
            (3, "p4", "c"),
            (4, "p5", "a"),
            (5, "p6", "b")
        ]
    );
    engine::validate_database(&db).unwrap();
}

#[test]
fn repairs_enforce_locks_bounds_missing_sources_and_shift_overflow_atomically() {
    let mut db = setup(true);
    for action in [
        Action::InsertDraftSlot { pick: 2 },
        Action::RemoveDraftSlot { pick: 2 },
        Action::MovePick { from: 2, to: 4 },
    ] {
        let before = db.clone();
        assert!(run(&mut db, "locked", action, 10).is_err());
        assert_eq!(db, before);
    }
    unlock(&mut db);
    for action in [
        Action::InsertDraftSlot { pick: 0 },
        Action::RemoveDraftSlot { pick: 10001 },
        Action::MovePick { from: 1, to: 10001 },
        Action::MovePick { from: 9999, to: 1 },
    ] {
        let before = db.clone();
        assert!(run(&mut db, "invalid", action, 21).is_err());
        assert_eq!(db, before);
    }
    run(
        &mut db,
        "last",
        Action::CorrectPick {
            pick: 10000,
            team: "c".into(),
            player: "p10".into(),
        },
        22,
    )
    .unwrap();
    let before = db.clone();
    assert!(run(
        &mut db,
        "overflow",
        Action::InsertDraftSlot { pick: 10000 },
        23
    )
    .is_err());
    assert_eq!(db, before);
    run(
        &mut db,
        "remove-last",
        Action::RemoveDraftSlot { pick: 10000 },
        24,
    )
    .unwrap();
    assert!(!db.state.rosters.iter().any(|r| r.player_id == "p10"));
}

#[test]
fn repairs_survive_persistence_and_replay_and_retries_do_not_shift_twice() {
    let mut db = setup(true);
    unlock(&mut db);
    let before = db.state.clone();
    let mut insert = request("insert", Action::InsertDraftSlot { pick: 3 }, 21);
    insert.expected_revision = Some(db.state.revision);
    engine::apply(&mut db, insert.clone(), 21).unwrap();
    run(&mut db, "move", Action::MovePick { from: 7, to: 9 }, 22).unwrap();
    let after = db.clone();
    engine::apply(&mut db, insert, 23).unwrap();
    assert_eq!(db, after);
    assert_eq!(engine::snapshot(&db, 20).unwrap(), before);
    assert_eq!(engine::snapshot(&db, 22).unwrap(), db.state);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    store::Store::new(&path).initialize(db.clone()).unwrap();
    assert_eq!(store::Store::new(path).read().unwrap(), db);
}

#[test]
fn correcting_a_reserved_draft_pick_preserves_reserve_placement_and_replay() {
    let mut db = setup(true);
    let mut config = db.state.config.clone();
    config.reserve_slots = 1;
    config.draft_locked = false;
    run(&mut db, "allow-reserve", Action::Configure { config }, 20).unwrap();
    run(
        &mut db,
        "reserve",
        Action::SetReserve {
            team: "a".into(),
            player: "p1".into(),
            reserve: true,
        },
        21,
    )
    .unwrap();
    let acquired_at = entry(&db.state, "p1").acquired_at;
    run(
        &mut db,
        "correct-reserved-pick",
        Action::CorrectPick {
            pick: 7,
            team: "a".into(),
            player: "p1".into(),
        },
        22,
    )
    .unwrap();
    let corrected = entry(&db.state, "p1");
    assert!(corrected.reserve);
    assert_eq!(corrected.slot, None);
    assert_eq!(corrected.draft_pick, Some(7));
    assert_eq!(corrected.acquired_at, acquired_at);
    engine::validate_database(&db).unwrap();
    assert_eq!(engine::snapshot(&db, 22).unwrap(), db.state);
}
