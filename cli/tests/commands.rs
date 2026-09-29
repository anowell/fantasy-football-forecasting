use std::process::Command;

#[test]
fn upside_sort_and_value_basis_are_exposed_to_cli_clients() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let evidence = [
        ("p1", "Alpha", 40.),
        ("p1", "Beta", 0.),
        ("p2", "Beta", 25.),
    ]
    .into_iter()
    .map(|(player, source, points)| {
        serde_json::from_value(serde_json::json!({
            "player_id":player,"source":source,"points":points,"season":2026,"week":1,
            "kind":"projection","known_at":1,"effective_at":1
        }))
        .unwrap()
    })
    .collect();
    let store = seeded_store(&path, evidence);
    let mut config = store.read().unwrap().state.config;
    config.upside_optimism = 1.;
    config.value_projection = fff::ValueProjection::Upside;
    store
        .execute(fff::CommandRequest {
            id: "upside-settings".into(),
            expected_revision: None,
            effective_at: 1,
            source: "test".into(),
            reason: None,
            action: fff::Action::Configure { config },
        })
        .unwrap();
    let args = [
        "draft",
        "--team",
        "a",
        "--week",
        "1",
        "--sort",
        "upside_points",
    ];
    let board = success(cli(&path, env!("CARGO_BIN_EXE_fff"), &args));
    let first = &board["players"][0];
    assert_eq!(first["player"]["id"], "p1");
    assert_eq!(first["projected_points"], 20.);
    assert_eq!(first["upside_points"], 40.);
    assert_eq!(first["value_projected_points"], 40.);
    assert_eq!(board["value_projection"], "upside");
    let text = Command::new(env!("CARGO_BIN_EXE_fff"))
        .arg("--store")
        .arg(&path)
        .args(args)
        .output()
        .unwrap();
    assert!(text.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(text.contains("PROJECTED     UPSIDE"));
    assert!(text.contains("Draft value basis: Upside"));
    assert!(fff_cli::schema()["bench_upside"]["formula"]
        .as_str()
        .unwrap()
        .contains("mean"));
}

#[test]
fn draft_reference_flag_keeps_primary_points_and_marks_the_reference_rules() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    fff::store::Store::new(&path)
        .initialize(fff::demo::sized_database(4, 24))
        .unwrap();
    let reference = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &[
            "draft",
            "--team",
            "brc",
            "--week",
            "1",
            "--reference-scoring",
            "non-ppr",
        ],
    ));
    let primary = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["draft", "--team", "brc", "--week", "1"],
    ));
    assert_eq!(reference["reference_scoring"]["id"], "non-ppr");
    assert!(reference["vor_baselines"].is_array());
    assert!(reference["reference_vor_baselines"].is_array());
    assert_eq!(reference["vona"]["model"], "roster_marginal");
    assert!(reference["vona"]["assumption"]
        .as_str()
        .unwrap()
        .contains("No ADP"));
    assert!(fff_cli::schema()["value_based_drafting"]["vor_baseline"]
        .as_array()
        .unwrap()
        .iter()
        .any(|value| value == "waiver"));
    for (row, original) in reference["players"]
        .as_array()
        .unwrap()
        .iter()
        .zip(primary["players"].as_array().unwrap())
    {
        assert_eq!(row["player"]["id"], original["player"]["id"]);
        assert_eq!(row["projected_points"], original["projected_points"]);
        assert_eq!(row["scores"], original["scores"]);
    }
    let same = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["draft", "--team", "brc", "--reference-scoring", "ppr"],
    ));
    assert!(same["reference_scoring"].is_null());
    let text = Command::new(env!("CARGO_BIN_EXE_fff"))
        .arg("--store")
        .arg(&path)
        .args([
            "draft",
            "--team",
            "brc",
            "--week",
            "1",
            "--reference-scoring",
            "non-ppr",
        ])
        .output()
        .unwrap();
    assert!(text.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(text.contains("Reference: Non-PPR"));
    assert!(text.contains("Reference · projected"));
    assert!(text
        .lines()
        .any(|line| line.starts_with("PLAYER") && line.contains("VOR      VONA")));
    let numeric = |row: &serde_json::Value, field: &str, id: &str| {
        row[field]
            .as_array()
            .unwrap()
            .iter()
            .find(|score| score["strategy"] == id)
            .unwrap()["value"]
            .as_f64()
    };
    let row = reference["players"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| {
            numeric(row, "scores", "vona").is_some()
                && numeric(row, "reference_scores", "vona").is_some()
        })
        .expect("fixture provides a numeric VONA comparison");
    let name = row["player"]["name"].as_str().unwrap();
    let line = text.lines().find(|line| line.starts_with(name)).unwrap();
    let value = |id| {
        numeric(row, "scores", id)
            .map(|value| format!("{value:.2}"))
            .unwrap_or_else(|| "—".into())
    };
    assert!(line.contains(&format!(
        " {:>9} {:>9} {:>10}",
        value("vor"),
        value("vona"),
        value("roster_marginal")
    )));
    let reference_line = text
        .lines()
        .skip_while(|line| !line.starts_with(name))
        .nth(1)
        .unwrap();
    assert!(reference_line.contains(&format!(
        " · VONA {:.2} ·",
        numeric(row, "reference_scores", "vona").unwrap()
    )));
}

#[test]
fn last_season_sort_uses_prior_actuals_and_reports_scoring_context() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let evidence = [("p1", 10.), ("p2", 20.)].map(|(player, points)| {
        serde_json::from_value(serde_json::json!({
            "player_id":player,"source":"actual-provider","points":points,"season":2025,"week":18,
            "kind":"actual","known_at":1,"effective_at":1
        }))
        .unwrap()
    });
    seeded_store(&path, evidence.into());
    let report = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &[
            "draft",
            "--team",
            "a",
            "--week",
            "2",
            "--sort",
            "last_season_points",
        ],
    ));
    assert_eq!(report["last_season"], 2025);
    assert_eq!(report["players"][0]["player"]["id"], "p2");
    assert_eq!(report["players"][0]["last_season_points"], 20.);
    assert_eq!(report["players"][0]["last_season_covered_weeks"], 1);
    assert_eq!(
        report["players"][2]["last_season_points"],
        serde_json::Value::Null
    );
    assert_eq!(
        report["meta"]["scoring_fingerprint"],
        fff::Scoring::default().fingerprint()
    );
    assert!(!cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &[
            "draft",
            "--team",
            "a",
            "--sort",
            "last_season_points",
            "--strategy",
            "projected"
        ]
    )
    .status
    .success());
    let schema = success(cli(&path, env!("CARGO_BIN_EXE_fff"), &["data", "schema"]));
    assert_eq!(schema["scoring_presets"][0]["id"], "non-ppr");
    assert_eq!(schema["scoring_presets"][1]["scoring"]["receptions"], 0.5);
}

#[test]
fn data_sources_support_cli_filters_and_historical_import_cutoffs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let db = fff::demo::sized_database(4, 6);
    fff::store::Store::new(&path)
        .initialize(db.clone())
        .unwrap();
    let report = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["data", "sources", "--season", "2026", "--week", "18"],
    ));
    assert_eq!(report["sources"].as_array().unwrap().len(), 1);
    assert_eq!(report["sources"][0]["weeks"], serde_json::json!([18]));
    assert_eq!(report["sources"][0]["players"], 6);
    assert_eq!(report["sources"][0]["records"], 6);
    let cutoff = (db.events.last().unwrap().recorded_at - 1).to_string();
    let before_import = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["--as-of", &cutoff, "data", "sources"],
    ));
    assert_eq!(before_import["sources"], serde_json::json!([]));
    let text = Command::new(env!("CARGO_BIN_EXE_fff"))
        .arg("--store")
        .arg(&path)
        .args(["data", "sources"])
        .output()
        .unwrap();
    assert!(text.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(text.contains("Known means evidence availability/import"));
    assert!(text.contains("Records include revisions and unscoreable rows"));
}

#[test]
fn manager_and_analysis_share_store_and_structured_contract() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let run = |binary: &str, args: &[&str]| {
        Command::new(binary)
            .arg("--store")
            .arg(&path)
            .arg("--json")
            .args(args)
            .output()
            .unwrap()
    };
    let created = run(
        env!("CARGO_BIN_EXE_fffmgr"),
        &["create", "brc", "--name", "Bro Code"],
    );
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let state: serde_json::Value = serde_json::from_slice(&created.stdout).unwrap();
    assert_eq!(state["config"]["teams"][0]["name"], "Bro Code");
    let config = run(env!("CARGO_BIN_EXE_fff"), &["config", "show"]);
    assert!(config.status.success());
    let value: serde_json::Value = serde_json::from_slice(&config.stdout).unwrap();
    assert_eq!(value["teams"][0]["id"], "brc");
    let stale = run(
        env!("CARGO_BIN_EXE_fffmgr"),
        &["--expected-revision", "0", "create", "other"],
    );
    assert!(!stale.status.success());
    let history = run(env!("CARGO_BIN_EXE_fff"), &["history"]);
    assert!(history.status.success());
    let events: serde_json::Value = serde_json::from_slice(&history.stdout).unwrap();
    assert_eq!(events.as_array().unwrap().len(), 1);
}

fn seeded_store(path: &std::path::Path, evidence: Vec<fff::Evidence>) -> fff::store::Store {
    use fff::*;
    let store = store::Store::new(path);
    let config = LeagueConfig {
        teams: vec![Team {
            id: "a".into(),
            name: "A".into(),
        }],
        draft_order: vec!["a".into()],
        starters: vec![
            Slot {
                id: "rb1".into(),
                positions: vec!["RB".into()],
            },
            Slot {
                id: "flex1".into(),
                positions: vec!["RB".into(), "WR".into()],
            },
        ],
        bench_slots: 2,
        ..Default::default()
    };
    let players = (1..=3)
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
    for (id, action) in [
        ("config", Action::Configure { config }),
        ("players", Action::Import { players, evidence }),
    ] {
        store
            .execute(CommandRequest {
                id: id.into(),
                expected_revision: None,
                effective_at: 1,
                source: "test".into(),
                reason: None,
                action,
            })
            .unwrap();
    }
    store
}
fn cli(path: &std::path::Path, binary: &str, args: &[&str]) -> std::process::Output {
    Command::new(binary)
        .arg("--store")
        .arg(path)
        .arg("--json")
        .args(args)
        .output()
        .unwrap()
}
fn success(output: std::process::Output) -> serde_json::Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn automatic_starter_slots_use_flex_preserve_existing_and_never_displace() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let store = seeded_store(&path, vec![]);
    let run = |args: &[&str]| cli(&path, env!("CARGO_BIN_EXE_fffmgr"), args);
    success(run(&["add", "a/sea1", "--starter"]));
    assert_eq!(
        store.read().unwrap().state.rosters[0].slot.as_deref(),
        Some("rb1")
    );
    success(run(&["add", "a/sea2", "--bench"]));
    success(run(&["start", "a/sea2"]));
    assert_eq!(
        store.read().unwrap().state.rosters[1].slot.as_deref(),
        Some("flex1")
    );
    let before = store.read().unwrap();
    let rejected = run(&["add", "a/sea3", "--starter"]);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("No eligible open starter slot"));
    assert_eq!(store.read().unwrap(), before);
    success(run(&["bench", "a/sea1"]));
    success(run(&["start", "a/sea2"]));
    assert_eq!(
        store.read().unwrap().state.rosters[1].slot.as_deref(),
        Some("flex1"),
        "Keep the existing slot even when an earlier slot opens"
    );
    success(run(&["start", "a/sea1", "--pos", "rb1"]));
    success(run(&["add", "a/sea3", "--bench"]));
    let before = store.read().unwrap();
    assert!(!run(&["start", "a/sea3"]).status.success());
    assert_eq!(store.read().unwrap(), before);
}

#[test]
fn omitted_view_week_uses_known_evidence_and_search_accepts_no_terms() {
    use fff::*;
    let evidence = |week, kind, known_at, season| Evidence {
        withdrawn: false,
        player_id: "p1".into(),
        season,
        week: Some(week),
        kind,
        source: "test".into(),
        known_at,
        effective_at: 1,
        points: Some(10.),
        stats: None,
        opportunity: None,
        unavailable_stats: vec![],
        estimated_stats: Vec::new(),
        scoring_fingerprint: None,
    };
    let cases = vec![
        (
            vec![
                evidence(3, EvidenceKind::Actual, 2, 2026),
                evidence(20, EvidenceKind::Actual, now() + 1000, 2026),
                evidence(1, EvidenceKind::Projection, 2, 2026),
                evidence(18, EvidenceKind::Actual, 2, 2025),
            ],
            3,
        ),
        (
            vec![
                evidence(4, EvidenceKind::Projection, 2, 2026),
                evidence(2, EvidenceKind::Projection, 2, 2026),
            ],
            2,
        ),
        (vec![], 1),
    ];
    for (evidence, expected) in cases {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        seeded_store(&path, evidence);
        let result = success(cli(&path, env!("CARGO_BIN_EXE_fff"), &["view", "week"]));
        assert_eq!(result[0]["meta"]["week"], expected);
        let result = success(cli(&path, env!("CARGO_BIN_EXE_fff"), &["search"]));
        assert_eq!(result.as_array().unwrap().len(), 3);
    }
}

#[test]
fn draft_slot_repair_commands_share_the_durable_core() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let store = seeded_store(&path, vec![]);
    let run = |args: &[&str]| cli(&path, env!("CARGO_BIN_EXE_fffmgr"), args);
    success(run(&["draft", "pick", "a/sea1"]));
    success(run(&["draft", "pick", "a/sea2"]));
    let before = store.read().unwrap();
    assert!(!run(&["draft", "insert-slot", "1"]).status.success());
    assert_eq!(store.read().unwrap(), before);
    success(run(&["unlock", "draft"]));
    success(run(&["draft", "insert-slot", "1"]));
    success(run(&["draft", "move", "2", "3"]));
    success(run(&["draft", "remove-slot", "2"]));
    let state = store.read().unwrap().state;
    assert_eq!(state.draft.len(), 1);
    assert_eq!(state.draft[0].pick, 2);
    assert_eq!(state.draft[0].player_id, "p1");
    assert_eq!(state.rosters.len(), 1);
    assert_eq!(state.rosters[0].draft_pick, Some(2));
}

#[test]
fn draft_provider_sorting_and_visible_columns_are_shared_with_cli_clients() {
    use fff::*;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let evidence = [
        ("p1", "Alpha", 30.),
        ("p1", "Beta", 10.),
        ("p2", "Beta", 20.),
    ]
    .into_iter()
    .map(|(player, source, points)| {
        serde_json::from_value(serde_json::json!({
            "player_id":player,"source":source,"points":points,"season":2026,"week":1,
            "kind":"projection","known_at":1,"effective_at":1
        }))
        .unwrap()
    })
    .collect();
    let store = seeded_store(&path, evidence);
    let mut config = store.read().unwrap().state.config;
    config.projection_columns = Some(vec!["Beta".into()]);
    store
        .execute(CommandRequest {
            id: "columns".into(),
            expected_revision: None,
            effective_at: 1,
            source: "test".into(),
            reason: None,
            action: Action::Configure { config },
        })
        .unwrap();
    let args = [
        "draft",
        "--team",
        "a",
        "--projection-source",
        "Beta",
        "--week",
        "1",
    ];
    let board = success(cli(&path, env!("CARGO_BIN_EXE_fff"), &args));
    assert_eq!(board["players"][0]["player"]["id"], "p2");
    assert_eq!(board["players"][1]["projected_points"], 10.);
    assert_eq!(
        board["selected_projection_sources"],
        serde_json::json!(["Beta"])
    );
    assert_eq!(
        board["meta"]["selected_projection_sources"],
        serde_json::json!(["Beta"])
    );
    assert!(board.get("projection_source").is_none());
    assert_eq!(
        board["visible_projection_sources"],
        serde_json::json!(["Beta"])
    );
    assert_eq!(board["projection_sources"].as_array().unwrap().len(), 2);
    let human = Command::new(env!("CARGO_BIN_EXE_fff"))
        .arg("--store")
        .arg(&path)
        .args(args)
        .output()
        .unwrap();
    assert!(human.status.success());
    let output = String::from_utf8(human.stdout).unwrap();
    assert!(output.contains("Beta"));
    assert!(!output.contains("Alpha"));
    assert!(!cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["draft", "--team", "a", "--projection-source", "missing"]
    )
    .status
    .success());
}

#[test]
fn ranking_file_import_and_ascending_cli_sort_keep_unknown_last_and_points_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("league.json");
    let db = fff::demo::sized_database(4, 12);
    let ids: Vec<_> = db.state.players.keys().take(2).cloned().collect();
    fff::store::Store::new(&path).initialize(db).unwrap();
    let before = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["draft", "--team", "brc"],
    ));
    let import = dir.path().join("ranks.json");
    let rankings: Vec<_> = ids.iter().zip([9,2]).map(|(id,rank)|serde_json::json!({"player_id":id,"season":2026,"source":"ESPN draft rankings","format":"ppr","rank":rank,"known_at":1,"effective_at":1})).collect();
    std::fs::write(
        &import,
        serde_json::to_vec(&serde_json::json!({"rankings":rankings})).unwrap(),
    )
    .unwrap();
    success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["data", "import", import.to_str().unwrap()],
    ));
    let ranked = success(cli(
        &path,
        env!("CARGO_BIN_EXE_fff"),
        &["draft", "--team", "brc", "--sort", "espn_rank"],
    ));
    assert_eq!(ranked["players"][0]["player"]["id"], ids[1]);
    assert_eq!(ranked["players"][0]["espn_rank"], 2);
    assert_eq!(ranked["players"][1]["espn_rank"], 9);
    assert!(ranked["players"].as_array().unwrap()[2..]
        .iter()
        .all(|row| row["espn_rank"].is_null()));
    for row in ranked["players"].as_array().unwrap() {
        let original = before["players"]
            .as_array()
            .unwrap()
            .iter()
            .find(|old| old["player"]["id"] == row["player"]["id"])
            .unwrap();
        assert_eq!(row["projected_points"], original["projected_points"]);
    }
    let text = Command::new(env!("CARGO_BIN_EXE_fff"))
        .arg("--store")
        .arg(&path)
        .args(["draft", "--team", "brc", "--sort", "espn_rank"])
        .output()
        .unwrap();
    assert!(text.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(text.contains("ESPN RANK"));
    assert!(text.contains("ESPN rank: ppr · pre-draft"));
}
