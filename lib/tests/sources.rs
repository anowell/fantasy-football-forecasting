use fff::{sources::data_sources, Evidence, EvidenceKind, LeagueState};

fn row(player: &str, week: u8, known_at: i64, effective_at: i64) -> Evidence {
    Evidence {
        withdrawn: false,
        player_id: player.into(),
        season: 2026,
        week: Some(week),
        kind: EvidenceKind::Projection,
        source: "Provider".into(),
        known_at,
        effective_at,
        points: Some(10.),
        stats: None,
        opportunity: None,
        unavailable_stats: vec!["passing_yards".into()],
        estimated_stats: Vec::new(),
        scoring_fingerprint: None,
    }
}

#[test]
fn sources_count_distinct_players_and_weeks_even_when_scoring_is_unavailable() {
    let mut state = LeagueState::default();
    let mut actual = row("p1", 1, 8, 7);
    actual.kind = EvidenceKind::Actual;
    let mut prior = row("p1", 1, 9, 8);
    prior.season = 2025;
    state.evidence = vec![
        row("p1", 2, 2, 1),
        row("p1", 2, 3, 2),
        row("p1", 1, 4, 3),
        row("p2", 1, 5, 4),
        actual,
        prior,
    ];
    assert!(state.evidence[0].scored(&state.config.scoring).is_none());
    state.evidence[0].stats = Some(fff::StatLine::default());
    let report = data_sources(&state, None, None, 10);
    assert_eq!(
        report.scoring_fingerprint,
        state.config.scoring.fingerprint()
    );
    assert_eq!(report.sources.len(), 3);
    let projection = report
        .sources
        .iter()
        .find(|source| source.kind == EvidenceKind::Projection && source.season == 2026)
        .unwrap();
    assert_eq!(projection.weeks, [1, 2]);
    assert_eq!(projection.players, 2);
    assert_eq!(projection.records, 4);
    assert_eq!(
        projection.scoring_basis,
        "Mixed raw stats and scoring-bound supplied points"
    );
    assert_eq!(projection.earliest_known_at, 2);
    assert_eq!(projection.latest_known_at, 5);
    assert_eq!(projection.latest_effective_at, 4);
    let filtered = data_sources(&state, Some(2026), Some(2), 10);
    assert_eq!(filtered.sources.len(), 1);
    assert_eq!(filtered.sources[0].players, 1);
    assert_eq!(filtered.sources[0].records, 2);
}

#[test]
fn source_summary_requires_both_availability_and_effective_time() {
    let state = LeagueState {
        evidence: vec![
            row("known", 1, 10, 10),
            row("late", 2, 11, 1),
            row("future", 3, 1, 11),
        ],
        ..Default::default()
    };
    let report = data_sources(&state, None, None, 10);
    assert_eq!(report.as_of, 10);
    assert_eq!(report.sources.len(), 1);
    assert_eq!(report.sources[0].weeks, [1]);
    assert_eq!(report.sources[0].records, 1);
    assert!(data_sources(&state, None, None, 0).sources.is_empty());
}
