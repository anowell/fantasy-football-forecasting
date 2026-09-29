use super::*;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaiverHorizon {
    #[default]
    Week,
    Remaining,
}

#[derive(Clone, Debug)]
pub struct WaiverOptions {
    pub through_week: u8,
    pub horizon: WaiverHorizon,
    pub optimism: f64,
    pub limit: usize,
    pub projection_source: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaiverWeek {
    pub week: u8,
    pub gain: Option<f64>,
    pub mean_gain: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaiverCandidate {
    pub add: String,
    pub drop: Option<String>,
    pub this_week_gain: Option<f64>,
    pub later_weeks_gain: Option<f64>,
    pub remaining_gain: Option<f64>,
    pub mean_this_week_gain: Option<f64>,
    pub mean_later_weeks_gain: Option<f64>,
    pub mean_remaining_gain: Option<f64>,
    pub known_later_weeks_gain: f64,
    pub known_remaining_gain: f64,
    pub covered_weeks: usize,
    pub total_weeks: usize,
    pub weekly: Vec<WaiverWeek>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaiverOutlook {
    pub team_id: String,
    pub revision: u64,
    pub as_of: i64,
    pub season: u16,
    pub scoring_fingerprint: String,
    pub week: u8,
    pub through_week: u8,
    pub horizon: WaiverHorizon,
    pub optimism: f64,
    pub warnings: Vec<String>,
    pub candidates: Vec<WaiverCandidate>,
}

fn complete_special_teams(entry: &Evidence, scoring: &PreparedScoring<'_>) -> bool {
    entry.estimated_stats.iter().all(|field| {
        !(field.starts_with("field_goals_") || field.starts_with("points_allowed_"))
            || scoring
                .weights
                .get(field)
                .and_then(serde_json::Value::as_f64)
                == Some(0.)
    })
}

fn prepare(
    state: &LeagueState,
    query: &Query,
    options: &WaiverOptions,
) -> (PreparedAnalysis, PreparedAnalysis, bool) {
    let first = query.week.unwrap_or(1);
    let all_weeks = Query {
        week: None,
        ..*query
    };
    let mut latest = BTreeMap::new();
    for entry in &state.evidence {
        if entry.kind != EvidenceKind::Projection
            || !entry
                .week
                .is_some_and(|week| (first..=options.through_week).contains(&week))
            || !eligible(entry, &all_weeks)
            || !options.projection_source.as_deref().map_or_else(
                || selected_projection(state, entry),
                |source| entry.source == source,
            )
        {
            continue;
        }
        let key = (&entry.player_id, entry.week, &entry.source);
        if latest.get(&key).is_none_or(|old: &&Evidence| {
            (entry.known_at, entry.effective_at) >= (old.known_at, old.effective_at)
        }) {
            latest.insert(key, entry);
        }
    }
    let scoring = PreparedScoring::new(&state.config.scoring);
    let mut excluded = false;
    let mut sums = BTreeMap::new();
    for ((player, week, _), entry) in latest {
        let points = scoring
            .score(entry)
            .filter(|_| complete_special_teams(entry, &scoring));
        let Some(points) = points else {
            excluded = true;
            continue;
        };
        let value = sums
            .entry((player.clone(), week))
            .or_insert((0., 0usize, f64::NEG_INFINITY));
        value.0 += points;
        value.1 += 1;
        value.2 = value.2.max(points);
    }
    let mut mean = PreparedAnalysis {
        weeks: (first..=options.through_week).collect(),
        target_week: Some(first),
        ..Default::default()
    };
    let mut scenario = mean.clone();
    for (key, (sum, count, max)) in sums {
        let average = sum / count as f64;
        mean.projections.insert(key.clone(), average);
        scenario
            .projections
            .insert(key, average + options.optimism * (max - average));
    }
    (mean, scenario, excluded)
}

fn affected_positions(state: &LeagueState, add: &str, drop: Option<&str>) -> BTreeSet<String> {
    let mut positions: BTreeSet<_> = std::iter::once(add)
        .chain(drop)
        .filter_map(|id| state.players.get(id))
        .map(|player| player.position.to_uppercase())
        .collect();
    loop {
        let previous = positions.len();
        for slot in &state.config.starters {
            if slot
                .positions
                .iter()
                .any(|position| positions.contains(&position.to_uppercase()))
            {
                positions.extend(
                    slot.positions
                        .iter()
                        .map(|position| position.to_uppercase()),
                );
            }
        }
        if positions.len() == previous {
            return positions;
        }
    }
}

struct AdditionSummary {
    best: (u32, f64),
    open_slots: Vec<(u32, f64)>,
}

impl AdditionSummary {
    fn new(values: &[f64], slots: usize) -> Self {
        let open_slots = (0..slots)
            .map(|slot| {
                values
                    .iter()
                    .enumerate()
                    .filter(|(mask, value)| mask & (1 << slot) == 0 && value.is_finite())
                    .map(|(mask, points)| (mask.count_ones(), *points))
                    .max_by(|left, right| {
                        left.0
                            .cmp(&right.0)
                            .then_with(|| left.1.total_cmp(&right.1))
                    })
                    .unwrap_or((0, 0.))
            })
            .collect();
        Self {
            best: best_assignment(values),
            open_slots,
        }
    }

    fn added_points(&self, points: Option<f64>, slots: &[usize]) -> f64 {
        let mut best = self.best;
        if let Some(points) = points {
            for slot in slots {
                let (count, value) = self.open_slots[*slot];
                let candidate = (count + 1, value + points);
                if candidate.0 > best.0 || candidate.0 == best.0 && candidate.1 > best.1 {
                    best = candidate;
                }
            }
        }
        best.1
    }
}

fn summaries(roster: &PreparedRoster, slots: usize) -> Vec<Vec<AdditionSummary>> {
    roster
        .additions
        .iter()
        .map(|addition| {
            addition
                .weekly
                .iter()
                .map(|(_, values)| AdditionSummary::new(values, slots))
                .collect()
        })
        .collect()
}

fn rank(candidate: &WaiverCandidate, horizon: WaiverHorizon) -> (Option<f64>, Option<f64>) {
    match horizon {
        WaiverHorizon::Week => (candidate.this_week_gain, candidate.later_weeks_gain),
        WaiverHorizon::Remaining => (candidate.remaining_gain, None),
    }
}

fn compare(
    left: &WaiverCandidate,
    right: &WaiverCandidate,
    horizon: WaiverHorizon,
) -> std::cmp::Ordering {
    let (a, b) = rank(left, horizon);
    let (c, d) = rank(right, horizon);
    let compare = |a: Option<f64>, b: Option<f64>| {
        a.unwrap_or(f64::NEG_INFINITY)
            .total_cmp(&b.unwrap_or(f64::NEG_INFINITY))
    };
    compare(a, c)
        .then_with(|| compare(b, d))
        .then_with(|| left.covered_weeks.cmp(&right.covered_weeks))
        .then_with(|| match horizon {
            WaiverHorizon::Week => left
                .known_later_weeks_gain
                .total_cmp(&right.known_later_weeks_gain),
            WaiverHorizon::Remaining => left
                .known_remaining_gain
                .total_cmp(&right.known_remaining_gain),
        })
        .then_with(|| compare(left.this_week_gain, right.this_week_gain))
        .then_with(|| right.drop.is_some().cmp(&left.drop.is_some()))
}

pub fn waiver_outlook(
    state: &LeagueState,
    team: &str,
    query: &Query,
    options: &WaiverOptions,
) -> Result<WaiverOutlook> {
    require_team(state, team)?;
    let week = query.week.unwrap_or(1);
    if !(1..=18).contains(&week) || !(week..=18).contains(&options.through_week) {
        return Err(Error::Invalid(
            "week and through_week must be in 1..=18, with through_week >= week".into(),
        ));
    }
    if !options.optimism.is_finite() || !(0.0..=1.0).contains(&options.optimism) {
        return Err(Error::Invalid("optimism must be between 0 and 1".into()));
    }
    if !(1..=1000).contains(&options.limit) {
        return Err(Error::Invalid("limit must be in 1..=1000".into()));
    }
    let (mean, scenario, excluded) = prepare(state, query, options);
    let before = active_roster_ids(state, team);
    let mean_roster = PreparedRoster::new(state, team, &mean)?;
    let scenario_roster = PreparedRoster::new(state, team, &scenario)?;
    let mean_summaries = summaries(&mean_roster, state.config.starters.len());
    let scenario_summaries = summaries(&scenario_roster, state.config.starters.len());
    let before_points = |prepared: &PreparedAnalysis| {
        prepared
            .weeks
            .iter()
            .map(|week| {
                lineup_values(state, &before, prepared, Some(*week))
                    .map(|values| best_assignment(&values).1)
            })
            .collect::<Result<Vec<_>>>()
    };
    let mean_before = before_points(&mean)?;
    let scenario_before = before_points(&scenario)?;
    let owned: BTreeSet<_> = state.rosters.iter().map(|entry| &entry.player_id).collect();
    let mut candidates = Vec::new();
    for player in state
        .players
        .values()
        .filter(|player| !owned.contains(&player.id))
    {
        if !scenario
            .weeks
            .iter()
            .any(|week| scenario.projection(&player.id, *week).is_some())
        {
            continue;
        }
        let mut best: Option<WaiverCandidate> = None;
        let mut same_position: Option<WaiverCandidate> = None;
        let slots: Vec<_> = state
            .config
            .starters
            .iter()
            .enumerate()
            .filter(|(_, slot)| {
                slot.positions
                    .iter()
                    .any(|position| position.eq_ignore_ascii_case(&player.position))
            })
            .map(|(index, _)| index)
            .collect();
        for (alternative_index, alternative) in scenario_roster.additions.iter().enumerate() {
            let mut after = alternative.roster.clone();
            after.push(player.id.clone());
            if !legal_roster(state, &after) {
                continue;
            }
            let affected = affected_positions(state, &player.id, alternative.drop.as_deref());
            let relevant: Vec<_> = before
                .iter()
                .chain(std::iter::once(&player.id))
                .filter_map(|id| state.players.get(id))
                .filter(|player| affected.contains(&player.position.to_uppercase()))
                .collect();
            let weekly: Vec<_> = scenario
                .weeks
                .iter()
                .enumerate()
                .map(|(index, week)| {
                    let known = relevant.iter().all(|player| {
                        !available_for_week(player, Some(*week), &scenario)
                            || scenario.projection(&player.id, *week).is_some()
                    });
                    WaiverWeek {
                        week: *week,
                        gain: known.then(|| {
                            let points = available_for_week(player, Some(*week), &scenario)
                                .then(|| scenario.projection(&player.id, *week))
                                .flatten();
                            scenario_summaries[alternative_index][index]
                                .added_points(points, &slots)
                                - scenario_before[index]
                        }),
                        mean_gain: known.then(|| {
                            let points = available_for_week(player, Some(*week), &mean)
                                .then(|| mean.projection(&player.id, *week))
                                .flatten();
                            mean_summaries[alternative_index][index].added_points(points, &slots)
                                - mean_before[index]
                        }),
                    }
                })
                .collect();
            let candidate = WaiverCandidate {
                add: player.id.clone(),
                drop: alternative.drop.clone(),
                this_week_gain: weekly[0].gain,
                later_weeks_gain: weekly.iter().skip(1).map(|week| week.gain).sum(),
                remaining_gain: weekly.iter().map(|week| week.gain).sum(),
                mean_this_week_gain: weekly[0].mean_gain,
                mean_later_weeks_gain: weekly.iter().skip(1).map(|week| week.mean_gain).sum(),
                mean_remaining_gain: weekly.iter().map(|week| week.mean_gain).sum(),
                known_later_weeks_gain: weekly.iter().skip(1).filter_map(|week| week.gain).sum(),
                known_remaining_gain: weekly.iter().filter_map(|week| week.gain).sum(),
                covered_weeks: weekly.iter().filter(|week| week.gain.is_some()).count(),
                total_weeks: weekly.len(),
                weekly,
            };
            if candidate
                .drop
                .as_ref()
                .and_then(|id| state.players.get(id))
                .is_some_and(|drop| drop.position.eq_ignore_ascii_case(&player.position))
                && same_position
                    .as_ref()
                    .is_none_or(|old| compare(&candidate, old, options.horizon).is_gt())
            {
                same_position = Some(candidate.clone());
            }
            if best
                .as_ref()
                .is_none_or(|old| compare(&candidate, old, options.horizon).is_gt())
            {
                best = Some(candidate);
            }
        }
        if same_position.as_ref().is_some_and(|alternative| {
            best.as_ref()
                .is_some_and(|best| best.drop == alternative.drop)
        }) {
            same_position = None;
        }
        for candidate in best.into_iter().chain(same_position).filter(|candidate| {
            candidate
                .weekly
                .iter()
                .any(|week| week.gain.is_some_and(|gain| gain > 0.))
        }) {
            candidates.push(candidate);
        }
    }
    candidates.sort_by(|left, right| {
        compare(right, left, options.horizon).then_with(|| left.add.cmp(&right.add))
    });
    candidates.truncate(options.limit);
    let mut warnings = vec![
        "Coverage requires weekly projections for the add, drop and roster players competing for affected starting slots. Missing weeks stay unknown; totals require every week. Unchanged slots with unavailable scoring cancel from the lineup comparison.".into(),
        "Incomplete horizons sort after complete horizons, then by covered weeks and observed-week gains. Known subtotals omit unknown weeks and are not full-horizon forecasts.".into(),
        "Optimism is a provider-disagreement scenario: mean + optimism × (highest provider − mean), applied to every player before lineup optimization. It is not a calibrated forecast or betting-market adjustment.".into(),
    ];
    if before
        .iter()
        .chain(candidates.iter().map(|candidate| &candidate.add))
        .filter_map(|id| state.players.get(id))
        .any(|player| player.bye_week.is_none())
    {
        warnings.push("Bye schedules are incomplete or not imported. Missing weekly rows are unknown, never inferred byes; current inactive status applies only to the selected week.".into());
    }
    if excluded {
        warnings.push("Projections with missing scoring fields or estimated made-field-goal / points-allowed bins are excluded. Unscored changed positions remain unknown.".into());
    }
    Ok(WaiverOutlook {
        team_id: team.into(),
        revision: state.revision,
        as_of: query.as_of,
        season: query.season,
        scoring_fingerprint: state.config.scoring.fingerprint(),
        week,
        through_week: options.through_week,
        horizon: options.horizon,
        optimism: options.optimism,
        warnings,
        candidates,
    })
}
