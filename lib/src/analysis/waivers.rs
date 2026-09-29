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
    pub position: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaiverWeek {
    pub conditional_gain: Option<f64>,
    pub missing_forecast_players: Vec<String>,
    pub projected: Option<f64>,
    pub starts: Option<bool>,
    pub week: u8,
    pub gain: Option<f64>,
    pub mean_gain: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaiverCandidate {
    pub projected: Option<f64>,
    pub recent_average: Option<f64>,
    pub recent_opportunities: Option<f64>,
    pub opportunity_change: Option<f64>,
    pub observations: Vec<crate::inseason::Observation>,
    pub backup_gain: Option<f64>,
    pub backup_loss: Option<f64>,
    pub backup_loss_for: Option<String>,
    pub backup_for: Option<String>,
    pub starts_in_weeks: Vec<u8>,
    pub bye_cover_weeks: Vec<u8>,
    pub recommendation_reason: String,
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
    pub alternatives: Vec<WaiverCandidate>,
    pub total_candidates: usize,
    pub missing_forecast_players: Vec<String>,
    pub position: Option<String>,
    pub recommendations: Vec<WaiverCandidate>,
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

pub(crate) fn affected_positions(
    state: &LeagueState,
    add: &str,
    drop: Option<&str>,
) -> BTreeSet<String> {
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

pub(crate) fn known_roster(
    state: &LeagueState,
    ids: &[String],
    prepared: &PreparedAnalysis,
    week: u8,
    positions: &BTreeSet<String>,
) -> bool {
    ids.iter()
        .filter_map(|id| state.players.get(id))
        .filter(|p| positions.contains(&p.position.to_uppercase()))
        .all(|p| {
            !available_for_week(p, Some(week), prepared)
                || prepared.projection(&p.id, week).is_some()
        })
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
        self.addition(points, slots).0
    }
    fn addition(&self, points: Option<f64>, slots: &[usize]) -> (f64, bool) {
        let mut best = self.best;
        let mut starts = false;
        if let Some(points) = points {
            for slot in slots {
                let (count, value) = self.open_slots[*slot];
                let candidate = (count + 1, value + points);
                if candidate.0 > best.0 || candidate.0 == best.0 && candidate.1 > best.1 {
                    best = candidate;
                    starts = true;
                }
            }
        }
        (best.1, starts)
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
        .then_with(|| {
            if a.is_none() && c.is_none() {
                let conditional = |candidate: &WaiverCandidate| match horizon {
                    WaiverHorizon::Week => candidate.weekly[0].conditional_gain,
                    WaiverHorizon::Remaining => candidate
                        .weekly
                        .iter()
                        .map(|w| w.gain.or(w.conditional_gain))
                        .sum(),
                };
                compare(conditional(left), conditional(right))
                    .then_with(|| compare(left.projected, right.projected))
            } else {
                std::cmp::Ordering::Equal
            }
        })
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
        .then_with(|| compare(left.backup_loss, right.backup_loss))
        .then_with(|| compare(left.backup_gain, right.backup_gain))
        .then_with(|| compare(left.this_week_gain, right.this_week_gain))
        .then_with(|| right.drop.is_some().cmp(&left.drop.is_some()))
        .then_with(|| compare(left.projected, right.projected))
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
    let position = options.position.as_ref().map(|p| p.trim().to_uppercase());
    if position
        .as_ref()
        .is_some_and(|p| !["QB", "RB", "WR", "TE", "K", "DST"].contains(&p.as_str()))
    {
        return Err(Error::Invalid(
            "Position must be QB, RB, WR, TE, K or DST".into(),
        ));
    }
    let usage = crate::inseason::recent_usage(state, query, week);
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
    let starters: Vec<_> = optimize_lineup_prepared(state, &before, &scenario, week)?
        .starters
        .into_iter()
        .filter_map(|s| s.player_id)
        .collect();
    let compare_package = |left: &WaiverCandidate, right: &WaiverCandidate| {
        compare(left, right, options.horizon).then_with(|| {
            let drops_starter = |candidate: &WaiverCandidate| {
                candidate
                    .drop
                    .as_ref()
                    .is_some_and(|id| starters.contains(id))
            };
            drops_starter(right).cmp(&drops_starter(left))
        })
    };
    let backup_before: Vec<_> = starters
        .iter()
        .map(|absent| {
            let ids: Vec<_> = before.iter().filter(|id| *id != absent).cloned().collect();
            lineup_values(state, &ids, &scenario, Some(week)).map(|v| best_assignment(&v).1)
        })
        .collect::<Result<_>>()?;
    let backup_summaries: Vec<Vec<_>> = mean_roster
        .additions
        .iter()
        .map(|a| {
            starters
                .iter()
                .map(|absent| {
                    let ids: Vec<_> = a
                        .roster
                        .iter()
                        .filter(|id| *id != absent)
                        .cloned()
                        .collect();
                    lineup_values(state, &ids, &scenario, Some(week))
                        .map(|v| AdditionSummary::new(&v, state.config.starters.len()))
                })
                .collect::<Result<_>>()
        })
        .collect::<Result<_>>()?;
    let owned: BTreeSet<_> = state.rosters.iter().map(|entry| &entry.player_id).collect();
    let mut candidates = Vec::new();
    let mut alternatives = Vec::new();
    for player in state.players.values().filter(|player| {
        !owned.contains(&player.id)
            && position
                .as_ref()
                .is_none_or(|p| player.position.eq_ignore_ascii_case(p))
    }) {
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
                    let missing_forecast_players: Vec<_> = relevant
                        .iter()
                        .filter(|player| {
                            available_for_week(player, Some(*week), &scenario)
                                && scenario.projection(&player.id, *week).is_none()
                        })
                        .map(|p| p.id.clone())
                        .collect();
                    let known = missing_forecast_players.is_empty();
                    let candidate_points = available_for_week(player, Some(*week), &scenario)
                        .then(|| scenario.projection(&player.id, *week))
                        .flatten();
                    let modeled_gain = scenario_summaries[alternative_index][index]
                        .added_points(candidate_points, &slots)
                        - scenario_before[index];
                    WaiverWeek {
                        conditional_gain: (!known
                            && (candidate_points.is_some()
                                || !available_for_week(player, Some(*week), &scenario)))
                        .then_some(modeled_gain),
                        missing_forecast_players,
                        projected: scenario.projection(&player.id, *week),
                        starts: known.then(|| {
                            scenario_summaries[alternative_index][index]
                                .addition(candidate_points, &slots)
                                .1
                        }),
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
            let starts_in_weeks: Vec<_> = weekly
                .iter()
                .filter(|w| w.starts == Some(true))
                .map(|w| w.week)
                .collect();
            let bye_cover_weeks: Vec<_> = weekly
                .iter()
                .filter(|w| {
                    w.starts == Some(true)
                        && w.gain.is_some_and(|g| g > 1e-9)
                        && starters.iter().any(|id| {
                            state.players[id].bye_week == Some(w.week)
                                && affected.contains(&state.players[id].position.to_uppercase())
                        })
                })
                .map(|w| w.week)
                .collect();
            let target_known = weekly[0].gain.is_some();
            let candidate_points = available_for_week(player, Some(week), &scenario)
                .then(|| scenario.projection(&player.id, week))
                .flatten();
            let mut backup: Option<(f64, String)> = None;
            let mut backup_loss: Option<(f64, String)> = None;
            if target_known {
                for (index, absent) in starters
                    .iter()
                    .enumerate()
                    .filter(|(_, id)| alternative.drop.as_ref() != Some(*id))
                {
                    let gain = backup_summaries[alternative_index][index]
                        .added_points(candidate_points, &slots)
                        - backup_before[index]
                        - weekly[0].gain.unwrap_or(0.);
                    let gain = if gain.abs() < 1e-9 { 0. } else { gain };
                    if backup_loss.as_ref().is_none_or(|(old, _)| gain < *old) {
                        backup_loss = Some((gain.min(0.), absent.clone()));
                    }
                    if backup.as_ref().is_none_or(|(old, _)| gain > *old) {
                        backup = Some((gain, absent.clone()));
                    }
                }
            }
            let backup_gain = backup.as_ref().map(|(gain, _)| *gain);
            let backup_for = backup.and_then(|(gain, id)| (gain > 1e-9).then_some(id));
            let recommendation_reason = if weekly[0].gain.is_none() {
                "incomplete_forecasts"
            } else if weekly[0].gain.is_some_and(|g| g > 1e-9) {
                "start_now"
            } else if !bye_cover_weeks.is_empty() {
                "bye_cover"
            } else if weekly
                .iter()
                .skip(1)
                .any(|w| w.gain.is_some_and(|g| g > 1e-9))
            {
                "later_starter"
            } else if backup_gain.is_some_and(|g| g > 0.) {
                "backup_upgrade"
            } else {
                "no_lineup_gain"
            };
            let usage = usage.get(&player.id).cloned().unwrap_or_default();
            let candidate = WaiverCandidate {
                projected: scenario.projection(&player.id, week),
                recent_average: usage.recent_average,
                recent_opportunities: usage.recent_opportunities,
                opportunity_change: usage.opportunity_change,
                observations: usage.observations,
                backup_gain,
                backup_loss: backup_loss.as_ref().map(|(loss, _)| *loss),
                backup_loss_for: backup_loss.and_then(|(loss, id)| (loss < -1e-9).then_some(id)),
                backup_for,
                starts_in_weeks,
                bye_cover_weeks,
                recommendation_reason: recommendation_reason.into(),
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
                    .is_none_or(|old| compare_package(&candidate, old).is_gt())
            {
                same_position = Some(candidate.clone());
            }
            if best
                .as_ref()
                .is_none_or(|old| compare_package(&candidate, old).is_gt())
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
        candidates.extend(best);
        alternatives.extend(same_position);
    }
    candidates.sort_by(|left, right| {
        compare(right, left, options.horizon).then_with(|| left.add.cmp(&right.add))
    });
    let mut recommendations = Vec::new();
    let mut recommended_positions = BTreeSet::new();
    let mut packages: Vec<_> = candidates.iter().chain(&alternatives).collect();
    packages.sort_by(|left, right| {
        compare(right, left, options.horizon).then_with(|| left.add.cmp(&right.add))
    });
    for candidate in packages.into_iter().filter(|c| {
        c.this_week_gain.is_some_and(|g| g >= 0.)
            && (options.horizon == WaiverHorizon::Week || c.remaining_gain.is_some_and(|g| g >= 0.))
            && c.backup_loss.is_none_or(|g| g >= -1e-9)
            && (c.this_week_gain.is_some_and(|g| g >= 0.05)
                || c.backup_gain.is_some_and(|g| g >= 0.05)
                || c.weekly.iter().any(|w| {
                    c.bye_cover_weeks.contains(&w.week) && w.gain.is_some_and(|g| g >= 0.05)
                }))
    }) {
        if recommended_positions.insert(state.players[&candidate.add].position.clone()) {
            recommendations.push(candidate.clone());
            if recommendations.len() == 3 {
                break;
            }
        }
    }
    let total_candidates = candidates.len();
    candidates.truncate(options.limit);
    alternatives.retain(|alternative| {
        candidates
            .iter()
            .any(|candidate| candidate.add == alternative.add)
    });
    let mut warnings = vec![
        "Candidates list unique available players with weekly forecasts, including zero, negative and unknown lineup gains. Alternative drops are separate packages for the same listed players; limit counts players. Only recommendations require supported positive improvements.".into(),
        "conditional_gain assumes the listed missing-forecast players are unavailable, and remains separate from exact gain. It is a sensitivity scenario, not an imputed forecast or recommendation. Unknown comparisons rank by this scenario, then candidate forecast.".into(),
        "Weekly gain is the change in the team's optimized starting total, not the added player's projected score. Zero can mean the player stays on the bench. starts and projected expose that distinction.".into(),
        "Backup gain is additional package lift when the named current starter is absent, beyond the normal starting-lineup gain. It is a conditional scenario, not expected points or an injury probability. Backup loss is the worst additional loss across the same scenarios; recommendations exclude packages that reduce that cover. Recommendations diversify positions, require at least 0.05 points of positive modeled lift, and do not apply market boosts. Candidate projections, starts and backup gains use the selected optimism scenario; mean_gain remains consensus.".into(),
        "Recent opportunities are carries plus targets across observed games; QB pass attempts are not included. Missing actuals and forecasts remain unknown.".into(),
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
        alternatives,
        total_candidates,
        missing_forecast_players: before
            .iter()
            .filter(|id| {
                available_for_week(&state.players[*id], Some(week), &scenario)
                    && scenario.projection(id, week).is_none()
            })
            .cloned()
            .collect(),
        position,
        recommendations,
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
