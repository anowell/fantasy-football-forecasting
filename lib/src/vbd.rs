use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::{LeagueState, VonaModel, VorBaseline};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PositionalBaseline {
    pub position: String,
    pub player_id: Option<String>,
    pub rank: Option<usize>,
    pub points: Option<f64>,
    pub basis: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SimulatedTurn {
    pub pick: u32,
    pub team_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VonaContext {
    pub model: VonaModel,
    pub current_pick: Option<u32>,
    pub next_pick: Option<u32>,
    pub intervening_picks: Vec<SimulatedTurn>,
    pub assumption: String,
    pub warnings: Vec<String>,
}

struct Edge {
    to: usize,
    reverse: usize,
    remaining: usize,
}
#[derive(Default)]
struct Matching {
    edges: Vec<Vec<Edge>>,
}
impl Matching {
    fn node(&mut self) -> usize {
        self.edges.push(vec![]);
        self.edges.len() - 1
    }
    fn edge(&mut self, from: usize, to: usize, capacity: usize) {
        let reverse = self.edges[to].len();
        let index = self.edges[from].len();
        self.edges[from].push(Edge {
            to,
            reverse,
            remaining: capacity,
        });
        self.edges[to].push(Edge {
            to: from,
            reverse: index,
            remaining: 0,
        });
    }
    fn add_player(&mut self, start: usize, sink: usize) -> bool {
        let mut parent = vec![None; self.edges.len()];
        parent[start] = Some((start, 0));
        let mut queue = VecDeque::from([start]);
        while let Some(node) = queue.pop_front() {
            for (index, edge) in self.edges[node].iter().enumerate() {
                if edge.remaining == 0 || parent[edge.to].is_some() {
                    continue;
                }
                parent[edge.to] = Some((node, index));
                queue.push_back(edge.to);
            }
            if parent[sink].is_some() {
                break;
            }
        }
        if parent[sink].is_none() {
            return false;
        }
        let mut to = sink;
        while to != start {
            let (from, index) = parent[to].unwrap();
            let reverse = self.edges[from][index].reverse;
            self.edges[from][index].remaining -= 1;
            self.edges[to][reverse].remaining += 1;
            to = from;
        }
        true
    }
}

/// Residual reassignment prevents valuable flex choices from blocking required positional slots.
pub(crate) fn positional_baselines(
    state: &LeagueState,
    totals: &BTreeMap<String, f64>,
) -> BTreeMap<String, PositionalBaseline> {
    let mut ranked: Vec<_> = totals
        .iter()
        .filter_map(|(id, points)| state.players.get(id).map(|player| (player, *points)))
        .collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.id.cmp(&b.0.id)));
    let positions: BTreeSet<_> = state
        .config
        .starters
        .iter()
        .flat_map(|slot| slot.positions.iter().map(|p| p.to_uppercase()))
        .collect();
    let mut matching = Matching::default();
    let sink = matching.node();
    let mut entries: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for _ in &state.config.teams {
        let mut slots = Vec::new();
        for slot in &state.config.starters {
            let node = matching.node();
            matching.edge(node, sink, 1);
            slots.push((
                node,
                slot.positions
                    .iter()
                    .map(|p| p.to_uppercase())
                    .collect::<BTreeSet<_>>(),
            ));
        }
        for position in &positions {
            let input = matching.node();
            let output = matching.node();
            let limit = state
                .config
                .position_limits
                .iter()
                .find(|(p, _)| p.eq_ignore_ascii_case(position))
                .map_or(
                    state.config.starters.len() + state.config.bench_slots,
                    |(_, limit)| *limit,
                );
            matching.edge(input, output, limit);
            entries.entry(position.clone()).or_default().push(input);
            for (slot, allowed) in &slots {
                if allowed.contains(position) {
                    matching.edge(output, *slot, 1);
                }
            }
        }
    }
    let mut selected = BTreeSet::new();
    for (player, _) in &ranked {
        let node = matching.node();
        for target in entries
            .get(&player.position.to_uppercase())
            .into_iter()
            .flatten()
        {
            matching.edge(node, *target, 1);
        }
        if matching.add_player(node, sink) {
            selected.insert(player.id.as_str());
        }
    }
    let mut by_position: BTreeMap<String, Vec<_>> = BTreeMap::new();
    for (player, points) in ranked {
        by_position
            .entry(player.position.to_uppercase())
            .or_default()
            .push((player, points));
    }
    let demand: BTreeMap<String, usize> = by_position
        .iter()
        .map(|(position, players)| {
            (
                position.clone(),
                players
                    .iter()
                    .filter(|(player, _)| selected.contains(player.id.as_str()))
                    .count(),
            )
        })
        .collect();
    let starter_count: usize = demand.values().sum();
    let bench_total = state.config.teams.len() * state.config.bench_slots;
    let mut bench: BTreeMap<String, usize> = BTreeMap::new();
    if state.config.vor_baseline == VorBaseline::Waiver && starter_count > 0 {
        // Starter demand avoids the quarterback-heavy benches produced by raw-point rankings.
        for _ in 0..bench_total {
            let next = demand
                .iter()
                .filter(|(position, count)| {
                    **count > 0
                        && state
                            .config
                            .position_limits
                            .iter()
                            .find(|(p, _)| p.eq_ignore_ascii_case(position))
                            .is_none_or(|(_, limit)| {
                                **count + bench.get(*position).copied().unwrap_or(0)
                                    < state.config.teams.len() * limit
                            })
                })
                .max_by(|(a, ac), (b, bc)| {
                    let deficit = |position: &String, count: usize| {
                        bench_total as f64 * count as f64 / starter_count as f64
                            - bench.get(position).copied().unwrap_or(0) as f64
                    };
                    deficit(a, **ac)
                        .total_cmp(&deficit(b, **bc))
                        .then_with(|| b.cmp(a))
                })
                .map(|(position, _)| position.clone());
            if let Some(position) = next {
                *bench.entry(position).or_default() += 1;
            } else {
                break;
            }
        }
    }
    let mut baselines = BTreeMap::new();
    for (position, players) in by_position {
        let custom = state.config.vor_depth_overrides.get(&position).copied();
        let cutoff = if !positions.contains(&position) {
            None
        } else if let Some(rank) = custom {
            rank.checked_sub(1)
                .and_then(|index| players.get(index))
                .map(|(player, points)| (rank, player.id.clone(), *points))
        } else {
            let entry = match state.config.vor_baseline {
                VorBaseline::LastStarter => players
                    .iter()
                    .enumerate()
                    .rfind(|(_, (player, _))| selected.contains(player.id.as_str())),
                VorBaseline::Waiver => {
                    let depth = demand.get(&position).copied().unwrap_or(0)
                        + bench.get(&position).copied().unwrap_or(0);
                    players.get(depth).map(|entry| (depth, entry))
                }
            };
            entry.map(|(index, (player, points))| (index + 1, player.id.clone(), *points))
        };
        let basis = if custom.is_some() {
            "Configured positional rank"
        } else if state.config.vor_baseline == VorBaseline::LastStarter {
            "Last player at this position in the highest-valued feasible league-wide starter allocation, including flex"
        } else {
            "First player beyond estimated rostered depth; bench slots are allocated proportionally to feasible starter demand, capped by position limits"
        };
        baselines.insert(
            position.clone(),
            PositionalBaseline {
                position,
                rank: cutoff.as_ref().map(|value| value.0),
                player_id: cutoff.as_ref().map(|value| value.1.clone()),
                points: cutoff.map(|value| value.2),
                basis: basis.into(),
            },
        );
    }
    baselines
}
