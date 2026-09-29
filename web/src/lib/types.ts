export interface Team {
  id: string;
  name: string;
}
export interface Player {
  status_week?: number | null;
  id: string;
  name: string;
  nfl_team: string;
  number: number | null;
  position: string;
  bye_week: number | null;
  status: string;
}
export interface Slot {
  id: string;
  positions: string[];
}
export type EspnRankFormat = 'ppr' | 'standard' | 'superflex' | 'elimination';
export type ValueProjection = 'average' | 'upside' | { source: string };
export type VonaModel =
  'roster_marginal' | 'roster_needs_espn_rank' | 'projected' | 'espn_rank' | 'same_position_run';
export interface LeagueConfig {
  name: string;
  season: number;
  teams: Team[];
  my_team: string | null;
  starters: Slot[];
  bench_slots: number;
  reserve_slots: number;
  scoring: Record<string, number>;
  strategies: string[];
  vor_baseline: 'last_starter' | 'waiver';
  vor_depth_overrides: Record<string, number>;
  vona_model: VonaModel;
  espn_rank_format: EspnRankFormat;
  projection_columns: string[] | null;
  upside_optimism: number;
  show_upside: boolean;
  value_projection: ValueProjection;
  analysis_columns: string[] | null;
  draft_order: string[];
  snake: boolean;
  roster_locked: boolean;
  draft_locked: boolean;
  position_limits: Record<string, number>;
  rival_team: string | null;
}
export interface Evidence {
  withdrawn?: boolean;
  estimated_stats?: string[];
  unavailable_stats?: string[];
  scoring_fingerprint?: string;
  player_id: string;
  season: number;
  week: number | null;
  kind: 'projection' | 'actual';
  source: string;
  known_at: number;
  effective_at: number;
  points: number | null;
  stats: Record<string, number> | null;
  opportunity: number | null;
}
export interface RosterEntry {
  reserve: boolean;
  player_id: string;
  team_id: string;
  slot: string | null;
  acquired_at: number;
  source: string;
  draft_pick: number | null;
}
export interface DraftPick {
  pick: number;
  player_id: string;
  team_id: string;
}
export interface PlayerRanking {
  player_id: string;
  season: number;
  source: string;
  format: EspnRankFormat;
  rank: number;
  known_at: number;
  effective_at: number;
}
export interface LeagueState {
  rankings: PlayerRanking[];
  revision: number;
  config: LeagueConfig;
  players: Record<string, Player>;
  evidence: Evidence[];
  rosters: RosterEntry[];
  draft: DraftPick[];
}
export type Action =
  | { action: 'batch'; actions: Action[] }
  | { action: 'configure'; config: LeagueConfig }
  | { action: 'import'; players: Player[]; evidence: Evidence[] }
  | { action: 'import_rankings'; rankings: PlayerRanking[] }
  | { action: 'create_team'; id: string; name: string }
  | { action: 'remove_team'; team: string }
  | { action: 'add'; team: string; player: string; slot: string | null; source: string }
  | { action: 'drop'; team: string; player: string }
  | { action: 'set_slot'; team: string; player: string; slot: string | null }
  | { action: 'set_reserve'; team: string; player: string; reserve: boolean }
  | { action: 'trade'; transfers: Transfer[] }
  | { action: 'draft'; team: string; player: string; pick: number | null }
  | { action: 'correct_pick'; pick: number; team: string; player: string }
  | { action: 'remove_pick'; pick: number }
  | { action: 'insert_draft_slot'; pick: number }
  | { action: 'remove_draft_slot'; pick: number }
  | { action: 'move_pick'; from: number; to: number };
export interface Transfer {
  player: string;
  from: string;
  to: string;
}
export interface CommandRequest {
  id: string;
  expected_revision: number | null;
  effective_at: number;
  source: string;
  reason: string | null;
  action: Action;
}
export interface LeagueEvent {
  revision: number;
  id: string;
  recorded_at: number;
  effective_at: number;
  source: string;
  reason: string | null;
  action: Action;
  summary?: string;
  player_count?: number;
  evidence_count?: number;
}
export interface Strategy {
  id: string;
  version: string;
  label: string;
  unit: string;
  higher_is_better: boolean;
}
export interface Query {
  season: number;
  week: number | null;
  as_of: number;
}
