import type { Player, Strategy, Transfer } from './types';
export interface AnalysisMeta {
  as_of: number;
  revision: number;
  season: number;
  week: number | null;
  evidence_count: number;
  latest_known_at: number | null;
  warnings: string[];
}
export interface PlayerAnalysis {
  player: Player;
  team_id: string | null;
  source: string | null;
  acquired_at: number | null;
  draft_pick: number | null;
  projected_points: number | null;
  actual_points: number | null;
  recent_points: number | null;
  recent_minus_projection: number | null;
  opportunity_change: number | null;
  weeks: {
    week: number;
    projected: number | null;
    actual: number | null;
    actual_minus_projected: number | null;
    opportunity: number | null;
  }[];
  signals: string[];
  meta: AnalysisMeta;
}
export interface TeamAnalysis {
  team_id: string;
  players: PlayerAnalysis[];
  lineups: {
    week: number;
    starters: { slot: string; player_id: string | null; projected_points: number | null }[];
    projected_points: number;
    complete: boolean;
  }[];
  projected_starting_points: number;
  projected_roster_points: number | null;
  actual_roster_points: number | null;
  position_points: Record<string, number>;
  signals: string[];
  meta: AnalysisMeta;
}
export interface DraftBoard {
  team_id: string;
  strategies: Strategy[];
  projection_sources: { source: string; latest_known_at: number; players: number }[];
  visible_projection_sources: string[];
  players: {
    player: Player;
    owner: string | null;
    pick: number | null;
    projected_points: number | null;
    recent_points: number | null;
    scores: { strategy: string; value: number | null; explanation: string }[];
    source_projections: {
      source: string;
      points: number | null;
      covered_weeks: number;
      expected_weeks: number;
      latest_known_at: number;
    }[];
  }[];
  meta: AnalysisMeta;
}
export interface StrategyGain {
  strategy: string;
  value: number | null;
  explanation: string;
}
export interface WaiverEvaluation {
  strategy_gains: StrategyGain[];
  team_id: string;
  add: string;
  drop: string | null;
  projected_gain: number;
  before_points: number;
  after_points: number;
  explanation: string;
}
export interface TradeEvaluation {
  transfers: Transfer[];
  teams: {
    strategy_gains: StrategyGain[];
    team_id: string;
    before_points: number;
    after_points: number;
    projected_gain: number;
    recent_points_change: number | null;
    required_drops: string[];
  }[];
  warnings: string[];
}
export interface OpponentProfile {
  team_id: string;
  observations: number;
  excluded_observations: number;
  alignments: {
    action: string;
    strategy: string;
    comparable_decisions: number;
    top_choice_count: number;
    mean_chosen_percentile: number;
    shrunk_alignment: number;
  }[];
  explanation: string;
}
