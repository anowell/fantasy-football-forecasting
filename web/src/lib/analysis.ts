import type {
  EspnRankFormat,
  Player,
  Strategy,
  Transfer,
  ValueProjection,
  VonaModel,
} from './types';
export interface AnalysisMeta {
  lineup_basis: 'season_total_proxy' | 'weekly_lineups';
  selected_projection_sources: string[] | null;
  scoring_fingerprint: string;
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
  season_total_starting_points: number | null;
  projected_roster_points: number | null;
  actual_roster_points: number | null;
  position_points: Record<string, number>;
  signals: string[];
  meta: AnalysisMeta;
}
export interface VorBaseline {
  position: string;
  player_id: string | null;
  rank: number | null;
  points: number | null;
  basis: string;
}
export interface VonaContext {
  model: VonaModel;
  current_pick: number | null;
  next_pick: number | null;
  intervening_picks: { pick: number; team_id: string }[];
  assumption: string;
  warnings: string[];
}
export interface DraftBoard {
  value_projection: ValueProjection;
  upside_optimism: number;
  upside_basis: string;
  espn_rank_source: {
    source: string;
    source_url: string;
    field: string;
    format: EspnRankFormat;
    season: number;
    horizon: 'pre_draft';
    players: number;
    latest_known_at: number | null;
    latest_effective_at: number | null;
  };
  vor_baselines: VorBaseline[];
  reference_vor_baselines: VorBaseline[];
  vona: VonaContext;
  estimated_stats: string[];
  reference_estimated_stats: string[];
  team_id: string;
  strategies: Strategy[];
  selected_projection_sources: string[] | null;
  last_season: number;
  reference_scoring: {
    id: string;
    label: string;
    scoring: Record<string, number>;
    scoring_fingerprint: string;
    basis: string;
  } | null;
  projection_sources: {
    source: string;
    latest_known_at: number;
    players: number;
    scoring_basis: string;
    horizons: ('season_total' | 'weekly')[];
  }[];
  visible_projection_sources: string[];
  players: {
    player: Player;
    espn_rank: number | null;
    espn_rank_known_at: number | null;
    espn_rank_effective_at: number | null;
    vona_baseline_player_id: string | null;
    vona_baseline_points: number | null;
    reference_vona_baseline_player_id: string | null;
    reference_vona_baseline_points: number | null;
    owner: string | null;
    pick: number | null;
    projected_points: number | null;
    upside_points: number | null;
    reference_upside_points: number | null;
    value_projected_points: number | null;
    recent_points: number | null;
    last_season_points: number | null;
    last_season_covered_weeks: number;
    projected_covered_weeks: number | null;
    projected_estimated_stats: string[];
    reference_projected_estimated_stats: string[];
    reference_projected_points: number | null;
    reference_projected_covered_weeks: number | null;
    reference_scores: { strategy: string; value: number | null; explanation: string }[];
    last_season_reference_points: number | null;
    last_season_reference_covered_weeks: number;
    scores: { strategy: string; value: number | null; explanation: string }[];
    source_projections: {
      source: string;
      points: number | null;
      horizon: 'season_total' | 'weekly';
      estimated_stats: string[];
      covered_weeks: number | null;
      expected_weeks: number | null;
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
export interface Observation {
  week: number;
  points: number | null;
  opportunities: number | null;
}
export interface WaiverCandidate {
  projected: number | null;
  recent_average: number | null;
  recent_opportunities: number | null;
  opportunity_change: number | null;
  observations: Observation[];
  backup_gain: number | null;
  backup_loss: number | null;
  backup_loss_for: string | null;
  backup_for: string | null;
  starts_in_weeks: number[];
  bye_cover_weeks: number[];
  recommendation_reason: string;
  add: string;
  drop: string | null;
  this_week_gain: number | null;
  later_weeks_gain: number | null;
  remaining_gain: number | null;
  mean_this_week_gain: number | null;
  mean_later_weeks_gain: number | null;
  mean_remaining_gain: number | null;
  known_later_weeks_gain: number;
  known_remaining_gain: number;
  covered_weeks: number;
  total_weeks: number;
  weekly: {
    week: number;
    conditional_gain: number | null;
    missing_forecast_players: string[];
    gain: number | null;
    mean_gain: number | null;
    projected: number | null;
    starts: boolean | null;
  }[];
}
export interface WaiverReport {
  alternatives: WaiverCandidate[];
  total_candidates: number;
  missing_forecast_players: string[];
  position: string | null;
  recommendations: WaiverCandidate[];
  revision: number;
  team_id: string;
  week: number;
  through_week: number;
  horizon: 'week' | 'remaining';
  optimism: number;
  warnings: string[];
  candidates: WaiverCandidate[];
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

export const waiverReasons: Record<string, string> = {
  start_now: 'Improves this week’s starting lineup',
  bye_cover: 'Adds coverage for an upcoming bye',
  later_starter: 'Improves a later starting lineup',
  backup_upgrade: 'Strengthens backup coverage',
  no_lineup_gain: 'No starting-lineup improvement measured',
  incomplete_forecasts: 'Exact lift unavailable: missing roster forecasts',
};
