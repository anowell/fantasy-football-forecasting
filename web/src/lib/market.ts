import { readable } from 'svelte/store';
import { league } from './league';

export interface MarketSnapshot {
  total: number | null;
  home_spread: number | null;
  home_implied_points: number | null;
  away_implied_points: number | null;
}
export interface GameMarket {
  game_id: string;
  home: string;
  away: string;
  kickoff: string;
  status: string;
  provider: string | null;
  provider_updated_at: number | null;
  opening: MarketSnapshot;
  latest: MarketSnapshot;
  warnings: string[];
}
export interface Markets {
  season: number;
  week: number;
  fetched_at: number;
  provider_updated_at: number | null;
  source_url: string;
  stale: boolean;
  warnings: string[];
  games: GameMarket[];
}

const aliases: Record<string, string> = { WAS: 'WSH', JAC: 'JAX', LA: 'LAR' };
export const marketTeam = (team: string) => aliases[team.toUpperCase()] ?? team.toUpperCase();
const cache = new Map<string, { expires: number; promise: Promise<Markets> }>();

export function getMarkets(season: number, week: number): Promise<Markets> {
  const key = `${season}:${week}`;
  const cached = cache.get(key);
  if (cached && cached.expires > Date.now()) return cached.promise;
  const entry = {
    expires: Date.now() + 300_000,
    promise: league.get<Markets>(`/api/analysis/markets?season=${season}&week=${week}`),
  };
  entry.promise = entry.promise.catch((error) => {
    entry.expires = Date.now() + 30_000;
    throw error;
  });
  if (cache.size >= 64 && !cache.has(key)) cache.delete(cache.keys().next().value!);
  cache.set(key, entry);
  return entry.promise;
}

export const marketClock = readable(Date.now(), (set) => {
  set(Date.now());
  const timer = setInterval(() => set(Date.now()), 30_000);
  return () => clearInterval(timer);
});

export function playerMarket(
  markets: Markets,
  team: string,
  season: number,
  week: number,
  now = Date.now(),
) {
  if (markets.season !== season || markets.week !== week) return { state: 'mismatch' as const };
  if (!Number.isFinite(markets.fetched_at) || markets.fetched_at * 1000 > now)
    return { state: 'invalid_time' as const };
  if (markets.provider_updated_at !== null && markets.provider_updated_at * 1000 > now)
    return { state: 'invalid_time' as const };
  const canonical = marketTeam(team);
  const game = markets.games.find((entry) =>
    [marketTeam(entry.home), marketTeam(entry.away)].includes(canonical),
  );
  if (!game) return { state: 'unavailable' as const };
  const kickoff = Date.parse(game.kickoff);
  if (!Number.isFinite(kickoff)) return { state: 'invalid_time' as const };
  if (kickoff <= now || game.status !== 'STATUS_SCHEDULED')
    return { state: 'started' as const, game };
  if (game.provider_updated_at !== null && game.provider_updated_at * 1000 > now)
    return { state: 'invalid_time' as const };
  const home = marketTeam(game.home) === canonical;
  const side = home ? 'home_implied_points' : 'away_implied_points';
  const opposite = home ? 'away_implied_points' : 'home_implied_points';
  const delta = (latest: number | null, opening: number | null) =>
    latest !== null && opening !== null ? latest - opening : null;
  return {
    state:
      markets.stale || now - markets.fetched_at * 1000 > 300_000
        ? ('stale' as const)
        : ('ready' as const),
    game,
    team: canonical,
    opponent: home ? game.away : game.home,
    teamImplied: game.latest[side],
    opponentImplied: game.latest[opposite],
    teamImpliedChange: delta(game.latest[side], game.opening[side]),
    opponentImpliedChange: delta(game.latest[opposite], game.opening[opposite]),
    total: game.latest.total,
    totalChange: delta(game.latest.total, game.opening.total),
    spread: game.latest.home_spread === null ? null : game.latest.home_spread * (home ? 1 : -1),
  };
}
