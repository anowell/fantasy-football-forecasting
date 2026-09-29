import { expect, spyOn, test } from 'bun:test';
import { league } from './league';
import { getMarkets, playerMarket, type Markets } from './market';

const now = Date.parse('2026-09-29T08:00Z');
function report(): Markets {
  return {
    season: 2026,
    week: 4,
    fetched_at: now / 1000 - 30,
    provider_updated_at: null,
    source_url: 'https://example.com/markets',
    stale: false,
    warnings: [],
    games: [
      {
        game_id: 'test',
        home: 'CLE',
        away: 'PIT',
        kickoff: '2026-10-02T00:15Z',
        status: 'STATUS_SCHEDULED',
        provider: 'Test provider',
        provider_updated_at: null,
        warnings: [],
        opening: {
          total: 40.5,
          home_spread: 2.5,
          home_implied_points: 19,
          away_implied_points: 21.5,
        },
        latest: {
          total: 38.5,
          home_spread: 2.5,
          home_implied_points: 18,
          away_implied_points: 20.5,
        },
      },
    ],
  };
}

test('player context uses the selected team side and preserves NFL scoring units', () => {
  const context = playerMarket(report(), 'PIT', 2026, 4, now);
  expect(context).toMatchObject({
    state: 'ready',
    team: 'PIT',
    opponent: 'CLE',
    spread: -2.5,
    teamImplied: 20.5,
    opponentImplied: 18,
    teamImpliedChange: -1,
    totalChange: -2,
  });
  expect(playerMarket(report(), 'CLE', 2026, 4, now)).toMatchObject({
    spread: 2.5,
    teamImplied: 18,
  });
  const alias = report();
  alias.games[0].away = 'LAR';
  expect(playerMarket(alias, 'LA', 2026, 4, now)).toMatchObject({ team: 'LAR', spread: -2.5 });
});

test('context withholds mismatched, future and started markets and marks old observations', () => {
  expect(playerMarket(report(), 'PIT', 2026, 5, now).state).toBe('mismatch');
  const future = report();
  future.fetched_at = now / 1000 + 60;
  expect(playerMarket(future, 'PIT', 2026, 4, now).state).toBe('invalid_time');
  const gameFuture = report();
  gameFuture.games[0].provider_updated_at = now / 1000 + 60;
  expect(playerMarket(gameFuture, 'PIT', 2026, 4, now).state).toBe('invalid_time');
  const started = report();
  started.games[0].status = 'STATUS_IN_PROGRESS';
  expect(playerMarket(started, 'PIT', 2026, 4, now).state).toBe('started');
  expect(playerMarket(report(), 'PIT', 2026, 4, Date.parse('2026-10-02T00:16Z')).state).toBe(
    'started',
  );
  const stale = report();
  stale.fetched_at -= 600;
  expect(playerMarket(stale, 'PIT', 2026, 4, now).state).toBe('stale');
});

test('missing lines and absent team games remain unknown', () => {
  const missing = report();
  missing.games[0].latest = {
    total: null,
    home_spread: null,
    home_implied_points: null,
    away_implied_points: null,
  };
  expect(playerMarket(missing, 'PIT', 2026, 4, now)).toMatchObject({
    teamImplied: null,
    spread: null,
    total: null,
    totalChange: null,
  });
  expect(playerMarket(missing, 'SEA', 2026, 4, now).state).toBe('unavailable');
});

test('concurrent player cards share one request for a season and week', async () => {
  const request = spyOn(league, 'get').mockResolvedValue(report());
  try {
    const results = await Promise.all(Array.from({ length: 20 }, () => getMarkets(2026, 4)));
    expect(request).toHaveBeenCalledTimes(1);
    expect(results.every((result) => result === results[0])).toBe(true);
    await getMarkets(2026, 4);
    expect(request).toHaveBeenCalledTimes(1);
    await getMarkets(2026, 5);
    expect(request).toHaveBeenCalledTimes(2);
  } finally {
    request.mockRestore();
  }
});
