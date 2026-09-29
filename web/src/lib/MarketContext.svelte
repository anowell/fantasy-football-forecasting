<script lang="ts">
  import { league, message } from './league';
  interface Snapshot {
    total: number | null;
    home_spread: number | null;
    home_moneyline: number | null;
    away_moneyline: number | null;
    home_implied_points: number | null;
    away_implied_points: number | null;
  }
  interface Game {
    game_id: string;
    home: string;
    away: string;
    kickoff: string;
    status: string;
    provider: string | null;
    provider_updated_at: number | null;
    opening: Snapshot;
    latest: Snapshot;
    warnings: string[];
  }
  interface Markets {
    season: number;
    week: number;
    fetched_at: number;
    provider_updated_at: number | null;
    source_url: string;
    stale: boolean;
    warnings: string[];
    games: Game[];
  }
  let { season, week, rosterTeams }: { season: number; week: number; rosterTeams: string[] } =
    $props();
  let markets = $state<Markets | null>(null);
  let loading = $state(false);
  let error = $state('');
  let request = $state(0);
  const aliases: Record<string, string> = { WAS: 'WSH', JAC: 'JAX', LA: 'LAR' };
  const canonical = (team: string) => aliases[team.toUpperCase()] ?? team.toUpperCase();
  let teams = $derived(new Set(rosterTeams.map(canonical)));
  let games = $derived(
    markets?.games.filter(
      (game) => teams.has(canonical(game.home)) || teams.has(canonical(game.away)),
    ) ?? [],
  );
  $effect(() => {
    const selectedSeason = season;
    const selectedWeek = week;
    request;
    let active = true;
    markets = null;
    loading = true;
    error = '';
    league
      .get<Markets>(`/api/analysis/markets?season=${selectedSeason}&week=${selectedWeek}`)
      .then((result) => {
        if (active) markets = result;
      })
      .catch((cause) => {
        if (active) error = message(cause);
      })
      .finally(() => {
        if (active) loading = false;
      });
    return () => {
      active = false;
    };
  });
  function points(value: number | null) {
    return value === null ? '—' : value.toLocaleString(undefined, { maximumFractionDigits: 2 });
  }
  function signed(value: number | null) {
    return value === null ? '—' : `${value > 0 ? '+' : ''}${points(value)}`;
  }
</script>

<section class="panel section-gap market-context" aria-labelledby="markets-title">
  <div class="panel-head">
    <h2 id="markets-title">No validated market adjustment</h2>
    <button disabled={loading} onclick={() => request++}
      >{loading ? 'Loading…' : error ? 'Retry markets' : 'Refresh markets'}</button
    >
  </div>
  <div class="panel-body stack">
    <p>
      Game lines do not establish a player edge. A fantasy adjustment needs matched, priced player
      props and a model validated against weekly expert forecasts.
    </p>
    {#if loading}
      <p class="muted" role="status">Loading game markets…</p>
    {:else if error}
      <p class="amber" role="status">Market data unavailable. {error}</p>
    {:else if markets}
      <small class:amber={markets.stale}>
        {markets.stale ? 'Last successful observation' : 'Observed'}
        {new Date(markets.fetched_at * 1000).toLocaleString()} · {season}
        · Opening → latest available · Refresh cached for 5 minutes
      </small>
      <details class="game-context">
        <summary>Game market context · Week {week} · {games.length} roster games</summary>
        {#if games.length}
          <!-- svelte-ignore a11y_no_noninteractive_tabindex (Keyboard users need to scroll this table horizontally.) -->
          <div class="market-table" role="region" aria-label="Roster game markets" tabindex="0">
            <table>
              <thead
                ><tr
                  ><th>Game</th><th>Total</th><th>Home spread</th><th>Team implied points</th><th
                    >Details</th
                  ></tr
                ></thead
              >
              <tbody>
                {#each games as game (game.game_id)}
                  <tr>
                    <td
                      ><strong>{game.away} @ {game.home}</strong><small
                        >{new Date(game.kickoff).toLocaleString(undefined, {
                          month: 'short',
                          day: 'numeric',
                          hour: 'numeric',
                          minute: '2-digit',
                        })}</small
                      ><small
                        >{game.status
                          .replace('STATUS_', '')
                          .replaceAll('_', ' ')
                          .toLowerCase()}</small
                      ></td
                    >
                    <td
                      >{points(game.opening.total)} →
                      <strong>{points(game.latest.total)}</strong></td
                    >
                    <td
                      >{game.home}
                      {signed(game.opening.home_spread)} →
                      <strong>{signed(game.latest.home_spread)}</strong></td
                    >
                    <td>
                      <span
                        >{game.away}
                        {points(game.opening.away_implied_points)} →
                        <strong>{points(game.latest.away_implied_points)}</strong></span
                      >
                      <span
                        >{game.home}
                        {points(game.opening.home_implied_points)} →
                        <strong>{points(game.latest.home_implied_points)}</strong></span
                      >
                    </td>
                    <td
                      ><details>
                        <summary aria-label={`Market details for ${game.away} at ${game.home}`}
                          >Source & moneyline</summary
                        >
                        <p>
                          {game.provider ?? 'Provider unavailable'} via ESPN · {game.status
                            .replace('STATUS_', '')
                            .toLowerCase()}
                        </p>
                        <p>
                          Moneyline (American): {game.away}
                          {signed(game.opening.away_moneyline)} → {signed(
                            game.latest.away_moneyline,
                          )}; {game.home}
                          {signed(game.opening.home_moneyline)} → {signed(
                            game.latest.home_moneyline,
                          )}
                        </p>
                        <p>
                          Provider update: {game.provider_updated_at
                            ? new Date(game.provider_updated_at * 1000).toLocaleString()
                            : 'unavailable'}
                        </p>
                        {#each game.warnings as warning}<p class="amber">{warning}</p>{/each}
                      </details></td
                    >
                  </tr>
                {/each}
              </tbody>
            </table>
          </div>
          <small class="muted"
            >Negative home spread favors the home team. Implied points are game scoring totals, not
            fantasy points. Missing values appear as —.</small
          >
        {:else}
          <p class="muted">Market data unavailable for this roster’s NFL teams in Week {week}.</p>
        {/if}
      </details>
      <details>
        <summary>Source & timing</summary>
        <p>
          <a href={markets.source_url} target="_blank" rel="noreferrer">ESPN scoreboard</a> · No provider
          update timestamp supplied.
        </p>
        {#each markets.warnings as warning}<p class:amber={markets.stale}>{warning}</p>{/each}
      </details>
    {/if}
  </div>
</section>

<style>
  .market-context {
    min-width: 0;
  }
  .market-table {
    overflow-x: auto;
    max-width: 100%;
  }
  table {
    width: 100%;
    font-size: 12px;
  }
  th,
  td {
    padding: 10px;
    text-align: left;
    vertical-align: top;
  }
  td:not(:last-child) {
    white-space: nowrap;
  }
  td small,
  td span {
    display: block;
  }
  td small {
    color: var(--muted);
    margin-top: 4px;
  }
  td details {
    min-width: 150px;
    max-width: 240px;
  }
  td details p {
    margin: 8px 0;
  }
</style>
