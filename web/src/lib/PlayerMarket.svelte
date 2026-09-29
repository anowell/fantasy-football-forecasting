<script lang="ts">
  import { message } from './league';
  import { getMarkets, marketClock, playerMarket, type Markets } from './market';
  let {
    nflTeam,
    season,
    week,
    position,
  }: { nflTeam: string; season: number; week: number; position?: string } = $props();
  let markets = $state<Markets | null>(null);
  let error = $state('');
  let previousKey = '';
  const context = $derived(
    markets
      ? playerMarket(markets, nflTeam, season, week, Math.max($marketClock, Date.now()))
      : null,
  );
  $effect(() => {
    const currentSeason = season;
    const currentWeek = week;
    $marketClock;
    const key = `${currentSeason}:${currentWeek}`;
    if (key !== previousKey) {
      markets = null;
      error = '';
      previousKey = key;
    }
    let active = true;
    getMarkets(currentSeason, currentWeek)
      .then((value) => {
        if (active) {
          markets = value;
          error = '';
        }
      })
      .catch((cause) => {
        if (active) {
          markets = null;
          error = message(cause);
        }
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

<div class="player-market" aria-label={`${nflTeam} Week ${week} game market`}>
  {#if error}<span class="muted" title={error}>Game market unavailable</span>
  {:else if !context}<span class="muted">Loading game market…</span>
  {:else if context.state === 'ready' || context.state === 'stale'}
    <div
      class="market-values"
      title="NFL game points; these values do not adjust the player’s fantasy forecast."
    >
      <span>{context.game.away} @ {context.game.home}</span>
      <span>Total <strong>{points(context.total)}</strong></span>
      <span>{context.team} <strong>{signed(context.spread)}</strong></span>
      <span
        >{position === 'DST' ? `${context.opponent} implied` : `${context.team} implied`}
        <strong>{points(position === 'DST' ? context.opponentImplied : context.teamImplied)}</strong
        >{#if position === 'DST' ? context.opponentImpliedChange : context.teamImpliedChange}
          <span class="muted"
            >({signed(
              position === 'DST' ? context.opponentImpliedChange : context.teamImpliedChange,
            )} since open)</span
          >
        {/if}</span
      >
    </div>
    <details>
      <summary class:amber={context.state === 'stale'}
        >{context.state === 'stale' ? 'Older observation' : 'Market source'} · {markets
          ? new Date(markets.fetched_at * 1000).toLocaleTimeString([], {
              hour: 'numeric',
              minute: '2-digit',
            })
          : ''}</summary
      >
      <p>
        Since provider opening: total {signed(context.totalChange)}; {position === 'DST'
          ? context.opponent
          : context.team} implied {signed(
          position === 'DST' ? context.opponentImpliedChange : context.teamImpliedChange,
        )} NFL points. Opening time is unavailable.
      </p>
      <p>
        {context.game.provider ?? 'Provider unknown'} via
        <a href={markets?.source_url} target="_blank" rel="noreferrer">ESPN</a>
        · observed {markets ? new Date(markets.fetched_at * 1000).toLocaleString() : ''}. Provider
        update {context.game.provider_updated_at
          ? new Date(context.game.provider_updated_at * 1000).toLocaleString()
          : 'unknown'}.
      </p>
      <p>
        Kickoff {new Date(context.game.kickoff).toLocaleString()}. Implied scores combine total and
        spread; they are game context, not player fantasy points.
      </p>
      {#each context.game.warnings as warning}<p class="amber">{warning}</p>{/each}
      {#if markets?.stale}{#each markets.warnings as warning}<p class="amber">
            {warning}
          </p>{/each}{/if}
    </details>
  {:else if context.state === 'started'}<span class="muted"
      >Game not open for pregame comparison</span
    >
  {:else if context.state === 'mismatch'}<span class="muted"
      >Market week does not match this forecast</span
    >
  {:else if context.state === 'invalid_time'}<span class="amber"
      >Market timing unverified · values withheld</span
    >
  {:else}<span class="muted">No game market for {nflTeam} in Week {week}</span>{/if}
</div>

<style>
  .player-market {
    font-size: 11px;
    line-height: 1.5;
    white-space: normal;
    min-width: 0;
  }
  .market-values {
    display: flex;
    flex-wrap: wrap;
    gap: 3px 10px;
  }
  .market-values span {
    white-space: nowrap;
  }
  summary {
    color: var(--muted);
    cursor: pointer;
  }
  details p {
    margin: 6px 0;
  }
</style>
