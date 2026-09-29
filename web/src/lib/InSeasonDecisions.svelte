<script lang="ts">
  import { league, message } from './league';
  import { matches, number } from './search';
  import PlayerName from './PlayerName.svelte';

  interface PlayerDecision {
    bench_cover: { unavailable_player_id: string; gain: number }[];
    player_id: string;
    owner: string | null;
    observations: { week: number; points: number | null; opportunities: number | null }[];
    games_observed: number;
    recent_average: number | null;
    opportunity_change: number | null;
    projected: number | null;
    forecasts: {
      source: string;
      points: number | null;
      change: number | null;
      observed_at: number;
      withdrawn: boolean;
      excluded_stats?: string[];
    }[];
    forecast_change: number | null;
    starter: boolean;
    injury_replacement_gain: number | null;
  }
  interface Decisions {
    season: number;
    week: number;
    as_of: number;
    team: string;
    revision: number;
    warnings: string[];
    players: PlayerDecision[];
  }
  let {
    season,
    week,
    team,
    onweek,
  }: { season: number; week?: number; team: string; onweek: (week: number) => void } = $props();
  let report = $state<Decisions | null>(null);
  let error = $state('');
  let loading = $state(false);
  let request = $state(0);
  let view = $state('roster');
  let search = $state('');
  let position = $state('');
  let sort = $state('projected');
  let limit = $state(20);
  let scroller = $state<HTMLDivElement>();
  const snapshot = $derived($league.state!);
  const reserveIds = $derived(
    new Set(snapshot.rosters.filter((r) => r.reserve).map((r) => r.player_id)),
  );
  const teamReserveCount = $derived(
    snapshot.rosters.filter((r) => r.team_id === team && r.reserve).length,
  );
  const positions = ['QB', 'RB', 'WR', 'TE', 'K', 'DST'];
  const rows = $derived(
    (report?.players ?? [])
      .filter((row) => {
        const player = snapshot.players[row.player_id];
        return (
          player &&
          (view === 'watchlist'
            ? row.owner !== team
            : row.owner === team && reserveIds.has(row.player_id) === (view === 'reserve')) &&
          (!position || player.position === position) &&
          matches(player, search)
        );
      })
      .toSorted((a, b) => {
        const field = sort as
          | 'projected'
          | 'opportunity_change'
          | 'forecast_change'
          | 'recent_average'
          | 'injury_replacement_gain';
        return (
          (b[field] ?? -Infinity) - (a[field] ?? -Infinity) ||
          a.player_id.localeCompare(b.player_id)
        );
      }),
  );
  $effect(() => {
    view;
    search;
    position;
    sort;
    if (scroller) scroller.scrollLeft = 0;
  });
  $effect(() => {
    const revision = snapshot.revision;
    const params = new URLSearchParams({ season: String(season), team });
    if (week !== undefined) params.set('week', String(week));
    request;
    let live = true;
    report = null;
    loading = true;
    error = '';
    league
      .get<Decisions>(`/api/analysis/decisions?${params}`)
      .then((result) => {
        if (live) {
          report = result;
          onweek(result.week);
        }
      })
      .catch((cause) => {
        if (live) error = message(cause);
      })
      .finally(() => {
        if (live) loading = false;
      });
    return () => {
      live = false;
    };
  });
  function signed(value: number | null) {
    return value === null ? '—' : `${value > 0 ? '+' : ''}${number(value)}`;
  }
  function ownerName(owner: string) {
    return snapshot.config.teams.find((entry) => entry.id === owner)?.name ?? owner;
  }
</script>

<section class="panel section-gap inseason-decisions" aria-labelledby="decisions-title">
  <div class="panel-head">
    <div>
      <h2 id="decisions-title">Roster decisions{report ? ` · Week ${report.week}` : ''}</h2>
      <small class="muted">Recent production, changing forecasts, and bench coverage</small>
    </div>
    <button disabled={loading} onclick={() => request++}
      >{loading ? 'Updating…' : 'Refresh decisions'}</button
    >
  </div>
  <div class="panel-body stack">
    <div class="toolbar">
      <button
        class:active={view === 'roster'}
        aria-pressed={view === 'roster'}
        onclick={() => {
          view = 'roster';
          limit = 20;
        }}>Roster</button
      >
      <button
        class:active={view === 'reserve'}
        aria-pressed={view === 'reserve'}
        onclick={() => {
          view = 'reserve';
          limit = 20;
        }}>IR ({teamReserveCount})</button
      >
      <button
        class:active={view === 'watchlist'}
        aria-pressed={view === 'watchlist'}
        onclick={() => {
          view = 'watchlist';
          limit = 20;
        }}>Watchlist</button
      >
    </div>
    {#if view === 'watchlist'}
      <p>
        Investigate players outside this roster. Ownership reflects saved rosters; confirm
        availability before a claim or trade. These are comparison candidates, not recommended
        acquisitions.
      </p>
    {:else if view === 'reserve'}
      <p>
        Injured reserve is separate from the bench. These players stay owned, are excluded from
        active lineups, and need an open active spot before activation.
      </p>
    {:else}
      <p>
        Compare recent workload with the next forecast before changing a starter or dropping depth.
        Missing observations stay unknown.
      </p>
    {/if}
    <div class="decision-filters">
      <label
        >Find player<input
          type="search"
          bind:value={search}
          placeholder="Name or NFL team"
        /></label
      >
      <label
        >Position<select bind:value={position}
          ><option value="">All positions</option>{#each positions as value}<option {value}
              >{value}</option
            >{/each}</select
        ></label
      >
      <label
        >Order by<select bind:value={sort}>
          <option value="projected">Weekly forecast</option>
          <option value="opportunity_change">Volume increase</option>
          <option value="forecast_change">Forecast increase</option>
          <option value="recent_average">Recent points / observed game</option>
          <option value="injury_replacement_gain">Bench cover</option>
        </select></label
      >
    </div>
    {#if loading}<p role="status">Loading weekly decisions…</p>
    {:else if error}<p class="amber" role="status">Decision data unavailable. {error}</p>
    {:else if report}
      <p class="muted decision-guide">
        Actuals: points / carries + targets. QB volume excludes passes. Volume change compares the
        latest week with prior observed weeks. Forecast change compares the same target week across
        captures.
      </p>
      <!-- svelte-ignore a11y_no_noninteractive_tabindex (Keyboard users need to scroll the comparison.) -->
      <div
        bind:this={scroller}
        class="decision-table"
        role="region"
        aria-label="Weekly player decisions"
        tabindex="0"
      >
        <table>
          <thead
            ><tr
              ><th>Player / roster role</th><th>Recent actuals</th><th>Volume change</th><th
                >Week {report.week} forecast</th
              ><th>Bench cover</th><th>Evidence</th></tr
            ></thead
          >
          <tbody>
            {#each rows.slice(0, limit) as row (row.player_id)}
              <tr>
                <td
                  ><PlayerName player={snapshot.players[row.player_id]} />
                  <small
                    >{snapshot.players[row.player_id].position} · {row.owner === team
                      ? reserveIds.has(row.player_id)
                        ? 'IR'
                        : row.starter
                          ? 'Projected starter'
                          : 'Bench'
                      : row.owner
                        ? `${ownerName(row.owner)} · trade only`
                        : 'Unclaimed in saved rosters'}</small
                  >
                </td>
                <td
                  ><div class="observations">
                    {#each row.observations as observation}<span
                        ><small>W{observation.week}</small><strong
                          >{number(observation.points)}</strong
                        ><small>{number(observation.opportunities)} vol.</small></span
                      >{:else}<span class="muted">No prior weeks</span>{/each}
                  </div>
                  <small
                    >{row.games_observed} observed · {number(row.recent_average)} pts / game</small
                  ></td
                >
                <td>{signed(row.opportunity_change)}<small>carries + targets</small></td>
                <td
                  ><strong>{number(row.projected)} pts</strong><small
                    >{signed(row.forecast_change)} revision</small
                  ><small
                    >{row.forecasts.filter(
                      (forecast) => forecast.points !== null && !forecast.withdrawn,
                    ).length} usable sources</small
                  ></td
                >
                <td
                  >{row.injury_replacement_gain === null
                    ? '—'
                    : `${signed(row.injury_replacement_gain)} pts`}<small
                    >{row.injury_replacement_gain === null
                      ? 'No measured contribution'
                      : 'Single starter loss'}</small
                  ></td
                >
                <td
                  ><details>
                    <summary
                      aria-label={`Decision evidence for ${snapshot.players[row.player_id].name}`}
                      >Sources & meaning</summary
                    >
                    <div class="source-detail">
                      {#each row.forecasts as forecast}<p>
                          <strong>{forecast.source}</strong><br />{forecast.withdrawn
                            ? 'Withdrawn'
                            : `${number(forecast.points)} pts`} · {signed(forecast.change)} revision<br
                          /><small
                            >Captured {new Date(
                              forecast.observed_at * 1000,
                            ).toLocaleString()}</small
                          >
                          {#if forecast.excluded_stats?.length}<br /><span class="amber"
                              >Excluded: missing {forecast.excluded_stats
                                .map((stat) => stat.replaceAll('_', ' '))
                                .join(', ')}.</span
                            >{/if}
                        </p>{:else}<p>No forecasts for this target week.</p>{/each}
                      <p>
                        Forecast: mean of usable selected sources. Revision: mean change among
                        sources with two comparable captures; source coverage can differ.
                      </p>
                      <p>
                        Bench cover: largest marginal starting-point contribution from this player
                        when one projected starter is removed and this roster is reoptimized. No
                        injury probability or future injury is assumed.
                      </p>
                      {#each row.bench_cover as scenario}
                        <p>
                          If {snapshot.players[scenario.unavailable_player_id]?.name ??
                            scenario.unavailable_player_id} is unavailable: {signed(scenario.gain)} starting
                          points from keeping this player.
                        </p>
                      {/each}
                      <p>Missing actuals do not establish a bye, inactivity, or zero production.</p>
                    </div>
                  </details></td
                >
              </tr>
            {:else}<tr><td colspan="6" class="empty">No players match this view.</td></tr>{/each}
          </tbody>
        </table>
      </div>
      {#if rows.length > limit}<button onclick={() => (limit += 20)}
          >Show more players ({rows.length - limit} remaining)</button
        >{/if}
      <details>
        <summary>Coverage & interpretation</summary>{#each report.warnings as warning}<p>
            {warning}
          </p>{/each}<small
          >Season {report.season} · evaluated {new Date(report.as_of * 1000).toLocaleString()} · revision
          {report.revision}</small
        >
      </details>
    {/if}
  </div>
</section>

<style>
  .inseason-decisions {
    min-width: 0;
  }
  .decision-filters {
    display: flex;
    flex-wrap: wrap;
    gap: 12px;
  }
  .decision-filters label {
    display: grid;
    gap: 5px;
    min-width: 0;
  }
  .decision-filters input,
  .decision-filters select {
    max-width: 100%;
  }
  .decision-guide {
    font-size: 12px;
  }
  .decision-table {
    overflow-x: auto;
    max-width: 100%;
  }
  table {
    width: 100%;
    font-size: 12px;
  }
  th,
  td {
    padding: 12px 10px;
    text-align: left;
    vertical-align: top;
  }
  td > small {
    display: block;
    color: var(--muted);
    margin-top: 5px;
  }
  .observations {
    display: flex;
    gap: 12px;
    white-space: nowrap;
  }
  .observations span {
    display: grid;
    gap: 3px;
  }
  .observations small {
    color: var(--muted);
  }
  .source-detail {
    width: 250px;
    white-space: normal;
  }
  @media (max-width: 600px) {
    .panel-head {
      flex-wrap: wrap;
      gap: 12px;
    }
    .decision-filters label {
      width: 100%;
    }
  }
</style>
