<script lang="ts">
  import { page } from '$app/state';
  import PlayerMarket from '$lib/PlayerMarket.svelte';
  import UsageHistory from '$lib/UsageHistory.svelte';
  import EspnSync from '$lib/EspnSync.svelte';
  import { league } from '$lib/league';
  import { number, queryString } from '$lib/search';
  import { waiverReasons, type WaiverCandidate, type WaiverReport } from '$lib/analysis';
  import PlayerName from '$lib/PlayerName.svelte';

  let selected = $state(page.url.searchParams.get('team') ?? '');
  let position = $state(page.url.searchParams.get('position') ?? '');
  const requestedWeek = Number(page.url.searchParams.get('week'));
  const initialWeek =
    Number.isInteger(requestedWeek) && requestedWeek >= 1 && requestedWeek <= 18
      ? requestedWeek
      : null;
  let week = $state(initialWeek ?? 1);
  let manualWeek = $state(initialWeek !== null);
  let resolvingWeek = $state(true);
  let weekError = $state('');
  let coverWeek = $state(0);
  let benchCover = $state<Record<string, { unavailable_player_id: string; gain: number }[]>>({});
  let endWeek = $state(17);
  let horizon = $state<'week' | 'remaining'>('week');
  let optimism = $state(0);
  let report = $state<WaiverReport | null>(null);
  let error = $state('');
  let loading = $state(true);
  let loadedQuery = $state('');
  let expanded = $state<string | null>(null);
  const snapshot = $derived($league.state!);
  const team = $derived(selected || snapshot.config.my_team || snapshot.config.teams[0]?.id || '');
  $effect(() => {
    const season = snapshot.config.season;
    const selectedTeam = team;
    const revision = snapshot.revision;
    let active = true;
    resolvingWeek = true;
    weekError = '';
    benchCover = {};
    league
      .get<{
        week: number;
        players?: {
          player_id: string;
          bench_cover: { unavailable_player_id: string; gain: number }[];
        }[];
      }>(`/api/analysis/decisions?season=${season}&team=${encodeURIComponent(selectedTeam)}`)
      .then((result) => {
        if (!active) return;
        if (!manualWeek && Number.isInteger(result.week)) week = result.week;
        coverWeek = result.week;
        benchCover = Object.fromEntries(
          (result.players ?? []).map((player) => [player.player_id, player.bench_cover ?? []]),
        );
      })
      .catch(() => {
        if (active)
          weekError =
            'Could not determine the upcoming week. Choose a week explicitly to compare waivers.';
      })
      .finally(() => {
        if (active) resolvingWeek = false;
      });
    return () => {
      active = false;
    };
  });
  const throughWeek = $derived(Math.max(week, endWeek));
  const incomplete = $derived(
    report?.candidates.filter((candidate) => candidate.covered_weeks < candidate.total_weeks)
      .length ?? 0,
  );
  const query = $derived(
    JSON.stringify([
      snapshot.revision,
      snapshot.config.season,
      team,
      week,
      throughWeek,
      horizon,
      optimism,
      position,
    ]),
  );
  const canRecord = $derived(
    !!report &&
      report.revision === snapshot.revision &&
      !loading &&
      !resolvingWeek &&
      (manualWeek || !weekError) &&
      !error &&
      loadedQuery === query &&
      $league.pending.length === 0,
  );

  $effect(() => {
    const currentQuery = query;
    if (resolvingWeek || (!manualWeek && weekError)) {
      loading = resolvingWeek;
      return;
    }
    const params = new URLSearchParams(queryString(snapshot.config.season, String(week), team));
    params.set('limit', '30');
    if (position) params.set('position', position);
    params.set('through_week', String(throughWeek));
    params.set('horizon', horizon);
    params.set('optimism', String(optimism));
    let live = true;
    loading = true;
    const timer = setTimeout(() => {
      league
        .get<WaiverReport>(`/api/analysis/waivers?${params}`)
        .then((result) => {
          if (!live) return;
          report = result;
          loadedQuery = currentQuery;
          error = '';
        })
        .catch((e) => {
          if (live) error = e.message;
        })
        .finally(() => {
          if (live) loading = false;
        });
    }, 180);
    return () => {
      live = false;
      clearTimeout(timer);
    };
  });

  function tone(value: number | null) {
    return value == null ? 'muted' : value > 0 ? 'lime' : value < 0 ? 'amber' : '';
  }
  function gain(value: number | null) {
    return `${value != null && value > 0 ? '+' : ''}${number(value)}`;
  }
  function record(candidate: WaiverCandidate) {
    if (!canRecord || !report) return;
    league.enqueue(
      {
        action: 'batch',
        actions: [
          ...(candidate.drop
            ? [{ action: 'drop' as const, team: report.team_id, player: candidate.drop }]
            : []),
          {
            action: 'add',
            team: report.team_id,
            player: candidate.add,
            slot: null,
            source: 'waiver',
          },
        ],
      },
      'waiver',
      'Recorded completed waiver acquisition',
    );
  }
</script>

{#snippet points(value: number | null, mean: number | null)}
  <span class={tone(value)}>{gain(value)}</span>
  {#if report && report.optimism > 0}<div class="baseline muted">{gain(mean)} consensus</div>{/if}
{/snippet}

<EspnSync />
<div class="page-heading">
  <div>
    <div class="eyebrow">MIDSEASON MOVES</div>
    <h1>Work the waiver wire</h1>
    <p style="margin:0">
      Compare starting-lineup improvements, including the cost of the same drop every week.
    </p>
  </div>
  <div class="toolbar">
    <label
      >Team<select
        aria-label="Waiver team"
        value={team}
        onchange={(e) => (selected = e.currentTarget.value)}
      >
        {#each snapshot.config.teams as t}<option value={t.id}>{t.name}</option>{/each}
      </select></label
    >
    <label
      >Week<select aria-label="Waiver week" bind:value={week} onchange={() => (manualWeek = true)}>
        {#each Array.from({ length: 18 }, (_, i) => i + 1) as w}<option value={w}>Week {w}</option
          >{/each}
      </select></label
    >
    <label
      >Season ends<select
        aria-label="Season ends"
        value={throughWeek}
        onchange={(e) => (endWeek = Number(e.currentTarget.value))}
      >
        {#each Array.from({ length: 19 - week }, (_, i) => i + week) as w}<option value={w}
            >Week {w}</option
          >{/each}
      </select></label
    >
  </div>
</div>

<div class="waiver-controls section-gap">
  <label
    >Position<select aria-label="Waiver position" bind:value={position}>
      <option value="">All positions</option>
      {#each ['QB', 'RB', 'WR', 'TE', 'K', 'DST'] as pos}<option value={pos}
          >{pos === 'DST' ? 'D/ST' : pos}</option
        >{/each}
    </select></label
  >
  <label
    >Prioritize<select aria-label="Waiver priority" bind:value={horizon}>
      <option value="week">This week</option><option value="remaining">Rest of season</option>
    </select></label
  >
  <div class="optimism-control">
    <label for="waiver-optimism"
      >Provider optimism <strong>{Math.round(optimism * 100)}%</strong></label
    >
    <input id="waiver-optimism" type="range" min="0" max="1" step="0.05" bind:value={optimism} />
    <p class="muted">
      Consensus at 0%; moves toward the highest selected provider at 100%. Source disagreement, not
      a probability or an outcome ceiling.
    </p>
  </div>
</div>
<p class="muted" aria-live="polite">
  {loading ? 'Updating opportunities…' : `${report?.candidates.length ?? 0} candidate packages`} · Gains
  are projected starting-lineup points. Zero lift means the move does not improve your starters; it does
  not mean the player scores zero.
</p>
{#if weekError && !manualWeek}<p class="amber" role="alert">{weekError}</p>{/if}
{#if error}<p class="amber" role="alert">{error}</p>{/if}
{#if report?.missing_forecast_players?.length}<p class="amber">
    Week {report.week} roster forecasts missing: {report.missing_forecast_players
      .map((id) => snapshot.players[id]?.name ?? id)
      .join(', ')}. Affected comparisons remain unknown.
  </p>{/if}
{#if incomplete > 0}<p class="amber">
    {incomplete} packages have missing weekly forecasts; covered subtotals exclude unknown weeks.
  </p>{/if}
{#if report?.warnings.length}
  <details class="coverage-details">
    <summary>Coverage and assumptions</summary>
    {#each report.warnings as warning}<p class="muted">{warning}</p>{/each}
  </details>
{/if}
<section class="panel" aria-busy={loading}>
  <div class="panel-head">
    <h2>Available comparisons</h2>
    <span class="muted"
      >{loadedQuery !== query || loading || report?.revision !== snapshot.revision
        ? 'Updating'
        : error
          ? 'Update failed'
          : 'Current roster'}</span
    >
  </div>
  <div class="table-scroll">
    <table>
      <thead
        ><tr>
          <th>Add</th><th>Drop</th><th class="num" title="Change to the optimized starting lineup"
            >Week {report?.week ?? week} lift</th
          >
          <th class="num"
            >{(report?.week ?? week) < (report?.through_week ?? throughWeek)
              ? `Weeks ${(report?.week ?? week) + 1}–${report?.through_week ?? throughWeek}`
              : 'Later weeks'}</th
          >
          <th class="num">Total</th><th>Record outcome</th>
        </tr></thead
      >
      <tbody>
        {#each report?.candidates ?? [] as candidate}
          {@const key = `${candidate.add}:${candidate.drop ?? ''}`}
          {@const usesSkillDepth =
            ['K', 'DST'].includes(snapshot.players[candidate.add]?.position) &&
            candidate.drop &&
            ['QB', 'RB', 'WR', 'TE'].includes(snapshot.players[candidate.drop]?.position)}
          <tr>
            <td
              ><PlayerName player={snapshot.players[candidate.add]} />
              <div class="candidate-forecast">
                <strong>{number(candidate.projected)} pts</strong>
                <span class="muted">projected W{report?.week ?? week}</span>
              </div>
              <UsageHistory
                observations={candidate.observations ?? []}
                position={snapshot.players[candidate.add]?.position}
              />
              <div class="baseline">
                {waiverReasons[candidate.recommendation_reason] ??
                  candidate.recommendation_reason ??
                  ''}
              </div>
              {#if candidate.backup_gain != null && candidate.backup_for}
                <div class="baseline">
                  {gain(candidate.backup_gain)} backup lift if {snapshot.players[
                    candidate.backup_for
                  ]?.name ?? candidate.backup_for} is unavailable
                </div>
              {/if}
              {#if candidate.backup_loss != null && candidate.backup_loss < 0 && candidate.backup_loss_for}<div
                  class="baseline amber"
                >
                  {gain(candidate.backup_loss)} backup lift if {snapshot.players[
                    candidate.backup_loss_for
                  ]?.name ?? candidate.backup_loss_for} is unavailable
                </div>{/if}
              {#if usesSkillDepth}<div class="baseline amber">Uses skill-player depth</div>{/if}
              <button
                class="impact-toggle"
                aria-expanded={expanded === key}
                onclick={() => (expanded = expanded === key ? null : key)}>Weekly impact</button
              >
            </td>
            <td
              >{candidate.drop ? snapshot.players[candidate.drop]?.name : 'Open roster spot'}
              {#if candidate.drop && coverWeek === (report?.week ?? week) && benchCover[candidate.drop]?.length}
                <details class="baseline">
                  <summary>Bench cover at risk</summary>
                  {#each benchCover[candidate.drop] as scenario}
                    <p>
                      If {snapshot.players[scenario.unavailable_player_id]?.name ??
                        scenario.unavailable_player_id} is unavailable: {gain(scenario.gain)} points retained
                      by this backup over the next roster option.
                    </p>
                  {/each}
                  <p>Consensus injury scenario; not an expected gain or injury probability.</p>
                </details>
              {/if}
            </td>
            <td class="num"
              >{@render points(candidate.this_week_gain, candidate.mean_this_week_gain)}</td
            >
            <td class="num"
              >{@render points(candidate.later_weeks_gain, candidate.mean_later_weeks_gain)}
              {#if candidate.later_weeks_gain == null && candidate.covered_weeks > (candidate.this_week_gain == null ? 0 : 1)}
                <div class="baseline muted">
                  {gain(candidate.known_later_weeks_gain)} covered subtotal
                </div>
              {/if}
            </td>
            <td class="num"
              >{@render points(candidate.remaining_gain, candidate.mean_remaining_gain)}
              {#if candidate.remaining_gain == null && candidate.covered_weeks > 0}
                <div class="baseline muted">
                  {gain(candidate.known_remaining_gain)} covered subtotal
                </div>
              {/if}
              <div class="baseline muted">
                {candidate.covered_weeks}/{candidate.total_weeks} weeks covered
              </div>
            </td>
            <td
              ><button disabled={!canRecord} onclick={() => record(candidate)}
                >Record acquisition</button
              ></td
            >
          </tr>
          {#if expanded === key}
            <tr
              ><td colspan="6" class="weekly-detail">
                {#if (candidate.this_week_gain ?? 0) > 0 && (candidate.later_weeks_gain ?? 0) < 0}<p
                    class="amber"
                  >
                    Helps now, costs later
                  </p>
                {:else if (candidate.this_week_gain ?? 0) < 0 && (candidate.later_weeks_gain ?? 0) > 0}<p
                    class="amber"
                  >
                    Costs now, helps later
                  </p>{/if}
                <PlayerMarket
                  season={snapshot.config.season}
                  week={report?.week ?? week}
                  nflTeam={snapshot.players[candidate.add]?.nfl_team ?? ''}
                  position={snapshot.players[candidate.add]?.position}
                />
                <div class="weekly-grid" aria-label="Weekly lineup gains">
                  {#each candidate.weekly as impact}<div
                      class="week-cell"
                      class:positive={(impact.gain ?? 0) > 0}
                      class:negative={(impact.gain ?? 0) < 0}
                    >
                      <span class="muted">Week {impact.week}</span>
                      <strong>{number(impact.projected)} pts</strong>
                      <small
                        >{impact.starts === true
                          ? 'Starts'
                          : impact.starts === false
                            ? 'Bench'
                            : 'Lineup unknown'}</small
                      >
                      <span>{@render points(impact.gain, impact.mean_gain)} lift</span>
                    </div>{/each}
                </div>
                <p class="muted">
                  Counts fixed-roster projected starts; future injuries and streaming are not
                  modeled.
                </p>
                <p class="muted">
                  The add and drop stay on their new rosters for every week shown. Missing forecast
                  coverage is unknown (—).
                </p>
              </td></tr
            >
          {/if}
        {:else}<tr
            ><td colspan="6" class="empty"
              >{loading
                ? 'Comparing available players…'
                : 'No measured lineup or backup improvements for this position and time window.'}</td
            ></tr
          >{/each}
      </tbody>
    </table>
  </div>
</section>
<p class="section-gap muted">
  Ownership reflects the latest roster sync; claim deadlines and player locks are not synced.
  Recording an acquisition updates this league tracker. Complete the claim in your fantasy service
  first.
</p>

<style>
  .candidate-forecast {
    margin: 8px 0;
    font-size: 12px;
  }
  .coverage-details {
    margin-bottom: 16px;
  }
  label {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .waiver-controls {
    display: flex;
    align-items: start;
    flex-wrap: wrap;
    gap: 28px;
  }
  .optimism-control {
    max-width: 540px;
    flex: 1 1 280px;
  }
  .optimism-control label {
    flex-direction: row;
    justify-content: space-between;
  }
  .optimism-control input {
    width: 100%;
  }
  .optimism-control p,
  .baseline {
    font-size: 12px;
  }
  .optimism-control p {
    margin: 4px 0 0;
  }
  .impact-toggle {
    display: block;
    font-size: 11px;
    margin-top: 6px;
    padding: 3px 6px;
  }
  .weekly-grid {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }
  .week-cell {
    display: flex;
    flex-direction: column;
    gap: 4px;
    min-width: 72px;
    text-align: center;
    padding: 8px;
    border-radius: 4px;
    background: #ffffff08;
  }
  .week-cell.positive {
    background: #b7e46a18;
  }
  .week-cell.negative {
    background: #f5b85b18;
  }
  .weekly-detail p {
    margin: 8px 0;
  }
</style>
