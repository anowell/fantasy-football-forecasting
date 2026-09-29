<script lang="ts">
  import EspnSync from '$lib/EspnSync.svelte';
  import { league, message } from '$lib/league';
  import { number, queryString } from '$lib/search';
  import type { Transfer } from '$lib/types';
  import type { PlayerAnalysis, TradeEvaluation } from '$lib/analysis';
  let chosenStrategy = $state('');
  let week = $state('1');
  let manualWeek = $state(false);
  let selected = $state('');
  let transfers = $state<Transfer[]>([]);
  let player = $state('');
  let destination = $state('');
  let evaluation = $state<TradeEvaluation | null>(null);
  let found = $state<TradeEvaluation[]>([]);
  let error = $state('');
  let busy = $state(false);
  let evaluatedRevision = $state(-1);
  let foundRevision = $state(-1);
  let horizon = $state<{ week: number; result: TradeEvaluation | null; error: string | null }[]>(
    [],
  );
  let playerForecasts = $state<PlayerAnalysis[]>([]);
  const strategy = $derived(chosenStrategy || $league.state?.config.strategies[0] || 'projected');
  const definition = $derived($league.strategies.find((s) => s.id === strategy));
  const snapshot = $derived($league.state!);
  const team = $derived(selected || snapshot.config.my_team || snapshot.config.teams[0]?.id || '');
  $effect(() => {
    const season = snapshot.config.season;
    const selectedTeam = team;
    let current = true;
    league
      .get<{ week: number }>(
        `/api/analysis/decisions?season=${season}&team=${encodeURIComponent(selectedTeam)}`,
      )
      .then((result) => {
        if (current && !manualWeek) week = String(result.week);
      })
      .catch(() => {});
    return () => {
      current = false;
    };
  });
  function add() {
    const owner = snapshot.rosters.find((r) => r.player_id === player);
    if (!owner || !destination || owner.team_id === destination) {
      error = 'Select an owned player and a different receiving team.';
      return;
    }
    if (transfers.some((t) => t.player === player)) {
      error = 'That player is already in this trade.';
      return;
    }
    transfers.push({ player, from: owner.team_id, to: destination });
    evaluation = null;
    horizon = [];
    error = '';
    player = '';
  }
  async function compare() {
    const revision = snapshot.revision,
      proposal = JSON.stringify(transfers),
      selectedWeek = week,
      selectedTeam = team,
      proposed = $state.snapshot(transfers),
      asOf = Math.floor(Date.now() / 1000);
    busy = true;
    evaluation = null;
    horizon = [];
    try {
      const weeks = Array.from(
        { length: Math.min(4, 19 - Number(selectedWeek)) },
        (_, index) => Number(selectedWeek) + index,
      );
      const [results, forecasts] = await Promise.all([
        Promise.allSettled(
          weeks.map((period) =>
            league.post<TradeEvaluation>('/api/analysis/trade', {
              team: selectedTeam,
              transfers: proposed,
              query: { season: snapshot.config.season, week: period, as_of: asOf },
            }),
          ),
        ),
        Promise.allSettled(
          proposed.map((transfer) =>
            league.get<PlayerAnalysis>(
              `/api/analysis/player?season=${snapshot.config.season}&player=${encodeURIComponent(transfer.player)}&as_of=${asOf}`,
            ),
          ),
        ),
      ]);
      if (
        revision !== snapshot.revision ||
        proposal !== JSON.stringify(transfers) ||
        selectedWeek !== week ||
        selectedTeam !== team
      ) {
        evaluation = null;
        error = 'The roster or proposal changed. Compare again before recording.';
        return;
      }
      if (results[0].status === 'rejected') throw results[0].reason;
      evaluation = results[0].value;
      horizon = results.map((result, index) => ({
        week: weeks[index],
        result: result.status === 'fulfilled' ? result.value : null,
        error: result.status === 'rejected' ? message(result.reason) : null,
      }));
      playerForecasts = forecasts.flatMap((result) =>
        result.status === 'fulfilled' && result.value.player && Array.isArray(result.value.weeks)
          ? [result.value]
          : [],
      );
      evaluatedRevision = revision;
      error = '';
    } catch (e) {
      error = message(e);
    } finally {
      busy = false;
    }
  }
  async function search() {
    const revision = snapshot.revision;
    busy = true;
    try {
      found = await league.get<TradeEvaluation[]>(
        `/api/analysis/trades?${queryString(snapshot.config.season, week, team)}&limit=12&strategy=${encodeURIComponent(strategy)}`,
      );
      foundRevision = revision;
      error = '';
    } catch (e) {
      error = message(e);
    } finally {
      busy = false;
    }
  }
  function describe(trade: TradeEvaluation) {
    return trade.transfers
      .map((t) => `${snapshot.players[t.player]?.name ?? t.player} → ${t.to.toUpperCase()}`)
      .join(' · ');
  }
  function covered(period: number) {
    return transfers.filter(
      (transfer) =>
        snapshot.players[transfer.player]?.bye_week === period ||
        playerForecasts
          .find((row) => row.player.id === transfer.player)
          ?.weeks.some((row) => row.week === period && row.projected != null),
    ).length;
  }
  function sameDrops(teamId: string, result: TradeEvaluation) {
    return (
      JSON.stringify(
        [...(evaluation?.teams.find((row) => row.team_id === teamId)?.required_drops ?? [])].sort(),
      ) ===
      JSON.stringify(
        [...(result.teams.find((row) => row.team_id === teamId)?.required_drops ?? [])].sort(),
      )
    );
  }
  function partialScoring(result: TradeEvaluation) {
    return result.warnings.some((warning) => warning.startsWith('Partial estimate;'));
  }
</script>

<EspnSync />
<div class="page-heading">
  <div>
    <div class="eyebrow">MIDSEASON MOVES</div>
    <h1>Find a better trade</h1>
    <p style="margin:0">Compare every side’s playable value and the alternatives they give up.</p>
  </div>
  <div class="toolbar">
    <select
      aria-label="Trade strategy"
      value={strategy}
      onchange={(e) => (chosenStrategy = e.currentTarget.value)}
      >{#each $league.strategies as s}<option value={s.id}>{s.label}</option>{/each}</select
    ><select
      aria-label="Trade week"
      bind:value={week}
      onchange={() => {
        manualWeek = true;
        evaluation = null;
        horizon = [];
      }}
      >{#each Array.from({ length: 18 }, (_, i) => i + 1) as w}<option value={String(w)}
          >Week {w}</option
        >{/each}</select
    >
  </div>
</div>
{#if error}<p class="amber" role="alert">{error}</p>{/if}
<div class="grid">
  <section class="panel">
    <div class="panel-head">
      <h2>Build a trade</h2>
      <span class="pill">2+ TEAMS</span>
    </div>
    <div class="panel-body stack">
      <label
        >Player to move<select bind:value={player}
          ><option value="">Choose rostered player</option>{#each snapshot.rosters as r}<option
              value={r.player_id}
              >{snapshot.players[r.player_id]?.name} · {r.team_id}{r.reserve ? ' · IR' : ''}</option
            >{/each}</select
        ></label
      ><label
        >Receiving team<select bind:value={destination}
          ><option value="">Choose destination</option>{#each snapshot.config.teams as t}<option
              value={t.id}>{t.name}</option
            >{/each}</select
        ></label
      ><button onclick={add}>Add transfer</button>{#each transfers as t, i}<div class="toolbar">
          <span style="flex:1">{snapshot.players[t.player]?.name} · {t.from} → {t.to}</span><button
            onclick={() => {
              transfers = transfers.filter((_, j) => i !== j);
              evaluation = null;
              horizon = [];
            }}>Remove</button
          >
        </div>{/each}<button class="primary" disabled={!transfers.length || busy} onclick={compare}
        >{busy ? 'Comparing…' : 'Compare trade'}</button
      >
    </div>
  </section>
  <section class="panel">
    <div class="panel-head"><h2>Consequences</h2></div>
    <div class="panel-body">
      {#if evaluation}{#each evaluation.teams as value}<div
            class="metric"
            style="margin-bottom:12px"
          >
            <div class="metric-label">
              {snapshot.config.teams.find((t) => t.id === value.team_id)?.name ?? value.team_id}
            </div>
            <div class="metric-value">
              {number(value.strategy_gains.find((g) => g.strategy === strategy)?.value)}
            </div>
            <div class="muted" style="margin-bottom:8px">
              {definition?.label} · {definition?.unit}
            </div>
            <small
              >{number(value.before_points)} → {number(value.after_points)} starting points · recent production
              change {number(value.recent_points_change)}</small
            >{#if value.required_drops.length}<p class="amber">
                Required drops: {value.required_drops
                  .map((id) => snapshot.players[id]?.name ?? id)
                  .join(', ')}
              </p>{/if}
          </div>{/each}{#each evaluation.warnings as warning}<p class="amber">
            {warning}
          </p>{/each}
        {#if horizon.length}
          <h3>Next four weeks</h3>
          <p>
            Projected starting-point changes for the same transfers. Missing player forecasts remain
            unknown; scheduled byes count as known. Compare free-agent upgrades before offering
            depth.
          </p>
          <div style="overflow-x:auto">
            <table>
              <thead
                ><tr
                  ><th>Week</th>{#each evaluation.teams as value}<th
                      >{snapshot.config.teams.find((row) => row.id === value.team_id)?.name ??
                        value.team_id}</th
                    >{/each}<th>Moved-player coverage</th></tr
                ></thead
              >
              <tbody
                >{#each horizon as row}<tr
                    ><td>{row.week}</td>{#each evaluation.teams as value}<td
                        >{row.result &&
                        covered(row.week) === transfers.length &&
                        !partialScoring(row.result) &&
                        sameDrops(value.team_id, row.result)
                          ? number(
                              row.result.teams.find((entry) => entry.team_id === value.team_id)
                                ?.projected_gain,
                            )
                          : '—'}</td
                      >{/each}<td
                      >{covered(row.week)}/{transfers.length}{row.result &&
                      row.result.teams.some((value) => !sameDrops(value.team_id, row.result!))
                        ? ' · different required drops'
                        : ''}{row.result && partialScoring(row.result)
                        ? ' · partial scoring'
                        : ''}{row.error ? ' · unavailable' : ''}</td
                    ></tr
                  >{/each}</tbody
              >
            </table>
          </div>
          <p class="muted">
            Coverage refers to the players being traded. Other roster gaps can still make totals
            incomplete, including missing kicker or defense scoring categories. Rows with partial
            scoring or different drops are withheld; future projections do not establish injury
            return dates.
          </p>
        {/if}
        <button
          disabled={evaluatedRevision !== snapshot.revision || $league.pending.length > 0}
          onclick={() => {
            if (!evaluation) return;
            league.enqueue(
              {
                action: 'batch',
                actions: [
                  { action: 'trade', transfers: evaluation.transfers },
                  ...evaluation.teams.flatMap((t) =>
                    t.required_drops.map((player) => ({
                      action: 'drop' as const,
                      team: t.team_id,
                      player,
                    })),
                  ),
                ],
              },
              'trade',
              'Recorded executed trade including required drops',
            );
            evaluation = null;
            horizon = [];
            transfers = [];
          }}>Record executed trade</button
        >
        <p style="margin-top:12px">
          Records the transaction in this tracker. It does not send a trade offer.
        </p>{:else}<p>
          Compare a proposal to see the change for each participant. Three-way trades use the same
          transfer list.
        </p>{/if}
    </div>
  </section>
</div>
<section class="panel section-gap">
  <div class="panel-head">
    <h2>Search for opportunities</h2>
    <div class="toolbar">
      <select
        aria-label="Search trade team"
        value={team}
        onchange={(e) => (selected = e.currentTarget.value)}
        >{#each snapshot.config.teams as t}<option value={t.id}>{t.name}</option>{/each}</select
      ><button disabled={busy} onclick={search}>Find trades</button>
    </div>
  </div>
  <div class="panel-body">
    <p>
      Candidate exchanges compare roster-aware projections with recent production. Acceptance is
      unknown; a projected gain is not evidence a partner will agree.
    </p>
    {#each found as trade}<div class="panel panel-body" style="margin-top:12px">
        <strong>{describe(trade)}</strong>
        <p style="margin:8px 0">
          {trade.teams
            .map(
              (t) =>
                `${t.team_id}: ${t.projected_gain > 0 ? '+' : ''}${number(t.projected_gain)} starting pts`,
            )
            .join(' · ')}
        </p>
        <button
          onclick={() => {
            transfers = $state.snapshot(trade.transfers);
            evaluation = null;
            horizon = [];
            if (foundRevision === snapshot.revision) void compare();
            else error = 'The roster changed. Search again before comparing.';
          }}>Inspect proposal</button
        >
      </div>{:else}<p>No search results yet.</p>{/each}
  </div>
</section>
