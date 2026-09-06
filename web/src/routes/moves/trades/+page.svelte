<script lang="ts">
  import { league, message } from '$lib/league';
  import { number, queryString } from '$lib/search';
  import type { Transfer } from '$lib/types';
  import type { TradeEvaluation } from '$lib/analysis';
  let chosenStrategy = $state('');
  let week = $state('1');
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
  const strategy = $derived(chosenStrategy || $league.state?.config.strategies[0] || 'projected');
  const definition = $derived($league.strategies.find((s) => s.id === strategy));
  const snapshot = $derived($league.state!);
  const team = $derived(selected || snapshot.config.my_team || snapshot.config.teams[0]?.id || '');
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
    error = '';
    player = '';
  }
  async function compare() {
    const revision = snapshot.revision,
      proposal = JSON.stringify(transfers),
      selectedWeek = week;
    busy = true;
    try {
      const result = await league.post<TradeEvaluation>('/api/analysis/trade', {
        team,
        transfers,
        query: {
          season: snapshot.config.season,
          week: Number(week),
          as_of: Math.floor(Date.now() / 1000),
        },
      });
      if (
        revision !== snapshot.revision ||
        proposal !== JSON.stringify(transfers) ||
        selectedWeek !== week
      ) {
        evaluation = null;
        error = 'The roster or proposal changed. Compare again before recording.';
        return;
      }
      evaluation = result;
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
</script>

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
    ><select aria-label="Trade week" bind:value={week} onchange={() => (evaluation = null)}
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
              value={r.player_id}>{snapshot.players[r.player_id]?.name} · {r.team_id}</option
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
          </p>{/each}<button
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
            evaluation = trade;
            evaluatedRevision = foundRevision;
          }}>Inspect proposal</button
        >
      </div>{:else}<p>No search results yet.</p>{/each}
  </div>
</section>
