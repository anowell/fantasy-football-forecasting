<script lang="ts">
  import { league } from '$lib/league';
  import { number, queryString } from '$lib/search';
  import type { WaiverEvaluation } from '$lib/analysis';
  import PlayerName from '$lib/PlayerName.svelte';
  let chosenStrategy = $state('');
  let selected = $state('');
  let week = $state('1');
  let results = $state<WaiverEvaluation[]>([]);
  let error = $state('');
  let loading = $state(false);
  let revision = $state(-1);
  const strategy = $derived(chosenStrategy || $league.state?.config.strategies[0] || 'projected');
  const definition = $derived($league.strategies.find((s) => s.id === strategy));
  const snapshot = $derived($league.state!);
  const team = $derived(selected || snapshot.config.my_team || snapshot.config.teams[0]?.id || '');
  $effect(() => {
    const currentRevision = snapshot.revision;
    if (!team) return;
    let live = true;
    loading = true;
    league
      .get<WaiverEvaluation[]>(
        `/api/analysis/waivers?${queryString(snapshot.config.season, week, team)}&limit=30&strategy=${encodeURIComponent(strategy)}`,
      )
      .then((r) => {
        if (live) {
          results = r;
          revision = currentRevision;
          error = '';
        }
      })
      .catch((e) => {
        if (live) error = e.message;
      })
      .finally(() => {
        if (live) loading = false;
      });
    return () => {
      live = false;
    };
  });
  function record(r: WaiverEvaluation) {
    league.enqueue(
      {
        action: 'batch',
        actions: [
          ...(r.drop ? [{ action: 'drop' as const, team, player: r.drop }] : []),
          { action: 'add', team, player: r.add, slot: null, source: 'waiver' },
        ],
      },
      'waiver',
      'Recorded completed waiver acquisition',
    );
  }
</script>

<div class="page-heading">
  <div>
    <div class="eyebrow">MIDSEASON MOVES</div>
    <h1>Work the waiver wire</h1>
    <p style="margin:0">
      Prioritize improvements to playable lineups, including the cost of a drop.
    </p>
  </div>
  <div class="toolbar">
    <select
      aria-label="Waiver team"
      value={team}
      onchange={(e) => (selected = e.currentTarget.value)}
      >{#each snapshot.config.teams as t}<option value={t.id}>{t.name}</option>{/each}</select
    ><select
      aria-label="Waiver strategy"
      value={strategy}
      onchange={(e) => (chosenStrategy = e.currentTarget.value)}
      >{#each $league.strategies as s}<option value={s.id}>{s.label}</option>{/each}</select
    ><select aria-label="Waiver week" bind:value={week}
      >{#each Array.from({ length: 18 }, (_, i) => i + 1) as w}<option value={String(w)}
          >Week {w}</option
        >{/each}</select
    >
  </div>
</div>
<p class="muted">
  {loading ? 'Updating opportunities…' : `${results.length} candidate packages`} · Values use roster-aware
  starting points. Bids and acquisition probability require actual league market data.
</p>
{#if error}<p class="amber">{error}</p>{/if}
<section class="panel">
  <div class="panel-head">
    <h2>Available upgrades</h2>
    <span class="muted">{revision !== snapshot.revision ? 'Updating' : 'Current roster'}</span>
  </div>
  <div class="table-scroll">
    <table>
      <thead
        ><tr
          ><th>Add</th><th>Drop</th><th class="num">{definition?.label ?? strategy} gain</th><th
            >Why it helps</th
          ><th>Record outcome</th></tr
        ></thead
      ><tbody
        >{#each results as r}<tr
            ><td><PlayerName player={snapshot.players[r.add]} /></td><td
              >{r.drop ? snapshot.players[r.drop]?.name : 'Open roster spot'}</td
            ><td
              class="num lime"
              title={r.strategy_gains.find((g) => g.strategy === strategy)?.explanation}
              >{number(r.strategy_gains.find((g) => g.strategy === strategy)?.value)}
              <div class="muted" style="font-size:10px">{definition?.unit}</div></td
            ><td
              >{r.explanation}
              <div class="muted">
                {number(r.before_points)} → {number(r.after_points)} projected starting points
              </div></td
            ><td
              ><button
                disabled={revision !== snapshot.revision || $league.pending.length > 0}
                onclick={() => record(r)}>Record acquisition</button
              ></td
            ></tr
          >{:else}<tr
            ><td colspan="5" class="empty"
              >{loading
                ? 'Comparing available players…'
                : 'No candidates with usable evidence. Import weekly projections in Settings.'}</td
            ></tr
          >{/each}</tbody
      >
    </table>
  </div>
</section>
<p class="section-gap">
  Recording an acquisition updates this league tracker. Complete the claim in your fantasy service
  first.
</p>
