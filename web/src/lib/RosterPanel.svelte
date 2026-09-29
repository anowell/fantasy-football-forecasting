<script lang="ts">
  import type { LeagueState } from './types';
  import PlayerName from './PlayerName.svelte';
  import { number } from './search';
  let { snapshot, points = {} }: { snapshot: LeagueState; points?: Record<string, number | null> } =
    $props();
  let team = $state('');
  let order = $state('position');
  let aggregate = $state(false);
  const selected = $derived(team || snapshot.config.my_team || snapshot.config.teams[0]?.id || '');
  const entries = $derived(
    snapshot.rosters
      .filter((r) => r.team_id === selected && !r.reserve)
      .toSorted((a, b) =>
        order === 'draft'
          ? (a.draft_pick ?? 999) - (b.draft_pick ?? 999)
          : (snapshot.players[a.player_id]?.position ?? '').localeCompare(
              snapshot.players[b.player_id]?.position ?? '',
            ),
      ),
  );
  const reserves = $derived(snapshot.rosters.filter((r) => r.team_id === selected && r.reserve));
  const positions = $derived(
    [...new Set(snapshot.draft.map((p) => snapshot.players[p.player_id]?.position ?? '?'))].sort(),
  );
</script>

<section class="roster-panel" aria-label="Team rosters">
  <div class="panel-head">
    <div class="tabs">
      <button class:active={!aggregate} onclick={() => (aggregate = false)}>Roster</button><button
        class:active={aggregate}
        onclick={() => (aggregate = true)}>By position</button
      >
    </div>
  </div>
  {#if aggregate}{#each positions as position}<div class="panel-head">
        <strong>{position}</strong><span class="muted"
          >{snapshot.draft.filter((p) => snapshot.players[p.player_id]?.position === position)
            .length} drafted</span
        >
      </div>
      {#each snapshot.draft
        .filter((p) => snapshot.players[p.player_id]?.position === position)
        .toSorted((a, b) => a.pick - b.pick) as pick}<div class="roster-row">
          <span class="pill">{pick.team_id.toUpperCase()}</span><PlayerName
            player={snapshot.players[pick.player_id]}
          /><span class="muted"
            >R{Math.ceil(pick.pick / Math.max(1, snapshot.config.teams.length))} · #{pick.pick}</span
          >
        </div>{/each}{:else}<div class="empty">Position runs appear as picks arrive.</div>{/each}
  {:else}<div class="panel-body">
      <div class="toolbar">
        {#each snapshot.config.teams as t}<button
            class="team-button"
            class:active={selected === t.id}
            title={t.name}
            onclick={() => (team = t.id)}>{t.id.toUpperCase()}</button
          >{/each}
      </div>
      <div class="toolbar" style="justify-content:space-between;margin-top:16px">
        <strong
          >{snapshot.config.teams.find((t) => t.id === selected)?.name ?? 'Choose a team'}</strong
        ><select aria-label="Roster order" bind:value={order}
          ><option value="position">Position order</option><option value="draft">Draft order</option
          ></select
        >
      </div>
    </div>
    {#each entries as entry}<div class="roster-row">
        <span class="position {snapshot.players[entry.player_id]?.position}"
          >{snapshot.players[entry.player_id]?.position}</span
        ><PlayerName player={snapshot.players[entry.player_id]} /><span class="muted"
          >{entry.draft_pick
            ? `R${Math.ceil(entry.draft_pick / Math.max(1, snapshot.config.teams.length))} · #${entry.draft_pick}`
            : (entry.slot ?? 'Bench')}
          <div class="lime" style="margin-top:5px;text-align:right">
            {number(points[entry.player_id])}
          </div></span
        >
      </div>{:else}<div class="empty">The next pick starts this roster.</div>{/each}
    {#if reserves.length}
      <div class="panel-head">
        <strong>Injured reserve</strong><span class="muted"
          >{reserves.length} / {snapshot.config.reserve_slots} IR</span
        >
      </div>
      {#each reserves as entry}<div class="roster-row">
          <span class="pill">IR</span><PlayerName player={snapshot.players[entry.player_id]} /><span
            class="muted">Outside active roster</span
          >
        </div>{/each}
    {/if}
    <div class="panel-body muted">
      {entries.length} / {snapshot.config.starters.length + snapshot.config.bench_slots} active roster
      spots · <a href="/teams">Compare teams →</a>
    </div>{/if}
</section>
