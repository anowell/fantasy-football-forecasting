<script lang="ts">
  import WaiverLift from '$lib/WaiverLift.svelte';
  import EspnSync from '$lib/EspnSync.svelte';
  import { league } from '$lib/league';
  import { matches } from '$lib/search';
  import PlayerName from '$lib/PlayerName.svelte';
  import History from '$lib/History.svelte';
  import type { RosterEntry } from '$lib/types';
  let team = $state('');
  let search = $state('');
  let source = $state('waiver');
  let reason = $state('');
  let effective = $state(
    new Date(Date.now() - new Date().getTimezoneOffset() * 60000).toISOString().slice(0, 16),
  );
  const snapshot = $derived($league.state!);
  const selected = $derived(team || snapshot.config.my_team || snapshot.config.teams[0]?.id || '');
  const roster = $derived(snapshot.rosters.filter((r) => r.team_id === selected));
  const activeRoster = $derived(roster.filter((r) => !r.reserve));
  const reserves = $derived(roster.filter((r) => r.reserve));
  const activeCapacity = $derived(snapshot.config.starters.length + snapshot.config.bench_slots);
  const activeFull = $derived(
    snapshot.config.roster_locked && activeRoster.length >= activeCapacity,
  );
  const reserveFull = $derived(
    snapshot.config.roster_locked && reserves.length >= snapshot.config.reserve_slots,
  );
  const available = $derived(
    Object.values(snapshot.players).filter(
      (p) => !snapshot.rosters.some((r) => r.player_id === p.id) && matches(p, search),
    ),
  );
  function time() {
    return Math.floor(new Date(effective).getTime() / 1000);
  }
</script>

{#snippet rosterRow(r: RosterEntry)}
  <div class="roster-row reserve-roster-row">
    <div>
      <PlayerName player={snapshot.players[r.player_id]} /><small class="muted"
        >{snapshot.players[r.player_id]?.position} · {r.reserve
          ? 'IR'
          : r.slot
            ? `Saved starter · ${r.slot.toUpperCase()}`
            : 'Saved bench'}</small
      >
    </div>
    <div class="roster-controls">
      {#if r.reserve}
        <button
          disabled={activeFull}
          title={activeFull
            ? 'Free an active roster spot before activating this player'
            : 'Return to the active roster bench'}
          onclick={() =>
            league.enqueue(
              { action: 'set_reserve', team: selected, player: r.player_id, reserve: false },
              'manual',
              reason || null,
              time(),
            )}>Activate</button
        >
      {:else}
        <select
          aria-label={`Lineup slot for ${snapshot.players[r.player_id]?.name}`}
          value={r.slot ?? ''}
          onchange={(e) =>
            league.enqueue(
              {
                action: 'set_slot',
                team: selected,
                player: r.player_id,
                slot: e.currentTarget.value || null,
              },
              'manual',
              reason || null,
              time(),
            )}
        >
          <option value="">Bench</option>
          {#each snapshot.config.starters.filter( (s) => s.positions.includes(snapshot.players[r.player_id]?.position) ) as slot}<option
              value={slot.id}>{slot.id.toUpperCase()}</option
            >{/each}
        </select>
        {#if snapshot.config.reserve_slots > 0}<button
            disabled={reserveFull}
            title={reserveFull ? 'IR is full' : 'Move to an IR slot'}
            onclick={() =>
              league.enqueue(
                { action: 'set_reserve', team: selected, player: r.player_id, reserve: true },
                'manual',
                reason || null,
                time(),
              )}>Move to IR</button
          >{/if}
      {/if}
      <button
        class="danger"
        onclick={() =>
          league.enqueue(
            { action: 'drop', team: selected, player: r.player_id },
            source,
            reason || null,
            time(),
          )}>Drop</button
      >
    </div>
  </div>
{/snippet}

<EspnSync />
<div class="page-heading">
  <div>
    <div class="eyebrow">LEAGUE OPERATIONS</div>
    <h1>Roster management</h1>
    <p style="margin:0">Every move, every lineup, with a recoverable history.</p>
  </div>
  <button
    class:active={snapshot.config.roster_locked}
    onclick={() =>
      league.enqueue({
        action: 'configure',
        config: { ...snapshot.config, roster_locked: !snapshot.config.roster_locked },
      })}>{snapshot.config.roster_locked ? '● Locked' : '◇ Unlocked'}</button
  >
</div>
<div class="panel panel-body" style="margin-bottom:20px">
  <div class="form-grid">
    <label
      >Team<select value={selected} onchange={(e) => (team = e.currentTarget.value)}
        >{#each snapshot.config.teams as t}<option value={t.id}>{t.name}</option>{/each}</select
      ></label
    ><label>Effective time<input type="datetime-local" bind:value={effective} /></label><label
      >Acquisition source<select bind:value={source}
        ><option value="waiver">Waiver</option><option value="free_agent">Free agent</option><option
          value="draft">Draft</option
        ><option value="correction">Correction</option><option value="import">Import</option
        ></select
      ></label
    ><label
      >Reason / provenance<input
        bind:value={reason}
        placeholder="Optional note about this change"
      /></label
    >
  </div>
</div>
{#if !snapshot.config.roster_locked}<p class="amber">
    Unlocked: exceptions and incomplete records are permitted. Review and correct them after
    capture.
  </p>{/if}
<WaiverLift team={selected} season={snapshot.config.season} />
<div class="grid">
  <section class="panel">
    <div class="panel-head">
      <h2>{snapshot.config.teams.find((t) => t.id === selected)?.name ?? 'Roster'}</h2>
      <span class="muted">{activeRoster.length} / {activeCapacity} active</span>
    </div>
    {#each activeRoster as r}{@render rosterRow(r)}{:else}<div class="empty">
        Add players from the available pool.
      </div>{/each}
    {#if snapshot.config.reserve_slots > 0 || reserves.length}
      <div class="panel-head">
        <h3>Injured reserve</h3>
        <span class="muted">{reserves.length} / {snapshot.config.reserve_slots} IR</span>
      </div>
      <p class="panel-body muted">
        IR players remain owned and do not use active or bench capacity. Activation requires an open
        active spot.
      </p>
      {#each reserves as r}{@render rosterRow(r)}{:else}<div class="empty">
          No players on IR.
        </div>{/each}
    {/if}
  </section>
  <section class="panel">
    <div class="panel-head">
      <h2>Available players</h2>
      <input
        aria-label="Search available players"
        bind:value={search}
        placeholder="Find a player…"
      />
    </div>
    <div style="max-height:560px;overflow:auto">
      {#each available as p}<div class="roster-row" style="grid-template-columns:35px 1fr auto">
          <span class="position {p.position}">{p.position}</span><PlayerName player={p} /><button
            disabled={!selected || activeFull}
            title={activeFull
              ? 'Active roster full; free a spot before adding'
              : 'Add to active roster'}
            onclick={() =>
              league.enqueue(
                { action: 'add', team: selected, player: p.id, slot: null, source },
                source,
                reason || null,
                time(),
              )}>Add</button
          >
        </div>{:else}<div class="empty">No available players match.</div>{/each}
    </div>
  </section>
</div>
<div class="section-gap"><History events={$league.events} {snapshot} team={selected} /></div>

<style>
  .reserve-roster-row {
    grid-template-columns: minmax(0, 1fr) auto;
  }
  .roster-controls {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    align-items: center;
    justify-content: flex-end;
  }
  @media (max-width: 600px) {
    .reserve-roster-row {
      grid-template-columns: 1fr;
    }
    .roster-controls {
      justify-content: flex-start;
    }
  }
</style>
