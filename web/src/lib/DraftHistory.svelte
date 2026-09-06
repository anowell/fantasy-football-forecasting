<script lang="ts">
  import { tick } from 'svelte';
  import { league, draftRoundCount, draftRoundSlots, draftTurn } from './league';
  import type { LeagueState } from './types';
  import DraftPlayerPicker from './DraftPlayerPicker.svelte';
  import DraftMoveDialog from './DraftMoveDialog.svelte';

  let { snapshot }: { snapshot: LeagueState } = $props();
  let panel: HTMLElement;
  let round = $state(1);
  let expanded = $state(false);
  let adding = $state<number | null>(null);
  let moving = $state<number | null>(null);
  let notice = $state('');
  const rounds = $derived(draftRoundCount(snapshot));
  const currentRound = $derived(Math.min(round, rounds));
  const slots = $derived(draftRoundSlots(snapshot, currentRound));
  const tail = $derived(Math.max(0, ...snapshot.draft.map((entry) => entry.pick)));
  const byId = $derived(new Map(snapshot.config.teams.map((team) => [team.id, team])));

  function unlock() {
    league.enqueue({ action: 'configure', config: { ...snapshot.config, draft_locked: false } });
  }
  async function focusPick(pick: number) {
    await tick();
    panel
      ?.querySelector<HTMLButtonElement>(
        `[aria-label="Move pick ${pick}"], [aria-label="Add player at pick ${pick}"]`,
      )
      ?.focus();
  }
  function removePlayer(pick: number) {
    if (snapshot.config.draft_locked) return;
    league.enqueue({ action: 'remove_pick', pick }, 'draft', 'Removed player; kept the draft slot');
    notice = `Pick ${pick} is empty. Later picks stay in place.`;
    void focusPick(pick);
  }
  function fill(player: string) {
    if (adding === null || snapshot.config.draft_locked) return;
    const team = draftTurn(snapshot, adding).team;
    if (!team) return;
    league.enqueue(
      { action: 'correct_pick', pick: adding, team, player },
      'draft',
      'Filled an empty draft slot',
    );
    notice = `Added ${snapshot.players[player]?.name ?? player} at pick ${adding}.`;
    const filledPick = adding;
    adding = null;
    void focusPick(filledPick);
  }
  function move(to: number) {
    if (moving === null || snapshot.config.draft_locked) return;
    const occupied = snapshot.draft.some((entry) => entry.pick === to);
    league.enqueue(
      { action: 'move_pick', from: moving, to },
      'draft',
      occupied ? 'Swapped draft picks' : 'Moved a draft pick into an empty slot',
    );
    notice = occupied
      ? `Swapped picks ${moving} and ${to}.`
      : `Moved pick ${moving} to ${to}; pick ${moving} is empty.`;
    round = Math.ceil(to / Math.max(1, snapshot.config.draft_order.length));
    moving = null;
    void focusPick(to);
  }
  function slotAction(pick: number, event: Event) {
    const input = event.currentTarget as HTMLSelectElement;
    const action = input.value;
    input.value = '';
    if (snapshot.config.draft_locked) return;
    if (action === 'insert') {
      league.enqueue(
        { action: 'insert_draft_slot', pick },
        'draft',
        'Inserted a slot; shifted later picks right',
      );
      notice = `Inserted an empty pick ${pick}. Later picks shifted one place later.`;
    } else if (action === 'remove') {
      league.enqueue(
        { action: 'remove_draft_slot', pick },
        'draft',
        'Removed a slot; shifted later picks left',
      );
      notice = `Removed slot ${pick}. Later picks shifted one place earlier.`;
    }
  }
</script>

<section
  bind:this={panel}
  class="panel draft-history"
  class:history-expanded={expanded}
  aria-labelledby="draft-history-title"
>
  <div class="panel-head">
    <h2 id="draft-history-title">Draft history</h2>
    <button class="history-expand" aria-expanded={expanded} onclick={() => (expanded = !expanded)}
      >{expanded ? 'Collapse history' : 'Expand history'}</button
    >
  </div>
  <div class="history-controls">
    <div class="history-round-nav">
      <button
        aria-label="Previous draft round"
        disabled={currentRound <= 1}
        onclick={() => (round = currentRound - 1)}>←</button
      ><select
        aria-label="Draft history round"
        value={currentRound}
        onchange={(event) => (round = Number(event.currentTarget.value))}
        >{#each Array.from({ length: rounds }, (_, i) => i + 1) as value}<option {value}
            >Round {value} of {rounds}</option
          >{/each}</select
      ><button
        aria-label="Next draft round"
        disabled={currentRound >= rounds}
        onclick={() => (round = currentRound + 1)}>→</button
      >
    </div>
    {#if snapshot.config.draft_locked}<div class="history-lock">
        <small>Unlock to edit draft history.</small><button onclick={unlock}
          >Unlock draft editing</button
        >
      </div>{:else}<small class="history-edit-note"
        >Remove a player to leave a hole. Slot actions shift later picks and their scheduled teams.</small
      >{/if}
  </div>
  <div class="history-slots">
    {#each slots as slot (slot.pick)}
      {@const recordedTeam = slot.selection?.team_id ?? slot.team}
      {@const team = byId.get(recordedTeam ?? '')}
      {@const player = slot.selection ? snapshot.players[slot.selection.player_id] : undefined}
      <article
        class="history-slot"
        aria-label={`Draft pick ${slot.pick}`}
        class:history-hole={!slot.selection}
      >
        <div class="history-slot-team">
          <span class="history-monogram" title={team?.name}
            >{recordedTeam?.toUpperCase() ?? '—'}</span
          ><span class="history-team-name">{team?.name ?? 'Unknown team'}</span><span
            class="history-pick-number">#{slot.pick}</span
          >
        </div>
        {#if slot.selection && slot.selection.team_id !== slot.team}<small
            class="history-schedule-note"
            >Scheduled for {byId.get(slot.team ?? '')?.name ?? slot.team}; recorded for {team?.name ??
              recordedTeam}.</small
          >{/if}
        {#if slot.selection}<div class="history-slot-player">
            <span class="position {player?.position}">{player?.position ?? '?'}</span><strong
              >{player?.name ?? slot.selection.player_id}</strong
            >
          </div>{:else}<button
            class="history-add"
            aria-label={`Add player at pick ${slot.pick}`}
            disabled={snapshot.config.draft_locked}
            onclick={() => (adding = slot.pick)}>+ Add pick</button
          >{/if}
        <div class="history-slot-actions">
          {#if slot.selection}<button
              disabled={snapshot.config.draft_locked}
              aria-label={`Move pick ${slot.pick}`}
              onclick={() => (moving = slot.pick)}>Move</button
            ><button
              disabled={snapshot.config.draft_locked}
              aria-label={`Remove player at pick ${slot.pick}`}
              onclick={() => removePlayer(slot.pick)}>Remove player</button
            >{/if}
          {#if slot.pick <= tail}<select
              aria-label={`Slot actions for pick ${slot.pick}`}
              disabled={snapshot.config.draft_locked}
              onchange={(event) => slotAction(slot.pick, event)}
              ><option value="">Slot actions</option><option value="insert" disabled={tail >= 10000}
                >Insert slot before</option
              ><option value="remove">Remove slot</option></select
            >{/if}
        </div>
      </article>
    {:else}<div class="empty">
        Configure teams and a draft order in Settings to see the draft schedule.
      </div>{/each}
  </div>
  <div class="history-footer">
    <small>{snapshot.draft.length} picks recorded · {rounds} rounds</small>{#if notice}<p
        role="status"
      >
        {notice}
      </p>{/if}
  </div>
</section>
{#if adding !== null}<DraftPlayerPicker
    {snapshot}
    pick={adding}
    teamName={byId.get(draftTurn(snapshot, adding).team ?? '')?.name ?? ''}
    choose={fill}
    dismiss={() => (adding = null)}
  />{/if}
{#if moving !== null}<DraftMoveDialog
    {snapshot}
    from={moving}
    {move}
    dismiss={() => (moving = null)}
  />{/if}
