<script lang="ts">
  import { onMount } from 'svelte';
  import type { LeagueState } from './types';
  import { draftRoundCount, draftRoundSlots } from './league';
  let {
    snapshot,
    from,
    move,
    dismiss,
  }: {
    snapshot: LeagueState;
    from: number;
    move: (to: number) => void;
    dismiss: () => void;
  } = $props();
  let dialog: HTMLDialogElement;
  let roundSelect: HTMLSelectElement;
  let round = $state(1);
  const count = $derived(draftRoundCount(snapshot));
  const source = $derived(snapshot.draft.find((entry) => entry.pick === from));
  const slots = $derived(draftRoundSlots(snapshot, round));
  onMount(() => {
    round = Math.ceil(from / Math.max(1, snapshot.config.draft_order.length));
    dialog.showModal();
    roundSelect.focus();
  });
  function select(to: number) {
    if (snapshot.config.draft_locked || !source || to === from) return;
    dialog.close();
    move(to);
  }
</script>

<dialog
  bind:this={dialog}
  class="draft-dialog"
  aria-labelledby="draft-move-title"
  onclose={dismiss}
  oncancel={dismiss}
>
  <div class="panel-head">
    <div>
      <h2 id="draft-move-title">Move pick {from}</h2>
      <small>{source ? snapshot.players[source.player_id]?.name : 'This pick is now empty'}</small>
    </div>
    <button aria-label="Close move picker" onclick={() => dialog.close()}>✕</button>
  </div>
  <div class="panel-body">
    <p>
      Choose an empty slot to move this player, leaving a hole. Choose an occupied slot to swap
      players. Each player goes to the team scheduled at their new pick.
    </p>
    <div class="history-round-nav">
      <button aria-label="Previous destination round" disabled={round <= 1} onclick={() => round--}
        >←</button
      ><label
        >Destination round<select bind:this={roundSelect} bind:value={round}
          >{#each Array.from({ length: count }, (_, i) => i + 1) as value}<option {value}
              >Round {value}</option
            >{/each}</select
        ></label
      ><button aria-label="Next destination round" disabled={round >= count} onclick={() => round++}
        >→</button
      >
    </div>
    {#if snapshot.config.draft_locked}<p class="amber">
        Draft editing is locked. Close this picker and unlock the history panel to move a pick.
      </p>{/if}
  </div>
  <ul class="picker-results" aria-label="Destination picks">
    {#each slots as slot}
      {@const team = snapshot.config.teams.find((entry) => entry.id === slot.team)}
      <li>
        <button
          disabled={snapshot.config.draft_locked || slot.pick === from || !source}
          aria-label={`${slot.selection ? 'Swap with' : 'Move to'} pick ${slot.pick}`}
          onclick={() => select(slot.pick)}
        >
          <span class="history-monogram" title={team?.name}>{slot.team?.toUpperCase() ?? '—'}</span>
          <span class="move-destination"
            ><strong>#{slot.pick} · {team?.name ?? slot.team}</strong><small
              >{slot.pick === from
                ? 'Current pick'
                : slot.selection
                  ? (snapshot.players[slot.selection.player_id]?.name ?? slot.selection.player_id)
                  : 'Empty slot'}</small
            ></span
          >
          <span class="pill">{slot.pick === from ? 'Here' : slot.selection ? 'Swap' : 'Move'}</span>
        </button>
      </li>
    {/each}
  </ul>
  <div class="picker-footer">
    <small>Later roster transactions keep their ownership.</small><button
      onclick={() => dialog.close()}>Cancel</button
    >
  </div>
</dialog>
