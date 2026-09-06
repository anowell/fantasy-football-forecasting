<script lang="ts">
  import { onMount, tick } from 'svelte';
  import type { LeagueState } from './types';
  import { matches } from './search';
  import PlayerName from './PlayerName.svelte';

  let {
    snapshot,
    pick,
    teamName,
    choose,
    dismiss,
  }: {
    snapshot: LeagueState;
    pick: number;
    teamName: string;
    choose: (player: string) => void;
    dismiss: () => void;
  } = $props();
  let dialog: HTMLDialogElement;
  let input: HTMLInputElement;
  let resultsElement: HTMLUListElement;
  let query = $state('');
  let active = $state(0);
  const drafted = $derived(new Set(snapshot.draft.map((entry) => entry.player_id)));
  const results = $derived(
    Object.values(snapshot.players)
      .filter((player) => !drafted.has(player.id) && matches(player, query))
      .toSorted((a, b) => a.name.localeCompare(b.name)),
  );
  const visible = $derived(results.slice(0, 60));

  onMount(() => {
    dialog.showModal();
    input.focus();
  });
  function select(player: string) {
    if (snapshot.config.draft_locked) return;
    dialog.close();
    choose(player);
  }
  async function navigate(event: KeyboardEvent) {
    if (event.key === 'Enter') {
      event.preventDefault();
      const player = visible[active];
      if (player) select(player.id);
    } else if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      active = Math.max(
        0,
        Math.min(visible.length - 1, active + (event.key === 'ArrowDown' ? 1 : -1)),
      );
      await tick();
      resultsElement
        .querySelector(`[data-index="${active}"]`)
        ?.scrollIntoView({ block: 'nearest' });
    }
  }
</script>

<dialog
  bind:this={dialog}
  class="draft-dialog"
  aria-labelledby="draft-picker-title"
  onclose={dismiss}
  oncancel={dismiss}
>
  <div class="panel-head">
    <div>
      <h2 id="draft-picker-title">Add player at pick {pick}</h2>
      <small>{teamName}</small>
    </div>
    <button aria-label="Close player picker" onclick={() => dialog.close()}>✕</button>
  </div>
  <div class="panel-body">
    <label
      >Find draft player<input
        bind:this={input}
        bind:value={query}
        oninput={() => (active = 0)}
        onkeydown={navigate}
        placeholder="Name, team, position or shorthand…"
        aria-describedby="draft-picker-help"
      /></label
    >
    <p id="draft-picker-help" class="picker-help">
      ↑ ↓ to browse · Enter to add · Esc to cancel. Players already drafted can be moved from their
      existing pick.
    </p>
    {#if snapshot.config.draft_locked}<p class="amber">
        Draft editing is locked. Close this picker and unlock the history panel to add a player.
      </p>{/if}
  </div>
  <span class="visually-hidden" role="status" aria-atomic="true">
    {#if visible[active]}{visible[active].name}, {visible[active].position}, {visible[active]
        .nfl_team}. Result {active + 1} of {visible.length} shown.{:else}No matching players.{/if}
  </span>
  <ul bind:this={resultsElement} class="picker-results" aria-label="Matching players">
    {#each visible as player, index (player.id)}
      <li>
        <button
          data-index={index}
          class:highlighted={index === active}
          aria-label={`Select ${player.name}`}
          disabled={snapshot.config.draft_locked}
          onclick={() => select(player.id)}
        >
          <span class="position {player.position}">{player.position}</span>
          <PlayerName {player} />
          <span class="picker-add" aria-hidden="true">+</span>
        </button>
      </li>
    {:else}<li class="empty">No undrafted players match. Try a name, team or position.</li>{/each}
  </ul>
  <div class="picker-footer">
    <small
      >{results.length} matching players{results.length > visible.length
        ? ` · First ${visible.length} shown; narrow your search`
        : ''}</small
    ><button onclick={() => dialog.close()}>Cancel</button>
  </div>
</dialog>
