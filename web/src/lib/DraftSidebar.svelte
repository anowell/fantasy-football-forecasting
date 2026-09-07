<script lang="ts">
  import { tick } from 'svelte';
  import DraftHistory from './DraftHistory.svelte';
  import RosterPanel from './RosterPanel.svelte';
  import type { LeagueState } from './types';

  type Tab = 'history' | 'field';
  let {
    snapshot,
    points,
    active = $bindable<Tab>('history'),
  }: {
    snapshot: LeagueState;
    points: Record<string, number | null>;
    active?: Tab;
  } = $props();
  let viewport: HTMLDivElement;
  let tablist: HTMLDivElement;
  let previous: Tab = active;
  const scrollPositions: Record<Tab, number> = { history: 0, field: 0 };
  const tabs: { id: Tab; label: string }[] = [
    { id: 'history', label: 'Draft history' },
    { id: 'field', label: 'The field' },
  ];

  $effect.pre(() => {
    const selected = active;
    if (viewport && previous !== selected) {
      scrollPositions[previous] = viewport.scrollTop;
      previous = selected;
      void tick().then(() => {
        viewport.scrollTop = scrollPositions[selected];
      });
    }
  });
  function navigate(event: KeyboardEvent) {
    const index = tabs.findIndex((tab) => tab.id === active);
    let next: number;
    if (event.key === 'ArrowRight') next = (index + 1) % tabs.length;
    else if (event.key === 'ArrowLeft') next = (index + tabs.length - 1) % tabs.length;
    else if (event.key === 'Home') next = 0;
    else if (event.key === 'End') next = tabs.length - 1;
    else return;
    event.preventDefault();
    active = tabs[next].id;
    tablist.querySelector<HTMLButtonElement>(`#draft-${active}-tab`)?.focus();
  }
</script>

<aside class="panel draft-sidebar" aria-label="Draft sidebar">
  <div bind:this={tablist} class="draft-sidebar-tabs" role="tablist" aria-label="Draft sidebar">
    {#each tabs as tab}
      <button
        id={`draft-${tab.id}-tab`}
        role="tab"
        aria-selected={active === tab.id}
        aria-controls={`draft-${tab.id}-panel`}
        tabindex={active === tab.id ? 0 : -1}
        onclick={() => (active = tab.id)}
        onkeydown={navigate}>{tab.label}</button
      >
    {/each}
  </div>
  <div bind:this={viewport} class="draft-sidebar-viewport">
    <div
      id="draft-history-panel"
      role="tabpanel"
      aria-labelledby="draft-history-tab"
      hidden={active !== 'history'}
      tabindex="0"
    >
      <DraftHistory {snapshot} />
    </div>
    <div
      id="draft-field-panel"
      role="tabpanel"
      aria-labelledby="draft-field-tab"
      hidden={active !== 'field'}
      tabindex="0"
    >
      <RosterPanel {snapshot} {points} />
    </div>
  </div>
</aside>
