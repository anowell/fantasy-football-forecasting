<script lang="ts">
  import { number } from './search';
  let {
    observations,
    position,
  }: {
    observations: { week: number; points: number | null; opportunities: number | null }[];
    position?: string;
  } = $props();
  const hasUsage = $derived(!['K', 'DST'].includes(position ?? ''));
</script>

<div class="usage-history" aria-label="Recent points and usage">
  {#each observations as observation}
    <div>
      <small>W{observation.week}</small><strong
        >{number(observation.points)} <small>pts</small></strong
      >
      {#if hasUsage}<span>{number(observation.opportunities)} <small>opp.</small></span>{/if}
    </div>
  {:else}<small class="muted">Recent actuals unavailable</small>{/each}
</div>
{#if hasUsage && observations.length}<small class="usage-label muted"
    >Carries + targets{position === 'QB' ? '; excludes passes' : ''}</small
  >{/if}

<style>
  .usage-history {
    display: flex;
    gap: 14px;
    margin: 8px 0 3px;
    font-size: 12px;
  }
  .usage-history > div {
    display: grid;
    gap: 3px;
  }
  .usage-history small,
  .usage-label {
    color: var(--muted);
    font-size: 10px;
  }
</style>
