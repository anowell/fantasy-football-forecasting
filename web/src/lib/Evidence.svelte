<script lang="ts">
  import type { AnalysisMeta } from './analysis';
  let { meta, revision }: { meta: AnalysisMeta; revision: number } = $props();
</script>

<div class="muted" style="font-size:11px;line-height:1.7">
  <span class:amber={meta.revision !== revision}
    >{meta.revision !== revision ? 'Updating · ' : ''}Evidence through {meta.latest_known_at
      ? new Date(meta.latest_known_at * 1000).toLocaleString()
      : 'no eligible data'}</span
  >
  · {meta.evidence_count} records · r{meta.revision}
  <details>
    <summary>Assumptions & data quality</summary>
    <p>Only information available by {new Date(meta.as_of * 1000).toLocaleString()} is included.</p>
    {#each meta.warnings as warning}<p class="amber">{warning}</p>{:else}<p>
        No reported data quality warnings.
      </p>{/each}
  </details>
</div>
