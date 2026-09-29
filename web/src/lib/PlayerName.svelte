<script lang="ts">
  import type { Player } from './types';
  let { player }: { player?: Player } = $props();
</script>

<div style="min-width:0">
  <div class="player-name">{player?.name ?? 'Unknown player'}</div>
  <div class="player-meta">
    {player?.position ?? '—'} · {player?.nfl_team ?? '—'} · {player?.number == null
      ? player?.id
      : `${player.nfl_team.toLowerCase()}${player.number}`}
    {#if player?.bye_week}· BYE {player.bye_week}{/if}
    {#if player?.status && !['active', 'unknown'].includes(player.status)}<span class="amber"
        >· {player.status}{player.status_week ? ` (W${player.status_week})` : ''}</span
      >{/if}
  </div>
</div>
