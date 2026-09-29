<script lang="ts">
  import type { LeagueEvent, LeagueState } from './types';
  let {
    events,
    snapshot,
    team = '',
  }: { events: LeagueEvent[]; snapshot: LeagueState; team?: string } = $props();
  const filtered = $derived(
    events.filter((e) => !team || JSON.stringify(e.action).includes(`"${team}"`)).toReversed(),
  );
  function description(e: LeagueEvent) {
    if (e.summary) return e.summary;
    const a = e.action;
    if (a.action === 'move_pick') return `Move / swap pick ${a.from} → ${a.to}`;
    if (a.action === 'insert_draft_slot') return `Insert slot before pick ${a.pick}`;
    if (a.action === 'remove_draft_slot') return `Remove slot ${a.pick}`;
    if (a.action === 'remove_pick') return `Remove player at pick ${a.pick}`;
    if (a.action === 'set_reserve')
      return `${a.reserve ? 'Move to IR' : 'Activate from IR'} · ${snapshot.players[a.player]?.name ?? a.player} → ${a.team}`;
    if ('player' in a)
      return `${a.action.replaceAll('_', ' ')} · ${snapshot.players[a.player]?.name ?? a.player}${'team' in a ? ` → ${a.team}` : ''}`;
    if (a.action === 'trade')
      return a.transfers
        .map((t) => `${snapshot.players[t.player]?.name ?? t.player}: ${t.from} → ${t.to}`)
        .join('; ');
    return a.action.replaceAll('_', ' ');
  }
</script>

<section class="panel">
  <div class="panel-head">
    <h2>Transaction history</h2>
    <span class="muted">{filtered.length} events</span>
  </div>
  <div class="table-scroll">
    <table>
      <thead
        ><tr><th>Effective</th><th>Change</th><th>Source / reason</th><th>Recorded</th></tr></thead
      ><tbody
        >{#each filtered as event}<tr
            ><td>{new Date(event.effective_at * 1000).toLocaleString()}</td><td
              >{description(event)}</td
            ><td
              >{event.source}{#if event.reason}<div class="muted">{event.reason}</div>{/if}</td
            ><td class="muted"
              >{new Date(event.recorded_at * 1000).toLocaleString()} · r{event.revision}</td
            ></tr
          >{:else}<tr
            ><td colspan="4" class="empty"
              >Recorded changes will appear here with their source and effective time.</td
            ></tr
          >{/each}</tbody
      >
    </table>
  </div>
</section>
