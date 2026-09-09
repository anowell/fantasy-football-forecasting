<script lang="ts">
  import { league } from './league';
  import { number } from './search';
  import type { LeagueConfig, LeagueState } from './types';
  import type { DraftBoard } from './analysis';

  let { snapshot, board }: { snapshot: LeagueState; board: DraftBoard | null } = $props();
  let error = $state('');
  const positions = ['QB', 'RB', 'WR', 'TE', 'K', 'DST'];
  function configure(change: Partial<LeagueConfig>) {
    league.enqueue({ action: 'configure', config: { ...snapshot.config, ...change } });
    error = '';
  }
  function rank(position: string, value: string) {
    const overrides = { ...snapshot.config.vor_depth_overrides };
    if (!value.trim()) delete overrides[position];
    else {
      const depth = Number(value);
      if (!Number.isInteger(depth) || depth < 1 || depth > 10000) {
        error =
          'Replacement ranks must be whole numbers from 1 to 10000. Clear a rank to use the baseline.';
        return;
      }
      overrides[position] = depth;
    }
    configure({ vor_depth_overrides: overrides });
  }
</script>

<fieldset class="draft-value-controls">
  <legend>Value-based drafting</legend>
  <label for="vor-baseline">VOR baseline</label>
  <select
    id="vor-baseline"
    value={snapshot.config.vor_baseline ?? 'last_starter'}
    onchange={(event) =>
      configure({ vor_baseline: event.currentTarget.value as LeagueConfig['vor_baseline'] })}
  >
    <option value="last_starter">Last starter · league scarcity</option>
    <option value="waiver">Waiver level · free-agent depth</option>
  </select>
  <p>
    Last starter uses league-wide starting demand, including flex. Waiver level also estimates bench
    demand. Value tooltips identify the actual player and rank.
  </p>
  <details class="replacement-ranks">
    <summary>Custom replacement ranks</summary>
    <p>
      Override a position’s baseline with its projected rank. Clear an override to use the selected
      baseline. Positions need an eligible starting slot.
    </p>
    <div class="replacement-rank-grid">
      {#each positions as position}
        <label
          >{position}<input
            type="number"
            min="1"
            max="10000"
            step="1"
            aria-label={`${position} replacement rank`}
            placeholder="Auto"
            value={snapshot.config.vor_depth_overrides?.[position] ?? ''}
            onchange={(event) => rank(position, event.currentTarget.value)}
          /></label
        >
      {/each}
    </div>
    {#if board?.vor_baselines?.length}
      <ul class="replacement-baselines">
        {#each board.vor_baselines as baseline}
          <li title={baseline.basis}>
            {baseline.position}{baseline.rank == null ? '' : ` #${baseline.rank}`} · {baseline.player_id
              ? (snapshot.players[baseline.player_id]?.name ?? baseline.player_id)
              : 'No eligible baseline'} · {number(baseline.points)}
          </li>
        {/each}
      </ul>
    {/if}
  </details>
  <label for="vona-model">Opponent selection assumption</label>
  <select
    id="vona-model"
    value={snapshot.config.vona_model ?? 'roster_marginal'}
    onchange={(event) =>
      configure({ vona_model: event.currentTarget.value as LeagueConfig['vona_model'] })}
  >
    <option value="roster_marginal">Roster needs</option>
    <option value="projected">Highest projected points</option>
    <option value="same_position_run">Same-position run</option>
  </select>
  <p>
    {#if (snapshot.config.vona_model ?? 'roster_marginal') === 'roster_marginal'}Assume each
      opponent picks for their starting lineup.
    {:else if snapshot.config.vona_model === 'projected'}Assume opponents choose the highest
      projected player.
    {:else}Assume a run on the candidate’s position before your next turn.{/if}
    These are scenarios, not predictions or probabilities. The best remaining player at each position
    has zero waiting cost.
  </p>
  {#if board?.vona}
    <p class="vona-turn-context">
      {#if board.meta.revision !== snapshot.revision}<span>Updating · </span>{/if}
      {#if board.vona.next_pick != null}Next turn: #{board.vona.next_pick} · {board.vona
          .intervening_picks.length} intervening {board.vona.intervening_picks.length === 1
          ? 'pick'
          : 'picks'}.
      {:else}No upcoming draft turn.{/if}
    </p>
    <details>
      <summary>VONA scenario details</summary>
      <p>{board.vona.assumption}</p>
      {#if board.vona.intervening_picks.length}<p>
          {board.vona.intervening_picks
            .map(
              (pick) =>
                `#${pick.pick} ${snapshot.config.teams.find((team) => team.id === pick.team_id)?.name ?? pick.team_id}`,
            )
            .join(' · ')}
        </p>{/if}
      {#each board.vona.warnings as warning}<p>{warning}</p>{/each}
    </details>
  {:else}<p>Updating draft assumptions…</p>{/if}
  {#if error}<p role="alert" class="amber">{error}</p>{/if}
</fieldset>
