<script lang="ts">
  import { league } from './league';
  import { espnRankFormatLabels, projectionSourceLabel } from './strategyDisplay';
  import { number } from './search';
  import type { LeagueConfig, LeagueState } from './types';
  import type { DraftBoard } from './analysis';

  let {
    snapshot,
    board,
    sources,
  }: { snapshot: LeagueState; board: DraftBoard | null; sources: { source: string }[] } = $props();
  const projection = $derived(snapshot.config.value_projection ?? 'average');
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
  <label for="value-projection">Projection basis</label>
  <select
    id="value-projection"
    value={typeof projection === 'object' ? `source:${projection.source}` : projection}
    onchange={(event) => {
      const value = event.currentTarget.value;
      configure({
        value_projection: value.startsWith('source:')
          ? { source: value.slice(7) }
          : (value as 'average' | 'upside'),
      });
    }}
  >
    <option value="average">Average of selected sources</option>
    <option value="upside">Upside</option>
    {#each sources as source}
      <option value={`source:${source.source}`}>{projectionSourceLabel(source.source)}</option>
    {/each}
  </select>
  <p>
    VOR, VONA and Lineup gain use this forecast basis. Projected stays the selected-source average.
    Individual sources work regardless of the source selection above. Missing forecasts remain
    unavailable.
  </p>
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
    <option value="roster_marginal">Roster needs · projection</option>
    <option value="roster_needs_espn_rank">Roster needs · ESPN rank</option>
    <option value="projected">Highest projected points</option>
    <option value="espn_rank">Highest ESPN rank</option>
    <option value="same_position_run">Same-position run</option>
  </select>
  <p>
    {#if (snapshot.config.vona_model ?? 'roster_marginal') === 'roster_marginal'}Assume each
      opponent picks to improve their projected starting lineup.
    {:else if snapshot.config.vona_model === 'roster_needs_espn_rank'}Assume opponents fill eligible
      starting slots, then choose the lowest available ESPN rank.
    {:else if snapshot.config.vona_model === 'projected'}Assume opponents choose the highest
      projected player.
    {:else if snapshot.config.vona_model === 'espn_rank'}Assume opponents choose the lowest
      available ESPN rank, within roster limits.
    {:else}Assume a run on the candidate’s position before your next turn.{/if}
    These are scenarios, not predictions or probabilities. The best remaining player at each position
    has zero waiting cost.
  </p>
  <label for="espn-rank-format">ESPN ranking format</label>
  <select
    id="espn-rank-format"
    value={snapshot.config.espn_rank_format ?? 'ppr'}
    onchange={(event) =>
      configure({
        espn_rank_format: event.currentTarget.value as LeagueConfig['espn_rank_format'],
      })}
  >
    {#each Object.entries(espnRankFormatLabels) as [value, label]}<option {value}>{label}</option
      >{/each}
  </select>
  <p>
    Rank 1 is first. ESPN ranks are draft-order preferences, not projected points or ADP. This
    format is independent of your league scoring.
  </p>
  {#if board?.espn_rank_source}
    <p>
      {board.espn_rank_source.players
        ? `${board.espn_rank_source.players} players ranked`
        : 'No ESPN ranks loaded for this format'} · {board.espn_rank_source.season} pre-draft.
      {#if board.espn_rank_source.latest_known_at != null}Imported/available {new Date(
          board.espn_rank_source.latest_known_at * 1000,
        ).toLocaleString()}.{/if}
    </p>
  {/if}
  {#if board?.espn_rank_source}
    <details>
      <summary>ESPN rank provenance</summary>
      <p>{board.espn_rank_source.source} · <code>{board.espn_rank_source.field}</code></p>
      {#if board.espn_rank_source.latest_effective_at != null}<p>
          Effective {new Date(board.espn_rank_source.latest_effective_at * 1000).toLocaleString()}.
        </p>{/if}
      <a href={board.espn_rank_source.source_url} target="_blank" rel="noreferrer"
        >ESPN source API ↗</a
      >
    </details>
  {/if}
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
