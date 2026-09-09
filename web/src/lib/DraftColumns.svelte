<script lang="ts">
  import DraftValueControls from './DraftValueControls.svelte';
  import type { DraftBoard } from './analysis';
  import { league } from './league';
  import {
    projectionSourceLabel,
    strategyDescription,
    strategyLabel,
    upsideDescription,
  } from './strategyDisplay';
  import type { LeagueState, Strategy } from './types';
  let {
    snapshot,
    board,
    sources,
    strategies,
  }: {
    snapshot: LeagueState;
    board: DraftBoard | null;
    sources: { source: string; latest_known_at: number; players: number; scoring_basis: string }[];
    strategies: Strategy[];
  } = $props();

  function sourceSelected(source: string) {
    return (
      snapshot.config.projection_columns == null ||
      snapshot.config.projection_columns.includes(source)
    );
  }
  function toggleSource(source: string, checked: boolean) {
    const selected = new Set(
      snapshot.config.projection_columns ?? sources.map((entry) => entry.source),
    );
    if (checked) selected.add(source);
    else selected.delete(source);
    league.enqueue({
      action: 'configure',
      config: { ...snapshot.config, projection_columns: [...selected] },
    });
  }
  function toggleStrategy(strategy: string, checked: boolean) {
    const selected = new Set(snapshot.config.analysis_columns ?? snapshot.config.strategies);
    if (checked) selected.add(strategy);
    else selected.delete(strategy);
    league.enqueue({
      action: 'configure',
      config: { ...snapshot.config, analysis_columns: [...selected] },
    });
  }
</script>

<details class="draft-columns">
  <summary>Columns</summary>
  <div class="draft-columns-options">
    <fieldset>
      <legend>Projection sources</legend>
      <p>
        Selected sources supply Projected and Upside. Select none to leave those forecasts
        unavailable. Choose the basis for VOR, VONA and Lineup gain below; each imported source
        remains available there regardless of this selection.
      </p>
      {#each sources as source}
        <label
          title={`${source.source} · ${source.players} players · known ${new Date(source.latest_known_at * 1000).toISOString()} · ${source.scoring_basis}`}
        >
          <input
            type="checkbox"
            checked={sourceSelected(source.source)}
            onchange={(event) => toggleSource(source.source, event.currentTarget.checked)}
          />
          <span>{projectionSourceLabel(source.source)}</span>
        </label>
      {:else}
        <p>
          No projection sources loaded. <a href="/settings">Import projections in Settings →</a>
        </p>
      {/each}
    </fieldset>
    <fieldset class="draft-upside-controls">
      <legend>Upside</legend>
      <label>
        <input
          type="checkbox"
          checked={snapshot.config.show_upside ?? true}
          onchange={(event) =>
            league.enqueue({
              action: 'configure',
              config: { ...snapshot.config, show_upside: event.currentTarget.checked },
            })}
        />
        <span>Upside</span>
      </label>
      <label for="upside-optimism"
        >Upside optimism · {Math.round((snapshot.config.upside_optimism ?? 0.5) * 100)}%</label
      >
      <input
        id="upside-optimism"
        type="range"
        min="0"
        max="100"
        step="1"
        value={(snapshot.config.upside_optimism ?? 0.5) * 100}
        aria-describedby="upside-preference upside-description"
        onchange={(event) =>
          league.enqueue({
            action: 'configure',
            config: {
              ...snapshot.config,
              upside_optimism: Number(event.currentTarget.value) / 100,
            },
          })}
      />
      <p id="upside-preference">Prefer more probable upside → Go all in on maximal upside</p>
      <p id="upside-description">{upsideDescription} This does not model breakout likelihood.</p>
    </fieldset>
    <fieldset>
      <legend>Analysis</legend>
      <div class="draft-column-option">
        <label>
          <input
            type="checkbox"
            checked={(snapshot.config.analysis_columns ?? snapshot.config.strategies).includes(
              'espn_rank',
            )}
            onchange={(event) => toggleStrategy('espn_rank', event.currentTarget.checked)}
            aria-describedby="espn-rank-description"
          />
          <span>ESPN rank</span>
        </label>
        <small id="espn-rank-description"
          >ESPN’s overall draft order. Lower ranks mean earlier selection, not more fantasy points.
          Set its format below.</small
        >
      </div>
      {#each strategies as strategy}
        <div class="draft-column-option">
          <label title={strategy.unit}>
            <input
              type="checkbox"
              aria-describedby={`strategy-description-${strategy.id}`}
              checked={(snapshot.config.analysis_columns ?? snapshot.config.strategies).includes(
                strategy.id,
              )}
              onchange={(event) => toggleStrategy(strategy.id, event.currentTarget.checked)}
            />
            <span>{strategyLabel(strategy)}</span>
          </label>
          <small id={`strategy-description-${strategy.id}`}
            ><strong>{strategy.label}.</strong> {strategyDescription(strategy)}</small
          >
        </div>
      {/each}
    </fieldset>
    <DraftValueControls {snapshot} {board} {sources} />
    <p>
      Analysis checkboxes only show or hide metrics. Coverage and omitted scoring inputs remain in
      value tooltips and Strategy evidence.
    </p>
  </div>
</details>
