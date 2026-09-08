<script lang="ts">
  import { onMount } from 'svelte';
  import { strategyLabel, strategyDescription } from '$lib/strategyDisplay';
  import { league, nextPick } from '$lib/league';
  import { matches, number, queryString } from '$lib/search';
  import PlayerName from '$lib/PlayerName.svelte';
  import DraftSidebar from '$lib/DraftSidebar.svelte';
  import DraftColumns from '$lib/DraftColumns.svelte';
  import type { DraftBoard } from '$lib/analysis';
  import Evidence from '$lib/Evidence.svelte';
  import type { Player } from '$lib/types';
  let sidebarTab = $state<'history' | 'field'>('history');
  let viewport: HTMLDivElement;
  let tableElement: HTMLTableElement;
  let horizontalOffset = $state(0);
  let horizontalMax = $state(0);
  function measureColumns() {
    horizontalOffset = viewport.scrollLeft;
    horizontalMax = Math.max(0, viewport.scrollWidth - viewport.clientWidth);
  }
  onMount(() => {
    const observer = new ResizeObserver(measureColumns);
    observer.observe(viewport);
    observer.observe(tableElement);
    measureColumns();
    return () => observer.disconnect();
  });
  function scrollColumns(direction: number) {
    viewport.scrollBy({ left: direction * Math.max(180, viewport.clientWidth * 0.7) });
  }
  let scrollTop = $state(0);
  let capturePick = $state<number | null>(null);
  let search = $state('');
  let position = $state('ALL');
  let showAssigned = $state(false);
  let sort = $state('');
  let descending = $state(true);
  let board = $state<DraftBoard | null>(null);
  let analysisError = $state('');
  let boardRevision = $state(-1);
  const snapshot = $derived($league.state!);
  const turn = $derived(nextPick(snapshot));
  const myTeam = $derived(snapshot.config.my_team ?? snapshot.config.teams[0]?.id ?? '');
  $effect(() => {
    if (!sort) {
      sort = (snapshot.config.analysis_columns ?? snapshot.config.strategies)[0] ?? 'name';
      descending = $league.strategies.find((s) => s.id === sort)?.higher_is_better ?? true;
    }
  });
  const columns = $derived(
    (board?.strategies ?? $league.strategies).filter((s) =>
      (snapshot.config.analysis_columns ?? snapshot.config.strategies).includes(s.id),
    ),
  );
  const projectionSources = $derived(board?.projection_sources ?? []);
  const sourceColumns = $derived(
    projectionSources.filter(
      (entry) =>
        snapshot.config.projection_columns == null ||
        snapshot.config.projection_columns.includes(entry.source),
    ),
  );
  const sourceRows = $derived(
    new Map(
      board?.players.map((row) => [
        row.player.id,
        new Map(row.source_projections?.map((value) => [value.source, value]) ?? []),
      ]) ?? [],
    ),
  );
  function sourceValue(player: string, source: string) {
    return boardRevision === snapshot.revision ? sourceRows.get(player)?.get(source) : undefined;
  }
  function sourceTitle(player: string, source: string) {
    if (boardRevision !== snapshot.revision)
      return `${source}: updating for current league revision`;
    const value = sourceValue(player, source);
    if (!value || value.points === null) return `${source}: no eligible projection`;
    return `${source}: ${value.covered_weeks}/${value.expected_weeks} weeks; known ${new Date(value.latest_known_at * 1000).toISOString()}${value.covered_weeks < value.expected_weeks ? '; partial total' : ''}`;
  }
  $effect(() => {
    if (!board) return;
    if (
      sort.startsWith('source:') &&
      !sourceColumns.some((entry) => `source:${entry.source}` === sort)
    )
      sort = columns[0]?.id ?? 'name';
    else if (
      !sort.startsWith('source:') &&
      !['name', 'position', 'nfl_team', 'bye_week'].includes(sort) &&
      !columns.some((entry) => entry.id === sort)
    )
      sort = columns[0]?.id ?? 'name';
  });
  const scores = $derived(new Map(board?.players.map((r) => [r.player.id, r.scores]) ?? []));
  function value(player: string, strategy: string) {
    return scores.get(player)?.find((s) => s.strategy === strategy)?.value ?? null;
  }
  const unavailable = $derived(
    new Set([
      ...snapshot.rosters.map((r) => r.player_id),
      ...snapshot.draft.map((p) => p.player_id),
    ]),
  );
  const players = $derived(
    Object.values(snapshot.players)
      .filter(
        (p) =>
          (position === 'ALL' ||
            p.position === position ||
            (position === 'FLEX' && ['RB', 'WR', 'TE'].includes(p.position))) &&
          matches(p, search) &&
          (showAssigned || !unavailable.has(p.id)),
      )
      .toSorted((a, b) => {
        if (sort.startsWith('source:') || columns.some((s) => s.id === sort)) {
          const av = sort.startsWith('source:')
              ? (sourceValue(a.id, sort.slice(7))?.points ?? null)
              : value(a.id, sort),
            bv = sort.startsWith('source:')
              ? (sourceValue(b.id, sort.slice(7))?.points ?? null)
              : value(b.id, sort);
          if (av === null) return bv === null ? 0 : 1;
          if (bv === null) return -1;
          return descending ? bv - av : av - bv;
        }
        const key = sort as keyof Player;
        const av = a[key],
          bv = b[key];
        const result =
          typeof av === 'number' && typeof bv === 'number'
            ? av - bv
            : String(av ?? '').localeCompare(String(bv ?? ''));
        return descending ? -result : result;
      }),
  );
  const start = $derived(Math.max(0, Math.floor(scrollTop / 64) - 5));
  const visible = $derived(players.slice(start, start + 25));
  $effect(() => {
    search;
    position;
    showAssigned;
    sort;
    scrollTop = 0;
    if (viewport) viewport.scrollTop = 0;
  });
  function sortBy(column: string) {
    if (sort === column) descending = !descending;
    else {
      sort = column;
      descending =
        column.startsWith('source:') ||
        (columns.find((s) => s.id === column)?.higher_is_better ?? false);
    }
  }
  function draft(player: string, team: string) {
    const previous = snapshot.draft.find((p) => p.player_id === player);
    league.enqueue(
      previous
        ? { action: 'correct_pick', player, team, pick: previous.pick }
        : { action: 'draft', player, team, pick: capturePick ?? turn.pick },
      'draft',
      previous ? 'Moved draft assignment' : null,
    );
    capturePick = null;
  }
  $effect(() => {
    const revision = snapshot.revision;
    const team = myTeam;
    if (!team) return;
    let live = true;
    league
      .get<DraftBoard>(`/api/analysis/board?${queryString(snapshot.config.season, '', team)}`)
      .then((result) => {
        if (live) {
          board = result;
          boardRevision = revision;
          analysisError = '';
        }
      })
      .catch((e) => {
        if (live) analysisError = String(e.message);
      });
    return () => {
      live = false;
    };
  });
</script>

<div class="page-heading">
  <div>
    <div class="eyebrow">LIVE DECISION BOARD · {snapshot.config.season}</div>
    <h1>Draft room</h1>
    <p style="margin:0">See the field. Find the edge. Make the pick.</p>
  </div>
  <div class="toolbar">
    <button
      class:active={snapshot.config.draft_locked}
      onclick={() =>
        league.enqueue({
          action: 'configure',
          config: { ...snapshot.config, draft_locked: !snapshot.config.draft_locked },
        })}>{snapshot.config.draft_locked ? '● Locked' : '◇ Unlocked'}</button
    >
    <a class="history-jump" href="#draft-history-tab" onclick={() => (sidebarTab = 'history')}
      >Draft history ↓</a
    >
  </div>
</div>
<div class="callout">
  <div>
    <div class="eyebrow" style="margin-bottom:5px">ON THE CLOCK</div>
    <h2>
      {snapshot.config.teams.find((t) => t.id === turn.team)?.name ??
        (snapshot.config.teams.length ? 'Draft complete' : 'Set your teams in Settings')}
    </h2>
    <small
      >{snapshot.config.snake ? 'Snake draft' : 'Linear draft'} · {snapshot.config.teams.length} teams</small
    >
  </div>
  <div style="border-left:1px solid #4a5e34;padding-left:24px">
    <span class="number"
      >{turn.round}<span style="font-size:18px;color:#a0b58a"
        >.{String(turn.position).padStart(2, '0')}</span
      ></span
    >
    <div class="muted">Overall pick {turn.pick}</div>
  </div>
  <div style="margin-left:auto;text-align:right">
    <strong class="lime">{snapshot.draft.length} picks tracked</strong>
    <div class="muted" style="margin-top:7px">
      {$league.pending.length ? `${$league.pending.length} saving` : 'Board is up to date'}
    </div>
  </div>
</div>
{#if !snapshot.config.draft_locked}<div class="notice" style="margin-bottom:18px;border-radius:6px">
    Unlocked · Assign any team or pick position. Review roster and draft issues after the rush.
    <div class="toolbar">
      <span>Capturing #{capturePick ?? turn.pick}</span><button
        onclick={() => (capturePick = (capturePick ?? turn.pick) + 1)}>Skip missing pick</button
      >{#if capturePick}<button onclick={() => (capturePick = null)}>Reset next pick</button>{/if}
    </div>
  </div>{/if}
<div class="board-layout">
  <div class="board-main">
    <section class="panel">
      <div class="panel-head">
        <input
          class="search"
          aria-label="Search players"
          placeholder="Search name, team, position or shorthand…"
          bind:value={search}
          onkeydown={(e) => {
            if (e.key === 'Enter' && players[0] && turn.team) {
              e.preventDefault();
              draft(players[0].id, turn.team);
            }
          }}
        /><button class:active={showAssigned} onclick={() => (showAssigned = !showAssigned)}
          >{showAssigned ? 'All players' : 'Available'}</button
        >
      </div>
      <div class="panel-body toolbar" style="padding:12px 16px">
        {#each ['ALL', 'QB', 'RB', 'WR', 'TE', 'FLEX', 'K', 'DST'] as pos}<button
            class="team-button"
            class:active={position === pos}
            onclick={() => (position = pos)}>{pos}</button
          >{/each}<span class="muted" style="margin-left:auto;font-size:11px"
          >{players.length} players</span
        >
      </div>
      <DraftColumns
        {snapshot}
        sources={projectionSources}
        strategies={board?.strategies ?? $league.strategies}
      />
      <div class="draft-table-guide">
        <small
          >{projectionSources.length === 1
            ? `Forecast source: ${projectionSources[0].source}.`
            : projectionSources.length > 1
              ? `Forecasts average ${projectionSources.length} sources equally.`
              : 'No forecast sources loaded.'} Metric definitions are in Columns.</small
        >
        {#if horizontalMax > 1}
          <div class="table-navigation">
            <span>Scroll for more columns</span>
            <button
              aria-label="Scroll draft table left"
              aria-controls="draft-table-scroll"
              disabled={horizontalOffset <= 1}
              onclick={() => scrollColumns(-1)}>←</button
            >
            <button
              aria-label="Scroll draft table right"
              aria-controls="draft-table-scroll"
              disabled={horizontalOffset >= horizontalMax - 1}
              onclick={() => scrollColumns(1)}>→</button
            >
          </div>
        {/if}
      </div>
      <div
        bind:this={viewport}
        id="draft-table-scroll"
        class="table-scroll"
        role="region"
        aria-label="Draft player table"
        style="max-height:640px"
        onscroll={(e) => {
          scrollTop = e.currentTarget.scrollTop;
          measureColumns();
        }}
      >
        <table bind:this={tableElement} class="draft-table">
          <thead
            ><tr
              ><th>#</th><th
                ><button onclick={() => sortBy('name')}
                  >Player {sort === 'name' ? (descending ? '↓' : '↑') : ''}</button
                ></th
              ><th><button onclick={() => sortBy('position')}>Pos</button></th><th
                ><button onclick={() => sortBy('nfl_team')}>Team</button></th
              ><th><button onclick={() => sortBy('bye_week')}>Bye</button></th
              >{#each columns as column}<th class="num"
                  ><button
                    title={`${column.label} · ${column.unit}. ${strategyDescription(column)}`}
                    onclick={() => sortBy(column.id)}
                    >{strategyLabel(column)}
                    {sort === column.id ? (descending ? '↓' : '↑') : ''}</button
                  ></th
                >{/each}{#each sourceColumns as column}<th class="num"
                  ><button
                    onclick={() => sortBy(`source:${column.source}`)}
                    title="Source projection points"
                    >{column.source}
                    {sort === `source:${column.source}` ? (descending ? '↓' : '↑') : ''}</button
                  ></th
                >{/each}<th>Assign to team</th></tr
            ></thead
          ><tbody
            >{#if start > 0}<tr aria-hidden="true"
                ><td
                  colspan={6 + columns.length + sourceColumns.length}
                  style={`height:${start * 64}px;padding:0`}
                ></td></tr
              >{/if}{#each visible as player, index (player.id)}<tr style="height:64px"
                ><td class="muted">{start + index + 1}</td><td><PlayerName {player} /></td><td
                  ><span class="position {player.position}">{player.position}</span></td
                ><td>{player.nfl_team}</td><td>{player.bye_week ?? '—'}</td
                >{#each columns as column}<td
                    class="num"
                    title={scores.get(player.id)?.find((s) => s.strategy === column.id)
                      ?.explanation}>{number(value(player.id, column.id))}</td
                  >{/each}{#each sourceColumns as column}
                  {@const projection = sourceValue(player.id, column.source)}
                  <td class="num" title={sourceTitle(player.id, column.source)}
                    >{number(
                      projection?.points,
                    )}{#if projection?.points != null && projection.covered_weeks < projection.expected_weeks}<span
                        class="partial-projection"
                        aria-label="partial total">*</span
                      >{/if}</td
                  >
                {/each}<td
                  ><div class="assignments">
                    {#each snapshot.config.teams as team}<button
                        class="team-button"
                        class:mine={team.id === myTeam}
                        class:active={snapshot.rosters.some(
                          (r) => r.player_id === player.id && r.team_id === team.id,
                        )}
                        disabled={snapshot.config.draft_locked &&
                          (team.id !== turn.team || unavailable.has(player.id))}
                        aria-label={`Draft ${player.name} to ${team.name}`}
                        title={team.name}
                        onclick={() => draft(player.id, team.id)}>{team.id.toUpperCase()}</button
                      >{/each}
                  </div></td
                ></tr
              >{:else}<tr
                ><td colspan={6 + columns.length + sourceColumns.length} class="empty"
                  >{Object.keys(snapshot.players).length
                    ? 'No matching players. Clear the search or change position.'
                    : 'Import a player pool and projections in Settings to start drafting.'}</td
                ></tr
              >{/each}{#if players.length > start + 25}<tr aria-hidden="true"
                ><td
                  colspan={6 + columns.length + sourceColumns.length}
                  style={`height:${(players.length - start - 25) * 64}px;padding:0`}
                ></td></tr
              >{/if}</tbody
          >
        </table>
      </div>
    </section>
    <details class="panel details section-gap">
      <summary>Strategy evidence {boardRevision !== snapshot.revision ? '· Updating' : ''}</summary
      >{#if analysisError}<p>{analysisError}</p>{:else if board}<Evidence
          meta={board.meta}
          revision={snapshot.revision}
        />{#each columns as column}<p>
            <strong>{column.label}</strong> · {column.unit} · version {column.version}
          </p>{/each}{:else}<p>Prepared rankings will appear when evidence is available.</p>{/if}
    </details>
  </div>
  <DraftSidebar
    {snapshot}
    bind:active={sidebarTab}
    points={Object.fromEntries(board?.players.map((p) => [p.player.id, p.projected_points]) ?? [])}
  />
</div>
