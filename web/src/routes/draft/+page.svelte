<script lang="ts">
  import { league, nextPick } from '$lib/league';
  import { matches, number, queryString } from '$lib/search';
  import PlayerName from '$lib/PlayerName.svelte';
  import RosterPanel from '$lib/RosterPanel.svelte';
  import type { DraftBoard } from '$lib/analysis';
  import Evidence from '$lib/Evidence.svelte';
  import type { Player } from '$lib/types';
  let viewport: HTMLDivElement;
  let scrollTop = $state(0);
  let capturePick = $state<number | null>(null);
  let search = $state('');
  let position = $state('ALL');
  let showAssigned = $state(false);
  let sort = $state('');
  let descending = $state(true);
  let correction = $state(false);
  let pick = $state(1);
  let correctionTeam = $state('');
  let correctionPlayer = $state('');
  let correctionReason = $state('');
  let board = $state<DraftBoard | null>(null);
  let analysisError = $state('');
  let boardRevision = $state(-1);
  const snapshot = $derived($league.state!);
  const turn = $derived(nextPick(snapshot));
  const myTeam = $derived(snapshot.config.my_team ?? snapshot.config.teams[0]?.id ?? '');
  $effect(() => {
    if (!sort) {
      sort = snapshot.config.strategies[0] ?? 'name';
      descending = $league.strategies.find((s) => s.id === sort)?.higher_is_better ?? true;
    }
  });
  const columns = $derived(
    (board?.strategies ?? $league.strategies).filter((s) =>
      snapshot.config.strategies.includes(s.id),
    ),
  );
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
        if (columns.some((s) => s.id === sort)) {
          const av = value(a.id, sort),
            bv = value(b.id, sort);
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
      descending = columns.find((s) => s.id === column)?.higher_is_better ?? false;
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
  function correct() {
    if (!correctionTeam || !correctionPlayer) return;
    league.enqueue(
      { action: 'correct_pick', pick, team: correctionTeam, player: correctionPlayer },
      'draft',
      correctionReason || null,
    );
    correction = false;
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
    ><button
      onclick={() => {
        correction = !correction;
        pick = turn.pick;
        correctionTeam = turn.team ?? '';
      }}>Correct a pick</button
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
{#if correction}<section class="panel panel-body section-gap" style="margin-bottom:20px">
    <h2>Correct the draft record</h2>
    {#if snapshot.config.draft_locked}<p class="amber">
        Unlock the draft to insert, move or remove a pick.
      </p>{/if}
    <div class="form-grid">
      <label>Overall pick<input type="number" min="1" bind:value={pick} /></label><label
        >Team<select bind:value={correctionTeam}
          ><option value="">Choose team</option>{#each snapshot.config.teams as t}<option
              value={t.id}>{t.name}</option
            >{/each}</select
        ></label
      ><label
        >Player<select bind:value={correctionPlayer}
          ><option value="">Choose player</option
          >{#each Object.values(snapshot.players).toSorted( (a, b) => a.name.localeCompare(b.name) ) as p}<option
              value={p.id}>{p.name} · {p.position} · {p.nfl_team}</option
            >{/each}</select
        ></label
      ><label
        >Reason<input
          bind:value={correctionReason}
          placeholder="Missed pick, wrong team, correction…"
        /></label
      >
    </div>
    <div class="action-row">
      <button
        class="danger"
        disabled={snapshot.config.draft_locked}
        onclick={() => {
          league.enqueue({ action: 'remove_pick', pick }, 'draft', correctionReason || null);
          correction = false;
        }}>Remove this pick</button
      ><button
        class="primary"
        disabled={snapshot.config.draft_locked || !correctionTeam || !correctionPlayer}
        onclick={correct}>Save correction</button
      >
    </div>
  </section>{/if}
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
      <div
        bind:this={viewport}
        class="table-scroll"
        style="max-height:640px"
        onscroll={(e) => (scrollTop = e.currentTarget.scrollTop)}
      >
        <table class="draft-table">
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
                  ><button title={column.unit} onclick={() => sortBy(column.id)}
                    >{column.label} {sort === column.id ? (descending ? '↓' : '↑') : ''}</button
                  ></th
                >{/each}<th>Assign to team</th></tr
            ></thead
          ><tbody
            >{#if start > 0}<tr aria-hidden="true"
                ><td colspan={6 + columns.length} style={`height:${start * 64}px;padding:0`}
                ></td></tr
              >{/if}{#each visible as player, index (player.id)}<tr style="height:64px"
                ><td class="muted">{start + index + 1}</td><td><PlayerName {player} /></td><td
                  ><span class="position {player.position}">{player.position}</span></td
                ><td>{player.nfl_team}</td><td>{player.bye_week ?? '—'}</td
                >{#each columns as column}<td
                    class="num"
                    title={scores.get(player.id)?.find((s) => s.strategy === column.id)
                      ?.explanation}>{number(value(player.id, column.id))}</td
                  >{/each}<td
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
                ><td colspan={6 + columns.length} class="empty"
                  >{Object.keys(snapshot.players).length
                    ? 'No matching players. Clear the search or change position.'
                    : 'Import a player pool and projections in Settings to start drafting.'}</td
                ></tr
              >{/each}{#if players.length > start + 25}<tr aria-hidden="true"
                ><td
                  colspan={6 + columns.length}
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
  <RosterPanel
    {snapshot}
    points={Object.fromEntries(board?.players.map((p) => [p.player.id, p.projected_points]) ?? [])}
  />
</div>
