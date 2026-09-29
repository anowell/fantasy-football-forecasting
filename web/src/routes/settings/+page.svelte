<script lang="ts">
  import { league, message } from '$lib/league';
  import DataSources from '$lib/DataSources.svelte';
  import { SCORING_PRESETS, scoringLabel, scoringPreset, scoringPresetId } from '$lib/scoring';
  import type { LeagueConfig, Player, Evidence, PlayerRanking, Action } from '$lib/types';
  let draft = $state<LeagueConfig | null>(null);
  let error = $state('');
  let info = $state('');
  let importText = $state('');
  let teamId = $state('');
  let teamName = $state('');
  let slotsText = $state('');
  let limitsText = $state('');
  let baseline = $state('');
  const snapshot = $derived($league.state!);
  const selectedScoring = $derived(draft ? (scoringPresetId(draft.scoring) ?? 'custom') : 'custom');
  function changeScoring(event: Event) {
    const id = (event.currentTarget as HTMLSelectElement).value;
    const preset = SCORING_PRESETS.find((preset) => preset.id === id);
    if (!draft || !preset) return;
    draft.scoring = scoringPreset(preset.id);
    error = '';
    info = `${preset.label} applied to this form. Save settings to use these rules.`;
  }
  function edit() {
    draft = structuredClone(snapshot.config);
    baseline = JSON.stringify(snapshot.config);
    error = '';
    info = '';
    slotsText = draft.starters.map((s) => `${s.id}: ${s.positions.join(', ')}`).join('\n');
    limitsText = JSON.stringify(draft.position_limits, null, 2);
  }
  $effect(() => {
    if (!draft) edit();
  });
  function save() {
    try {
      if (!draft) return;
      if (JSON.stringify(snapshot.config) !== baseline) {
        error =
          'League settings changed since this form opened. Your edits are preserved. Reset the form and reapply them.';
        info = '';
        return;
      }
      draft.starters = slotsText
        .split('\n')
        .filter((s) => s.trim())
        .map((line) => {
          const [id, ...rest] = line.split(':');
          const positions = rest
            .join(':')
            .split(',')
            .map((s) => s.trim().toUpperCase())
            .filter(Boolean);
          if (!id.trim() || !positions.length)
            throw new Error('Each starting slot needs an ID and positions: flex1: RB, WR, TE');
          return { id: id.trim(), positions };
        });
      draft.position_limits = JSON.parse(limitsText);
      const id = league.enqueue({ action: 'configure', config: $state.snapshot(draft) });
      if (!id) return;
      baseline = JSON.stringify(snapshot.config);
      error = '';
      info = 'Settings queued for saving.';
    } catch (e) {
      error = message(e);
    }
  }
  function addTeam() {
    if (!draft || !teamId.trim() || !teamName.trim()) return;
    const id = teamId.trim().toLowerCase();
    if (draft.teams.some((t) => t.id === id)) {
      error = 'Team ID already exists.';
      return;
    }
    draft.teams.push({ id, name: teamName.trim() });
    draft.draft_order.push(id);
    teamId = '';
    teamName = '';
  }
  function importData() {
    try {
      const data = JSON.parse(importText) as {
        players?: Player[];
        evidence?: Evidence[];
        rankings?: PlayerRanking[];
      };
      if (!data || typeof data !== 'object' || Array.isArray(data))
        throw new Error('Import requires a JSON object with players, evidence or rankings arrays.');
      const unknown = Object.keys(data).filter(
        (key) => !['players', 'evidence', 'rankings'].includes(key),
      );
      if (unknown.length) throw new Error(`Unknown import fields: ${unknown.join(', ')}.`);
      const players = data.players === undefined ? [] : data.players;
      const evidence = data.evidence === undefined ? [] : data.evidence;
      const rankings = data.rankings === undefined ? [] : data.rankings;
      if (!Array.isArray(players) || !Array.isArray(evidence) || !Array.isArray(rankings))
        throw new Error('Players, evidence and rankings must be arrays when supplied.');
      const importAction: Action = { action: 'import', players, evidence };
      const action: Action = rankings.length
        ? { action: 'batch', actions: [importAction, { action: 'import_rankings', rankings }] }
        : importAction;
      if (!league.enqueue(action, 'import')) return;
      info = `Queued ${players.length} players, ${evidence.length} evidence records and ${rankings.length} rankings.`;
      error = '';
    } catch (e) {
      error = message(e);
    }
  }
  async function readFile(e: Event) {
    const file = (e.target as HTMLInputElement).files?.[0];
    if (file) importText = await file.text();
  }
</script>

<div class="page-heading">
  <div>
    <div class="eyebrow">MAKE IT YOUR LEAGUE</div>
    <h1>Settings</h1>
    <p style="margin:0">Rules shape value. Keep the whole league on the same field.</p>
  </div>
  <div class="toolbar">
    <button onclick={edit}>Reset form</button><button class="primary" onclick={save}
      >Save settings</button
    >
  </div>
</div>
{#if error}<p class="amber" role="alert">{error}</p>{/if}{#if info}<p class="lime" role="status">
    {info}
  </p>{/if}
{#if draft}<div class="grid">
    <section class="panel">
      <div class="panel-head"><h2>League & my team</h2></div>
      <div class="panel-body form-grid">
        <label>League name<input bind:value={draft.name} /></label><label
          >Season<input type="number" min="2000" max="2100" bind:value={draft.season} /></label
        ><label
          >My team<select bind:value={draft.my_team}
            ><option value={null}>Choose team</option>{#each draft.teams as t}<option value={t.id}
                >{t.name}</option
              >{/each}</select
          ></label
        ><label
          >Rival team (optional)<select bind:value={draft.rival_team}
            ><option value={null}>None</option
            >{#each draft.teams.filter((t) => t.id !== draft?.my_team) as t}<option value={t.id}
                >{t.name}</option
              >{/each}</select
          ></label
        ><label
          >Bench slots<input
            type="number"
            min="0"
            max="100"
            bind:value={draft.bench_slots}
          /></label
        ><label
          >IR slots<input type="number" min="0" max="100" bind:value={draft.reserve_slots} /></label
        ><label
          >Draft type<select bind:value={draft.snake}
            ><option value={true}>Snake</option><option value={false}>Linear</option></select
          ></label
        >
        <div class="full">
          <p>
            Rivalry is context for comparison. No championship sacrifice or win probability is
            assumed.
          </p>
        </div>
      </div>
    </section>
    <section class="panel">
      <div class="panel-head">
        <h2>Teams & draft order</h2>
        <span class="muted">{draft.teams.length} teams</span>
      </div>
      <div class="panel-body stack">
        {#each draft.teams as t, i}<div class="toolbar">
            <span class="pill">{t.id.toUpperCase()}</span><input
              aria-label={`Name for ${t.id}`}
              bind:value={t.name}
              style="flex:1"
            /><button
              aria-label={`Move ${t.id} earlier`}
              disabled={i === 0}
              onclick={() => {
                if (!draft) return;
                [draft.teams[i - 1], draft.teams[i]] = [draft.teams[i], draft.teams[i - 1]];
                draft.draft_order = draft.teams.map((t) => t.id);
              }}>↑</button
            ><button
              class="danger"
              aria-label={`Remove ${t.id}`}
              onclick={() => {
                if (!draft) return;
                draft.teams = draft.teams.filter((team) => team.id !== t.id);
                draft.draft_order = draft.teams.map((team) => team.id);
                if (draft.my_team === t.id) draft.my_team = null;
                if (draft.rival_team === t.id) draft.rival_team = null;
              }}>Remove</button
            >
          </div>{/each}
        <div class="toolbar">
          <input
            aria-label="New team ID"
            placeholder="ID · brc"
            bind:value={teamId}
            style="width:90px"
          /><input
            aria-label="New team name"
            placeholder="Team name"
            bind:value={teamName}
            style="flex:1"
          /><button onclick={addTeam}>Add team</button>
        </div>
        <small
          >Order above is the first-round draft order. Team IDs stay stable when names change.</small
        >
      </div>
    </section>
    <section class="panel">
      <div class="panel-head">
        <h2>Scoring rules</h2>
        <span class="pill">{scoringLabel(draft.scoring)}</span>
      </div>
      <div class="panel-body stack">
        <label
          >Scoring format
          <select
            value={selectedScoring}
            onchange={changeScoring}
            aria-describedby="scoring-preset-help"
          >
            {#if selectedScoring === 'custom'}<option value="custom" disabled>Custom scoring</option
              >{/if}
            {#each SCORING_PRESETS as preset}<option value={preset.id}>{preset.label}</option
              >{/each}
          </select>
        </label>
        <p id="scoring-preset-help">
          PPR awards 1 point per reception; Half PPR awards 0.5; Non-PPR awards none. Choosing a
          preset replaces every scoring weight in this form with the app’s baseline. Changes take
          effect when you save settings.
        </p>
        <small>
          Preset baseline: 4 points per passing touchdown; 6 per rushing or receiving touchdown; 1
          per 25 passing yards and per 10 rushing or receiving yards; −2 per interception thrown or
          fumble lost. Yardage and long-touchdown bonuses are off. Kicking and defense weights are
          listed below.
        </small>
        {#if selectedScoring === 'custom'}<p class="amber">
            Your weights differ from the app’s presets. They stay unchanged until you edit a weight
            or choose a preset.
          </p>{/if}
        <details class="advanced-scoring">
          <summary>Advanced scoring · all {Object.keys(draft.scoring).length} weights</summary>
          <div class="form-grid">
            {#each Object.keys(draft.scoring) as key}<label
                >{key.replaceAll('_', ' ')}<input
                  type="number"
                  step="any"
                  bind:value={draft.scoring[key]}
                /></label
              >{/each}
          </div>
        </details>
      </div>
    </section>
    <section class="panel">
      <div class="panel-head"><h2>Lineups & strategies</h2></div>
      <div class="panel-body stack">
        <label
          >Starting slots · one per line<textarea bind:value={slotsText} aria-label="Starting slots"
          ></textarea></label
        ><label
          >Position limits · JSON<textarea bind:value={limitsText} style="min-height:80px"
          ></textarea></label
        >
        <div>
          <p>Default strategy columns</p>
          {#each $league.strategies as strategy}<label
              style="flex-direction:row;align-items:center;margin:12px 0"
              ><input
                type="checkbox"
                checked={draft.strategies.includes(strategy.id)}
                onchange={(e) => {
                  if (!draft) return;
                  draft.strategies = e.currentTarget.checked
                    ? [...draft.strategies, strategy.id]
                    : draft.strategies.filter((s) => s !== strategy.id);
                }}
              /><span>{strategy.label}<small style="display:block">{strategy.unit}</small></span
              ></label
            >{:else}<small>Strategy metadata will load from the league server.</small>{/each}
        </div>
      </div>
    </section>
  </div>{/if}
<DataSources
  season={snapshot.config.season}
  revision={snapshot.revision}
  scoring={snapshot.config.scoring}
/>
<section id="import-data" class="panel section-gap">
  <div class="panel-head">
    <h2>Import players & evidence</h2>
    <a href="/api/schema" target="_blank" rel="noreferrer">Data schema ↗</a>
  </div>
  <div class="panel-body stack">
    <p>
      Import JSON with <code>players</code>, <code>evidence</code> and optional
      <code>rankings</code> arrays. Omitted arrays are empty; rankings can be imported on their own. Use
      stable player IDs, source names, and Unix-second known/effective timestamps. Projections accept
      stat lines or explicitly league-scored points. Players, projections and rankings in one import save
      together.
    </p>
    <label
      >Choose JSON file<input
        type="file"
        accept="application/json,.json"
        onchange={readFile}
      /></label
    ><label
      >Or paste JSON<textarea
        bind:value={importText}
        placeholder={'{"players": [], "evidence": [], "rankings": []}'}></textarea></label
    >
    <div class="action-row">
      <button class="primary" disabled={!importText.trim()} onclick={importData}>Import data</button
      >
    </div>
  </div>
</section>

<style>
  .advanced-scoring summary {
    cursor: pointer;
    padding: 8px 0;
    color: var(--muted);
  }
  .advanced-scoring .form-grid {
    margin-top: 16px;
  }
</style>
