<script lang="ts">
  import { league, message } from './league';
  import { number } from './search';
  import type { LeagueState, Strategy } from './types';
  import type { AnalysisMeta } from './analysis';
  let { snapshot, team }: { snapshot: LeagueState; team: string } = $props();
  let cutoffs = $state([{ week: 1, at: '' }]);
  let busy = $state(false);
  let error = $state('');
  type Report = {
    team_id: string;
    strategies: Strategy[];
    warnings: string[];
    weeks: {
      week: number;
      meta: AnalysisMeta;
      comparisons: {
        strategy: string;
        recommended_available: string | null;
        recommendation_score: number | null;
        lineup: { projected_points: number; complete: boolean };
        actual_starting_points: number | null;
        actual_minus_projected: number | null;
      }[];
    }[];
  };
  let report = $state<Report | null>(null);
  async function run() {
    busy = true;
    try {
      const queries = cutoffs.map((c) => {
        const as_of = Math.floor(new Date(c.at).getTime() / 1000);
        if (!Number.isFinite(as_of)) throw new Error('Choose an evidence cutoff for every week.');
        return { season: snapshot.config.season, week: c.week, as_of };
      });
      report = await league.post<Report>('/api/analysis/replay', { team, queries });
      error = '';
    } catch (e) {
      error = message(e);
    } finally {
      busy = false;
    }
  }
</script>

<section class="panel section-gap">
  <div class="panel-head">
    <h2>Replay historical decisions</h2>
    <span class="pill">KNOWN AT THE TIME</span>
  </div>
  <div class="panel-body stack">
    <p>
      Choose each decision’s evidence cutoff. Compare strategies against the roster and inputs
      available then; actual outcomes are loaded only after selection.
    </p>
    {#each cutoffs as cutoff, i}<div class="toolbar">
        <label
          >Week<input
            style="width:90px"
            type="number"
            min="1"
            max="18"
            bind:value={cutoff.week}
          /></label
        ><label style="flex:1"
          >Evidence cutoff<input type="datetime-local" bind:value={cutoff.at} /></label
        ><button
          style="align-self:end"
          disabled={cutoffs.length === 1}
          onclick={() => (cutoffs = cutoffs.filter((_, j) => j !== i))}>Remove week</button
        >
      </div>{/each}
    <div class="toolbar">
      <button onclick={() => cutoffs.push({ week: Math.min(18, cutoffs.at(-1)!.week + 1), at: '' })}
        >Add week</button
      ><button class="primary" disabled={busy || !team} onclick={run}
        >{busy ? 'Replaying…' : 'Compare historical strategies'}</button
      >
    </div>
    {#if error}<p class="amber">{error}</p>{/if}{#if report}<div class="table-scroll">
        <table>
          <thead
            ><tr
              ><th>Week</th><th>Strategy</th><th>Recommended available</th><th
                >Projected starters</th
              ><th>Actual starters</th><th>Difference</th></tr
            ></thead
          ><tbody
            >{#each report.weeks as week}{#each week.comparisons as comparison}<tr
                  ><td>{week.week}</td><td
                    >{report.strategies.find((s) => s.id === comparison.strategy)?.label ??
                      comparison.strategy}</td
                  ><td
                    >{comparison.recommended_available
                      ? (snapshot.players[comparison.recommended_available]?.name ??
                        comparison.recommended_available)
                      : 'Unknown'}</td
                  ><td
                    >{number(comparison.lineup.projected_points)}{comparison.lineup.complete
                      ? ''
                      : ' · incomplete'}</td
                  ><td>{number(comparison.actual_starting_points)}</td><td
                    >{number(comparison.actual_minus_projected)}</td
                  ></tr
                >{/each}{/each}</tbody
          >
        </table>
      </div>
      {#each report.warnings as warning}<p class="muted">{warning}</p>{/each}{/if}
  </div>
</section>
