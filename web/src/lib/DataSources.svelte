<script lang="ts">
  import { league, message } from './league';
  import { scoringLabel } from './scoring';

  interface SourceReport {
    revision: number;
    as_of: number;
    scoring_fingerprint: string;
    sources: {
      source: string;
      kind: 'projection' | 'actual';
      season: number;
      weeks: number[];
      season_total_records: number;
      estimated_stats: string[];
      players: number;
      records: number;
      earliest_known_at: number;
      latest_known_at: number;
      latest_effective_at: number;
      scoring_basis: string;
    }[];
  }
  let {
    season,
    revision,
    scoring,
  }: { season: number; revision: number; scoring: Record<string, number> } = $props();
  let report = $state<SourceReport | null>(null);
  let loading = $state(false);
  let error = $state('');
  let request = $state(0);

  $effect(() => {
    const currentSeason = season;
    revision;
    request;
    let live = true;
    loading = true;
    error = '';
    league
      .get<SourceReport>(`/api/data/sources?season=${currentSeason}`)
      .then((result) => {
        if (live) report = result;
      })
      .catch((cause) => {
        if (live) error = message(cause);
      })
      .finally(() => {
        if (live) loading = false;
      });
    return () => {
      live = false;
    };
  });

  function weeksLabel(weeks: number[]) {
    if (!weeks.length) return 'No weeks';
    const contiguous = weeks.every((week, index) => index === 0 || week === weeks[index - 1] + 1);
    if (weeks.length > 2 && contiguous) return `Weeks ${weeks[0]}–${weeks[weeks.length - 1]}`;
    return `${weeks.length === 1 ? 'Week' : 'Weeks'} ${weeks.join(', ')}`;
  }
  function timestamp(value: number) {
    return new Date(value * 1000).toLocaleString();
  }
</script>

<section class="panel section-gap" aria-labelledby="data-sources-title">
  <div class="panel-head">
    <h2 id="data-sources-title">Loaded data sources</h2>
    <button disabled={loading} onclick={() => request++}>
      {loading ? 'Checking sources…' : error ? 'Retry source status' : 'Refresh source status'}
    </button>
  </div>
  <div class="panel-body stack">
    <p>
      {season} season · Saved scoring: <strong>{scoringLabel(scoring)}</strong>. Imported raw stat
      projections are rescored using these saved league rules. Draft columns use season totals where
      supplied; other sources sum available weekly forecasts. Missing weeks stay missing. Coverage
      may omit bye weeks.
    </p>
    {#if error}
      <p class="amber" role="alert">Could not load source status. {error}</p>
    {:else if loading}
      <p class="muted" role="status">Checking imported data…</p>
    {/if}
    {#if report?.sources?.length}
      {#if error || loading || report.revision !== revision}<small class="amber"
          >Showing the last loaded source status.</small
        >{/if}
      <div class="source-status-list">
        {#each report.sources as source (`${source.source}:${source.kind}:${source.season}`)}
          <article
            class="source-status-card"
            aria-label={`${source.source} ${source.kind} ${source.season}`}
          >
            <div class="toolbar">
              <strong>{source.source}</strong>
              <span class="pill"
                >{source.kind === 'projection' ? 'Projection' : 'Actual results'}</span
              >
              <span class="muted">{source.season}</span>
            </div>
            <p>
              {source.season_total_records
                ? `Season totals${source.weeks.length ? ` + ${weeksLabel(source.weeks)}` : ''}`
                : weeksLabel(source.weeks)} · {source.players.toLocaleString()} players · {source.records.toLocaleString()}
              records
            </p>
            <small>Latest data available/imported {timestamp(source.latest_known_at)}</small>
            {#if source.scoring_basis}<p>{source.scoring_basis}.</p>{/if}
            {#if source.estimated_stats?.length}
              <details>
                <summary class="amber">≈ Partial scoring coverage</summary>
                <p>
                  Missing inputs vary by player and forecast. Hover a draft value for its omissions.
                  Across this source, affected categories include {source.estimated_stats
                    .map((stat) => stat.replaceAll('_', ' '))
                    .join(', ')}.
                </p>
              </details>
            {/if}
            <details>
              <summary>Data timestamps</summary>
              <p>
                First available/imported {timestamp(source.earliest_known_at)}<br />Latest effective
                time {timestamp(source.latest_effective_at)}
              </p>
              <p>
                Availability records when data became known to this tracker. It is not necessarily
                the publisher’s update time.
              </p>
            </details>
          </article>
        {/each}
      </div>
    {:else if !loading && !error}
      <p>
        No data sources loaded for {season}. <a href="#import-data">Import a JSON file below</a> or use
        the projection import commands.
      </p>
    {/if}
    <details class="source-refresh-help">
      <summary>Import or refresh projections from the terminal</summary>
      <p>
        From the project directory, run a command below to fetch and import forecasts into the
        default store. Then refresh this status.
      </p>
      <ul>
        <li>ESPN: <code>just import-espn {season}</code></li>
        <li>Sleeper / RotoWire: <code>just import-sleeper {season}</code></li>
        <li>FFToday: <code>just import-fftoday {season}</code></li>
      </ul>
      <p>
        This status button only checks imported data. For another store, append its path to the
        command, for example: <code>just import-espn {season} data/real.json</code>.
      </p>
    </details>
    <small
      >Source counts describe imported evidence. Scoring rules and the analysis time window
      determine which records can contribute to a result. Supplied point totals require matching
      scoring rules; unavailable stat categories can prevent a score.</small
    >
  </div>
</section>

<style>
  .source-status-list {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 320px), 1fr));
    gap: 14px;
  }
  .source-status-card {
    padding: 16px;
    border: 1px solid var(--line);
    border-radius: 6px;
    min-width: 0;
  }
  .source-status-card strong {
    overflow-wrap: anywhere;
  }
  .source-status-card p {
    margin: 10px 0;
    font-size: 12px;
    line-height: 1.6;
  }
  .source-status-card small {
    display: block;
    line-height: 1.6;
  }
  details {
    font-size: 12px;
  }
  summary {
    cursor: pointer;
    color: var(--muted);
    margin-top: 10px;
  }
  .source-refresh-help p {
    font-size: 12px;
    line-height: 1.7;
  }
</style>
