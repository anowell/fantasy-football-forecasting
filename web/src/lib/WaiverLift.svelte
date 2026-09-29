<script lang="ts">
  import { league, message } from './league';
  import { number } from './search';
  import { waiverReasons, type WaiverReport } from './analysis';
  import PlayerName from './PlayerName.svelte';
  import PlayerMarket from './PlayerMarket.svelte';
  import UsageHistory from './UsageHistory.svelte';
  let { team, season, week }: { team: string; season: number; week?: number } = $props();
  let report = $state<WaiverReport | null>(null);
  let loading = $state(false);
  let error = $state('');
  const snapshot = $derived($league.state!);
  $effect(() => {
    const revision = snapshot.revision;
    const selectedTeam = team;
    const selectedSeason = season;
    const selectedWeek = week;
    let active = true;
    report = null;
    error = '';
    loading = true;
    async function load() {
      const decisionWeek =
        selectedWeek ??
        (
          await league.get<{ week: number }>(
            `/api/analysis/decisions?season=${selectedSeason}&team=${encodeURIComponent(selectedTeam)}`,
          )
        ).week;
      if (!active) return;
      const params = new URLSearchParams({
        season: String(selectedSeason),
        team: selectedTeam,
        week: String(decisionWeek),
        through_week: String(Math.min(18, decisionWeek + 3)),
        limit: '3',
      });
      const result = await league.get<WaiverReport>(`/api/analysis/waivers?${params}`);
      if (active) report = result;
    }
    load()
      .catch((cause) => {
        if (active) error = message(cause);
      })
      .finally(() => {
        if (active) loading = false;
      });
    return () => {
      active = false;
    };
  });
  function signed(value: number | null) {
    return value === null ? '—' : `${value > 0 ? '+' : ''}${number(value)}`;
  }
</script>

<section class="panel section-gap waiver-lift" aria-label="Waiver lift">
  <div class="panel-head">
    <div>
      <h2>Waiver lift{report ? ` · Week ${report.week}` : ''}</h2>
      <small class="muted"
        >Available improvements to starting points, bye cover, or backup depth</small
      >
    </div>
    <a
      href={`/moves/waivers?team=${encodeURIComponent(team)}${report ? `&week=${report.week}` : ''}`}
      >Explore waivers →</a
    >
  </div>
  {#if loading}<p class="panel-body muted" role="status">
      Comparing available players with this roster…
    </p>
  {:else if error}<p class="panel-body amber" role="status">
      Waiver comparison unavailable. {error}
    </p>
  {:else if report}
    {#if report.missing_forecast_players?.length}<p class="panel-body amber">
        Week {report.week} forecast missing for {report.missing_forecast_players
          .map((id) => snapshot.players[id]?.name ?? id)
          .join(', ')}. Comparisons affected by these players stay unknown.
      </p>{/if}
    <div class="lift-grid">
      {#each report.recommendations ?? [] as candidate}
        {@const player = snapshot.players[candidate.add]}
        <article>
          <PlayerName {player} />
          <div class="lift-numbers">
            <strong>{signed(candidate.this_week_gain)} <small>starter lift</small></strong><span
              >{number(candidate.projected)} <small>projected points</small></span
            >
          </div>
          <p>{waiverReasons[candidate.recommendation_reason] ?? candidate.recommendation_reason}</p>
          {#if candidate.backup_gain !== null && candidate.backup_for}<p class="muted">
              {signed(candidate.backup_gain)} backup lift if {snapshot.players[candidate.backup_for]
                ?.name ?? candidate.backup_for} is unavailable.
            </p>{/if}
          {#if candidate.backup_loss != null && candidate.backup_loss < 0 && candidate.backup_loss_for}<p
              class="amber"
            >
              {signed(candidate.backup_loss)} backup lift if {snapshot.players[
                candidate.backup_loss_for
              ]?.name ?? candidate.backup_loss_for} is unavailable.
            </p>{/if}
          {#if candidate.bye_cover_weeks.length}<p>
              Bye cover: {candidate.bye_cover_weeks.map((w) => `W${w}`).join(', ')}
            </p>{/if}
          <p class="muted">
            {candidate.drop
              ? `Requires dropping ${snapshot.players[candidate.drop]?.name ?? candidate.drop}`
              : 'Uses an open roster spot'}
          </p>
          <UsageHistory observations={candidate.observations} position={player?.position} />
          <PlayerMarket
            {season}
            week={report.week}
            nflTeam={player?.nfl_team ?? ''}
            position={player?.position}
          />
          <a
            href={`/moves/waivers?team=${encodeURIComponent(team)}&position=${player?.position ?? ''}&week=${report.week}`}
            >Compare {player?.position} options →</a
          >
        </article>
      {:else}<p class="panel-body muted">
          No measured starting, bye, or backup upgrade with available forecasts. Explore individual
          positions for more context.
        </p>{/each}
    </div>
    <p class="panel-body muted lift-note">
      Fixed add/drop packages through Week {report.through_week}. Backup lift is a single-starter
      absence scenario, not an expected injury benefit. Claim deadlines and locks require ESPN.
    </p>
  {/if}
</section>

<style>
  .lift-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 270px), 1fr));
  }
  article {
    padding: 18px;
    min-width: 0;
    border-top: 1px solid var(--border);
  }
  article p,
  article a {
    font-size: 12px;
  }
  .lift-numbers {
    display: flex;
    flex-wrap: wrap;
    gap: 12px;
    align-items: baseline;
    margin-top: 14px;
  }
  .lift-numbers strong {
    color: var(--lime);
    font-size: 21px;
  }
  .lift-numbers small {
    font-size: 11px;
    font-weight: normal;
    color: var(--muted);
  }
  .lift-note {
    font-size: 11px;
    margin: 0;
  }
  .panel-head {
    flex-wrap: wrap;
    gap: 10px;
  }
</style>
