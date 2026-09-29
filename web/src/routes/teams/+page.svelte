<script lang="ts">
  import WaiverLift from '$lib/WaiverLift.svelte';
  import Replay from '$lib/Replay.svelte';
  import { league } from '$lib/league';
  import { number, queryString } from '$lib/search';
  import type { TeamAnalysis, OpponentProfile, PlayerAnalysis } from '$lib/analysis';
  import PlayerName from '$lib/PlayerName.svelte';
  import Evidence from '$lib/Evidence.svelte';
  import MarketContext from '$lib/MarketContext.svelte';
  import InSeasonDecisions from '$lib/InSeasonDecisions.svelte';
  import EspnSync from '$lib/EspnSync.svelte';
  let window = $state('auto');
  let automaticWeek = $state<string | null>(null);
  const week = $derived(window === 'auto' ? automaticWeek : window);
  let selected = $state('');
  let reports = $state<TeamAnalysis[]>([]);
  let error = $state('');
  let loading = $state(false);
  let profile = $state<OpponentProfile | null>(null);
  let detail = $state<PlayerAnalysis | null>(null);
  const snapshot = $derived($league.state!);
  const team = $derived(selected || snapshot.config.my_team || snapshot.config.teams[0]?.id || '');
  const report = $derived(reports.find((r) => r.team_id === team));
  const reserves = $derived(snapshot.rosters.filter((r) => r.team_id === team && r.reserve));
  $effect(() => {
    const revision = snapshot.revision;
    const season = snapshot.config.season;
    const currentWeek = week;
    const teams = snapshot.config.teams;
    if (currentWeek === null) return;
    let live = true;
    reports = [];
    detail = null;
    profile = null;
    error = '';
    loading = true;
    Promise.all(
      teams.map((t) =>
        league.get<TeamAnalysis>(`/api/analysis/team?${queryString(season, currentWeek, t.id)}`),
      ),
    )
      .then((r) => {
        if (live) {
          reports = r;
          error = '';
        }
      })
      .catch((e) => {
        if (live) error = e.message;
      })
      .finally(() => {
        if (live) loading = false;
      });
    return () => {
      live = false;
    };
  });
  async function loadProfile() {
    const requestedTeam = team;
    const requestedWeek = week;
    const requestedSeason = snapshot.config.season;
    try {
      const result = await league.get<OpponentProfile>(
        `/api/analysis/opponent?${queryString(requestedSeason, requestedWeek ?? '', requestedTeam)}`,
      );
      if (
        team === requestedTeam &&
        week === requestedWeek &&
        snapshot.config.season === requestedSeason
      )
        profile = result;
    } catch (e) {
      if (
        team === requestedTeam &&
        week === requestedWeek &&
        snapshot.config.season === requestedSeason
      )
        error = String(e);
    }
  }
</script>

<div class="page-heading">
  <div>
    <div class="eyebrow">THE WHOLE LEAGUE, ONE VIEW</div>
    <h1>Team analysis</h1>
    <p style="margin:0">Find roster strengths, gaps, and the next useful move.</p>
  </div>
  <label
    >Time window<select bind:value={window}
      ><option value="auto">Upcoming decision week</option><option value="">Season</option
      >{#each Array.from({ length: 18 }, (_, i) => i + 1) as w}<option value={String(w)}
          >Week {w}</option
        >{/each}</select
    ></label
  >
</div>
{#if error}<p class="amber">{error}</p>{/if}
<EspnSync />
<div class="toolbar section-gap" style="margin-bottom:20px">
  {#each snapshot.config.teams as t}<button
      class:active={team === t.id}
      onclick={() => {
        selected = t.id;
        profile = null;
        detail = null;
      }}>{t.name}</button
    >{/each}
</div>
{#if week}<WaiverLift {team} season={snapshot.config.season} week={Number(week)} />{/if}
{#if window !== ''}
  <InSeasonDecisions
    season={snapshot.config.season}
    week={window === 'auto' ? undefined : Number(window)}
    {team}
    onweek={(resolved) => (automaticWeek = String(resolved))}
  />
{/if}
<section class="panel">
  <div class="panel-head">
    <h2>League comparison</h2>
    <span class="muted">{loading ? 'Updating…' : 'Feasible starting lineups'}</span>
  </div>
  {#if reports.some((r) => r.season_total_starting_points != null)}<p class="panel-body muted">
      Season starting estimates use one feasible lineup; weekly substitutions are not modeled.
    </p>{/if}
  <div class="table-scroll">
    <table>
      <thead
        ><tr
          ><th>Team</th><th class="num"
            >{reports.some((r) => r.lineups.some((lineup) => !lineup.complete))
              ? 'Known starter subtotal'
              : 'Starting projection'}</th
          ><th class="num">Roster projection</th><th class="num">Actual roster points</th><th
            >Attention</th
          ></tr
        ></thead
      ><tbody
        >{#each reports.toSorted((a, b) => (b.season_total_starting_points ?? b.projected_starting_points) - (a.season_total_starting_points ?? a.projected_starting_points)) as r}<tr
            ><td
              ><button
                class="text-button"
                onclick={() => {
                  selected = r.team_id;
                  profile = null;
                  detail = null;
                }}
                >{snapshot.config.teams.find((t) => t.id === r.team_id)?.name ??
                  r.team_id}{r.team_id === snapshot.config.my_team ? ' · MY TEAM' : ''}</button
              ></td
            ><td class="num lime"
              >{number(r.season_total_starting_points ?? r.projected_starting_points)}</td
            ><td class="num">{number(r.projected_roster_points)}</td><td class="num"
              >{number(r.actual_roster_points)}</td
            ><td class="amber">{r.signals[0] ?? '—'}</td></tr
          >{:else}<tr
            ><td colspan="5" class="empty"
              >Configure teams and import projections to compare the league.</td
            ></tr
          >{/each}</tbody
      >
    </table>
  </div>
</section>
{#if report}<div class="metrics">
    <div class="metric">
      <div class="metric-label">
        {report.season_total_starting_points != null
          ? 'SEASON STARTING ESTIMATE'
          : report.lineups.some((lineup) => !lineup.complete)
            ? 'KNOWN STARTER SUBTOTAL'
            : 'FEASIBLE STARTING POINTS'}
      </div>
      <div class="metric-value">
        {number(report.season_total_starting_points ?? report.projected_starting_points)}
      </div>
      <small
        >{#if report.season_total_starting_points != null}One feasible lineup using season totals{:else}{report.lineups.filter(
            (l) => l.complete,
          ).length} / {report.lineups.length} complete lineups{/if}</small
      >
    </div>
    {#each Object.entries(report.position_points) as [position, points]}<div class="metric">
        <div class="metric-label">{position} · PROJECTED</div>
        <div class="metric-value">{number(points)}</div>
        <small>Roster contribution</small>
      </div>{/each}
  </div>
  {#if week}
    <MarketContext
      season={snapshot.config.season}
      week={Number(week)}
      rosterTeams={report.players.map((player) => player.player.nfl_team)}
    />
  {/if}
  <section class="panel">
    <div class="panel-head">
      <h2>{snapshot.config.teams.find((t) => t.id === team)?.name}</h2>
      <a href="/rosters">Manage roster →</a>
    </div>
    <div class="table-scroll">
      <table>
        <thead
          ><tr
            ><th>Player</th><th>Position / saved role</th><th class="num">Projection</th><th
              class="num">Actual</th
            ><th class="num">Recent / game</th><th>Signals</th></tr
          ></thead
        ><tbody
          >{#each report.players as p}<tr
              ><td
                ><button class="text-button" style="text-align:left" onclick={() => (detail = p)}
                  ><PlayerName player={p.player} /></button
                ></td
              ><td
                >{p.player.position}
                <div class="muted">
                  {snapshot.rosters.find((r) => r.player_id === p.player.id)?.reserve
                    ? 'IR'
                    : snapshot.rosters.find((r) => r.player_id === p.player.id)?.slot
                      ? `Saved starter · ${snapshot.rosters.find((r) => r.player_id === p.player.id)?.slot?.toUpperCase()}`
                      : 'Saved bench'}
                </div></td
              ><td class="num">{number(p.projected_points)}</td><td class="num"
                >{number(p.actual_points)}</td
              ><td class="num">{number(p.recent_points)}</td><td>{p.signals.join(' · ') || '—'}</td
              ></tr
            >{:else}<tr><td colspan="6" class="empty">This roster is empty.</td></tr>{/each}</tbody
        >
      </table>
    </div>
    {#if reserves.length}<details class="panel-body">
        <summary>Injured reserve · {reserves.length} / {snapshot.config.reserve_slots}</summary>
        <p class="muted">Owned players outside the active lineup and bench.</p>
        {#each reserves as entry}<div class="roster-row">
            <PlayerName player={snapshot.players[entry.player_id]} /><span>IR</span>
          </div>{/each}
      </details>{/if}
    <div class="panel-body"><Evidence meta={report.meta} revision={snapshot.revision} /></div>
  </section>
  {#if detail}<section class="panel section-gap">
      <div class="panel-head">
        <h2>{detail.player.name} · evidence</h2>
        <button onclick={() => (detail = null)}>Close</button>
      </div>
      <div class="panel-body">
        <p>
          Acquired via {detail.source ?? 'unknown source'}{detail.acquired_at
            ? ` on ${new Date(detail.acquired_at * 1000).toLocaleDateString()}`
            : ''}. {detail.draft_pick ? `Draft pick #${detail.draft_pick}.` : ''}
        </p>
        <table>
          <thead
            ><tr
              ><th>Week</th><th>Projected</th><th>Actual</th><th>Difference</th><th>Opportunity</th
              ></tr
            ></thead
          ><tbody
            >{#each detail.weeks as w}<tr
                ><td>{w.week}</td><td>{number(w.projected)}</td><td>{number(w.actual)}</td><td
                  >{number(w.actual_minus_projected)}</td
                ><td>{number(w.opportunity)}</td></tr
              >{/each}</tbody
          >
        </table>
      </div>
    </section>{/if}
  <div class="grid section-gap">
    <section class="panel">
      <div class="panel-head"><h2>Lineup coverage</h2></div>
      <div class="panel-body">
        {#each report.lineups as lineup}<details style="margin-bottom:14px">
            <summary
              >Week {lineup.week} · {number(lineup.projected_points)} pts · {lineup.complete
                ? 'Complete'
                : 'Missing slots'}</summary
            >{#each lineup.starters as slot}<p style="margin:8px 0">
                {slot.slot.toUpperCase()} · {slot.player_id
                  ? snapshot.players[slot.player_id]?.name
                  : 'Unfilled'} · {number(slot.projected_points)}
              </p>{/each}
          </details>{/each}{#each report.signals as signal}<p class="amber">{signal}</p>{/each}
      </div>
    </section>
    <section class="panel">
      <div class="panel-head">
        <h2>Decision patterns</h2>
        <button onclick={loadProfile}>Assess tendencies</button>
      </div>
      <div class="panel-body">
        {#if profile}<p>{profile.explanation}</p>
          <p>
            {profile.observations} observed decisions · {profile.excluded_observations} excluded
          </p>
          <table>
            <thead><tr><th>Action / strategy</th><th>Comparable</th><th>Top choice</th></tr></thead
            ><tbody
              >{#each profile.alignments as a}<tr
                  ><td>{a.action} · {a.strategy}</td><td>{a.comparable_decisions}</td><td
                    >{a.top_choice_count}</td
                  ></tr
                >{/each}</tbody
            >
          </table>{:else}<p>
            Compare historical decisions with available strategies using evidence known at the time.
            Sparse samples remain uncertain.
          </p>{/if}
      </div>
    </section>
  </div>{/if}

<Replay {snapshot} {team} />
