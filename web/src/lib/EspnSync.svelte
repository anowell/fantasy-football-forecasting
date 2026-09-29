<script lang="ts">
  import { league, message } from './league';
  type Status = {
    status: string;
    message?: string;
    checked_at?: number;
    last_success?: number | null;
    changes?: number;
    warnings?: string[];
    scoring_period_id?: number;
  };
  let result = $state<Status | null>(null);
  let busy = $state(false);
  let error = $state('');
  $effect(() => {
    let active = true;
    league
      .get<Status>('/api/sync/espn')
      .then((value) => {
        if (active) result = value;
      })
      .catch(() => {
        if (active) error = 'Roster sync status unavailable.';
      });
    return () => {
      active = false;
    };
  });
  async function refresh() {
    busy = true;
    error = '';
    try {
      result = await league.post<Status>('/api/sync/espn', {});
      if (result.status === 'synced' || result.status === 'unchanged') await league.sync();
    } catch (e) {
      error = message(e);
    } finally {
      busy = false;
    }
  }
</script>

<section class="panel panel-body sync-status" aria-label="ESPN roster sync">
  <div>
    <strong
      >{result?.last_success
        ? `ESPN${result.scoring_period_id ? ` Week ${result.scoring_period_id}` : ''} roster/lineup observation`
        : 'Roster ownership unverified'}</strong
    >
    <p class="muted">
      {result?.last_success
        ? `Last synced ${new Date(result.last_success * 1000).toLocaleString()}.`
        : 'Local rosters may differ from ESPN. Treat waiver availability and trade ownership as provisional.'}
    </p>
    {#if result?.message}<p class="amber">{result.message}</p>{/if}
    {#if result?.last_success && result.scoring_period_id}<p class="muted">
        Synced ESPN Week {result.scoring_period_id} lineup; projections use the selected planning week.
      </p>{/if}
    {#if result?.warnings?.length}
      {#each result.warnings as warning}<p class="amber">{warning}</p>{/each}
    {/if}
    {#if error}<p class="amber" role="alert">{error}</p>{/if}
    {#if result?.status === 'synced'}<p role="status">
        Applied {result.changes} roster changes locally.
      </p>{:else if result?.status === 'unchanged'}<p role="status">
        Rosters match the latest ESPN snapshot.
      </p>{/if}
  </div>
  <button disabled={busy || $league.pending.length > 0} onclick={refresh}
    >{busy ? 'Syncing…' : 'Refresh ESPN rosters'}</button
  >
</section>

<style>
  .sync-status {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    margin-bottom: 20px;
  }
  p {
    margin: 5px 0 0;
  }
  button {
    flex-shrink: 0;
  }
  @media (max-width: 640px) {
    .sync-status {
      align-items: stretch;
      flex-direction: column;
    }
  }
</style>
