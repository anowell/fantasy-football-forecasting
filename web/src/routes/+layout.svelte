<script lang="ts">
  import { onMount } from 'svelte';
  import { page } from '$app/state';
  import { league } from '$lib/league';
  import '../app.css';
  let { children } = $props();
  const links = [
    ['/draft', 'Draft room'],
    ['/teams', 'Team analysis'],
    ['/rosters', 'Rosters'],
    ['/moves/waivers', 'Waivers'],
    ['/moves/trades', 'Trades'],
    ['/settings', 'Settings'],
  ];
  onMount(() => {
    void league.start(localStorage);
    const retry = () => {
      if ($league.pending.length) void league.flush();
      else void league.sync();
    };
    window.addEventListener('online', retry);
    const timer = setInterval(retry, 5000);
    return () => {
      clearInterval(timer);
      window.removeEventListener('online', retry);
    };
  });
</script>

<svelte:head
  ><title>Tempo · Fantasy Football Foresights</title><meta
    name="description"
    content="Your live fantasy football decision board. Draft, compare and manage every roster with evidence."
  /></svelte:head
>
<header class="app-header">
  <a class="brand" href="/draft" aria-label="Tempo home"
    ><span class="brand-mark">F</span><span>TEMPO<small>FANTASY FOOTBALL FORESIGHTS</small></span
    ></a
  >
  <nav class="nav" aria-label="Main navigation">
    {#each links as [href, label]}<a {href} class:active={page.url.pathname.startsWith(href)}
        >{label}</a
      >{/each}
  </nav>
  <div class="league-name">
    {$league.state?.config.name ?? 'Your decision board'}
    <div class="muted" style="margin-top:6px">
      <span class="status-dot"></span>{$league.pending.length
        ? `${$league.pending.length} pending`
        : 'All changes saved'}
    </div>
  </div>
</header>
{#if $league.error}<div class="notice" role="status">
    <span
      >{$league.error}
      {#if $league.pending.length}<small>Pending changes are retained.</small>{/if}</span
    ><button onclick={() => league.retry()} disabled={$league.busy}>Retry</button>
  </div>{/if}
{#if $league.pending.length}<details class="details">
    <summary
      >{$league.pending.length} pending change{$league.pending.length === 1 ? '' : 's'}
      {$league.busy ? '· Saving…' : ''}</summary
    >{#each $league.pending as command}<div class="toolbar" style="margin-top:10px">
        <span
          >{command.action.action} · {new Date(
            command.effective_at * 1000,
          ).toLocaleTimeString()}</span
        ><button disabled={$league.busy} onclick={() => league.discard(command.id)}
          >Discard this pending change</button
        >
      </div>{/each}
  </details>{/if}
{#if $league.issues.length}<details class="details amber">
    <summary
      >{$league.issues.length} league issue{$league.issues.length === 1 ? '' : 's'} to review</summary
    >
    <ul>
      {#each $league.issues as issue}<li>{issue}</li>{/each}
    </ul>
  </details>{/if}
<main class="page">
  {#if $league.state}{@render children()}{:else}<section class="panel empty">
      <h1>Your league, in focus.</h1>
      <p>
        {$league.ready
          ? 'Connect the league server to load your board. Saved changes will stay in this browser.'
          : 'Preparing your decision board…'}
      </p>
      <button onclick={() => league.refresh()}>Reconnect</button>
    </section>{/if}
</main>
