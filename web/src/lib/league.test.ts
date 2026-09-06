import { describe, expect, test } from 'bun:test';
import { get } from 'svelte/store';
import { LeagueClient, nextPick, optimistic } from './league';
import { matches } from './search';
import type { CommandRequest, LeagueState } from './types';
export function fixture(): LeagueState {
  return {
    revision: 0,
    config: {
      name: 'Test league',
      season: 2026,
      teams: [
        { id: 'a', name: 'Alpha' },
        { id: 'b', name: 'Bravo' },
      ],
      my_team: 'a',
      starters: [{ id: 'qb', positions: ['QB'] }],
      bench_slots: 2,
      scoring: { receptions: 1 },
      strategies: ['projected'],
      draft_order: ['a', 'b'],
      snake: true,
      roster_locked: true,
      draft_locked: true,
      position_limits: {},
      rival_team: null,
    },
    players: {
      p1: {
        id: 'p1',
        name: 'Josh Allen',
        nfl_team: 'BUF',
        number: 17,
        position: 'QB',
        bye_week: 7,
        status: 'active',
      },
      p2: {
        id: 'p2',
        name: 'Drake Maye',
        nfl_team: 'NE',
        number: 10,
        position: 'QB',
        bye_week: 14,
        status: 'active',
      },
    },
    evidence: [],
    rosters: [],
    draft: [],
  };
}
function storage() {
  const values = new Map<string, string>();
  return {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => {
      values.set(key, value);
    },
  };
}
function command(player = 'p1', pick = 1, team = 'a'): CommandRequest {
  return {
    id: crypto.randomUUID(),
    expected_revision: null,
    effective_at: 1,
    source: 'draft',
    reason: null,
    action: { action: 'draft', player, team, pick },
  };
}
function harness() {
  let state = fixture();
  const seen = new Set<string>();
  let fail = false;
  let conflict = false;
  let lostAck = false;
  const sent: CommandRequest[] = [];
  const request = async (input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input);
    if (path === '/api/snapshot') return Response.json(state);
    if (path === '/api/events' || path === '/api/strategies' || path === '/api/issues')
      return Response.json([]);
    if (fail) throw new Error('Offline');
    const cmd = JSON.parse(String(init?.body)) as CommandRequest;
    sent.push(cmd);
    if (conflict)
      return Response.json(
        { error: { code: 'revision_conflict', message: 'Changed elsewhere' } },
        { status: 409 },
      );
    if (!seen.has(cmd.id)) {
      state = optimistic(state, cmd);
      state.revision++;
      seen.add(cmd.id);
    }
    if (lostAck) {
      lostAck = false;
      throw new Error('Response lost');
    }
    return Response.json(state);
  };
  return {
    request: request as typeof fetch,
    sent,
    get state() {
      return state;
    },
    set fail(v: boolean) {
      fail = v;
    },
    set conflict(v: boolean) {
      conflict = v;
    },
    set lostAck(v: boolean) {
      lostAck = v;
    },
  };
}
async function settled(client: LeagueClient) {
  for (let n = 0; n < 100 && get(client).busy; n++) await new Promise((r) => setTimeout(r, 1));
}
describe('persistent command queue', () => {
  test('rapid picks render immediately then persist serially with fresh revisions', async () => {
    const h = harness(),
      client = new LeagueClient(h.request);
    await client.start(storage());
    client.enqueue(command().action, 'draft');
    client.enqueue(command('p2', 2, 'b').action, 'draft');
    expect(get(client).state?.draft.length).toBe(2);
    await settled(client);
    expect(h.sent.map((c) => c.expected_revision)).toEqual([0, 1]);
    expect(get(client).pending).toHaveLength(0);
    expect(h.state.draft).toHaveLength(2);
  });
  test('network failure survives reload and retries original id without dropping picks', async () => {
    const h = harness(),
      persist = storage(),
      client = new LeagueClient(h.request);
    await client.start(persist);
    h.fail = true;
    client.enqueue(command().action);
    await settled(client);
    const id = get(client).pending[0].id;
    expect(get(client).state?.draft).toHaveLength(1);
    const recovered = new LeagueClient(h.request);
    await recovered.start(persist);
    expect(get(recovered).pending[0].id).toBe(id);
    h.fail = false;
    await recovered.retry();
    expect(h.state.draft).toHaveLength(1);
    expect(get(recovered).pending).toHaveLength(0);
  });
  test('lost acknowledgement reuses id and does not duplicate confirmed action', async () => {
    const h = harness(),
      client = new LeagueClient(h.request);
    await client.start(storage());
    h.lostAck = true;
    client.enqueue(command().action);
    await settled(client);
    expect(h.state.revision).toBe(1);
    await client.retry();
    expect(h.sent[0].id).toBe(h.sent[1].id);
    expect(h.state.revision).toBe(1);
    expect(h.state.draft).toHaveLength(1);
  });
  test('revision conflicts retain queue and stop automatic retries until reviewed', async () => {
    const h = harness(),
      client = new LeagueClient(h.request);
    await client.start(storage());
    h.conflict = true;
    client.enqueue(command().action);
    await settled(client);
    expect(get(client).blocked).toBe(true);
    expect(get(client).error).toBe('Changed elsewhere');
    expect(get(client).pending).toHaveLength(1);
    const count = h.sent.length;
    await client.flush();
    expect(h.sent).toHaveLength(count);
    h.conflict = false;
    await client.retry();
    expect(get(client).pending).toHaveLength(0);
  });
  test('storage failure rejects the new action instead of claiming it is saved', async () => {
    const h = harness(),
      client = new LeagueClient(h.request);
    let full = false;
    await client.start({
      getItem: () => null,
      setItem: () => {
        if (full) throw new Error('Quota');
      },
    });
    full = true;
    client.enqueue(command().action);
    expect(get(client).pending).toHaveLength(0);
    expect(get(client).state?.draft).toHaveLength(0);
    expect(get(client).error).toContain('not queued');
  });
});
test('missing earlier pick correction preserves later slots and snake order', () => {
  let s = fixture();
  s = optimistic(s, command('p2', 3, 'b'));
  const correction = {
    ...command(),
    action: { action: 'correct_pick' as const, pick: 1, team: 'a', player: 'p1' },
  };
  s = optimistic(s, correction);
  expect(s.draft.map((p) => p.pick).sort()).toEqual([1, 3]);
  expect(nextPick(s)).toEqual({ pick: 4, round: 2, position: 2, team: 'a' });
});
test('atomic waiver presentation removes drop and adds replacement together', () => {
  let s = optimistic(fixture(), command());
  s = optimistic(s, {
    ...command(),
    action: {
      action: 'batch',
      actions: [
        { action: 'drop', team: 'a', player: 'p1' },
        { action: 'add', team: 'a', player: 'p2', slot: null, source: 'waiver' },
      ],
    },
  });
  expect(s.rosters.map((r) => r.player_id)).toEqual(['p2']);
});
test('search composes fuzzy name with position, team and shorthand', () => {
  const p = fixture().players.p1;
  expect(matches(p, 'jsh qb')).toBe(true);
  expect(matches(p, 'allen buf')).toBe(true);
  expect(matches(p, 'josh bills')).toBe(true);
  expect(matches(p, 'BUF17')).toBe(true);
  expect(matches(p, 'allen wr')).toBe(false);
});
test('draft history correction and removal preserve later acquisition and drop', () => {
  let s = optimistic(fixture(), command());
  s = optimistic(s, {
    ...command(),
    action: { action: 'trade', transfers: [{ player: 'p1', from: 'a', to: 'b' }] },
  });
  s = optimistic(s, {
    ...command(),
    action: { action: 'correct_pick', pick: 2, team: 'a', player: 'p1' },
  });
  expect(s.rosters[0].team_id).toBe('b');
  expect(s.rosters[0].draft_pick).toBeNull();
  s = optimistic(s, { ...command(), action: { action: 'remove_pick', pick: 2 } });
  expect(s.rosters[0].team_id).toBe('b');
  let dropped = optimistic(fixture(), command());
  dropped = optimistic(dropped, {
    ...command(),
    action: { action: 'drop', team: 'a', player: 'p1' },
  });
  dropped = optimistic(dropped, {
    ...command(),
    action: { action: 'correct_pick', pick: 2, team: 'b', player: 'p1' },
  });
  expect(dropped.rosters).toHaveLength(0);
});
