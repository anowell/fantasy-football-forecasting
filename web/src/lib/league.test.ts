import { describe, expect, test } from 'bun:test';
import { get } from 'svelte/store';
import {
  LeagueClient,
  draftTurn,
  draftRoundSlots,
  draftRoundCount,
  nextPick,
  optimistic,
} from './league';
import { matches } from './search';
import type { Action, CommandRequest, LeagueState } from './types';

test('IR placement clears lineup slots, activation returns to bench, and trade preserves IR', () => {
  let state = fixture();
  state.rosters = [
    {
      player_id: 'p1',
      team_id: 'a',
      slot: 'qb',
      reserve: false,
      acquired_at: 1,
      source: 'test',
      draft_pick: null,
    },
  ];
  const apply = (action: Action) => {
    state = optimistic(state, {
      id: 'reserve-test',
      expected_revision: null,
      effective_at: 2,
      source: 'test',
      reason: null,
      action,
    });
  };
  apply({ action: 'set_reserve', team: 'a', player: 'p1', reserve: true });
  expect(state.rosters[0]).toMatchObject({ reserve: true, slot: null });
  apply({ action: 'trade', transfers: [{ player: 'p1', from: 'a', to: 'b' }] });
  expect(state.rosters[0]).toMatchObject({ reserve: true, slot: null, team_id: 'b' });
  apply({ action: 'set_reserve', team: 'b', player: 'p1', reserve: false });
  expect(state.rosters[0]).toMatchObject({ reserve: false, slot: null });
});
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
      reserve_slots: 0,
      scoring: { receptions: 1 },
      strategies: ['projected'],
      projection_columns: null,
      vor_baseline: 'last_starter',
      vor_depth_overrides: {},
      vona_model: 'roster_marginal',
      espn_rank_format: 'ppr',
      upside_optimism: 0.5,
      show_upside: true,
      value_projection: 'average',
      analysis_columns: null,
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
    rankings: [],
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
test('correcting a draft pick preserves current IR placement', () => {
  let state = optimistic(fixture(), command());
  state = optimistic(state, {
    ...command(),
    action: { action: 'set_reserve', team: 'a', player: 'p1', reserve: true },
  });
  state = optimistic(state, {
    ...command(),
    action: { action: 'correct_pick', pick: 2, team: 'b', player: 'p1' },
  });
  expect(state.rosters).toHaveLength(1);
  expect(state.rosters[0]).toMatchObject({
    player_id: 'p1',
    team_id: 'b',
    reserve: true,
    slot: null,
    draft_pick: 2,
  });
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

function draftHistory(snake = true) {
  let state = fixture();
  state.config.teams = ['a', 'b', 'c', 'd'].map((id) => ({ id, name: id }));
  state.config.draft_order = ['a', 'b', 'c', 'd'];
  state.config.bench_slots = 4;
  state.config.draft_locked = false;
  state.config.snake = snake;
  for (let pick = 1; pick <= 9; pick++) {
    const id = `p${pick}`;
    state.players[id] = { ...state.players.p1, id, name: `Player ${pick}` };
    state = optimistic(state, command(id, pick, draftTurn(state, pick).team));
  }
  for (const entry of state.rosters) entry.slot = 'qb';
  return state;
}

function repair(state: LeagueState, action: Action) {
  return optimistic(state, { ...command(), source: 'draft-repair', action });
}

describe('draft history repair presentation', () => {
  test('round navigation includes holes, configured empty rounds and overflow in snake order', () => {
    let state = draftHistory();
    state = repair(state, { action: 'remove_pick', pick: 6 });
    expect(
      draftRoundSlots(state, 2).map((slot) => [slot.pick, slot.team, slot.selection?.player_id]),
    ).toEqual([
      [5, 'd', 'p5'],
      [6, 'c', undefined],
      [7, 'b', 'p7'],
      [8, 'a', 'p8'],
    ]);
    expect(draftRoundCount(state)).toBe(5);
    state = repair(state, { action: 'move_pick', from: 9, to: 23 });
    expect(draftRoundCount(state)).toBe(6);
    expect(draftTurn(state, 23).team).toBe('b');
  });
  test('inserting and deleting a slot moves picks across rounds and restores history without inventing lineup choices', () => {
    const before = draftHistory();
    const inserted = repair(before, { action: 'insert_draft_slot', pick: 4 });
    expect(before.draft.find((pick) => pick.pick === 4)?.player_id).toBe('p4');
    expect(inserted.draft.find((pick) => pick.pick === 4)).toBeUndefined();
    expect(inserted.draft.find((pick) => pick.player_id === 'p4')).toEqual({
      pick: 5,
      team_id: 'd',
      player_id: 'p4',
    });
    expect(inserted.rosters.find((entry) => entry.player_id === 'p4')?.slot).toBe('qb');
    expect(inserted.draft.find((pick) => pick.player_id === 'p5')).toEqual({
      pick: 6,
      team_id: 'c',
      player_id: 'p5',
    });
    expect(inserted.rosters.find((entry) => entry.player_id === 'p5')).toMatchObject({
      team_id: 'c',
      slot: null,
      draft_pick: 6,
      reserve: false,
      acquired_at: 1,
    });
    const restored = repair(inserted, { action: 'remove_draft_slot', pick: 4 });
    expect(restored.draft).toEqual(before.draft);
    expect(restored.rosters.map(({ slot, ...entry }) => entry)).toEqual(
      before.rosters.map(({ slot, ...entry }) => entry),
    );
    expect(restored.rosters.find((entry) => entry.player_id === 'p5')?.slot).toBeNull();
  });
  test('removing a player leaves a hole while deleting an occupied slot shifts later picks', () => {
    const before = draftHistory(false);
    const emptied = repair(before, { action: 'remove_pick', pick: 4 });
    expect(emptied.draft.find((pick) => pick.player_id === 'p5')?.pick).toBe(5);
    const deleted = repair(before, { action: 'remove_draft_slot', pick: 4 });
    expect(deleted.draft.find((pick) => pick.player_id === 'p5')).toEqual({
      pick: 4,
      player_id: 'p5',
      team_id: 'd',
    });
    expect(deleted.rosters.some((entry) => entry.player_id === 'p4')).toBe(false);
    expect(deleted.rosters.find((entry) => entry.player_id === 'p5')).toMatchObject({
      team_id: 'd',
      draft_pick: 4,
      reserve: false,
      slot: null,
    });
  });
  test('moving swaps an occupied destination and preserves later trade, waiver and drop history', () => {
    let before = draftHistory();
    before = repair(before, { action: 'trade', transfers: [{ player: 'p1', from: 'a', to: 'b' }] });
    before = repair(before, { action: 'drop', team: 'b', player: 'p2' });
    before = repair(before, {
      action: 'add',
      team: 'd',
      player: 'p2',
      slot: 'qb',
      source: 'waiver',
    });
    before = repair(before, { action: 'drop', team: 'c', player: 'p3' });
    const later = before.rosters.filter((entry) => ['p1', 'p2'].includes(entry.player_id));
    let state = repair(before, { action: 'move_pick', from: 1, to: 6 });
    expect(state.draft.find((pick) => pick.player_id === 'p1')).toEqual({
      pick: 6,
      team_id: 'c',
      player_id: 'p1',
    });
    expect(state.draft.find((pick) => pick.player_id === 'p6')).toEqual({
      pick: 1,
      team_id: 'a',
      player_id: 'p6',
    });
    state = repair(state, { action: 'insert_draft_slot', pick: 2 });
    state = repair(state, { action: 'remove_draft_slot', pick: 3 });
    expect(state.rosters.filter((entry) => ['p1', 'p2'].includes(entry.player_id))).toEqual(later);
    expect(state.rosters.some((entry) => entry.player_id === 'p3')).toBe(false);
    expect(state.rosters.find((entry) => entry.player_id === 'p6')).toMatchObject({
      team_id: 'a',
      draft_pick: 1,
      reserve: false,
      slot: null,
    });
  });
  test('moving into an empty slot leaves the source empty and unchanged-slot moves preserve corrected ownership', () => {
    let state = draftHistory();
    state = repair(state, { action: 'move_pick', from: 2, to: 12 });
    expect(state.draft.some((pick) => pick.pick === 2)).toBe(false);
    expect(state.draft.find((pick) => pick.pick === 12)).toEqual({
      pick: 12,
      player_id: 'p2',
      team_id: 'd',
    });
    state = repair(state, { action: 'correct_pick', pick: 12, player: 'p2', team: 'a' });
    expect(repair(state, { action: 'move_pick', from: 12, to: 12 })).toEqual(state);
  });
  test('offline queued structural edits compose immediately and survive reload', async () => {
    const h = harness(),
      persist = storage(),
      client = new LeagueClient(h.request);
    await client.start(persist);
    client.enqueue(command().action);
    client.enqueue(command('p2', 2, 'b').action);
    await settled(client);
    h.fail = true;
    client.enqueue({ action: 'insert_draft_slot', pick: 1 });
    client.enqueue({ action: 'move_pick', from: 3, to: 1 });
    await settled(client);
    expect(get(client).state?.draft.map((pick) => [pick.pick, pick.player_id])).toEqual([
      [1, 'p2'],
      [2, 'p1'],
    ]);
    const recovered = new LeagueClient(h.request);
    await recovered.start(persist);
    expect(get(recovered).pending.map((entry) => entry.id)).toEqual(
      get(client).pending.map((entry) => entry.id),
    );
    expect(get(recovered).state?.draft).toEqual(get(client).state?.draft);
    h.fail = false;
    await recovered.retry();
    expect(h.state.draft.map((pick) => [pick.pick, pick.player_id])).toEqual([
      [1, 'p2'],
      [2, 'p1'],
    ]);
    expect(get(recovered).pending).toHaveLength(0);
  });
});
