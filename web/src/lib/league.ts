import { writable } from 'svelte/store';
import type {
  Action,
  CommandRequest,
  DraftPick,
  LeagueState,
  LeagueEvent,
  Strategy,
} from './types';

export function draftTurn(state: LeagueState, pick: number) {
  const order = state.config.draft_order.length
    ? state.config.draft_order
    : state.config.teams.map((t) => t.id);
  const round = Math.floor((pick - 1) / Math.max(1, order.length)) + 1;
  const offset = (pick - 1) % Math.max(1, order.length);
  const team = order[state.config.snake && round % 2 === 0 ? order.length - 1 - offset : offset];
  return { pick, round, position: offset + 1, team };
}

export function nextPick(state: LeagueState) {
  const turn = draftTurn(state, Math.max(0, ...state.draft.map((p) => p.pick)) + 1);
  const complete =
    state.config.draft_locked &&
    turn.pick >
      state.config.teams.length * (state.config.starters.length + state.config.bench_slots);
  return { ...turn, team: complete ? undefined : turn.team };
}

export function draftRoundSlots(state: LeagueState, round: number) {
  const teams = state.config.draft_order.length || state.config.teams.length;
  const assignments = new Map(state.draft.map((pick) => [pick.pick, pick]));
  return Array.from({ length: teams }, (_, index) => {
    const turn = draftTurn(state, (round - 1) * teams + index + 1);
    return { ...turn, selection: assignments.get(turn.pick) };
  }).filter((slot) => slot.pick <= 10000);
}

export function draftRoundCount(state: LeagueState) {
  const teams = Math.max(1, state.config.draft_order.length || state.config.teams.length);
  return Math.max(
    1,
    state.config.starters.length + state.config.bench_slots,
    Math.ceil(Math.max(0, ...state.draft.map((pick) => pick.pick)) / teams),
  );
}

function updateDraftLinks(state: LeagueState, before: DraftPick[]) {
  const oldByPlayer = new Map(before.map((pick) => [pick.player_id, pick]));
  const newByPlayer = new Map(state.draft.map((pick) => [pick.player_id, pick]));
  state.rosters = state.rosters.flatMap((entry) => {
    const old = oldByPlayer.get(entry.player_id);
    if (!old || entry.draft_pick !== old.pick) return [entry];
    const updated = newByPlayer.get(entry.player_id);
    if (!updated) return [];
    return [
      {
        ...entry,
        draft_pick: updated.pick,
        team_id: updated.team_id,
        slot: entry.team_id === updated.team_id ? entry.slot : null,
      },
    ];
  });
  state.draft.sort((left, right) => left.pick - right.pick);
}

// Immediate presentation of commands; Rust remains authoritative for validation.
export function optimistic(state: LeagueState, command: CommandRequest): LeagueState {
  const a = command.action;
  if (a.action === 'batch')
    return a.actions.reduce(
      (current, action) => optimistic(current, { ...command, action }),
      state,
    );
  const s = structuredClone(state);
  const remove = (player: string) => {
    s.rosters = s.rosters.filter((r) => r.player_id !== player);
  };
  if (a.action === 'configure') s.config = structuredClone(a.config);
  if (a.action === 'import') {
    for (const p of a.players) s.players[p.id] = p;
    s.evidence.push(...a.evidence);
  }
  if (a.action === 'import_rankings') (s.rankings ??= []).push(...a.rankings);
  if (a.action === 'create_team') s.config.teams.push({ id: a.id, name: a.name });
  if (a.action === 'remove_team') {
    s.config.teams = s.config.teams.filter((t) => t.id !== a.team);
    s.config.draft_order = s.config.draft_order.filter((t) => t !== a.team);
  }
  if (a.action === 'drop')
    s.rosters = s.rosters.filter((r) => !(r.player_id === a.player && r.team_id === a.team));
  if (a.action === 'set_slot') {
    const r = s.rosters.find((r) => r.player_id === a.player && r.team_id === a.team);
    if (r) r.slot = a.slot;
  }
  if (a.action === 'set_reserve') {
    const r = s.rosters.find((r) => r.player_id === a.player && r.team_id === a.team);
    if (r) {
      r.reserve = a.reserve;
      r.slot = null;
    }
  }
  if (a.action === 'add') {
    remove(a.player);
    s.rosters.push({
      player_id: a.player,
      team_id: a.team,
      slot: a.slot,
      acquired_at: command.effective_at,
      source: a.source,
      draft_pick: null,
      reserve: false,
    });
  }
  if (a.action === 'trade')
    for (const t of a.transfers) {
      const r = s.rosters.find((r) => r.player_id === t.player && r.team_id === t.from);
      if (r) {
        r.team_id = t.to;
        r.slot = null;
        r.source = 'trade';
        r.draft_pick = null;
        r.acquired_at = command.effective_at;
      }
    }
  if (a.action === 'remove_pick') {
    s.rosters = s.rosters.filter((r) => r.draft_pick !== a.pick);
    s.draft = s.draft.filter((p) => p.pick !== a.pick);
  }
  if (
    a.action === 'insert_draft_slot' ||
    a.action === 'remove_draft_slot' ||
    a.action === 'move_pick'
  ) {
    const before = s.draft;
    const shift = (entry: DraftPick, pick: number) => ({
      ...entry,
      pick,
      team_id: draftTurn(s, pick).team ?? entry.team_id,
    });
    if (a.action === 'insert_draft_slot') {
      s.draft = before.map((entry) =>
        entry.pick >= a.pick ? shift(entry, entry.pick + 1) : entry,
      );
    } else if (a.action === 'remove_draft_slot') {
      s.draft = before
        .filter((entry) => entry.pick !== a.pick)
        .map((entry) => (entry.pick > a.pick ? shift(entry, entry.pick - 1) : entry));
    } else if (a.from !== a.to && before.some((entry) => entry.pick === a.from)) {
      s.draft = before.map((entry) =>
        entry.pick === a.from
          ? shift(entry, a.to)
          : entry.pick === a.to
            ? shift(entry, a.from)
            : entry,
      );
    }
    updateDraftLinks(s, before);
  }
  if (a.action === 'correct_pick') {
    const previous = s.draft.some((p) => p.player_id === a.player),
      current = s.rosters.find((r) => r.player_id === a.player);
    const preserve = (current && current.draft_pick === null) || (!current && previous);
    const old = s.draft.find((p) => p.pick === a.pick);
    if (old)
      s.rosters = s.rosters.filter(
        (r) => !(r.player_id === old.player_id && r.draft_pick === a.pick),
      );
    s.draft = s.draft.filter((p) => p.pick !== a.pick && p.player_id !== a.player);
    s.draft.push({ pick: a.pick, player_id: a.player, team_id: a.team });
    if (!preserve) {
      remove(a.player);
      s.rosters.push({
        player_id: a.player,
        team_id: a.team,
        slot: null,
        acquired_at: current?.acquired_at ?? command.effective_at,
        source: 'draft',
        draft_pick: a.pick,
        reserve: current?.reserve ?? false,
      });
    }
  }
  if (a.action === 'draft') {
    const pick = a.pick ?? nextPick(s).pick;
    if (s.draft.some((p) => p.pick === pick && p.player_id === a.player && p.team_id === a.team))
      return s;
    s.draft.push({ pick, player_id: a.player, team_id: a.team });
    s.rosters.push({
      player_id: a.player,
      team_id: a.team,
      slot: null,
      acquired_at: command.effective_at,
      source: 'draft',
      draft_pick: pick,
      reserve: false,
    });
  }

  return s;
}

export interface ClientState {
  state: LeagueState | null;
  confirmed: LeagueState | null;
  pending: CommandRequest[];
  events: LeagueEvent[];
  issues: string[];
  strategies: Strategy[];
  busy: boolean;
  error: string;
  blocked: boolean;
  ready: boolean;
}
export interface Persistence {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}
export class LeagueClient {
  private value: ClientState = {
    state: null,
    confirmed: null,
    pending: [],
    events: [],
    issues: [],
    strategies: [],
    busy: false,
    error: '',
    blocked: false,
    ready: false,
  };
  private store = writable(this.value);
  subscribe = this.store.subscribe;
  private storage?: Persistence;
  private flushing = false;
  constructor(private request: typeof fetch = fetch) {}
  private publish() {
    this.value.state = this.value.confirmed
      ? this.value.pending.reduce(optimistic, this.value.confirmed)
      : null;
    this.store.set({ ...this.value });
  }
  private persist() {
    this.storage?.setItem(
      'fff-tempo-v1',
      JSON.stringify({ confirmed: this.value.confirmed, pending: this.value.pending }),
    );
  }
  async start(storage?: Persistence) {
    this.storage = storage;
    try {
      const raw = storage?.getItem('fff-tempo-v1');
      if (raw) {
        const cached = JSON.parse(raw);
        this.value.confirmed = cached.confirmed;
        this.value.pending = cached.pending ?? [];
      }
    } catch {
      this.value.error =
        'Saved browser state could not be read. Export or inspect browser storage before making changes.';
      this.value.blocked = true;
    }
    this.publish();
    await this.refresh();
    this.value.ready = true;
    this.publish();
    if (!this.value.blocked) await this.flush();
  }
  async sync() {
    if (this.flushing || this.value.pending.length) return;
    try {
      const snapshot = await this.get<LeagueState>('/api/snapshot');
      if (
        !this.value.pending.length &&
        snapshot.revision > (this.value.confirmed?.revision ?? -1)
      ) {
        this.value.confirmed = snapshot;
        this.persist();
        this.publish();
        [this.value.events, this.value.issues] = await Promise.all([
          this.get<LeagueEvent[]>('/api/events'),
          this.get<string[]>('/api/issues'),
        ]);
        this.publish();
      }
    } catch {
      /* Keep the usable cached board when background refresh fails. */
    }
  }
  async refresh() {
    try {
      const state = await this.get<LeagueState>('/api/snapshot');
      this.value.confirmed = state;
      const [events, strategies, issues] = await Promise.allSettled([
        this.get<LeagueEvent[]>('/api/events'),
        this.get<Strategy[]>('/api/strategies'),
        this.get<string[]>('/api/issues'),
      ]);
      if (events.status === 'fulfilled') {
        this.value.events = events.value;
        const acknowledged = new Set(events.value.map((e) => e.id));
        this.value.pending = this.value.pending.filter((c) => !acknowledged.has(c.id));
      }
      if (issues.status === 'fulfilled') this.value.issues = issues.value;
      if (strategies.status === 'fulfilled') this.value.strategies = strategies.value;
      this.persist();
      if (!this.value.blocked) this.value.error = '';
    } catch (e) {
      this.value.error = message(e);
    }
    this.publish();
  }
  async get<T>(path: string): Promise<T> {
    const response = await this.request(path);
    if (!response.ok) throw new Error(await errorText(response));
    return response.json();
  }
  async post<T>(path: string, data: unknown): Promise<T> {
    const response = await this.request(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(data),
    });
    if (!response.ok) throw new Error(await errorText(response));
    return response.json();
  }
  enqueue(
    action: Action,
    source = 'manual',
    reason: string | null = null,
    effective_at = Math.floor(Date.now() / 1000),
  ) {
    if (!this.value.state) return;
    const command: CommandRequest = {
      id: crypto.randomUUID(),
      expected_revision: null,
      effective_at,
      source,
      reason,
      action: JSON.parse(JSON.stringify(action)),
    };
    this.value.pending.push(command);
    try {
      this.persist();
    } catch {
      this.value.pending.pop();
      this.value.error = 'Browser storage is full or unavailable. Change was not queued.';
      this.publish();
      return;
    }
    this.publish();
    void this.flush();
    return command.id;
  }
  async flush() {
    if (this.flushing || this.value.blocked || !this.value.confirmed) return;
    this.flushing = true;
    this.value.busy = true;
    this.publish();
    try {
      while (this.value.pending.length) {
        const command = this.value.pending[0];
        command.expected_revision ??= this.value.confirmed.revision;
        this.persist();
        const response = await this.request('/api/commands', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(command),
        });
        if (!response.ok) {
          this.value.error = await errorText(response);
          if (response.status >= 400 && response.status < 500) {
            this.value.blocked = true;
            await this.refresh();
          }
          break;
        }
        const confirmed = (await response.json()) as LeagueState;
        this.value.confirmed = confirmed;
        this.value.pending.shift();
        this.value.error = '';
        this.persist();
        this.publish();
      }
    } catch (e) {
      this.value.error = message(e);
    } finally {
      this.flushing = false;
      this.value.busy = false;
      this.publish();
    }
    if (!this.value.pending.length) {
      try {
        [this.value.events, this.value.issues] = await Promise.all([
          this.get<LeagueEvent[]>('/api/events'),
          this.get<string[]>('/api/issues'),
        ]);
        this.publish();
      } catch {
        /* confirmed edits are retained even if history cannot refresh */
      }
    }
  }
  async retry() {
    await this.refresh();
    this.value.blocked = false;
    if (this.value.pending[0]) this.value.pending[0].expected_revision = null;
    this.persist();
    await this.flush();
  }
  discard(id: string) {
    if (this.flushing) return;
    this.value.pending = this.value.pending.filter((c) => c.id !== id);
    this.value.blocked = false;
    this.persist();
    this.publish();
    void this.flush();
  }
}
export function message(e: unknown) {
  return e instanceof Error ? e.message : String(e);
}
async function errorText(response: Response) {
  const text = await response.text();
  try {
    const parsed = JSON.parse(text);
    return typeof parsed.error === 'string'
      ? parsed.error
      : (parsed.error?.message ?? parsed.message ?? text);
  } catch {
    return text || `Request failed (${response.status})`;
  }
}
export const league = new LeagueClient();
