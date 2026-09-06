import type { Player } from './types';
const teamAliases: Record<string, string> = {
  ARI: 'arizona cardinals',
  ATL: 'atlanta falcons',
  BAL: 'baltimore ravens',
  BUF: 'buffalo bills',
  CAR: 'carolina panthers',
  CHI: 'chicago bears',
  CIN: 'cincinnati bengals',
  CLE: 'cleveland browns',
  DAL: 'dallas cowboys',
  DEN: 'denver broncos',
  DET: 'detroit lions',
  GB: 'green bay packers',
  HOU: 'houston texans',
  IND: 'indianapolis colts',
  JAX: 'jacksonville jaguars',
  JAC: 'jacksonville jaguars',
  KC: 'kansas city chiefs',
  LV: 'las vegas oakland raiders',
  OAK: 'las vegas oakland raiders',
  LAC: 'los angeles san diego chargers',
  SD: 'los angeles san diego chargers',
  LA: 'los angeles st louis rams',
  LAR: 'los angeles st louis rams',
  STL: 'los angeles st louis rams',
  MIA: 'miami dolphins',
  MIN: 'minnesota vikings',
  NE: 'new england patriots',
  NO: 'new orleans saints',
  NYG: 'new york giants',
  NYJ: 'new york jets',
  PHI: 'philadelphia eagles',
  PIT: 'pittsburgh steelers',
  SEA: 'seattle seahawks',
  SF: 'san francisco 49ers niners',
  TB: 'tampa bay buccaneers bucs',
  TEN: 'tennessee titans',
  WAS: 'washington commanders football team',
  WSH: 'washington commanders football team',
};
export function matches(player: Player, query: string) {
  const fields = [
    player.name,
    player.nfl_team,
    teamAliases[player.nfl_team.toUpperCase()] ?? '',
    player.position,
    player.id,
    player.number == null ? '' : `${player.nfl_team}${player.number}`,
  ].map((s) => s.toLowerCase());
  return query
    .toLowerCase()
    .trim()
    .split(/\s+/)
    .filter(Boolean)
    .every((term) =>
      fields.some((field) => {
        if (field.includes(term)) return true;
        if (term.length < 3) return false;
        let i = 0;
        for (const ch of field) if (ch === term[i]) i++;
        return i === term.length;
      }),
    );
}
export function number(value: number | null | undefined) {
  return value == null || !Number.isFinite(value) ? '—' : value.toFixed(1);
}
export function queryString(season: number, week: string, team: string) {
  const q = new URLSearchParams({
    season: String(season),
    team,
    as_of: String(Math.floor(Date.now() / 1000)),
  });
  if (week) q.set('week', week);
  return q.toString();
}
