#!/usr/bin/env python3
import argparse
import csv
import hashlib
import io
import json
import math
from pathlib import Path
import time
import urllib.request

BASE = "https://github.com/nflverse/nflverse-data/releases/download"
SCHEDULE_URL = "https://raw.githubusercontent.com/nflverse/nfldata/master/data/games.csv"
TEAM_ALIASES = {"LAR": "LA", "JAC": "JAX", "WSH": "WAS"}
POSITIONS = {"QB", "RB", "WR", "TE", "K"}
LONG_BONUSES = ["passing_long_td_count", "rushing_long_td_count", "receiving_long_td_count"]


def number(row, key):
    value = row.get(key, "")
    if value in ("", "NA", None):
        return 0.0
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"Non-finite {key}")
    return result


def source(cache, name, url, offline):
    manifest_path = cache / f"{name}.json"
    if offline:
        manifest = json.loads(manifest_path.read_text())
        content = (cache / manifest["file"]).read_bytes()
        if hashlib.sha256(content).hexdigest() != manifest["sha256"]:
            raise ValueError(f"Hash mismatch for cached {name}")
    else:
        with urllib.request.urlopen(url, timeout=60) as response:
            content = response.read()
            modified = response.headers.get("Last-Modified")
        digest = hashlib.sha256(content).hexdigest()
        filename = f"{name}-{digest[:16]}.csv"
        (cache / filename).write_bytes(content)
        manifest = {"source_url": url, "retrieved_at": int(time.time()), "provider_last_modified": modified,
                    "sha256": digest, "file": filename, "bytes": len(content)}
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    rows = list(csv.DictReader(io.StringIO(content.decode("utf-8-sig"))))
    manifest["rows"] = len(rows)
    return rows, manifest


def stat_line(row):
    direct = ["passing_yards", "passing_tds", "rushing_yards", "rushing_tds", "receptions",
              "receiving_yards", "receiving_tds", "fumble_recovery_tds"]
    stats = {field: number(row, field) for field in direct}
    stats.update({
        "interceptions": number(row, "passing_interceptions"),
        "two_point_conversions": sum(number(row, f"{kind}_2pt_conversions") for kind in ["passing", "rushing", "receiving"]),
        "fumbles_lost": number(row, "fumbles_lost_total"),
        "return_tds": number(row, "special_teams_tds"),
        "extra_points": number(row, "pat_made"),
        "missed_extra_points": number(row, "pat_missed") + number(row, "pat_blocked"),
        "field_goals_0_39": sum(number(row, f"fg_made_{bucket}") for bucket in ["0_19", "20_29", "30_39"]),
        "field_goals_40_49": number(row, "fg_made_40_49"),
        "field_goals_50_plus": number(row, "fg_made_50_59") + number(row, "fg_made_60_"),
        "field_goals_50_59": number(row, "fg_made_50_59"),
        "field_goals_60_plus": number(row, "fg_made_60_"),
        "missed_field_goals": number(row, "fg_missed") + number(row, "fg_blocked"),
    })
    for kind, thresholds in [("passing", [300, 400]), ("rushing", [100, 200]), ("receiving", [100, 200])]:
        for threshold in thresholds:
            stats[f"{kind}_{threshold}_bonus_count"] = float(stats[f"{kind}_yards"] >= threshold)
    return stats


def defense_players(rows, latest_week):
    teams = sorted({row["team"].strip().upper() for row in rows
                    if int(number(row, "week")) == latest_week and row.get("team", "").strip() not in ("", "NA")})
    return [{"id": f"nfl-dst-{team.lower()}", "name": f"{team} Defense / Special Teams",
             "nfl_team": team, "position": "DST", "number": None, "bye_week": None, "status": "active"}
            for team in teams]


def schedule_byes(rows, season):
    games_per_team = 17 if season >= 2021 else 16
    calendar = set(range(1, games_per_team + 2))
    weeks = {}
    for row in rows:
        if str(row.get("season")) != str(season) or row.get("game_type") != "REG":
            continue
        week = int(row["week"])
        if week not in calendar or row["home_team"] == row["away_team"]:
            raise ValueError("Invalid regular-season schedule game")
        for field in ("home_team", "away_team"):
            team = TEAM_ALIASES.get(row[field], row[field])
            played = weeks.setdefault(team, set())
            if week in played:
                raise ValueError(f"Duplicate schedule game for {team} in week {week}")
            played.add(week)
    if len(weeks) != 32 or any(len(played) != games_per_team for played in weeks.values()):
        raise ValueError(f"Incomplete {season} schedule; cannot determine bye weeks")
    return {team: next(iter(calendar - played)) for team, played in weeks.items()}


def apply_byes(players, byes):
    for player in players:
        team = TEAM_ALIASES.get(player["nfl_team"], player["nfl_team"])
        player["bye_week"] = byes.get(team)


def main():
    parser = argparse.ArgumentParser(description="Prepare timestamped nflverse player/stat JSON for fff data import; retain hashed raw CSV snapshots.")
    parser.add_argument("--roster-year", type=int, required=True)
    parser.add_argument("--stats-year", type=int)
    parser.add_argument("--output", type=Path, default=Path("data/nflverse-import.json"))
    parser.add_argument("--cache", type=Path, default=Path("data/raw/nflverse"))
    parser.add_argument("--offline", action="store_true", help="Reproduce using cached manifests and verify SHA-256")
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    players, evidence, references, manifests = {}, [], [], []
    roster_rows, roster_manifest = source(args.cache, f"rosters-{args.roster_year}", f"{BASE}/weekly_rosters/roster_weekly_{args.roster_year}.csv", args.offline)
    if not roster_rows or not {"gsis_id", "week", "full_name", "jersey_number", "position", "team"}.issubset(roster_rows[0]):
        raise ValueError("nflverse roster schema changed or dataset is empty")
    latest_week = max(int(number(row, "week")) for row in roster_rows)
    current_fantasy_ids = {row["gsis_id"] for row in roster_rows
                           if int(number(row, "week")) == latest_week and row["position"] in POSITIONS and row["gsis_id"]}
    if args.stats_year:
        rows, manifest = source(args.cache, f"stats-{args.stats_year}", f"{BASE}/stats_player/stats_player_week_{args.stats_year}.csv", args.offline)
        required = {"player_id", "week", "season", "season_type", "fumbles_lost_total", "passing_2pt_conversions", "fantasy_points_ppr"}
        if not rows or not required.issubset(rows[0]):
            raise ValueError("nflverse weekly-stat schema changed or dataset is empty")
        manifests.append(manifest)
        seen = set()
        for row in rows:
            if row["season_type"] != "REG" or (row["position"] not in POSITIONS and row["player_id"] not in current_fantasy_ids):
                continue
            identity = row["player_id"]
            key = (identity, row["season"], row["week"])
            if key in seen:
                raise ValueError(f"Duplicate weekly record {key}")
            seen.add(key)
            # Historical-only identities deliberately have no current shorthand.
            players[identity] = {"id": identity, "name": row["player_display_name"], "nfl_team": "", "number": None,
                                 "position": row["position"], "bye_week": None, "status": "unknown"}
            at = manifest["retrieved_at"]
            evidence.append({"player_id": identity, "season": int(row["season"]), "week": int(row["week"]),
                             "kind": "actual", "source": "nflverse-weekly", "known_at": at, "effective_at": at,
                             "points": None, "stats": stat_line(row), "unavailable_stats": LONG_BONUSES,
                             "opportunity": number(row, "carries") + number(row, "targets")})
            if row["position"] != "K":
                references.append({"player_id": identity, "week": int(row["week"]), "points": number(row, "fantasy_points"),
                                   "ppr": number(row, "fantasy_points_ppr"),
                                   "additional_lost_fumbles": number(row, "fumbles_lost_total") - sum(number(row, k) for k in ["sack_fumbles_lost", "rushing_fumbles_lost", "receiving_fumbles_lost"]),
                                   "fumble_recovery_tds": number(row, "fumble_recovery_tds")})
    manifests.append(roster_manifest)
    for row in roster_rows:
        if int(number(row, "week")) != latest_week or row["position"] not in POSITIONS or not row["gsis_id"]:
            continue
        identity = row["gsis_id"]
        players[identity] = {"id": identity, "name": row["full_name"], "nfl_team": row["team"],
                             "number": int(number(row, "jersey_number")) if row["jersey_number"] else None,
                             "position": row["position"], "bye_week": None,
                             "status_week": latest_week, "status": {"ACT": "active", "RES": "reserve", "INA": "inactive"}.get(row["status"], row["status"] or "unknown")}
    defenses = defense_players(roster_rows, latest_week)
    players.update((player["id"], player) for player in defenses)
    schedule, schedule_manifest = source(args.cache, f"schedule-{args.roster_year}", SCHEDULE_URL, args.offline)
    apply_byes(players.values(), schedule_byes(schedule, args.roster_year))
    manifests.append(schedule_manifest)
    output = {"players": sorted(players.values(), key=lambda player: player["id"]), "evidence": evidence}
    args.output.write_text(json.dumps(output, separators=(",", ":"), allow_nan=False) + "\n")
    args.output.with_suffix(".reference.json").write_text(json.dumps(references, separators=(",", ":")) + "\n")
    report = {"schema_version": 1, "importer": "nflverse-weekly-v4", "sources": manifests, "players": len(players), "team_defenses": len(defenses), "evidence": len(evidence),
              "output_sha256": hashlib.sha256(args.output.read_bytes()).hexdigest(), "elapsed_ms": (time.perf_counter() - started) * 1000,
              "notes": ["Actuals retrieved now are outcome labels, not evidence available at historical decision deadlines.",
                        "effective_at is conservatively retrieval time; this adapter does not reconstruct game finalization timestamps.",
                        "Only latest roster week supplies current shorthand. Historical-only identities have no current NFL team/number.",
                        "Current fantasy-player IDs retain historical actuals even when their historical position was FB or defense; latest roster metadata determines current eligibility.",
                        "Roster active status is not an injury clearance; import a timestamped update for injury evidence.",
                        "D/ST identities use unique NFL teams in the latest roster week; no team-defense points or evidence are fabricated.",
                        "Bye weeks come from the complete regular-season schedule, never missing forecasts.",
                        "Long-TD bonus counts are unavailable; scoring becomes unavailable if those weights are enabled.",
                        "No numeric forecasts are fabricated from ranks or historical scores. Import your projection sources separately."]}
    args.output.with_suffix(".manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
