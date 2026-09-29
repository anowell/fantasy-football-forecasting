#!/usr/bin/env python3
"""Import published Sleeper/RotoWire season totals and explicit weekly projections."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import time

from import_espn import cached_json, TEAM_ALIASES, EXACT_DEFENSE
from import_nflverse import source as roster_source
from projection_refresh import withdrawals

BASE = "https://api.sleeper.app/projections/nfl"
SOURCE = "Sleeper / RotoWire projections"
DIRECT = {
    "passing_yards": "pass_yd", "passing_tds": "pass_td", "interceptions": "pass_int",
    "rushing_yards": "rush_yd", "rushing_tds": "rush_td", "receptions": "rec",
    "receiving_yards": "rec_yd", "receiving_tds": "rec_td", "fumbles_lost": "fum_lost",
}
DEFENSE = {
    "defensive_sacks": "sack", "defensive_interceptions": "int",
    "defensive_fumble_recoveries": "fum_rec", "defensive_safeties": "safe",
    "defensive_blocked_kicks": "blk_kick",
}
SUMS = {"two_point_conversions": ["pass_2pt", "rush_2pt", "rec_2pt"]}
BONUSES = [f"{kind}_{threshold}_bonus_count" for kind, thresholds in
           [("passing", [300, 400]), ("rushing", [100, 200]), ("receiving", [100, 200])]
           for threshold in thresholds] + [f"{kind}_long_td_count" for kind in
                                           ["passing", "rushing", "receiving"]]
ALLOWED = [f"points_allowed_{band}" for band in ["0", "1_6", "7_13", "14_20", "21_27", "28_34", "35_plus"]]
FUNDAMENTAL = set(DIRECT.values()) | set(DEFENSE.values()) | {
    "fgm", "fgm_0_19", "fgm_20_29", "fgm_30_39", "fgm_40_49", "fgm_50p", "xpm", "pr_td", "def_kr_td"}


def crosswalk(rows, players):
    latest = max(int(row["week"]) for row in rows)
    result = {}
    for row in rows:
        identity = row.get("sleeper_id")
        if int(row["week"]) != latest or not identity or row["gsis_id"] not in players:
            continue
        identity = str(int(identity))
        if identity in result and result[identity] != row["gsis_id"]:
            raise ValueError(f"Conflicting canonical IDs for Sleeper player {identity}")
        result[identity] = row["gsis_id"]
    for identity, player in players.items():
        if player.get("position") == "DST":
            team = player.get("nfl_team", "").upper()
            team = TEAM_ALIASES.get(team, team)
            if not team or team in result:
                raise ValueError(f"Missing or duplicate canonical defense for {team}")
            result[team] = identity
    return result


def stat_line(raw, position, week):
    for key, value in raw.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"Invalid numeric Sleeper stat {key}: {value!r}")
    def total(keys):
        return sum(raw.get(key, 0.0) for key in keys)
    stats, estimated, unavailable = {}, ["two_point_returns", "one_point_safeties"], list(BONUSES)
    if position == "DST":
        stats.update({name: raw.get(key, 0.0) for name, key in DEFENSE.items()})
        # Season component TD fields have ambiguous role-specific meanings.
        if week is None:
            for name, key in [("defensive_tds", "def_td"), ("return_tds", "st_td"), ("defensive_safeties", "safe")]:
                if key in raw:
                    stats[name] = raw[key]
                else:
                    estimated.append(name)
        else:
            stats["defensive_tds"] = raw.get("def_td", 0.0)
            stats["return_tds"] = raw.get("st_td", 0.0)
        # Season placeholders and weekly mean-based bins are not outcome probabilities.
        estimated.extend(ALLOWED)
        unavailable.extend(EXACT_DEFENSE)
    elif position == "K":
        unavailable.extend(["field_goals_50_59", "field_goals_60_plus"])
        stats["extra_points"] = raw.get("xpm", 0.0)
        stats["missed_extra_points"] = raw.get("xpmiss", 0.0)
        stats["field_goals_40_49"] = raw.get("fgm_40_49", 0.0)
        stats["field_goals_0_39"] = total(["fgm_0_19", "fgm_20_29", "fgm_30_39"])
        if week is None:
            stats["field_goals_50_plus"] = raw.get("fgm_50p", 0.0)
            if "fgm" in raw:
                short = raw["fgm"] - stats["field_goals_40_49"] - stats["field_goals_50_plus"]
                if short < -0.021:
                    raise ValueError("Sleeper FG buckets exceed total made")
                stats["field_goals_0_39"] = max(0.0, short)
            elif not all(key in raw for key in ["fgm_0_19", "fgm_20_29", "fgm_30_39"]):
                stats.pop("field_goals_0_39")
                estimated.append("field_goals_0_39")
            if "fgmiss" in raw:
                stats["missed_field_goals"] = raw["fgmiss"]
            else:
                estimated.append("missed_field_goals")
        else:
            # Exhaustive shorter buckets let total makes recover omitted 50+ kicks.
            if "fgm" in raw:
                residual = raw["fgm"] - stats["field_goals_0_39"] - stats["field_goals_40_49"]
                if residual < -0.021:
                    raise ValueError("Sleeper FG buckets exceed total made")
                stats["field_goals_50_plus"] = max(0.0, residual)
            else:
                estimated.append("field_goals_50_plus")
            if "fga" in raw and "fgm" in raw:
                residual = raw["fga"] - raw["fgm"]
                if residual < -0.011:
                    raise ValueError("Sleeper FG makes exceed attempts")
                stats["missed_field_goals"] = max(0.0, residual)
            else:
                estimated.append("missed_field_goals")
    else:
        stats.update({name: raw.get(key, 0.0) for name, key in DIRECT.items()})
        stats.update({name: total(keys) for name, keys in SUMS.items()})
        stats["return_tds"] = total(["def_kr_td", "pr_td"])
        # def_fum_td does not unambiguously identify an offensive recovery TD.
        estimated.append("fumble_recovery_tds")
        if raw.get("rec_yd", 0) and "rec" not in raw:
            estimated.append("receptions")
    opportunity = total(["rush_att", "rec_tgt"]) if week is not None and ("rush_att" in raw or "rec_tgt" in raw) else None
    return {key: value for key, value in stats.items() if value}, list(dict.fromkeys(unavailable)), sorted(set(estimated)), opportunity


def normalize(payload, identities, players, season, week, retrieved_at):
    if not isinstance(payload, list):
        raise ValueError("Sleeper projection response must be a list")
    evidence, seen, unmapped = [], set(), set()
    for row in payload:
        if (str(row.get("season")), row.get("week"), row.get("season_type"), row.get("category"), row.get("sport")) != (str(season), week, "regular", "proj", "nfl"):
            raise ValueError("Sleeper response contains an unexpected season, horizon or category")
        if row.get("company") != "rotowire":
            raise ValueError(f"Unexpected projection company: {row.get('company')!r}")
        raw = row.get("stats") or {}
        if not FUNDAMENTAL.intersection(raw):
            continue
        source_id = str(row["player_id"])
        source_id = TEAM_ALIASES.get(source_id, source_id)
        identity = identities.get(source_id)
        position = (row.get("player") or {}).get("position")
        position = "DST" if position == "DEF" else position
        if position not in {"QB", "RB", "WR", "TE", "K", "DST"}:
            continue
        if identity is None:
            unmapped.add(source_id)
            continue
        if (position == "DST") != (players[identity]["position"] == "DST"):
            raise ValueError(f"Position mismatch for {identity}: {position}")
        if identity in seen:
            raise ValueError(f"Duplicate Sleeper projection for {identity}, week {week}")
        seen.add(identity)
        stats, unavailable, estimated, opportunity = stat_line(raw, position, week)
        evidence.append({"player_id": identity, "season": season, "week": week,
                         "kind": "projection", "source": SOURCE,
                         "known_at": retrieved_at, "effective_at": retrieved_at,
                         "points": None, "stats": stats, "unavailable_stats": unavailable,
                         "estimated_stats": estimated, "opportunity": opportunity})
    return evidence, sorted(unmapped)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", type=int, default=2026)
    parser.add_argument("--week", type=int, action="append", help="Include this explicit weekly horizon; repeatable. Default: all 18 weeks plus season totals.")
    parser.add_argument("--season-only", action="store_true", help="Only full-season totals (week=null); never distribute totals into weeks")
    parser.add_argument("--players", type=Path, default=Path("data/league.json"), help="Existing Database or import JSON with canonical players; metadata is never overwritten")
    parser.add_argument("--previous-evidence", type=Path, help="Previous Database or import JSON for omitted-projection withdrawals; defaults to --players")
    parser.add_argument("--roster-cache", type=Path, default=Path("data/raw/nflverse"))
    parser.add_argument("--cache", type=Path, default=Path("data/raw/sleeper"))
    parser.add_argument("--output", type=Path, default=Path("data/sleeper-import.json"))
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    weeks = [] if args.season_only else sorted(set(args.week or range(1, 19)))
    if args.season_only and args.week:
        parser.error("--season-only cannot be combined with --week")
    if not 2000 <= args.season <= 2100 or any(not 1 <= week <= 18 for week in weeks):
        parser.error("season must be 2000..2100 and week must be 1..18")
    started = time.perf_counter()
    pool_raw = args.players.read_bytes()
    data = json.loads(pool_raw)
    pool = data.get("state", data).get("players")
    if isinstance(pool, dict):
        players = pool
    elif isinstance(pool, list):
        players = {player["id"]: player for player in pool}
        if len(players) != len(pool):
            raise ValueError("Duplicate canonical player IDs")
    else:
        raise ValueError("--players must contain canonical players")
    del data, pool
    try:
        rows, roster_manifest = roster_source(args.roster_cache, f"rosters-{args.season}", "", True)
    except FileNotFoundError as error:
        raise ValueError(f"Missing nflverse crosswalk cache; run just import-nflverse {args.season} {args.season - 1} first or supply --roster-cache") from error
    identities = crosswalk(rows, players)
    if not identities:
        raise ValueError("No Sleeper IDs match the existing canonical pool")
    args.cache.mkdir(parents=True, exist_ok=True)
    sources, evidence, horizon_reports, scopes = [roster_manifest], [], {}, []
    for week in [None] + weeks:
        suffix = f"/{week}" if week is not None else ""
        name = f"projections-{args.season}" + (f"-{week}" if week is not None else "")
        payload, manifest = cached_json(args.cache, name, f"{BASE}/{args.season}{suffix}?season_type=regular", None, args.offline)
        records, unmapped = normalize(payload, identities, players, args.season, week, manifest["retrieved_at"])
        scopes.append({"weeks": [week], "player_ids": set(players), "known_at": manifest["retrieved_at"]})
        present = {row["player_id"] for row in records}
        horizon_reports["season" if week is None else str(week)] = {
            "raw_rows": len(payload), "evidence": len(records), "unmapped_source_ids": unmapped,
            "positions": dict(sorted(Counter(players[row["player_id"]]["position"] for row in records).items())),
            "canonical_players_without_projection": sorted(set(players) - present),
        }
        sources.append(manifest)
        evidence.extend(records)
        del payload
    if not evidence:
        raise ValueError("No matching numeric Sleeper projections; nothing written")
    evidence.sort(key=lambda row: (row["player_id"], row["week"] or 0))
    removed = withdrawals(args.previous_evidence or args.players, evidence, SOURCE, args.season, scopes)
    raw = (json.dumps({"players": [], "evidence": evidence + removed}, separators=(",", ":"), allow_nan=False) + "\n").encode()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(raw)
    report = {
        "schema_version": 1, "importer": "sleeper-rotowire-exact-coverage-v2", "source": SOURCE,
        "season": args.season, "weeks_requested": weeks, "sources": sources, "horizons": horizon_reports,
        "canonical_pool_sha256": hashlib.sha256(pool_raw).hexdigest(),
        "evidence": len(evidence), "withdrawals": len(removed), "players_with_projections": len({row["player_id"] for row in evidence}),
        "output_sha256": hashlib.sha256(raw).hexdigest(), "output_bytes": len(raw),
        "estimated_stats_counts": dict(sorted(Counter(key for row in evidence for key in row["estimated_stats"]).items())),
        "unavailable_stats": BONUSES,
        "stat_mapping": DIRECT | DEFENSE | SUMS | {
            "return_tds_offense": ["def_kr_td", "pr_td"], "defensive_tds_weekly": "def_td", "return_tds_dst_weekly": "st_td",
            "extra_points": "xpm", "missed_extra_points": "xpmiss", "field_goals_0_39": ["fgm_0_19", "fgm_20_29", "fgm_30_39"],
            "field_goals_40_49": "fgm_40_49", "field_goals_50_plus_season": "fgm_50p",
            "field_goals_50_plus_weekly": "fgm - fgm_0_19 - fgm_20_29 - fgm_30_39 - fgm_40_49",
            "missed_field_goals_weekly": "fga - fgm", "opportunity_weekly": ["rush_att", "rec_tgt"]},
        "elapsed_ms": (time.perf_counter() - started) * 1000,
        "notes": [
            "Publicly accessible Sleeper frontend API with company=rotowire; projection endpoints are not a guaranteed documented external contract. No redistribution license is asserted.",
            "Season totals have week=null. Weekly evidence comes only from matching explicit weekly rows; never divide season totals or sum them alongside weekly projections.",
            "Only canonical nflverse latest-roster Sleeper IDs and canonical team defenses are matched. No player metadata is replaced and no name-based guesses are made.",
            "ADP-only/games-played placeholders and unmatched/IDP players are excluded; omissions are reported per horizon and are not assumed bye weeks.",
            "known_at/effective_at conservatively use retrieval time, never a game's target date or an unverified provider last_modified timestamp. This is not historical pre-deadline evidence.",
            "Raw numeric stats are rescored with league weights. Published pts_ppr/pts_half_ppr/pts_std are preserved only in raw cache; they are not league scores or reconciliation targets.",
            "Sparse omitted zero-valued categories follow the feed's representation. Known incomplete standard categories are explicitly estimated_stats (zero contribution); unsupported threshold bonuses remain unavailable_stats.",
            "Individual offensive fumble-recovery TD forecasts are not identified unambiguously; estimated as zero. Return TDs use published kick/punt-return components without stacking duplicate position bonuses.",
            "Season kicker totals omit short field goals and total missed field goals. Those categories are estimated as zero, so season kicker scores are partial, not full estimates.",
            "Exact 50–59/60+ splits are unavailable; rare defensive two-point returns and one-point safeties are explicitly estimated. Weekly kicker 50+ makes are the residual after exhaustive shorter bins; misses equal attempts minus makes. Source rounding can introduce small differences.",
            "D/ST points-allowed probabilities are unavailable: discard season shutout placeholders and weekly one-hot bins derived from mean allowed points; conventional bands are estimated and unsupported exact ESPN points/yardage bands are unavailable.",
            "Season D/ST aggregate defensive/return TDs and safeties are absent or ambiguous and estimated as zero. Weekly D/ST uses def_td and st_td, not overlapping component totals.",
            "Yardage-threshold expected counts and long-TD counts are unavailable. Long reception/completion/rush counts are not long touchdowns.",
            "Missing prior projections are withdrawn for canonical players in each successfully fetched horizon; history remains available before the withdrawal timestamp.",
        ],
    }
    args.output.with_suffix(".manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"output": str(args.output), "evidence": len(evidence),
                      "players_with_projections": report["players_with_projections"],
                      "horizon_counts": {key: value["evidence"] for key, value in horizon_reports.items()},
                      "output_bytes": len(raw), "elapsed_ms": report["elapsed_ms"]}, indent=2))


if __name__ == "__main__":
    main()
