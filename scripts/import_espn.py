#!/usr/bin/env python3
"""Import ESPN weekly raw projections and separate overall draft-rank lists."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import time
import urllib.request

from import_nflverse import source as roster_source
from projection_refresh import withdrawals

BASE = "https://lm-api-reads.fantasy.espn.com/apis/v3/games/ffl/seasons"
SCHEMA_URL = "https://cdn1.espn.net/kona/2d26c1207d60-1.487/_next/static/commons/main-8f4fae007004824a918c.js"
RANK_SCHEMA_URL = "https://cdn1.espn.net/kona/0155a883398e-1.488/_next/45191a84-e988-4795-b2b3-4280ad8d66ab/page/football/draft.js"
POSITIONS = {1: "QB", 2: "RB", 3: "WR", 4: "TE", 5: "K", 16: "DST"}
TEAM_ALIASES = {"WSH": "WAS", "JAC": "JAX", "LA": "LAR"}
DIRECT = {
    "passing_yards": 3, "passing_tds": 4, "interceptions": 20,
    "rushing_yards": 24, "rushing_tds": 25, "receptions": 53,
    "receiving_yards": 42, "receiving_tds": 43, "two_point_conversions": 62,
    "fumbles_lost": 72, "fumble_recovery_tds": 63,
    "field_goals_50_plus": 74, "field_goals_40_49": 77, "field_goals_0_39": 80,
    "missed_field_goals": 85, "extra_points": 86, "missed_extra_points": 88,
    "passing_400_bonus_count": 18, "rushing_200_bonus_count": 38,
    "receiving_200_bonus_count": 57,
    "field_goals_50_59": 198, "field_goals_60_plus": 201,
    "two_point_returns": 206, "one_point_safeties": 209,
}
SUMS = {"return_tds": [101, 102], "passing_300_bonus_count": [17, 18],
        "rushing_100_bonus_count": [37, 38], "receiving_100_bonus_count": [56, 57]}
DEFENSE = {"defensive_sacks": 99, "defensive_interceptions": 95,
           "defensive_fumble_recoveries": 96, "defensive_safeties": 98,
           "defensive_blocked_kicks": 97, "points_allowed_0": 89,
           "points_allowed_1_6": 90, "points_allowed_7_13": 91,
           "points_allowed_28_34": 123}
EXACT_DEFENSE = {"points_allowed_14_17": 92, "points_allowed_18_21": 121,
                 "points_allowed_22_27": 122, "points_allowed_35_45": 124,
                 "points_allowed_46_plus": 125,
                 **{f"yards_allowed_{band}": identity for identity, band in zip(range(128, 137),
                    ["0_99", "100_199", "200_299", "300_349", "350_399", "400_449", "450_499", "500_549", "550_plus"])}}
RANK_FORMATS = {"PPR": "ppr", "STANDARD": "standard", "SUPERFLEX": "superflex", "ELIMINATION": "elimination"}
LONG_BONUSES = [f"{kind}_long_td_count" for kind in ("passing", "rushing", "receiving")]


def cached_json(cache, name, url, filters, offline):
    path = cache / f"{name}.manifest.json"
    if offline:
        manifest = json.loads(path.read_text())
        if manifest["source_url"] != url or manifest["request_filter"] != filters:
            raise ValueError(f"Cached request differs for {name}; fetch it again without --offline")
        raw = (cache / manifest["file"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != manifest["sha256"]:
            raise ValueError(f"Hash mismatch for cached {name}")
    else:
        headers = {"Accept": "application/json"}
        if filters:
            headers["x-fantasy-filter"] = json.dumps(filters, separators=(",", ":"))
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=60) as response:
            raw = response.read()
            provider_date = response.headers.get("Date")
            etag = response.headers.get("ETag")
        digest = hashlib.sha256(raw).hexdigest()
        filename = f"{name}-{digest[:16]}.json"
        manifest = {"source_url": url, "request_filter": filters, "retrieved_at": int(time.time()),
                    "provider_date": provider_date, "etag": etag, "file": filename,
                    "sha256": digest, "bytes": len(raw)}
        json.loads(raw)
        (cache / filename).write_bytes(raw)
        path.write_text(json.dumps(manifest, indent=2) + "\n")
    return json.loads(raw), manifest


def crosswalk(rows, players, teams):
    latest = max(int(row["week"]) for row in rows)
    result = {}
    for row in rows:
        if int(row["week"]) != latest or not row.get("espn_id") or row["gsis_id"] not in players:
            continue
        identity = int(row["espn_id"])
        if identity in result and result[identity] != row["gsis_id"]:
            raise ValueError(f"Conflicting canonical IDs for ESPN player {identity}")
        result[identity] = row["gsis_id"]
    defenses = {}
    for identity, player in players.items():
        if player.get("position") == "DST":
            abbreviation = player.get("nfl_team", "").upper()
            abbreviation = TEAM_ALIASES.get(abbreviation, abbreviation)
            if abbreviation in defenses:
                raise ValueError(f"Multiple canonical defenses for {abbreviation}")
            defenses[abbreviation] = identity
    for team in teams:
        abbreviation = TEAM_ALIASES.get(team["abbrev"], team["abbrev"])
        if team["id"] and abbreviation in defenses:
            result[-16000 - team["id"]] = defenses[abbreviation]
    return result


def stat_line(raw, position, actual=False):
    values = {}
    for key, value in raw.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"Invalid numeric ESPN stat {key}: {value!r}")
        values[str(key)] = float(value)
    def total(ids):
        return sum(values.get(str(identity), 0.0) for identity in ids)
    supported = set(DIRECT.values()) | set(DEFENSE.values()) | set(EXACT_DEFENSE.values()) | {101, 102, 93, 94, 124, 125}
    if not any(str(identity) in values for identity in supported) and not (actual and values.get("210") == 1):
        raise ValueError(f"Nonempty {position} projection lacks supported scoring stats")
    stats = {name: total([identity]) for name, identity in DIRECT.items()}
    if any(str(identity) in values for identity in (19, 26, 44)):
        stats["two_point_conversions"] = total([19, 26, 44])
    stats.update({name: total(ids) for name, ids in SUMS.items()})
    stats["defensive_tds"] = total([93, 103, 104]) if "103" in values or "104" in values else total([93, 94])
    unavailable = list(LONG_BONUSES)
    if not actual and values.get("42", 0) and "53" not in values:
        unavailable.append("receptions")
    if position == "DST":
        stats.update({name: total([identity]) for name, identity in (DEFENSE | EXACT_DEFENSE).items()})
        stats["points_allowed_35_plus"] = total([124, 125])
        unavailable += ["points_allowed_14_20", "points_allowed_21_27"]
    return {key: value for key, value in stats.items() if value}, unavailable, total([23, 58])


def normalize(payload, identities, players, season, weeks, retrieved_at):
    evidence, seen, absent = [], set(), []
    if not isinstance(payload, list):
        raise ValueError("ESPN player response must be a list")
    for player in payload:
        identity = identities.get(player["id"])
        if identity is None:
            raise ValueError(f"ESPN returned an unrequested player: {player['id']}")
        position = POSITIONS.get(player["defaultPositionId"])
        if position is None or (position == "DST") != (players[identity]["position"] == "DST"):
            raise ValueError(f"Position mismatch for {identity}: {position}")
        available = set()
        for row in player.get("stats", []):
            week = row.get("scoringPeriodId")
            if (row.get("seasonId"), row.get("statSourceId"), row.get("statSplitTypeId")) != (season, 1, 1) or week not in weeks:
                continue
            key = (identity, week)
            if key in seen:
                raise ValueError(f"Duplicate ESPN weekly projection {key}")
            seen.add(key)
            if not row.get("stats") or set(row["stats"]) == {"210"}:
                continue
            stats, unavailable, opportunity = stat_line(row["stats"], position)
            available.add(week)
            evidence.append({"player_id": identity, "season": season, "week": week,
                             "kind": "projection", "source": "ESPN weekly projections",
                             "known_at": retrieved_at, "effective_at": retrieved_at,
                             "points": None, "stats": stats, "unavailable_stats": unavailable,
                             "opportunity": opportunity})
        if not available:
            absent.append(identity)
    return evidence, absent


def normalize_rankings(payload, identities, season, retrieved_at):
    rankings, seen = [], set()
    for player in payload:
        identity = identities.get(player["id"])
        if identity is None:
            raise ValueError(f"ESPN returned an unrequested player: {player['id']}")
        for provider_format, format_name in RANK_FORMATS.items():
            row = player.get("draftRanksByRankType", {}).get(provider_format)
            if row is None:
                continue
            rank = row.get("rank")
            if isinstance(rank, bool) or not isinstance(rank, int) or not 1 <= rank <= 10000:
                raise ValueError(f"Invalid ESPN draft rank for {identity}: {rank!r}")
            if row.get("rankType") != provider_format or row.get("rankSourceId") != 0 or row.get("slotId") != 0:
                raise ValueError(f"Unexpected ESPN overall draft-rank metadata for {identity}")
            key = (identity, format_name)
            if key in seen:
                raise ValueError(f"Duplicate ESPN draft rank for {key}")
            seen.add(key)
            # ESPN's frontend uses these lists even when their internal published flag is false.
            rankings.append({"player_id": identity, "season": season, "source": "ESPN draft rankings",
                             "format": format_name, "rank": rank,
                             "known_at": retrieved_at, "effective_at": retrieved_at})
    return rankings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", type=int, default=2026)
    parser.add_argument("--week", type=int, action="append", help="Only this week; repeatable. Default: all 18 published weekly rows, excluding empty/byes.")
    parser.add_argument("--players", type=Path, default=Path("data/nflverse-import.json"), help="Existing import JSON or Database export; canonical metadata is never overwritten")
    parser.add_argument("--previous-evidence", type=Path, help="Previous Database or import JSON for omitted-projection withdrawals; defaults to --players")
    parser.add_argument("--roster-cache", type=Path, default=Path("data/raw/nflverse"), help="Existing verified nflverse roster cache with ESPN-to-GSIS IDs")
    parser.add_argument("--cache", type=Path, default=Path("data/raw/espn"))
    parser.add_argument("--output", type=Path, default=Path("data/espn-import.json"))
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    weeks = sorted(set(args.week or range(1, 19)))
    if any(week < 1 or week > 18 for week in weeks) or not 2000 <= args.season <= 2100:
        parser.error("season must be 2000..2100 and week must be 1..18")
    started = time.perf_counter()
    args.cache.mkdir(parents=True, exist_ok=True)
    pool_raw = args.players.read_bytes()
    data = json.loads(pool_raw)
    pool = data.get("state", data).get("players")
    if isinstance(pool, dict):
        players = pool
    elif isinstance(pool, list):
        players = {player["id"]: player for player in pool}
    else:
        raise ValueError("--players must contain canonical players")
    try:
        rows, roster_manifest = roster_source(args.roster_cache, f"rosters-{args.season}", "", True)
    except FileNotFoundError as error:
        raise ValueError(f"Missing nflverse crosswalk cache; run just import-nflverse {args.season} {args.season - 1} first, or supply --roster-cache") from error
    settings, settings_manifest = cached_json(args.cache, f"teams-{args.season}",
                                            f"{BASE}/{args.season}?view=proTeamSchedules", None, args.offline)
    identities = crosswalk(rows, players, settings["settings"]["proTeams"])
    if not identities:
        raise ValueError("No ESPN IDs match the existing canonical pool")
    sources, evidence, absent, returned, position_differences = [roster_manifest, settings_manifest], [], [], set(), []
    rankings, ignored_rank_formats, scopes = [], set(), []
    ids = sorted(identities)
    for start in range(0, len(ids), 250):
        batch = ids[start:start + 250]
        filters = {"filterIds": {"value": batch}, "filterStatsForSourceIds": {"value": [1]},
                   "filterStatsForScoringPeriodIds": {"value": weeks}, "filterStatsForSplitTypeIds": {"value": [1]}}
        request_hash = hashlib.sha256(json.dumps(filters, sort_keys=True).encode()).hexdigest()[:16]
        payload, manifest = cached_json(args.cache, f"players-{args.season}-{request_hash}",
                                       f"{BASE}/{args.season}/players?view=kona_player_info&scoringPeriodId={weeks[0]}", filters, args.offline)
        sources.append(manifest)
        batch_ids = {key: identities[key] for key in batch}
        scopes.append({"weeks": weeks, "player_ids": set(batch_ids.values()), "known_at": manifest["retrieved_at"]})
        records, missing = normalize(payload, batch_ids, players, args.season, weeks, manifest["retrieved_at"])
        evidence.extend(records)
        rankings.extend(normalize_rankings(payload, batch_ids, args.season, manifest["retrieved_at"]))
        ignored_rank_formats.update(key for player in payload for key in player.get("draftRanksByRankType", {}) if key not in RANK_FORMATS)
        absent.extend(missing)
        returned.update(player["id"] for player in payload)
        position_differences.extend({"player_id": identities[player["id"]],
                                     "canonical": players[identities[player["id"]]]["position"],
                                     "espn": POSITIONS.get(player["defaultPositionId"])} for player in payload
                                    if POSITIONS.get(player["defaultPositionId"]) != players[identities[player["id"]]]["position"])
    if not evidence and not rankings:
        raise ValueError("ESPN returned no matching weekly projections or draft ranks; nothing written")
    evidence.sort(key=lambda row: (row["player_id"], row["week"]))
    rankings.sort(key=lambda row: (row["format"], row["rank"], row["player_id"]))
    rank_keys = {(row["player_id"], row["format"]) for row in rankings}
    if len(rank_keys) != len(rankings):
        raise ValueError("Multiple ESPN identities returned draft ranks for the same canonical player")
    removed = withdrawals(args.previous_evidence or args.players, evidence, "ESPN weekly projections", args.season, scopes)
    output = {"players": [], "evidence": evidence + removed, "rankings": rankings}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(output, separators=(",", ":"), allow_nan=False) + "\n").encode()
    args.output.write_bytes(raw)
    report = {"schema_version": 1, "importer": "espn-exact-scoring-v3", "season": args.season, "weeks_requested": weeks,
              "sources": sources, "stat_schema_source": SCHEMA_URL,
              "rank_schema_source": RANK_SCHEMA_URL,
              "rank_field": "draftRanksByRankType.{PPR,STANDARD,SUPERFLEX,ELIMINATION}.rank",
              "rank_formats": RANK_FORMATS,
              "rankings": len(rankings),
              "ranking_counts": {format_name: sum(row["format"] == format_name for row in rankings) for format_name in RANK_FORMATS.values()},
              "players_with_rankings": len({row["player_id"] for row in rankings}),
              "players_without_rankings": sorted(set(players) - {row["player_id"] for row in rankings}),
              "ignored_rank_formats": sorted(ignored_rank_formats),
              "stat_mapping": DIRECT | SUMS | DEFENSE | EXACT_DEFENSE | {"defensive_tds": [93, 103, 104], "points_allowed_35_plus": [124, 125], "opportunity": [23, 58]},
              "canonical_pool_sha256": hashlib.sha256(pool_raw).hexdigest(),
              "evidence": len(evidence), "withdrawals": len(removed), "players_with_projections": len({row["player_id"] for row in evidence}),
              "team_defenses_with_projections": len({row["player_id"] for row in evidence if players[row["player_id"]]["position"] == "DST"}),
              "weekly_counts": {str(week): sum(row["week"] == week for row in evidence) for week in weeks},
              "unmapped_players": sorted(set(players) - set(identities.values())),
              "position_differences": position_differences,
              "no_weekly_projections": sorted(set(absent) | {identities[key] for key in set(ids) - returned}),
              "output_sha256": hashlib.sha256(raw).hexdigest(), "elapsed_ms": (time.perf_counter() - started) * 1000,
              "notes": ["Publicly accessible ESPN fantasy frontend API; undocumented external contract and continued availability are not guaranteed.",
                        "Draft ranks are separate overall provider ordinals, lower means earlier selection. They are not ADP, projected-points order, weekly positional expert ranks, or a probability of a player being available.",
                        "Only draftRanksByRankType lists with rankSourceId=0 and slotId=0 are imported. ownership.averageDraftPosition and rankings[week] are deliberately not substituted.",
                        "ESPN's draft frontend reads draftRanksByRankType[format].rank as editorialDraftRank, sorts its default player list by that value, then renumbers the full list. Raw provider ordinals can differ from displayed room numbering; custom preranks and user-selected sorts can also change the order.",
                        "All returned PPR, STANDARD, SUPERFLEX and ELIMINATION lists retain their own format; no half-PPR list or custom-scoring adjustment is invented. Format is provider metadata, not proof of exact scoring weights.",
                        "The internal published flag is false in the inspected draft-rank payloads; the frontend still uses these lists. That flag is retained in hashed raw payloads and does not filter ranks.",
                        "Provider rank ties and gaps are preserved; the canonical pool can omit players in the full ESPN universe. Missing formats remain missing, and refresh omissions do not delete earlier imported ranks.",
                        "Only season-matching projected game rows are imported; actuals, season totals, ROS totals and empty bye rows are excluded.",
                        "Missing prior projections are withdrawn only for requested canonical IDs and weeks in successfully fetched batches; history remains available before the withdrawal timestamp.",
                        "All 18 weeks means available explicit provider rows, never division of season totals. No individual model author is asserted.",
                        "Publication time is unavailable: known_at and effective_at conservatively use retrieval time. This snapshot is not historical pre-deadline evidence.",
                        "Canonical IDs use the latest nflverse roster ESPN crosswalk and ESPN team IDs; player metadata is unchanged.",
                        "Expected yardage bonus counts retain provider probabilities; cumulative thresholds sum disjoint source bands.",
                        "Long-TD thresholds are unspecified in the league schema and are marked unavailable.",
                        "ESPN D/ST points-allowed bins cannot recover 14-20 and 21-27; those categories are unavailable, not inferred from projected mean points.",
                        "Exact points-allowed bands use stat IDs 89-125 and exact yards-allowed bands 128-136; fractional probabilities are retained without mean-based rebinning.",
                        "Raw stat projections are rescored under league settings; ESPN default fantasy points are not substituted."]}
    args.output.with_suffix(".manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({key: value for key, value in report.items() if key not in {"sources", "stat_mapping", "unmapped_players", "no_weekly_projections", "players_without_rankings"}}, indent=2))


if __name__ == "__main__":
    main()
