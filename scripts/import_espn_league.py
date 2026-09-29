#!/usr/bin/env python3
"""Import authenticated ESPN actuals and validate weekly projections against league-applied totals."""
import argparse
import hashlib
import json
import math
import subprocess
import uuid
from pathlib import Path
import time
import urllib.error
import urllib.request

from espn_scoring import translate_scoring
from import_espn import BASE, POSITIONS, cached_json, crosswalk, stat_line
from import_nflverse import source as roster_source
from projection_refresh import withdrawals
from sync_espn import NoRedirect, atomic_bytes, atomic_json, credentials

MAX_BYTES = 40_000_000


def fetch(cache, url, filters, cookie, offline):
    key = hashlib.sha256(json.dumps([url, filters], sort_keys=True).encode()).hexdigest()
    path = cache / f"{key}.manifest.json"
    if offline:
        manifest = json.loads(path.read_text())
        raw = (cache / manifest["file"]).read_bytes()
        if manifest["url"] != url or manifest["filter"] != filters or hashlib.sha256(raw).hexdigest() != manifest["sha256"]:
            raise ValueError("ESPN league cache request or hash mismatch")
    else:
        headers = {"Accept": "application/json", "x-fantasy-filter": json.dumps(filters)}
        if cookie:
            headers["Cookie"] = cookie
        request = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.build_opener(NoRedirect()).open(request, timeout=45) as response:
                raw = response.read(MAX_BYTES + 1)
                if "json" not in response.headers.get("Content-Type", "").lower() or len(raw) > MAX_BYTES:
                    raise ValueError("Invalid ESPN league response content type or size")
                date = response.headers.get("Date")
        except urllib.error.HTTPError as error:
            raise ValueError(f"ESPN league read failed with HTTP {error.code} for {url}") from None
        manifest = {"url": url, "filter": filters, "observed_at": int(time.time()), "provider_date": date,
                    "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
        manifest["file"] = f"{key}-{manifest['sha256'][:16]}.json"
        json.loads(raw)
        atomic_bytes(cache / manifest["file"], raw)
        atomic_json(path, manifest)
    return json.loads(raw), manifest


def completed_teams(payload, weeks):
    result = {week: set() for week in weeks}
    for team in payload["settings"]["proTeams"]:
        for week in weeks:
            for game in team.get("proGamesByScoringPeriod", {}).get(str(week), []):
                if (game.get("statsOfficial") is True and game.get("percentComplete") == 100
                        and not game.get("inProgress") and not game.get("postponed")):
                    result[week].update([game["homeProTeamId"], game["awayProTeamId"]])
    return result


def validate_defense_coverage(evidence, identities, completed):
    counts = {}
    for week, teams in completed.items():
        expected = {identities[-16000 - team] for team in teams}
        covered = {row["player_id"] for row in evidence
                   if row["kind"] == "actual" and row["week"] == week and row["player_id"] in expected}
        if covered != expected:
            raise ValueError(f"Incomplete completed-game defense coverage in week {week}: {len(covered)}/{len(expected)}")
        counts[week] = len(covered)
    return counts


def normalize(payload, identities, players, scoring, season, weeks, kind, observed_at, completed=None):
    entries = payload.get("players")
    if not isinstance(entries, list):
        raise ValueError("ESPN response is missing players")
    evidence, validation, seen = [], [], set()
    for entry in entries:
        player = entry["player"]
        espn_id = player["id"]
        if espn_id not in identities:
            raise ValueError(f"Unrequested ESPN player {espn_id}")
        identity = identities[espn_id]
        position = POSITIONS.get(player["defaultPositionId"])
        if position is None or (position == "DST") != (players[identity]["position"] == "DST"):
            raise ValueError(f"ESPN position mismatch for {identity}")
        for row in player.get("stats", []):
            if (row.get("seasonId"), row.get("statSourceId"), row.get("statSplitTypeId")) != (season, 0 if kind == "actual" else 1, 1) or row.get("scoringPeriodId") not in weeks:
                continue
            week = row["scoringPeriodId"]
            if kind == "actual" and completed is not None and row.get("proTeamId") not in completed[week]:
                continue
            raw = row.get("stats") or {}
            if not raw or (kind == "actual" and raw.get("210", 0) == 0) or (kind == "projection" and set(raw) == {"210"}):
                continue
            key = identity, week
            if key in seen:
                raise ValueError(f"Duplicate ESPN {kind} row for {identity}, week {week}")
            seen.add(key)
            stats, unavailable, opportunity = stat_line(raw, position, actual=kind == "actual")
            if any(scoring.get(field, 0) for field in unavailable):
                raise ValueError(f"ESPN {kind} lacks required scoring stats for {identity}")
            computed = sum(scoring.get(field, 0) * value for field, value in stats.items())
            applied = row.get("appliedTotal")
            if isinstance(applied, bool) or not isinstance(applied, (int, float)) or not math.isfinite(applied):
                raise ValueError(f"Missing ESPN league-applied total for {identity}, week {week}")
            if not math.isclose(computed, applied, rel_tol=0, abs_tol=1e-5):
                raise ValueError(f"ESPN scoring mismatch for {identity}, week {week}: computed {computed}, league {applied}")
            evidence.append({"player_id": identity, "season": season, "week": week, "kind": kind,
                             "source": "ESPN league actuals" if kind == "actual" else "ESPN weekly projections",
                             "known_at": observed_at, "effective_at": observed_at, "stats": stats,
                             "points": None, "unavailable_stats": unavailable,
                             "opportunity": None if position in ("K", "DST") else opportunity})
            validation.append({"player_id": identity, "week": week, "kind": kind, "computed": computed,
                               "league_applied": applied, "error": computed - applied})
    return evidence, validation


def cached_kicker_corrections(state, cache, known_at):
    latest = {}
    for row in state["evidence"]:
        if (row["kind"] == "actual" and row["source"] == "nflverse-weekly"
                and state["players"][row["player_id"]]["position"] == "K"):
            key = row["player_id"], row["season"], row["week"]
            if key not in latest or (row["known_at"], row["effective_at"]) > (latest[key]["known_at"], latest[key]["effective_at"]):
                latest[key] = row
    needed = dict(latest)
    corrections, manifests = [], []
    for season in sorted({key[1] for key in needed}):
        raw, manifest = roster_source(cache, f"stats-{season}", "", True)
        manifests.append(manifest)
        for row in raw:
            key = row["player_id"], int(row["season"]), int(row["week"])
            if row["season_type"] != "REG" or key not in needed:
                continue
            original = needed.pop(key)
            stats = dict(original["stats"])
            missing = set(original.get("unavailable_stats", []))
            for provider, canonical in [("fg_made_50_59", "field_goals_50_59"), ("fg_made_60_", "field_goals_60_plus")]:
                value = row.get(provider)
                if value in (None, "", "NA"):
                    missing.add(canonical)
                else:
                    stats[canonical] = float(value)
            changed = any(stats.get(field, 0) != original["stats"].get(field, 0)
                          for field in ["field_goals_50_59", "field_goals_60_plus"])
            if changed or missing != set(original.get("unavailable_stats", [])):
                corrections.append(dict(original, stats=stats, unavailable_stats=sorted(missing), known_at=max(known_at, original["known_at"] + 1)))
    if needed:
        raise ValueError(f"Cached nflverse data lacks {len(needed)} historical kicker observations")
    return corrections, manifests


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--league", type=int, default=1035376435)
    parser.add_argument("--season", type=int, default=2026)
    parser.add_argument("--through-week", type=int, default=3)
    parser.add_argument("--projection-week", type=int, default=4)
    parser.add_argument("--players", type=Path, default=Path("data/league.json"))
    parser.add_argument("--snapshot", type=Path, default=Path("data/league.espn-snapshot.json"))
    parser.add_argument("--roster-cache", type=Path, default=Path("data/raw/nflverse"))
    parser.add_argument("--espn-cache", type=Path, default=Path("data/raw/espn"))
    parser.add_argument("--cache", type=Path, default=Path("data/raw/espn-league-stats"))
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--output", type=Path, default=Path("data/espn-league-import.json"))
    parser.add_argument("--scoring-output", type=Path, default=Path("data/espn-scoring.json"))
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--apply", action="store_true", help="Atomically apply verified scoring and evidence through fffmgr")
    parser.add_argument("--supplement", action="append", type=Path, default=[], help="Additional prepared import JSON to apply in the same transaction")
    parser.add_argument("--manager", type=Path, default=Path("target/release/fffmgr"))
    args = parser.parse_args()
    if not 1 <= args.through_week <= 18 or not 1 <= args.projection_week <= 18 or args.league <= 0:
        parser.error("Invalid league or week")
    started = time.perf_counter()
    try:
        snapshot = json.loads(args.snapshot.read_text())
        if snapshot["league_id"] != args.league or snapshot["season"] != args.season:
            raise ValueError("Scoring snapshot league or season mismatch")
        data = json.loads(args.players.read_text())
        if args.apply and data.get("state", data)["config"]["season"] != args.season:
            raise ValueError("Current league season differs from requested scoring season")
        players = data.get("state", data)["players"]
        if isinstance(players, list):
            players = {p["id"]: p for p in players}
        roster, roster_manifest = roster_source(args.roster_cache, f"rosters-{args.season}", "", True)
        teams, team_manifest = cached_json(args.espn_cache, f"teams-{args.season}", f"{BASE}/{args.season}?view=proTeamSchedules", None, args.offline)
        completed = completed_teams(teams, range(1, args.through_week + 1))
        identities = crosswalk(roster, players, teams["settings"]["proTeams"])
        base = f"{BASE}/{args.season}/segments/0/leagues/{args.league}"
        cookie = credentials(args.env_file)
        settings, settings_manifest = fetch(args.cache, base + "?view=mSettings", {}, cookie, args.offline)
        if settings.get("id") != args.league or settings.get("seasonId") != args.season:
            raise ValueError("Fetched scoring settings league or season mismatch")
        scoring = translate_scoring(settings)
        corrections, correction_sources = cached_kicker_corrections(data.get("state", data), args.roster_cache, int(time.time()))
        sources, evidence, comparisons, scopes = [roster_manifest, team_manifest, settings_manifest] + correction_sources, list(corrections), [], []
        ids = sorted(identities)
        for start in range(0, len(ids), 100):
            batch = ids[start:start + 100]
            mapping = {identity: identities[identity] for identity in batch}
            for kind, view, weeks, filters in [
                ("actual", "kona_playercard", list(range(1, args.through_week + 1)),
                 {"players": {"filterIds": {"value": batch}, "filterStatsForTopScoringPeriodIds": {"value": args.through_week, "additionalValue": [f"00{args.season}", f"10{args.season}"]}}}),
                ("projection", "kona_player_info", [args.projection_week], {"players": {"filterIds": {"value": batch}}}),
            ]:
                payload, manifest = fetch(args.cache, base + f"?view={view}&scoringPeriodId={args.projection_week}", filters, cookie, args.offline)
                rows, checked = normalize(payload, mapping, players, scoring, args.season, weeks, kind, manifest["observed_at"], completed)
                evidence.extend(rows)
                comparisons.extend(checked)
                sources.append(manifest)
                if kind == "projection":
                    scopes.append({"weeks": weeks, "player_ids": list(mapping.values()), "known_at": manifest["observed_at"]})
        defenses = {identity for identity, p in players.items() if p["position"] == "DST"}
        coverage = validate_defense_coverage(evidence, identities, completed)
        evidence.extend(withdrawals(args.players, evidence, "ESPN weekly projections", args.season, scopes))
        evidence.sort(key=lambda e: (e["kind"], e["week"], e["player_id"]))
        atomic_json(args.output, {"players": [], "evidence": evidence})
        atomic_json(args.scoring_output, scoring)
        report = {"league_id": args.league, "season": args.season, "through_week": args.through_week,
                  "projection_week": args.projection_week, "sources": sources, "scoring": scoring,
                  "historical_kicker_corrections": len(corrections),
                  "comparison_rows": comparisons, "actuals": sum(e["kind"] == "actual" for e in evidence),
                  "projections": sum(e["kind"] == "projection" for e in evidence),
                  "defense_actuals": sum(e["kind"] == "actual" and e["player_id"] in defenses for e in evidence),
                  "completed_defenses_by_week": coverage,
                  "max_absolute_score_error": max((abs(row["error"]) for row in comparisons), default=0),
                  "elapsed_ms": (time.perf_counter() - started) * 1000}
        atomic_json(args.output.with_suffix(".manifest.json"), report)
        if args.apply:
            current = json.loads(args.players.read_text())
            state = current.get("state", current)
            if state["revision"] != data.get("state", data)["revision"]:
                raise ValueError("League changed during fetch; retry refresh")
            config = dict(state["config"], scoring=scoring)
            actions = [{"action": "configure", "config": config}]
            for path in args.supplement + [args.output]:
                supplement = json.loads(path.read_text())
                actions.append({"action": "import", "players": supplement.get("players", []), "evidence": supplement["evidence"]})
                if supplement.get("rankings"):
                    actions.append({"action": "import_rankings", "rankings": supplement["rankings"]})
            request = {"id": str(uuid.uuid4()), "expected_revision": state["revision"], "effective_at": int(time.time()),
                       "source": "ESPN verified scoring refresh", "action": {"action": "batch", "actions": actions}}
            backup = args.players.with_name(f"{args.players.name}.before-espn-scoring-r{state['revision']}.json")
            if not backup.exists():
                atomic_bytes(backup, args.players.read_bytes())
            applied = subprocess.run([str(args.manager.resolve()), "--store", str(args.players), "--json", "apply", "-"],
                                     input=json.dumps(request), text=True, capture_output=True)
            if applied.returncode:
                raise ValueError(f"Local scoring transaction failed: {applied.stderr.strip()[:1000]}")
            report["applied_revision"] = json.loads(args.players.read_text())["state"]["revision"]
            atomic_json(args.output.with_suffix(".manifest.json"), report)
        print(json.dumps({key: value for key, value in report.items() if key not in {"sources", "scoring", "comparison_rows"}}))
    except (ValueError, KeyError, TypeError, OSError) as error:
        parser.exit(1, f"ESPN league statistics import failed: {error}\n")


if __name__ == "__main__":
    main()
