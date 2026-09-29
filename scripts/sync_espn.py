#!/usr/bin/env python3
"""Read ESPN rosters/settings/matchups; preview or atomically apply roster changes to the local app."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

from import_espn import BASE, cached_json, crosswalk
from import_nflverse import source as roster_source
from espn_scoring import audit_scoring

VIEWS = ("mTeam", "mRoster", "mSettings", "mMatchup", "mStandings")
SLOTS = {0: "QB", 2: "RB", 3: "RB/WR", 4: "WR", 5: "WR/TE", 6: "TE",
         7: "OP", 16: "DST", 17: "K", 20: "BE", 21: "IR", 23: "FLEX"}
SLOT_POSITIONS = {0: {"QB"}, 2: {"RB"}, 3: {"RB", "WR"}, 4: {"WR"}, 5: {"WR", "TE"},
                  6: {"TE"}, 7: {"QB", "RB", "WR", "TE"}, 16: {"DST"}, 17: {"K"}, 23: {"RB", "WR", "TE"}}
MAX_BYTES = 20_000_000


def integer(value, label, minimum=0):
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"Invalid {label}")
    return value


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def credentials(env_file):
    values = {}
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            match = re.fullmatch(r"\s*(?:export\s+)?(ESPN_SWID|ESPN_S2)\s*=\s*(.*?)\s*", line)
            if match:
                value = match[2]
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]
                values[match[1]] = value
    values.update({key: os.environ[key] for key in ("ESPN_SWID", "ESPN_S2") if key in os.environ and key not in values})
    swid, s2 = values.get("ESPN_SWID", ""), values.get("ESPN_S2", "")
    if bool(swid) != bool(s2):
        raise ValueError("Set both ESPN_SWID and ESPN_S2 in the local .env or environment")
    for value in (swid, s2):
        if any(ord(char) < 33 or ord(char) > 126 or char == ";" for char in value):
            raise ValueError("Invalid ESPN cookie characters")
    return f"SWID={swid}; espn_s2={s2}" if swid else None


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("ESPN redirected the request; credentials were not forwarded")


def fetch(league_id, season, cookie=None, opener=None):
    url = f"{BASE}/{season}/segments/0/leagues/{league_id}?" + "&".join(f"view={view}" for view in VIEWS)
    headers = {"Accept": "application/json"}
    if cookie:
        headers["Cookie"] = cookie
    request = urllib.request.Request(url, headers=headers, method="GET")
    opener = opener or urllib.request.build_opener(NoRedirect())
    started = time.perf_counter()
    try:
        with opener.open(request, timeout=30) as response:
            raw = response.read(MAX_BYTES + 1)
            content_type = response.headers.get("Content-Type", "")
            provider_date, etag = response.headers.get("Date"), response.headers.get("ETag")
    except urllib.error.HTTPError as error:
        if error.code in (401, 403):
            raise ValueError("ESPN needs authentication: save ESPN_SWID and ESPN_S2 locally, then retry") from None
        raise ValueError(f"ESPN returned HTTP {error.code}; previous snapshot retained") from None
    except urllib.error.URLError:
        raise ValueError("ESPN network request failed; previous snapshot retained") from None
    if len(raw) > MAX_BYTES or "json" not in content_type.lower():
        raise ValueError("ESPN response is too large or is not JSON; previous snapshot retained")
    try:
        payload = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise ValueError("ESPN returned invalid JSON; previous snapshot retained") from None
    manifest = {"url": url, "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw),
                "observed_at": int(time.time()), "provider_date": provider_date, "etag": etag,
                "elapsed_ms": (time.perf_counter() - started) * 1000}
    return payload, raw, manifest


def normalize(payload, identities, players, league_id, season, my_team_id, team_map=None):
    if not isinstance(payload, dict) or payload.get("id") != league_id or payload.get("seasonId") != season:
        raise ValueError("ESPN league or season mismatch")
    week = integer(payload.get("scoringPeriodId"), "scoring period", 1)
    period = integer(payload.get("status", {}).get("currentMatchupPeriod"), "matchup period", 1)
    settings = payload.get("settings")
    if not isinstance(settings, dict):
        raise ValueError("Missing league settings")
    count = integer(settings.get("size"), "league team count", 2)
    slots = settings.get("rosterSettings", {}).get("lineupSlotCounts")
    if not isinstance(slots, dict) or not slots:
        raise ValueError("Missing lineup slot settings")
    slot_counts = {}
    for key, value in slots.items():
        if not isinstance(key, str) or not key.isdecimal():
            raise ValueError("Invalid lineup slot ID")
        slot_counts[int(key)] = integer(value, "lineup slot count")
        if value and int(key) not in SLOTS:
            raise ValueError(f"Unsupported active ESPN slot {key}")
    if not isinstance(settings.get("scoringSettings", {}).get("scoringItems"), list):
        raise ValueError("Missing scoring settings")
    source_teams = payload.get("teams")
    if not isinstance(source_teams, list) or len(source_teams) != count:
        raise ValueError("Incomplete league team coverage")
    team_ids = [integer(team.get("id"), "team ID", 1) for team in source_teams]
    if len(set(team_ids)) != count or my_team_id not in team_ids:
        raise ValueError("Duplicate team IDs or selected team missing")
    mapping = {identity: ("me" if identity == my_team_id else f"espn-{identity}") for identity in team_ids}
    for key, value in (team_map or {}).items():
        if not str(key).isdecimal() or int(key) not in mapping or not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", value):
            raise ValueError("Invalid explicit team mapping")
        mapping[int(key)] = value
    if len(set(mapping.values())) != count:
        raise ValueError("Team mapping is not one-to-one")
    teams, rosters, owned, unmapped = [], [], set(), []
    for team in sorted(source_teams, key=lambda item: item["id"]):
        identity, used = team["id"], Counter()
        name = team.get("name") or " ".join(filter(None, [team.get("location"), team.get("nickname")]))
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"Missing team name for ESPN team {identity}")
        teams.append({"id": mapping[identity], "name": name, "espn_team_id": identity})
        entries = team.get("roster", {}).get("entries")
        if not isinstance(entries, list):
            raise ValueError(f"Missing roster for ESPN team {identity}")
        normalized = []
        for entry in entries:
            espn_id = entry.get("playerId")
            if isinstance(espn_id, bool) or not isinstance(espn_id, int) or espn_id == 0:
                raise ValueError("Invalid ESPN player ID")
            player = entry.get("playerPoolEntry", {}).get("player", {})
            if player.get("id") != espn_id:
                raise ValueError(f"Embedded player identity mismatch for {espn_id}")
            canonical = identities.get(espn_id)
            if canonical is None or canonical not in players:
                unmapped.append({"espn_player_id": espn_id, "name": player.get("fullName"), "team_id": identity})
                continue
            if canonical in owned:
                raise ValueError(f"Duplicate player ownership: {canonical}")
            owned.add(canonical)
            slot = integer(entry.get("lineupSlotId"), "roster slot")
            if slot not in SLOTS or slot_counts.get(slot, 0) == 0:
                raise ValueError(f"Unsupported or unconfigured roster slot {slot}")
            eligible = player.get("eligibleSlots")
            if not isinstance(eligible, list) or any(isinstance(x, bool) or not isinstance(x, int) for x in eligible):
                raise ValueError(f"Missing eligible slots for {espn_id}")
            if slot not in (20, 21) and slot not in eligible:
                raise ValueError(f"Ineligible starter slot for {espn_id}")
            used[slot] += 1
            if used[slot] > slot_counts[slot]:
                raise ValueError(f"ESPN team {identity} exceeds slot {slot} capacity")
            normalized.append({"player_id": canonical, "team_id": mapping[identity],
                               "espn_player_id": espn_id, "espn_lineup_slot_id": slot,
                               "status": "bench" if slot == 20 else "reserve" if slot == 21 else "starter",
                               "eligible_slot_ids": sorted(set(eligible))})
        assigned = Counter()
        for entry in sorted(normalized, key=lambda item: item["player_id"]):
            slot = entry["espn_lineup_slot_id"]
            assigned[slot] += 1
            entry["slot"] = f"espn-{slot}-{assigned[slot]}" if entry["status"] == "starter" else None
            rosters.append(entry)
    if unmapped:
        raise ValueError("Unmapped ESPN roster players; refresh canonical crosswalk before syncing: "
                         + json.dumps(unmapped, separators=(",", ":")))
    if not rosters:
        raise ValueError("ESPN returned no rostered players; refusing an empty league snapshot")
    schedule = payload.get("schedule")
    if not isinstance(schedule, list) or not schedule:
        raise ValueError("Missing league matchups")
    matchups, seen, matched_teams = [], set(), set()
    for match in schedule:
        if match.get("matchupPeriodId") != period:
            continue
        match_id = integer(match.get("id"), "matchup ID")
        if match_id in seen:
            raise ValueError("Duplicate matchup ID")
        seen.add(match_id)
        normalized = {"id": match_id, "matchup_period_id": integer(match.get("matchupPeriodId"), "matchup period", 1)}
        for side in ("home", "away"):
            source = match.get(side)
            if source is None:
                normalized[side] = None
                continue
            if source.get("teamId") not in mapping:
                raise ValueError("Matchup references an unknown team")
            if source["teamId"] in matched_teams:
                raise ValueError("Team appears in multiple current matchups")
            matched_teams.add(source["teamId"])
            normalized[side] = {"team_id": mapping[source["teamId"]], "total_points": source.get("totalPoints"),
                                "points_by_scoring_period": source.get("pointsByScoringPeriod")}
        if normalized["home"] is None and normalized["away"] is None:
            raise ValueError("Matchup has no teams")
        matchups.append(normalized)
    if matched_teams != set(team_ids):
        raise ValueError("Incomplete current matchup coverage")
    snapshot = {"schema_version": 1, "provider": "espn", "league_id": league_id, "season": season,
                "scoring_period_id": week, "matchup_period_id": period, "my_team": mapping[my_team_id],
                "teams": teams, "rosters": rosters,
                "settings": {key: settings[key] for key in ("name", "size", "rosterSettings", "scoringSettings",
                    "scheduleSettings", "acquisitionSettings", "tradeSettings") if key in settings},
                "matchups": sorted(matchups, key=lambda item: item["id"])}
    snapshot["semantic_sha256"] = digest(snapshot)
    return snapshot


def reconciliation(snapshot, state):
    config = state["config"]
    if config["season"] != snapshot["season"]:
        raise ValueError("Local and ESPN seasons differ")
    local_teams = {team["id"] for team in config["teams"]}
    if local_teams != {team["id"] for team in snapshot["teams"]}:
        raise ValueError("ESPN teams do not match local teams; supply a reviewed bijective --team-map")
    if config.get("my_team") != snapshot["my_team"]:
        raise ValueError("ESPN selected team does not match the local selected team")
    slots, available = {}, list(config["starters"])
    for key, count in sorted(snapshot["settings"]["rosterSettings"]["lineupSlotCounts"].items(), key=lambda item: int(item[0])):
        provider_slot = int(key)
        if provider_slot in (20, 21) or count == 0:
            continue
        matches = [slot for slot in available if set(slot["positions"]) == SLOT_POSITIONS[provider_slot]]
        if len(matches) < count:
            raise ValueError(f"Local starting slots do not match ESPN slot {provider_slot}")
        for index, slot in enumerate(matches[:count], 1):
            slots[f"espn-{provider_slot}-{index}"] = slot["id"]
            available.remove(slot)
    if available:
        raise ValueError("Local starting slots exceed ESPN settings")
    if config["bench_slots"] != snapshot["settings"]["rosterSettings"]["lineupSlotCounts"].get("20", 0):
        raise ValueError("Local bench capacity differs from ESPN settings")
    if config.get("reserve_slots", 0) != snapshot["settings"]["rosterSettings"]["lineupSlotCounts"].get("21", 0):
        raise ValueError("Local reserve capacity differs from ESPN settings")
    desired = {entry["player_id"]: {"player_id": entry["player_id"], "team_id": entry["team_id"],
                                   "slot": slots.get(entry["slot"]), "reserve": entry["status"] == "reserve"}
               for entry in snapshot["rosters"]}
    current = {entry["player_id"]: entry for entry in state["rosters"]}
    drops, adds, reserves, moves = [], [], [], []
    for identity, entry in sorted(current.items()):
        if identity not in desired or entry["team_id"] != desired[identity]["team_id"]:
            drops.append({"action": "drop", "team": entry["team_id"], "player": identity})
    for identity, entry in sorted(desired.items()):
        before = current.get(identity)
        if before is None or before["team_id"] != entry["team_id"]:
            adds.append({"action": "add", "team": entry["team_id"], "player": identity,
                         "slot": entry["slot"], "source": "ESPN roster observation"})
            if entry["reserve"]:
                reserves.append({"action": "set_reserve", "team": entry["team_id"], "player": identity, "reserve": True})
        else:
            was_reserved = before.get("reserve", False)
            if was_reserved != entry["reserve"]:
                reserves.append({"action": "set_reserve", "team": entry["team_id"], "player": identity, "reserve": entry["reserve"]})
            if not entry["reserve"] and before.get("slot") != entry["slot"]:
                moves.append({"action": "set_slot", "team": entry["team_id"], "player": identity, "slot": entry["slot"]})
    actions = drops + adds + reserves + moves
    if len(actions) > 100:
        raise ValueError("Roster sync exceeds the atomic 100-operation batch limit; nothing applied")
    return {"id": "espn-sync-" + digest({"snapshot": snapshot["semantic_sha256"],
                                        "observed_at": snapshot["observed_at"], "revision": state["revision"]}),
            "expected_revision": state["revision"], "effective_at": snapshot["observed_at"],
            "source": "ESPN roster sync", "reason": "Observed ownership and submitted lineup; acquisition times of additions are observation times",
            "action": {"action": "batch", "actions": actions}}


def local_api(base, path, body=None):
    parsed = urllib.parse.urlsplit(base)
    if parsed.scheme != "http" or parsed.hostname not in ("localhost", "127.0.0.1", "::1") or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        raise ValueError("--api-url must be a local HTTP server origin")
    data = json.dumps(body, allow_nan=False).encode() if body is not None else None
    request = urllib.request.Request(base.rstrip("/") + path, data=data,
                                     headers={"Content-Type": "application/json"}, method="POST" if data else "GET")
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise ValueError(f"Local app returned HTTP {error.code}; refresh and review the sync again") from None
    except urllib.error.URLError:
        raise ValueError("Local app is unavailable; start the API before applying") from None


def atomic_bytes(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def atomic_json(path, value):
    atomic_bytes(path, (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n").encode())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--league", type=int, default=1035376435)
    parser.add_argument("--season", type=int, default=2026)
    parser.add_argument("--team", type=int, default=3)
    parser.add_argument("--team-map", type=Path, help='JSON object mapping ESPN IDs to local team IDs, e.g. {"3":"me"}')
    parser.add_argument("--players", type=Path, default=Path("data/league.json"))
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--roster-cache", type=Path, default=Path("data/raw/nflverse"))
    parser.add_argument("--espn-cache", type=Path, default=Path("data/raw/espn"))
    parser.add_argument("--cache", type=Path, default=Path("data/raw/espn-league"))
    parser.add_argument("--output", type=Path, default=Path("data/espn-league-snapshot.json"))
    parser.add_argument("--offline", action="store_true", help="Replay the last fetched response and verify its hash")
    parser.add_argument("--apply", action="store_true", help="Atomically reconcile the validated snapshot through the local API")
    parser.add_argument("--api-url", default="http://127.0.0.1:3001")
    parser.add_argument("--command-output", type=Path, help="Write a reviewed local batch command without applying it")
    args = parser.parse_args()
    if args.league <= 0 or args.team <= 0 or not 2000 <= args.season <= 2100:
        parser.error("Invalid league, team, or season")
    if args.offline and args.apply:
        parser.error("Offline observations cannot overwrite current rosters")
    started = time.perf_counter()
    try:
        manifest_path = args.cache / f"{args.league}-{args.season}.manifest.json"
        if args.offline:
            manifest = json.loads(manifest_path.read_text())
            raw = (args.cache / manifest["file"]).read_bytes()
            if hashlib.sha256(raw).hexdigest() != manifest["sha256"]:
                raise ValueError("Cached league response hash mismatch")
            payload = json.loads(raw)
        else:
            payload, raw, manifest = fetch(args.league, args.season, credentials(args.env_file))
            args.cache.mkdir(parents=True, exist_ok=True)
            manifest["file"] = f"{args.league}-{args.season}-{manifest['sha256']}.json"
            atomic_bytes(args.cache / manifest["file"], raw)
            atomic_json(manifest_path, manifest)
        pool_raw = args.players.read_bytes()
        data = json.loads(pool_raw)
        players = data.get("state", data)["players"]
        if isinstance(players, list):
            players = {player["id"]: player for player in players}
        rows, roster_manifest = roster_source(args.roster_cache, f"rosters-{args.season}", "", True)
        settings, team_manifest = cached_json(args.espn_cache, f"teams-{args.season}",
            f"{BASE}/{args.season}?view=proTeamSchedules", None, True)
        identities = crosswalk(rows, players, settings["settings"]["proTeams"])
        team_map = json.loads(args.team_map.read_text()) if args.team_map else None
        if team_map is not None and not isinstance(team_map, dict):
            raise ValueError("--team-map must contain a JSON object")
        snapshot = normalize(payload, identities, players, args.league, args.season, args.team, team_map)
        snapshot["observed_at"] = manifest["observed_at"]
        snapshot["source"] = manifest
        snapshot["crosswalk"] = {"roster_sha256": roster_manifest["sha256"], "teams_sha256": team_manifest["sha256"],
                                 "canonical_pool_sha256": hashlib.sha256(pool_raw).hexdigest()}
        previous = json.loads(args.output.read_text()) if args.output.exists() else {}
        unchanged = previous.get("semantic_sha256") == snapshot["semantic_sha256"]
        atomic_json(args.output, snapshot)
        status = "unchanged" if unchanged else "ready_for_review"
        changes, revision = None, None
        state = data.get("state", data)
        if args.apply or args.command_output:
            state = local_api(args.api_url, "/api/snapshot") if args.apply else data.get("state", data)
            command = reconciliation(snapshot, state)
            changes = len(command["action"]["actions"])
            if args.command_output:
                atomic_json(args.command_output, command if changes else None)
            if args.apply:
                result = local_api(args.api_url, "/api/commands", command) if changes else state
                revision = result["revision"]
                status = "synced" if changes else "unchanged"
        scoring = audit_scoring(state["config"], snapshot)
        print(json.dumps({"status": status, "output": str(args.output), "changes": changes, "revision": revision,
                          "teams": len(snapshot["teams"]), "roster_entries": len(snapshot["rosters"]),
                          "scoring_period_id": snapshot["scoring_period_id"], "scoring": scoring,
                          "warnings": scoring["warnings"],
                          "observed_at": snapshot["observed_at"], "elapsed_ms": (time.perf_counter() - started) * 1000,
                          "max_rss": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}))
    except (ValueError, KeyError, TypeError, AttributeError, OSError) as error:
        message = str(error)
        print(json.dumps({"status": "needs_auth" if "authentication" in message else "failed", "message": message}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
