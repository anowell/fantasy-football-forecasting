#!/usr/bin/env python3
"""Import public FFToday season totals and the current published weekly projections."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
from html.parser import HTMLParser
import json
import math
from pathlib import Path
import re
import resource
import sys
import time
import unicodedata
import urllib.parse
import urllib.request

from import_nflverse import source as roster_source
from projection_refresh import withdrawals
from import_espn import EXACT_DEFENSE

BASE = "https://www.fftoday.com"
POSITIONS = {"QB": 10, "RB": 20, "WR": 30, "TE": 40, "K": 80, "DST": 99}
LEAGUE = "193033"
POSITION_TITLES = {"QB": "Quarterback", "RB": "Running Back", "WR": "Wide Receiver", "TE": "Tight End", "K": "Kicker", "DST": "Defense / Special Teams"}
TEAM_ALIASES = {"JAC": "JAX", "LA": "LAR", "WSH": "WAS"}
DEFENSE_TEAMS = dict(zip(
    "Arizona Cardinals|Atlanta Falcons|Baltimore Ravens|Buffalo Bills|Carolina Panthers|Chicago Bears|Cincinnati Bengals|Cleveland Browns|Dallas Cowboys|Denver Broncos|Detroit Lions|Green Bay Packers|Houston Texans|Indianapolis Colts|Jacksonville Jaguars|Kansas City Chiefs|Las Vegas Raiders|Los Angeles Chargers|Los Angeles Rams|Miami Dolphins|Minnesota Vikings|New England Patriots|New Orleans Saints|New York Giants|New York Jets|Philadelphia Eagles|Pittsburgh Steelers|San Francisco 49ers|Seattle Seahawks|Tampa Bay Buccaneers|Tennessee Titans|Washington Commanders".split("|"),
    "ARI ATL BAL BUF CAR CHI CIN CLE DAL DEN DET GB HOU IND JAX KC LV LAC LAR MIA MIN NE NO NYG NYJ PHI PIT SF SEA TB TEN WAS".split()))
FIELDS = {"payd": "passing_yards", "patd": "passing_tds", "paint": "interceptions",
          "ruyd": "rushing_yards", "rutd": "rushing_tds", "rec": "receptions",
          "reyd": "receiving_yards", "retd": "receiving_tds", "epm": "extra_points",
          "sack": "defensive_sacks", "fr": "defensive_fumble_recoveries",
          "intret": "defensive_interceptions", "deftd": "defensive_tds",
          "safety": "defensive_safeties", "kicktd": "return_tds"}
OFFENSE = set("passing_yards passing_tds interceptions rushing_yards rushing_tds receptions receiving_yards receiving_tds two_point_conversions fumbles_lost fumble_recovery_tds return_tds".split())
BONUSES = {f"{kind}_{threshold}_bonus_count" for kind, thresholds in
           [("passing", [300, 400]), ("rushing", [100, 200]), ("receiving", [100, 200])] for threshold in thresholds}
BONUSES |= {f"{kind}_long_td_count" for kind in ["passing", "rushing", "receiving"]}
KICKING = set("extra_points missed_extra_points field_goals_0_39 field_goals_40_49 field_goals_50_plus field_goals_50_59 field_goals_60_plus missed_field_goals".split())
DEFENSE = set("defensive_sacks defensive_fumble_recoveries defensive_interceptions defensive_tds defensive_safeties defensive_blocked_kicks return_tds".split())
DEFENSE |= {f"points_allowed_{band}" for band in ["0", "1_6", "7_13", "14_20", "21_27", "28_34", "35_plus"]}

DEFENSE |= set(EXACT_DEFENSE) | {"two_point_returns", "one_point_safeties"}


class ProjectionPage(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows, self.text, self.headers, self.links = [], [], [], []
        self.stack, self.cells, self.anchor = [], [], None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "tr":
            self.stack.append({"class": attrs.get("class", ""), "cells": []})
        elif tag == "td" and self.stack:
            cell = {"text": [], "links": [], "owner": self.stack[-1]}
            self.cells.append(cell)
            self.stack[-1]["cells"].append(cell)
        elif tag == "a":
            self.anchor = {"href": attrs.get("href", ""), "text": []}
            if self.cells:
                self.cells[-1]["links"].append(self.anchor)

    def handle_data(self, data):
        self.text.append(data)
        if self.cells:
            self.cells[-1]["text"].append(data)
        if self.anchor is not None:
            self.anchor["text"].append(data)

    def handle_endtag(self, tag):
        if tag == "a" and self.anchor is not None:
            self.links.append(self.anchor)
            self.anchor = None
        elif tag == "td" and self.cells:
            self.cells.pop()
        elif tag == "tr" and self.stack:
            row = self.stack.pop()
            if row["class"] == "tableclmhdr":
                self.headers = []
                for cell in row["cells"]:
                    keys = [urllib.parse.parse_qs(urllib.parse.urlsplit(link["href"]).query).get("order_by", [""])[0].lower() for link in cell["links"]]
                    self.headers.append(next((key for key in keys if key), ""))
            elif any("/stats/players" in link["href"] for cell in row["cells"] for link in cell["links"]):
                if len(row["cells"]) != len(self.headers):
                    raise ValueError("Projection table column count changed")
                self.rows.append({key: " ".join("".join(cell["text"]).split())
                                  for key, cell in zip(self.headers, row["cells"]) if key})


def parse_page(content, season, position, weekly):
    parser = ProjectionPage()
    parser.feed(content)
    text = " ".join(" ".join(parser.text).split())
    if f"{POSITION_TITLES[position]} Projections" not in text:
        raise ValueError(f"Wrong or missing {position} projection heading")
    pattern = r"(\d{4})\s+Week\s+(\d{1,2})\b" if weekly else r"Projections:\s*(\d{4})\s+Regular Season, Updated:\s*(\d{1,2}/\d{1,2}/\d{4})"
    heading = re.search(pattern, text)
    if not heading or int(heading[1]) != season:
        raise ValueError(f"Wrong or missing {season} {'weekly' if weekly else 'season'} projection heading")
    week = int(heading[2]) if weekly else None
    if weekly and not 1 <= week <= 22:
        raise ValueError("Invalid published projection week")
    updated = None if weekly else datetime.strptime(heading[2], "%m/%d/%Y").replace(tzinfo=timezone.utc).isoformat()
    if "FFToday Half-PPR Scoring" not in text:
        raise ValueError("Unexpected FFToday scoring profile")
    if not parser.rows and "No players" not in text and "No projections" not in text:
        raise ValueError(f"No projection rows found for {position}; refusing a silent empty import")
    next_page = next((link["href"] for link in parser.links if " ".join(link["text"]).strip() == "Next Page"), None)
    return parser.rows, {"week": week, "provider_updated_date": updated, "next_page": next_page}


def cached_page(cache, name, url, offline):
    manifest_path = cache / f"{name}.manifest.json"
    if offline:
        manifest = json.loads(manifest_path.read_text())
        if manifest["source_url"] != url:
            raise ValueError(f"Cached URL differs for {name}")
        content = (cache / manifest["file"]).read_bytes()
        if hashlib.sha256(content).hexdigest() != manifest["sha256"]:
            raise ValueError(f"Hash mismatch for cached {name}")
    else:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "fff projection importer", "Accept": "text/html"}), timeout=60) as response:
            content = response.read()
            provider_date = response.headers.get("Date")
        digest = hashlib.sha256(content).hexdigest()
        filename = f"{name}-{digest[:16]}.html"
        manifest = {"source_url": url, "retrieved_at": int(time.time()), "provider_date": provider_date,
                    "file": filename, "sha256": digest, "bytes": len(content)}
        (cache / filename).write_bytes(content)
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return content.decode("utf-8", errors="replace"), manifest


def normalized_name(name):
    text = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    text = re.sub(r"[^a-z0-9 ]", "", text)
    return " ".join(word for word in text.split() if word not in {"jr", "sr", "ii", "iii", "iv", "v"})


def team_name(team):
    return TEAM_ALIASES.get(team.upper(), team.upper())


def identities(players, roster_rows=()):
    result = {}
    for identity, player in players.items():
        team = team_name(player["nfl_team"])
        name = team if player["position"] == "DST" else normalized_name(player["name"])
        result.setdefault((name, team, player["position"]), []).append(identity)
    if roster_rows:
        latest = max(int(row["week"]) for row in roster_rows)
        for row in roster_rows:
            identity = row.get("gsis_id")
            if int(row["week"]) != latest or identity not in players:
                continue
            player = players[identity]
            team = team_name(player["nfl_team"])
            if team_name(row.get("team", "")) != team:
                continue
            for first in (row.get("first_name"), row.get("football_name")):
                if first and row.get("last_name"):
                    key = (normalized_name(f"{first} {row['last_name']}"), team, player["position"])
                    if identity not in result.setdefault(key, []):
                        result[key].append(identity)
    return result


def resolve(row, position, index):
    if position == "DST":
        team = DEFENSE_TEAMS.get(row.get("city", ""))
        name = team
    else:
        team = team_name(row.get("teamabb", ""))
        name = normalized_name(row.get("fname", row.get("lname", "")))
    matches = index.get((name, team, position), [])
    if len(matches) > 1:
        raise ValueError(f"Ambiguous canonical identity: {row}")
    return matches[0] if matches else None


def numeric(value):
    if value in (None, "", "—", "-", "N/A"):
        return None
    result = float(value.replace(",", ""))
    if not math.isfinite(result):
        raise ValueError(f"Invalid numeric projection: {value}")
    return result


def stat_line(row, position):
    stats = {field: numeric(row[key]) for key, field in FIELDS.items() if key in row}
    stats = {field: value for field, value in stats.items() if value is not None}
    if position == "K":
        for attempts, made, field in [("fga", "fgm", "missed_field_goals"), ("epa", "epm", "missed_extra_points")]:
            attempted, converted = numeric(row.get(attempts)), numeric(row.get(made))
            if attempted is not None and converted is not None:
                if attempted < converted:
                    raise ValueError(f"Projected {attempts} is below {made}")
                stats[field] = attempted - converted
    domain = KICKING if position == "K" else DEFENSE if position == "DST" else OFFENSE | BONUSES
    unavailable = sorted(domain - stats.keys())
    return stats, unavailable


def projection_evidence(identity, row, position, season, week, retrieved_at):
    stats, missing = stat_line(row, position)
    return {"player_id": identity, "season": season, "week": week,
            "kind": "projection", "source": "FFToday", "known_at": retrieved_at,
            "effective_at": retrieved_at, "points": None, "stats": stats,
            "unavailable_stats": sorted(set(missing) & BONUSES),
            "estimated_stats": sorted(set(missing) - BONUSES), "opportunity": None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", type=int, default=2026)
    parser.add_argument("--players", type=Path, default=Path("data/nflverse-import.json"))
    parser.add_argument("--previous-evidence", type=Path, help="Previous Database or import JSON for omitted-projection withdrawals; defaults to --players")
    parser.add_argument("--roster-cache", type=Path, default=Path("data/raw/nflverse"), help="Verified nflverse roster names for canonical nickname aliases")
    parser.add_argument("--cache", type=Path, default=Path("data/raw/fftoday"))
    parser.add_argument("--output", type=Path, default=Path("data/fftoday-import.json"))
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--reprocess-cached", action="store_true", help="Correct cached stat interpretation with a new known_at, preserving original effective_at")
    args = parser.parse_args()
    if args.reprocess_cached and not args.offline:
        parser.error("--reprocess-cached requires --offline")
    reprocessed_at = int(time.time()) if args.reprocess_cached else None
    if not 2000 <= args.season <= 2100:
        parser.error("season must be 2000..2100")
    started = time.perf_counter()
    args.cache.mkdir(parents=True, exist_ok=True)
    pool_raw = args.players.read_bytes()
    data = json.loads(pool_raw)
    pool = data.get("state", data)["players"]
    if not isinstance(pool, (dict, list)):
        raise ValueError("--players must contain canonical players")
    players = pool if isinstance(pool, dict) else {player["id"]: player for player in pool}
    if len(players) != len(pool):
        raise ValueError("Duplicate canonical player IDs")
    try:
        roster_rows, roster_manifest = roster_source(args.roster_cache, f"rosters-{args.season}", "", True)
    except FileNotFoundError:
        roster_rows, roster_manifest = [], None
    index = identities(players, roster_rows)
    evidence, manifests, unmatched, published, seen, scopes = [], [], [], [], set(), []
    missing = {}
    current_week = None
    for weekly in (False, True):
        for position, pos_id in POSITIONS.items():
            if weekly and position == "DST":
                continue
            endpoint = "playerwkproj.php" if weekly else "playerproj.php"
            url = f"{BASE}/rankings/{endpoint}?Season={args.season}&PosID={pos_id}&LeagueID={LEAGUE}"
            expected_week = None
            for page in range(50):
                content, manifest = cached_page(args.cache, f"{'weekly' if weekly else 'season'}-{args.season}-{position}-{page}", url, args.offline)
                rows, metadata = parse_page(content, args.season, position, weekly)
                if weekly:
                    if current_week is not None and metadata["week"] != current_week:
                        raise ValueError("Published week changed between positions; retry")
                    current_week = metadata["week"]
                manifest.update({key: value for key, value in metadata.items() if key != "next_page"})
                manifests.append(manifest)
                if page and expected_week != metadata["week"]:
                    raise ValueError("Published week changed during pagination; retry")
                expected_week = metadata["week"]
                for row in rows:
                    identity = resolve(row, position, index)
                    if identity is None:
                        unmatched.append({"position": position, "week": expected_week, "name": row.get("fname", row.get("city")), "team": row.get("teamabb")})
                        continue
                    key = (identity, expected_week)
                    if key in seen:
                        raise ValueError(f"Duplicate projection {key}")
                    seen.add(key)
                    entry = projection_evidence(identity, row, position, args.season, expected_week, manifest["retrieved_at"])
                    if reprocessed_at is not None:
                        entry["known_at"] = max(entry["known_at"], reprocessed_at)
                    missing.setdefault(position, set()).update(entry["estimated_stats"] + entry["unavailable_stats"])
                    evidence.append(entry)
                    published.append({"player_id": identity, "week": expected_week, "half_ppr_points": numeric(row.get("ffpts")), "reported_stats": row})
                if not metadata["next_page"]:
                    scopes.append({"weeks": [expected_week], "player_ids": {identity for identity, player in players.items() if player["position"] == position}, "known_at": manifest["retrieved_at"]})
                    break
                next_url = urllib.parse.urljoin(url, metadata["next_page"])
                parsed = urllib.parse.urlsplit(next_url)
                query = urllib.parse.parse_qs(parsed.query)
                if parsed.netloc != "www.fftoday.com" or parsed.path != f"/rankings/{endpoint}" or query.get("Season") != [str(args.season)] or query.get("PosID") != [str(pos_id)] or query.get("LeagueID") != [LEAGUE]:
                    raise ValueError("Unexpected pagination URL")
                url = next_url
            else:
                raise ValueError("Projection pagination exceeded 50 pages")
    if not evidence:
        raise ValueError("No canonical projections matched; nothing written")
    evidence.sort(key=lambda row: (row["player_id"], row["week"] or 0))
    removed = withdrawals(args.previous_evidence or args.players, evidence, "FFToday", args.season, scopes)
    output = {"players": [], "evidence": evidence + removed}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(output, separators=(",", ":"), allow_nan=False) + "\n").encode()
    args.output.write_bytes(raw)
    report = {"schema_version": 1, "importer": "fftoday-exact-coverage-v2", "reprocessed_at": reprocessed_at, "season": args.season, "sources": manifests,
              "canonical_pool_sha256": hashlib.sha256(pool_raw).hexdigest(), "roster_alias_manifest": roster_manifest,
              "native_scoring_review_urls": [f"{BASE}/myfftoday/reviewscoring.php?LeagueID={LEAGUE}&PosID={position}" for position in POSITIONS.values()],
              "evidence": len(evidence), "withdrawals": len(removed),
              "players": len({row["player_id"] for row in evidence}),
              "horizon_counts": dict(Counter("season" if row["week"] is None else f"week-{row['week']}" for row in evidence)),
              "missing_stats_by_position": {position: sorted(fields) for position, fields in missing.items()},
              "unmatched": unmatched, "published_half_ppr_points": published,
              "output_sha256": hashlib.sha256(raw).hexdigest(), "elapsed_ms": (time.perf_counter() - started) * 1000,
              "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024),
              "notes": ["Public FFToday Half-PPR projections. Published totals are archived for audit, not treated as league-scored points.",
                        "Season rows retain week=null; weekly rows retain the page's explicit current week. Season totals are never spread across weeks.",
                        "Knowledge and effective timestamps conservatively use retrieval time, not the season table's date-only update stamp.",
                        "Canonical identities require normalized exact name, team and position, including first-name/football-name aliases from verified nflverse roster metadata. Unmatched or ambiguous identities are never guessed.",
                        "Missing standard scoring categories are explicitly estimated_stats: their contributions are omitted, making totals labeled partial estimates. Missing bonuses remain unavailable_stats hard blocks; no counts are invented.",
                        "Kicking tables omit FG distance buckets. All distance buckets are explicitly estimated; no field goals are assigned invented distances. Native FGM totals remain in the audit rows.",
                        "Weekly D/ST numeric projections are not linked in the public weekly projection tables and are not imported.",
                        "Missing prior projections are withdrawn only within fully fetched position/horizon tables; weekly D/ST and other weeks remain outside the refresh scope.",
                        "Raw cache manifests retain source URLs, SHA-256, dates and byte lengths for offline reproduction."]}
    args.output.with_suffix(".manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({key: value for key, value in report.items() if key not in {"sources", "published_half_ppr_points", "unmatched"}}, indent=2))


if __name__ == "__main__":
    main()
