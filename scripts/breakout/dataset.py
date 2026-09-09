#!/usr/bin/env python3
"""Reproduce lagged nflverse breakout cohorts without selecting on future survival."""

import argparse
import hashlib
import json
import resource
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

BASE = "https://github.com/nflverse/nflverse-data/releases/download"
POSITIONS = ["QB", "RB", "WR", "TE"]
PRIMARY = {"QB": 12, "RB": 24, "WR": 24, "TE": 12}
SHALLOW = {"QB": 4, "RB": 12, "WR": 12, "TE": 4}
SUMS = [
    "fantasy_points_ppr",
    "targets",
    "carries",
    "attempts",
    "sacks_suffered",
    "receptions",
    "receiving_yards",
    "rushing_yards",
    "passing_yards",
    "receiving_tds",
    "rushing_tds",
    "passing_tds",
    "receiving_air_yards",
    "passing_epa",
    "rushing_epa",
    "receiving_epa",
]


def source(cache, folder, name, offline=False):
    """Reuse immutable hashed snapshots unless a new cache directory is supplied."""
    manifest_path = cache / f"{name}.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        content = (cache / manifest["file"]).read_bytes()
        if hashlib.sha256(content).hexdigest() != manifest["sha256"]:
            raise ValueError(f"Hash mismatch: {name}")
    else:
        if offline:
            raise FileNotFoundError(manifest_path)
        url = f"{BASE}/{folder}/{name}.parquet"
        for attempt in range(3):
            try:
                with urllib.request.urlopen(url, timeout=90) as response:
                    content = response.read()
                    modified = response.headers.get("Last-Modified")
                break
            except OSError:
                if attempt == 2:
                    raise
                time.sleep(attempt + 1)
        digest = hashlib.sha256(content).hexdigest()
        filename = f"{name}-{digest[:16]}.parquet"
        (cache / filename).write_bytes(content)
        manifest = {
            "url": url,
            "retrieved_at": datetime.now(timezone.utc).isoformat(),
            "provider_last_modified": modified,
            "sha256": digest,
            "file": filename,
            "bytes": len(content),
        }
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    columns = None
    if folder == "stats_player":
        columns = [
            "player_id",
            "player_display_name",
            "position",
            "season",
            "week",
            "season_type",
            "game_id",
            "team",
            "opponent_team",
        ] + SUMS
    return pd.read_parquet(cache / manifest["file"], columns=columns), manifest


def augment_participation(weekly, snaps, players):
    """Recover zero-stat played games from positive snap counts, using immutable IDs."""
    ids = players[["gsis_id", "pfr_id"]].dropna().drop_duplicates()
    if ids.pfr_id.duplicated().any():
        raise ValueError("Ambiguous pfr_id mapping")
    snaps = snaps[snaps.game_type == "REG"].copy()
    snaps["position"] = snaps.position.replace({"FB": "RB", "HB": "RB"})
    snaps = snaps[snaps[["offense_snaps", "defense_snaps", "st_snaps"]].sum(axis=1) > 0]
    snaps = snaps.merge(
        ids,
        left_on="pfr_player_id",
        right_on="pfr_id",
        how="left",
        validate="many_to_one",
    )

    # Initials tolerate provider name variants; require unique same-season/team matches.
    def name_key(series):
        words = series.str.lower().str.replace(r"[^a-z ]", "", regex=True).str.split()
        return words.str[0].str[0] + " " + words.str[-1]

    absent_ids = snaps[snaps.gsis_id.isna() & snaps.position.isin(POSITIONS)].copy()
    absent_ids["name_key"] = name_key(absent_ids.player)
    candidates = (
        weekly[["player_id", "player_display_name", "season", "team", "position"]]
        .drop_duplicates()
        .copy()
    )
    candidates["name_key"] = name_key(candidates.player_display_name)
    matches = absent_ids.merge(candidates, on=["name_key", "season", "team"])
    crosswalk = matches[["pfr_player_id", "player_id"]].drop_duplicates()
    crosswalk = crosswalk[~crosswalk.pfr_player_id.duplicated(keep=False)]
    repaired = crosswalk.set_index("pfr_player_id").player_id
    snaps["gsis_id"] = snaps.gsis_id.fillna(snaps.pfr_player_id.map(repaired))
    missing = snaps[snaps.gsis_id.isna() & snaps.position.isin(POSITIONS)][
        ["pfr_player_id", "player"]
    ].drop_duplicates()
    if len(missing):
        raise ValueError(
            f"Unresolved fantasy snap IDs: {missing.to_dict(orient='records')}"
        )
    snaps = snaps.dropna(subset=["gsis_id"]).rename(columns={"gsis_id": "player_id"})
    keys = ["player_id", "season", "week"]
    fantasy_stat_ids = weekly.loc[weekly.position.isin(POSITIONS), "player_id"]
    snaps = snaps[
        snaps.position.isin(POSITIONS) | snaps.player_id.isin(fantasy_stat_ids)
    ]
    if snaps.duplicated(keys).any():
        raise ValueError("Duplicate snap player-week")
    weekly = weekly.merge(
        snaps[keys + ["offense_snaps", "offense_pct", "position"]].rename(
            columns={"position": "snap_position"}
        ),
        on=keys,
        how="left",
        validate="one_to_one",
    )
    corrected_positions = int(
        (weekly.snap_position.notna() & (weekly.position != weekly.snap_position)).sum()
    )
    weekly["position"] = weekly.snap_position.fillna(weekly.position)
    absent = snaps.merge(weekly[keys], on=keys, how="left", indicator=True)
    absent = absent[absent._merge == "left_only"].drop(columns="_merge")
    absent = absent[(absent.offense_snaps > 0) & absent.position.isin(POSITIONS)]
    additions = absent[
        keys + ["team", "position", "game_id", "offense_snaps", "offense_pct"]
    ].copy()
    additions["player_display_name"] = absent.player
    additions["season_type"] = "REG"
    additions[SUMS] = 0.0
    weekly["snap_only_appearance"] = False
    additions["snap_only_appearance"] = True
    weekly = pd.concat([weekly, additions], ignore_index=True).sort_values(keys)
    return weekly, {
        "added_zero_stat_player_weeks": len(additions),
        "historical_position_corrections": corrected_positions,
        "unmapped_snap_players": missing.to_dict("records"),
        "repaired_id_crosswalk": crosswalk.to_dict("records"),
    }


def season_table(weekly, players):
    keys = ["player_id", "season"]
    team_totals = weekly.groupby(["season", "team"])[
        ["targets", "carries", "attempts"]
    ].sum()
    team_totals["opportunities"] = team_totals.targets + team_totals.carries
    w = weekly[weekly.position.isin(POSITIONS)].copy().sort_values(keys + ["week"])
    w["opportunities"] = w.targets + w.carries
    w["dropbacks"] = w.attempts + w.sacks_suffered  # excludes scrambles; explicit proxy
    w["played_offense"] = (w.offense_snaps > 0) | w.offense_snaps.isna()
    w["game_number"] = w.groupby(keys).played_offense.cumsum()
    w["season_games"] = w.groupby(keys).played_offense.transform("sum")
    last = w.groupby(keys).tail(1).set_index(keys)
    result = w.groupby(keys)[
        SUMS + ["opportunities", "dropbacks", "offense_snaps"]
    ].sum(min_count=1)
    result = result.rename(columns={"fantasy_points_ppr": "points"})
    result["games"] = w.groupby(keys).played_offense.sum()
    result["snap_covered_games"] = w[w.offense_snaps > 0].groupby(keys).size()
    result["snap_covered_games"] = result.snap_covered_games.fillna(0)
    result["game_count_fallbacks"] = w[w.offense_snaps.isna()].groupby(keys).size()
    result["game_count_fallbacks"] = result.game_count_fallbacks.fillna(0)
    result["stat_games"] = w[~w.snap_only_appearance].groupby(keys).size()
    result["name"] = last.player_display_name
    result["position"] = last.position
    result["team"] = last.team
    result["ppg"] = result.points / result.games
    for label, mask in [
        ("first6", w.game_number <= 6),
        ("last6", w.game_number > w.season_games - 6),
    ]:
        split = (
            w[mask & (w.season_games >= 12) & w.played_offense]
            .groupby(keys)[
                [
                    "fantasy_points_ppr",
                    "opportunities",
                    "targets",
                    "carries",
                    "dropbacks",
                ]
            ]
            .mean()
        )
        for col in split:
            name = "ppg" if col == "fantasy_points_ppr" else f"{col}_pg"
            result[f"{label}_{name}"] = split[col]
    for name in ["ppg", "opportunities_pg", "targets_pg", "carries_pg", "dropbacks_pg"]:
        result[f"trend_{name}"] = result[f"last6_{name}"] - result[f"first6_{name}"]
    # Weight full-season team denominators so traded-player shares stay comparable.
    game_teams = (
        w.groupby(keys + ["team"]).size().rename("team_appearances").reset_index()
    )
    game_teams = game_teams.merge(
        team_totals.reset_index(), on=["season", "team"], validate="many_to_one"
    )
    for stat, label in [
        ("targets", "target"),
        ("carries", "carry"),
        ("opportunities", "opportunity"),
        ("attempts", "attempt"),
    ]:
        game_teams["weighted"] = game_teams[stat] * game_teams.team_appearances
        denominator = game_teams.groupby(keys).weighted.sum() / w.groupby(keys).size()
        result[f"{label}_share"] = result[stat] / denominator.replace(0, np.nan)
    result = result[result.games > 0]
    result = result.reset_index().sort_values(
        ["season", "position", "points", "player_id"],
        ascending=[True, True, False, True],
    )
    # Stable player_id tie-break produces exactly N finishers, even at the boundary.
    result["rank"] = result.groupby(["season", "position"]).cumcount() + 1
    metadata = players[
        [
            "gsis_id",
            "birth_date",
            "rookie_season",
            "draft_year",
            "draft_round",
            "draft_pick",
        ]
    ].rename(columns={"gsis_id": "player_id"})
    metadata = metadata.dropna(subset=["player_id"])
    if metadata.player_id.duplicated().any():
        raise ValueError("Duplicate player metadata IDs")
    result = result.merge(metadata, on="player_id", how="left", validate="many_to_one")
    result = result.sort_values(["player_id", "season"]).reset_index(drop=True)
    result["first_stat_season"] = result.groupby("player_id").season.transform("min")
    result["rookie_season"] = result.rookie_season.fillna(result.draft_year).fillna(
        result.first_stat_season
    )
    result["prior_peak_points"] = result.groupby("player_id").points.cummax()
    # Peak PPG requires eight played games; prevents one-appearance career peaks.
    result["qualified_ppg"] = result.ppg.where(result.games >= 8)
    result["prior_peak_ppg"] = result.groupby("player_id").qualified_ppg.cummax()
    result["prior_peak_ppg"] = result.groupby("player_id").prior_peak_ppg.ffill()
    result["prior_peak_rank"] = result.groupby(["player_id", "position"])[
        "rank"
    ].cummin()
    result["career_history_left_censored"] = result.rookie_season < result.season.min()
    return result


def build_cohorts(seasons, first=2016, last=2025, outcomes=True):
    lag = seasons[
        seasons.season.between(first - 1, last - 1) & (seasons.games >= 4)
    ].copy()
    lag = lag.rename(
        columns={
            c: f"lag_{c}" for c in lag if c not in ["player_id", "name", "position"]
        }
    )
    lag["target_season"] = lag.lag_season + 1
    lag["lag_age"] = (
        pd.to_datetime(lag.target_season.astype(str) + "-09-01")
        - pd.to_datetime(lag.lag_birth_date)
    ).dt.days / 365.2425
    lag["lag_career_season"] = lag.target_season - lag.lag_rookie_season + 1
    lag["lag_primary_elite"] = lag.lag_rank <= lag.position.map(PRIMARY)
    lag["lag_shallow_elite"] = lag.lag_rank <= lag.position.map(SHALLOW)
    if outcomes:
        targets = seasons[
            ["player_id", "season", "position", "points", "games", "ppg", "rank"]
        ].rename(
            columns={
                c: f"target_{c}"
                for c in ["season", "position", "points", "games", "ppg", "rank"]
            }
        )
        lag = lag.merge(
            targets,
            on=["player_id", "target_season"],
            how="left",
            validate="one_to_one",
        )
        lag["target_observed"] = lag.target_games.notna()
        lag["target_position_changed"] = lag.target_position.notna() & (
            lag.position != lag.target_position
        )
        lag[["target_points", "target_games", "target_ppg"]] = lag[
            ["target_points", "target_games", "target_ppg"]
        ].fillna(0)
        lag["target_transition_elite"] = lag.target_position_changed & (
            lag.target_rank <= lag.target_position.map(PRIMARY)
        )
        lag["target_breakout"] = (
            (~lag.lag_primary_elite)
            & (~lag.target_position_changed)
            & (lag.target_rank <= lag.position.map(PRIMARY))
        )
        lag["target_shallow_breakout"] = (
            (~lag.lag_shallow_elite)
            & (~lag.target_position_changed)
            & (lag.target_rank <= lag.position.map(SHALLOW))
        )
        lag["target_ppg_gain"] = (
            (lag.target_games >= 8)
            & (lag.target_ppg >= 1.2 * lag.lag_ppg)
            & (lag.target_ppg - lag.lag_ppg >= 3)
        )
        lag["target_elite_retention"] = (
            lag.lag_primary_elite
            & (~lag.target_position_changed)
            & (lag.target_rank <= lag.position.map(PRIMARY))
        )
    return lag.sort_values(["target_season", "position", "player_id"]).reset_index(
        drop=True
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=Path("data/raw/breakouts"))
    parser.add_argument("--output", type=Path, default=Path("data/research/breakouts"))
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    started = time.perf_counter()
    args.cache.mkdir(parents=True, exist_ok=True)
    args.output.mkdir(parents=True, exist_ok=True)
    specs = (
        [("players", "players")]
        + [("stats_player", f"stats_player_week_{y}") for y in range(1999, 2026)]
        + [("snap_counts", f"snap_counts_{y}") for y in range(2012, 2026)]
    )
    with ThreadPoolExecutor(max_workers=3) as pool:
        loaded = list(
            pool.map(lambda pair: source(args.cache, *pair, args.offline), specs)
        )
    players = loaded[0][0]
    keep = [
        "player_id",
        "player_display_name",
        "position",
        "season",
        "week",
        "season_type",
        "game_id",
        "team",
        "opponent_team",
    ] + SUMS
    weekly = pd.concat([v[0][keep] for v in loaded[1:28]], ignore_index=True)
    weekly = weekly[weekly.season_type == "REG"].copy()
    if weekly.duplicated(["player_id", "season", "week"]).any():
        raise ValueError("Duplicate weekly stats")
    weekly, participation = augment_participation(
        weekly, pd.concat([v[0] for v in loaded[28:]], ignore_index=True), players
    )
    seasons = season_table(weekly, players)
    cohorts = build_cohorts(seasons)
    candidates = build_cohorts(seasons, 2026, 2026, outcomes=False)
    outputs = {
        "weekly": weekly,
        "player_seasons": seasons,
        "cohorts": cohorts,
        "candidates_2026": candidates,
    }
    hashes = {}
    for name, frame in outputs.items():
        path = args.output / f"{name}.parquet"
        frame.to_parquet(path, index=False)
        hashes[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    cohorts.to_csv(args.output / "cohorts.csv", index=False)
    report = {
        "schema_version": 1,
        "sources": [v[1] for v in loaded],
        "outputs_sha256": hashes,
        "elapsed_seconds": time.perf_counter() - started,
        "peak_rss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        / (1024**2 if sys.platform == "darwin" else 1024),
        "rows": {k: len(v) for k, v in outputs.items()},
        "participation": participation,
        "cohort_counts": cohorts.groupby(["target_season", "position"])
        .agg(
            n=("player_id", "size"),
            absent_target=("target_observed", lambda x: int((~x).sum())),
            breakouts=("target_breakout", "sum"),
        )
        .reset_index()
        .to_dict("records"),
        "missing_age": int(cohorts.lag_age.isna().sum()),
        "lag_game_count_fallbacks": int(cohorts.lag_game_count_fallbacks.sum()),
        "left_censored_career_rows": int(
            cohorts.lag_career_history_left_censored.sum()
        ),
        "position_changes": int(cohorts.target_position_changed.sum()),
        "notes": [
            "Cohort based only on prior-year QB/RB/WR/TE with >=4 offensive played/stat appearances.",
            "Games count positive offensive snaps since2012, falling back to weekly-stat appearances when snap data is missing; unlinked snap identities are listed. Season-total points retain special-teams contributions.",
            "All feeds retrieved now; lagging reconstructs feature timing but does not recover historical provider revisions.",
            "Historical snap positions override retrospective stat-feed positions since2012; FB/HB treated as RB.",
            "Immutable birth/draft/rookie metadata only; current teams/status/position/experience never used.",
            "Position changes remain in cohorts but cannot count as same-position breakouts or retention; transition elite finishes flagged separately. PPG gain is any-role.",
            "Primary breakout is a new threshold crossing versus prior year; a returning former elite can qualify. Career-new sensitivity uses prior_peak_rank.",
            "Targets include only regular-season full PPR nflverse points; missing next season assigned zero points/games/PPG and false events.",
            "Age is Sep1 targetseason; career season is targetseason minus rookieyear plus1 (calendar seasons, not years with stats).",
            "Dropbacks proxy = pass attempts + sacks (scrambles excluded).",
            "Usage shares divide totals by fullseason team totals, weighted by player appearances for traded players.",
            "Early/late trend = last6 minus first6 appearances; undefined below12games; windows never overlap.",
            "Pre2012 historical peaks use stat appearances and provider stat positions; later cohort seasons have complete offensive-snap game coverage.",
            "PPG career peak requires >=8games. Career peaks include all observed seasons1999 onward, through the lag season.",
            "Ties broken by player_id to give exactly threshold N finishers.",
            "2026 candidates require2025eligibility; no2026 outcomes or currentroster selection.",
        ],
    }
    (args.output / "dataset-manifest.json").write_text(
        json.dumps(report, indent=2) + "\n"
    )
    (args.output / "schema.json").write_text(
        json.dumps(
            {k: {c: str(t) for c, t in v.dtypes.items()} for k, v in outputs.items()},
            indent=2,
        )
        + "\n"
    )
    print(
        json.dumps(
            {
                k: v
                for k, v in report.items()
                if k not in ["sources", "notes", "cohort_counts"]
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
