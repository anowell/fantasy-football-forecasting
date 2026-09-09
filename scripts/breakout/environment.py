"""Reproducible nflverse REG team-environment audit; no target-year predictors."""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import resource
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

RAW = Path("data/raw/breakouts/environment")
OUT = Path("data/research/breakouts")
ALIASES = {"SD": "LAC", "STL": "LA", "LAR": "LA", "OAK": "LV", "JAC": "JAX"}
COLUMNS = [
    "season",
    "season_type",
    "game_id",
    "play_id",
    "posteam",
    "defteam",
    "home_team",
    "away_team",
    "home_score",
    "away_score",
    "play_type",
    "qb_dropback",
    "qb_kneel",
    "qb_spike",
    "qb_scramble",
    "rush_attempt",
    "pass_attempt",
    "epa",
    "yards_gained",
    "passing_yards",
    "rushing_yards",
    "receiving_yards",
    "pass_touchdown",
    "rush_touchdown",
    "complete_pass",
    "interception",
    "sack",
    "score_differential",
    "down",
    "qtr",
    "game_seconds_remaining",
    "quarter_seconds_remaining",
    "no_huddle",
    "fixed_drive",
    "drive",
    "drive_time_of_possession",
    "drive_play_count",
    "pass_oe",
    "xpass",
    "rusher_player_id",
    "receiver_player_id",
    "passer_player_id",
]


def season(y, offline=False):
    RAW.mkdir(parents=True, exist_ok=True)
    f = RAW / f"play_by_play_{y}.parquet"
    meta = f.with_suffix(".source.json")
    url = f"https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_{y}.parquet"
    if not f.exists():
        if offline:
            raise FileNotFoundError(f)
        temp = f.with_suffix(".partial")
        urllib.request.urlretrieve(url, temp)
        temp.rename(f)
    if not meta.exists():
        meta.write_text(
            json.dumps(
                {
                    "url": url,
                    "retrieved_at": datetime.fromtimestamp(
                        f.stat().st_mtime, timezone.utc
                    ).isoformat(),
                    "sha256": hashlib.sha256(f.read_bytes()).hexdigest(),
                    "bytes": f.stat().st_size,
                },
                indent=2,
            )
        )
    manifest = json.loads(meta.read_text())
    if (
        manifest["url"] != url
        or manifest["sha256"] != hashlib.sha256(f.read_bytes()).hexdigest()
    ):
        raise ValueError(f"Source or hash mismatch for {f}")
    schema = pq.read_schema(f).names
    df = pd.read_parquet(f, columns=[c for c in COLUMNS if c in schema])
    df = df[df.season_type.eq("REG")].copy()
    for c in ["posteam", "defteam", "home_team", "away_team"]:
        df[c] = df[c].replace(ALIASES)
    df = df.sort_values(["game_id", "play_id"])
    p = df[
        df.play_type.isin(["pass", "run"]) & df.qb_kneel.ne(1) & df.qb_spike.ne(1)
    ].copy()
    elapsed = (
        p.groupby("game_id").game_seconds_remaining.shift() - p.game_seconds_remaining
    )
    same = p.groupby("game_id").posteam.shift().eq(p.posteam) & p.groupby(
        "game_id"
    ).qtr.shift().eq(p.qtr)
    p["snap_interval"] = elapsed.where(same & elapsed.between(0, 60))
    p["neutral"] = (p.score_differential.abs() <= 7) & (p.qtr <= 3) & (p.down <= 2)
    rows = []
    for team, a in p.groupby("posteam"):
        d = p[p.defteam.eq(team)]
        games = df[(df.home_team.eq(team)) | (df.away_team.eq(team))].drop_duplicates(
            "game_id"
        )
        n = len(games)
        neutral = a[a.neutral]
        drop = a[a.qb_dropback.eq(1)]
        rush = a[a.rush_attempt.eq(1) & a.qb_scramble.ne(1)]
        drives = df[df.posteam.eq(team)].drop_duplicates(
            ["game_id", "fixed_drive" if "fixed_drive" in df else "drive"]
        )
        secs = drives.drive_time_of_possession.str.split(":", expand=True)
        top = pd.to_numeric(secs[0], errors="coerce") * 60 + pd.to_numeric(
            secs[1], errors="coerce"
        )
        opp_pts = np.where(games.home_team.eq(team), games.away_score, games.home_score)
        pts = np.where(games.home_team.eq(team), games.home_score, games.away_score)
        rows.append(
            {
                "season": y,
                "team": team,
                "games": n,
                "offense_plays_per_game": len(a) / n,
                "defense_plays_per_game": len(d) / n,
                "offense_epa": a.epa.mean(),
                "defense_epa_allowed": d.epa.mean(),
                "points_per_game": np.mean(pts),
                "opponent_points_per_game": np.mean(opp_pts),
                "dropbacks_per_game": len(drop) / n,
                "pass_yards_per_game": a.passing_yards.sum() / n,
                "pass_td_per_game": a.pass_touchdown.sum() / n,
                "rush_yards_per_game": rush.rushing_yards.sum() / n,
                "rush_epa": rush.epa.mean(),
                "pass_epa": drop.epa.mean(),
                "designed_rushes_per_game": len(rush) / n,
                "pass_rate": a.qb_dropback.mean(),
                "neutral_pass_rate": neutral.qb_dropback.mean(),
                "pass_oe": a.pass_oe.mean(),
                "neutral_snap_interval": neutral.snap_interval.mean(),
                "snap_interval": a.snap_interval.mean(),
                "no_huddle_rate": a.no_huddle.mean(),
                "trailing_rate": a.score_differential.lt(0).mean(),
                "drives_per_game": len(drives) / n,
                "top_seconds_per_game": top.sum() / n,
                "top_coverage": top.notna().mean(),
            }
        )
    print(
        f"Aggregated {y}: {len(df)} REG records -> {len(rows)} team-seasons", flush=True
    )
    return pd.DataFrame(rows)


def cluster_ci(df, stat, n=1500):
    rng = np.random.default_rng(20260908)
    teams = df.team.unique()
    parts = {t: df[df.team.eq(t)] for t in teams}
    vals = [
        stat(
            pd.concat(
                [parts[t] for t in rng.choice(teams, len(teams), replace=True)],
                ignore_index=True,
            )
        )
        for _ in range(n)
    ]
    return np.nanquantile(vals, [0.025, 0.975]).tolist()


def mean_cluster_ci(frame):
    grouped = frame.groupby("team", sort=False).gain.agg(["sum", "count"])
    rng = np.random.default_rng(20260908)
    sampled = rng.choice(len(grouped), (1500, len(grouped)), replace=True)
    means = grouped["sum"].to_numpy()[sampled].sum(axis=1) / grouped[
        "count"
    ].to_numpy()[sampled].sum(axis=1)
    return np.quantile(means, [0.025, 0.975]).tolist()


def evaluate(panel):
    features = [
        "defense_epa_allowed",
        "opponent_points_per_game",
        "defense_plays_per_game",
        "neutral_pass_rate",
        "pass_oe",
        "neutral_snap_interval",
        "top_seconds_per_game",
        "rush_epa",
        "designed_rushes_per_game",
    ]
    lag = panel.rename(
        columns={c: "lag_" + c for c in panel if c not in ["season", "team"]}
    )
    lag.season += 1
    pairs = panel.merge(lag, on=["season", "team"], validate="one_to_one")
    pairs.to_parquet(OUT / "environment_lag_pairs.parquet", index=False)
    diagnostics = []
    for x, y in [
        ("defense_epa_allowed", "dropbacks_per_game"),
        ("defense_epa_allowed", "offense_plays_per_game"),
        ("defense_epa_allowed", "pass_yards_per_game"),
        ("opponent_points_per_game", "pass_rate"),
        ("rush_epa", "pass_epa"),
        ("designed_rushes_per_game", "pass_yards_per_game"),
        ("top_seconds_per_game", "pass_yards_per_game"),
        ("neutral_snap_interval", "offense_plays_per_game"),
    ]:
        for mode, frame, xc in [
            ("same_season_diagnostic", panel, x),
            ("next_season", pairs, "lag_" + x),
        ]:
            stat = lambda d, xc=xc, y=y: d[[xc, y]].corr().iloc[0, 1]
            diagnostics.append(
                {
                    "mode": mode,
                    "x": x,
                    "y": y,
                    "n": len(frame),
                    "n_franchises": frame.team.nunique(),
                    "r": stat(frame),
                    "ci95": cluster_ci(frame, stat),
                }
            )
    pd.DataFrame(diagnostics).to_json(
        OUT / "environment_correlations.json", orient="records", indent=2
    )
    results = []
    all_preds = []
    train = pairs.season.between(2016, 2020)
    val = pairs.season.between(2021, 2022)
    pre = pairs.season <= 2022
    test = pairs.season >= 2023
    for target in [
        "offense_plays_per_game",
        "dropbacks_per_game",
        "pass_yards_per_game",
        "pass_td_per_game",
    ]:
        base = list(
            dict.fromkeys(
                [
                    "lag_" + target,
                    "lag_offense_epa",
                    "lag_offense_plays_per_game",
                    "lag_pass_rate",
                ]
            )
        )
        fams = {
            "production_baseline": base,
            "bad_defense": base
            + [
                "lag_defense_epa_allowed",
                "lag_opponent_points_per_game",
                "lag_defense_plays_per_game",
            ],
            "pace_tendency": base
            + [
                "lag_neutral_pass_rate",
                "lag_pass_oe",
                "lag_neutral_snap_interval",
                "lag_top_seconds_per_game",
            ],
            "rush_strength": base + ["lag_rush_epa", "lag_designed_rushes_per_game"],
            "all_environment": base + ["lag_" + f for f in features],
        }
        preds = {}
        for family, cols in fams.items():
            cols = list(dict.fromkeys(cols))
            trials = []
            for alpha in [1.0, 10.0, 100.0]:
                model = make_pipeline(
                    SimpleImputer(strategy="median"),
                    StandardScaler(),
                    Ridge(alpha=alpha),
                )
                model.fit(pairs.loc[train, cols], pairs.loc[train, target])
                trials.append(
                    (
                        mean_absolute_error(
                            pairs.loc[val, target], model.predict(pairs.loc[val, cols])
                        ),
                        alpha,
                    )
                )
            val_mae, alpha = min(trials)
            model = make_pipeline(
                SimpleImputer(strategy="median"), StandardScaler(), Ridge(alpha=alpha)
            )
            model.fit(pairs.loc[pre, cols], pairs.loc[pre, target])
            pred = model.predict(pairs.loc[test, cols])
            preds[family] = pred
            frame = pairs.loc[test, ["season", "team", target]].copy()
            frame["prediction"] = pred
            frame["target"] = target
            frame["family"] = family
            all_preds.append(frame.rename(columns={target: "actual"}))
            results.append(
                {
                    "target": target,
                    "family": family,
                    "alpha": alpha,
                    "n_train": int(train.sum()),
                    "n_val": int(val.sum()),
                    "n_refit": int(pre.sum()),
                    "n_test": int(test.sum()),
                    "n_franchises": int(pairs.loc[test].team.nunique()),
                    "validation_mae": val_mae,
                    "test_mae": mean_absolute_error(frame[target], pred),
                    "test_r2": r2_score(frame[target], pred),
                }
            )
        for row in results[-len(fams) :]:
            comp = pairs.loc[test, ["team", "season", target]].copy()
            comp["gain"] = np.abs(comp[target] - preds["production_baseline"]) - np.abs(
                comp[target] - preds[row["family"]]
            )
            row["mae_gain_vs_baseline"] = comp.gain.mean()
            row["annual_mae_gain"] = comp.groupby("season").gain.mean().to_dict()
            row["relative_mae_gain_percent"] = (
                100
                * comp.gain.mean()
                / mean_absolute_error(comp[target], preds["production_baseline"])
            )
            row["mae_gain_cluster_ci95"] = mean_cluster_ci(comp)
    pd.DataFrame(results).to_json(
        OUT / "environment_models.json", orient="records", indent=2
    )
    pd.concat(all_preds).to_parquet(
        OUT / "environment_predictions.parquet", index=False
    )
    return results


def partial_diagnostics(panel):
    outcomes = []
    for target in [
        "dropbacks_per_game",
        "offense_plays_per_game",
        "pass_yards_per_game",
    ]:
        for name, controls in {
            "offense_quality": ["offense_epa"],
            "score_state_and_tendency": [
                "offense_epa",
                "trailing_rate",
                "neutral_pass_rate",
                "neutral_snap_interval",
            ],
        }.items():
            columns = ["defense_epa_allowed", target] + controls
            frame = panel[["team", "season"] + columns].dropna().copy()
            frame[columns] = frame[columns] - frame.groupby("season")[
                columns
            ].transform("mean")

            def stat(sample, controls=controls, target=target):
                matrix = np.column_stack(
                    [np.ones(len(sample)), sample[controls].to_numpy()]
                )
                residuals = sample[["defense_epa_allowed", target]].to_numpy()
                residuals = (
                    residuals
                    - matrix @ np.linalg.lstsq(matrix, residuals, rcond=None)[0]
                )
                return np.corrcoef(residuals.T)[0, 1]

            outcomes.append(
                {
                    "target": target,
                    "controls": name,
                    "mode": "same_season_diagnostic_only",
                    "n": len(frame),
                    "partial_r": stat(frame),
                    "ci95": cluster_ci(frame, stat),
                }
            )
    pd.DataFrame(outcomes).to_json(
        OUT / "environment_partial_correlations.json", orient="records", indent=2
    )


def positional_features(panel):
    weekly_path = OUT / "weekly.parquet"
    if not weekly_path.exists():
        return panel
    weekly = pd.read_parquet(weekly_path)
    weekly = weekly[weekly.season.between(2015, 2025)].copy()
    weekly["team"] = weekly.team.replace(ALIASES)
    for position in ["QB", "RB", "WR", "TE"]:
        pos = (
            weekly[weekly.position.eq(position)]
            .groupby(["season", "team"])
            .agg(
                points=("fantasy_points_ppr", "sum"),
                carries=("carries", "sum"),
                targets=("targets", "sum"),
                rushing_epa=("rushing_epa", "sum"),
            )
        )
        pos = pos.reset_index().merge(
            panel[["season", "team", "games"]],
            on=["season", "team"],
            validate="one_to_one",
        )
        prefix = position.lower()
        pos[prefix + "_points_per_game"] = pos.points / pos.games
        pos[prefix + "_opportunities_per_game"] = (
            pos.carries + pos.targets
        ) / pos.games
        pos[prefix + "_rush_epa_per_carry"] = pos.rushing_epa / pos.carries.replace(
            0, np.nan
        )
        panel = panel.merge(
            pos[["season", "team"] + [c for c in pos if c.startswith(prefix + "_")]],
            on=["season", "team"],
            how="left",
            validate="one_to_one",
        )
    diagnostics = []
    lag = panel.rename(
        columns={c: "lag_" + c for c in panel if c not in ["season", "team"]}
    )
    lag.season += 1
    pairs = panel.merge(lag, on=["season", "team"], validate="one_to_one")
    for target in ["wr_points_per_game", "qb_points_per_game"]:
        for predictor in [
            "rb_points_per_game",
            "rb_rush_epa_per_carry",
            "rb_opportunities_per_game",
        ]:
            for mode, frame, x in [
                ("same_season_diagnostic", panel, predictor),
                ("next_season", pairs, "lag_" + predictor),
            ]:
                stat = lambda d, x=x, target=target: d[[x, target]].corr().iloc[0, 1]
                diagnostics.append(
                    {
                        "x": predictor,
                        "y": target,
                        "mode": mode,
                        "n": len(frame),
                        "r": stat(frame),
                        "ci95": cluster_ci(frame, stat),
                    }
                )
    pd.DataFrame(diagnostics).to_json(
        OUT / "environment_position_correlations.json", orient="records", indent=2
    )
    return panel


def player_models(panel):
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import brier_score_loss, roc_auc_score

    path = OUT / "cohorts.parquet"
    if not path.exists():
        return
    players = pd.read_parquet(path)
    players = players[~players.lag_primary_elite].copy()
    players["lag_team"] = players.lag_team.replace(ALIASES)
    env = panel.rename(
        columns={c: "env_" + c for c in panel if c not in ["season", "team"]}
    )
    players = players.merge(
        env,
        left_on=["lag_season", "lag_team"],
        right_on=["season", "team"],
        how="left",
        validate="many_to_one",
    )
    assert players.env_offense_epa.notna().all()
    players["career_squared"] = players.lag_career_season**2
    players["opportunities_per_game"] = (
        players.lag_opportunities / players.lag_games.clip(lower=1)
    )
    baseline = [
        "lag_points",
        "lag_ppg",
        "lag_games",
        "lag_age",
        "lag_career_season",
        "career_squared",
        "lag_draft_pick",
        "lag_opportunities",
        "opportunities_per_game",
        "lag_target_share",
        "lag_carry_share",
    ]
    quality = baseline + [
        "env_offense_epa",
        "env_offense_plays_per_game",
        "env_pass_rate",
    ]
    families = {
        "production_career_usage": baseline,
        "offense_quality": quality,
        "bad_defense": quality
        + [
            "env_defense_epa_allowed",
            "env_opponent_points_per_game",
            "env_defense_plays_per_game",
        ],
        "all_environment": quality
        + [
            "env_defense_epa_allowed",
            "env_opponent_points_per_game",
            "env_defense_plays_per_game",
            "env_neutral_pass_rate",
            "env_pass_oe",
            "env_neutral_snap_interval",
            "env_top_seconds_per_game",
            "env_rush_epa",
            "env_designed_rushes_per_game",
        ],
    }
    if "env_rb_points_per_game" in players:
        families["rb_strength"] = quality + [
            "env_rb_points_per_game",
            "env_rb_opportunities_per_game",
            "env_rb_rush_epa_per_carry",
        ]
    rows = []
    predictions = []
    for position, p in players.groupby("position"):
        train = p.target_season.between(2016, 2020)
        val = p.target_season.between(2021, 2022)
        pre = p.target_season.le(2022)
        test = p.target_season.ge(2023)
        position_rows = []
        position_predictions = {}
        for family, columns in families.items():
            trials = []
            for c in [0.01, 0.1, 1.0]:
                model = make_pipeline(
                    SimpleImputer(
                        strategy="median", add_indicator=True, keep_empty_features=True
                    ),
                    StandardScaler(),
                    LogisticRegression(C=c, max_iter=2000),
                )
                model.fit(p.loc[train, columns], p.loc[train, "target_breakout"])
                trials.append(
                    (
                        brier_score_loss(
                            p.loc[val, "target_breakout"],
                            model.predict_proba(p.loc[val, columns])[:, 1],
                        ),
                        c,
                    )
                )
            validation_brier, c = min(trials)
            model = make_pipeline(
                SimpleImputer(
                    strategy="median", add_indicator=True, keep_empty_features=True
                ),
                StandardScaler(),
                LogisticRegression(C=c, max_iter=2000),
            )
            model.fit(p.loc[pre, columns], p.loc[pre, "target_breakout"])
            pred = model.predict_proba(p.loc[test, columns])[:, 1]
            position_predictions[family] = pred
            frame = p.loc[
                test,
                [
                    "player_id",
                    "name",
                    "position",
                    "target_season",
                    "lag_team",
                    "target_breakout",
                ],
            ].copy()
            frame["prediction"] = pred
            frame["family"] = family
            predictions.append(frame)
            position_rows.append(
                {
                    "position": position,
                    "family": family,
                    "C": c,
                    "n_train": int(train.sum()),
                    "n_validation": int(val.sum()),
                    "n_refit": int(pre.sum()),
                    "n_test": int(test.sum()),
                    "n_test_events": int(p.loc[test, "target_breakout"].sum()),
                    "n_franchises": p.loc[test, "lag_team"].nunique(),
                    "validation_brier": validation_brier,
                    "test_brier": brier_score_loss(frame.target_breakout, pred),
                    "test_auc": roc_auc_score(frame.target_breakout, pred),
                }
            )
        for row in position_rows:
            for ref in ["production_career_usage", "offense_quality"]:
                frame = (
                    p.loc[test, ["lag_team", "target_season", "target_breakout"]]
                    .rename(columns={"lag_team": "team"})
                    .copy()
                )
                frame["gain"] = (
                    frame.target_breakout - position_predictions[ref]
                ) ** 2 - (
                    frame.target_breakout - position_predictions[row["family"]]
                ) ** 2
                row["brier_gain_vs_" + ref] = frame.gain.mean()
                row["brier_gain_ci_vs_" + ref] = mean_cluster_ci(frame)
                row["annual_brier_gain_vs_" + ref] = (
                    frame.groupby("target_season").gain.mean().to_dict()
                )
            rows.append(row)
    pd.DataFrame(rows).to_json(
        OUT / "environment_player_models.json", orient="records", indent=2
    )
    pd.concat(predictions).to_parquet(
        OUT / "environment_player_predictions.parquet", index=False
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    started = time.perf_counter()
    OUT.mkdir(parents=True, exist_ok=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        panel = pd.concat(
            pool.map(lambda year: season(year, args.offline), range(2015, 2026)),
            ignore_index=True,
        )
    assert len(panel) == 352 and not panel.duplicated(["season", "team"]).any()
    panel = positional_features(panel)
    panel.to_parquet(OUT / "environment_team_seasons.parquet", index=False)
    panel.to_csv(OUT / "environment_team_seasons.csv", index=False)
    results = evaluate(panel)
    partial_diagnostics(panel)
    player_models(panel)
    (OUT / "environment_runtime.json").write_text(
        json.dumps(
            {
                "seconds": time.perf_counter() - started,
                "max_rss_bytes_macos": resource.getrusage(
                    resource.RUSAGE_SELF
                ).ru_maxrss,
                "raw_bytes": sum(f.stat().st_size for f in RAW.glob("*.parquet")),
                "team_seasons": len(panel),
                "years": [2015, 2025],
                "cluster_bootstraps": 1500,
                "cohorts_sha256": hashlib.sha256(
                    (OUT / "cohorts.parquet").read_bytes()
                ).hexdigest(),
                "sources": [
                    json.loads(path.read_text())
                    for path in sorted(RAW.glob("*.source.json"))
                ],
                "input_vintage": "Retrospectively retrieved nflverse data. Prior-season features only; historical EPA and xpass model vintages are not verified.",
            },
            indent=2,
        )
    )
    print(
        pd.DataFrame(results)[
            [
                "target",
                "family",
                "test_mae",
                "mae_gain_vs_baseline",
                "mae_gain_cluster_ci95",
            ]
        ].to_string(index=False)
    )


if __name__ == "__main__":
    main()
