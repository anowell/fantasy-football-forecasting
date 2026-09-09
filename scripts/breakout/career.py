#!/usr/bin/env python3
"""Temporal career, momentum, and franchise ablations for fantasy breakouts."""

from __future__ import annotations

import hashlib
import json
import resource
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import sklearn
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    log_loss,
    roc_auc_score,
)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data/research/breakouts"
BASE = ["lag_points", "lag_ppg", "lag_games"]
CAREER = ["lag_age", "lag_career_season", "career_squared", "lag_draft_pick"]
USAGE = [
    "lag_opportunities",
    "opportunities_per_game",
    "lag_target_share",
    "lag_carry_share",
]
MOMENTUM = [
    "points_change",
    "ppg_change",
    "opportunities_per_game_change",
    "prior2_missing",
]
TENURE = ["same_team", "team_tenure", "franchise_historical_rate"]
MODELS = {
    "production": BASE,
    "career": BASE + CAREER,
    "usage": BASE + CAREER + USAGE,
    "momentum": BASE + CAREER + USAGE + MOMENTUM,
    "franchise": BASE + CAREER + USAGE + MOMENTUM + TENURE,
    "exploratory_interactions": BASE
    + CAREER
    + USAGE
    + MOMENTUM
    + TENURE
    + ["young_rising_usage", "veteran_previous_peak_gap", "prior_team_first_year"],
}


def prepare(cohorts: pd.DataFrame, seasons: pd.DataFrame) -> pd.DataFrame:
    df = cohorts.copy()
    seasons = seasons.copy()
    franchises = {"OAK": "LV", "SD": "LAC", "STL": "LA", "LAR": "LA"}
    df["lag_team"] = df.lag_team.replace(franchises)
    seasons["team"] = seasons.team.replace(franchises)
    previous = seasons[
        ["player_id", "season", "team", "points", "ppg", "games", "opportunities"]
    ].copy()
    previous["target_season"] = previous.pop("season") + 2
    previous = previous.rename(
        columns={
            c: "prior2_" + c
            for c in previous.columns
            if c not in ["player_id", "target_season"]
        }
    )
    df = df.merge(
        previous, on=["player_id", "target_season"], how="left", validate="many_to_one"
    )
    df["career_squared"] = df.lag_career_season**2
    df["opportunities_per_game"] = df.lag_opportunities / df.lag_games.clip(lower=1)
    df["prior2_missing"] = df.prior2_games.isna().astype(int)
    df["points_change"] = df.lag_points - df.prior2_points.fillna(0)
    df["ppg_change"] = df.lag_ppg - df.prior2_ppg.fillna(0)
    df["opportunities_per_game_change"] = df.opportunities_per_game - (
        df.prior2_opportunities / df.prior2_games.clip(lower=1)
    ).fillna(0)
    df["same_team"] = (df.lag_team == df.prior2_team).astype(int)
    ordered = seasons.sort_values(["player_id", "season"]).copy()
    new_stint = (
        (ordered.player_id != ordered.player_id.shift())
        | (ordered.team != ordered.team.shift())
        | (ordered.season != ordered.season.shift() + 1)
    )
    ordered["team_tenure"] = ordered.groupby(new_stint.cumsum()).cumcount() + 1
    tenure = ordered[["player_id", "season", "team_tenure"]].rename(
        columns={"season": "lag_season"}
    )
    df = df.merge(
        tenure, on=["player_id", "lag_season"], how="left", validate="many_to_one"
    )
    df["franchise_historical_rate"] = np.nan
    # Only outcomes of earlier target years enter this expanding franchise feature.
    for season in sorted(df.target_season.unique()):
        history = df[(df.target_season < season) & ~df.lag_primary_elite]
        for position in ["QB", "RB", "WR", "TE"]:
            hist = history[history.position == position]
            base = hist.target_breakout.mean() if len(hist) else 0.1
            counts = hist.groupby("lag_team").target_breakout.agg(["sum", "count"])
            rates = (counts["sum"] + 30 * base) / (counts["count"] + 30)
            mask = (df.target_season == season) & (df.position == position)
            df.loc[mask, "franchise_historical_rate"] = (
                df.loc[mask, "lag_team"].map(rates).fillna(base).astype(float)
            )
    df["young_rising_usage"] = (
        df.lag_career_season <= 3
    ) * df.opportunities_per_game_change
    df["veteran_previous_peak_gap"] = (df.lag_career_season >= 6) * (
        df.lag_prior_peak_ppg - df.lag_ppg
    )
    df["prior_team_first_year"] = (df.team_tenure == 1).astype(int)
    df["career_bucket"] = pd.cut(
        df.lag_career_season,
        [0, 2, 3, 5, 100],
        labels=["year2", "year3", "year4-5", "year6+"],
    )
    return df


def metrics(y, p):
    y, p = np.asarray(y, dtype=int), np.clip(np.asarray(p), 1e-6, 1 - 1e-6)
    return {
        "n": len(y),
        "events": int(y.sum()),
        "event_rate": float(y.mean()),
        "mean_prediction": float(p.mean()),
        "brier": brier_score_loss(y, p),
        "log_loss": log_loss(y, p, labels=[0, 1]),
        "roc_auc": roc_auc_score(y, p) if len(set(y)) > 1 else None,
        "pr_auc": average_precision_score(y, p) if y.sum() else None,
    }


def fit(x, y, c):
    model = make_pipeline(
        SimpleImputer(strategy="median", add_indicator=True, keep_empty_features=True),
        StandardScaler(),
        LogisticRegression(C=c, max_iter=2000),
    )
    model.fit(x, y)
    return model


def evaluate(df: pd.DataFrame, target: str, tag: str, model_definitions=None):
    model_definitions = MODELS if model_definitions is None else model_definitions
    rows, predictions, coefficients = [], [], []
    for position in ["QB", "RB", "WR", "TE"]:
        eligible = (
            ~df.lag_primary_elite
            if target != "target_shallow_breakout"
            else ~df.lag_shallow_elite
        )
        part = df[eligible & (df.position == position)].copy()
        train, val = (
            part[part.target_season <= 2020],
            part[part.target_season.between(2021, 2022)],
        )
        final_train, test = (
            part[part.target_season <= 2022],
            part[part.target_season >= 2023],
        )
        for model_name, columns in [("base_rate", [])] + list(
            model_definitions.items()
        ):
            if model_name == "base_rate":
                chosen_c, valp, testp = (
                    None,
                    np.repeat(train[target].mean(), len(val)),
                    np.repeat(final_train[target].mean(), len(test)),
                )
            else:
                trials = []
                for c in [0.01, 0.1, 1.0]:
                    model = fit(train[columns], train[target], c)
                    p = model.predict_proba(val[columns])[:, 1]
                    trials.append((brier_score_loss(val[target], p), c, p))
                _, chosen_c, valp = min(trials, key=lambda x: x[0])
                model = fit(final_train[columns], final_train[target], chosen_c)
                testp = model.predict_proba(test[columns])[:, 1]
                names = model[0].get_feature_names_out(columns)
                coefficients.extend(
                    {
                        "endpoint": tag,
                        "position": position,
                        "model": model_name,
                        "feature": name,
                        "standardized_log_odds": float(value),
                    }
                    for name, value in zip(names, model[-1].coef_[0])
                )
            for split, subset, p in [("validation", val, valp), ("test", test, testp)]:
                rows.append(
                    {
                        "endpoint": tag,
                        "position": position,
                        "model": model_name,
                        "split": split,
                        "C": chosen_c,
                        **metrics(subset[target], p),
                    }
                )
                for year in sorted(subset.target_season.unique()):
                    mask = subset.target_season.to_numpy() == year
                    rows.append(
                        {
                            "endpoint": tag,
                            "position": position,
                            "model": model_name,
                            "split": str(year),
                            "C": chosen_c,
                            **metrics(subset.loc[mask, target], p[mask]),
                        }
                    )
                if split == "test":
                    predictions.extend(
                        {
                            "endpoint": tag,
                            "position": position,
                            "model": model_name,
                            "player_id": pid,
                            "name": name,
                            "target_season": int(year),
                            "y": int(y),
                            "prediction": float(prob),
                        }
                        for pid, name, year, y, prob in zip(
                            subset.player_id,
                            subset.name,
                            subset.target_season,
                            subset[target],
                            p,
                        )
                    )
    return rows, predictions, coefficients


def bootstrap_comparisons(predictions: pd.DataFrame):
    rng = np.random.default_rng(73019)
    rows = []
    for (endpoint, position), part in predictions.groupby(["endpoint", "position"]):
        wide = part.pivot(
            index=["player_id", "target_season", "y"],
            columns="model",
            values="prediction",
        ).reset_index()
        comparisons = [
            ("production", "base_rate"),
            ("career", "production"),
            ("usage", "career"),
            ("momentum", "usage"),
            ("franchise", "momentum"),
            ("exploratory_interactions", "franchise"),
        ]
        for model, baseline in comparisons:
            delta = (wide.y - wide[model]) ** 2 - (wide.y - wide[baseline]) ** 2
            year_stats = (
                pd.DataFrame({"season": wide.target_season, "delta": delta})
                .groupby("season")
                .delta.agg(["sum", "count"])
            )
            draws = rng.integers(0, len(year_stats), (5000, len(year_stats)))
            boot = year_stats["sum"].to_numpy()[draws].sum(axis=1) / year_stats[
                "count"
            ].to_numpy()[draws].sum(axis=1)
            lo, hi = np.quantile(boot, [0.025, 0.975])
            rows.append(
                {
                    "endpoint": endpoint,
                    "position": position,
                    "model": model,
                    "baseline": baseline,
                    "brier_delta": float(delta.mean()),
                    "year_bootstrap_95_low": float(lo),
                    "year_bootstrap_95_high": float(hi),
                    "clusters": len(year_stats),
                }
            )
    return rows


def main():
    started = time.monotonic()
    df = prepare(
        pd.read_parquet(DATA / "cohorts.parquet"),
        pd.read_parquet(DATA / "player_seasons.parquet"),
    )
    primary = df[~df.lag_primary_elite].copy()
    descriptive = (
        primary.groupby(["position", "career_bucket"], observed=True)
        .agg(
            n=("target_breakout", "size"),
            events=("target_breakout", "sum"),
            rate=("target_breakout", "mean"),
            prior_ppg=("lag_ppg", "mean"),
            prior_games=("lag_games", "mean"),
            target_ppg=("target_ppg", "mean"),
            target_games=("target_games", "mean"),
            ppg_gain_events=("target_ppg_gain", "sum"),
        )
        .reset_index()
    )
    n, p, z = descriptive.n, descriptive.rate, 1.96
    center = (p + z * z / (2 * n)) / (1 + z * z / n)
    radius = z * np.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    descriptive["wilson95_low"], descriptive["wilson95_high"] = (
        center - radius,
        center + radius,
    )
    descriptive.to_csv(DATA / "career-experience.csv", index=False)
    by_year = (
        primary.groupby(["target_season", "position", "career_bucket"], observed=True)
        .target_breakout.agg(["size", "sum", "mean"])
        .reset_index()
    )
    by_year.to_csv(DATA / "career-experience-by-year.csv", index=False)
    outputs, predictions, coefficients = [], [], []
    for target, tag in [
        ("target_breakout", "primary"),
        ("target_shallow_breakout", "shallow"),
        ("target_ppg_gain", "ppg_gain"),
    ]:
        a, b, c = evaluate(df, target, tag)
        outputs.extend(a)
        predictions.extend(b)
        coefficients.extend(c)
    thresholds = df.position.map({"QB": 12, "RB": 24, "WR": 24, "TE": 12})
    first_ever = df[
        (df.lag_prior_peak_rank > thresholds) & ~df.lag_career_history_left_censored
    ]
    first_ever.groupby(
        ["position", "career_bucket"], observed=True
    ).target_breakout.agg(["size", "sum", "mean"]).reset_index().to_csv(
        DATA / "career-first-ever-experience.csv", index=False
    )
    first_ever[first_ever.target_breakout][
        [
            "name",
            "position",
            "target_season",
            "lag_career_season",
            "lag_age",
            "lag_rank",
            "target_rank",
            "target_ppg",
        ]
    ].to_csv(DATA / "career-first-ever-events.csv", index=False)
    a, b, c = evaluate(first_ever, "target_breakout", "first_ever")
    outputs.extend(a)
    predictions.extend(b)
    coefficients.extend(c)
    pd.DataFrame(outputs).to_csv(DATA / "career-model-metrics.csv", index=False)
    preds = pd.DataFrame(predictions)
    preds.to_csv(DATA / "career-predictions.csv", index=False)
    preds["probability_bin"] = pd.cut(
        preds.prediction, [0, 0.05, 0.1, 0.2, 0.4, 1], include_lowest=True
    )
    preds.groupby(
        ["endpoint", "position", "model", "probability_bin"], observed=True
    ).agg(
        n=("y", "size"),
        events=("y", "sum"),
        mean_prediction=("prediction", "mean"),
        observed_rate=("y", "mean"),
    ).reset_index().to_csv(DATA / "career-calibration.csv", index=False)
    pd.DataFrame(coefficients).to_csv(DATA / "career-coefficients.csv", index=False)
    pd.DataFrame(bootstrap_comparisons(preds)).to_csv(
        DATA / "career-comparisons.csv", index=False
    )
    cases = df[
        df.name.str.contains(
            "Caleb Williams|Drake Maye|Brock Bowers", case=False, na=False
        )
    ]
    cases[
        [
            "name",
            "position",
            "target_season",
            "lag_age",
            "lag_career_season",
            "lag_rank",
            "lag_points",
            "lag_ppg",
            "lag_games",
            "target_rank",
            "target_points",
            "target_ppg",
            "target_games",
            "lag_primary_elite",
            "target_breakout",
            "target_shallow_breakout",
            "target_ppg_gain",
        ]
    ].to_csv(DATA / "career-case-studies.csv", index=False)
    franchise_support = (
        primary[primary.target_season <= 2022]
        .groupby(["position", "lag_team"])
        .target_breakout.agg(["size", "sum", "mean"])
        .reset_index()
    )
    franchise_support.to_csv(DATA / "career-franchise-support.csv", index=False)
    exploratory_models = {
        "production": BASE,
        "isolated_age_experience": BASE + CAREER[:-1],
        "isolated_draft_capital": BASE + ["lag_draft_pick"],
        "career": BASE + CAREER,
        "usage": BASE + CAREER + USAGE,
        "within_season_trend": BASE
        + CAREER
        + USAGE
        + ["lag_trend_ppg", "lag_trend_opportunities_pg"],
        "production_season_control": BASE + ["target_season"],
        "age_experience_season_control": BASE + CAREER[:-1] + ["target_season"],
    }
    extra_metrics, extra_predictions, extra_coefficients = evaluate(
        df, "target_breakout", "post_first_look_exploratory", exploratory_models
    )
    pd.DataFrame(extra_metrics).to_csv(
        DATA / "career-exploratory-metrics.csv", index=False
    )
    pd.DataFrame(extra_predictions).to_csv(
        DATA / "career-exploratory-predictions.csv", index=False
    )
    pd.DataFrame(extra_coefficients).to_csv(
        DATA / "career-exploratory-coefficients.csv", index=False
    )
    primary["momentum_bucket"] = pd.cut(
        primary.ppg_change,
        [-np.inf, -3, 3, np.inf],
        labels=["falling_ppg", "stable_ppg", "rising_ppg"],
    )
    primary.groupby(
        ["position", "career_bucket", "momentum_bucket"], observed=True
    ).target_breakout.agg(["size", "sum", "mean"]).reset_index().to_csv(
        DATA / "career-momentum-subgroups.csv", index=False
    )
    manifest = {
        "seconds": time.monotonic() - started,
        "python": sys.version,
        "pandas": pd.__version__,
        "numpy": np.__version__,
        "sklearn": sklearn.__version__,
        "cohorts_sha256": hashlib.sha256(
            (DATA / "cohorts.parquet").read_bytes()
        ).hexdigest(),
        "player_seasons_sha256": hashlib.sha256(
            (DATA / "player_seasons.parquet").read_bytes()
        ).hexdigest(),
        "peak_rss_bytes_macos": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "train": "2016–2020",
        "validation": "2021–2022",
        "test": "2023–2025",
        "C_grid": [0.01, 0.1, 1.0],
        "C_selection": "validation Brier, independently within fixed ablation",
        "models": MODELS,
        "post_first_look_exploratory_models": exploratory_models,
        "exploratory_timing": "Isolated age/draft/season controls and within-season trends were added after inspecting the original held-out ablations; results are exploratory and do not change the fixed main models.",
        "limitations": [
            "Three test season clusters give coarse, unstable bootstrap intervals.",
            "Franchise is previous observed team, not known target-season team; expanding rate uses only earlier target outcomes.",
            "Four prior games eligibility excludes rookies and very limited prior participation; conclusions do not cover those groups.",
            "Career and momentum associations do not establish causality.",
        ],
    }
    (DATA / "career-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
