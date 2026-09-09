#!/usr/bin/env python3
"""Exploratory prior-only plausible draft pool sensitivity."""

from __future__ import annotations

import hashlib
import json
import resource
import time

import pandas as pd
from career import DATA, MODELS, evaluate, prepare

RANK_LIMITS = {"QB": 24, "RB": 60, "WR": 80, "TE": 36}
POOL_MODELS = {
    name: MODELS[name] for name in ["production", "career", "usage", "momentum"]
}


def pool_mask(frame):
    return (frame.lag_rank <= frame.position.map(RANK_LIMITS)) | (
        (frame.lag_career_season <= 3) & (frame.lag_draft_round <= 3)
    )


def main():
    started = time.monotonic()
    cohorts = pd.read_parquet(DATA / "cohorts.parquet")
    frame = prepare(cohorts, pd.read_parquet(DATA / "player_seasons.parquet"))
    pool = frame[pool_mask(frame)]
    metrics_rows, prediction_rows = [], []
    for target, endpoint in [
        ("target_breakout", "primary"),
        ("target_shallow_breakout", "shallow"),
    ]:
        rows, predictions, _ = evaluate(pool, target, endpoint, POOL_MODELS)
        metrics_rows.extend(rows)
        prediction_rows.extend(predictions)
    metrics = pd.DataFrame(metrics_rows)
    base = metrics[metrics.model == "base_rate"][
        ["endpoint", "position", "split", "brier"]
    ].rename(columns={"brier": "base_rate_brier"})
    production = metrics[metrics.model == "production"][
        ["endpoint", "position", "split", "brier"]
    ].rename(columns={"brier": "production_brier"})
    metrics = metrics.merge(
        base, on=["endpoint", "position", "split"], validate="many_to_one"
    ).merge(production, on=["endpoint", "position", "split"], validate="many_to_one")
    metrics["brier_delta_base_rate"] = metrics.brier - metrics.base_rate_brier
    metrics["brier_delta_production"] = metrics.brier - metrics.production_brier
    metrics["calibration_mean_gap"] = metrics.mean_prediction - metrics.event_rate
    metrics.to_csv(DATA / "pool-sensitivity-metrics.csv", index=False)
    predictions = pd.DataFrame(prediction_rows)
    predictions.to_csv(DATA / "pool-sensitivity-predictions.csv", index=False)
    predictions["probability_bin"] = pd.cut(
        predictions.prediction, [0, 0.05, 0.1, 0.2, 0.4, 1], include_lowest=True
    )
    predictions.groupby(
        ["endpoint", "position", "model", "probability_bin"], observed=True
    ).agg(
        n=("y", "size"),
        events=("y", "sum"),
        mean_prediction=("prediction", "mean"),
        observed_rate=("y", "mean"),
    ).reset_index().to_csv(DATA / "pool-sensitivity-calibration.csv", index=False)
    manifest = {
        "exploratory_status": "Filter fixed after reviewing the broad-cohort holdout; not independent confirmation.",
        "pool": "Prior rank <= QB24/RB60/WR80/TE36 OR target career year <=3 and NFL draft round <=3; prior four-game eligibility retained.",
        "interpretation": "Heuristic plausible draft pool, not historical fantasy ADP or a reconstructed four-team league market.",
        "cohorts_sha256": hashlib.sha256(
            (DATA / "cohorts.parquet").read_bytes()
        ).hexdigest(),
        "models": POOL_MODELS,
        "selection": "Train2016–2020; validation2021–2022 Brier selects C=.01/.1/1 independently per model; refit2016–2022; test2023–2025.",
        "input_rows": len(frame),
        "pool_rows": len(pool),
        "seconds": time.monotonic() - started,
        "peak_rss_bytes_macos": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }
    (DATA / "pool-sensitivity-manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n"
    )
    print(
        metrics[metrics.split == "test"][
            [
                "endpoint",
                "position",
                "model",
                "n",
                "events",
                "brier",
                "roc_auc",
                "mean_prediction",
                "event_rate",
            ]
        ].to_string(index=False)
    )


if __name__ == "__main__":
    main()
