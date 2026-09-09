"""Exploratory usage/efficiency ablations added after the original test-set inspection."""

import hashlib
import json
import resource
import time
from pathlib import Path

import numpy as np
import pandas as pd
from career import MODELS, fit, metrics, prepare
from sklearn.metrics import brier_score_loss

DATA = Path("data/research/breakouts")


def features(frame):
    frame = frame.copy()
    ratios = {
        "dropbacks_pg": ("lag_dropbacks", "lag_games"),
        "rushing_yards_pg": ("lag_rushing_yards", "lag_games"),
        "targets_per_offensive_snap": ("lag_targets", "lag_offense_snaps"),
        "yards_per_target": ("lag_receiving_yards", "lag_targets"),
        "yards_per_carry": ("lag_rushing_yards", "lag_carries"),
        "receptions_pg": ("lag_receptions", "lag_games"),
    }
    for name, (numerator, denominator) in ratios.items():
        frame[name] = frame[numerator] / frame[denominator].replace(0, np.nan)
    return frame


def main():
    started = time.perf_counter()
    frame = features(
        prepare(
            pd.read_parquet(DATA / "cohorts.parquet"),
            pd.read_parquet(DATA / "player_seasons.parquet"),
        )
    )
    additions = {
        "QB": ["dropbacks_pg", "rushing_yards_pg", "lag_attempt_share"],
        "RB": ["receptions_pg", "yards_per_carry"],
        "WR": ["targets_per_offensive_snap", "yards_per_target"],
        "TE": ["targets_per_offensive_snap", "yards_per_target"],
    }
    cap = frame.position.map({"QB": 24, "RB": 60, "WR": 80, "TE": 36})
    plausible = (frame.lag_rank <= cap) | (
        (frame.lag_career_season <= 3) & (frame.lag_draft_round <= 3)
    )
    rows = []
    for pool, mask in [
        ("all_eligible", ~frame.lag_primary_elite),
        ("plausible_pool", plausible & ~frame.lag_primary_elite),
    ]:
        for position, part in frame[mask].groupby("position"):
            train = part[part.target_season <= 2020]
            val = part[part.target_season.between(2021, 2022)]
            refit = part[part.target_season <= 2022]
            test = part[part.target_season.between(2023, 2025)]
            for family, cols in [
                ("usage", MODELS["usage"]),
                ("usage_efficiency_proxies", MODELS["usage"] + additions[position]),
            ]:
                trials = []
                for c in [0.01, 0.1, 1.0]:
                    model = fit(train[cols], train.target_breakout, c)
                    trials.append(
                        (
                            brier_score_loss(
                                val.target_breakout,
                                model.predict_proba(val[cols])[:, 1],
                            ),
                            c,
                        )
                    )
                score, c = min(trials)
                model = fit(refit[cols], refit.target_breakout, c)
                p = model.predict_proba(test[cols])[:, 1]
                rows.append(
                    {
                        "pool": pool,
                        "position": position,
                        "family": family,
                        "C": c,
                        "validation_brier": score,
                        **metrics(test.target_breakout, p),
                    }
                )
    pd.DataFrame(rows).to_csv(DATA / "usage-proxy-metrics.csv", index=False)
    (DATA / "usage-proxy-manifest.json").write_text(
        json.dumps(
            {
                "seconds": time.perf_counter() - started,
                "peak_rss_bytes_macos": resource.getrusage(
                    resource.RUSAGE_SELF
                ).ru_maxrss,
                "cohorts_sha256": hashlib.sha256(
                    (DATA / "cohorts.parquet").read_bytes()
                ).hexdigest(),
                "status": "Post-first-look exploratory; not an independent confirmation of expert theories",
                "additions": additions,
                "limits": "Targets per offensive snap is not targets per route; no route or contact-yard data imputed. Same 2016–20 fit, 2021–22 C selection, 2023–25 evaluation. Pools chosen before this ablation, after earlier holdout inspection.",
            },
            indent=2,
        )
    )
    print(
        pd.DataFrame(rows)[
            ["pool", "position", "family", "n", "events", "brier"]
        ].to_string(index=False)
    )


if __name__ == "__main__":
    main()
