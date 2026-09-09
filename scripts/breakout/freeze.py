"""Freeze exploratory 2026 predictions for later prospective evaluation, never app advice."""

import hashlib
import json
import platform
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from career import MODELS, fit, prepare

DATA = Path("data/research/breakouts")
FAMILIES = ["production", "career", "usage", "momentum"]


def main():
    now = datetime.now(timezone.utc)
    destination = DATA / ("frozen-2026-" + now.strftime("%Y%m%dT%H%M%SZ"))
    historical = pd.read_parquet(DATA / "cohorts.parquet")
    future = pd.read_parquet(DATA / "candidates_2026.parquet")
    if any(c.startswith("target_") and c != "target_season" for c in future.columns):
        raise ValueError("Future candidate input must not contain outcome labels")
    combined = prepare(
        pd.concat([historical, future], ignore_index=True),
        pd.read_parquet(DATA / "player_seasons.parquet"),
    )
    selections = pd.read_csv(DATA / "career-model-metrics.csv")
    destination.mkdir()
    rows, model_info = [], []
    for endpoint, label, eligible in [
        ("primary", "target_breakout", "lag_primary_elite"),
        ("shallow", "target_shallow_breakout", "lag_shallow_elite"),
    ]:
        for position in ["QB", "RB", "WR", "TE"]:
            part = combined[(combined.position == position) & ~combined[eligible]]
            train = part[part.target_season.between(2016, 2025)]
            candidates = part[part.target_season == 2026]
            for family in ["base_rate"] + FAMILIES:
                if family == "base_rate":
                    probability = np.repeat(train[label].mean(), len(candidates))
                    info = {
                        "endpoint": endpoint,
                        "position": position,
                        "family": family,
                        "training_rows": len(train),
                        "training_events": int(train[label].sum()),
                        "probability": float(train[label].mean()),
                    }
                else:
                    choice = selections[
                        (selections.endpoint == endpoint)
                        & (selections.position == position)
                        & (selections.model == family)
                        & (selections.split == "validation")
                    ].iloc[0]
                    c = float(choice.C)
                    model = fit(train[MODELS[family]], train[label].astype(int), c)
                    probability = model.predict_proba(candidates[MODELS[family]])[:, 1]
                    filename = f"{endpoint}-{position}-{family}.joblib"
                    joblib.dump(model, destination / filename)
                    info = {
                        "endpoint": endpoint,
                        "position": position,
                        "family": family,
                        "C": c,
                        "training_rows": len(train),
                        "training_events": int(train[label].sum()),
                        "features": MODELS[family],
                        "model_file": filename,
                    }
                model_info.append(info)
                for (_, candidate), value in zip(candidates.iterrows(), probability):
                    rows.append(
                        {
                            "player_id": candidate.player_id,
                            "name": candidate["name"],
                            "position": position,
                            "season": 2026,
                            "endpoint": endpoint,
                            "model": family,
                            "unvalidated_probability": float(value),
                            "prior_rank": int(candidate.lag_rank),
                            "career_season": int(candidate.lag_career_season),
                        }
                    )
    pd.DataFrame(rows).to_csv(destination / "predictions.csv", index=False)
    future.to_parquet(destination / "candidate_universe.parquet", index=False)
    manifest = {
        "frozen_at_utc": now.isoformat(),
        "target_season": 2026,
        "status": "Prospective research artifact. No calibrated individual probability or winning-strategy claim.",
        "protocol": "Evaluate all frozen families; do not select a favorable family after seeing 2026 outcomes. C chosen using 2021–22 validation, model family panel frozen now after exploratory 2016–25 analysis; refit on 2016–25. Report Brier, log loss, PR/AUC, calibration and counts for primary and shallow prior-nonelite populations; also apply predeclared plausible-pool sensitivity.",
        "outcomes": "Same-position REG full-PPR season totals. Primary new top12 QB/24 RB/24 WR/12 TE versus prior year; shallow new top4 QB/12 RB/12 WR/4 TE. Missing next season is failure. Position transitions retained as failure of same-position outcome and audited separately.",
        "scope": "At least four positive-offense-snap games in 2025. No rookies or minimal prior participation. Already above endpoint threshold are ineligible, not assigned zero probability. Candidate universe reflects 2025 eligibility, not a verified 2026 roster.",
        "independence": "2023–25 has already been inspected. This does not retroactively preregister that historical test. Verify 2026 outcomes were unavailable at freeze time before treating the full season as prospective.",
        "python": platform.python_version(),
        "models": model_info,
        "input_sha256": {
            str(p): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in [
                DATA / "cohorts.parquet",
                DATA / "candidates_2026.parquet",
                DATA / "player_seasons.parquet",
                DATA / "career-model-metrics.csv",
                Path(__file__),
                Path("scripts/breakout/career.py"),
                Path("scripts/breakout/requirements.txt"),
            ]
        },
        "files_sha256": {
            p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(destination.iterdir())
        },
    }
    (destination / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(
        json.dumps(
            {
                "directory": str(destination),
                "prediction_rows": len(rows),
                "models": len(model_info),
                "frozen_at_utc": now.isoformat(),
            }
        )
    )


if __name__ == "__main__":
    main()
