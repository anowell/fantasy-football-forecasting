#!/usr/bin/env python3
"""Export scientific figures from the final breakout research CSVs."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import PercentFormatter

DATA = Path(__file__).resolve().parents[2] / "data/research/breakouts"
POSITIONS = ["QB", "RB", "WR", "TE"]
BUCKETS = ["year2", "year3", "year4-5", "year6+"]
BUCKET_LABELS = ["Year 2", "Year 3", "Years 4–5", "Year 6+"]
MODELS = ["career", "usage", "momentum"]
MODEL_LABELS = ["Career\n+ draft", "+ Usage", "+ Two-year\nhistory"]
COLORS = {"Broad cohort": "#286F9B", "Plausible pool": "#C47927"}


def export(figure, output: Path, stem: str, description: str):
    for extension in ["png", "svg"]:
        figure.savefig(
            output / f"{stem}.{extension}",
            dpi=220,
            facecolor="white",
            metadata={"Description": description},
        )
    plt.close(figure)


def first_ever_rates(data: Path, output: Path):
    frame = pd.read_csv(data / "career-first-ever-experience.csv")
    figure, axes = plt.subplots(2, 2, figsize=(12, 8), sharey=True)
    ceiling = max(0.1, float(frame["mean"].max()) * 1.35)
    for axis, position in zip(axes.flat, POSITIONS):
        part = frame[frame.position == position].set_index("career_bucket").loc[BUCKETS]
        bars = axis.bar(BUCKET_LABELS, part["mean"], color="#257D83", width=0.62)
        for bar, (_, row) in zip(bars, part.iterrows()):
            axis.annotate(
                f"{row['mean']:.1%}\n{int(row['sum'])}/{int(row['size'])}",
                (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                xytext=(0, 5),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=10,
            )
        axis.set_title(position, loc="left", fontweight="bold")
        axis.set_ylim(0, ceiling)
        axis.yaxis.set_major_formatter(PercentFormatter(1, decimals=0))
        axis.grid(axis="y", alpha=0.2)
        axis.set_axisbelow(True)
        axis.spines[["top", "right"]].set_visible(False)
    for axis in axes[:, 0]:
        axis.set_ylabel("First-ever threshold success rate")
    figure.suptitle(
        "First-ever fantasy breakouts by career stage",
        x=0.07,
        y=0.97,
        ha="left",
        fontsize=18,
        fontweight="bold",
    )
    figure.text(
        0.07,
        0.925,
        "2016–2025 · full PPR · QB12 / RB24 / WR24 / TE12 · labels show events / eligible player-seasons",
        fontsize=11,
    )
    figure.text(
        0.07,
        0.075,
        "Descriptive and conditional, not causal: players leave this risk set after their first elite season.\n"
        "At least four prior appearances; rookies excluded; disappeared players retained. Career year is NFL tenure.\n"
        "Position changes cannot count as same-position breakouts. These are population rates, not individual probabilities.",
        fontsize=10,
        linespacing=1.5,
        va="top",
        color="#444444",
    )
    figure.subplots_adjust(
        left=0.07, right=0.98, bottom=0.17, top=0.865, hspace=0.34, wspace=0.17
    )
    export(
        figure,
        output,
        "first-ever-career-rates",
        "Source: career-first-ever-experience.csv. Descriptive conditional incidence, not causal effects or individual probabilities.",
    )


def brier_improvement(data: Path, output: Path):
    cohorts = {
        "Broad cohort": pd.read_csv(data / "career-model-metrics.csv"),
        "Plausible pool": pd.read_csv(data / "pool-sensitivity-metrics.csv"),
    }
    cohorts = {
        name: frame[(frame.endpoint == "primary") & (frame.split == "test")]
        for name, frame in cohorts.items()
    }
    figure, axes = plt.subplots(1, 4, figsize=(15, 6), sharey=True)
    changes = []
    for axis, position in zip(axes, POSITIONS):
        counts = []
        for cohort_number, (cohort, frame) in enumerate(cohorts.items()):
            part = frame[frame.position == position].set_index("model")
            production = part.loc["production"]
            delta = production.brier - part.loc[MODELS, "brier"]
            changes.extend(delta.tolist())
            axis.bar(
                np.arange(len(MODELS)) + (cohort_number - 0.5) * 0.36,
                delta,
                width=0.34,
                color=COLORS[cohort],
                label=cohort,
            )
            counts.append(f"{cohort}: {int(production.events)}/{int(production.n)}")
        axis.set_title(position, loc="left", fontsize=14, fontweight="bold", pad=46)
        axis.text(
            0,
            1.02,
            "\n".join(counts),
            transform=axis.transAxes,
            fontsize=9,
            va="bottom",
        )
        axis.axhline(0, color="#333333", linewidth=1)
        axis.set_xticks(np.arange(len(MODELS)), MODEL_LABELS, fontsize=10)
        axis.grid(axis="y", alpha=0.2)
        axis.set_axisbelow(True)
        axis.spines[["top", "right"]].set_visible(False)
    spread = max(max(changes) - min(changes), 0.001)
    axes[0].set_ylim(
        min(0, min(changes)) - spread * 0.12, max(0, max(changes)) + spread * 0.12
    )
    axes[0].set_ylabel(
        "Brier reduction versus prior production\nPositive values are better",
        fontsize=11,
    )
    figure.suptitle(
        "Do extra predictors help among plausible draft choices?",
        x=0.075,
        y=0.97,
        ha="left",
        fontsize=18,
        fontweight="bold",
    )
    figure.text(
        0.075,
        0.91,
        "Primary endpoint · 2023–2025 holdout · nested feature additions · panel labels show events / player-seasons",
        fontsize=11,
    )
    figure.legend(
        *axes[0].get_legend_handles_labels(),
        loc="upper left",
        bbox_to_anchor=(0.075, 0.235),
        frameon=False,
        ncols=2,
        fontsize=10,
    )
    figure.text(
        0.075,
        0.16,
        "Exploratory pool: prior rank ≤ QB24 / RB60 / WR80 / TE36, OR career year ≤ 3 and NFL draft round ≤ 3; not historical fantasy ADP.\n"
        "Train 2016–2020; select regularization on 2021–2022; refit through 2022. Prior production includes points, PPG, and games.\n"
        "Only three holdout seasons; no significance claim. Better Brier does not establish calibrated individual probabilities.",
        fontsize=10,
        linespacing=1.5,
        va="top",
        color="#444444",
    )
    figure.subplots_adjust(left=0.075, right=0.985, bottom=0.32, top=0.71, wspace=0.15)
    export(
        figure,
        output,
        "brier-improvement-pool-sensitivity",
        "Sources: career-model-metrics.csv and pool-sensitivity-metrics.csv. Positive Brier reduction is better; exploratory comparisons without significance claims.",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DATA)
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    output = args.output_dir or args.data_dir / "figures"
    output.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {"font.family": "DejaVu Sans", "svg.fonttype": "none", "axes.labelsize": 11}
    )
    first_ever_rates(args.data_dir, output)
    brier_improvement(args.data_dir, output)
    print(output)


if __name__ == "__main__":
    main()
