#!/usr/bin/env python3
"""Refresh verified bye weeks while preserving the existing player pool."""
import argparse
import hashlib
import json
from pathlib import Path

from import_nflverse import SCHEDULE_URL, apply_byes, schedule_byes, source


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", type=int, required=True)
    parser.add_argument("--players", type=Path, default=Path("data/league.json"))
    parser.add_argument("--cache", type=Path, default=Path("data/raw/nflverse"))
    parser.add_argument("--output", type=Path, default=Path("data/schedule-import.json"))
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    raw = args.players.read_bytes()
    payload = json.loads(raw)
    state = payload.get("state", payload)
    if "config" in state and state["config"]["season"] != args.season:
        raise ValueError("Schedule season differs from the league season")
    players = state["players"]
    players = list(players.values()) if isinstance(players, dict) else players
    rows, manifest = source(args.cache, f"schedule-{args.season}", SCHEDULE_URL, args.offline)
    byes = schedule_byes(rows, args.season)
    apply_byes(players, byes)
    args.output.write_text(json.dumps({"players": players, "evidence": []}, separators=(",", ":")) + "\n")
    report = {"season": args.season, "source": manifest, "input_sha256": hashlib.sha256(raw).hexdigest(),
              "players": len(players), "players_with_byes": sum(p["bye_week"] is not None for p in players),
              "byes": byes, "output_sha256": hashlib.sha256(args.output.read_bytes()).hexdigest()}
    args.output.with_suffix(".manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
