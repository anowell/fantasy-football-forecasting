#!/usr/bin/env python3
"""Sign into ESPN in a browser and save a verified session locally."""
import argparse
import getpass
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from sync_espn import fetch

ROOT = Path(__file__).resolve().parent.parent
KEYS = ("ESPN_SWID", "ESPN_S2")


def cookie_header(values):
    if any(not isinstance(values.get(key), str) or not values[key] for key in KEYS):
        raise ValueError("Both ESPN cookies are required")
    if any(any(ord(c) < 33 or ord(c) > 126 or c in ";'\"" for c in values[key]) for key in KEYS):
        raise ValueError("Invalid cookie value; copy the cookie value only")
    return f"SWID={values['ESPN_SWID']}; espn_s2={values['ESPN_S2']}"


def save_credentials(path, values):
    cookie_header(values)
    original = path.read_text() if path.exists() else ""
    lines = [line for line in original.splitlines()
             if not re.match(r"\s*(?:export\s+)?(?:ESPN_SWID|ESPN_S2)\s*=", line)]
    lines.extend(f"{key}='{values[key]}'" for key in KEYS)
    fd, name = tempfile.mkstemp(prefix=".espn-login-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            stream.write("\n".join(lines) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def manual_login(league, team):
    import webbrowser
    webbrowser.open(f"https://fantasy.espn.com/football/team?leagueId={league}&teamId={team}")
    print("Sign in, then open browser DevTools → Application/Storage → Cookies → ESPN.")
    print("Copy each cookie's value. Input is hidden and does not enter shell history.")
    return {"ESPN_SWID": getpass.getpass("SWID: ").strip(),
            "ESPN_S2": getpass.getpass("espn_s2: ").strip()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manual", action="store_true", help="Paste cookies into hidden prompts if browser login is blocked")
    parser.add_argument("--league", type=int, default=1035376435)
    parser.add_argument("--team", type=int, default=3)
    parser.add_argument("--season", type=int)
    args = parser.parse_args()
    if args.league <= 0 or args.team <= 0:
        parser.error("League and team IDs must be positive")
    store = ROOT / "data/league.json"
    try:
        season = args.season or json.loads(store.read_text())["state"]["config"]["season"]
        if args.manual:
            values = manual_login(args.league, args.team)
        else:
            print("Opening ESPN. Sign in normally in the new window; it closes once league access is verified.", flush=True)
            result = subprocess.run(
                ["node", str(ROOT / "scripts/espn_login_browser.mjs"), str(args.league), str(args.team), str(season)],
                stdout=subprocess.PIPE, text=True, timeout=660, check=False)
            if result.returncode:
                raise ValueError("Browser login did not finish. Retry with: just login-espn --manual")
            values = json.loads(result.stdout)
        payload, _, _ = fetch(args.league, season, cookie_header(values))
        if (not isinstance(payload, dict) or payload.get("id") != args.league
                or payload.get("seasonId") != season
                or not any(team.get("id") == args.team for team in payload.get("teams", []))):
            raise ValueError("Session did not provide access to the requested league and team")
        save_credentials(ROOT / ".env", values)
        print(f"Connected to ESPN league {args.league}, team {args.team} ({season}).")
        print("Verified session saved to .env with owner-only permissions. Other settings were preserved.")
        print("Tell Codex login is complete so the team mapping and first roster sync can finish.")
    except (KeyboardInterrupt, EOFError):
        print("\nLogin canceled; saved credentials unchanged.", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
        message = str(error) if isinstance(error, ValueError) and not isinstance(error, json.JSONDecodeError) else "Login could not finish. Retry with: just login-espn --manual"
        print(message, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
