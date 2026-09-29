set dotenv-load

run *args:
    cargo run -p fff-cli --bin fff -- {{args}}

manage *args:
    cargo run -p fff-cli --bin fffmgr -- {{args}}

api *args:
    cargo run --release -p fff-api -- {{args}}

web:
    cd web && bun run dev

setup:
    cargo build --workspace
    cd web && bun install --frozen-lockfile

demo:
    cargo run -p fff-cli --bin fff -- data demo

import-nflverse roster_year stats_year:
    python3 scripts/import_nflverse.py --roster-year {{roster_year}} --stats-year {{stats_year}}
    cargo run -p fff-cli --bin fff -- data import data/nflverse-import.json

import-schedule season store="data/league.json":
    python3 scripts/import_schedule.py --season {{season}} --players "{{store}}"
    cargo run -p fff-cli --bin fff -- --store "{{store}}" data import data/schedule-import.json

import-espn season store="data/league.json":
    python3 scripts/import_espn.py --season {{season}} --players "{{store}}"
    cargo run -p fff-cli --bin fff -- --store "{{store}}" data import data/espn-import.json

import-sleeper season store="data/league.json":
    python3 scripts/import_sleeper.py --season {{season}} --players "{{store}}"
    cargo run -p fff-cli --bin fff -- --store "{{store}}" data import data/sleeper-import.json

import-fftoday season store="data/league.json":
    python3 scripts/import_fftoday.py --season {{season}} --players "{{store}}"
    cargo run -p fff-cli --bin fff -- --store "{{store}}" data import data/fftoday-import.json

check:
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace
    python3 -m unittest discover -s scripts -p 'test_*.py'
    cd web && bun run format:check
    cd web && bun run check
    cd web && bun run test
    cd web && bun run build

browser:
    cd web && bun run test:browser

benchmark players="500" teams="8":
    cargo run --release -p fff --example performance -- {{players}} {{teams}}

reconcile:
    cargo run --release -p fff --example reconcile -- data/nflverse-import.json

breakout-research python="python3" mode="--offline":
    {{python}} scripts/breakout/dataset.py {{mode}}
    {{python}} scripts/breakout/career.py
    {{python}} scripts/breakout/environment.py {{mode}}
    {{python}} scripts/breakout/pool_sensitivity.py
    {{python}} scripts/breakout/usage_proxies.py
    {{python}} scripts/breakout/plots.py

breakout-check python="python3":
    {{python}} -m unittest discover -s scripts/breakout -p 'test_*.py'

sync-espn store="data/league.json" map="data/league.espn-team-map.json":
    python3 scripts/sync_espn.py --players "{{store}}" --team-map "{{map}}" --apply

login-espn *args:
    python3 scripts/login_espn.py {{args}}

import-espn-league season through_week projection_week store="data/league.json":
    cargo build --release -p fff-cli --bin fffmgr
    python3 scripts/import_espn.py --season {{season}} --players "{{store}}"
    python3 scripts/import_sleeper.py --season {{season}} --players "{{store}}"
    python3 scripts/import_fftoday.py --season {{season}} --players "{{store}}" --offline --reprocess-cached
    python3 scripts/import_espn_league.py --season {{season}} --through-week {{through_week}} --projection-week {{projection_week}} --players "{{store}}" --supplement data/espn-import.json --supplement data/sleeper-import.json --supplement data/fftoday-import.json --apply
