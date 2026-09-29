use crate::{ApiError, App};
use axum::{extract::State, http::StatusCode, Json};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use tokio::sync::Mutex;

static SYNC: Mutex<()> = Mutex::const_new(());

fn read_status(store: &Path) -> Value {
    std::fs::read(store.with_extension("espn-sync.json"))
        .ok().and_then(|raw| serde_json::from_slice(&raw).ok())
        .unwrap_or_else(|| json!({"status":"not_connected","message":"ESPN rosters have not been synced. Run just login-espn, then refresh.","last_success":null}))
}

pub(crate) async fn status(State(app): State<App>) -> Json<Value> {
    Json(read_status(&app.path))
}

pub(crate) async fn refresh(State(app): State<App>) -> Result<Json<Value>, ApiError> {
    let _guard = SYNC.try_lock().map_err(|_| {
        ApiError(
            StatusCode::CONFLICT,
            "sync_busy",
            "ESPN refresh is already running".into(),
        )
    })?;
    let store = fff::store::Store::new(&app.path).read()?;
    let mut command = tokio::process::Command::new("python3");
    let output_path = app.path.with_extension("espn-snapshot.json");
    let team_map = app.path.with_extension("espn-team-map.json");
    let cache_dir = app
        .path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("raw");
    command
        .args([
            "scripts/sync_espn.py",
            "--apply",
            "--season",
            &store.state.config.season.to_string(),
            "--api-url",
            &app.local_url,
        ])
        .arg("--players")
        .arg(&app.path)
        .arg("--output")
        .arg(&output_path)
        .arg("--roster-cache")
        .arg(cache_dir.join("nflverse"))
        .arg("--espn-cache")
        .arg(cache_dir.join("espn"))
        .arg("--cache")
        .arg(cache_dir.join("espn-league"))
        .kill_on_drop(true);
    if team_map.exists() {
        command.arg("--team-map").arg(&team_map);
    }
    let result = tokio::time::timeout(Duration::from_secs(90), command.output()).await;
    let mut report = match result {
        Ok(Ok(output)) => serde_json::from_slice::<Value>(&output.stdout).ok().filter(Value::is_object)
            .unwrap_or_else(|| json!({"status":"failed","message":"ESPN sync did not return a valid report; previous roster retained."})),
        _ => json!({"status":"failed","message":"ESPN sync could not finish; previous roster retained."}),
    };
    let previous = read_status(&app.path);
    let succeeded = matches!(report["status"].as_str(), Some("synced" | "unchanged"));
    if !succeeded {
        for key in ["scoring", "warnings", "scoring_period_id"] {
            if !previous[key].is_null() {
                report[key] = previous[key].clone();
            }
        }
    }
    report["checked_at"] = json!(fff::now());
    report["last_success"] = if succeeded {
        report["observed_at"].clone()
    } else {
        previous["last_success"].clone()
    };
    report["league_id"] = json!(1035376435u64);
    report["team_id"] = json!(3);
    let status_path = app.path.with_extension("espn-sync.json");
    let temp = status_path.with_extension("json.tmp");
    std::fs::write(
        &temp,
        serde_json::to_vec(&report).map_err(fff::Error::from)?,
    )
    .map_err(fff::Error::from)?;
    std::fs::rename(temp, status_path).map_err(fff::Error::from)?;
    Ok(Json(report))
}
