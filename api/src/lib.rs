use axum::{
    extract::{
        rejection::{JsonRejection, QueryRejection},
        DefaultBodyLimit, Query, State,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use fff::{CommandRequest, Database};
use fff_cli::AnalysisParams;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;

mod espn_sync;
pub mod markets;

#[derive(Clone)]
struct App {
    path: PathBuf,
    local_url: String,
}

pub fn router(path: impl Into<PathBuf>) -> Router {
    router_at(path, "http://127.0.0.1:3001".into())
}

pub fn router_at(path: impl Into<PathBuf>, local_url: String) -> Router {
    Router::new()
        .route("/api/snapshot", get(snapshot))
        .route(
            "/api/sync/espn",
            get(espn_sync::status).post(espn_sync::refresh),
        )
        .route("/api/events", get(events))
        .route("/api/export", get(export))
        .route("/api/search", get(search))
        .route("/api/strategies", get(strategies))
        .route("/api/issues", get(issues))
        .route("/api/data/sources", get(sources))
        .route("/api/schema", get(|| async { Json(fff_cli::schema()) }))
        .route("/api/analysis/board", get(board))
        .route("/api/analysis/view", get(view))
        .route("/api/analysis/team", get(team))
        .route("/api/analysis/decisions", get(decisions))
        .route("/api/analysis/player", get(player))
        .route("/api/analysis/waivers", get(waivers))
        .route("/api/analysis/markets", get(markets::get_markets))
        .route("/api/analysis/trades", get(trades))
        .route("/api/analysis/opponent", get(opponent))
        .route("/api/analysis/trade", post(trade))
        .route("/api/analysis/replay", post(replay))
        .route("/api/commands", post(command))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .fallback(|| async {
            ApiError(
                StatusCode::NOT_FOUND,
                "not_found",
                "Unknown API operation".into(),
            )
        })
        .with_state(App {
            path: path.into(),
            local_url,
        })
}

struct ApiError(StatusCode, &'static str, String);
impl From<fff::Error> for ApiError {
    fn from(error: fff::Error) -> Self {
        match error {
            fff::Error::Conflict { .. } => {
                Self(StatusCode::CONFLICT, "revision_conflict", error.to_string())
            }
            fff::Error::Invalid(_) | fff::Error::Json(_) => Self(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_request",
                error.to_string(),
            ),
            fff::Error::Io(_) => Self(
                StatusCode::INTERNAL_SERVER_ERROR,
                "store_error",
                error.to_string(),
            ),
        }
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error":{"code":self.1,"message":self.2}})),
        )
            .into_response()
    }
}
impl From<JsonRejection> for ApiError {
    fn from(e: JsonRejection) -> Self {
        Self(e.status(), "invalid_json", e.body_text())
    }
}
impl From<QueryRejection> for ApiError {
    fn from(e: QueryRejection) -> Self {
        Self(e.status(), "invalid_query", e.body_text())
    }
}

type ApiResult = Result<Json<Value>, ApiError>;
async fn read(
    app: App,
    op: impl FnOnce(Database) -> fff::Result<Value> + Send + 'static,
) -> ApiResult {
    tokio::task::spawn_blocking(move || op(fff::store::Store::new(app.path).read()?))
        .await
        .map_err(|e| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "worker_error",
                e.to_string(),
            )
        })?
        .map(Json)
        .map_err(Into::into)
}
async fn operation(
    app: App,
    name: &'static str,
    params: Result<Query<AnalysisParams>, QueryRejection>,
) -> ApiResult {
    let Query(params) = params?;
    read(app, move |db| fff_cli::read_operation(&db, name, &params)).await
}
macro_rules! read_handler {
    ($name:ident) => {
        async fn $name(
            State(app): State<App>,
            params: Result<Query<AnalysisParams>, QueryRejection>,
        ) -> ApiResult {
            operation(app, stringify!($name), params).await
        }
    };
}
async fn snapshot(
    State(app): State<App>,
    params: Result<Query<AnalysisParams>, QueryRejection>,
) -> ApiResult {
    let Query(params) = params?;
    read(app, move |db| {
        let mut state = fff_cli::state_at(&db, params.as_of)?;
        state.evidence.clear();
        state.rankings.clear();
        Ok(serde_json::to_value(state)?)
    })
    .await
}
async fn export(State(app): State<App>) -> ApiResult {
    read(app, |db| Ok(serde_json::to_value(db)?)).await
}
async fn events(
    State(app): State<App>,
    params: Result<Query<AnalysisParams>, QueryRejection>,
) -> ApiResult {
    let Query(params) = params?;
    read(app, move |db| {
        Ok(Value::Array(
            db.events
                .iter()
                .filter(|e| e.revision > params.after.unwrap_or(0))
                .map(compact_event)
                .collect(),
        ))
    })
    .await
}
fn compact_action(action: &fff::Action) -> Value {
    match action {
        fff::Action::Import { .. } => json!({"action":"import","players":[],"evidence":[]}),
        fff::Action::ImportRankings { .. } => json!({"action":"import_rankings","rankings":[]}),
        fff::Action::Batch { actions } => {
            json!({"action":"batch","actions":actions.iter().map(compact_action).collect::<Vec<_>>()})
        }
        _ => serde_json::to_value(action).expect("persisted event serialization"),
    }
}
fn compact_event(event: &fff::Event) -> Value {
    let mut value = json!({"revision":event.revision,"id":event.id,"recorded_at":event.recorded_at,"effective_at":event.effective_at,"source":event.source,"reason":event.reason,"action":compact_action(&event.action)});
    if let Some(requested) = &event.requested_action {
        value["requested_action"] = compact_action(requested);
    }
    if let fff::Action::Import { players, evidence } = &event.action {
        value["player_count"] = json!(players.len());
        value["evidence_count"] = json!(evidence.len());
        value["summary"] = json!(format!(
            "Imported {} players and {} evidence rows",
            players.len(),
            evidence.len()
        ));
    }
    value
}
read_handler!(search);
read_handler!(strategies);
read_handler!(issues);
read_handler!(sources);
read_handler!(board);
read_handler!(view);
read_handler!(team);
read_handler!(decisions);
read_handler!(player);
read_handler!(waivers);
read_handler!(trades);
read_handler!(opponent);

async fn command(
    State(app): State<App>,
    body: Result<Json<CommandRequest>, JsonRejection>,
) -> ApiResult {
    let Json(request) = body?;
    tokio::task::spawn_blocking(move || {
        {
            let mut state = fff::store::Store::new(app.path).execute(request)?;
            state.evidence.clear();
            state.rankings.clear();
            serde_json::to_value(state)
        }
        .map_err(fff::Error::from)
    })
    .await
    .map_err(|e| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "worker_error",
            e.to_string(),
        )
    })?
    .map(Json)
    .map_err(Into::into)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TradeRequest {
    team: String,
    transfers: Vec<fff::Transfer>,
    query: fff::Query,
}
async fn trade(
    State(app): State<App>,
    body: Result<Json<TradeRequest>, JsonRejection>,
) -> ApiResult {
    let Json(request) = body?;
    read(app, move |db| {
        fff_cli::trade_operation(&db, &request.team, &request.transfers, &request.query)
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayRequest {
    team: String,
    queries: Vec<fff::Query>,
}
async fn replay(
    State(app): State<App>,
    body: Result<Json<ReplayRequest>, JsonRejection>,
) -> ApiResult {
    let Json(request) = body?;
    read(app, move |db| {
        fff_cli::replay_operation(&db, &request.team, &request.queries)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
    };
    use tower::ServiceExt;

    async fn json_response(
        app: Router,
        method: &str,
        path: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn waiver_outlook_accepts_limits_and_rejects_invalid_controls() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        fff::store::Store::new(&path)
            .initialize(fff::demo::sized_database(4, 24))
            .unwrap();
        let app = router(&path);
        let (status, report) = json_response(app.clone(), "GET", "/api/analysis/waivers?team=brc&week=1&through_week=2&limit=1&horizon=remaining&optimism=0.5", Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(report["candidates"].as_array().unwrap().len(), 1);
        assert_eq!(report["horizon"], "remaining");
        assert_eq!(report["optimism"], 0.5);
        assert_eq!(
            report["candidates"][0]["weekly"].as_array().unwrap().len(),
            2
        );
        let (status, trades) = json_response(
            app.clone(),
            "GET",
            "/api/analysis/trades?team=brc&week=1&limit=1",
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(trades.as_array().unwrap().len() <= 1);
        for query in [
            "limit=0",
            "limit=1001",
            "limit=-1",
            "optimism=1.1",
            "optimism=-0.1",
            "optimism=NaN",
            "week=2&through_week=1",
            "week=0",
            "horizon=invalid",
            "unexpected=true",
        ] {
            let (status, _) = json_response(
                app.clone(),
                "GET",
                &format!("/api/analysis/waivers?team=brc&{query}"),
                Value::Null,
            )
            .await;
            assert!(status.is_client_error(), "{query}: {status}");
        }
        let (status, _) = json_response(
            app,
            "GET",
            "/api/analysis/trades?team=brc&limit=0",
            Value::Null,
        )
        .await;
        assert!(status.is_client_error());
    }

    #[tokio::test]
    async fn commands_are_durable_retryable_and_detect_stale_clients() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        let app = router(&path);
        let request = json!({"id":"team-create","expected_revision":0,"effective_at":fff::now(),"source":"http-test","action":{"action":"create_team","id":"abc","name":"ABC"}});
        let (status, first) =
            json_response(app.clone(), "POST", "/api/commands", request.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first["revision"], 1);
        let (status, retry) = json_response(app.clone(), "POST", "/api/commands", request).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(retry["revision"], 1);
        let stale = json!({"id":"other-create","expected_revision":0,"effective_at":fff::now(),"source":"http-test","action":{"action":"create_team","id":"def","name":"DEF"}});
        let (status, error) = json_response(app.clone(), "POST", "/api/commands", stale).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error["error"]["code"], "revision_conflict");
        let store = fff::store::Store::new(&path);
        store
            .execute(CommandRequest {
                id: "external-cli-equivalent".into(),
                expected_revision: Some(1),
                effective_at: fff::now(),
                source: "cli".into(),
                reason: None,
                action: fff::Action::CreateTeam {
                    id: "ghi".into(),
                    name: "GHI".into(),
                },
            })
            .unwrap();
        let (status, snapshot) = json_response(app, "GET", "/api/snapshot", Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(snapshot["revision"], 2);
        assert_eq!(snapshot["config"]["teams"].as_array().unwrap().len(), 2);
        assert_eq!(store.read().unwrap().events.len(), 2);
    }

    #[tokio::test]
    async fn upside_configuration_is_durable_and_board_sort_is_available() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        let db = fff::demo::sized_database(4, 24);
        let mut config = serde_json::to_value(&db.state.config).unwrap();
        fff::store::Store::new(&path).initialize(db).unwrap();
        config["upside_optimism"] = json!(1.0);
        config["value_projection"] = json!("upside");
        config["show_upside"] = json!(true);
        let app = router(&path);
        let (status, _) = json_response(
            app.clone(),
            "POST",
            "/api/commands",
            json!({
                "id":"configure-upside","effective_at":fff::now(),"source":"http-test",
                "action":{"action":"configure","config":config}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, board) = json_response(
            app,
            "GET",
            "/api/analysis/board?team=brc&week=1&sort=upside_points",
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(board["value_projection"], "upside");
        let points: Vec<_> = board["players"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|row| row["upside_points"].as_f64())
            .collect();
        assert!(!points.is_empty());
        assert!(points.windows(2).all(|pair| pair[0] >= pair[1]));
        let (_, reopened) = json_response(router(&path), "GET", "/api/snapshot", Value::Null).await;
        assert_eq!(reopened["config"]["upside_optimism"], 1.0);
        assert_eq!(reopened["config"]["value_projection"], "upside");
        config["upside_optimism"] = json!(1.1);
        let (status, _) = json_response(
            router(&path),
            "POST",
            "/api/commands",
            json!({
                "id":"invalid-upside","effective_at":fff::now(),"source":"http-test",
                "action":{"action":"configure","config":config}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        let (_, unchanged) =
            json_response(router(&path), "GET", "/api/snapshot", Value::Null).await;
        assert_eq!(unchanged["revision"], reopened["revision"]);
    }

    #[tokio::test]
    async fn rankings_sort_and_compact_import_preserve_full_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        let db = fff::demo::sized_database(4, 12);
        let id = db.state.players.keys().next().unwrap().clone();
        let revision = db.state.revision;
        fff::store::Store::new(&path).initialize(db).unwrap();
        let app = router(&path);
        let rank = json!({"player_id":id,"season":2026,"source":"ESPN draft rankings","format":"ppr","rank":4,"known_at":1,"effective_at":1});
        let (status, response) = json_response(app.clone(), "POST", "/api/commands", json!({"id":"rank-import","effective_at":1,"source":"test","action":{"action":"batch","actions":[{"action":"import","players":[],"evidence":[]},{"action":"import_rankings","rankings":[rank]}]}})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["rankings"], json!([]));
        let (_, board) = json_response(
            app.clone(),
            "GET",
            "/api/analysis/board?team=brc&sort=espn_rank",
            Value::Null,
        )
        .await;
        assert_eq!(board["players"][0]["player"]["id"], id);
        assert_eq!(board["players"][0]["espn_rank"], 4);
        assert_eq!(board["espn_rank_source"]["players"], 1);
        let (_, events) = json_response(
            app.clone(),
            "GET",
            &format!("/api/events?after={revision}"),
            Value::Null,
        )
        .await;
        assert_eq!(events[0]["action"]["actions"][1]["rankings"], json!([]));
        let (_, export) = json_response(app, "GET", "/api/export", Value::Null).await;
        assert_eq!(export["state"]["rankings"][0], rank);
    }

    #[tokio::test]
    async fn compact_snapshot_preserves_complete_export() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        let database = fff::demo::database();
        let evidence_count = database.state.evidence.len();
        let complete_state_bytes = serde_json::to_vec(&database.state).unwrap().len();
        fff::store::Store::new(&path)
            .initialize(database.clone())
            .unwrap();
        let app = router(&path);
        let (status, snapshot) =
            json_response(app.clone(), "GET", "/api/snapshot", Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert!(snapshot["evidence"].as_array().unwrap().is_empty());
        let (status, events) =
            json_response(app.clone(), "GET", "/api/events?after=1", Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(events.as_array().unwrap().len(), 1);
        assert_eq!(events[0]["evidence_count"], evidence_count);
        assert!(events[0]["action"]["evidence"]
            .as_array()
            .unwrap()
            .is_empty());
        assert!(events[0]["action"]["players"]
            .as_array()
            .unwrap()
            .is_empty());
        let event_bytes = serde_json::to_vec(&events).unwrap().len();
        assert!(event_bytes < 1000);
        eprintln!("compact incremental event bytes={event_bytes}");
        let (status, export) = json_response(app, "GET", "/api/export", Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            export["state"]["evidence"].as_array().unwrap().len(),
            evidence_count
        );
        assert!(
            export == serde_json::to_value(database).unwrap(),
            "Full export must preserve every persisted value"
        );
        eprintln!("demo evidence rows={evidence_count}, full state bytes={complete_state_bytes}, compact snapshot bytes={}, full export bytes={}", serde_json::to_vec(&snapshot).unwrap().len(), serde_json::to_vec(&export).unwrap().len());
    }

    #[tokio::test]
    async fn source_summary_matches_shared_dispatch_and_respects_cutoffs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        let db = fff::demo::sized_database(4, 6);
        fff::store::Store::new(&path)
            .initialize(db.clone())
            .unwrap();
        let app = router(&path);
        let (status, report) = json_response(
            app.clone(),
            "GET",
            "/api/data/sources?season=2026&week=18",
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let expected = fff_cli::read_operation(
            &db,
            "sources",
            &AnalysisParams {
                season: Some(2026),
                week: Some(18),
                as_of: report["as_of"].as_i64(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(report, expected);
        assert_eq!(report["sources"][0]["weeks"], json!([18]));
        assert_eq!(report["sources"][0]["players"], 6);
        let cutoff = db.events.last().unwrap().recorded_at - 1;
        let (status, before) = json_response(
            app,
            "GET",
            &format!("/api/data/sources?as_of={cutoff}"),
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(before["sources"], json!([]));
    }

    #[tokio::test]
    async fn failed_batch_does_not_persist_partial_roster_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("league.json");
        let mut db = Database::default();
        let apply = |db: &mut Database, id: &str, action: fff::Action| {
            fff::engine::apply(
                db,
                CommandRequest {
                    id: id.into(),
                    expected_revision: None,
                    effective_at: 1,
                    source: "test".into(),
                    reason: None,
                    action,
                },
                1,
            )
            .unwrap()
        };
        let config = fff::LeagueConfig {
            teams: vec![fff::Team {
                id: "a".into(),
                name: "A".into(),
            }],
            draft_order: vec!["a".into()],
            starters: vec![fff::Slot {
                id: "rb".into(),
                positions: vec!["RB".into()],
            }],
            bench_slots: 0,
            ..Default::default()
        };
        apply(&mut db, "config", fff::Action::Configure { config });
        let players = ["one", "two"]
            .into_iter()
            .map(|id| fff::Player {
                status_week: None,
                id: id.into(),
                name: id.into(),
                nfl_team: "SEA".into(),
                number: None,
                position: "RB".into(),
                bye_week: None,
                status: "active".into(),
            })
            .collect();
        apply(
            &mut db,
            "players",
            fff::Action::Import {
                players,
                evidence: vec![],
            },
        );
        apply(
            &mut db,
            "add",
            fff::Action::Add {
                team: "a".into(),
                player: "one".into(),
                slot: None,
                source: "manual".into(),
            },
        );
        let store = fff::store::Store::new(&path);
        store.initialize(db).unwrap();
        let app = router(&path);
        let request = |id: &str, actions: Value| json!({"id":id,"expected_revision":3,"effective_at":fff::now(),"source":"test","action":{"action":"batch","actions":actions}});
        let drop = json!({"action":"drop","team":"a","player":"one"});
        let bad_add = json!({"action":"add","team":"a","player":"missing","source":"waivers"});
        let (status, _) = json_response(
            app.clone(),
            "POST",
            "/api/commands",
            request("bad", json!([drop, bad_add])),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(store.read().unwrap().state.rosters[0].player_id, "one");
        assert_eq!(store.read().unwrap().events.len(), 3);
        let add = json!({"action":"add","team":"a","player":"two","source":"waivers"});
        let (status, value) = json_response(
            app,
            "POST",
            "/api/commands",
            request("swap", json!([add, drop])),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(value["revision"], 4);
        assert_eq!(value["rosters"].as_array().unwrap().len(), 1);
        assert_eq!(value["rosters"][0]["player_id"], "two");
    }

    #[tokio::test]
    async fn malformed_input_has_structured_errors() {
        let dir = tempfile::tempdir().unwrap();
        let app = router(dir.path().join("league.json"));
        let (status, error) = json_response(
            app.clone(),
            "POST",
            "/api/commands",
            json!({"action":"unknown"}),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(error["error"]["code"], "invalid_json");
        let (status, error) =
            json_response(app, "GET", "/api/analysis/board?week=nope", Value::Null).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"]["code"], "invalid_query");
    }
}
