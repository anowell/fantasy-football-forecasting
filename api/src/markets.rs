use crate::ApiError;
use axum::{
    extract::{rejection::QueryRejection, Query},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, LazyLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

const SCOREBOARD: &str = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard";
const MAX_BYTES: usize = 2 * 1024 * 1024;
const TTL: Duration = Duration::from_secs(300);
const RETRY: Duration = Duration::from_secs(30);
type Cache = HashMap<MarketQuery, Arc<Mutex<CacheEntry>>>;
static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(|| Mutex::new(HashMap::new()));
static CLIENT: LazyLock<Result<reqwest::Client, reqwest::Error>> = LazyLock::new(|| {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .connect_timeout(Duration::from_secs(3))
        .redirect(reqwest::redirect::Policy::none())
        // ESPN rejects unrecognized client prefixes, even on its public scoreboard.
        .user_agent("curl/8.7.1 (fff/0.2)")
        .build()
});

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MarketQuery {
    pub season: u16,
    pub week: u8,
}

#[derive(Clone, Debug, Serialize)]
pub struct MarketSnapshot {
    pub total: Option<f64>,
    pub home_spread: Option<f64>,
    pub home_moneyline: Option<f64>,
    pub away_moneyline: Option<f64>,
    pub home_implied_points: Option<f64>,
    pub away_implied_points: Option<f64>,
}
#[derive(Clone, Debug, Serialize)]
pub struct GameMarket {
    pub game_id: String,
    pub home: String,
    pub away: String,
    pub kickoff: String,
    pub status: String,
    pub provider: Option<String>,
    pub provider_updated_at: Option<u64>,
    pub opening: MarketSnapshot,
    pub latest: MarketSnapshot,
    pub warnings: Vec<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct Markets {
    pub season: u16,
    pub week: u8,
    pub source_url: String,
    pub fetched_at: u64,
    pub provider_updated_at: Option<u64>,
    pub stale: bool,
    pub home_spread_convention: &'static str,
    pub warnings: Vec<String>,
    pub games: Vec<GameMarket>,
}
#[derive(Default)]
struct CacheEntry {
    value: Option<Markets>,
    checked_at: Option<Instant>,
    error: Option<String>,
}
impl CacheEntry {
    async fn get<F, Fut>(&mut self, now: Instant, fetch: F) -> Result<Markets, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Markets, String>>,
    {
        let ttl = if self.error.is_some() { RETRY } else { TTL };
        if self
            .checked_at
            .is_none_or(|checked| now.duration_since(checked) >= ttl)
        {
            match fetch().await {
                Ok(value) => {
                    self.value = Some(value);
                    self.error = None;
                }
                Err(error) => self.error = Some(error),
            }
            self.checked_at = Some(now);
        }
        match self.value.clone() {
            Some(mut value) => {
                if let Some(error) = &self.error {
                    value.stale = true;
                    value.warnings.push(format!(
                        "Refresh failed; showing last observed markets. {error}"
                    ));
                }
                Ok(value)
            }
            None => Err(self
                .error
                .clone()
                .unwrap_or_else(|| "Market data unavailable".into())),
        }
    }
}

pub(crate) async fn get_markets(
    query: Result<Query<MarketQuery>, QueryRejection>,
) -> Result<Json<Markets>, ApiError> {
    let Query(query) = query?;
    if !(2000..=2100).contains(&query.season) || !(1..=18).contains(&query.week) {
        return Err(ApiError(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
            "Markets require season 2000–2100 and regular-season week 1–18".into(),
        ));
    }
    let entry = {
        let mut cache = CACHE.lock().await;
        if cache.len() >= 64 && !cache.contains_key(&query) {
            let evict = cache
                .iter()
                .find(|(_, entry)| Arc::strong_count(entry) == 1)
                .map(|(key, _)| *key);
            if let Some(key) = evict {
                cache.remove(&key);
            } else {
                return Err(ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "market_unavailable",
                    "Market requests busy; retry shortly".into(),
                ));
            }
        }
        cache.entry(query).or_default().clone()
    };
    let result = entry
        .lock()
        .await
        .get(Instant::now(), || fetch_markets(query))
        .await;
    result
        .map(Json)
        .map_err(|error| ApiError(StatusCode::BAD_GATEWAY, "market_unavailable", error))
}
fn source_url(query: MarketQuery) -> String {
    format!(
        "{SCOREBOARD}?dates={}&seasontype=2&week={}&limit=1000",
        query.season, query.week
    )
}
async fn fetch_markets(query: MarketQuery) -> Result<Markets, String> {
    let client = CLIENT
        .as_ref()
        .map_err(|_| "Market HTTP client unavailable")?;
    fetch_from(client, &source_url(query), query).await
}
async fn fetch_from(
    client: &reqwest::Client,
    url: &str,
    query: MarketQuery,
) -> Result<Markets, String> {
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|_| "ESPN market request failed or timed out")?
        .error_for_status()
        .map_err(|error| {
            format!(
                "ESPN market source returned HTTP {}",
                error.status().map(|status| status.as_u16()).unwrap_or(0)
            )
        })?;
    if response
        .content_length()
        .is_some_and(|size| size > MAX_BYTES as u64)
    {
        return Err("ESPN market response exceeded size limit".into());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "ESPN market response interrupted")?
    {
        if bytes.len() + chunk.len() > MAX_BYTES {
            return Err("ESPN market response exceeded size limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    let value: Value =
        serde_json::from_slice(&bytes).map_err(|_| "ESPN returned invalid market JSON")?;
    let fetched_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    parse_markets(&value, query, fetched_at)
}
fn number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| {
            value
                .as_str()?
                .trim()
                .trim_start_matches(['o', 'u'])
                .parse()
                .ok()
        })
        .filter(|value| value.is_finite())
}
fn snapshot(odds: &Value, branch: &str) -> MarketSnapshot {
    let latest = branch == "close";
    let total = number(&odds["total"]["over"][branch]["line"])
        .or_else(|| number(&odds["total"]["under"][branch]["line"]))
        .or_else(|| latest.then(|| number(&odds["overUnder"])).flatten())
        .filter(|value| *value > 0.0);
    let home_spread = number(&odds["pointSpread"]["home"][branch]["line"])
        .or_else(|| number(&odds["pointSpread"]["away"][branch]["line"]).map(|line| -line))
        .or_else(|| latest.then(|| number(&odds["spread"])).flatten());
    MarketSnapshot {
        total,
        home_spread,
        home_moneyline: number(&odds["moneyline"]["home"][branch]["odds"]),
        away_moneyline: number(&odds["moneyline"]["away"][branch]["odds"]),
        home_implied_points: total
            .zip(home_spread)
            .map(|(total, spread)| (total - spread) / 2.0),
        away_implied_points: total
            .zip(home_spread)
            .map(|(total, spread)| (total + spread) / 2.0),
    }
}
fn parse_markets(value: &Value, query: MarketQuery, fetched_at: u64) -> Result<Markets, String> {
    if value["season"]["year"].as_u64() != Some(query.season.into())
        || value["season"]["type"].as_u64() != Some(2)
        || value["week"]["number"].as_u64() != Some(query.week.into())
    {
        return Err("ESPN returned a different season or week".into());
    }
    let events = value["events"]
        .as_array()
        .ok_or("ESPN market response has no events list")?;
    let mut warnings = vec!["Observed market context; provider update time is unavailable. Latest is not a verified final closing line. Team implied points are game points, not fantasy projections.".into()];
    let mut games = Vec::new();
    for event in events {
        let competition = &event["competitions"][0];
        let team = |side| {
            competition["competitors"]
                .as_array()?
                .iter()
                .find(|team| team["homeAway"] == side)?["team"]["abbreviation"]
                .as_str()
        };
        let (Some(game_id), Some(home), Some(away), Some(kickoff)) = (
            event["id"].as_str(),
            team("home"),
            team("away"),
            event["date"].as_str(),
        ) else {
            warnings.push("Skipped an event with missing game identity or teams".into());
            continue;
        };
        let odds = &competition["odds"][0];
        let latest = snapshot(odds, "close");
        let mut game_warnings = Vec::new();
        if latest.total.is_none() || latest.home_spread.is_none() {
            game_warnings.push("Total or spread unavailable; implied points require both".into());
        }
        games.push(GameMarket {
            game_id: game_id.into(),
            home: home.into(),
            away: away.into(),
            kickoff: kickoff.into(),
            status: event["status"]["type"]["name"]
                .as_str()
                .unwrap_or("unknown")
                .into(),
            provider: odds["provider"]["name"].as_str().map(str::to_owned),
            provider_updated_at: None,
            opening: snapshot(odds, "open"),
            latest,
            warnings: game_warnings,
        });
    }
    Ok(Markets { season: query.season, week: query.week, source_url: source_url(query), fetched_at,
        provider_updated_at: None, stale: false,
        home_spread_convention: "Negative home_spread favors home; positive favors away. Home implied points = (total - home_spread) / 2.",
        warnings, games })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn fixture() -> Value {
        json!({"season":{"year":2026,"type":2},"week":{"number":1},"events":[{
        "id":"game-1","date":"2026-09-13T17:00Z","status":{"type":{"name":"STATUS_SCHEDULED"}},
        "competitions":[{"competitors":[{"homeAway":"away","team":{"abbreviation":"GB"}},
            {"homeAway":"home","team":{"abbreviation":"MIN"}}],"odds":[{
            "provider":{"name":"Draft Kings"},"spread":-99,"overUnder":99,
            "pointSpread":{"home":{"open":{"line":"+1.5"},"close":{"line":"-1.5"}}},
            "total":{"over":{"open":{"line":"o44.5"},"close":{"line":"o46.5"}}},
            "moneyline":{"home":{"open":{"odds":"+105"},"close":{"odds":"-122"}},
                "away":{"close":{"odds":"+102"}}}
        }]}]}]})
    }
    fn query() -> MarketQuery {
        MarketQuery {
            season: 2026,
            week: 1,
        }
    }
    #[test]
    fn opening_and_latest_keep_side_sign_and_game_point_semantics() {
        let markets = parse_markets(&fixture(), query(), 123).unwrap();
        let game = &markets.games[0];
        assert_eq!((&*game.home, &*game.away), ("MIN", "GB"));
        assert_eq!(game.opening.home_spread, Some(1.5));
        assert_eq!(game.opening.home_implied_points, Some(21.5));
        assert_eq!(game.latest.home_implied_points, Some(24.0));
        assert_eq!(game.latest.away_implied_points, Some(22.5));
        assert_eq!(game.latest.home_moneyline, Some(-122.0));
        assert_eq!(markets.provider_updated_at, None);
        assert_eq!(markets.fetched_at, 123);
    }
    #[test]
    fn missing_odds_are_null_and_wrong_week_is_rejected() {
        let mut value = fixture();
        value["events"][0]["competitions"][0]["odds"] = json!([]);
        let markets = parse_markets(&value, query(), 1).unwrap();
        assert_eq!(markets.games[0].latest.total, None);
        assert_eq!(markets.games[0].latest.home_implied_points, None);
        assert!(!markets.games[0].warnings.is_empty());
        assert!(parse_markets(&value, MarketQuery { week: 2, ..query() }, 1).is_err());
    }
    #[test]
    fn away_side_fallback_is_inverted_without_inventing_opening_lines() {
        let odds =
            json!({"spread":3,"overUnder":48.5,"pointSpread":{"away":{"close":{"line":"-3"}}}});
        let latest = snapshot(&odds, "close");
        assert_eq!(latest.home_spread, Some(3.0));
        assert_eq!(latest.home_implied_points, Some(22.75));
        assert_eq!(snapshot(&odds, "open").total, None);
    }
    #[tokio::test]
    async fn cache_keeps_last_observation_and_backs_off_after_failure() {
        let mut cache = CacheEntry::default();
        let now = Instant::now();
        cache
            .get(now, || async { parse_markets(&fixture(), query(), 10) })
            .await
            .unwrap();
        let hit = cache
            .get(now + Duration::from_secs(1), || async {
                panic!("cached request fetched")
            })
            .await
            .unwrap();
        assert_eq!(hit.fetched_at, 10);
        let stale = cache
            .get(now + TTL, || async { Err("offline".into()) })
            .await
            .unwrap();
        assert!(stale.stale);
        assert_eq!(stale.fetched_at, 10);
        assert!(stale
            .warnings
            .iter()
            .any(|warning| warning.contains("offline")));
        cache
            .get(now + TTL + Duration::from_secs(1), || async {
                panic!("failed source retried immediately")
            })
            .await
            .unwrap();
        let recovered = cache
            .get(now + TTL + RETRY, || async {
                parse_markets(&fixture(), query(), 20)
            })
            .await
            .unwrap();
        assert!(!recovered.stale);
        assert_eq!(recovered.fetched_at, 20);
    }
    #[tokio::test]
    async fn http_source_validates_payload_and_bounds_response_size() {
        use axum::{routing::get, Router};
        let app = Router::new()
            .route("/valid", get(|| async { Json(fixture()) }))
            .route("/invalid", get(|| async { "not json" }))
            .route("/large", get(|| async { "x".repeat(MAX_BYTES + 1) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = CLIENT.as_ref().unwrap();
        let valid = fetch_from(client, &format!("http://{address}/valid"), query())
            .await
            .unwrap();
        assert_eq!(valid.games[0].latest.total, Some(46.5));
        assert!(valid.fetched_at > 0);
        let invalid = fetch_from(client, &format!("http://{address}/invalid"), query())
            .await
            .unwrap_err();
        assert!(invalid.contains("invalid market JSON"));
        let large = fetch_from(client, &format!("http://{address}/large"), query())
            .await
            .unwrap_err();
        assert!(large.contains("size limit"));
        server.abort();
    }
    #[tokio::test]
    async fn concurrent_requests_share_one_fetch() {
        let entry = Mutex::new(CacheEntry::default());
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let request = || async {
            entry
                .lock()
                .await
                .get(Instant::now(), || async {
                    calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::task::yield_now().await;
                    parse_markets(&fixture(), query(), 10)
                })
                .await
                .unwrap()
        };
        tokio::join!(request(), request());
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    }
}
