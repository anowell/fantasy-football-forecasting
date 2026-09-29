use fff::analysis::{waiver_outlook, WaiverHorizon, WaiverOptions};
use std::time::Instant;

fn main() -> fff::Result<()> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "data/league.json".into());
    let read = Instant::now();
    let database = fff::store::Store::new(&path).read()?;
    let read_ms = read.elapsed().as_secs_f64() * 1000.;
    let state = &database.state;
    let team = state
        .config
        .my_team
        .as_deref()
        .ok_or_else(|| fff::Error::Invalid("my_team is required".into()))?;
    let query = fff::Query {
        season: state.config.season,
        week: Some(1),
        as_of: fff::now(),
    };
    for optimism in [0., 1.] {
        let options = WaiverOptions {
            through_week: 17,
            horizon: WaiverHorizon::Remaining,
            optimism,
            limit: 30,
            projection_source: None,
            position: None,
        };
        let mut samples = Vec::new();
        let mut result = None;
        for _ in 0..5 {
            let start = Instant::now();
            result = Some(waiver_outlook(state, team, &query, &options)?);
            samples.push(start.elapsed().as_secs_f64() * 1000.);
        }
        samples.sort_by(f64::total_cmp);
        let report = result.unwrap();
        println!(
            "{}",
            serde_json::json!({"store":path,"revision":state.revision,"players":state.players.len(),"evidence":state.evidence.len(),"roster":state.rosters.iter().filter(|entry| entry.team_id == team).count(),"read_ms":read_ms,"optimism":optimism,"samples_ms":samples,"median_ms":samples[2],"candidates":report.candidates.len(),"response_bytes":serde_json::to_vec(&report)?.len()})
        );
    }
    Ok(())
}
