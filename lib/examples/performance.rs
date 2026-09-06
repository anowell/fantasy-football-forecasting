use fff::*;
use serde_json::json;
use std::{hint::black_box, io::Write, time::Instant};

fn timed<T>(count: usize, mut operation: impl FnMut() -> T) -> serde_json::Value {
    let mut times = Vec::with_capacity(count);
    for _ in 0..count {
        let start = Instant::now();
        black_box(operation());
        times.push(start.elapsed().as_secs_f64() * 1000.);
    }
    times.sort_by(f64::total_cmp);
    json!({"samples":count,"min_ms":times[0],"median_ms":times[count/2],"p95_ms":times[((count as f64*0.95).ceil() as usize-1).min(count-1)]})
}
fn main() -> Result<()> {
    let players = std::env::args()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(500);
    let teams = std::env::args()
        .nth(2)
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let start = Instant::now();
    let db = demo::sized_database(teams, players);
    let preparation_ms = start.elapsed().as_secs_f64() * 1000.;
    let bytes = serde_json::to_vec(&db)?;
    let mut compact = db.state.clone();
    compact.evidence.clear();
    let temp = tempfile::tempdir()?;
    let store = store::Store::new(temp.path().join("league.json"));
    let initialize = Instant::now();
    store.initialize(db.clone())?;
    let initialize_ms = initialize.elapsed().as_secs_f64() * 1000.;
    let mut index = 0;
    let writes = timed(10, || {
        index += 1;
        store
            .execute(CommandRequest {
                id: format!("bench-{index}"),
                expected_revision: None,
                effective_at: now(),
                source: "benchmark".into(),
                reason: None,
                action: Action::Configure {
                    config: db.state.config.clone(),
                },
            })
            .unwrap()
    });
    let query = Query {
        season: 2026,
        week: Some(1),
        as_of: now(),
    };
    let board = timed(10, || {
        analysis::draft_board(&db.state, "brc", &query).unwrap()
    });
    let season = Query {
        week: None,
        ..query
    };
    let season_board = timed(10, || {
        analysis::draft_board(&db.state, "brc", &season).unwrap()
    });
    let mut checksum = 0;
    let unbuffered = if players <= 120 {
        timed(3, || {
            let file = std::fs::File::create(temp.path().join("direct.json")).unwrap();
            serde_json::to_writer(file, &db).unwrap();
        })
    } else {
        serde_json::Value::Null
    };
    let buffered = timed(3, || {
        let file = std::fs::File::create(temp.path().join("buffered.json")).unwrap();
        let mut writer = std::io::BufWriter::with_capacity(65536, file);
        serde_json::to_writer(&mut writer, &db).unwrap();
        writer.flush().unwrap();
    });
    let result = json!({"fixture":"synthetic-v1","players":players,"teams":teams,"evidence_rows":db.state.evidence.len(),
        "preparation_ms":preparation_ms,"database_bytes":bytes.len(),"compact_state_bytes":serde_json::to_vec(&compact)?.len(),
        "json_parse":timed(10,||serde_json::from_slice::<Database>(&bytes).unwrap()),
        "json_serialize":timed(10,||serde_json::to_vec(&db).unwrap()),
        "store_initialize_ms":initialize_ms,"store_read":timed(10,||store.read().unwrap()),"store_write":writes,
        "week_board":board,"season_board":season_board,
        "fuzzy_search":timed(100,||{let rows=engine::search(&db.state,"jrd sea qb");checksum+=rows.len();rows}),
        "unbuffered_file_serialize":unbuffered,"buffered_file_serialize":buffered,"search_checksum":checksum,
        "method":"Release build; timings use Instant; first samples retained; no claim of cold OS cache. File-serialization comparison excludes fsync; Store includes locking, parse, validation, serialization, fsync and atomic rename. Peak RSS measured by /usr/bin/time -l."});
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}
