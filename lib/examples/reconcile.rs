use fff::{Evidence, Player, Scoring};
use serde::Deserialize;
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Deserialize)]
struct Import {
    players: Vec<Player>,
    evidence: Vec<Evidence>,
}
#[derive(Deserialize)]
struct Reference {
    player_id: String,
    week: u8,
    points: f64,
    ppr: f64,
    additional_lost_fumbles: f64,
    fumble_recovery_tds: f64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = PathBuf::from(
        std::env::args()
            .nth(1)
            .unwrap_or_else(|| "data/nflverse-import.json".into()),
    );
    let imported: Import = serde_json::from_reader(std::fs::File::open(&path)?)?;
    let references: Vec<Reference> =
        serde_json::from_reader(std::fs::File::open(path.with_extension("reference.json"))?)?;
    let by_key: BTreeMap<_, _> = imported
        .evidence
        .iter()
        .map(|e| ((e.player_id.as_str(), e.week), e))
        .collect();
    let mut failures = vec![];
    let mut max_error = 0_f64;
    let mut explained_differences = vec![];
    for reference in &references {
        let evidence = by_key[&(reference.player_id.as_str(), Some(reference.week))];
        let adjustment =
            -2. * reference.additional_lost_fumbles + 6. * reference.fumble_recovery_tds;
        if adjustment != 0. {
            explained_differences.push(serde_json::json!({"player_id":reference.player_id,"week":reference.week,"additional_lost_fumbles":reference.additional_lost_fumbles,"fumble_recovery_tds":reference.fumble_recovery_tds,"points_adjustment":adjustment}));
        }
        for (mode, expected, scoring) in [
            ("standard", reference.points, Scoring::no_ppr()),
            ("ppr", reference.ppr, Scoring::ppr()),
        ] {
            let actual = evidence.scored(&scoring).ok_or("Missing stats")?;
            let error = (actual - (expected + adjustment)).abs();
            max_error = max_error.max(error);
            if error > 0.011 {
                failures.push(serde_json::json!({"player_id":reference.player_id,"week":reference.week,"mode":mode,"expected":expected,"actual":actual,"error":error}));
            }
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(
            &serde_json::json!({"players":imported.players.len(),"weekly_rows":references.len(),"score_comparisons":references.len()*2,"max_unexplained_absolute_error":max_error,"unexplained_mismatches":failures,"explained_reference_differences":explained_differences,
        "reference_formula":"https://github.com/nflverse/nflfastR/blob/master/R/calculate_stats.R#L600-L618",
        "comparison":"FFF includes all lost fumbles and fumble-recovery TDs; nflverse reference excludes some. Compare after these explicit stat-based adjustments."})
        )?
    );
    if !failures.is_empty() {
        std::process::exit(1);
    }
    Ok(())
}
