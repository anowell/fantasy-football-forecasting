pub mod analysis;
pub mod demo;
pub mod engine;
pub mod inseason;
pub mod model;
pub mod rankings;
pub mod replay;
pub mod scoring;
pub mod sources;
pub mod store;
mod vbd;

pub use model::*;
pub use scoring::{Scoring, StatLine};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("Revision conflict: expected {expected}, current {actual}")]
    Conflict { expected: u64, actual: u64 },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}
pub type Result<T> = std::result::Result<T, Error>;

pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
