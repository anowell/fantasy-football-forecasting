use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Parser)]
#[command(
    name = "fff-api",
    about = "Serve the shared fantasy league core over HTTP"
)]
struct Args {
    #[arg(long, default_value = "data/league.json")]
    store: PathBuf,
    #[arg(long, default_value = "127.0.0.1:3001")]
    listen: SocketAddr,
    /// Initialize a synthetic sample league; refuses an existing store.
    #[arg(long)]
    demo: bool,
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.demo {
        fff::store::Store::new(&args.store).initialize(fff::demo::database())?;
    }
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    eprintln!("FFF API listening on http://{}", listener.local_addr()?);
    axum::serve(
        listener,
        fff_api::router_at(
            args.store,
            format!("http://127.0.0.1:{}", args.listen.port()),
        ),
    )
    .with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
    Ok(())
}
