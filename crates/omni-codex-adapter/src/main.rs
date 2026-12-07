//! Standalone Codex adapter for the `omni-agent-adapter/1` contract.
//!
//! Speaks JSON-RPC over stdio and translates to the `codex app-server`
//! protocol. Published as a per-platform artifact by the Bridge release
//! workflow; the Bridge spawns it like any other adapter plugin.

mod adapter;
mod auth;
mod util;

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("--doctor") => {
            let (ok, report) = adapter::doctor().await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if !ok {
                std::process::exit(1);
            }
            Ok(())
        }
        Some("--version" | "-V") => {
            println!("omni-codex-adapter {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("--help" | "-h") => {
            println!(
                "omni-codex-adapter {}\n\nUSAGE:\n    omni-codex-adapter [--doctor|--version]\n\nWith no arguments, serves the omni-agent-adapter/1 contract over stdio.",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
        Some(other) => {
            anyhow::bail!("unknown argument `{other}`; try --help");
        }
        None => adapter::run().await,
    }
}
