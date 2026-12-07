//! Standalone Pi adapter for the `omni-agent-adapter/1` contract.
//!
//! The official Pi CLI is bundled next to this executable at
//! `vendor/pi/pi` by the Bridge release workflow.

use anyhow::Result;
use omni_agent_adapters::pi::PiBackend;
use omni_agent_adapters::protocol;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("--version" | "-V") => {
            println!("omni-pi-adapter {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("--help" | "-h") => {
            println!(
                "omni-pi-adapter {}\n\nUSAGE:\n    omni-pi-adapter [--version]\n\nWith no arguments, serves the omni-agent-adapter/1 contract over stdio.\nThe official Pi CLI is looked up through OMNI_PI_BIN, then vendor/pi/pi next to this executable, then PATH.",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
        Some(other) => anyhow::bail!("unknown argument `{other}`; try --help"),
        None => protocol::run(PiBackend::new()).await,
    }
}
