//! Standalone Claude Code adapter for the `omni-agent-adapter/1` contract.

use anyhow::Result;
use omni_agent_adapters::claude::ClaudeBackend;
use omni_agent_adapters::protocol;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("--version" | "-V") => {
            println!("omni-claude-adapter {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("--help" | "-h") => {
            println!(
                "omni-claude-adapter {}\n\nUSAGE:\n    omni-claude-adapter [--version]\n\nWith no arguments, serves the omni-agent-adapter/1 contract over stdio.\nSet OMNI_CLAUDE_BIN to override the `claude` executable.",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
        Some(other) => anyhow::bail!("unknown argument `{other}`; try --help"),
        None => protocol::run(ClaudeBackend::new()).await,
    }
}
