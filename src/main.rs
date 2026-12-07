mod acceptance;
mod acceptance_api;
mod acceptance_approval;
mod acceptance_context;
#[cfg(test)]
mod acceptance_test_support;
mod acp_client;
mod adapter;
mod agent_plugins;
mod agent_resources;
mod agent_runtime_plugins;
mod ai_approval;
mod api;
mod app_state;
mod approval_policy;
mod bridge_settings;
mod built_in_plugins;
mod claude_hook;
mod claude_store;
mod client_auth_store;
mod desktop_gateway;
mod device_store;
mod environment_probe;
mod execution_health;
mod local_access;
mod logging;
mod mcp;
mod mcp_api;
mod message_projection;
mod metadata_persistence;
mod mobile_adb;
mod models;
mod pi_approval;
mod pi_plugin_store;
mod project_detection;
mod project_environment;
mod project_icon;
mod project_runtime;
mod push;
mod relay;
mod runtime_plugin;
mod scheduled_tasks;
mod secret_store;
mod session_ag_ui;
mod session_domain;
mod session_domain_store;
mod session_information;
mod session_status;
mod session_store;
mod session_trace;
mod session_uploads;
mod usage;
mod workspace_agent;

use std::{future::IntoFuture, net::SocketAddr, path::PathBuf, sync::Arc};

use anyhow::Result;
use app_state::AppState;
use axum::Router;
use clap::{Parser, Subcommand};
use tower_http::cors::{Any, CorsLayer};

#[derive(Parser)]
#[command(
    name = "omni-code-bridge",
    version,
    about = "Omni Code bridge CLI and server"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Configure the embedded Relay before starting the server
    Relay {
        #[arg(trailing_var_arg = true)]
        arguments: Vec<String>,
    },
    /// Manage Git worktrees, dependency sharing, and merge cleanup
    Worktree(omni_worktree::cli::WorktreeArgs),
    /// Inspect and lease project runtimes from an Agent session
    ProjectRuntime(project_runtime::agent::Args),
    /// Start the HTTP bridge server (default)
    Serve {
        #[arg(long, default_value = "8787")]
        port: u16,
        /// Enable verbose diagnostic logging
        #[arg(long)]
        debug: bool,
        /// Pi provider HTTP request timeout in seconds; 0 disables the timeout
        #[arg(
            long = "pi-request-timeout",
            env = "PI_HTTP_REQUEST_TIMEOUT_SECS",
            default_value_t = 300
        )]
        pi_request_timeout: u64,
        /// Rotate event cursors before serving a restored session database
        #[arg(long)]
        restored_session_store: bool,
    },
    /// Validate a bridge settings file without starting the server
    SettingsValidate {
        /// Settings file path. Defaults to the resolved bridge settings path.
        #[arg(long)]
        path: Option<PathBuf>,
    },
    /// Claude Code permission hook (invoked by Claude Code, not by users)
    ClaudePermissionHook {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        session_id: String,
        #[arg(long)]
        run_id: String,
        #[arg(long)]
        project_root: PathBuf,
    },
    /// Manage client authorization
    #[command(subcommand)]
    ClientAuth(ClientAuthCommand),
    /// Show recent agent command/response trace for a session
    SessionTrace {
        /// Session id, exact title, or partial title
        #[arg(long)]
        session: String,
        /// Number of recent command/response pairs to show
        #[arg(long, default_value_t = 5)]
        limit: usize,
    },
}

#[derive(Subcommand)]
enum ClientAuthCommand {
    /// Change this device's direct grant on this Bridge
    Grant {
        #[arg(value_enum)]
        action: client_auth_store::GrantAction,
        #[arg(long)]
        request_id: String,
    },
    /// Reject one pending direct connection request
    Reject {
        #[arg(long)]
        request_id: String,
    },
    /// List all client auth requests
    List {
        /// Emit a machine-readable list without access tokens
        #[arg(long)]
        json: bool,
        /// Show only pending requests
        #[arg(long)]
        pending: bool,
    },
    /// Approve one pending direct connection request
    Approve {
        /// The request ID to approve
        #[arg(long)]
        request_id: String,
    },
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("{error:?}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    load_bridge_env();

    let cli = Cli::parse();

    match cli.command {
        Some(Command::Relay { arguments }) => relay::cli(&arguments).await,
        Some(Command::Worktree(args)) => omni_worktree::cli::run(args),
        Some(Command::ProjectRuntime(args)) => project_runtime::agent::run(args).await,
        Some(Command::ClaudePermissionHook {
            state_dir,
            session_id,
            run_id,
            project_root,
        }) => claude_hook::run_permission_hook(state_dir, session_id, run_id, project_root).await,
        Some(Command::SettingsValidate { path }) => validate_settings_cli(path).await,
        Some(Command::ClientAuth(sub)) => handle_client_auth(sub).await,
        Some(Command::SessionTrace { session, limit }) => {
            session_trace::print_session_trace(&session, limit)
        }
        Some(Command::Serve {
            port,
            debug,
            pi_request_timeout,
            restored_session_store,
        }) => serve(port, debug, pi_request_timeout, restored_session_store).await,
        None => serve(8787, false, pi_request_timeout_from_env(), false).await,
    }
}

fn pi_request_timeout_from_env() -> u64 {
    std::env::var("PI_HTTP_REQUEST_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(300)
}

async fn serve(
    port: u16,
    debug: bool,
    pi_request_timeout: u64,
    restored_session_store: bool,
) -> Result<()> {
    pi::http::client::set_request_timeout_override(pi_request_timeout);
    logging::init(debug);
    let relay = relay::host(port)?;
    // Reserve the port before startup recovery can modify persisted turns.
    // A duplicate server must fail without interrupting the running server.
    let bind_ip = std::env::var("OMNI_CODE_BIND_IP").unwrap_or_else(|_| "0.0.0.0".into());
    let addr = SocketAddr::new(bind_ip.parse()?, port);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    if restored_session_store {
        app_state::rotate_restored_session_log().map_err(anyhow::Error::msg)?;
    }
    let mut state = AppState::new_strict().await?;
    state.relay_owner_hash = Some(relay::issue_local_owner_key(listener.local_addr()?.port())?);
    state.desktop_access_hash = Some(local_access::issue(listener.local_addr()?.port())?);
    state.relay = Some(relay.clone());
    let state = Arc::new(state);
    state.start_metadata_writer();
    state.start_stream_snapshot_flusher();
    let _turn_dispatch = state.start_turn_dispatch();
    workspace_agent::dispatch::start(&state);
    workspace_agent::start_background_analysis(&state);
    state.acceptance.start_maintenance();
    state
        .acceptance
        .resume_automations(Arc::clone(&state))
        .await;
    let app = router(Arc::clone(&state));

    relay.resume().await?;

    println!("Omni Code bridge listening on http://{addr}");

    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_received = Arc::clone(&shutdown);
    let draining_state = Arc::clone(&state);
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown_signal().await;
        draining_state.close_session_streams();
        shutdown_received.notify_one();
    })
    .into_future();
    tokio::pin!(server);
    let result = tokio::select! {
        result = &mut server => result,
        _ = shutdown.notified() => {
            if let Err(error) = state.flush_pending_session_metadata().await {
                eprintln!("failed to flush session metadata during shutdown: {error}");
            }
            // Event streams have been asked to close. Give ordinary requests
            // a bounded window to finish before the final metadata flush.
            tokio::time::timeout(std::time::Duration::from_secs(5), &mut server)
                .await
                .unwrap_or(Ok(()))
        }
    };
    relay.shutdown().await;
    state
        .flush_pending_session_metadata()
        .await
        .map_err(anyhow::Error::msg)?;
    result?;
    Ok(())
}

async fn shutdown_signal() {
    let interrupt = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            eprintln!("failed to listen for interrupt signal: {error}");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                eprintln!("failed to listen for termination signal: {error}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = interrupt => {},
        _ = terminate => {},
    }
}

async fn validate_settings_cli(path: Option<PathBuf>) -> Result<()> {
    let explicit_path = path.is_some();
    let path = path.unwrap_or_else(bridge_settings::settings_path);
    let settings = match bridge_settings::load_settings_from_path(&path).await? {
        Some(settings) => settings,
        None if explicit_path => {
            anyhow::bail!("bridge settings file not found: {}", path.display())
        }
        None => {
            let defaults = bridge_settings::BridgeSettings::default();
            bridge_settings::validate_bridge_settings(&defaults).map_err(anyhow::Error::msg)?;
            println!("No bridge settings at {}; using defaults.", path.display());
            return Ok(());
        }
    };
    bridge_settings::validate_bridge_settings(&settings).map_err(anyhow::Error::msg)?;

    println!("Bridge settings are valid: {}", path.display());
    println!("  model_providers: {}", settings.model_providers.len());
    println!("  acp_servers: {}", settings.acp_servers.len());
    Ok(())
}

async fn handle_client_auth(cmd: ClientAuthCommand) -> Result<()> {
    match cmd {
        ClientAuthCommand::Grant { action, request_id } => {
            let store = client_auth_store::ClientAuthStore::load().await;
            store.change_grant(&request_id, action).await?;
            println!("Direct grant updated.");
            Ok(())
        }
        ClientAuthCommand::Reject { request_id } => {
            let store = client_auth_store::ClientAuthStore::load().await;
            store.reject(&request_id).await?;
            println!("Rejected request {request_id}.");
            Ok(())
        }
        ClientAuthCommand::List { pending, json } => {
            let store = client_auth_store::ClientAuthStore::load().await;
            let mut records = store.list().await?;
            records.retain(|record| !pending || record.status == models::ClientAuthStatus::Pending);
            if json {
                for record in &mut records {
                    record.token = None;
                }
                let views: Vec<_> = records
                    .into_iter()
                    .map(models::ClientAuthRecord::with_deadline)
                    .collect();
                println!("{}", serde_json::to_string(&views)?);
                return Ok(());
            }

            if records.is_empty() {
                println!("No client auth requests found.");
                return Ok(());
            }

            for record in &records {
                let status = match record.status {
                    models::ClientAuthStatus::Pending => "pending",
                    models::ClientAuthStatus::Approved => "approved",
                    models::ClientAuthStatus::Rejected => "rejected",
                    models::ClientAuthStatus::Expired => "expired",
                    models::ClientAuthStatus::Withdrawn => "withdrawn",
                    models::ClientAuthStatus::Disabled => "disabled",
                };
                let device = record.device_name.as_deref().unwrap_or("(unknown)");
                println!(
                    "  request_id: {}\n  client_id:  {}\n  device:     {}\n  status:     {}\n  created_at: {}\n  request_deadline: {}\n  updated_at: {}\n",
                    record.request_id,
                    record.client_id,
                    device,
                    status,
                    record.created_at.to_rfc3339(),
                    record.request_deadline().to_rfc3339(),
                    record.updated_at.to_rfc3339(),
                );
            }
            Ok(())
        }
        ClientAuthCommand::Approve { request_id } => {
            let store = client_auth_store::ClientAuthStore::load().await;
            let record = store.approve(&request_id).await?;
            println!(
                "Approved direct request {} for client {}.",
                record.request_id, record.client_id
            );
            Ok(())
        }
    }
}

fn load_bridge_env() {
    let manifest_env = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".env");
    if manifest_env.is_file() {
        let _ = dotenvy::from_path_override(&manifest_env);
        return;
    }

    let _ = dotenvy::dotenv_override();
}

fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .merge(api::router())
        .merge(relay::router())
        .layer(axum::middleware::from_fn(api::enforce_client_protocol))
        .layer(axum::middleware::from_fn(relay::guard))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            local_access::guard,
        ))
        .with_state(state)
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        )
}

#[cfg(test)]
mod cli_version_tests {
    use super::Cli;
    use clap::{Parser, error::ErrorKind};

    #[test]
    fn client_auth_approval_requires_an_explicit_request() {
        let command = ["omni-code-bridge", "client-auth", "approve"];
        assert_eq!(
            Cli::try_parse_from(command).err().unwrap().kind(),
            ErrorKind::MissingRequiredArgument
        );
        assert!(
            Cli::try_parse_from(
                command
                    .into_iter()
                    .chain(["--request-id", "selected-request"])
            )
            .is_ok()
        );
    }

    #[test]
    fn compiled_bridge_version_is_available_without_starting_a_service() {
        let error = Cli::try_parse_from(["omni-code-bridge", "--version"])
            .err()
            .expect("version flag should exit before running the server");
        assert_eq!(error.kind(), ErrorKind::DisplayVersion);
        assert!(error.to_string().contains(env!("CARGO_PKG_VERSION")));
    }
}
