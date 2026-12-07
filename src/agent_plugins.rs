use std::{collections::HashSet, path::PathBuf, process::Stdio, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::Mutex,
};

use crate::{
    adapter,
    agent_runtime_plugins::{self, NativeLaunch},
    api::authorize_request,
    app_state::AppState,
    mcp::{self, Peer},
    models::{AgentKind, ApiError, ApiResponse},
};

const LIMIT: u64 = 4 * 1024 * 1024;
const DEADLINE: Duration = Duration::from_secs(85);
static CODEX_WRITES: Mutex<()> = Mutex::const_new(());
static CLAUDE_WRITES: Mutex<()> = Mutex::const_new(());

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Agent {
    Codex,
    Claude,
}

#[derive(Default, Deserialize)]
struct Options {
    #[serde(default)]
    available: bool,
    runtime_plugin_id: Option<String>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Install,
    Enable,
    Disable,
    Update,
    Uninstall,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mutation {
    id: String,
    operation: Operation,
}

#[derive(Debug, Serialize)]
struct Plugin {
    id: String,
    name: String,
    source: String,
    version: Option<String>,
    scope: String,
    installed: bool,
    enabled: Option<bool>,
    can_install: bool,
    can_toggle: bool,
    can_update: bool,
    can_uninstall: bool,
    #[serde(skip)]
    marketplace_path: Option<String>,
    #[serde(skip)]
    native_name: String,
}

impl Plugin {
    fn allows(&self, operation: Operation) -> bool {
        match operation {
            Operation::Install => self.can_install,
            Operation::Enable | Operation::Disable => self.can_toggle,
            Operation::Update => self.can_update,
            Operation::Uninstall => self.can_uninstall,
        }
    }
}

#[derive(Debug, Serialize)]
struct Catalog {
    plugins: Vec<Plugin>,
    partial: bool,
}

#[derive(Default, Serialize)]
struct MutationResult {
    needs_auth: bool,
}

pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new().route("/v2/agent-plugins/{agent}", get(list).post(change))
}

fn error(status: StatusCode, message: impl Into<String>) -> ApiError {
    ApiError {
        status,
        message: message.into(),
    }
}

fn native_error(agent: Agent, err: anyhow::Error) -> ApiError {
    // Native diagnostics can include marketplace URIs, credentials, or local paths.
    let reason = err.to_string();
    if reason.contains("Configuration changed") {
        return error(
            StatusCode::CONFLICT,
            "Plugin settings changed. Refresh before saving.",
        );
    }
    if reason == "plugin operation requires native confirmation" {
        return error(
            StatusCode::CONFLICT,
            "This plugin requires confirmation in Claude Code. Complete the operation there, then refresh.",
        );
    }
    let label = match agent {
        Agent::Codex => "Codex",
        Agent::Claude => "Claude Code",
    };
    error(
        StatusCode::BAD_GATEWAY,
        format!(
            "{label} could not complete the plugin request. Check the agent version, configured marketplaces, and account access, then refresh."
        ),
    )
}

async fn list(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(agent): Path<Agent>,
    Query(options): Query<Options>,
) -> Result<Json<ApiResponse<Catalog>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let data = tokio::time::timeout(DEADLINE, async {
        let runtime = extension_launch(&state, agent, options.runtime_plugin_id.as_deref()).await?;
        match agent {
            Agent::Codex => {
                let peer = codex_peer(runtime.as_ref()).await?;
                codex_catalog(&peer, options.available).await
            }
            Agent::Claude => claude_catalog(runtime.as_ref(), options.available).await,
        }
    })
    .await
    .map_err(|_| {
        error(
            StatusCode::GATEWAY_TIMEOUT,
            "Plugin list request timed out. Refresh to try again.",
        )
    })?
    .map_err(|err| native_error(agent, err))?;
    Ok(Json(ApiResponse { data }))
}

async fn change(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(agent): Path<Agent>,
    Query(options): Query<Options>,
    Json(input): Json<Mutation>,
) -> Result<Json<ApiResponse<MutationResult>>, ApiError> {
    authorize_request(&headers, &state).await?;
    if !valid_id(&input.id) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Use an exact plugin identifier from the catalog.",
        ));
    }
    let lock = match agent {
        Agent::Codex => &CODEX_WRITES,
        Agent::Claude => &CLAUDE_WRITES,
    };
    let _guard = lock.try_lock().map_err(|_| {
        error(
            StatusCode::CONFLICT,
            "Another plugin operation is in progress. Refresh after it completes.",
        )
    })?;
    let runtime = extension_launch(&state, agent, options.runtime_plugin_id.as_deref())
        .await
        .map_err(|error| native_error(agent, error))?;
    let data = tokio::time::timeout(DEADLINE, apply(runtime.as_ref(), agent, input))
        .await
        .map_err(|_| {
            error(
                StatusCode::GATEWAY_TIMEOUT,
                "Plugin operation timed out. Refresh to check the result before retrying.",
            )
        })??;
    Ok(Json(ApiResponse { data }))
}

fn valid_id(id: &str) -> bool {
    let (name, market) = match id.split_once('@') {
        Some(parts) => parts,
        None => return false,
    };
    fn valid_part(part: &str) -> bool {
        !part.is_empty()
            && part.as_bytes()[0].is_ascii_alphanumeric()
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    }
    id.len() <= 240 && valid_part(name) && valid_part(market)
}

async fn extension_launch(
    state: &AppState,
    agent: Agent,
    plugin_id: Option<&str>,
) -> Result<Option<NativeLaunch>> {
    let kind = match agent {
        Agent::Codex => AgentKind::Codex,
        Agent::Claude => AgentKind::ClaudeCode,
    };
    match plugin_id {
        Some(id) => {
            let settings = state.bridge_settings().await;
            if agent_runtime_plugins::adapter_plugin_enabled(&settings, id) {
                let program = match kind {
                    AgentKind::Codex => Some(adapter::codex_binary_path()),
                    AgentKind::ClaudeCode => {
                        adapter::resolve_command_path("claude").map(PathBuf::from)
                    }
                    _ => None,
                };
                program
                    .map(|program| NativeLaunch::for_binary(program))
                    .context("the agent CLI is not installed on this Bridge host")
                    .map(Some)
            } else {
                agent_runtime_plugins::launch_for_plugin(&settings, id, kind).map(Some)
            }
        }
        None => state.native_agent_launch(kind).await,
    }
}

async fn apply(
    runtime: Option<&NativeLaunch>,
    agent: Agent,
    input: Mutation,
) -> Result<MutationResult, ApiError> {
    let install = input.operation == Operation::Install;
    let peer = match agent {
        Agent::Codex => Some(
            codex_peer(runtime)
                .await
                .map_err(|err| native_error(agent, err))?,
        ),
        Agent::Claude => None,
    };
    let catalog = match &peer {
        Some(peer) => codex_catalog(peer, install).await,
        None => claude_catalog(runtime, install).await,
    }
    .map_err(|err| native_error(agent, err))?;
    let plugin = catalog
        .plugins
        .iter()
        .filter(|plugin| plugin.id == input.id)
        .find(|plugin| plugin.scope == "user")
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                "Plugin is unavailable in the user's catalog. Refresh the list.",
            )
        })?;
    let done = match input.operation {
        Operation::Install => plugin.installed,
        Operation::Enable => plugin.enabled == Some(true),
        Operation::Disable => plugin.enabled == Some(false),
        _ => false,
    };
    if done {
        return Ok(MutationResult::default());
    }
    if !plugin.allows(input.operation) {
        return Err(error(
            StatusCode::CONFLICT,
            "This operation is unavailable for the current plugin state or scope.",
        ));
    }
    match &peer {
        Some(peer) => apply_codex(peer, plugin, input.operation).await,
        None => apply_claude(runtime, plugin, input.operation).await,
    }
    .map_err(|err| native_error(agent, err))
}

fn home() -> Result<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .context("Resolve the Bridge user's home directory")
}

async fn codex_peer(runtime: Option<&NativeLaunch>) -> Result<Arc<Peer>> {
    let cwd = home()?;
    Peer::from_child(adapter::spawn_codex_app_server(&cwd, runtime)?, &cwd).await
}

async fn codex_catalog(peer: &Peer, available: bool) -> Result<Catalog> {
    let response = if available {
        peer.rpc("plugin/list", json!({})).await?
    } else {
        match peer.rpc("plugin/installed", json!({})).await {
            Ok(response) => response,
            Err(err) if err.to_string().contains("-32601") => {
                peer.rpc("plugin/list", json!({})).await?
            }
            Err(err) => return Err(err),
        }
    };
    parse_codex(response, available)
}

fn parse_codex(response: Value, available: bool) -> Result<Catalog> {
    let groups = response["marketplaces"]
        .as_array()
        .context("Missing Codex plugin catalog")?;
    let mut plugins = Vec::new();
    let mut seen = HashSet::new();
    for group in groups {
        let Some(source) = group["name"].as_str() else {
            continue;
        };
        let path = group["path"].as_str().map(ToOwned::to_owned);
        for item in group["plugins"].as_array().into_iter().flatten() {
            let (Some(id), Some(name), Some(installed)) = (
                item["id"].as_str(),
                item["name"].as_str(),
                item["installed"].as_bool(),
            ) else {
                continue;
            };
            if !valid_id(id) || (!installed && !available) || !seen.insert(id) {
                continue;
            }
            let allowed = item["availability"]
                .as_str()
                .is_none_or(|state| state == "AVAILABLE")
                && item["installPolicy"]
                    .as_str()
                    .is_none_or(|policy| policy == "AVAILABLE");
            plugins.push(Plugin {
                id: id.to_owned(),
                name: name.to_owned(),
                scope: "user".into(),
                source: source.to_owned(),
                version: item["localVersion"]
                    .as_str()
                    .or_else(|| item["version"].as_str())
                    .map(ToOwned::to_owned),
                installed,
                enabled: item["enabled"].as_bool().filter(|_| installed),
                can_install: !installed
                    && allowed
                    && item["mustShowInstallationInterstitial"] != true,
                can_toggle: installed && allowed && item["enabled"].is_boolean(),
                can_uninstall: installed && allowed,
                can_update: false,
                marketplace_path: path.clone(),
                native_name: name.to_owned(),
            });
        }
    }
    Ok(Catalog {
        plugins,
        partial: response["marketplaceLoadErrors"]
            .as_array()
            .is_some_and(|errors| !errors.is_empty()),
    })
}

async fn apply_codex(peer: &Peer, plugin: &Plugin, operation: Operation) -> Result<MutationResult> {
    let mut result = MutationResult::default();
    match operation {
        Operation::Install => {
            let params = match &plugin.marketplace_path {
                Some(path) => json!({"pluginName": plugin.native_name, "marketplacePath": path}),
                None => {
                    json!({"pluginName": plugin.native_name, "remoteMarketplaceName": plugin.source})
                }
            };
            let response = peer.rpc("plugin/install", params).await?;
            result.needs_auth = response["appsNeedingAuth"]
                .as_array()
                .is_some_and(|items| !items.is_empty());
        }
        Operation::Uninstall => {
            peer.rpc("plugin/uninstall", json!({"pluginId":plugin.id}))
                .await?;
        }
        Operation::Enable | Operation::Disable => {
            let path = mcp::config_path("default")?;
            mcp::edit_codex_config(&path, None, |doc| {
                set_codex_enabled(doc, &plugin.id, operation == Operation::Enable)
            })
            .await?;
        }
        Operation::Update => bail!("Codex does not expose per-plugin update"),
    }
    Ok(result)
}

fn set_codex_enabled(doc: &mut toml_edit::DocumentMut, id: &str, enabled: bool) -> Result<()> {
    use toml_edit::{Item, Table, value};
    if doc.get("plugins").is_none() {
        doc["plugins"] = Item::Table(Table::new());
    }
    let plugins = doc
        .get_mut("plugins")
        .and_then(Item::as_table_like_mut)
        .context("Invalid Codex plugins table")?;
    if plugins.get(id).is_none() {
        plugins.insert(id, Item::Table(Table::new()));
    }
    let plugin = plugins
        .get_mut(id)
        .and_then(Item::as_table_like_mut)
        .context("Invalid Codex plugin table")?;
    plugin.insert("enabled", value(enabled));
    Ok(())
}

async fn claude_catalog(runtime: Option<&NativeLaunch>, available: bool) -> Result<Catalog> {
    let mut args = vec!["plugin", "list", "--json"];
    if available {
        args.push("--available");
    }
    parse_claude(claude_json(runtime, &args).await?, available)
}

fn parse_claude(response: Value, include_available: bool) -> Result<Catalog> {
    let installed = response
        .as_array()
        .or_else(|| response["installed"].as_array())
        .context("Missing Claude Code plugin list")?;
    let mut plugins = Vec::new();
    let mut seen = HashSet::new();
    for item in installed {
        let (Some(id), Some(scope)) = (item["id"].as_str(), item["scope"].as_str()) else {
            continue;
        };
        if !valid_id(id) || !seen.insert((id, scope)) {
            continue;
        }
        let (name, source) = id.split_once('@').unwrap();
        let user = scope == "user";
        let enabled = item["enabled"].as_bool();
        plugins.push(Plugin {
            id: id.into(),
            name: name.into(),
            source: source.into(),
            scope: scope.into(),
            version: item["version"].as_str().map(ToOwned::to_owned),
            installed: true,
            enabled,
            can_install: false,
            can_toggle: user && enabled.is_some(),
            can_uninstall: user,
            can_update: user,
            marketplace_path: None,
            native_name: name.into(),
        });
    }
    if include_available {
        for item in response["available"]
            .as_array()
            .context("Missing Claude Code marketplace list")?
        {
            let Some(id) = item["pluginId"].as_str() else {
                continue;
            };
            if !valid_id(id) || !seen.insert((id, "user")) {
                continue;
            }
            let (name, source) = id.split_once('@').unwrap();
            plugins.push(Plugin {
                id: id.into(),
                name: item["name"].as_str().unwrap_or(name).into(),
                source: source.into(),
                scope: "user".into(),
                version: item["version"].as_str().map(ToOwned::to_owned),
                installed: false,
                enabled: None,
                can_install: true,
                can_toggle: false,
                can_uninstall: false,
                can_update: false,
                marketplace_path: None,
                native_name: name.into(),
            });
        }
    }
    Ok(Catalog {
        plugins,
        partial: false,
    })
}

fn claude_action_args(id: &str, operation: Operation) -> [&str; 6] {
    let command = match operation {
        Operation::Install => "install",
        Operation::Enable => "enable",
        Operation::Disable => "disable",
        Operation::Update => "update",
        Operation::Uninstall => "uninstall",
    };
    ["plugin", command, "--json", "--scope", "user", id]
}

async fn apply_claude(
    runtime: Option<&NativeLaunch>,
    plugin: &Plugin,
    operation: Operation,
) -> Result<MutationResult> {
    let mut args = claude_action_args(&plugin.id, operation).to_vec();
    if operation == Operation::Uninstall {
        args.insert(2, "--keep-data");
    }
    claude_json(runtime, &args).await?;
    Ok(MutationResult::default())
}

async fn claude_json(runtime: Option<&NativeLaunch>, args: &[&str]) -> Result<Value> {
    let mut command = runtime
        .map(NativeLaunch::command)
        .unwrap_or_else(|| Command::new("claude"));
    let mut child = command
        .args(args)
        .current_dir(home()?)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let stdout = child.stdout.take().context("Missing Claude Code stdout")?;
    let stderr = child.stderr.take().context("Missing Claude Code stderr")?;
    let (status, data, diagnostics) =
        tokio::try_join!(child.wait(), bounded(stdout), bounded(stderr))?;
    let decoded: Option<Value> = serde_json::from_slice(&data).ok();
    if !status.success()
        || decoded
            .as_ref()
            .and_then(|doc| doc["outcome"].as_str())
            .is_some_and(|outcome| outcome != "ok")
    {
        if decoded
            .as_ref()
            .is_some_and(|doc| doc.get("shownCommand").is_some())
            || String::from_utf8_lossy(&diagnostics).contains("--accept-command")
        {
            bail!("plugin operation requires native confirmation");
        }
        bail!("Claude Code returned an unsuccessful plugin response");
    }
    decoded.context("Invalid Claude Code JSON response")
}

async fn bounded(pipe: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut data = Vec::new();
    pipe.take(LIMIT + 1).read_to_end(&mut data).await?;
    if data.len() as u64 > LIMIT {
        return Err(std::io::Error::other("Native plugin response is too large"));
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_catalog_only_allows_mutation_of_user_entries() {
        let catalog = parse_claude(
            json!({"installed": [
            {"id":"demo@main","scope":"project","enabled":true},
            {"id":"demo@main","scope":"user","enabled":false}
        ], "available":[{"pluginId":"more@main","name":"More"}]}),
            true,
        )
        .unwrap();
        assert_eq!(catalog.plugins.len(), 3);
        assert!(!catalog.plugins[0].allows(Operation::Disable));
        assert!(catalog.plugins[1].allows(Operation::Enable));
        assert!(catalog.plugins[1].allows(Operation::Update));
        assert!(catalog.plugins[2].allows(Operation::Install));
        assert!(!valid_id("--all@main"));
        assert!(!valid_id("demo@--scope"));
        assert_eq!(
            claude_action_args("demo@main", Operation::Disable),
            [
                "plugin",
                "disable",
                "--json",
                "--scope",
                "user",
                "demo@main"
            ]
        );
    }

    #[test]
    fn codex_catalog_preserves_marketplace_paths_internally_and_applies_policy() {
        let catalog = parse_codex(json!({"marketplaces":[{"name":"main","path":"/fixture/catalog", "plugins":[
            {"id":"first@main","name":"first","installed":true,"enabled":false,"installPolicy":"AVAILABLE"},
            {"id":"managed@main","name":"managed","installed":true,"enabled":true,"availability":"DISABLED_BY_ADMIN"},
            {"id":"review@main","name":"review","installed":false,"mustShowInstallationInterstitial":true},
            {"id":"available@main","name":"available","installed":false,"installPolicy":"AVAILABLE"}
        ]}], "marketplaceLoadErrors":[{}]}), true).unwrap();
        assert!(catalog.partial);
        assert!(catalog.plugins[0].allows(Operation::Enable));
        assert!(!catalog.plugins[1].allows(Operation::Uninstall));
        assert!(!catalog.plugins[2].allows(Operation::Install));
        assert!(catalog.plugins[3].allows(Operation::Install));
        assert!(
            !serde_json::to_string(&catalog)
                .unwrap()
                .contains("/fixture/catalog")
        );
    }

    #[test]
    fn codex_toggle_handles_literal_ids_and_preserves_other_settings() {
        let mut doc = r#"
model = "existing"
[plugins."demo.name@main"]
enabled = true
custom = "keep"
[plugins."another@main"]
enabled = true
"#
        .parse::<toml_edit::DocumentMut>()
        .unwrap();
        set_codex_enabled(&mut doc, "demo.name@main", false).unwrap();
        assert_eq!(
            doc["plugins"]["demo.name@main"]["enabled"].as_bool(),
            Some(false)
        );
        assert_eq!(
            doc["plugins"]["demo.name@main"]["custom"].as_str(),
            Some("keep")
        );
        assert_eq!(
            doc["plugins"]["another@main"]["enabled"].as_bool(),
            Some(true)
        );
        assert_eq!(doc["model"].as_str(), Some("existing"));
    }
}
