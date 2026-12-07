use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex as StdMutex, OnceLock,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, patch, post},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    io::AsyncWriteExt,
    sync::{Mutex, Notify},
};

use crate::{
    adapter,
    api::authorize_request,
    app_state::AppState,
    bridge_settings::{
        AgentRuntimeLifecycle, AgentRuntimePolicy, BridgeSettings, validate_agent_runtime_policy,
    },
    models::{
        AcpProfile, AcpServerConfig, AgentInstallResult, AgentKind, AgentReadiness, AgentSummary,
        ApiError, ApiFormat, ApiResponse,
    },
};

const PROVIDER_PREFIX: &str = "plugin:";
const ARTIFACT_LIMIT: usize = 128 * 1024 * 1024;
static INSTALLATION: Mutex<()> = Mutex::const_new(());

struct RuntimeProcessSlot {
    active: StdMutex<usize>,
    max: AtomicU32,
    notify: Notify,
}

pub(crate) struct RuntimeProcessActivity {
    notify: Notify,
    waiting: AtomicBool,
    active_work: AtomicBool,
}

impl RuntimeProcessActivity {
    fn new() -> Self {
        Self {
            notify: Notify::new(),
            waiting: AtomicBool::new(false),
            active_work: AtomicBool::new(false),
        }
    }

    pub(crate) fn touch(&self) {
        self.notify.notify_one();
    }

    pub(crate) fn set_waiting(&self, waiting: bool) {
        self.waiting.store(waiting, Ordering::Release);
        self.notify.notify_one();
    }

    pub(crate) fn set_active_work(&self, active: bool) {
        self.active_work.store(active, Ordering::Release);
        self.notify.notify_one();
    }

    fn holds_timeout(&self) -> bool {
        self.waiting.load(Ordering::Acquire) || self.active_work.load(Ordering::Acquire)
    }
}

/// Bridge-owned process accounting for agent runtime plugins. The plugin only
/// supplies an executable. Bridge decides how many instances may run and how
/// they are shut down. Provider session references carry conversation context
/// when a short-lived adapter process is recreated for the next turn.
pub(crate) struct RuntimeProcessManager {
    slots: StdMutex<BTreeMap<String, Arc<RuntimeProcessSlot>>>,
}

impl RuntimeProcessManager {
    pub(crate) fn new() -> Self {
        Self {
            slots: StdMutex::new(BTreeMap::new()),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn acquire(
        &self,
        id: String,
        policy: AgentRuntimePolicy,
    ) -> RuntimeProcessLease {
        self.acquire_until(id, policy, std::future::pending())
            .await
            .expect("a pending cancellation future never completes")
    }

    /// Waits for a free process slot, but gives up as soon as `cancel`
    /// completes. This lets a queued turn stop while it is still waiting for
    /// an agent process slot instead of hanging until another turn finishes.
    pub(crate) async fn acquire_until<F>(
        &self,
        id: String,
        policy: AgentRuntimePolicy,
        cancel: F,
    ) -> Option<RuntimeProcessLease>
    where
        F: Future<Output = ()>,
    {
        let slot = {
            let mut slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
            slots
                .entry(id.clone())
                .or_insert_with(|| {
                    Arc::new(RuntimeProcessSlot {
                        active: StdMutex::new(0),
                        max: AtomicU32::new(policy.max_processes_per_plugin),
                        notify: Notify::new(),
                    })
                })
                .clone()
        };
        let previous_max = slot
            .max
            .swap(policy.max_processes_per_plugin, Ordering::AcqRel);
        if policy.max_processes_per_plugin > previous_max {
            slot.notify.notify_waiters();
        }
        tokio::pin!(cancel);
        loop {
            let notified = slot.notify.notified();
            tokio::pin!(notified);
            // Register before checking the slot count so a limit increase that
            // lands between the check and the wait is never missed.
            notified.as_mut().enable();
            let available = {
                let mut active = slot
                    .active
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if *active < slot.max.load(Ordering::Acquire) as usize {
                    *active += 1;
                    true
                } else {
                    false
                }
            };
            if available {
                return Some(RuntimeProcessLease {
                    slot: Arc::clone(&slot),
                    policy,
                    id,
                    activity: Arc::new(RuntimeProcessActivity::new()),
                });
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = &mut cancel => return None,
            }
        }
    }

    /// Apply the latest limit to slots that already exist and wake any turn
    /// that is waiting for a slot, so raising the limit takes effect without
    /// waiting for another turn to finish.
    pub(crate) fn refresh_limits(&self, settings: &crate::bridge_settings::BridgeSettings) {
        let slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        for (id, slot) in slots.iter() {
            let max = policy_for(settings, id).max_processes_per_plugin;
            let previous = slot.max.swap(max, Ordering::AcqRel);
            if max > previous {
                slot.notify.notify_waiters();
            }
        }
    }
}

pub(crate) struct RuntimeProcessLease {
    slot: Arc<RuntimeProcessSlot>,
    policy: AgentRuntimePolicy,
    id: String,
    activity: Arc<RuntimeProcessActivity>,
}

impl RuntimeProcessLease {
    pub(crate) fn activity(&self) -> Arc<RuntimeProcessActivity> {
        Arc::clone(&self.activity)
    }

    pub(crate) fn shutdown_grace(&self) -> Duration {
        Duration::from_secs(self.policy.shutdown_grace_seconds)
    }

    pub(crate) async fn run_with_idle_timeout<F, T>(&self, future: F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let timeout = Duration::from_secs(self.policy.idle_timeout_seconds);
        tokio::pin!(future);
        let timer = tokio::time::sleep(timeout);
        tokio::pin!(timer);
        loop {
            let activity = self.activity.notify.notified();
            tokio::select! {
                result = &mut future => return result,
                _ = &mut timer => {
                    if self.activity.holds_timeout() {
                        timer.as_mut().reset(tokio::time::Instant::now() + timeout);
                    } else {
                        return Err(anyhow::anyhow!(
                            "Agent runtime {} exceeded its inactivity timeout ({:?})",
                            self.id,
                            self.policy.lifecycle,
                        ));
                    }
                }
                _ = activity => {
                    timer.as_mut().reset(tokio::time::Instant::now() + timeout);
                }
            }
        }
    }
}

impl Drop for RuntimeProcessLease {
    fn drop(&mut self) {
        let mut active = self
            .slot
            .active
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        *active = active.saturating_sub(1);
        drop(active);
        self.slot.notify.notify_one();
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    url: String,
    sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "protocol", rename_all = "snake_case", deny_unknown_fields)]
enum Runtime {
    CodexAppServer {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        launch: Option<Executable>,
    },
    ClaudeCode {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        launch: Option<Executable>,
    },
    Acp,
    AcpStdio {
        #[serde(default)]
        command: Option<String>,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        artifacts: BTreeMap<String, Artifact>,
    },
    AcpHttp {
        endpoint: String,
    },
}

impl Runtime {
    fn native_kind(&self) -> Option<AgentKind> {
        match self {
            Self::CodexAppServer { .. } => Some(AgentKind::Codex),
            Self::ClaudeCode { .. } => Some(AgentKind::ClaudeCode),
            Self::Acp => Some(AgentKind::Acp),
            Self::AcpStdio { .. } | Self::AcpHttp { .. } => None,
        }
    }

    fn native_executable(&self) -> Option<&Executable> {
        match self {
            Self::CodexAppServer { launch } | Self::ClaudeCode { launch } => launch.as_ref(),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Executable {
    command: Option<String>,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    artifacts: BTreeMap<String, Artifact>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AgentRuntimeContract {
    Acp,
    Adapter,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentRuntimeConfig {
    contract: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    artifacts: BTreeMap<String, Artifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
}

impl AgentRuntimeConfig {
    fn contract_kind(&self) -> Result<AgentRuntimeContract> {
        match self.contract.trim() {
            "acp/1" => Ok(AgentRuntimeContract::Acp),
            "omni-agent-adapter/1" => Ok(AgentRuntimeContract::Adapter),
            other => bail!("Unsupported agent runtime contract: {other}"),
        }
    }

    fn launch_config(&self) -> Option<LaunchConfig> {
        (self.endpoint.is_none()).then(|| LaunchConfig {
            command: self.command.clone(),
            args: self.args.clone(),
            artifacts: self.artifacts.clone(),
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct LaunchConfig {
    command: Option<String>,
    args: Vec<String>,
    artifacts: BTreeMap<String, Artifact>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct NativeLaunch {
    pub(crate) program: PathBuf,
    pub(crate) args: Vec<String>,
}

impl NativeLaunch {
    pub(crate) fn for_binary(program: PathBuf) -> Self {
        Self {
            program,
            args: Vec::new(),
        }
    }

    pub(crate) fn command(&self) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(&self.program);
        command.args(&self.args);
        command
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Manifest {
    schema_version: u32,
    id: String,
    name: String,
    version: String,
    #[serde(default)]
    description: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tags: Vec<String>,
    #[serde(default)]
    capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    capability_configs: BTreeMap<String, serde_json::Value>,
    /// Legacy installed records still deserialize, but new manifests must use
    /// `capabilities` and `capability_configs`.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    legacy_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime: Option<Runtime>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Installation {
    manifest: Manifest,
    installed: bool,
    enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    executable: Option<PathBuf>,
    #[serde(default)]
    acp: AcpSettings,
    /// Capabilities reported by the adapter `initialize` reply. Cached here so
    /// the plugin center does not have to spawn every adapter on each listing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    capabilities: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct AcpSettings {
    #[serde(default)]
    profile: AcpProfile,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    args: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    auth_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_model: Option<String>,
}

#[derive(Serialize)]
struct AcpConfiguration {
    profile: AcpProfile,
    endpoint: Option<String>,
    command: Option<String>,
    args: Vec<String>,
    has_token: bool,
    default_model: Option<String>,
}

#[derive(Serialize)]
struct Plugin {
    manifest: Manifest,
    installed: bool,
    enabled: bool,
    ready: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    capabilities: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    acp: Option<AcpConfiguration>,
    policy: AgentRuntimePolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

pub(crate) const NATIVE_KINDS: [AgentKind; 5] = [
    AgentKind::Codex,
    AgentKind::ClaudeCode,
    AgentKind::OpenCode,
    AgentKind::Acp,
    AgentKind::Pi,
];

pub(crate) fn native_id(kind: AgentKind) -> Option<&'static str> {
    match kind {
        AgentKind::Codex => Some("codex"),
        AgentKind::ClaudeCode => Some("claude_code"),
        AgentKind::OpenCode => Some("opencode"),
        AgentKind::Acp => Some("acp"),
        AgentKind::Pi => Some("pi"),
        _ => None,
    }
}

/// Resolved launch or connection information for a plugin that implements the
/// `omni-agent-adapter/1` contract.
#[derive(Clone, Debug)]
pub(crate) struct AdapterRuntime {
    pub(crate) command: Option<PathBuf>,
    pub(crate) args: Vec<String>,
    pub(crate) endpoint: Option<String>,
    pub(crate) auth_token: String,
    pub(crate) default_model: Option<String>,
}

pub(crate) fn adapter_runtime(settings: &BridgeSettings, id: &str) -> Result<AdapterRuntime> {
    let record = settings
        .agent_runtime_plugins
        .get(id)
        .filter(|record| record.installed && record.enabled)
        .with_context(|| format!("Agent runtime plugin {id} is disabled or unavailable"))?;
    ensure!(
        record.manifest.contract() == Some(AgentRuntimeContract::Adapter),
        "Agent runtime plugin {id} does not implement omni-agent-adapter/1"
    );
    let endpoint = record.manifest.endpoint_url();
    let launch = record.adapter_launch();
    ensure!(
        endpoint.is_some() != launch.is_some(),
        "Agent runtime plugin {id} has no usable adapter transport"
    );
    Ok(AdapterRuntime {
        command: launch.as_ref().map(|launch| launch.program.clone()),
        args: launch.map(|launch| launch.args).unwrap_or_default(),
        endpoint,
        auth_token: record.acp.auth_token.clone(),
        default_model: record.acp.default_model.clone(),
    })
}

pub(crate) fn adapter_plugin_enabled(settings: &BridgeSettings, id: &str) -> bool {
    settings
        .agent_runtime_plugins
        .get(id)
        .is_some_and(|record| {
            record.installed
                && record.enabled
                && record.manifest.contract() == Some(AgentRuntimeContract::Adapter)
        })
}

/// Native agent CLI used by Bridge-side features (skills, MCP configuration,
/// thread history) when the session itself runs through an
/// `omni-agent-adapter/1` plugin.
pub(crate) fn native_cli_for_adapter(kind: AgentKind) -> Option<NativeLaunch> {
    let program = match kind {
        AgentKind::Codex => adapter::codex_binary_path(),
        AgentKind::ClaudeCode => adapter::resolve_command_path("claude").map(PathBuf::from)?,
        AgentKind::OpenCode => adapter::resolve_command_path("opencode").map(PathBuf::from)?,
        AgentKind::Pi => adapter::pi_binary_path(),
        _ => return None,
    };
    Some(NativeLaunch::for_binary(program))
}

pub(crate) fn legacy_native_plugin_kind(settings: &BridgeSettings, id: &str) -> Option<AgentKind> {
    settings
        .agent_runtime_plugins
        .get(id)
        .filter(|record| record.installed && record.enabled)
        .and_then(|record| record.manifest.legacy_native_kind())
}

pub(crate) fn policy_id_for_session(kind: AgentKind, session_plugin_id: Option<&str>) -> String {
    session_plugin_id
        .map(str::to_owned)
        .or_else(|| native_id(kind).map(str::to_owned))
        .unwrap_or_else(|| format!("agent-{kind:?}"))
}

fn native_manifest(kind: AgentKind) -> Manifest {
    let (name, description, contract, command, args) = match kind {
        AgentKind::Codex => (
            "Codex",
            "OpenAI Codex through the Omni Code Adapter Contract",
            "omni-agent-adapter/1",
            "omni-codex-adapter",
            Vec::new(),
        ),
        AgentKind::ClaudeCode => (
            "Claude Code",
            "Anthropic Claude Code through the Omni Code Adapter Contract",
            "omni-agent-adapter/1",
            "omni-claude-adapter",
            Vec::new(),
        ),
        AgentKind::OpenCode => (
            "OpenCode",
            "OpenCode through the Omni Code Adapter Contract",
            "omni-agent-adapter/1",
            "omni-opencode-adapter",
            Vec::new(),
        ),
        AgentKind::Pi => (
            "Pi",
            "Pi through the bundled Omni Code Adapter Contract runtime",
            "omni-agent-adapter/1",
            "omni-pi-adapter",
            Vec::new(),
        ),
        AgentKind::Acp => (
            "ACP",
            "Connect agents over the Agent Client Protocol",
            "acp/1",
            "opencode",
            vec!["acp".to_string()],
        ),
        _ => unreachable!("only managed native runtimes have manifests"),
    };
    Manifest {
        schema_version: 1,
        id: native_id(kind).unwrap().into(),
        name: name.into(),
        version: "1.0.0".into(),
        description: description.into(),
        tags: vec!["agent".into()],
        capabilities: vec!["agent_runtime".into()],
        capability_configs: BTreeMap::from([(
            "agent_runtime".into(),
            serde_json::json!({
                "contract": contract,
                "command": command,
                "args": args,
            }),
        )]),
        legacy_type: None,
        runtime: None,
    }
}

impl Manifest {
    pub(crate) fn declares_agent_runtime(&self) -> bool {
        self.capabilities
            .iter()
            .any(|capability| capability == "agent_runtime")
            || self.legacy_type.as_deref() == Some("agent_runtime")
    }

    fn agent_runtime_config(&self) -> Result<AgentRuntimeConfig> {
        let value = self
            .capability_configs
            .get("agent_runtime")
            .context("Manifest does not declare capability_configs.agent_runtime")?;
        serde_json::from_value(value.clone()).context("Invalid capability_configs.agent_runtime")
    }

    pub(crate) fn contract(&self) -> Option<AgentRuntimeContract> {
        if self.capability_configs.contains_key("agent_runtime") {
            return self.agent_runtime_config().ok()?.contract_kind().ok();
        }
        match self.runtime.as_ref()? {
            Runtime::Acp | Runtime::AcpStdio { .. } | Runtime::AcpHttp { .. } => {
                Some(AgentRuntimeContract::Acp)
            }
            _ => None,
        }
    }

    fn launch_config(&self) -> Option<LaunchConfig> {
        if let Ok(config) = self.agent_runtime_config() {
            return config.launch_config();
        }
        match self.runtime.as_ref()? {
            Runtime::CodexAppServer {
                launch: Some(launch),
            }
            | Runtime::ClaudeCode {
                launch: Some(launch),
            } => Some(LaunchConfig {
                command: launch.command.clone(),
                args: launch.args.clone(),
                artifacts: launch.artifacts.clone(),
            }),
            Runtime::AcpStdio {
                command,
                args,
                artifacts,
            } => Some(LaunchConfig {
                command: command.clone(),
                args: args.clone(),
                artifacts: artifacts.clone(),
            }),
            _ => None,
        }
    }

    pub(crate) fn endpoint_url(&self) -> Option<String> {
        if let Ok(config) = self.agent_runtime_config() {
            return config.endpoint;
        }
        match self.runtime.as_ref()? {
            Runtime::AcpHttp { endpoint } => Some(endpoint.clone()),
            _ => None,
        }
    }

    fn artifacts(&self) -> BTreeMap<String, Artifact> {
        if let Ok(config) = self.agent_runtime_config() {
            return config.artifacts;
        }
        self.launch_config()
            .map(|launch| launch.artifacts)
            .unwrap_or_default()
    }

    fn legacy_native_kind(&self) -> Option<AgentKind> {
        self.runtime.as_ref().and_then(Runtime::native_kind)
    }
}

fn native_by_id(id: &str) -> Option<AgentKind> {
    NATIVE_KINDS
        .into_iter()
        .find(|kind| native_id(*kind) == Some(id))
}

fn native_binary(kind: AgentKind) -> Option<&'static str> {
    match kind {
        AgentKind::Codex => Some("codex"),
        AgentKind::ClaudeCode => Some("claude"),
        AgentKind::OpenCode => Some("opencode"),
        AgentKind::Pi => Some("pi"),
        _ => None,
    }
}

pub(crate) struct NativeRuntimeStatus {
    pub(crate) installed: bool,
    pub(crate) installed_path: Option<PathBuf>,
}

/// Readiness of an official agent kind as declared by its runtime plugin.
/// Unlike `native_installed_path`, this never falls back to a bare CLI when a
/// new-format plugin is installed: the plugin's own command or endpoint decides
/// whether the agent is available.
pub(crate) fn native_runtime_status(
    settings: &BridgeSettings,
    kind: AgentKind,
) -> NativeRuntimeStatus {
    let Some(id) = native_id(kind) else {
        return NativeRuntimeStatus {
            installed: false,
            installed_path: None,
        };
    };
    let Some(record) = record_for(settings, id) else {
        return NativeRuntimeStatus {
            installed: false,
            installed_path: None,
        };
    };
    if !record.installed {
        return NativeRuntimeStatus {
            installed: false,
            installed_path: None,
        };
    }
    match record.manifest.contract() {
        Some(AgentRuntimeContract::Adapter) => {
            let installed_path = record
                .adapter_launch()
                .and_then(|launch| launch.program.to_str().map(str::to_owned))
                .and_then(|program| adapter::resolve_command_path(&program))
                .map(PathBuf::from);
            NativeRuntimeStatus {
                installed: installed_path.is_some() || record.manifest.endpoint_url().is_some(),
                installed_path,
            }
        }
        Some(AgentRuntimeContract::Acp) => {
            let server = record.server();
            let installed_path = server
                .as_ref()
                .and_then(|server| server.command.as_deref())
                .and_then(adapter::resolve_command_path)
                .map(PathBuf::from);
            NativeRuntimeStatus {
                installed: installed_path.is_some()
                    || server
                        .as_ref()
                        .and_then(|server| server.endpoint.as_ref())
                        .is_some(),
                installed_path,
            }
        }
        None => {
            let installed_path = record
                .native_launch()
                .and_then(|launch| launch.program.to_str().map(str::to_owned))
                .and_then(|program| adapter::resolve_command_path(&program))
                .or_else(|| native_binary(kind).and_then(adapter::resolve_command_path))
                .map(PathBuf::from);
            NativeRuntimeStatus {
                installed: installed_path.is_some(),
                installed_path,
            }
        }
    }
}

pub(crate) async fn install_from_agent_catalog(
    state: &AppState,
    kind: AgentKind,
) -> AgentInstallResult {
    if native_binary(kind).is_none() {
        return adapter::install_agent(kind).await;
    }
    // The official adapters ship as agent runtime plugins from the plugin
    // registry; only the plugin install path knows the per-platform artifact
    // URL and checksum. Do not write a record whose command name is missing on
    // this host just because an older client asked the catalog to install it.
    let settings = state.agent_runtime_settings().await;
    let status = native_runtime_status(&settings, kind);
    if status.installed {
        return AgentInstallResult {
            agent: kind,
            success: true,
            message: None,
            installed_path: status
                .installed_path
                .map(|path| path.to_string_lossy().into_owned()),
        };
    }
    let label = match kind {
        AgentKind::Codex => "Codex",
        AgentKind::ClaudeCode => "Claude Code",
        AgentKind::OpenCode => "OpenCode",
        AgentKind::Pi => "Pi",
        _ => "This agent",
    };
    let plugin_id = native_id(kind).unwrap_or("plugin");
    AgentInstallResult {
        agent: kind,
        success: false,
        message: Some(format!(
            "{label} runs through the `{plugin_id}` agent runtime plugin. Install or update it in the plugin center."
        )),
        installed_path: None,
    }
}

pub(crate) fn native_enabled(settings: &BridgeSettings, kind: AgentKind) -> bool {
    let Some(id) = native_id(kind) else {
        return false;
    };
    if cfg!(test) {
        return settings
            .agent_runtime_plugins
            .get(id)
            .is_none_or(|plugin| plugin.installed && plugin.enabled);
    }
    record_for(settings, id).is_some_and(|plugin| plugin.installed && plugin.enabled)
}

pub(crate) fn native_launch(
    settings: &BridgeSettings,
    kind: AgentKind,
) -> Result<Option<NativeLaunch>> {
    ensure_enabled(settings, kind, None).map_err(anyhow::Error::msg)?;
    Ok(native_id(kind)
        .and_then(|id| settings.agent_runtime_plugins.get(id))
        .and_then(Installation::native_launch))
}

pub(crate) fn launch_for_plugin(
    settings: &BridgeSettings,
    id: &str,
    kind: AgentKind,
) -> Result<NativeLaunch> {
    settings
        .agent_runtime_plugins
        .get(id)
        .filter(|record| {
            record.installed
                && record.enabled
                && (record.manifest.legacy_native_kind() == Some(kind)
                    || native_by_id(id) == Some(kind))
        })
        .and_then(Installation::native_launch)
        .with_context(|| format!("Agent runtime plugin {id} is disabled or unavailable"))
}

pub(crate) fn ensure_plugin_for_kind(
    settings: &BridgeSettings,
    id: &str,
    kind: AgentKind,
) -> Result<()> {
    let record = settings
        .agent_runtime_plugins
        .get(id)
        .filter(|record| record.installed && record.enabled)
        .with_context(|| format!("Agent runtime plugin {id} is disabled or unavailable"))?;
    if record.manifest.contract() == Some(AgentRuntimeContract::Adapter) {
        return Ok(());
    }
    if kind == AgentKind::Custom {
        ensure!(
            record.manifest.contract() == Some(AgentRuntimeContract::Adapter),
            "Agent runtime plugin {id} does not implement omni-agent-adapter/1"
        );
        return Ok(());
    }
    if kind == AgentKind::Acp {
        ensure!(
            record.server().is_some(),
            "Agent runtime plugin {id} has no ACP connection configured"
        );
        return Ok(());
    }
    ensure!(
        record.manifest.legacy_native_kind() == Some(kind) || native_by_id(id) == Some(kind),
        "Agent runtime plugin {id} does not provide {kind:?}"
    );
    Ok(())
}

pub(crate) fn additional_agents(settings: &BridgeSettings) -> Vec<AgentSummary> {
    settings
        .agent_runtime_plugins
        .iter()
        .filter_map(|(id, record)| {
            if native_by_id(id).is_some() || !record.installed || !record.enabled {
                return None;
            }
            let kind = match record.manifest.contract() {
                Some(AgentRuntimeContract::Acp) => AgentKind::Acp,
                Some(AgentRuntimeContract::Adapter) => AgentKind::Custom,
                None => return None,
            };
            let formats = match kind {
                AgentKind::Acp => vec![ApiFormat::Acp],
                AgentKind::Custom => Vec::new(),
                _ => return None,
            };
            let path = record
                .adapter_launch()
                .and_then(|launch| adapter::resolve_command_path(launch.program.to_str()?))
                .or_else(|| adapter::resolve_command_path(record.server()?.command.as_deref()?));
            let installed = path.is_some() || record.manifest.endpoint_url().is_some();
            Some(AgentSummary {
                kind,
                id: provider_id(id),
                label: record.manifest.name.clone(),
                aliases: Vec::new(),
                selectable: installed,
                default_selected: false,
                compatible_formats: formats,
                installed,
                installed_path: path.map(|path| path.to_string_lossy().into_owned()),
                readiness: if installed {
                    AgentReadiness::Ready
                } else {
                    AgentReadiness::NotInstalled
                },
                readiness_message: None,
                acp_diagnostic: None,
                install_hint: String::new(),
            })
        })
        .collect()
}

pub(crate) fn is_plugin_provider(id: &str) -> bool {
    id.starts_with(PROVIDER_PREFIX)
}

fn provider_id(id: &str) -> String {
    format!("{PROVIDER_PREFIX}{id}")
}

pub(crate) fn merge_acp_servers(settings: &mut BridgeSettings) {
    if !native_enabled(settings, AgentKind::Acp) {
        settings
            .acp_servers
            .iter_mut()
            .for_each(|server| server.enabled = false);
    }
    settings.acp_servers.extend(
        settings
            .agent_runtime_plugins
            .values()
            .filter_map(Installation::server),
    );
}

pub(crate) fn policy_for(settings: &BridgeSettings, id: &str) -> AgentRuntimePolicy {
    settings
        .agent_runtime_policy_overrides
        .get(id)
        .cloned()
        .unwrap_or_else(|| settings.agent_runtime_policy.clone())
}

pub(crate) fn ensure_enabled(
    settings: &BridgeSettings,
    kind: AgentKind,
    provider: Option<&str>,
) -> Result<(), String> {
    if kind == AgentKind::Acp
        && let Some(id) = provider.and_then(|id| id.strip_prefix(PROVIDER_PREFIX))
    {
        return settings
            .agent_runtime_plugins
            .get(id)
            .filter(|record| record.enabled && record.server().is_some())
            .map(|_| ())
            .ok_or_else(|| format!("Agent runtime plugin {id} is disabled or unavailable"));
    }
    if kind == AgentKind::Acp
        && provider == Some(crate::models::AUTO_PROVIDER_ID)
        && settings
            .agent_runtime_plugins
            .values()
            .any(|record| record.enabled && record.server().is_some())
    {
        return Ok(());
    }
    if kind == AgentKind::Custom {
        if cfg!(test) {
            return Ok(());
        }
        return Err("Custom agent sessions require an Agent runtime plugin".into());
    }
    if native_enabled(settings, kind) {
        return Ok(());
    }
    Err(format!(
        "Agent runtime plugin {} is disabled or unavailable",
        native_id(kind).unwrap_or("unknown")
    ))
}

fn resolve_adapter_program(program: PathBuf) -> PathBuf {
    if program.is_absolute() || program.components().count() > 1 {
        return program;
    }
    adapter::resolve_command_path(&program.to_string_lossy())
        .map(PathBuf::from)
        .unwrap_or(program)
}

impl Installation {
    fn native_launch(&self) -> Option<NativeLaunch> {
        let launch = self.manifest.runtime.as_ref()?.native_executable()?;
        Some(NativeLaunch {
            program: self
                .executable
                .clone()
                .or_else(|| launch.command.as_ref().map(PathBuf::from))?,
            args: launch.args.clone(),
        })
    }

    pub(crate) fn adapter_launch(&self) -> Option<NativeLaunch> {
        if self.manifest.contract() != Some(AgentRuntimeContract::Adapter) {
            return None;
        }
        let launch = self.manifest.launch_config()?;
        if let Some(executable) = &self.executable {
            return Some(NativeLaunch {
                program: resolve_adapter_program(executable.clone()),
                args: launch.args,
            });
        }
        launch.command.as_deref().map(|command| NativeLaunch {
            program: resolve_adapter_program(PathBuf::from(command)),
            args: launch.args,
        })
    }

    fn server(&self) -> Option<AcpServerConfig> {
        if !self.installed {
            return None;
        }
        let (profile, endpoint, command, args) = match self.manifest.contract() {
            Some(AgentRuntimeContract::Adapter) => return None,
            Some(AgentRuntimeContract::Acp) => {
                let launch = self.manifest.launch_config();
                let endpoint = self
                    .acp
                    .endpoint
                    .clone()
                    .or_else(|| self.manifest.endpoint_url());
                let command = self
                    .acp
                    .command
                    .clone()
                    .or_else(|| {
                        self.executable
                            .as_ref()
                            .map(|path| path.to_string_lossy().into_owned())
                    })
                    .or_else(|| launch.as_ref().and_then(|launch| launch.command.clone()));
                let args = if self.acp.args.is_empty() {
                    launch.map(|launch| launch.args).unwrap_or_default()
                } else {
                    self.acp.args.clone()
                };
                let profile = if endpoint.is_some() {
                    AcpProfile::GenericHttp
                } else if command.is_some() {
                    AcpProfile::Stdio
                } else {
                    self.acp.profile
                };
                (profile, endpoint, command, args)
            }
            None => match self.manifest.runtime.as_ref()? {
                Runtime::Acp => (
                    self.acp.profile,
                    self.acp.endpoint.clone(),
                    self.acp.command.clone(),
                    self.acp.args.clone(),
                ),
                Runtime::AcpStdio { command, args, .. } => (
                    AcpProfile::Stdio,
                    None,
                    self.executable
                        .as_ref()
                        .map(|path| path.to_string_lossy().into_owned())
                        .or_else(|| command.clone()),
                    args.clone(),
                ),
                Runtime::AcpHttp { endpoint } => (
                    AcpProfile::GenericHttp,
                    Some(endpoint.clone()),
                    None,
                    Vec::new(),
                ),
                _ => return None,
            },
        };
        Some(AcpServerConfig {
            id: provider_id(&self.manifest.id),
            name: self.manifest.name.clone(),
            profile,
            endpoint,
            command,
            args,
            auth_token: self.acp.auth_token.clone(),
            default_model: self.acp.default_model.clone(),
            enabled: self.enabled,
            // Preserve an existing AUTO selection when installing a plugin.
            priority: i32::MAX,
            headers: Vec::new(),
            env: Vec::new(),
        })
    }
}

impl Manifest {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.schema_version == 1,
            "Unsupported manifest schema version"
        );
        ensure!(
            self.legacy_type.is_none() && self.runtime.is_none(),
            "Use capabilities and capability_configs; top-level type and runtime are not supported"
        );
        ensure!(
            self.declares_agent_runtime(),
            "Manifest must declare the agent_runtime capability"
        );
        ensure!(
            !self.id.is_empty()
                && self.id.len() <= 64
                && self.id.bytes().all(|c| c.is_ascii_lowercase()
                    || c.is_ascii_digit()
                    || matches!(c, b'-' | b'_' | b'.'))
                && self.id.as_bytes()[0].is_ascii_alphanumeric(),
            "Invalid plugin ID"
        );
        ensure!(
            !self.name.trim().is_empty() && self.name.len() <= 200,
            "Invalid plugin name"
        );
        ensure!(
            !self.version.trim().is_empty() && self.version.len() <= 64,
            "Invalid plugin version"
        );
        let config = self.agent_runtime_config()?;
        config.contract_kind()?;
        if let Some(expected_id) = config.command.as_deref().and_then(|command| match command {
            "omni-codex-adapter" => Some("codex"),
            "omni-claude-adapter" => Some("claude_code"),
            "omni-opencode-adapter" => Some("opencode"),
            "omni-pi-adapter" => Some("pi"),
            _ => None,
        }) {
            ensure!(
                self.id == expected_id,
                "Reserved official adapter {expected_id} must use its own plugin ID"
            );
        }
        let launch_fields = u8::from(config.command.is_some())
            + u8::from(!config.artifacts.is_empty())
            + u8::from(config.endpoint.is_some());
        ensure!(
            launch_fields == 1,
            "Provide exactly one of command, artifacts, or endpoint"
        );
        if let Some(endpoint) = config.endpoint.as_deref() {
            let url = reqwest::Url::parse(endpoint)?;
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none(),
                "Invalid agent runtime endpoint"
            );
        } else {
            validate_executable(config.command.as_deref(), &config.args, &config.artifacts)?;
        }
        Ok(())
    }
}

fn validate_executable(
    command: Option<&str>,
    args: &[String],
    artifacts: &BTreeMap<String, Artifact>,
) -> Result<()> {
    ensure!(
        command.is_some() == artifacts.is_empty(),
        "Provide a command or platform artifacts"
    );
    if let Some(command) = command {
        ensure!(
            !command.trim().is_empty() && !command.contains('\0'),
            "Invalid executable command"
        );
    }
    ensure!(
        args.iter().all(|arg| !arg.contains('\0')),
        "Invalid executable argument"
    );
    for artifact in artifacts.values() {
        let url = reqwest::Url::parse(&artifact.url)?;
        ensure!(
            url.scheme() == "https"
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none(),
            "Artifact URL must use HTTPS"
        );
        ensure!(
            artifact.sha256.len() == 64 && artifact.sha256.bytes().all(|c| c.is_ascii_hexdigit()),
            "Invalid artifact SHA-256"
        );
    }
    Ok(())
}

pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route(
            "/v2/agent-runtime-plugins",
            get(list).post(install_manifest),
        )
        .route(
            "/v2/agent-runtime-plugins/{id}",
            patch(set_enabled).delete(uninstall),
        )
        .route(
            "/v2/agent-runtime-plugins/{id}/install",
            post(install_native),
        )
        .route("/v2/agent-runtime-plugins/{id}/probe", post(probe))
        .route("/v2/agent-runtime-plugins/{id}/auth", get(auth_status))
        .route(
            "/v2/agent-runtime-plugins/{id}/auth/start",
            post(auth_start),
        )
        .route(
            "/v2/agent-runtime-plugins/{id}/auth/cancel",
            post(auth_cancel),
        )
        .route(
            "/v2/agent-runtime-plugins/{id}/auth/logout",
            post(auth_logout),
        )
        .route("/v2/agent-runtime-plugins/{id}/config", patch(configure))
        .route("/v2/agent-runtime-plugins/{id}/policy", patch(set_policy))
}

async fn status(settings: &BridgeSettings, record: Installation) -> Plugin {
    let contract = record.manifest.contract();
    let native_kind = record
        .manifest
        .legacy_native_kind()
        .or_else(|| native_by_id(&record.manifest.id));
    let server = record.server();
    let provider_id = match contract {
        Some(_) => Some(provider_id(&record.manifest.id)),
        None => server.as_ref().map(|server| server.id.clone()),
    };
    let acp = if let Some(server) = server.as_ref() {
        Some(AcpConfiguration {
            profile: server.profile,
            endpoint: server.endpoint.clone(),
            command: server.command.clone(),
            args: server.args.clone(),
            has_token: !server.auth_token.is_empty(),
            default_model: server.default_model.clone(),
        })
    } else if contract == Some(AgentRuntimeContract::Adapter) {
        let launch = record.adapter_launch();
        let endpoint = record.manifest.endpoint_url();
        Some(AcpConfiguration {
            profile: if endpoint.is_some() {
                AcpProfile::GenericHttp
            } else {
                AcpProfile::Stdio
            },
            endpoint,
            command: launch
                .as_ref()
                .map(|launch| launch.program.to_string_lossy().into_owned()),
            args: launch.map(|launch| launch.args).unwrap_or_default(),
            has_token: !record.acp.auth_token.is_empty(),
            default_model: record.acp.default_model.clone(),
        })
    } else {
        None
    };
    let policy = policy_for(settings, &record.manifest.id);
    let (ready, message) = if contract == Some(AgentRuntimeContract::Adapter) {
        if record.manifest.endpoint_url().is_some() {
            (true, None)
        } else {
            let launch = record.adapter_launch();
            let path = launch.as_ref().map(|launch| launch.program.clone());
            let exists = path
                .as_deref()
                .and_then(|path| path.to_str())
                .and_then(adapter::resolve_command_path)
                .is_some();
            (
                exists,
                (!exists).then(|| {
                    format!(
                        "{} is missing on this Bridge host",
                        path.map(|path| path.to_string_lossy().into_owned())
                            .unwrap_or_else(|| "The adapter command".into())
                    )
                }),
            )
        }
    } else if let Some(kind) = native_kind.filter(|kind| native_binary(*kind).is_some()) {
        let binary = native_binary(kind).unwrap();
        let program = record.native_launch().map(|launch| launch.program);
        let path = program
            .as_deref()
            .and_then(|path| path.to_str())
            .unwrap_or(binary);
        let exists = adapter::resolve_command_path(path).is_some();
        (
            exists,
            (!exists).then(|| format!("{path} is missing on this Bridge host")),
        )
    } else if let Some(id) = provider_id.as_deref() {
        let status = adapter::summarize_acp_agent_for_provider(settings, Some(id)).await;
        (
            status.installed && status.readiness_message.is_none(),
            status.readiness_message,
        )
    } else if native_kind == Some(AgentKind::Acp) {
        let status = adapter::summarize_acp_agent(settings).await;
        (
            status.installed && status.readiness_message.is_none(),
            status.readiness_message,
        )
    } else {
        (false, None)
    };
    let capabilities = if contract == Some(AgentRuntimeContract::Adapter) {
        record_capabilities(&record).await
    } else {
        Vec::new()
    };
    Plugin {
        manifest: record.manifest,
        installed: record.installed,
        enabled: record.installed && record.enabled,
        ready: record.installed && record.enabled && ready,
        capabilities,
        provider_id,
        acp,
        policy,
        message,
    }
}

/// Cached `initialize` capabilities keyed by plugin id/version/transport.
static CAPABILITY_CACHE: OnceLock<StdMutex<HashMap<String, Vec<String>>>> = OnceLock::new();

fn capability_cache() -> &'static StdMutex<HashMap<String, Vec<String>>> {
    CAPABILITY_CACHE.get_or_init(|| StdMutex::new(HashMap::new()))
}

/// Build the adapter transport for a record without requiring it to be enabled.
fn adapter_runtime_from_record(record: &Installation) -> Option<AdapterRuntime> {
    if record.manifest.contract() != Some(AgentRuntimeContract::Adapter) {
        return None;
    }
    let endpoint = record.manifest.endpoint_url();
    let launch = record.adapter_launch();
    if endpoint.is_none() && launch.is_none() {
        return None;
    }
    Some(AdapterRuntime {
        command: launch.as_ref().map(|launch| launch.program.clone()),
        args: launch.map(|launch| launch.args).unwrap_or_default(),
        endpoint,
        auth_token: record.acp.auth_token.clone(),
        default_model: record.acp.default_model.clone(),
    })
}

#[cfg(test)]
fn supports_auth_capability(record: &Installation) -> bool {
    record.manifest.contract() == Some(AgentRuntimeContract::Adapter)
        && adapter_runtime_from_record(record).is_some()
        && record
            .capabilities
            .iter()
            .any(|capability| capability == "auth")
}

/// Capabilities for a record: use the stored value, otherwise ask the adapter
/// once and remember the answer for this process.
async fn record_capabilities(record: &Installation) -> Vec<String> {
    if !record.installed || !record.enabled {
        return record.capabilities.clone();
    }
    let Some(runtime) = adapter_runtime_from_record(record) else {
        return Vec::new();
    };
    let transport = runtime
        .endpoint
        .clone()
        .or_else(|| {
            runtime
                .command
                .as_ref()
                .map(|path| path.to_string_lossy().into_owned())
        })
        .unwrap_or_default();
    let key = format!(
        "{}|{}|{}",
        record.manifest.id, record.manifest.version, transport
    );
    if let Some(cached) = capability_cache()
        .lock()
        .ok()
        .and_then(|cache| cache.get(&key).cloned())
    {
        return cached;
    }
    let discovered = adapter::discover_adapter_capabilities(&runtime)
        .await
        .unwrap_or_default();
    let capabilities = if discovered.is_empty() {
        record.capabilities.clone()
    } else {
        discovered
    };
    if let Ok(mut cache) = capability_cache().lock() {
        cache.insert(key, capabilities.clone());
    }
    capabilities
}

async fn discover_capabilities_for(record: &mut Installation) {
    if record.manifest.contract() != Some(AgentRuntimeContract::Adapter) {
        return;
    }
    if let Some(runtime) = adapter_runtime_from_record(record)
        && let Ok(capabilities) = adapter::discover_adapter_capabilities(&runtime).await
    {
        record.capabilities = capabilities;
    }
}

fn record_for(settings: &BridgeSettings, id: &str) -> Option<Installation> {
    settings.agent_runtime_plugins.get(id).cloned().or_else(|| {
        let kind = native_by_id(id)?;
        let manifest = native_manifest(kind);
        let installed = match manifest.contract() {
            Some(AgentRuntimeContract::Adapter) => {
                manifest.endpoint_url().is_some()
                    || manifest
                        .launch_config()
                        .and_then(|launch| launch.command)
                        .and_then(|command| adapter::resolve_command_path(&command))
                        .is_some()
            }
            Some(AgentRuntimeContract::Acp) => true,
            None => native_binary(kind)
                .is_none_or(|name| adapter::find_executable_in_path(name).is_some()),
        };
        Some(Installation {
            manifest,
            installed,
            enabled: installed,
            executable: None,
            acp: AcpSettings::default(),
            capabilities: Vec::new(),
        })
    })
}

async fn list(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<Vec<Plugin>>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.agent_runtime_settings().await;
    let mut plugins = Vec::new();
    for id in NATIVE_KINDS.into_iter().filter_map(native_id) {
        if let Some(record) = record_for(&settings, id) {
            plugins.push(status(&settings, record).await);
        }
    }
    for (id, record) in &settings.agent_runtime_plugins {
        if native_by_id(id).is_none() {
            plugins.push(status(&settings, record.clone()).await);
        }
    }
    Ok(Json(ApiResponse { data: plugins }))
}

async fn install_native(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<Plugin>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let kind = native_by_id(&id).ok_or_else(not_found)?;
    install(&state, native_manifest(kind)).await
}

async fn install_manifest(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(manifest): Json<Manifest>,
) -> Result<Json<ApiResponse<Plugin>>, ApiError> {
    authorize_request(&headers, &state).await?;
    install(&state, manifest).await
}

async fn install(
    state: &AppState,
    manifest: Manifest,
) -> Result<Json<ApiResponse<Plugin>>, ApiError> {
    manifest.validate().map_err(bad_request)?;
    let _lock = INSTALLATION.lock().await;
    let settings = state.settings_store().get().await;
    let previous = settings.agent_runtime_plugins.get(&manifest.id);
    let artifacts = manifest.artifacts();
    let executable = if artifacts.is_empty() {
        None
    } else {
        Some(
            install_artifact(state, &manifest.id, &artifacts)
                .await
                .map_err(bad_request)?,
        )
    };
    let id = manifest.id.clone();
    let contract = manifest.contract();
    let acp = previous
        .filter(|record| {
            record.manifest.contract() == contract
                && (contract != Some(AgentRuntimeContract::Acp)
                    || record.manifest.endpoint_url() == manifest.endpoint_url())
        })
        .map(|record| record.acp.clone())
        .unwrap_or_default();
    let mut record = Installation {
        manifest,
        installed: true,
        enabled: previous.is_none_or(|plugin| !plugin.installed || plugin.enabled),
        executable,
        acp,
        capabilities: Vec::new(),
    };
    discover_capabilities_for(&mut record).await;
    state
        .settings_store()
        .update(|settings| {
            settings.agent_runtime_plugins.insert(id, record.clone());
        })
        .await
        .map_err(persistence_error)?;
    Ok(Json(ApiResponse {
        data: status(&state.agent_runtime_settings().await, record).await,
    }))
}

async fn install_artifact(
    state: &AppState,
    id: &str,
    artifacts: &BTreeMap<String, Artifact>,
) -> Result<PathBuf> {
    let target = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
    let artifact = artifacts
        .get(&target)
        .with_context(|| format!("No plugin artifact for {target}"))?;
    let sha256 = artifact.sha256.to_ascii_lowercase();
    let directory = state
        .settings_store()
        .agent_plugin_root()
        .join(id)
        .join(&sha256);
    tokio::fs::create_dir_all(&directory).await?;
    let client = reqwest::Client::builder()
        .https_only(true)
        .timeout(Duration::from_secs(90))
        .build()?;
    let mut response = client.get(&artifact.url).send().await?.error_for_status()?;
    ensure!(
        response
            .content_length()
            .is_none_or(|size| size <= ARTIFACT_LIMIT as u64),
        "Plugin artifact is too large"
    );
    let temporary = tempfile::NamedTempFile::new_in(&directory)?;
    let mut file = tokio::fs::File::from_std(temporary.reopen()?);
    let mut size = 0;
    let mut digest = Sha256::new();
    while let Some(chunk) = response.chunk().await? {
        size += chunk.len();
        ensure!(size <= ARTIFACT_LIMIT, "Plugin artifact is too large");
        digest.update(&chunk);
        file.write_all(&chunk).await?;
    }
    ensure!(
        size > 0 && format!("{:x}", digest.finalize()) == sha256,
        "Plugin artifact checksum did not match"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o700))
            .await?;
    }
    file.sync_all().await?;
    drop(file);
    let path = directory.join(if cfg!(windows) { "agent.exe" } else { "agent" });
    temporary.persist(&path)?;
    Ok(path)
}

#[derive(Deserialize)]
struct EnabledInput {
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AcpConfigInput {
    profile: Option<AcpProfile>,
    endpoint: Option<String>,
    command: Option<String>,
    args: Option<Vec<String>>,
    auth_token: Option<String>,
    default_model: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyInput {
    lifecycle: AgentRuntimeLifecycle,
    idle_timeout_seconds: u64,
    shutdown_grace_seconds: u64,
    max_processes_per_plugin: u32,
}

async fn configure(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(input): Json<AcpConfigInput>,
) -> Result<Json<ApiResponse<Plugin>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let _lock = INSTALLATION.lock().await;
    let mut record = record_for(&state.settings_store().get().await, &id)
        .filter(|plugin| {
            matches!(
                plugin.manifest.contract(),
                Some(AgentRuntimeContract::Acp | AgentRuntimeContract::Adapter)
            )
        })
        .ok_or_else(not_found)?;
    if record.manifest.contract() == Some(AgentRuntimeContract::Adapter)
        && (input.profile.is_some()
            || input.endpoint.is_some()
            || input.command.is_some()
            || input.args.is_some())
    {
        return Err(bad_request(
            "The adapter launch configuration comes from capability_configs.agent_runtime",
        ));
    }
    if let Some(profile) = input.profile {
        record.acp.profile = profile;
    }
    if let Some(endpoint) = input.endpoint {
        let endpoint = endpoint.trim();
        record.acp.endpoint = (!endpoint.is_empty()).then(|| endpoint.to_owned());
    }
    if let Some(command) = input.command {
        let command = command.trim();
        record.acp.command = (!command.is_empty()).then(|| command.to_owned());
    }
    if let Some(args) = input.args {
        if args.iter().any(|arg| arg.contains('\0')) {
            return Err(bad_request("Invalid ACP argument"));
        }
        record.acp.args = args;
    }
    if let Some(token) = input.auth_token {
        if token.contains(['\0', '\r', '\n']) {
            return Err(bad_request("Invalid ACP authentication token"));
        }
        record.acp.auth_token = token.trim().to_owned();
    }
    if let Some(model) = input.default_model {
        let model = model.trim();
        record.acp.default_model = (!model.is_empty()).then(|| model.to_owned());
    }
    if record.manifest.contract() == Some(AgentRuntimeContract::Acp) {
        let server = record
            .server()
            .ok_or_else(|| bad_request("ACP plugin is not configured"))?;
        match server.profile {
            AcpProfile::Stdio if server.command.as_deref().unwrap_or("").is_empty() => {
                return Err(bad_request("ACP stdio requires a command"));
            }
            AcpProfile::GenericHttp => {
                let endpoint = server.endpoint.as_deref().unwrap_or("");
                let url = reqwest::Url::parse(endpoint).map_err(bad_request)?;
                if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
                    return Err(bad_request("ACP HTTP requires a valid endpoint"));
                }
            }
            _ => {}
        }
    }
    state
        .settings_store()
        .update(|settings| {
            settings.agent_runtime_plugins.insert(id, record.clone());
        })
        .await
        .map_err(persistence_error)?;
    Ok(Json(ApiResponse {
        data: status(&state.agent_runtime_settings().await, record).await,
    }))
}

async fn set_policy(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(input): Json<PolicyInput>,
) -> Result<Json<ApiResponse<Plugin>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let policy = AgentRuntimePolicy {
        lifecycle: input.lifecycle,
        idle_timeout_seconds: input.idle_timeout_seconds,
        shutdown_grace_seconds: input.shutdown_grace_seconds,
        max_processes_per_plugin: input.max_processes_per_plugin,
    };
    validate_agent_runtime_policy(&policy).map_err(bad_request)?;
    let _lock = INSTALLATION.lock().await;
    let record = record_for(&state.settings_store().get().await, &id).ok_or_else(not_found)?;
    state
        .settings_store()
        .update(|settings| {
            settings
                .agent_runtime_policy_overrides
                .insert(id.clone(), policy.clone());
        })
        .await
        .map_err(persistence_error)?;
    Ok(Json(ApiResponse {
        data: status(&state.agent_runtime_settings().await, record).await,
    }))
}

async fn set_enabled(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(input): Json<EnabledInput>,
) -> Result<Json<ApiResponse<Plugin>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let _lock = INSTALLATION.lock().await;
    let mut record = record_for(&state.settings_store().get().await, &id)
        .filter(|plugin| plugin.installed)
        .ok_or_else(not_found)?;
    record.enabled = input.enabled;
    state
        .settings_store()
        .update(|settings| {
            settings.agent_runtime_plugins.insert(id, record.clone());
        })
        .await
        .map_err(persistence_error)?;
    Ok(Json(ApiResponse {
        data: status(&state.agent_runtime_settings().await, record).await,
    }))
}

async fn uninstall(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    authorize_request(&headers, &state).await?;
    let _lock = INSTALLATION.lock().await;
    let mut record = record_for(&state.settings_store().get().await, &id).ok_or_else(not_found)?;
    state
        .settings_store()
        .update(|settings| {
            if native_by_id(&id).is_some() {
                record.installed = false;
                record.enabled = false;
                settings.agent_runtime_plugins.insert(id, record);
            } else {
                settings.agent_runtime_plugins.remove(&id);
            }
        })
        .await
        .map_err(persistence_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn probe(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<crate::models::AcpHandshakeProbe>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.agent_runtime_settings().await;
    let record = record_for(&settings, &id)
        .filter(|plugin| plugin.installed)
        .ok_or_else(not_found)?;
    if record.manifest.contract() == Some(AgentRuntimeContract::Adapter) {
        let runtime = record.adapter_launch();
        let endpoint = record.manifest.endpoint_url();
        if runtime.is_none() && endpoint.is_none() {
            return Err(bad_request("No adapter command or endpoint is configured"));
        }
        if let Some(launch) = runtime.as_ref() {
            let program = launch.program.to_string_lossy().into_owned();
            if adapter::resolve_command_path(&program).is_none() {
                return Ok(Json(ApiResponse {
                    data: crate::models::AcpHandshakeProbe {
                        attempted: false,
                        success: false,
                        mode: "adapter_stdio".into(),
                        stage: Some("spawn".into()),
                        message: Some(format!(
                            "Adapter `{program}` is not installed on this Bridge host. Install the adapter or update the plugin."
                        )),
                    },
                }));
            }
        }
        let runtime = AdapterRuntime {
            command: runtime.as_ref().map(|launch| launch.program.clone()),
            args: runtime.map(|launch| launch.args).unwrap_or_default(),
            endpoint,
            auth_token: record.acp.auth_token.clone(),
            default_model: record.acp.default_model.clone(),
        };
        let result = adapter::probe_adapter_runtime(&runtime).await;
        return Ok(Json(ApiResponse { data: result }));
    }
    let provider = record.server().map(|server| server.id);
    if provider.is_none() && record.manifest.contract() != Some(AgentRuntimeContract::Acp) {
        return Err(bad_request("This agent does not support runtime probes"));
    }
    let result = adapter::probe_acp_handshake_for_provider(&settings, provider.as_deref())
        .await
        .ok_or_else(|| bad_request("No ACP service is configured"))?;
    Ok(Json(ApiResponse { data: result }))
}

/// Resolve the adapter transport for an installed plugin and verify it
/// advertises the `auth` capability before proxying a login request.
async fn auth_runtime(
    settings: &BridgeSettings,
    id: &str,
) -> Result<AdapterRuntime, ApiError> {
    let record = record_for(settings, id)
        .filter(|plugin| plugin.installed)
        .ok_or_else(not_found)?;
    let runtime = adapter_runtime_from_record(&record)
        .ok_or_else(|| bad_request("This agent runtime has no adapter transport"))?;
    let capabilities = record_capabilities(&record).await;
    if !capabilities.iter().any(|capability| capability == "auth") {
        return Err(bad_request("This agent runtime does not expose a login flow"));
    }
    Ok(runtime)
}

async fn auth_status(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<serde_json::Value>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.agent_runtime_settings().await;
    let runtime = auth_runtime(&settings, &id).await?;
    let data = adapter::call_adapter_method(&runtime, "auth/status", serde_json::json!({}))
        .await
        .map_err(bad_request)?;
    Ok(Json(ApiResponse { data }))
}

async fn auth_start(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<serde_json::Value>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.agent_runtime_settings().await;
    let runtime = auth_runtime(&settings, &id).await?;
    let data = adapter::call_adapter_method(&runtime, "auth/start", serde_json::json!({}))
        .await
        .map_err(bad_request)?;
    Ok(Json(ApiResponse { data }))
}

#[derive(serde::Deserialize)]
struct AuthCancelInput {
    #[serde(default)]
    login_id: String,
}

async fn auth_cancel(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(input): Json<AuthCancelInput>,
) -> Result<Json<ApiResponse<serde_json::Value>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.agent_runtime_settings().await;
    let runtime = auth_runtime(&settings, &id).await?;
    adapter::call_adapter_method(
        &runtime,
        "auth/cancel",
        serde_json::json!({ "login_id": input.login_id }),
    )
    .await
    .map_err(bad_request)?;
    Ok(Json(ApiResponse {
        data: serde_json::json!({ "status": "cancelled" }),
    }))
}

async fn auth_logout(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<serde_json::Value>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.agent_runtime_settings().await;
    let runtime = auth_runtime(&settings, &id).await?;
    adapter::call_adapter_method(&runtime, "auth/logout", serde_json::json!({}))
        .await
        .map_err(bad_request)?;
    Ok(Json(ApiResponse {
        data: serde_json::json!({ "status": "unauthenticated" }),
    }))
}

fn bad_request(error: impl std::fmt::Display) -> ApiError {
    ApiError {
        status: StatusCode::BAD_REQUEST,
        message: error.to_string(),
    }
}

fn persistence_error(error: anyhow::Error) -> ApiError {
    eprintln!("agent runtime plugin settings: {error:#}");
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Could not save agent runtime installation".into(),
    }
}

fn not_found() -> ApiError {
    ApiError {
        status: StatusCode::NOT_FOUND,
        message: "Agent runtime plugin not found".into(),
    }
}

#[cfg(test)]
pub(crate) async fn install_test_manifest(
    state: &AppState,
    value: serde_json::Value,
) -> Result<(), ApiError> {
    let manifest: Manifest = serde_json::from_value(value).map_err(bad_request)?;
    if manifest.validate().is_err() && manifest.runtime.is_some() {
        // Test fixtures may seed legacy installed records so upgrade paths and
        // legacy provider compatibility stay covered. New installs through the
        // HTTP API still have to pass the capability-based schema.
        let record = Installation {
            manifest,
            installed: true,
            enabled: true,
            executable: None,
            acp: AcpSettings::default(),
            capabilities: Vec::new(),
        };
        state
            .settings_store()
            .update(|settings| {
                settings
                    .agent_runtime_plugins
                    .insert(record.manifest.id.clone(), record.clone());
            })
            .await
            .map_err(persistence_error)?;
        return Ok(());
    }
    install(state, manifest).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        ClientAuthRequestInput, CreateProjectInput, CreateSessionInput, InputMode, MessageRole,
        SendMessageInput,
    };
    use serde_json::json;

    #[tokio::test]
    async fn registered_acp_program_can_probe_converse_resume_and_be_disabled() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = AppState::new_with_paths(
            directory.path().join("settings.json"),
            directory.path().join("runtime.json"),
            directory.path().join("metadata.json"),
        )
        .await;
        state
            .set_client_auth_path_for_test(directory.path().join("auth.json"))
            .await;
        let state = Arc::new(state);
        let client = state
            .request_client_auth(ClientAuthRequestInput {
                device_kind: None,
                client_id: "agent-runtime-test".into(),
                device_name: None,
            })
            .await
            .unwrap();
        let token = match client.token {
            Some(token) => token,
            None => state
                .approve_client_auth_for_test(&client.request_id)
                .await
                .unwrap()
                .token
                .unwrap(),
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-omni-code-client-id",
            "agent-runtime-test".parse().unwrap(),
        );
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        let program = directory.path().join("agent.py");
        tokio::fs::write(
            &program,
            r#"
import json
import sys

def send(message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)

resumed = False
for line in sys.stdin:
    message = json.loads(line)
    method = message["method"]
    params = message.get("params", {})
    result = {}
    if method == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}
    elif method == "session/new":
        result = {"sessionId": "provider-session"}
    elif method == "session/load":
        assert params["sessionId"] == "provider-session"
        resumed = True
    elif method == "session/prompt":
        send({"method": "session/update", "params": {
            "sessionId": "provider-session",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "resumed" if resumed else "started"},
            },
        }})
        result = {"stopReason": "end_turn"}
    elif "id" in message:
        send({"id": message["id"], "error": {"code": -32601, "message": "Unknown method"}})
        continue
    if "id" in message:
        send({"id": message["id"], "result": result})
"#,
        )
        .await
        .unwrap();
        let manifest: Manifest = serde_json::from_value(json!({
            "schema_version": 1,
            "id": "test-agent", "version": "1.0", "name": "Test Agent",
            "capabilities": ["agent_runtime"],
            "capability_configs": {"agent_runtime": {
                "contract": "acp/1",
                "command": "python3",
                "args": [program],
            }},
        }))
        .unwrap();
        assert!(
            install_manifest(
                HeaderMap::new(),
                State(state.clone()),
                Json(manifest.clone())
            )
            .await
            .is_err()
        );
        let Json(response) =
            install_manifest(headers.clone(), State(state.clone()), Json(manifest))
                .await
                .unwrap();
        assert!(
            response.data.installed && response.data.enabled && response.data.ready,
            "{}",
            serde_json::to_value(&response.data).unwrap()
        );
        let provider = response.data.provider_id.unwrap();
        let Json(response) = configure(
            headers.clone(),
            State(state.clone()),
            Path("test-agent".into()),
            Json(AcpConfigInput {
                profile: None,
                endpoint: None,
                command: None,
                args: None,
                auth_token: Some("fixture-secret".into()),
                default_model: None,
            }),
        )
        .await
        .unwrap();
        let public = serde_json::to_value(response.data).unwrap();
        assert_eq!(public["acp"]["has_token"], true);
        assert!(!public.to_string().contains("fixture-secret"));
        assert_eq!(
            state
                .agent_runtime_settings()
                .await
                .acp_servers
                .iter()
                .find(|server| server.id == provider)
                .unwrap()
                .auth_token,
            "fixture-secret",
        );
        let Json(policy_response) = set_policy(
            headers.clone(),
            State(state.clone()),
            Path("test-agent".into()),
            Json(PolicyInput {
                lifecycle: AgentRuntimeLifecycle::Turn,
                idle_timeout_seconds: 120,
                shutdown_grace_seconds: 3,
                max_processes_per_plugin: 1,
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            policy_response.data.policy.lifecycle,
            AgentRuntimeLifecycle::Turn
        );
        assert_eq!(policy_response.data.policy.idle_timeout_seconds, 120);
        let Json(native) = install(&state, native_manifest(AgentKind::Acp))
            .await
            .unwrap();
        assert_eq!(native.data.provider_id.as_deref(), Some("plugin:acp"));
        let Json(configured) = configure(
            headers.clone(),
            State(state.clone()),
            Path("acp".into()),
            Json(AcpConfigInput {
                profile: Some(AcpProfile::Stdio),
                endpoint: None,
                command: Some("python3".into()),
                args: Some(vec![program.to_string_lossy().into_owned()]),
                auth_token: None,
                default_model: Some("fixture-model".into()),
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            configured.data.acp.unwrap().default_model.as_deref(),
            Some("fixture-model")
        );
        let Json(response) = probe(
            headers.clone(),
            State(state.clone()),
            Path("test-agent".into()),
        )
        .await
        .unwrap();
        assert!(response.data.success, "{:?}", response.data.message);
        let project = state
            .create_project(CreateProjectInput {
                name: "ACP runtime".into(),
                root_path: directory.path().to_string_lossy().into_owned(),
            })
            .await;
        let input = |id: &str| CreateSessionInput {
            client_session_id: id.into(),
            project_id: project.id.clone(),
            title: None,
            agent: AgentKind::Acp,
            brief_reply_mode: false,
            approval_mode: None,
            provider_id: Some(provider.clone()),
            reasoning_effort: None,
            model: None,
        };
        let session = state.create_session(input("plugin-session")).await.unwrap();
        let message = || SendMessageInput {
            content: "hello".into(),
            input_mode: InputMode::Text,
            system_prompt: None,
            client_message_id: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        for expected in ["started", "resumed"] {
            state.send_message(&session.id, message()).await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                while state.turn_in_flight_for_test(&session.id).await {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let messages = state.list_messages(&session.id).await.unwrap();
            let last = messages
                .iter()
                .rev()
                .find(|message| message.role == MessageRole::Assistant)
                .unwrap();
            assert_eq!(last.content, expected);
        }
        let Json(response) = set_enabled(
            headers.clone(),
            State(state.clone()),
            Path("test-agent".into()),
            Json(EnabledInput { enabled: false }),
        )
        .await
        .unwrap();
        assert!(!response.data.enabled);
        assert!(state.create_session(input("disabled")).await.is_err());
        assert!(state.send_message(&session.id, message()).await.is_err());
        uninstall(headers, State(state.clone()), Path("test-agent".into()))
            .await
            .unwrap();
        assert!(state.create_session(input("uninstalled")).await.is_err());
    }

    #[test]
    fn native_manifest_is_bound_to_its_reserved_id() {
        for kind in [
            AgentKind::Codex,
            AgentKind::ClaudeCode,
            AgentKind::OpenCode,
            AgentKind::Pi,
        ] {
            let mut manifest = native_manifest(kind);
            manifest.validate().unwrap();
            manifest.id = "third-party-agent".into();
            assert!(manifest.validate().is_err());
        }
        let mut acp = native_manifest(AgentKind::Acp);
        acp.id = "third-party-acp".into();
        acp.validate().unwrap();
    }

    #[test]
    fn manifest_validation_rejects_unsupported_contracts_and_launch_shapes() {
        let manifest = |config: serde_json::Value| {
            serde_json::from_value::<Manifest>(json!({
                "schema_version": 1,
                "id": "example-agent",
                "name": "Example Agent",
                "version": "1.0.0",
                "capabilities": ["agent_runtime"],
                "capability_configs": {"agent_runtime": config},
            }))
            .unwrap()
        };

        assert!(
            manifest(json!({"contract": "other/1", "command": "adapter"}))
                .validate()
                .is_err()
        );
        assert!(
            manifest(json!({"contract": "omni-agent-adapter/1"}))
                .validate()
                .is_err()
        );
        assert!(
            manifest(json!({
                "contract": "omni-agent-adapter/1",
                "command": "adapter",
                "endpoint": "https://example.com/rpc",
            }))
            .validate()
            .is_err()
        );
        assert!(
            manifest(json!({
                "contract": "omni-agent-adapter/1",
                "command": "adapter",
                "artifacts": {"linux-x86_64": {
                    "url": "https://example.com/adapter",
                    "sha256": "0".repeat(64),
                }},
            }))
            .validate()
            .is_err()
        );
    }

    #[tokio::test]
    async fn registered_adapter_converses_resumes_and_rejects_the_legacy_schema() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = AppState::new_with_paths(
            directory.path().join("settings.json"),
            directory.path().join("runtime.json"),
            directory.path().join("metadata.json"),
        )
        .await;
        state
            .set_client_auth_path_for_test(directory.path().join("auth.json"))
            .await;
        let state = Arc::new(state);
        let program = directory.path().join("adapter.py");
        tokio::fs::write(
            &program,
            r#"
import json
import sys

def send(message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)

resumed = False
for line in sys.stdin:
    message = json.loads(line)
    method = message.get("method")
    params = message.get("params", {})
    request_id = message.get("id")
    if method == "initialize":
        result = {"contract": "omni-agent-adapter/1", "capabilities": ["diff"]}
    elif method == "session/new":
        result = {"session_id": "omni-session", "native_id": "adapter-session"}
    elif method == "session/load":
        assert params["native_id"] == "adapter-session"
        resumed = True
        result = {"resumable": True, "native_id": "adapter-session"}
    elif method == "turn/start":
        send({"id": request_id, "result": {"turn_id": "turn-1"}})
        text = "resumed" if resumed else "started"
        send({"method": "turn/event", "params": {
            "session_id": params["session_id"],
            "turn_id": "turn-1",
            "seq": 1,
            "event": {"kind": "item/delta", "item_id": "m1", "channel": "text", "delta": text},
        }})
        send({"method": "turn/event", "params": {
            "session_id": params["session_id"],
            "turn_id": "turn-1",
            "seq": 2,
            "event": {"kind": "turn/completed", "status": "completed"},
        }})
        continue
    elif method == "health":
        result = {"status": "ok"}
    elif method == "turn/cancel":
        continue
    else:
        if request_id is not None:
            send({"id": request_id, "error": {"code": -32601, "message": "unknown"}})
        continue
    if request_id is not None:
        send({"id": request_id, "result": result})
"#,
        )
        .await
        .unwrap();
        let legacy = serde_json::json!({
            "schema_version": 1,
            "id": "legacy-adapter",
            "name": "Legacy Adapter",
            "version": "1.0.0",
            "type": "agent_runtime",
            "runtime": {"protocol": "acp_stdio", "command": "python3", "args": [program]},
        });
        assert!(
            serde_json::from_value::<Manifest>(legacy)
                .unwrap()
                .validate()
                .is_err()
        );
        install_test_manifest(
            &state,
            serde_json::json!({
                "schema_version": 1,
                "id": "adapter-agent",
                "name": "Adapter Agent",
                "version": "1.0.0",
                "capabilities": ["agent_runtime"],
                "capability_configs": {"agent_runtime": {
                    "contract": "omni-agent-adapter/1",
                    "command": "python3",
                    "args": [program],
                }},
            }),
        )
        .await
        .unwrap();
        let settings = state.bridge_settings().await;
        let runtime =
            crate::agent_runtime_plugins::adapter_runtime(&settings, "adapter-agent").unwrap();
        let probe = crate::adapter::probe_adapter_runtime(&runtime).await;
        assert!(probe.success, "{probe:?}");
        let project = state
            .create_project(CreateProjectInput {
                name: "Adapter runtime".into(),
                root_path: directory.path().to_string_lossy().into_owned(),
            })
            .await;
        let session = state
            .create_user_session_with_runtime(
                CreateSessionInput {
                    client_session_id: "adapter-session".into(),
                    project_id: project.id,
                    title: None,
                    agent: AgentKind::Custom,
                    brief_reply_mode: false,
                    approval_mode: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
                Some("adapter-agent"),
            )
            .await
            .unwrap();
        for expected in ["started", "resumed"] {
            state
                .send_message(
                    &session.id,
                    SendMessageInput {
                        content: "hello".into(),
                        input_mode: InputMode::Text,
                        system_prompt: None,
                        client_message_id: None,
                        provider_id: None,
                        reasoning_effort: None,
                        model: None,
                    },
                )
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                while state.turn_in_flight_for_test(&session.id).await {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let messages = state.list_messages(&session.id).await.unwrap();
            let last = messages
                .iter()
                .rev()
                .find(|message| message.role == MessageRole::Assistant)
                .unwrap();
            assert_eq!(last.content, expected);
        }
        assert_eq!(
            state.provider_session_ref(&session.id).await.as_deref(),
            Some("adapter-session")
        );
    }

    #[tokio::test]
    async fn process_manager_enforces_plugin_limit_and_releases_slots() {
        let manager = Arc::new(RuntimeProcessManager::new());
        let policy = AgentRuntimePolicy {
            max_processes_per_plugin: 1,
            ..Default::default()
        };
        let first = manager.acquire("fixture".into(), policy.clone()).await;
        let waiting = {
            let manager = Arc::clone(&manager);
            tokio::spawn(async move { manager.acquire("fixture".into(), policy).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("the released slot should wake a waiting turn")
            .expect("the waiting turn should not panic");
        drop(second);
    }

    #[tokio::test]
    async fn process_manager_cancels_a_waiting_turn() {
        let manager = RuntimeProcessManager::new();
        let policy = AgentRuntimePolicy {
            max_processes_per_plugin: 1,
            ..Default::default()
        };
        let first = manager.acquire("fixture".into(), policy.clone()).await;
        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
        let waiting = async {
            manager
                .acquire_until("fixture".into(), policy, async {
                    let _ = cancel_rx.await;
                })
                .await
        };
        tokio::pin!(waiting);
        tokio::select! {
            _result = &mut waiting => panic!("acquired a process slot while none was free"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        cancel_tx.send(()).unwrap();
        assert!(waiting.await.is_none());
        drop(first);
    }

    #[tokio::test]
    async fn raising_the_process_limit_wakes_waiting_turns() {
        let manager = Arc::new(RuntimeProcessManager::new());
        let policy = AgentRuntimePolicy {
            max_processes_per_plugin: 1,
            ..Default::default()
        };
        let first = manager.acquire("fixture".into(), policy.clone()).await;
        let waiting = {
            let manager = Arc::clone(&manager);
            tokio::spawn(async move { manager.acquire("fixture".into(), policy).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());

        let mut settings = crate::bridge_settings::BridgeSettings::default();
        settings.agent_runtime_policy.max_processes_per_plugin = 2;
        manager.refresh_limits(&settings);

        let second = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("raising the limit should wake a waiting turn")
            .expect("the waiting turn should not panic");
        drop(second);
        drop(first);
    }

    #[tokio::test]
    async fn inactivity_watchdog_resets_for_activity_and_holds_for_active_work() {
        let manager = RuntimeProcessManager::new();
        let policy = AgentRuntimePolicy {
            idle_timeout_seconds: 1,
            max_processes_per_plugin: 1,
            ..Default::default()
        };
        let lease = manager.acquire("fixture".into(), policy).await;
        let activity = lease.activity();
        let ticker = {
            let activity = Arc::clone(&activity);
            tokio::spawn(async move {
                for _ in 0..8 {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    activity.touch();
                }
            })
        };
        let result = lease
            .run_with_idle_timeout(async {
                tokio::time::sleep(Duration::from_millis(700)).await;
                Ok::<_, anyhow::Error>(())
            })
            .await;
        ticker.abort();
        assert!(result.is_ok());

        activity.set_active_work(true);
        let result = lease
            .run_with_idle_timeout(async {
                tokio::time::sleep(Duration::from_millis(1_100)).await;
                Ok::<_, anyhow::Error>(())
            })
            .await;
        assert!(result.is_ok());
    }

    fn installation(manifest: Manifest, executable: Option<PathBuf>) -> Installation {
        Installation {
            manifest,
            installed: true,
            enabled: true,
            executable,
            acp: AcpSettings::default(),
            capabilities: Vec::new(),
        }
    }

    #[test]
    fn codex_adapter_launch_uses_only_the_plugin_command() {
        // No built-in fallback: the Bridge launches exactly the command or
        // artifact the plugin declares.
        let launch = installation(native_manifest(AgentKind::Codex), None)
            .adapter_launch()
            .expect("adapter launch");
        assert_eq!(launch.program, PathBuf::from("omni-codex-adapter"));
        assert!(launch.args.is_empty());
    }

    #[test]
    fn adapter_launch_prefers_an_installed_executable() {
        let executable = PathBuf::from("/opt/omni/omni-codex-adapter");
        let launch = installation(native_manifest(AgentKind::Codex), Some(executable.clone()))
            .adapter_launch()
            .expect("adapter launch");
        assert_eq!(launch.program, executable);
        assert!(launch.args.is_empty());
    }

    #[test]
    fn auth_requires_the_auth_capability() {
        let mut codex = installation(native_manifest(AgentKind::Codex), None);
        codex.capabilities = vec!["auth".to_string()];
        assert!(supports_auth_capability(&codex));

        // Same adapter without the declared capability has no login entry.
        let no_auth = installation(native_manifest(AgentKind::Codex), None);
        assert!(!supports_auth_capability(&no_auth));

        assert!(!supports_auth_capability(&installation(
            native_manifest(AgentKind::ClaudeCode),
            None
        )));
        assert!(!supports_auth_capability(&installation(
            native_manifest(AgentKind::Acp),
            None
        )));
    }
}
