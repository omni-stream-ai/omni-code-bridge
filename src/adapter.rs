use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

use crate::agent_runtime_plugins::NativeLaunch;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use base64::Engine as _;
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::mpsc,
    time::sleep,
};

#[cfg(test)]
use tokio::io::AsyncReadExt;

use crate::{
    ai_approval::{self, AiApprovalDecisionKind},
    app_state::{APPROVAL_LANGUAGE, AppState},
    approval_policy::{self, AutoApprovalDecision},
    bridge_settings::BridgeSettings,
    claude_hook::{
        ClaudeHookStatusEvent, ClaudePermissionRequest, append_always_allow_command,
        claude_state_dir, ensure_runtime_dirs, request_path, response_from_choice, response_path,
    },
    claude_store::{load_claude_archive_summary, load_claude_messages},
    debug_log,
    models::{
        AcpAgentDiagnostic, AcpHandshakeProbe, AcpProfile, AgentKind, ApprovalChoice, ApprovalKind,
        ApprovalRequest, ChatMessage, PiExtensionUiRequest, PiExtensionUiResponseInput,
        ProjectSummary, ReasoningEffort, ResolvedProviderConfig, SessionDiffEvent, SessionSummary,
    },
    session_domain::{ActivityKind, EntityState},
    session_status::{ActivityCommand, ActivityControl, BackgroundProcesses},
    session_store::{
        SessionArchiveSummary, codex_profile_for_session_file, load_session_messages,
        project_id_for_path, truncate_preview,
    },
};
use pi as pi_agent_rust;

#[derive(Debug)]
pub(crate) struct NativeOutcomeCommitError(String);

#[derive(Debug)]
struct CodexConfirmedTurnError(String);

impl std::fmt::Display for CodexConfirmedTurnError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for CodexConfirmedTurnError {}

#[derive(Debug)]
struct CodexWriterBusy;

impl std::fmt::Display for CodexWriterBusy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("原 Codex 会话正在其他窗口或进程中打开，请关闭对应会话后重试，或新建会话分析；原会话及历史已保留")
    }
}

impl std::error::Error for CodexWriterBusy {}

impl std::fmt::Display for NativeOutcomeCommitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for NativeOutcomeCommitError {}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ProviderActivity {
    pub correlation_key: Option<String>,
    pub kind: ActivityKind,
    pub state: EntityState,
    pub title: String,
    pub payload: Value,
}

pub(crate) fn provider_activity_from_status(status: impl Into<String>) -> ProviderActivity {
    let title = status.into();
    let status = title.trim_start().to_ascii_lowercase();
    let label = status
        .strip_prefix('[')
        .and_then(|value| value.split_once(']'))
        .map(|(label, _)| label);
    let kind = if status.starts_with("[reasoning")
        || status.starts_with("[thinking")
        || status.starts_with("[claude:thinking")
    {
        ActivityKind::Reasoning
    } else if status.starts_with("[command:output]")
        || status.starts_with("[exec:output]")
        || status.starts_with("[process:output]")
        || status.starts_with("[exec]:")
        || status.starts_with("[process]:")
        || (status.starts_with("[command:")
            && (status.contains("completed]")
                || status.contains("failed]")
                || status.contains("finished]")))
        || status.contains(" tool result")
    {
        ActivityKind::ToolResult
    } else if status.starts_with("[exec]")
        || status.starts_with("[process]")
        || status.starts_with("[command")
        || status.starts_with("[tool]")
        || label.is_some_and(|label| {
            label.starts_with("claude:") && !label.contains("thinking")
                || label.starts_with("opencode:")
                    && !label.contains("error")
                    && !label.contains("permission")
                    && !matches!(label, "opencode:session" | "opencode:storage")
        })
    {
        ActivityKind::ToolCall
    } else {
        ActivityKind::Progress
    };
    let state = if status.contains("failed") || status.contains("error") {
        EntityState::Failed
    } else if kind == ActivityKind::ToolResult
        || status.contains("completed")
        || status.contains("finished")
        || status.contains(" exit ")
    {
        EntityState::Completed
    } else {
        EntityState::Running
    };
    let correlation_key = match kind {
        ActivityKind::ToolCall | ActivityKind::ToolResult | ActivityKind::Reasoning => {
            label.map(|label| {
                let normalized_label = label
                    .replace(":output", "")
                    .replace(":running", "")
                    .replace(":completed", "")
                    .replace(":finished", "")
                    .replace(":failed", "");
                let detail = title
                    .split_once(']')
                    .map(|(_, detail)| detail.trim())
                    .unwrap_or_default()
                    .split(" (exit ")
                    .next()
                    .unwrap_or_default();
                if !detail.is_empty() {
                    format!("{normalized_label}:{detail}")
                } else {
                    normalized_label
                }
            })
        }
        _ => None,
    };
    ProviderActivity {
        correlation_key,
        kind,
        state,
        title,
        payload: serde_json::json!({ "source": "provider", "raw_status": status }),
    }
}

#[cfg(test)]
mod provider_activity_kind_tests {
    use super::*;

    #[test]
    fn maps_structured_provider_status_labels() {
        assert_eq!(
            provider_activity_from_status("[reasoning:thinking] checking state").kind,
            ActivityKind::Reasoning
        );
        assert_eq!(
            provider_activity_from_status("[exec] cargo test").kind,
            ActivityKind::ToolCall
        );
        assert_eq!(
            provider_activity_from_status("[command:output] passed").kind,
            ActivityKind::ToolResult
        );
        assert_eq!(
            provider_activity_from_status("waiting for background tasks").kind,
            ActivityKind::Progress
        );
        assert_eq!(
            provider_activity_from_status("[exec]:stdout ok").kind,
            ActivityKind::ToolResult
        );
        assert_eq!(
            provider_activity_from_status("[opencode:bash:running] cargo test").kind,
            ActivityKind::ToolCall
        );
        assert_eq!(
            provider_activity_from_status("[claude:thinking] started").kind,
            ActivityKind::Reasoning
        );
        assert_eq!(
            provider_activity_from_status("[claude:bash] started").kind,
            ActivityKind::ToolCall
        );
        assert_eq!(
            provider_activity_from_status("[opencode:error] failed").kind,
            ActivityKind::Progress
        );
        assert_eq!(
            provider_activity_from_status("[opencode:permission:asked] exec").kind,
            ActivityKind::Progress
        );
        assert_eq!(
            provider_activity_from_status("[acp] turn completed").kind,
            ActivityKind::Progress
        );
        assert_eq!(
            provider_activity_from_status("[command:running] cargo test").correlation_key,
            provider_activity_from_status("[command:completed] cargo test").correlation_key
        );
    }
}

const CODEX_IDLE_TICK_SECONDS: u64 = 15;
const CODEX_COMMAND_SOFT_RECOVERY_IDLE_TICKS: u32 = 8;
const CODEX_COMMAND_STALLED_IDLE_TICKS: u32 = 20;
// Missing command items can reflect incomplete provider snapshots. Repeated
// observations request more status information; they cannot cancel the turn.
const CODEX_COMMAND_MISSING_ITEM_CONFIRMATIONS: u32 = 4;
const CODEX_MAX_NETWORK_RETRIES: usize = 7;
// Internal tool hosts may still be active after their visible work items
// finish. These probes only reconcile status and never interrupt work.
const CODEX_ORPHAN_PROBE_IDLE_TICKS: u32 = 4;
const CODEX_ORPHAN_PROBE_CONFIRMATIONS: u32 = 4;
const ACP_JSON_RPC_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const ACP_READINESS_TIMEOUT: Duration = Duration::from_secs(5);
const CODEX_JSON_RPC_RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);
const CODEX_SKILL_CATALOG_TIMEOUT: Duration = Duration::from_secs(4);
const OPENCODE_HANDOFF_RECOVERY_TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(test)]
static CODEX_IDLE_TICK_TEST_MS: AtomicU64 = AtomicU64::new(0);

fn codex_idle_tick_duration() -> Duration {
    #[cfg(test)]
    {
        let milliseconds = CODEX_IDLE_TICK_TEST_MS.load(Ordering::SeqCst);
        if milliseconds > 0 {
            return Duration::from_millis(milliseconds);
        }
    }
    Duration::from_secs(CODEX_IDLE_TICK_SECONDS)
}
const AGENT_READINESS_CACHE_TTL: Duration = Duration::from_secs(5);
#[cfg(test)]
static ACP_JSON_RPC_HANDSHAKE_TIMEOUT_TEST_MS: AtomicU64 = AtomicU64::new(0);

#[async_trait]
pub trait AgentProvider: Send + Sync {
    /// A cheap source revision for invalidating session lists before their TTL.
    async fn catalog_revision(&self) -> Option<u64> {
        None
    }

    async fn list_projects(&self) -> HashMap<String, ProjectSummary> {
        HashMap::new()
    }

    async fn list_sessions(&self) -> HashMap<String, SessionSummary> {
        HashMap::new()
    }

    /// Return native names separately from titles derived from the conversation.
    async fn list_sessions_with_titles(
        &self,
    ) -> (HashMap<String, SessionSummary>, HashMap<String, String>) {
        (self.list_sessions().await, HashMap::new())
    }

    async fn list_messages(&self, _session_id: &str) -> Option<Vec<ChatMessage>> {
        None
    }

    /// A revision of the transcript itself, independent of title/catalog time.
    /// None means consumers must read the messages before declaring a cache hit.
    async fn message_revision(&self, _session_id: &str) -> Option<String> {
        None
    }

    async fn default_runtime_ref(&self, _session_id: &str) -> Option<String> {
        None
    }

    async fn cancel_session(
        &self,
        _session_id: &str,
        _runtime_session_ref: Option<&str>,
    ) -> Result<bool> {
        Ok(false)
    }

    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        system_prompt: Option<String>,
        reply: ChatMessage,
        provider_config: Option<ResolvedProviderConfig>,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()>;

    async fn summarize_reply(
        &self,
        _state: Arc<AppState>,
        _session: SessionSummary,
        _content: String,
    ) -> Result<String> {
        bail!("summary is not supported by this agent")
    }
}

pub struct ProviderRegistry {
    providers: HashMap<AgentKind, Arc<dyn AgentProvider>>,
}

impl ProviderRegistry {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::build(None)
    }

    pub(crate) fn with_settings(
        settings: Arc<crate::bridge_settings::BridgeSettingsStore>,
    ) -> Self {
        Self::build(Some(settings))
    }

    fn build(settings: Option<Arc<crate::bridge_settings::BridgeSettingsStore>>) -> Self {
        let mut providers: HashMap<AgentKind, Arc<dyn AgentProvider>> = HashMap::new();
        for kind in crate::agent_runtime_plugins::NATIVE_KINDS {
            let provider: Arc<dyn AgentProvider> = match kind {
                AgentKind::Codex => Arc::new(AdapterProvider::new(
                    kind,
                    Some(Arc::new(CodexProvider {
                        settings: settings.clone(),
                        ..CodexProvider::new()
                    })),
                    settings.clone(),
                )),
                AgentKind::ClaudeCode => Arc::new(AdapterProvider::new(
                    kind,
                    Some(Arc::new(ClaudeCodeProvider::new())),
                    settings.clone(),
                )),
                AgentKind::OpenCode => Arc::new(AdapterProvider::new(
                    kind,
                    Some(Arc::new(OpenCodeProvider::new())),
                    settings.clone(),
                )),
                AgentKind::Acp => Arc::new(AcpProvider {
                    settings: settings.clone(),
                    ..AcpProvider::new()
                }),
                AgentKind::Pi => Arc::new(AdapterProvider::new(
                    kind,
                    if cfg!(test) {
                        Some(Arc::new(PiAgentProvider) as Arc<dyn AgentProvider>)
                    } else {
                        None
                    },
                    settings.clone(),
                )),
                _ => unreachable!("managed agent runtime has no provider"),
            };
            providers.insert(kind, provider);
        }
        providers.insert(
            AgentKind::Custom,
            Arc::new(AdapterProvider::new(
                AgentKind::Custom,
                None,
                settings.clone(),
            )),
        );
        Self { providers }
    }
}

fn drain_stdout(mut rx: mpsc::UnboundedReceiver<std::result::Result<String, String>>) -> String {
    let mut output = String::new();
    loop {
        match rx.try_recv() {
            Ok(Ok(line)) => {
                output.push_str(&line);
                output.push('\n');
            }
            _ => break,
        }
    }
    output
}

async fn list_acp_sessions(config: &crate::models::AcpServerConfig) -> Result<AcpSessionCache> {
    let (mut child, mut stdin, mut stdout_rx, stderr_task, stderr_buffer, _command_name) =
        AcpProvider::spawn_and_init(config).await?;

    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();
    let result = async {
        AcpProvider::initialize_acp(
            &mut stdin,
            &mut stdout_rx,
            &mut child,
            &stderr_buffer,
            &mut raw_stdout,
            &mut next_request_id,
            "omni-code-bridge-lister",
        )
        .await?;

        let params = serde_json::json!({});
        let list_id =
            send_json_rpc_request(&mut stdin, &mut next_request_id, "session/list", params).await?;
        let response = wait_for_acp_json_rpc_response(
            &mut child,
            &mut stdout_rx,
            &mut raw_stdout,
            &stderr_buffer,
            list_id,
            acp_json_rpc_handshake_timeout(),
            "session/list",
        )
        .await?;

        let sessions = response
            .get("sessions")
            .and_then(|v: &Value| v.as_array())
            .cloned()
            .unwrap_or_default();
        let mut result = AcpSessionCache::default();
        for entry in sessions {
            let Some(native_id) = entry
                .get("sessionId")
                .or_else(|| entry.get("id"))
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            else {
                continue;
            };
            let id = if crate::agent_runtime_plugins::is_plugin_provider(&config.id) {
                use sha2::{Digest, Sha256};
                let mut hash = Sha256::new();
                hash.update(config.id.as_bytes());
                hash.update([0]);
                hash.update(native_id.as_bytes());
                format!("acp-plugin-{:x}", hash.finalize())
            } else {
                native_id.to_owned()
            };
            let title = entry
                .get("title")
                .or_else(|| entry.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("ACP session")
                .to_string();
            let cwd = entry
                .get("cwd")
                .or_else(|| entry.get("workingDirectory"))
                .and_then(Value::as_str);
            let project_id = cwd
                .map(crate::session_store::project_id_for_path)
                .unwrap_or_else(|| "acp-project".to_string());
            let updated_at = entry
                .get("updatedAt")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|time| time.with_timezone(&chrono::Utc))
                .unwrap_or_else(chrono::Utc::now);
            if let Some(root) = cwd {
                result
                    .projects
                    .entry(project_id.clone())
                    .or_insert_with(|| ProjectSummary {
                        icon_data_uri: None,
                        id: project_id.clone(),
                        name: project_name_from_path(root),
                        root_path: root.to_owned(),
                        updated_at,
                        session_count: 0,
                        last_session_preview: None,
                        git_branch: None,
                        git_status: None,
                    });
            }
            result.native_titles.insert(id.clone(), title.clone());
            result.sessions.insert(
                id.clone(),
                SessionSummary {
                    id: id.clone(),
                    project_id,
                    title,
                    agent: AgentKind::Acp,
                    brief_reply_mode: false,
                    approval_mode: Default::default(),
                    status: crate::models::SessionStatus::Idle,
                    updated_at,
                    unread_count: 0,
                    last_message_preview: None,
                    pending_approval: None,
                    runtime_session_ref: Some(native_id.to_owned()),
                    provider_id: config.id.clone().into(),
                    reasoning_effort: None,
                    model: None,
                    profile_id: None,
                    profile_name: None,
                },
            );
        }
        Ok::<_, anyhow::Error>(result)
    }
    .await;

    let _ = child.kill().await;
    let _ = drain_stdout(stdout_rx);
    drop(stderr_task);
    result
}

async fn load_acp_session_messages(
    config: &crate::models::AcpServerConfig,
    session_id: &str,
) -> Result<Vec<ChatMessage>> {
    let (mut child, mut stdin, mut stdout_rx, stderr_task, stderr_buffer, _command_name) =
        AcpProvider::spawn_and_init(config).await?;

    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();
    let mut messages: Vec<ChatMessage> = Vec::new();
    let sid = session_id.to_string();

    let result = async {
        AcpProvider::initialize_acp(
            &mut stdin, &mut stdout_rx, &mut child,
            &stderr_buffer, &mut raw_stdout, &mut next_request_id,
            "omni-code-bridge-messages",
        ).await?;

        let load_request = crate::acp_client::build_load_session_request(
            &sid,
            &std::env::current_dir()?.display().to_string(),
        );
        let load_params = crate::acp_client::serialize_to_json_value(&load_request)?;
        let load_id = send_json_rpc_request(&mut stdin, &mut next_request_id, "session/load", load_params).await?;

        loop {
            tokio::select! {
                maybe_line = stdout_rx.recv() => {
                    let Some(line) = maybe_line else { break };
                    let line = line.map_err(anyhow::Error::msg)?;
                    let value = serde_json::from_str::<Value>(&line)
                        .unwrap_or_else(|_| serde_json::json!({ "raw_line": line }));

                    if let Some(id) = value.get("id").and_then(jsonrpc_id_to_string) {
                        if id == load_id.to_string() {
                            break;
                        }
                    }

                    if value.get("method").and_then(Value::as_str) == Some("session/update") {
                        let update_params = value
                            .pointer("/params/update")
                            .or_else(|| value.get("params"))
                            .unwrap_or(&Value::Null);
                        if let Ok(notif) = crate::acp_client::AcpMessageParser::parse_session_update(update_params) {
                            let now = chrono::Utc::now();
                            match &notif.update {
                                agent_client_protocol::schema::v1::SessionUpdate::UserMessageChunk(chunk) => {
                                    if let agent_client_protocol::schema::v1::ContentBlock::Text(tc) = &chunk.content {
                                        if let Some(last) = messages.last_mut() {
                                            if last.role == crate::models::MessageRole::User {
                                                last.content.push_str(&tc.text);
                                            }
                                        }
                                        if messages.is_empty() || messages.last().map(|m| &m.role) != Some(&crate::models::MessageRole::User) {
                                            messages.push(ChatMessage {
                                                assistant_phase: None,
                                                id: uuid::Uuid::new_v4().to_string(),
                                                session_id: sid.clone(),
                                                role: crate::models::MessageRole::User,
                                                content: tc.text.clone(),
                                                created_at: now,
                                            });
                                        }
                                    }
                                }
                                agent_client_protocol::schema::v1::SessionUpdate::AgentMessageChunk(chunk) => {
                                    if let agent_client_protocol::schema::v1::ContentBlock::Text(tc) = &chunk.content {
                                        if let Some(last) = messages.last_mut() {
                                            if last.role == crate::models::MessageRole::Assistant {
                                                last.content.push_str(&tc.text);
                                            }
                                        }
                                        if messages.is_empty() || messages.last().map(|m| &m.role) != Some(&crate::models::MessageRole::Assistant) {
                                            messages.push(ChatMessage {
                                                assistant_phase: None,
                                                id: uuid::Uuid::new_v4().to_string(),
                                                session_id: sid.clone(),
                                                role: crate::models::MessageRole::Assistant,
                                                content: tc.text.clone(),
                                                created_at: now,
                                            });
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
        Ok::<_, anyhow::Error>(messages)
    }.await;

    let _ = child.kill().await;
    let _ = drain_stdout(stdout_rx);
    drop(stderr_task);
    result
}

async fn summarize_with_acp(
    config: &crate::models::AcpServerConfig,
    content: &str,
) -> Result<String> {
    let (mut child, mut stdin, mut stdout_rx, stderr_task, stderr_buffer, _command_name) =
        AcpProvider::spawn_and_init(config).await?;

    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();

    let result = async {
        AcpProvider::initialize_acp(
            &mut stdin, &mut stdout_rx, &mut child,
            &stderr_buffer, &mut raw_stdout, &mut next_request_id,
            "omni-code-bridge-summary",
        ).await?;

        let new_request = crate::acp_client::build_new_session_request(
            &std::env::current_dir()?.display().to_string(),
        );
        let new_params = crate::acp_client::serialize_to_json_value(&new_request)?;
        let session_req_id = send_json_rpc_request(
            &mut stdin, &mut next_request_id, "session/new", new_params,
        ).await?;
        let session_response = wait_for_acp_json_rpc_response(
            &mut child, &mut stdout_rx, &mut raw_stdout,
            &stderr_buffer, session_req_id,
            acp_json_rpc_handshake_timeout(), "session/new",
        ).await?;
        let session_id = session_response
            .get("sessionId")
            .or_else(|| session_response.pointer("/session/id"))
            .and_then(Value::as_str)
            .context("ACP summary session/new did not return sessionId")?
            .to_string();

        let prompt_text = summary_prompt(content);
        let prompt_request = crate::acp_client::build_prompt_request(&session_id, &prompt_text);
        let prompt_params = crate::acp_client::serialize_to_json_value(&prompt_request)?;
        let prompt_id = send_json_rpc_request(
            &mut stdin, &mut next_request_id, "session/prompt", prompt_params,
        ).await?;

        let mut full_text = String::new();
        loop {
            tokio::select! {
                maybe_line = stdout_rx.recv() => {
                    let Some(line) = maybe_line else { break };
                    let line = line.map_err(anyhow::Error::msg)?;
                    let value = serde_json::from_str::<Value>(&line)
                        .unwrap_or_else(|_| serde_json::json!({ "raw_line": line }));

                    if let Some(id) = value.get("id").and_then(jsonrpc_id_to_string) {
                        if id == prompt_id.to_string() {
                            break;
                        }
                    }

                    if value.get("method").and_then(Value::as_str) == Some("session/update") {
                        let update_params = value
                            .pointer("/params/update")
                            .or_else(|| value.get("params"))
                            .unwrap_or(&Value::Null);
                        if let Ok(notif) = crate::acp_client::AcpMessageParser::parse_session_update(update_params) {
                            if let Some(delta) = crate::acp_client::extract_text_from_update(&notif.update) {
                                full_text.push_str(&delta);
                            }
                        }
                    } else if value.get("method").and_then(Value::as_str) == Some("session/notification") {
                        let params = value.get("params").unwrap_or(&Value::Null);
                        if let Some(delta) = extract_acp_message_chunk(params) {
                            full_text.push_str(&delta);
                        }
                    }
                }
            }
        }
        if full_text.trim().is_empty() {
            bail!("ACP summary response did not include assistant text");
        }
        Ok::<_, anyhow::Error>(normalize_summary_output(full_text.trim()))
    }.await;

    let _ = child.kill().await;
    let _ = drain_stdout(stdout_rx);
    drop(stderr_task);
    result
}

impl ProviderRegistry {
    #[cfg(test)]
    pub fn from_map(providers: HashMap<AgentKind, Arc<dyn AgentProvider>>) -> Self {
        Self { providers }
    }

    pub fn get(&self, kind: AgentKind) -> Option<Arc<dyn AgentProvider>> {
        self.providers.get(&kind).cloned()
    }

    pub fn all(&self) -> Vec<Arc<dyn AgentProvider>> {
        self.providers.values().cloned().collect()
    }

    pub async fn catalog_revisions(&self) -> HashMap<AgentKind, Option<u64>> {
        let mut revisions = HashMap::new();
        for (kind, provider) in &self.providers {
            revisions.insert(*kind, provider.catalog_revision().await);
        }
        revisions
    }
}

#[cfg(test)]
struct StubProvider {
    kind: AgentKind,
}

/// In-process provider backed by pi_agent_rust's stable SDK surface.
struct PiAgentProvider;

struct BridgePiExtensionUiHandler {
    state: Arc<AppState>,
    session_id: String,
}

struct PendingPiUiCleanup {
    state: Arc<AppState>,
    session_id: String,
    request_id: String,
    armed: bool,
}

type AgentInputReplies<T> =
    FuturesUnordered<BoxFuture<'static, (String, T, Option<PiExtensionUiResponseInput>)>>;

async fn queue_agent_input<T: Send + 'static>(
    replies: &mut AgentInputReplies<T>,
    state: &AppState,
    session_id: &str,
    request: PiExtensionUiRequest,
    context: T,
) -> std::result::Result<(), String> {
    let request_id = request.request_id.clone();
    let receiver = state.request_pi_extension_ui(session_id, request).await?;
    replies.push(Box::pin(async move {
        (request_id, context, receiver.await.ok())
    }));
    Ok(())
}

impl Drop for PendingPiUiCleanup {
    fn drop(&mut self) {
        if self.armed {
            self.state
                .cancel_pi_extension_ui_sync(&self.session_id, &self.request_id);
        }
    }
}

#[async_trait]
impl pi_agent_rust::sdk::ExtensionUiHandler for BridgePiExtensionUiHandler {
    async fn request_ui(
        &self,
        request: pi_agent_rust::extensions::ExtensionUiRequest,
    ) -> pi_agent_rust::PiResult<Option<pi_agent_rust::extensions::ExtensionUiResponse>> {
        let request_id = request.id.clone();
        let timeout_ms = request.timeout_ms.unwrap_or(120_000).clamp(1_000, 600_000);
        let receiver = self
            .state
            .request_pi_extension_ui(
                &self.session_id,
                crate::models::PiExtensionUiRequest {
                    request_id: request.id.clone(),
                    method: request.method,
                    payload: request.payload,
                    extension_id: request.extension_id,
                    timeout_ms: Some(timeout_ms),
                },
            )
            .await
            .map_err(pi_agent_rust::Error::session)?;
        let mut cleanup = PendingPiUiCleanup {
            state: Arc::clone(&self.state),
            session_id: self.session_id.clone(),
            request_id: request_id.clone(),
            armed: true,
        };
        let response = receiver.await;
        cleanup.armed = false;
        match response {
            Ok(response) if !response.cancelled => {
                Ok(Some(pi_agent_rust::extensions::ExtensionUiResponse {
                    id: request_id,
                    value: response.value,
                    cancelled: false,
                }))
            }
            Ok(_) | Err(_) => Ok(None),
        }
    }
}

fn pi_extension_commands_from_handle(
    handle: &pi_agent_rust::sdk::AgentSessionHandle,
) -> Vec<crate::models::PiExtensionCommand> {
    handle
        .session()
        .extensions
        .as_ref()
        .map(|region| region.manager().list_commands())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|command| {
            let name = command.get("name")?.as_str()?.trim();
            if name.is_empty() {
                return None;
            }
            Some(crate::models::PiExtensionCommand {
                name: format!("/{}", name.trim_start_matches('/')),
                description: command
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                source: command
                    .get("extension_id")
                    .or_else(|| command.get("source"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
        })
        .collect()
}

fn pi_activity_from_event(event: pi_agent_rust::sdk::AgentEvent) -> Option<ProviderActivity> {
    use pi_agent_rust::sdk::AgentEvent;

    let activity = match event {
        AgentEvent::AgentStart { session_id } => ProviderActivity {
            correlation_key: Some("pi:agent".to_string()),
            kind: ActivityKind::Progress,
            state: EntityState::Running,
            title: "[pi] agent started".to_string(),
            payload: serde_json::json!({ "source": "pi", "session_id": session_id }),
        },
        AgentEvent::AgentEnd { error, .. } => ProviderActivity {
            correlation_key: Some("pi:agent".to_string()),
            kind: ActivityKind::Progress,
            state: if error.is_some() {
                EntityState::Failed
            } else {
                EntityState::Completed
            },
            title: error.as_ref().map_or_else(
                || "[pi] agent finished".to_string(),
                |error| format!("[pi:error] {error}"),
            ),
            payload: serde_json::json!({ "source": "pi", "error": error }),
        },
        AgentEvent::TurnStart { turn_index, .. } => ProviderActivity {
            correlation_key: Some(format!("pi:turn:{turn_index}")),
            kind: ActivityKind::Progress,
            state: EntityState::Running,
            title: format!("[pi] turn {} started", turn_index + 1),
            payload: serde_json::json!({ "source": "pi", "turn_index": turn_index }),
        },
        AgentEvent::TurnEnd { turn_index, .. } => ProviderActivity {
            correlation_key: Some(format!("pi:turn:{turn_index}")),
            kind: ActivityKind::Progress,
            state: EntityState::Completed,
            title: format!("[pi] turn {} finished", turn_index + 1),
            payload: serde_json::json!({ "source": "pi", "turn_index": turn_index }),
        },
        AgentEvent::MessageUpdate {
            assistant_message_event,
            ..
        } => match assistant_message_event {
            pi_agent_rust::model::AssistantMessageEvent::ThinkingStart {
                content_index, ..
            } => ProviderActivity {
                correlation_key: Some(format!("pi:thinking:{content_index}")),
                kind: ActivityKind::Reasoning,
                state: EntityState::Running,
                title: "[pi:thinking] started".to_string(),
                payload: serde_json::json!({ "source": "pi", "content_index": content_index }),
            },
            pi_agent_rust::model::AssistantMessageEvent::ThinkingDelta {
                content_index,
                delta,
                ..
            } => {
                if delta.is_empty() {
                    return None;
                }
                ProviderActivity {
                    correlation_key: Some(format!("pi:thinking:{content_index}")),
                    kind: ActivityKind::Reasoning,
                    state: EntityState::Running,
                    title: format!("[pi:thinking] {delta}"),
                    payload: serde_json::json!({ "source": "pi", "content_index": content_index, "delta": delta }),
                }
            }
            pi_agent_rust::model::AssistantMessageEvent::ThinkingEnd {
                content_index,
                content,
                ..
            } => ProviderActivity {
                correlation_key: Some(format!("pi:thinking:{content_index}")),
                kind: ActivityKind::Reasoning,
                state: EntityState::Completed,
                title: format!("[pi:thinking] {content}"),
                payload: serde_json::json!({ "source": "pi", "content_index": content_index, "content": content }),
            },
            _ => return None,
        },
        AgentEvent::ToolExecutionStart {
            tool_call_id,
            tool_name,
            args,
        } => ProviderActivity {
            correlation_key: Some(format!("pi:tool:{tool_call_id}")),
            kind: ActivityKind::ToolCall,
            state: EntityState::Running,
            title: format!("[pi:{tool_name}] started"),
            payload: serde_json::json!({ "source": "pi", "tool_call_id": tool_call_id, "tool_name": tool_name, "args": args }),
        },
        AgentEvent::ToolExecutionUpdate {
            tool_call_id,
            tool_name,
            args,
            partial_result,
        } => ProviderActivity {
            correlation_key: Some(format!("pi:tool:{tool_call_id}")),
            kind: ActivityKind::ToolResult,
            state: EntityState::Running,
            title: format!("[pi:{tool_name}:output] running"),
            payload: serde_json::json!({ "source": "pi", "tool_call_id": tool_call_id, "tool_name": tool_name, "args": args, "partial_result": partial_result }),
        },
        AgentEvent::ToolExecutionEnd {
            tool_call_id,
            tool_name,
            result,
            is_error,
        } => ProviderActivity {
            correlation_key: Some(format!("pi:tool:{tool_call_id}")),
            kind: ActivityKind::ToolResult,
            state: if is_error {
                EntityState::Failed
            } else {
                EntityState::Completed
            },
            title: format!(
                "[pi:{tool_name}:output] {}",
                if is_error { "failed" } else { "completed" }
            ),
            payload: serde_json::json!({ "source": "pi", "tool_call_id": tool_call_id, "tool_name": tool_name, "result": result, "is_error": is_error }),
        },
        AgentEvent::AutoCompactionStart { reason } => ProviderActivity {
            correlation_key: Some("pi:compaction".to_string()),
            kind: ActivityKind::Progress,
            state: EntityState::Running,
            title: format!("[pi:compaction] {reason}"),
            payload: serde_json::json!({ "source": "pi", "reason": reason }),
        },
        AgentEvent::AutoCompactionEnd {
            aborted,
            error_message,
            ..
        } => ProviderActivity {
            correlation_key: Some("pi:compaction".to_string()),
            kind: ActivityKind::Progress,
            state: if aborted || error_message.is_some() {
                EntityState::Failed
            } else {
                EntityState::Completed
            },
            title: error_message.as_ref().map_or_else(
                || "[pi:compaction] completed".to_string(),
                |error| format!("[pi:compaction] {error}"),
            ),
            payload: serde_json::json!({ "source": "pi", "aborted": aborted, "error": error_message }),
        },
        AgentEvent::AutoRetryStart {
            attempt,
            max_attempts,
            delay_ms,
            error_message,
        } => ProviderActivity {
            correlation_key: Some("pi:retry".to_string()),
            kind: ActivityKind::Progress,
            state: EntityState::Running,
            title: format!(
                "[pi:retry] attempt {attempt}/{max_attempts} in {delay_ms}ms: {error_message}"
            ),
            payload: serde_json::json!({ "source": "pi", "attempt": attempt, "max_attempts": max_attempts, "delay_ms": delay_ms, "error": error_message }),
        },
        AgentEvent::AutoRetryEnd {
            success,
            attempt,
            final_error,
        } => ProviderActivity {
            correlation_key: Some("pi:retry".to_string()),
            kind: ActivityKind::Progress,
            state: if success {
                EntityState::Completed
            } else {
                EntityState::Failed
            },
            title: final_error.as_ref().map_or_else(
                || format!("[pi:retry] recovered on attempt {attempt}"),
                |error| format!("[pi:retry] failed: {error}"),
            ),
            payload: serde_json::json!({ "source": "pi", "attempt": attempt, "success": success, "error": final_error }),
        },
        AgentEvent::ExtensionError {
            extension_id,
            event,
            error,
        } => ProviderActivity {
            correlation_key: extension_id.as_ref().map(|id| format!("pi:extension:{id}")),
            kind: ActivityKind::Progress,
            state: EntityState::Failed,
            title: format!("[pi:extension:error] {error}"),
            payload: serde_json::json!({ "source": "pi", "extension_id": extension_id, "event": event, "error": error }),
        },
        _ => return None,
    };
    Some(activity)
}

fn pi_safe_id(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '-'
            }
        })
        .collect()
}

fn configure_pi_provider(
    config: &ResolvedProviderConfig,
    session_id: &str,
    model: Option<&str>,
) -> Result<String> {
    static MODELS_FILE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let _guard = MODELS_FILE_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let raw_id = config.provider_id.as_deref().unwrap_or("selected");
    let legacy_provider_id = format!("omni-bridge-{}", pi_safe_id(raw_id));
    let provider_id = format!("{legacy_provider_id}-session-{}", pi_safe_id(session_id));
    let api = match config.format {
        crate::models::ApiFormat::Codex => "openai-responses",
        crate::models::ApiFormat::OpenAiCompatible => "openai-completions",
        crate::models::ApiFormat::AnthropicMessages => "anthropic-messages",
        crate::models::ApiFormat::Acp => bail!("ACP format cannot be used by Pi Agent"),
    };
    let auth_header = !matches!(config.format, crate::models::ApiFormat::AnthropicMessages);

    let models_path =
        pi_agent_rust::models::default_models_path(&pi_agent_rust::sdk::Config::global_dir());
    let mut root =
        if models_path.exists() {
            serde_json::from_slice::<Value>(&std::fs::read(&models_path).with_context(|| {
                format!("read Pi model configuration {}", models_path.display())
            })?)
            .with_context(|| format!("parse Pi model configuration {}", models_path.display()))?
        } else {
            serde_json::json!({ "providers": {} })
        };
    let providers = root
        .as_object_mut()
        .context("Pi models.json root must be an object")?
        .entry("providers")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .context("Pi models.json providers must be an object")?;
    let legacy_models = providers
        .get(&legacy_provider_id)
        .and_then(|provider| provider.get("models"))
        .cloned();
    let provider = providers
        .entry(provider_id.clone())
        .or_insert_with(|| serde_json::json!({}));
    let provider = provider
        .as_object_mut()
        .context("Pi provider configuration must be an object")?;
    provider.insert(
        "baseUrl".to_string(),
        Value::String(config.base_url.clone()),
    );
    provider.insert("api".to_string(), Value::String(api.to_string()));
    provider.insert("authHeader".to_string(), Value::Bool(auth_header));
    if let Some(model) = model {
        provider.insert(
            "models".to_string(),
            serde_json::json!([{ "id": model, "name": model }]),
        );
    } else if let Some(models) = legacy_models {
        provider.insert("models".to_string(), models);
    } else if !provider
        .get("models")
        .and_then(Value::as_array)
        .is_some_and(|models| !models.is_empty())
    {
        bail!(
            "Pi provider {} has no model configured and no models saved in {}",
            config.provider_id.as_deref().unwrap_or("selected"),
            models_path.display()
        );
    }
    if let Some(parent) = models_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create Pi config directory {}", parent.display()))?;
    }
    let temp_path = models_path.with_extension(format!("json.tmp-{}", std::process::id()));
    std::fs::write(&temp_path, serde_json::to_vec_pretty(&root)?)
        .with_context(|| format!("write Pi model configuration {}", temp_path.display()))?;
    std::fs::rename(&temp_path, &models_path).with_context(|| {
        format!(
            "replace Pi model configuration {} with {}",
            models_path.display(),
            temp_path.display()
        )
    })?;
    Ok(provider_id)
}

#[async_trait]
impl AgentProvider for PiAgentProvider {
    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        system_prompt: Option<String>,
        reply: ChatMessage,
        provider_config: Option<ResolvedProviderConfig>,
        _reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()> {
        let mut extension_paths = state
            .pi_plugins
            .enabled_paths(&session.project_id)
            .context("resolve managed Pi plugins")?;
        extension_paths.extend(
            std::env::var("PI_EXTENSION_PATHS")
                .ok()
                .into_iter()
                .flat_map(|value| {
                    value
                        .split(',')
                        .map(str::trim)
                        .filter(|p| !p.is_empty())
                        .map(PathBuf::from)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        );
        extension_paths.sort();
        extension_paths.dedup();
        let project_root = state
            .project_root_path_for_session(&session.id)
            .await
            .map_err(anyhow::Error::msg)?;
        let cwd = resolve_pi_working_directory(Path::new(&project_root))?;
        let selected_model = session
            .model
            .clone()
            .or_else(|| provider_config.as_ref().and_then(|c| c.model.clone()));
        let pi_provider = provider_config
            .as_ref()
            .map(|config| configure_pi_provider(config, &session.id, selected_model.as_deref()))
            .transpose()?;
        let pi_session_path = state.pi_session_path(&session.id);
        ensure_pi_session_file(
            &pi_session_path,
            &cwd,
            pi_provider.as_deref(),
            selected_model.as_deref(),
        )?;
        let expected_pi_provider = pi_provider.clone();
        let expected_pi_model = selected_model.clone();
        let options = pi_agent_rust::sdk::SessionOptions {
            provider: pi_provider,
            model: selected_model,
            api_key: provider_config
                .as_ref()
                .map(|config| config.api_key.clone()),
            system_prompt,
            working_directory: Some(cwd),
            no_session: false,
            session_path: Some(pi_session_path),
            extension_paths,
            tool_factory: Some(Arc::new(crate::pi_approval::ApprovalToolFactory {
                state: state.clone(),
                session_id: session.id.clone(),
            })),
            extension_ui_handler: Some(Arc::new(BridgePiExtensionUiHandler {
                state: Arc::clone(&state),
                session_id: session.id.clone(),
            })),
            ..Default::default()
        };
        let mut handle = pi_agent_rust::sdk::create_agent_session(options)
            .await
            .context("create pi_agent_rust SDK session")?;
        let extension_commands = pi_extension_commands_from_handle(&handle);
        state.publish_pi_extension_commands(&session.id, extension_commands);
        if let Some(expected_provider) = expected_pi_provider {
            let (actual_provider, actual_model) = handle.model();
            let unexpected_model = expected_pi_model
                .as_ref()
                .is_some_and(|expected_model| actual_model != *expected_model);
            if actual_provider != expected_provider || unexpected_model {
                let expected_model = expected_pi_model.as_deref().unwrap_or("<provider default>");
                bail!(
                    "Pi SDK selected {actual_provider}/{actual_model}, expected {expected_provider}/{expected_model}; refusing to use an unintended endpoint"
                );
            }
        }
        // Built-in commands are handled here for bridge-specific session
        // mutations. Extension slash commands are resolved by the Pi SDK when
        // the prompt is submitted, so they must continue through the normal
        // prompt path below.
        if let Some(command) = input.content.strip_prefix('/') {
            let mut parts = command.split_whitespace();
            match parts.next().unwrap_or_default() {
                "compact" if parts.next().is_none() => {
                    handle.compact(|_| {}).await.context("compact pi session")?;
                    state
                        .emit_assistant_message_snapshot(
                            &session.id,
                            &reply.id,
                            "Pi session compacted.",
                        )
                        .await;
                    state
                        .finish_assistant_message(&session.id, &reply.id)
                        .await
                        .map_err(anyhow::Error::msg)?;
                    return Ok(());
                }
                "model" => {
                    let provider = parts.next();
                    let model = parts.next();
                    if let (Some(provider), Some(model)) = (provider, model) {
                        if parts.next().is_none() {
                            handle
                                .set_model(provider, model)
                                .await
                                .context("set pi model")?;
                            state
                                .update_session_settings(
                                    &session.id,
                                    None,
                                    None,
                                    Some(Some(model.to_string())),
                                )
                                .await
                                .map_err(anyhow::Error::msg)?;
                            let message = format!("Pi model set to {provider}/{model}.");
                            state
                                .emit_assistant_message_snapshot(&session.id, &reply.id, &message)
                                .await;
                            state
                                .finish_assistant_message(&session.id, &reply.id)
                                .await
                                .map_err(anyhow::Error::msg)?;
                            return Ok(());
                        }
                    }
                }
                "name" => {
                    let name = parts.collect::<Vec<_>>().join(" ");
                    if !name.is_empty() {
                        set_pi_session_title(&state, &session.id, &mut handle, name).await?;
                        state
                            .emit_assistant_message_snapshot(
                                &session.id,
                                &reply.id,
                                "Pi session renamed.",
                            )
                            .await;
                        state
                            .finish_assistant_message(&session.id, &reply.id)
                            .await
                            .map_err(anyhow::Error::msg)?;
                        return Ok(());
                    }
                }
                _ => {}
            }
        }
        let session_id = session.id.clone();
        let reply_id = reply.id.clone();
        let text = Arc::new(std::sync::Mutex::new(String::new()));
        let text_for_events = Arc::clone(&text);
        let state_for_events = Arc::clone(&state);
        let state_for_stream = Arc::clone(&state);
        let activity_session_id = session.id.clone();
        let activity_turn_id = crate::app_state::DOMAIN_TURN_ID.try_with(Clone::clone).ok();
        let (pi_event_tx, mut pi_event_rx) = mpsc::unbounded_channel();
        let activity_task = tokio::spawn(async move {
            let consume_events = async {
                while let Some(event) = pi_event_rx.recv().await {
                    if let Some(activity) = pi_activity_from_event(event) {
                        state_for_events
                            .emit_provider_activity(&activity_session_id, activity)
                            .await;
                    }
                }
            };
            if let Some(turn_id) = activity_turn_id {
                crate::app_state::DOMAIN_TURN_ID
                    .scope(turn_id, consume_events)
                    .await;
            } else {
                consume_events.await;
            }
        });
        let stream_turn_id = crate::app_state::DOMAIN_TURN_ID.try_with(Clone::clone).ok();
        let pi_event_handler = Arc::new(move |event| {
            if let pi_agent_rust::sdk::AgentEvent::MessageUpdate {
                assistant_message_event,
                ..
            } = &event
            {
                if let pi_agent_rust::model::AssistantMessageEvent::TextDelta { delta, .. } =
                    assistant_message_event
                {
                    let snapshot = {
                        let mut text = text_for_events.lock().expect("pi text lock poisoned");
                        text.push_str(delta);
                        text.clone()
                    };
                    let state = Arc::clone(&state_for_stream);
                    let session_id = session_id.clone();
                    let reply_id = reply_id.clone();
                    let turn_id = stream_turn_id.clone();
                    tokio::spawn(async move {
                        let emit = state.emit_assistant_message_snapshot(
                            &session_id,
                            &reply_id,
                            &snapshot,
                        );
                        if let Some(turn_id) = turn_id {
                            crate::app_state::DOMAIN_TURN_ID.scope(turn_id, emit).await;
                        } else {
                            emit.await;
                        }
                    });
                }
            }
            let _ = pi_event_tx.send(event);
        });
        let prompt_content = pi_turn_content(Path::new(&project_root), &input.content).await?;
        let event_handler = Arc::clone(&pi_event_handler);
        let assistant = match handle
            .prompt_with_content(prompt_content, move |event| event_handler(event))
            .await
        {
            Ok(assistant) => assistant,
            Err(error) if pi_network_unreachable(&error) => {
                state
                    .emit_provider_activity(
                        &session.id,
                        ProviderActivity {
                            correlation_key: Some("pi:network-retry".to_string()),
                            kind: ActivityKind::Progress,
                            state: EntityState::Running,
                            title: "[pi:retry] network unreachable; retrying current turn"
                                .to_string(),
                            payload: serde_json::json!({
                                "source": "pi",
                                "reason": "network_unreachable",
                                "attempt": 1
                            }),
                        },
                    )
                    .await;
                let event_handler = Arc::clone(&pi_event_handler);
                handle
                    .revert_incomplete_response()
                    .await
                    .context("prepare Pi turn after network unreachable")?;
                handle
                    .continue_turn(move |event| event_handler(event))
                    .await
                    .context("resume pi_agent_rust prompt after network unreachable")?
            }
            Err(error) if pi_rate_limit_error(&error) => {
                let mut last_error = error;
                let mut assistant = None;
                for attempt in 1..=PI_RATE_LIMIT_MAX_RETRIES {
                    let delay = pi_rate_limit_retry_delay(attempt)
                        .expect("rate limit retry delay exists within retry budget");
                    state
                        .emit_provider_activity(
                            &session.id,
                            ProviderActivity {
                                correlation_key: Some("pi:rate-limit-retry".to_string()),
                                kind: ActivityKind::Progress,
                                state: EntityState::Running,
                                title: format!(
                                    "[pi:retry] rate limited; retrying in {}s ({}/{})",
                                    delay.as_secs(),
                                    attempt,
                                    PI_RATE_LIMIT_MAX_RETRIES
                                ),
                                payload: serde_json::json!({
                                    "source": "pi",
                                    "reason": "rate_limit",
                                    "attempt": attempt,
                                    "max_attempts": PI_RATE_LIMIT_MAX_RETRIES,
                                    "delay_ms": delay.as_millis()
                                }),
                            },
                        )
                        .await;
                    sleep(delay).await;
                    handle
                        .revert_incomplete_response()
                        .await
                        .context("prepare Pi turn after rate limit")?;
                    let event_handler = Arc::clone(&pi_event_handler);
                    match handle
                        .continue_turn(move |event| event_handler(event))
                        .await
                    {
                        Ok(value) => {
                            state
                                .emit_provider_activity(
                                    &session.id,
                                    ProviderActivity {
                                        correlation_key: Some("pi:rate-limit-retry".to_string()),
                                        kind: ActivityKind::Progress,
                                        state: EntityState::Completed,
                                        title: format!(
                                            "[pi:retry] rate limit cleared after {} attempt{}",
                                            attempt,
                                            if attempt == 1 { "" } else { "s" }
                                        ),
                                        payload: serde_json::json!({
                                            "source": "pi",
                                            "reason": "rate_limit",
                                            "attempt": attempt,
                                            "recovered": true
                                        }),
                                    },
                                )
                                .await;
                            assistant = Some(value);
                            break;
                        }
                        Err(next_error) if pi_rate_limit_error(&next_error) => {
                            last_error = next_error;
                        }
                        Err(next_error) => {
                            return Err(next_error)
                                .context("resume pi_agent_rust prompt after rate limit");
                        }
                    }
                }
                assistant.ok_or_else(|| {
                    anyhow::Error::new(last_error).context(format!(
                        "resume pi_agent_rust prompt after rate limit ({} retries exhausted)",
                        PI_RATE_LIMIT_MAX_RETRIES
                    ))
                })?
            }
            Err(error) => return Err(error).context("run pi_agent_rust prompt"),
        };
        drop(pi_event_handler);
        activity_task
            .await
            .context("join Pi Agent event processor")?;
        let mut completed_text = String::new();
        for block in assistant.content {
            if let pi_agent_rust::sdk::ContentBlock::Text(content) = block {
                completed_text.push_str(&content.text);
            }
        }
        let final_text = if completed_text.is_empty() {
            text.lock().expect("pi text lock poisoned").clone()
        } else {
            completed_text
        };
        if final_text.is_empty() {
            bail!("Pi Agent completed without a text response");
        }
        // Await the authoritative final snapshot before completing the message.
        // Streaming updates are best-effort and may still be queued on Tokio.
        state
            .emit_assistant_message_snapshot(&session.id, &reply.id, &final_text)
            .await;
        state
            .finish_assistant_message(&session.id, &reply.id)
            .await
            .map_err(anyhow::Error::msg)?;
        Ok(())
    }
}

fn pi_network_unreachable(error: &pi_agent_rust::sdk::Error) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    message.contains("network is unreachable") || message.contains("os error 101")
}

fn resolve_pi_working_directory(project_root: &Path) -> Result<PathBuf> {
    let cwd = project_root
        .canonicalize()
        .with_context(|| format!("resolve Pi project directory {}", project_root.display()))?;
    if !cwd.is_dir() {
        bail!("Pi project path is not a directory: {}", cwd.display());
    }
    Ok(cwd)
}

async fn set_pi_session_title(
    state: &AppState,
    session_id: &str,
    handle: &mut pi_agent_rust::sdk::AgentSessionHandle,
    title: String,
) -> Result<()> {
    handle
        .set_session_name(title.clone())
        .await
        .context("set Pi session name")?;
    state
        .update_session_title(session_id, title)
        .await
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

fn ensure_pi_session_file(
    path: &Path,
    cwd: &Path,
    provider: Option<&str>,
    model: Option<&str>,
) -> Result<()> {
    let Some(parent) = path.parent() else {
        bail!("Pi session path has no parent: {}", path.display());
    };
    std::fs::create_dir_all(parent)
        .with_context(|| format!("create Pi session directory {}", parent.display()))?;
    if path.exists() {
        return Ok(());
    }

    let mut header = pi_agent_rust::session::SessionHeader::new();
    header.cwd = cwd.display().to_string();
    header.provider = provider.map(str::to_string);
    header.model_id = model.map(str::to_string);
    let contents = format!("{}\n", serde_json::to_string(&header)?);
    use std::io::ErrorKind;
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => {
            use std::io::Write;
            file.write_all(contents.as_bytes())
                .with_context(|| format!("initialize Pi session {}", path.display()))?;
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("create Pi session file {}", path.display()));
        }
    }
    Ok(())
}

async fn pi_turn_content(
    cwd: &Path,
    input: &str,
) -> Result<Vec<pi_agent_rust::model::ContentBlock>> {
    use pi_agent_rust::model::{ContentBlock, TextContent};

    let Some((instructions, task)) = resolve_skill_prompt(cwd, AgentKind::Pi, input).await? else {
        return pi_prompt_content(input).await;
    };
    let mut blocks = vec![ContentBlock::Text(TextContent::new(instructions))];
    if !task.is_empty() {
        blocks.extend(pi_prompt_content(task).await?);
    }
    Ok(blocks)
}

/// Convert bridge attachment markdown into the structured content Pi expects.
/// The API currently carries attachments alongside text as `![name](path)`;
/// keeping this conversion at the Pi boundary preserves the existing API
/// contract while ensuring vision-capable providers receive actual image data.
async fn pi_prompt_content(input: &str) -> Result<Vec<pi_agent_rust::model::ContentBlock>> {
    use pi_agent_rust::model::{ContentBlock, TextContent};

    let mut blocks = Vec::new();
    let mut text_start = 0;
    let mut cursor = 0;
    while let Some(relative_start) = input[cursor..].find("![") {
        let start = cursor + relative_start;
        let Some(label_end) = input[start + 2..].find("](") else {
            break;
        };
        let url_start = start + 2 + label_end + 2;
        let Some(end_rel) = input[url_start..].find(')') else {
            break;
        };
        let end = url_start + end_rel;
        let raw_source = input[url_start..end].trim();
        let source = raw_source
            .strip_prefix('<')
            .and_then(|value| value.strip_suffix('>'))
            .unwrap_or(raw_source);
        let image = match pi_image_content(source).await {
            Ok(image) => image,
            Err(_) => {
                cursor = end + 1;
                continue;
            }
        };
        let preceding = input[text_start..start].trim();
        if !preceding.is_empty() {
            blocks.push(ContentBlock::Text(TextContent::new(preceding)));
        }
        blocks.push(ContentBlock::Image(image));
        cursor = end + 1;
        text_start = cursor;
    }
    let trailing = input[text_start..].trim();
    if !trailing.is_empty() {
        blocks.push(ContentBlock::Text(TextContent::new(trailing)));
    }
    if blocks.is_empty() {
        blocks.push(ContentBlock::Text(TextContent::new(input)));
    }
    Ok(blocks)
}

async fn pi_image_content(source: &str) -> Result<pi_agent_rust::model::ImageContent> {
    let (mime_type, data) = if let Some((header, encoded)) = source.split_once(",")
        && let Some(mime_type) = header
            .strip_prefix("data:")
            .and_then(|value| value.strip_suffix(";base64"))
    {
        (
            mime_type.to_string(),
            base64::engine::general_purpose::STANDARD.decode(encoded)?,
        )
    } else {
        let path = std::path::Path::new(source);
        let data = tokio::fs::read(path)
            .await
            .with_context(|| format!("read Pi image attachment {}", path.display()))?;
        (pi_image_mime_type(path), data)
    };
    Ok(pi_agent_rust::model::ImageContent {
        data: base64::engine::general_purpose::STANDARD.encode(data),
        mime_type,
    })
}

fn pi_image_mime_type(path: &Path) -> String {
    match path
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("avif") => "image/avif",
        Some("bmp") => "image/bmp",
        Some("svg") => "image/svg+xml",
        _ => "image/png",
    }
    .to_string()
}

const PI_RATE_LIMIT_MAX_RETRIES: usize = 3;

fn pi_rate_limit_error(error: &pi_agent_rust::sdk::Error) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    message.contains("429")
        || message.contains("rate_limit")
        || message.contains("rate limit")
        || message.contains("requests-per-minute")
        || message.contains("too many requests")
}

fn pi_rate_limit_retry_delay(attempt: usize) -> Option<Duration> {
    match attempt {
        1 => Some(Duration::from_secs(5)),
        2 => Some(Duration::from_secs(15)),
        3 => Some(Duration::from_secs(30)),
        _ => None,
    }
}

#[cfg(test)]
impl StubProvider {
    fn new(kind: AgentKind) -> Self {
        Self { kind }
    }
}

#[async_trait]
#[cfg(test)]
impl AgentProvider for StubProvider {
    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        _system_prompt: Option<String>,
        reply: ChatMessage,
        _provider_config: Option<ResolvedProviderConfig>,
        _reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()> {
        let prefix = match self.kind {
            AgentKind::ClaudeCode => "ClaudeCode",
            AgentKind::OpenCode => "OpenCode",
            AgentKind::Acp => "ACP",
            AgentKind::Pi => "Pi Agent",
            AgentKind::Custom => "CustomAgent",
            AgentKind::Codex => "Codex",
        };

        let chunks = [
            format!("{prefix} 已接收任务。"),
            "当前 provider 架构已就位，这个 agent 还没有接入真实 CLI。".to_string(),
            format!("任务内容：{}", input.content),
        ];
        for chunk in chunks {
            sleep(Duration::from_millis(120)).await;
            state
                .emit_assistant_message_snapshot(&session.id, &reply.id, &chunk)
                .await;
        }

        state
            .finish_assistant_message(&session.id, &reply.id)
            .await
            .map_err(anyhow::Error::msg)?;
        Ok(())
    }

    async fn summarize_reply(
        &self,
        _state: Arc<AppState>,
        _session: SessionSummary,
        content: String,
    ) -> Result<String> {
        let summary = content.chars().take(60).collect::<String>();
        Ok(summary)
    }
}

#[cfg(test)]
#[path = "llm_mock_tests.rs"]
mod llm_mock_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge_settings::{AiApprovalSettings, BridgeSettingsInput};
    use crate::models::{
        AUTO_PROVIDER_ID, AcpProfile, AcpServerConfig, HeaderKeyValue, InputMode, MessageRole,
        SendMessageInput, SessionStatus,
    };
    use crate::session_domain::{CreateTurnCommand, TurnStatus};
    use pi_agent_rust::model::TextContent;
    use std::time::Duration;

    #[test]
    fn pi_rate_limit_retry_policy_is_bounded() {
        assert_eq!(pi_rate_limit_retry_delay(1), Some(Duration::from_secs(5)));
        assert_eq!(pi_rate_limit_retry_delay(2), Some(Duration::from_secs(15)));
        assert_eq!(pi_rate_limit_retry_delay(3), Some(Duration::from_secs(30)));
        assert_eq!(pi_rate_limit_retry_delay(4), None);
    }

    #[test]
    fn pi_rate_limit_error_matches_provider_limit_only() {
        let error = |message: &str| pi_agent_rust::sdk::Error::provider("test", message);
        assert!(pi_rate_limit_error(&error("HTTP 429: rate_limit_exceeded")));
        assert!(pi_rate_limit_error(&error(
            "user requests-per-minute limit exceeded"
        )));
        assert!(pi_rate_limit_error(&error("too many requests")));
        assert!(!pi_rate_limit_error(&error("HTTP 401: invalid api key")));
        assert!(!pi_rate_limit_error(&error("network is unreachable")));
    }

    #[test]
    fn ensure_pi_session_file_initializes_missing_jsonl() {
        let root = std::env::temp_dir().join(format!("omni-pi-session-{}", uuid::Uuid::new_v4()));
        let path = root.join("session.jsonl");
        ensure_pi_session_file(
            &path,
            Path::new("/tmp/project"),
            Some("provider"),
            Some("model"),
        )
        .expect("initialize session file");
        let contents = std::fs::read_to_string(&path).expect("read session file");
        let header: serde_json::Value = serde_json::from_str(contents.trim()).expect("header json");
        assert_eq!(header["type"], "session");
        assert_eq!(header["cwd"], "/tmp/project");
        assert_eq!(header["provider"], "provider");
        assert_eq!(header["modelId"], "model");
        ensure_pi_session_file(&path, Path::new("/tmp/other"), None, None)
            .expect("existing session file is retained");
        assert_eq!(
            std::fs::read_to_string(&path).expect("read retained file"),
            contents
        );
        std::fs::remove_file(&path).expect("remove test session file");
        std::fs::remove_dir(&root).expect("remove test session directory");
    }

    #[test]
    fn pi_working_directory_uses_the_project_root() {
        let root = std::env::temp_dir().join(format!("omni-pi-project-{}", uuid::Uuid::new_v4()));
        let nested = root.join("nested");
        std::fs::create_dir_all(&nested).expect("create project directory");

        let resolved = resolve_pi_working_directory(&nested).expect("resolve project directory");
        assert_eq!(
            resolved,
            nested.canonicalize().expect("canonical project path")
        );

        let file = root.join("not-a-directory");
        std::fs::write(&file, b"test").expect("create project file");
        assert!(resolve_pi_working_directory(&file).is_err());

        std::fs::remove_dir_all(&root).expect("remove project directory");
    }

    #[tokio::test]
    async fn pi_prompt_content_preserves_text_and_decodes_inline_image() {
        let blocks =
            pi_prompt_content("请分析这张图：\n\n![截图](<data:image/png;base64,SGVsbG8=>)")
                .await
                .expect("structured Pi prompt");
        assert!(matches!(
            blocks.first(),
            Some(pi_agent_rust::model::ContentBlock::Text(TextContent { text, .. }))
                if text.contains("请分析这张图")
        ));
        assert!(matches!(
            blocks.get(1),
            Some(pi_agent_rust::model::ContentBlock::Image(image))
                if image.mime_type == "image/png" && image.data == "SGVsbG8="
        ));
    }

    #[tokio::test]
    async fn pi_prompt_content_keeps_plain_text_without_images() {
        let blocks = pi_prompt_content("继续刚才的分析")
            .await
            .expect("text prompt");
        assert_eq!(blocks.len(), 1);
        assert!(matches!(
            &blocks[0],
            pi_agent_rust::model::ContentBlock::Text(TextContent { text, .. })
                if text == "继续刚才的分析"
        ));
    }

    #[test]
    fn provider_registry_has_provider_for_every_agent_kind() {
        let registry = ProviderRegistry::new();

        for kind in AgentKind::ALL {
            assert!(
                registry.get(kind).is_some(),
                "missing provider for {kind:?}"
            );
        }
    }

    #[test]
    fn pi_tool_events_map_to_correlated_activities() {
        let started = pi_activity_from_event(pi_agent_rust::sdk::AgentEvent::ToolExecutionStart {
            tool_call_id: "call-1".to_string(),
            tool_name: "bash".to_string(),
            args: serde_json::json!({ "command": "cargo check" }),
        })
        .expect("tool start activity");
        assert_eq!(started.kind, ActivityKind::ToolCall);
        assert_eq!(started.state, EntityState::Running);
        assert_eq!(started.correlation_key.as_deref(), Some("pi:tool:call-1"));

        let finished = pi_activity_from_event(pi_agent_rust::sdk::AgentEvent::ToolExecutionEnd {
            tool_call_id: "call-1".to_string(),
            tool_name: "bash".to_string(),
            result: pi_agent_rust::sdk::ToolOutput {
                content: Vec::new(),
                details: Some(serde_json::json!({ "exit_code": 0 })),
                is_error: false,
            },
            is_error: false,
        })
        .expect("tool end activity");
        assert_eq!(finished.kind, ActivityKind::ToolResult);
        assert_eq!(finished.state, EntityState::Completed);
        assert_eq!(finished.correlation_key, started.correlation_key);
    }

    #[test]
    fn pi_failed_tool_event_maps_to_failed_activity() {
        let activity = pi_activity_from_event(pi_agent_rust::sdk::AgentEvent::ToolExecutionEnd {
            tool_call_id: "call-failed".to_string(),
            tool_name: "read".to_string(),
            result: pi_agent_rust::sdk::ToolOutput {
                content: Vec::new(),
                details: None,
                is_error: true,
            },
            is_error: true,
        })
        .expect("failed tool activity");
        assert_eq!(activity.state, EntityState::Failed);
        assert_eq!(activity.kind, ActivityKind::ToolResult);
    }

    #[tokio::test]
    async fn pi_extension_tools_commands_events_and_ui_complete_end_to_end() {
        let state = Arc::new(test_state("pi-extension-e2e").await);
        let root = std::env::temp_dir().join(format!(
            "omni-code-pi-extension-e2e-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&root).expect("extension directory should be created");
        let extension_path = root.join("bridge-probe.js");
        std::fs::write(
            &extension_path,
            r#"
export default function init(pi) {
  let eventSeen = false;
  pi.registerTool({
    name: "bridge_probe_tool",
    description: "Bridge probe tool",
    parameters: { type: "object", properties: {} },
    execute: async () => ({ content: [{ type: "text", text: "tool-ok" }] }),
  });
  pi.on("agent_start", async () => { eventSeen = true; });
  pi.registerCommand("bridge-probe", {
    description: "Exercise the Bridge UI protocol",
    handler: async () => {
      const allowed = await pi.ui("confirm", {
        title: "Bridge probe",
        message: "Allow the test command?"
      });
      return JSON.stringify({ eventSeen, allowed });
    },
  });
}
"#,
        )
        .expect("extension source should be written");

        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "Pi Extension E2E".to_string(),
                root_path: root.to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Pi Extension E2E".to_string()),
                agent: AgentKind::Pi,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("Pi session should be created");

        let mut handle =
            pi_agent_rust::sdk::create_agent_session(pi_agent_rust::sdk::SessionOptions {
                working_directory: Some(root),
                no_session: true,
                extension_paths: vec![extension_path],
                extension_ui_handler: Some(Arc::new(BridgePiExtensionUiHandler {
                    state: Arc::clone(&state),
                    session_id: session.id.clone(),
                })),
                ..Default::default()
            })
            .await
            .expect("Pi extension session should load");
        set_pi_session_title(
            &state,
            &session.id,
            &mut handle,
            "Renamed Pi Session".to_string(),
        )
        .await
        .expect("Pi session title should synchronize");
        assert_eq!(
            state
                .get_session(&session.id)
                .await
                .expect("renamed Bridge session should exist")
                .session
                .title,
            "Renamed Pi Session"
        );
        let region = handle
            .session_mut()
            .extensions
            .as_ref()
            .expect("extension region should be present");
        let manager = region.manager().clone();
        assert!(manager.list_commands().iter().any(|command| {
            command.get("name").and_then(Value::as_str) == Some("bridge-probe")
        }));
        manager
            .dispatch_event(
                pi_agent_rust::extensions::ExtensionEventName::AgentStart,
                Some(serde_json::json!({})),
            )
            .await
            .expect("extension event should be dispatched");

        let response_state = Arc::clone(&state);
        let response_session_id = session.id.clone();
        let responder = tokio::spawn(async move {
            for _ in 0..200 {
                if let Some(request) = response_state
                    .pending_pi_extension_ui(&response_session_id)
                    .await
                    .into_iter()
                    .next()
                {
                    assert_eq!(request.method, "confirm");
                    response_state
                        .resolve_pi_extension_ui(
                            &response_session_id,
                            &request.request_id,
                            crate::models::PiExtensionUiResponseInput {
                                value: Some(Value::Bool(true)),
                                cancelled: false,
                            },
                        )
                        .await
                        .expect("UI response should resolve");
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("Pi UI request was not published");
        });
        let result = manager
            .execute_command("bridge-probe", "", 30_000)
            .await
            .expect("extension command should complete");
        responder.await.expect("UI responder should complete");
        assert!(result.to_string().contains(r#"\"eventSeen\":true"#));
        assert!(result.to_string().contains(r#"\"allowed\":true"#));
    }

    #[tokio::test]
    #[ignore = "requires a locally bundled pi-mcp-adapter fixture"]
    async fn bundled_pi_mcp_adapter_loads_in_sdk() {
        let path = std::env::var("PI_MCP_BUNDLE_PATH").expect("PI_MCP_BUNDLE_PATH is required");
        let handle = pi_agent_rust::sdk::create_agent_session(pi_agent_rust::sdk::SessionOptions {
            working_directory: Some(std::env::temp_dir()),
            no_session: true,
            extension_paths: vec![PathBuf::from(path)],
            ..Default::default()
        })
        .await
        .expect("bundled MCP adapter should load");
        let commands = pi_extension_commands_from_handle(&handle);
        assert!(commands.iter().any(|command| command.name == "/mcp"));
        assert!(commands.iter().any(|command| command.name == "/mcp-auth"));
    }

    #[test]
    fn codex_streaming_state_parses_content_status_and_completion() {
        let mut state = CodexAppServerStreamingState::default();

        match state.ingest_value(&serde_json::json!({
            "method": "item/agentMessage/delta",
            "params": {
                "itemId": "msg-1",
                "delta": "hello"
            }
        })) {
            CodexAppServerEvent::Content(text) => assert_eq!(text, "hello"),
            _ => panic!("expected content delta"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "item/completed",
            "params": {
                "item": {
                    "id": "msg-1",
                    "type": "agentMessage",
                    "text": "hello world"
                }
            }
        })) {
            CodexAppServerEvent::Content(text) => assert_eq!(text, "hello world"),
            _ => panic!("expected completed content"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "turn/completed",
            "params": {
                "turn": {
                    "status": "completed"
                }
            }
        })) {
            CodexAppServerEvent::TurnCompleted => {}
            _ => panic!("expected turn completion"),
        }

        assert_eq!(state.finish_text().as_deref(), Some("hello world"));
    }

    #[test]
    fn execution_health_counts_actual_output_and_ignores_watchdog_traffic() {
        use crate::execution_health::ExecutionPhase;
        for (method, expected) in [
            (
                "item/commandExecution/outputDelta",
                Some(ExecutionPhase::RunningCommand),
            ),
            ("process/outputDelta", Some(ExecutionPhase::Background)),
            ("item/reasoning/textDelta", Some(ExecutionPhase::Thinking)),
            ("thread/status/changed", None),
        ] {
            assert_eq!(
                codex_execution_progress(
                    &serde_json::json!({ "method": method, "params": { "delta": "new output" } })
                ),
                expected
            );
        }
        assert_eq!(
            codex_execution_progress(
                &serde_json::json!({ "method": "item/commandExecution/outputDelta", "params": { "delta": "" } })
            ),
            None
        );
    }

    #[test]
    fn codex_streaming_state_preserves_provider_retry_notifications() {
        let mut state = CodexAppServerStreamingState::default();
        let event = state.ingest_value(&serde_json::json!({
            "method": "error",
            "params": {
                "willRetry": true,
                "error": {
                    "message": "Reconnecting... 1/5",
                    "additionalDetails": "stream disconnected before completion: Upstream request failed"
                }
            }
        }));
        match event {
            CodexAppServerEvent::Status(status) => assert_eq!(
                status,
                "[codex:retry] Reconnecting... 1/5: stream disconnected before completion: Upstream request failed"
            ),
            _ => panic!("a provider retry must keep the turn alive"),
        }
    }

    #[test]
    fn codex_reasoning_tokens_update_one_activity_per_item() {
        fn apply(state: &mut CodexAppServerStreamingState, value: Value) -> bool {
            match state.ingest_value(&value) {
                CodexAppServerEvent::Status(status) => {
                    state.latest_status = Some(status);
                    true
                }
                CodexAppServerEvent::None => false,
                _ => panic!("reasoning progress must only report status"),
            }
        }
        let delta = |item: &str, text: &str| {
            serde_json::json!({
                "method": "item/reasoning/textDelta",
                "params": { "itemId": item, "delta": text },
            })
        };
        let mut state = CodexAppServerStreamingState::default();
        apply(
            &mut state,
            serde_json::json!({
                "method": "item/started",
                "params": { "item": { "type": "reasoning", "id": "r1" } },
            }),
        );
        assert_eq!(state.current_status(), Some("[reasoning] thinking"));
        let started = state.current_activity().unwrap();
        assert_eq!(started.kind, ActivityKind::Reasoning);
        assert_eq!(started.correlation_key.as_deref(), Some("codex:item:r1"));

        // Tokens, blank deltas and summary boundaries of the same item must not
        // create activities or republish the turn.
        for token in ["Transformer", "Hand", "lers", " ", ""] {
            assert!(!apply(&mut state, delta("r1", token)));
        }
        assert!(!apply(
            &mut state,
            serde_json::json!({
                "method": "item/reasoning/summaryPartAdded",
                "params": { "itemId": "r1" },
            })
        ));
        assert_eq!(state.current_status(), Some("[reasoning] thinking"));

        // A command between reasoning items keeps the timeline interleaved.
        state.latest_status = Some("[command:running] cargo test".to_string());
        assert!(apply(&mut state, delta("r2", "next")));
        assert_eq!(state.current_status(), Some("[reasoning] thinking"));
        assert_eq!(
            state.current_activity().unwrap().correlation_key.as_deref(),
            Some("codex:item:r2")
        );
        assert!(!apply(&mut state, delta("r2", "more")));
        apply(
            &mut state,
            serde_json::json!({
                "method": "item/completed",
                "params": { "item": { "type": "reasoning", "id": "r2" } },
            }),
        );
        assert_eq!(state.current_status(), Some("[reasoning] complete"));
        assert_eq!(
            state.current_activity().unwrap().correlation_key.as_deref(),
            Some("codex:item:r2")
        );
    }

    #[test]
    fn codex_streaming_state_keeps_non_retrying_errors_terminal() {
        for will_retry in [Some(false), None] {
            let mut state = CodexAppServerStreamingState::default();
            let mut notification = serde_json::json!({
                "method": "error",
                "params": {
                    "error": {
                        "message": "Reconnecting... 1/5",
                        "additionalDetails": "upstream unavailable"
                    }
                }
            });
            if let Some(will_retry) = will_retry {
                notification["params"]["willRetry"] = will_retry.into();
            }
            match state.ingest_value(&notification) {
                CodexAppServerEvent::TurnFailed(message) => {
                    assert_eq!(message, "Reconnecting... 1/5: upstream unavailable");
                }
                _ => panic!("errors without a provider retry must remain terminal"),
            }
        }
    }

    #[test]
    fn codex_skill_response_and_explicit_input_use_app_server_metadata() {
        let skills = parse_codex_skills_response(&serde_json::json!({
            "data": [{
                "cwd": "/repo",
                "skills": [
                    {"name": "review", "description": "Review changes", "path": "/repo/.agents/skills/review/SKILL.md", "enabled": true},
                    {"name": "disabled", "description": "Disabled", "path": "/tmp/disabled/SKILL.md", "enabled": false}
                ],
                "errors": []
            }]
        }));
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "review");

        assert_eq!(
            codex_user_input("$review focus on tests", &skills),
            vec![
                serde_json::json!({"type": "skill", "name": "review", "path": "/repo/.agents/skills/review/SKILL.md"}),
                serde_json::json!({"type": "text", "text": "focus on tests", "text_elements": []}),
            ]
        );
        assert_eq!(
            codex_user_input("$missing keep literal", &skills),
            vec![
                serde_json::json!({"type": "text", "text": "$missing keep literal", "text_elements": []})
            ]
        );
    }

    #[test]
    fn codex_user_input_attaches_images_and_preserves_skill() {
        let dir = std::env::temp_dir().join(format!("vision-input-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("actual image.png");
        std::fs::write(&path, b"fixture").unwrap();
        let prompt = format!("Inspect ![screen](<{}>) then decide", path.display());
        let input = codex_user_input(&prompt, &[]);
        assert_eq!(input[0]["text"], "Inspect ");
        assert_eq!(input[1]["type"], "localImage");
        assert_eq!(input[1]["path"], path.to_str().unwrap());
        assert_eq!(input[2]["text"], " then decide");
        let skills = parse_codex_skills_response(
            &serde_json::json!({"data":[{"skills":[{"name":"review","path":"/tmp/SKILL.md","description":"review"}]}]}),
        );
        let input = codex_user_input(&format!("$review {prompt}"), &skills);
        assert_eq!(input[0]["type"], "skill");
        assert!(input.iter().any(|v| v["type"] == "localImage"));
        assert_eq!(
            codex_user_input("![missing](/missing.png)", &[])[0]["type"],
            "text"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn codex_thread_list_prefers_name_and_groups_projects() {
        let mut archive = SessionArchiveSummary {
            fingerprint: 0,
            projects: HashMap::new(),
            sessions: HashMap::new(),
            native_titles: HashMap::new(),
            session_files: HashMap::new(),
        };
        merge_codex_thread_list_page(
            &mut archive,
            &serde_json::json!({
                "data": [
                    {
                        "id": "thread-named",
                        "cwd": "/tmp/example-app",
                        "name": "Generated title",
                        "preview": "Original user prompt",
                        "updatedAt": 1767036065,
                        "status": {"type": "active"},
                        "path": "/tmp/thread-named.jsonl"
                    },
                    {
                        "id": "thread-preview",
                        "cwd": "/tmp/example-app",
                        "name": null,
                        "preview": "Fallback preview",
                        "updatedAt": 1767036064,
                        "status": {"type": "notLoaded"}
                    },
                    {
                        "id": "thread-child",
                        "cwd": "/tmp/example-app",
                        "preview": "Original user prompt",
                        "source": {"subAgent": "review"},
                        "path": "/tmp/thread-child.jsonl"
                    }
                ],
                "nextCursor": null
            }),
        )
        .expect("thread list page should parse");

        assert_eq!(archive.sessions["thread-named"].title, "Generated title");
        assert_eq!(archive.sessions["thread-preview"].title, "Fallback preview");
        assert!(matches!(
            archive.sessions["thread-named"].status,
            SessionStatus::Running
        ));
        assert_eq!(archive.projects.len(), 1);
        assert_eq!(archive.projects.values().next().unwrap().session_count, 2);
        assert!(!archive.sessions.contains_key("thread-child"));
        assert!(archive.session_files.contains_key("thread-child"));
        assert_eq!(
            archive.session_files["thread-named"],
            PathBuf::from("/tmp/thread-named.jsonl")
        );
    }

    #[tokio::test]
    async fn non_codex_skill_prompt_uses_the_selected_agent_and_preserves_task_content() {
        let root = std::env::temp_dir().join(format!("omni-skill-prompt-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join(".git")).unwrap();
        for (directory, instructions) in [
            (".agents/skills", "Shared instructions"),
            (".claude/skills", "Claude instructions"),
            (".opencode/skills", "OpenCode instructions"),
            (".pi/skills", "Pi instructions"),
        ] {
            let skill_dir = root.join(directory).join("bridge-fixture-review");
            std::fs::create_dir_all(&skill_dir).unwrap();
            std::fs::write(
                skill_dir.join("SKILL.md"),
                format!("---\nname: bridge-fixture-review\ndescription: Review changes\n---\n{instructions}"),
            ).unwrap();
        }
        let nested_skill_dir = root.join("apps/client/.agents/skills/nested-review");
        std::fs::create_dir_all(&nested_skill_dir).unwrap();
        std::fs::write(
            nested_skill_dir.join("SKILL.md"),
            "---\nname: nested-review\ndescription: Review the client\n---\nNested instructions",
        )
        .unwrap();
        for (agent, instructions) in [
            (AgentKind::ClaudeCode, "Claude instructions"),
            (AgentKind::OpenCode, "OpenCode instructions"),
            (AgentKind::Pi, "Pi instructions"),
            (AgentKind::Acp, "Shared instructions"),
        ] {
            let skills = list_agent_skills(&root, agent, None, None).await.unwrap();
            assert_eq!(
                skills
                    .iter()
                    .filter(|skill| skill.name == "bridge-fixture-review")
                    .count(),
                1
            );
            let prompt = prompt_with_skill(&root, agent, "$bridge-fixture-review\nReview the diff")
                .await
                .unwrap();
            assert!(prompt.contains(instructions));
            assert!(prompt.ends_with("\n\nReview the diff"));
            assert_eq!(
                prompt_with_skill(&root, agent, "$25 total").await.unwrap(),
                "$25 total"
            );
            assert!(skills.iter().any(|skill| skill.name == "nested-review"));
            let nested_prompt =
                prompt_with_skill(&root, agent, "$nested-review inspect the client")
                    .await
                    .unwrap();
            assert!(nested_prompt.contains("Nested instructions"));
        }
        use pi_agent_rust::model::ContentBlock;
        let pi_content = pi_turn_content(
            &root,
            "$bridge-fixture-review inspect this ![image](data:image/png;base64,YQ==)",
        )
        .await
        .unwrap();
        assert!(
            matches!(&pi_content[..], [ContentBlock::Text(skill), ContentBlock::Text(task), ContentBlock::Image(_)] if skill.text.contains("Pi instructions") && task.text == "inspect this")
        );
        let skill_only = pi_turn_content(&root, "$bridge-fixture-review")
            .await
            .unwrap();
        assert_eq!(skill_only.len(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn codex_skill_disk_fallback_discovers_repository_frontmatter() {
        let root = std::env::temp_dir().join(format!(
            "omni-code-skill-discovery-{}",
            uuid::Uuid::new_v4()
        ));
        let skill_dir = root.join(".agents/skills/repo-review");
        std::fs::create_dir_all(&skill_dir).expect("create skill fixture");
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: \"repo-review\"\ndescription: Review this repository\n---\n",
        )
        .expect("write skill fixture");
        let nested_skill_dir = root.join("apps/client/.agents/skills/client-review");
        std::fs::create_dir_all(&nested_skill_dir).expect("create nested skill fixture");
        std::fs::write(
            nested_skill_dir.join("SKILL.md"),
            "---\nname: client-review\ndescription: Review the client\n---\n",
        )
        .expect("write nested skill fixture");

        let skills = discover_codex_skills_from_disk(&root);
        let skill = skills
            .iter()
            .find(|skill| skill.name == "repo-review")
            .expect("repository skill should be discovered");
        assert_eq!(skill.description, "Review this repository");
        assert!(skill.path.ends_with("repo-review/SKILL.md"));
        assert!(skills.iter().any(|skill| skill.name == "client-review"));
        let merged = merge_codex_disk_skills(
            vec![AgentSkill {
                name: "native-skill".into(),
                description: "Native".into(),
                path: "/runtime/native/SKILL.md".into(),
            }],
            &root,
            None,
            &HashSet::new(),
            false,
        );
        assert!(merged.iter().any(|skill| skill.name == "native-skill"));
        assert!(merged.iter().any(|skill| skill.name == "client-review"));
        assert!(!merged.iter().any(|skill| skill.name == "repo-review"));
        std::fs::remove_dir_all(root).expect("remove skill fixture");
    }

    #[test]
    fn codex_streaming_state_exposes_reasoning_and_unknown_event_context() {
        let mut state = CodexAppServerStreamingState::default();

        assert!(matches!(
            state.ingest_value(&serde_json::json!({
                "method": "item/started",
                "params": {"item": {
                    "type": "reasoning",
                    "summary": [{"text": "Inspect the streaming protocol"}]
                }}
            })),
            CodexAppServerEvent::None
        ));
        assert_eq!(
            state.current_status(),
            Some("[reasoning:thinking] Inspect the streaming protocol")
        );

        match state.ingest_value(&serde_json::json!({
            "method": "provider/customEvent",
            "params": {"summary": "refreshing the local index", "status": "running"}
        })) {
            CodexAppServerEvent::Status(status) => assert_eq!(
                status,
                "[debug:codex:method] unhandled method=provider/customEvent (summary=refreshing the local index, status=running)"
            ),
            _ => panic!("expected diagnostic status"),
        }
    }

    #[test]
    fn codex_turn_diff_status_describes_unified_diff_changes() {
        let status = render_codex_turn_diff(&serde_json::json!({
            "diff": "diff --git a/src/adapter.rs b/src/adapter.rs\n--- a/src/adapter.rs\n+++ b/src/adapter.rs\n@@ -1 +1 @@\n-old\n+new\n+added"
        }));
        assert_eq!(status.as_deref(), Some("[diff] src/adapter.rs | +2 -1"));
        assert_eq!(
            render_codex_turn_diff(&serde_json::json!({})).as_deref(),
            Some("[diff] updated")
        );

        let mut state = CodexAppServerStreamingState::default();
        match state.ingest_value(&serde_json::json!({
            "method": "item/fileChange/patchUpdated",
            "params": {
                "threadId": "thread-1",
                "turnId": "turn-1",
                "itemId": "file-change-1",
                "changes": [{
                    "path": "src/main.rs",
                    "kind": "update",
                    "diff": "@@ -1 +1 @@\n-old\n+new"
                }]
            }
        })) {
            CodexAppServerEvent::Diff(diff) => {
                assert_eq!(diff.files, ["src/main.rs"]);
                assert_eq!(diff.added, Some(1));
                assert_eq!(diff.removed, Some(1));
            }
            _ => panic!("fileChange patch updates must produce a diff event"),
        }
    }

    #[test]
    fn codex_thread_status_handles_nested_status_payloads() {
        assert_eq!(
            render_codex_status_notification(
                "thread/status/changed",
                &serde_json::json!({"status": {"type": "running"}}),
            )
            .as_deref(),
            Some("[thread] running")
        );
        assert_eq!(
            render_codex_status_notification(
                "thread/status/changed",
                &serde_json::json!({"status": "idle"}),
            )
            .as_deref(),
            None
        );
    }

    #[test]
    fn codex_streaming_state_ignores_replayed_delta_after_completion() {
        let mut state = CodexAppServerStreamingState::default();
        let delta = serde_json::json!({
            "method": "item/agentMessage/delta",
            "params": {"itemId": "msg-1", "delta": "final answer"}
        });
        let complete = serde_json::json!({
            "method": "item/completed",
            "params": {"item": {"id": "msg-1", "type": "agentMessage", "text": "final answer"}}
        });

        assert!(matches!(
            state.ingest_value(&delta),
            CodexAppServerEvent::Content(_)
        ));
        assert!(matches!(
            state.ingest_value(&complete),
            CodexAppServerEvent::Content(_)
        ));
        assert!(matches!(
            state.ingest_value(&delta),
            CodexAppServerEvent::None
        ));
        assert!(matches!(
            state.ingest_value(&complete),
            CodexAppServerEvent::None
        ));
        assert_eq!(state.finish_text().as_deref(), Some("final answer"));
    }

    #[test]
    fn codex_final_answer_replaces_completed_commentary_items() {
        let mut state = CodexAppServerStreamingState::default();
        for (id, phase, text) in [
            ("commentary-1", "commentary", "I will inspect it."),
            ("commentary-2", "commentary", "I found the relevant file."),
            ("final-1", "final_answer", "Inspection is complete."),
        ] {
            let event = state.ingest_value(&serde_json::json!({
                "method": "item/completed",
                "params": {"item": {
                    "id": id, "type": "agentMessage", "phase": phase, "text": text
                }}
            }));
            if phase == "commentary" {
                assert!(matches!(
                    event,
                    CodexAppServerEvent::Commentary { item_id, text: content }
                        if item_id == id && content == text
                ));
                assert!(state.finish_text().is_none());
            } else {
                assert!(matches!(event, CodexAppServerEvent::Content(_)));
            }
        }

        assert_eq!(
            state.finish_text().as_deref(),
            Some("Inspection is complete.")
        );
    }

    #[test]
    fn codex_streaming_state_ignores_immediately_repeated_delta() {
        let mut state = CodexAppServerStreamingState::default();
        let delta = serde_json::json!({
            "method": "item/agentMessage/delta",
            "params": {"itemId": "msg-1", "delta": "hello"}
        });

        assert!(matches!(
            state.ingest_value(&delta),
            CodexAppServerEvent::Content(_)
        ));
        assert!(matches!(
            state.ingest_value(&delta),
            CodexAppServerEvent::None
        ));
        assert_eq!(state.finish_text().as_deref(), Some("hello"));
    }

    #[test]
    fn codex_streaming_state_keeps_partial_text_when_turn_completes_early() {
        let mut state = CodexAppServerStreamingState::default();

        match state.ingest_value(&serde_json::json!({
            "method": "item/agentMessage/delta",
            "params": {
                "itemId": "msg-1",
                "delta": "partial answer"
            }
        })) {
            CodexAppServerEvent::Content(text) => assert_eq!(text, "partial answer"),
            _ => panic!("expected content delta"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "turn/completed",
            "params": {
                "turn": {
                    "status": "completed"
                }
            }
        })) {
            CodexAppServerEvent::TurnCompleted => {}
            _ => panic!("expected turn completion"),
        }

        assert_eq!(state.finish_text().as_deref(), Some("partial answer"));
    }

    #[test]
    fn codex_streaming_state_tracks_goal_until_terminal_status() {
        let mut state = CodexAppServerStreamingState::default();

        let active = state.ingest_value(&serde_json::json!({
            "method": "thread/goal/updated",
            "params": {
                "threadId": "thread-1",
                "goal": {
                    "objective": "finish the task",
                    "status": "active"
                }
            }
        }));
        assert!(matches!(active, CodexAppServerEvent::Status(_)));
        assert!(!state.goal_is_terminal());

        let complete = state.ingest_value(&serde_json::json!({
            "method": "thread/goal/updated",
            "params": {
                "threadId": "thread-1",
                "goal": {
                    "objective": "finish the task",
                    "status": "complete"
                }
            }
        }));
        assert!(matches!(complete, CodexAppServerEvent::Status(_)));
        assert!(state.goal_is_terminal());
    }

    #[test]
    fn codex_streaming_state_renders_multiple_partial_blocks_in_order() {
        let mut state = CodexAppServerStreamingState::default();

        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/agentMessage/delta",
            "params": {
                "itemId": "msg-1",
                "delta": "first"
            }
        }));
        let rendered = state.ingest_value(&serde_json::json!({
            "method": "item/agentMessage/delta",
            "params": {
                "itemId": "msg-2",
                "delta": "second"
            }
        }));

        match rendered {
            CodexAppServerEvent::Content(text) => assert_eq!(text, "first\n\n---\n\nsecond"),
            _ => panic!("expected combined partial content"),
        }
    }

    #[test]
    fn codex_streaming_state_maps_approval_requests() {
        let mut state = CodexAppServerStreamingState::default();

        match state.ingest_value(&serde_json::json!({
            "id": 7,
            "method": "item/commandExecution/requestApproval",
            "params": {
                "command": "cargo test",
                "cwd": "/project/snapshot",
                "reason": "run tests",
                "availableDecisions": ["accept", "acceptForSession", "cancel"]
            }
        })) {
            CodexAppServerEvent::ApprovalRequested(pending) => {
                assert_eq!(pending.request.request_id, "7");
                assert_eq!(pending.request.cwd.as_deref(), Some("/project/snapshot"));
                assert_eq!(pending.request.command.as_deref(), Some("cargo test"));
                assert_eq!(pending.request.reason.as_deref(), Some("run tests"));
                assert!(pending.request.allow_accept_for_session);
                assert!(pending.request.allow_cancel);
                assert!(pending.request.resolvable);
            }
            _ => panic!("expected approval request"),
        }
    }

    #[test]
    fn codex_streaming_state_maps_file_change_approval_requests() {
        let mut state = CodexAppServerStreamingState::default();

        match state.ingest_value(&serde_json::json!({
            "id": 8,
            "method": "item/fileChange/requestApproval",
            "params": {
                "reason": "Would you like to make the following edits?",
                "availableDecisions": ["accept", "acceptForSession", "cancel"],
                "fileChanges": [
                    { "path": "src/adapter.rs" },
                    { "path": "src/models.rs" }
                ]
            }
        })) {
            CodexAppServerEvent::ApprovalRequested(pending) => {
                assert_eq!(pending.request.request_id, "8");
                assert!(matches!(pending.request.kind, ApprovalKind::FileChange));
                assert_eq!(
                    pending.request.command.as_deref(),
                    Some("edit files: src/adapter.rs, src/models.rs")
                );
                assert_eq!(
                    pending.request.reason.as_deref(),
                    Some("Would you like to make the following edits?")
                );
                assert!(pending.request.allow_accept_for_session);
                assert!(pending.request.allow_cancel);
                assert!(pending.request.resolvable);
            }
            _ => panic!("expected file change approval request"),
        }
    }

    #[test]
    fn codex_streaming_state_maps_legacy_apply_patch_approval_requests() {
        let mut state = CodexAppServerStreamingState::default();

        match state.ingest_value(&serde_json::json!({
            "id": "patch-1",
            "method": "applyPatchApproval",
            "params": {
                "files": ["src/adapter.rs"]
            }
        })) {
            CodexAppServerEvent::ApprovalRequested(pending) => {
                assert_eq!(pending.request.request_id, "patch-1");
                assert!(matches!(pending.request.kind, ApprovalKind::ApplyPatch));
                assert_eq!(
                    pending.request.command.as_deref(),
                    Some("edit files: src/adapter.rs")
                );
                assert!(pending.request.allow_accept_for_session);
                assert!(pending.request.allow_cancel);
                assert!(pending.request.resolvable);
            }
            _ => panic!("expected apply patch approval request"),
        }
    }

    #[test]
    fn codex_streaming_state_maps_tool_process_status_events() {
        let mut state = CodexAppServerStreamingState::default();

        match state.ingest_value(&serde_json::json!({
            "method": "thread/name/updated",
            "params": {
                "threadId": "thread-1",
                "threadName": "Investigate provider switching"
            }
        })) {
            CodexAppServerEvent::Status(status) => {
                assert_eq!(status, "[thread] renamed: Investigate provider switching")
            }
            _ => panic!("expected thread rename status"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "item/commandExecution/outputDelta",
            "params": {
                "threadId": "thread-1",
                "turnId": "turn-1",
                "itemId": "cmd-1",
                "delta": "running tests"
            }
        })) {
            CodexAppServerEvent::Status(status) => {
                assert_eq!(status, "[command:output] running tests")
            }
            _ => panic!("expected command output status"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "command/exec/outputDelta",
            "params": {
                "processId": "proc-1",
                "stream": "stdout",
                "deltaBase64": "b2sK",
                "capReached": false
            }
        })) {
            CodexAppServerEvent::Status(status) => assert_eq!(status, "[exec]:stdout ok"),
            _ => panic!("expected exec output status"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "process/outputDelta",
            "params": {
                "processHandle": "proc-1",
                "stream": "stdout",
                "deltaBase64": "b2sK"
            }
        })) {
            CodexAppServerEvent::Status(status) => assert_eq!(status, "[process]:stdout ok"),
            _ => panic!("expected process output status"),
        }
        assert!(state.has_background_processes());

        match state.ingest_value(&serde_json::json!({
            "method": "process/exited",
            "params": {
                "processHandle": "proc-1",
                "exitCode": 0,
                "stdout": "done",
                "stderr": "",
                "stdoutCapReached": false,
                "stderrCapReached": false
            }
        })) {
            CodexAppServerEvent::Status(status) => {
                assert_eq!(status, "[process] exit 0 | stdout: done")
            }
            _ => panic!("expected process exit status"),
        }
        assert!(!state.has_background_processes());

        match state.ingest_value(&serde_json::json!({
            "method": "warning",
            "params": {
                "threadId": "thread-1",
                "message": "network unavailable"
            }
        })) {
            CodexAppServerEvent::Status(status) => {
                assert_eq!(status, "[warning] network unavailable")
            }
            _ => panic!("expected warning status"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "fs/changed",
            "params": {
                "watchId": "watch-1",
                "changedPaths": ["/tmp/a.txt", "/tmp/b.txt"]
            }
        })) {
            CodexAppServerEvent::Status(status) => {
                assert_eq!(status, "[fs] changed /tmp/a.txt, /tmp/b.txt")
            }
            _ => panic!("expected fs status"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "thread/realtime/transcript/done",
            "params": {
                "threadId": "thread-1",
                "role": "user",
                "text": "hello realtime"
            }
        })) {
            CodexAppServerEvent::Status(status) => {
                assert_eq!(status, "[realtime:user:done] hello realtime")
            }
            _ => panic!("expected realtime transcript status"),
        }

        match state.ingest_value(&serde_json::json!({
            "method": "account/login/completed",
            "params": {
                "loginId": "login-1",
                "success": false,
                "error": "denied"
            }
        })) {
            CodexAppServerEvent::Status(status) => {
                assert_eq!(status, "[account] login failed: denied")
            }
            _ => panic!("expected account login status"),
        }
    }

    #[test]
    fn codex_streaming_state_tracks_stalled_commands() {
        let mut state = CodexAppServerStreamingState::default();

        match state.ingest_value(&serde_json::json!({
            "method": "item/started",
            "params": {
                "item": {
                    "id": "cmd-1",
                    "type": "commandExecution",
                    "command": "flutter test",
                    "processId": "pty-42",
                    "status": "inProgress"
                }
            }
        })) {
            CodexAppServerEvent::None => {}
            _ => panic!("expected command start to produce no content event"),
        }
        assert_eq!(
            state
                .running_command
                .as_ref()
                .map(|item| (item.command.as_str(), item.process_id.as_deref())),
            Some(("flutter test", Some("pty-42")))
        );

        for _ in 1..CODEX_COMMAND_SOFT_RECOVERY_IDLE_TICKS {
            assert!(state.mark_idle_waiting(false).is_none());
            assert_eq!(
                state.current_status(),
                Some("[status] command still running")
            );
        }

        match state.mark_idle_waiting(false) {
            Some(CommandWatchdogAction::SoftRecovery { command }) => {
                assert_eq!(command, "flutter test");
            }
            _ => panic!("expected soft recovery"),
        }
        assert_eq!(
            state.current_status(),
            Some("[command:stalled] flutter test (no output yet; waiting once more)")
        );

        for _ in (CODEX_COMMAND_SOFT_RECOVERY_IDLE_TICKS + 1)..CODEX_COMMAND_STALLED_IDLE_TICKS {
            assert!(state.mark_idle_waiting(false).is_none());
        }

        match state.mark_idle_waiting(false) {
            Some(CommandWatchdogAction::Probe { item_id, command }) => {
                assert_eq!(item_id, "cmd-1");
                assert_eq!(command, "flutter test");
            }
            _ => panic!("expected command status probe"),
        }
        assert_eq!(
            state.current_status(),
            Some("[command:stalled] flutter test (no completion event yet; continuing to wait)")
        );
        assert_eq!(
            state
                .running_command
                .as_ref()
                .map(|command| (command.idle_ticks, command.recovery_requested)),
            Some((0, false))
        );
        assert!(state.mark_idle_waiting(false).is_none());
    }

    #[test]
    fn codex_streaming_state_clears_completed_commands() {
        let mut state = CodexAppServerStreamingState::default();

        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/started",
            "params": {
                "item": {
                    "id": "cmd-1",
                    "type": "commandExecution",
                    "command": "cargo test",
                    "status": "inProgress"
                }
            }
        }));
        assert!(state.running_command.is_some());

        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/completed",
            "params": {
                "item": {
                    "id": "cmd-1",
                    "type": "commandExecution",
                    "command": "cargo test",
                    "status": "completed",
                    "exitCode": 0
                }
            }
        }));
        assert!(state.running_command.is_none());
    }

    #[test]
    fn codex_command_watchdog_keeps_waiting_across_repeated_observation_windows() {
        let mut state = CodexAppServerStreamingState::default();
        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/started",
            "params": {
                "item": {
                    "id": "cmd-1",
                    "type": "commandExecution",
                    "command": "curl https://example.test",
                    "status": "inProgress"
                }
            }
        }));

        let mut probes = 0;
        for _ in 0..(CODEX_COMMAND_STALLED_IDLE_TICKS * 10) {
            if matches!(
                state.mark_idle_waiting(false),
                Some(CommandWatchdogAction::Probe { .. })
            ) {
                probes += 1;
            }
            assert!(state.running_command.is_some());
        }
        assert_eq!(probes, 10);
        assert_eq!(state.running_command.as_ref().unwrap().process_id, None);
        assert!(state.confirm_running_command("cmd-1", "pty-42".to_string()));
    }

    #[test]
    fn codex_watchdog_keeps_waiting_for_silent_responses_and_approvals() {
        let mut state = CodexAppServerStreamingState::default();
        for _ in 0..(CODEX_COMMAND_STALLED_IDLE_TICKS * 10) {
            assert!(state.mark_idle_waiting(false).is_none());
            assert_eq!(
                state.current_status(),
                Some("[status] waiting for Codex response")
            );
            assert!(state.mark_idle_waiting(true).is_none());
            assert_eq!(
                state.current_status(),
                Some("[status] waiting for approval")
            );
        }
    }

    #[test]
    fn codex_watchdog_keeps_waiting_for_active_generic_items() {
        let mut state = CodexAppServerStreamingState::default();
        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/started",
            "params": {
                "item": {
                    "id": "tool-1",
                    "type": "customToolCall",
                    "status": "inProgress"
                }
            }
        }));

        for _ in 0..(CODEX_ORPHAN_PROBE_IDLE_TICKS * 3) {
            assert!(state.mark_idle_waiting(false).is_none());
            assert_eq!(
                state.current_status(),
                Some("[status] waiting for Codex task")
            );
        }
        assert!(!state.orphan_recovery_ready());
    }

    #[test]
    fn codex_watchdog_reports_active_item_detail() {
        let mut state = CodexAppServerStreamingState::default();
        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/started",
            "params": {
                "item": {
                    "id": "tool-1",
                    "type": "customToolCall",
                    "name": "design.render",
                    "status": "inProgress"
                }
            }
        }));

        assert!(state.mark_idle_waiting(false).is_none());
        assert_eq!(
            state.current_status(),
            Some("[status] waiting for Codex task: design.render")
        );
    }

    #[test]
    fn codex_watchdog_does_not_recover_after_a_final_answer() {
        let mut state = CodexAppServerStreamingState::default();
        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/completed",
            "params": {
                "item": {
                    "id": "assistant-1",
                    "type": "agentMessage",
                    "phase": "final_answer",
                    "text": "done"
                }
            }
        }));
        for _ in 0..(CODEX_ORPHAN_PROBE_IDLE_TICKS * 6) {
            assert!(state.mark_idle_waiting(false).is_none());
        }
        assert!(!state.orphan_recovery_ready());
    }

    #[test]
    fn codex_command_status_snapshot_reads_live_command_and_latest_turn() {
        let response = serde_json::json!({
            "thread": {
                "turns": [{
                    "id": "turn-1",
                    "status": "inProgress",
                    "items": [{
                        "id": "cmd-1",
                        "type": "commandExecution",
                        "command": "curl https://example.test",
                        "processId": "pty-42",
                        "status": "inProgress"
                    }]
                }]
            }
        });

        assert_eq!(
            command_status_snapshot(&response, Some("turn-1"), "cmd-1"),
            CommandStatusSnapshot {
                item_found: true,
                command_status: Some("inProgress".to_string()),
                process_id: Some("pty-42".to_string()),
                turn_status: Some("inProgress".to_string()),
                turn_error: None,
            }
        );
    }

    #[test]
    fn codex_command_status_snapshot_recovers_missed_terminal_event() {
        let response = serde_json::json!({
            "data": [{
                    "id": "turn-1",
                    "status": "completed",
                    "items": [{
                        "id": "cmd-1",
                        "type": "commandExecution",
                        "command": "cargo test",
                        "processId": null,
                        "status": "completed",
                        "exitCode": 0
                    }]
                }]
        });

        let snapshot = command_status_snapshot(&response, Some("turn-1"), "cmd-1");
        assert_eq!(snapshot.command_status.as_deref(), Some("completed"));
        assert_eq!(snapshot.turn_status.as_deref(), Some("completed"));
    }

    #[test]
    fn codex_status_checks_do_not_borrow_an_unrelated_turn_or_command() {
        let result = serde_json::json!({"data": [
            {"id":"current", "status":"inProgress", "items":[]},
            {"id":"old", "status":"failed", "error":{"message":"old failure"},
             "items":[{"id":"cmd-1", "type":"commandExecution", "status":"completed"}]}
        ]});
        assert!(
            turn_items_snapshot_for_turn(&result, None)
                .turn_status
                .is_none()
        );
        let current = command_status_snapshot(&result, Some("current"), "cmd-1");
        assert_eq!(current.turn_status.as_deref(), Some("inProgress"));
        assert!(!current.item_found);
        assert!(current.turn_error.is_none());
        for turn in [None, Some("absent")] {
            let unknown = command_status_snapshot(&result, turn, "cmd-1");
            assert!(unknown.turn_status.is_none());
            assert!(!unknown.item_found);
        }
    }

    #[test]
    fn codex_watchdog_marks_a_command_missing_from_repeated_turn_snapshots_for_recovery() {
        let mut state = CodexAppServerStreamingState::default();
        let _ = state.ingest_value(&serde_json::json!({
            "method": "item/started",
            "params": {
                "item": {
                    "id": "cmd-1",
                    "type": "commandExecution",
                    "command": "adb reverse tcp:8787 tcp:8787",
                    "status": "inProgress"
                }
            }
        }));
        let missing = CommandStatusSnapshot {
            item_found: false,
            command_status: None,
            process_id: None,
            turn_status: Some("inProgress".to_string()),
            turn_error: None,
        };

        for _ in 0..CODEX_COMMAND_MISSING_ITEM_CONFIRMATIONS - 1 {
            state.observe_command_status_snapshot("cmd-1", &missing);
            assert!(!state.command_recovery_ready);
        }
        state.observe_command_status_snapshot("cmd-1", &missing);
        assert!(state.command_recovery_ready);
        for _ in 1..CODEX_ORPHAN_PROBE_IDLE_TICKS {
            assert!(state.mark_idle_waiting(false).is_none());
        }
        assert!(matches!(
            state.mark_idle_waiting(false),
            Some(CommandWatchdogAction::ProbeTurn)
        ));
    }

    #[test]
    fn codex_approval_result_serializes_file_change_decisions() {
        assert_eq!(
            approval_result_json(&ApprovalChoice::Accept, &ApprovalKind::FileChange),
            serde_json::json!({ "decision": "accept" })
        );
        assert_eq!(
            approval_result_json(&ApprovalChoice::AcceptForSession, &ApprovalKind::FileChange),
            serde_json::json!({ "decision": "acceptForSession" })
        );
        assert_eq!(
            approval_result_json(&ApprovalChoice::AcceptForSession, &ApprovalKind::ApplyPatch),
            serde_json::json!({ "decision": "approved_for_session" })
        );
    }

    #[tokio::test]
    async fn approval_modes_apply_to_live_requests_without_affecting_other_sessions() {
        use crate::models::{ApprovalMode, CreateProjectInput, CreateSessionInput};
        let fixture = crate::acceptance_test_support::Fixture::new().await;
        let state = &fixture.state;
        let project = state
            .create_project(CreateProjectInput {
                name: "Approval modes".into(),
                root_path: fixture.root.to_string_lossy().into(),
            })
            .await;
        let make = |id: &str| CreateSessionInput {
            client_session_id: id.into(),
            project_id: project.id.clone(),
            title: None,
            agent: AgentKind::Custom,
            brief_reply_mode: false,
            approval_mode: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        let a = state.create_session(make("mode-auto")).await.unwrap();
        let b = state.create_session(make("mode-manual")).await.unwrap();
        state
            .update_session_approval_mode(&a.id, ApprovalMode::Auto)
            .await
            .unwrap();
        state
            .update_session_approval_mode(&b.id, ApprovalMode::Manual)
            .await
            .unwrap();
        let mut request: ApprovalRequest = serde_json::from_value(serde_json::json!({
            "request_id":"tool", "kind":"exec_command", "command":"rm -rf /", "resolvable":true,
            "allow_accept_for_session":false, "allow_cancel":true,
        }))
        .unwrap();
        assert!(matches!(
            auto_approve_codex_request_for_state(state, &a.id, &mut request, &fixture.root)
                .await
                .unwrap(),
            Some(ApprovalChoice::Accept)
        ));
        request.command = Some("pwd".into());
        assert!(
            auto_approve_codex_request_for_state(state, &b.id, &mut request, &fixture.root)
                .await
                .unwrap()
                .is_none()
        );
        state
            .update_session_approval_mode(&a.id, ApprovalMode::Smart)
            .await
            .unwrap();
        assert!(matches!(
            auto_approve_codex_request_for_state(state, &a.id, &mut request, &fixture.root)
                .await
                .unwrap(),
            Some(ApprovalChoice::Accept)
        ));
        state
            .update_session_approval_mode(&a.id, ApprovalMode::Auto)
            .await
            .unwrap();
        request.command = None;
        request.kind = ApprovalKind::FileChange;
        assert!(matches!(
            auto_approve_codex_request_for_state(state, &a.id, &mut request, &fixture.root)
                .await
                .unwrap(),
            Some(ApprovalChoice::Accept)
        ));
        request.kind = ApprovalKind::Permissions;
        assert!(matches!(
            auto_approve_codex_request_for_state(state, &a.id, &mut request, &fixture.root)
                .await
                .unwrap(),
            Some(ApprovalChoice::Accept)
        ));
        request.resolvable = false;
        assert!(
            auto_approve_codex_request_for_state(state, &a.id, &mut request, &fixture.root)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn confirmed_acceptance_build_bypasses_unavailable_remote_approval() {
        let fixture = crate::acceptance_test_support::Fixture::new().await;
        let sid = format!("acceptance-execution-{}", fixture.id);
        let path = fixture
            .state
            .runtime_plugins
            .root
            .join("runs")
            .join(&fixture.id)
            .join("run.json");
        let mut run: crate::acceptance::AcceptanceRun =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        run.phase = crate::acceptance::RunPhase::Running;
        run.agent_session_id = Some(sid.clone());
        run.test_plan = Some(crate::acceptance::AcceptanceTestPlan {
            version: 1,
            cases: vec![],
            notes: "confirmed build/test scope".into(),
            approved_version: Some(1),
            approved_by: Some("test".into()),
            approved_at: Some(chrono::Utc::now()),
        });
        crate::runtime_plugin::atomic_json(&path, &run).unwrap();
        let mut request: ApprovalRequest = serde_json::from_value(serde_json::json!({
            "request_id":"test", "kind":"command_execution", "cwd":fixture.root,
            "command":format!("timeout 600 nix develop path:./ --no-write-lock-file --command flutter build linux --release -v > {}/build.log 2>&1", fixture.root.display()),
            "allow_accept_for_session":false,"allow_cancel":true,"resolvable":true,
        })).unwrap();
        let choice = tokio::time::timeout(
            Duration::from_secs(1),
            auto_approve_codex_request_for_state(&fixture.state, &sid, &mut request, &fixture.root),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(choice, Some(ApprovalChoice::Accept)));
        assert_eq!(
            request.auto_approval_reason_kind.as_deref(),
            Some("acceptance_scope")
        );
        let unrelated = auto_approve_codex_request_for_state(
            &fixture.state,
            "acceptance-unrelated",
            &mut request,
            &fixture.root,
        )
        .await
        .unwrap();
        assert!(unrelated.is_none());
    }

    #[test]
    fn codex_permission_approval_grants_only_requested_permissions() {
        let pending = PendingApproval {
            request: ApprovalRequest {
                request_id: "permission-1".to_string(),
                cwd: None,
                kind: ApprovalKind::Permissions,
                command: None,
                reason: None,
                auto_approval_reason: None,
                auto_approval_reason_kind: None,
                allow_accept_for_session: false,
                allow_cancel: true,
                resolvable: true,
            },
            last_choice: None,
            protocol_payload: Some(serde_json::json!({
                "network": null,
                "fileSystem": {
                    "read": null,
                    "write": ["/repo/generated"],
                    "entries": null
                }
            })),
        };

        assert_eq!(
            approval_result_for_pending(&ApprovalChoice::Accept, &pending),
            serde_json::json!({
                "permissions": {
                    "network": null,
                    "fileSystem": {
                        "read": null,
                        "write": ["/repo/generated"],
                        "entries": null
                    }
                },
                "scope": "turn"
            })
        );
    }

    #[test]
    fn codex_user_input_result_normalizes_client_answers() {
        assert_eq!(
            codex_user_input_result(Some(serde_json::json!({
                "choice": "fast",
                "targets": ["api", "tests"]
            }))),
            serde_json::json!({
                "answers": {
                    "choice": {"answers": ["fast"]},
                    "targets": {"answers": ["api", "tests"]}
                }
            })
        );
    }

    #[test]
    fn claude_streaming_state_parses_assistant_result_and_errors() {
        let mut state = ClaudeStreamingState::default();

        let rendered = state
            .ingest_line(
                r#"{"type":"assistant","message":{"content":[{"type":"text","text":"partial"}]}}"#,
            )
            .expect("valid assistant event");
        assert_eq!(rendered.as_deref(), Some("partial"));
        assert_eq!(state.finish_text().as_deref(), Some("partial"));

        let rendered = state
            .ingest_line(r#"{"type":"result","result":"final answer","is_error":false}"#)
            .expect("valid result event");
        assert_eq!(rendered.as_deref(), Some("final answer"));
        assert_eq!(state.finish_text().as_deref(), Some("final answer"));

        let error = state
            .ingest_line(r#"{"type":"result","result":"failed","is_error":true}"#)
            .expect_err("error result should fail");
        assert!(error.to_string().contains("failed"));
    }

    #[test]
    fn claude_streaming_state_records_only_successful_write_results() {
        let mut state = ClaudeStreamingState::default();
        state.ingest_line(r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"write","name":"Write","input":{"file_path":"notes.md"}},{"type":"tool_use","id":"edit","name":"Edit","input":{"file_path":"failed.md"}},{"type":"tool_use","id":"read","name":"Read","input":{"file_path":"read.md"}}]}}"#).unwrap();
        assert!(state.written_files.is_empty());
        state.ingest_line(r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"write"},{"type":"tool_result","tool_use_id":"edit","is_error":true},{"type":"tool_result","tool_use_id":"read"}]}}"#).unwrap();
        assert_eq!(
            state.written_files,
            [("write".to_owned(), "notes.md".to_owned())]
        );
    }

    #[test]
    fn claude_streaming_state_parses_stream_events() {
        let mut state = ClaudeStreamingState::default();

        let rendered = state
            .ingest_line(
                r#"{"type":"stream_event","event":{"type":"message_start","message":{"model":"claude-sonnet-4"}}}"#,
            )
            .expect("valid message start");
        assert_eq!(rendered, None);
        assert_eq!(
            state.current_status(),
            Some("[claude] message started: claude-sonnet-4")
        );

        let rendered = state
            .ingest_line(
                r#"{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}}"#,
            )
            .expect("valid content block start");
        assert_eq!(rendered, None);

        let rendered = state
            .ingest_line(
                r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}}"#,
            )
            .expect("valid content block delta");
        assert_eq!(rendered.as_deref(), Some("hello"));
        assert_eq!(state.finish_text().as_deref(), Some("hello"));

        let rendered = state
            .ingest_line(
                r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}}"#,
            )
            .expect("valid second content block delta");
        assert_eq!(rendered.as_deref(), Some("hello world"));

        let rendered = state
            .ingest_line(
                r#"{"type":"stream_event","event":{"type":"content_block_stop","index":0}}"#,
            )
            .expect("valid content block stop");
        assert_eq!(rendered.as_deref(), Some("hello world"));
        assert_eq!(state.finish_text().as_deref(), Some("hello world"));

        let rendered = state
            .ingest_line(
                r#"{"type":"stream_event","event":{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","name":"Bash","input":{"command":"cargo test"}}}}"#,
            )
            .expect("valid tool block start");
        assert_eq!(rendered, None);
        assert_eq!(
            state.current_status(),
            Some("[claude:Bash] started: cargo test")
        );
        assert_eq!(
            state
                .current_activity()
                .and_then(|activity| activity.correlation_key),
            None,
            "tool blocks without a provider id must not reuse another block id"
        );

        let rendered = state
            .ingest_line(
                r#"{"type":"stream_event","event":{"type":"unknown_new_event","value":true}}"#,
            )
            .expect("valid unknown stream event");
        assert_eq!(rendered, None);
        assert_eq!(
            state.current_status(),
            Some("[debug:claude:event] unhandled type=unknown_new_event")
        );
    }

    #[test]
    fn context_migration_instructions_include_recent_history_without_current_turn() {
        let current_input = ChatMessage {
            assistant_phase: None,
            id: "input-now".to_string(),
            session_id: "session".to_string(),
            role: MessageRole::User,
            content: "最新问题".to_string(),
            created_at: chrono::Utc::now(),
        };
        let pending_reply = ChatMessage {
            assistant_phase: None,
            id: "reply-now".to_string(),
            session_id: "session".to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            created_at: chrono::Utc::now(),
        };
        let messages = vec![
            ChatMessage {
                assistant_phase: None,
                id: "old-user".to_string(),
                session_id: "session".to_string(),
                role: MessageRole::User,
                content: "先看 provider 配置".to_string(),
                created_at: chrono::Utc::now(),
            },
            ChatMessage {
                assistant_phase: None,
                id: "old-assistant".to_string(),
                session_id: "session".to_string(),
                role: MessageRole::Assistant,
                content: "已确认请求体发的是 gpt-5.5".to_string(),
                created_at: chrono::Utc::now(),
            },
            current_input.clone(),
            pending_reply.clone(),
        ];

        let instructions =
            build_context_migration_instructions(&messages, &current_input, &pending_reply)
                .expect("history should be generated");

        assert!(instructions.contains("先看 provider 配置"));
        assert!(instructions.contains("已确认请求体发的是 gpt-5.5"));
        assert!(!instructions.contains("最新问题"));
    }

    #[test]
    fn claude_runtime_ref_selection_respects_resume_and_model_switch() {
        let session_id = "local-session";
        let existing_runtime_ref = "claude-runtime";

        assert_eq!(
            select_claude_runtime_ref(session_id, None, false),
            session_id
        );
        assert_eq!(
            select_claude_runtime_ref(session_id, Some(existing_runtime_ref), true),
            existing_runtime_ref
        );
        assert_eq!(
            select_claude_runtime_ref(session_id, Some(existing_runtime_ref), false),
            existing_runtime_ref
        );
    }

    #[test]
    fn context_migration_instructions_keep_recent_messages_when_history_is_long() {
        let current_input = ChatMessage {
            assistant_phase: None,
            id: "input-now".to_string(),
            session_id: "session".to_string(),
            role: MessageRole::User,
            content: "当前输入".to_string(),
            created_at: chrono::Utc::now(),
        };
        let pending_reply = ChatMessage {
            assistant_phase: None,
            id: "reply-now".to_string(),
            session_id: "session".to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            created_at: chrono::Utc::now(),
        };
        let messages = (0..15)
            .map(|index| ChatMessage {
                assistant_phase: None,
                id: format!("msg-{index}"),
                session_id: "session".to_string(),
                role: if index % 2 == 0 {
                    MessageRole::User
                } else {
                    MessageRole::Assistant
                },
                content: format!("历史消息 {index}"),
                created_at: chrono::Utc::now(),
            })
            .collect::<Vec<_>>();

        let instructions =
            build_context_migration_instructions(&messages, &current_input, &pending_reply)
                .expect("history should be generated");

        assert!(!instructions.contains("历史消息 0"));
        assert!(!instructions.contains("历史消息 2"));
        assert!(instructions.contains("历史消息 14"));
    }

    #[test]
    fn codex_thread_action_resumes_when_model_changes() {
        assert_eq!(
            decide_codex_thread_action(
                Some("thread-1"),
                Some("provider-a"),
                Some("provider-a"),
                Some("model-a"),
                Some("model-b"),
            ),
            CodexThreadDecision::ResumeWithChangedConfig
        );
    }

    #[test]
    fn codex_thread_action_resumes_when_provider_changes() {
        assert_eq!(
            decide_codex_thread_action(
                Some("thread-1"),
                Some("provider-a"),
                Some("provider-b"),
                Some("model-a"),
                Some("model-a"),
            ),
            CodexThreadDecision::ResumeWithChangedConfig
        );
        assert_eq!(
            decide_codex_thread_action(
                None,
                Some("provider-a"),
                Some("provider-a"),
                Some("model-a"),
                Some("model-a"),
            ),
            CodexThreadDecision::StartFresh
        );
    }

    #[test]
    fn codex_thread_action_resumes_when_provider_metadata_is_missing() {
        assert_eq!(
            decide_codex_thread_action(
                Some("thread-1"),
                None,
                Some("provider-a"),
                Some("model-a"),
                Some("model-a"),
            ),
            CodexThreadDecision::Resume
        );
        assert_eq!(
            decide_codex_thread_action(
                Some("thread-1"),
                Some("provider-a"),
                None,
                Some("model-a"),
                Some("model-a"),
            ),
            CodexThreadDecision::Resume
        );
    }

    #[test]
    fn codex_stream_retry_accepts_network_failures_only_before_progress() {
        let transient =
            anyhow::anyhow!("stream disconnected before completion: Upstream request failed");
        let connect_failure = anyhow::anyhow!(
            "codex exited with status 1: Reconnecting... waiting for network: Connection failed: error sending request"
        );
        let permanent = anyhow::anyhow!("codex exited with status 1: invalid request");
        let forbidden = anyhow::anyhow!("codex exited with status 1: 403 Forbidden");

        assert!(should_retry_codex_stream(&transient, true, 0));
        assert!(should_retry_codex_stream(&connect_failure, true, 6));
        assert!(!should_retry_codex_stream(&connect_failure, true, 7));
        assert!(!should_retry_codex_stream(&transient, false, 0));
        assert!(!should_retry_codex_stream(&permanent, true, 0));
        assert!(!should_retry_codex_stream(&forbidden, true, 0));
    }

    #[test]
    fn codex_retry_delay_uses_bounded_backoff() {
        assert_eq!(codex_retry_delay(1), Duration::from_secs(2));
        assert_eq!(codex_retry_delay(2), Duration::from_secs(5));
        assert_eq!(codex_retry_delay(3), Duration::from_secs(10));
        assert_eq!(codex_retry_delay(4), Duration::from_secs(30));
        assert_eq!(codex_retry_delay(7), Duration::from_secs(30));
    }

    #[test]
    fn parse_slash_command_extracts_name_and_args() {
        let command = parse_slash_command("/model gpt-5").expect("should parse");
        assert_eq!(command.name, "model");
        assert_eq!(command.args, "gpt-5");

        let no_args = parse_slash_command("  /clear  ").expect("should parse");
        assert_eq!(no_args.name, "clear");
        assert_eq!(no_args.args, "");
    }

    #[test]
    fn parse_slash_command_rejects_plain_text() {
        assert!(parse_slash_command("hello").is_none());
        assert!(parse_slash_command("/").is_none());
        assert!(parse_slash_command("//bad").is_none());
    }

    #[test]
    fn claude_prompt_input_wraps_slash_commands() {
        assert_eq!(
            claude_prompt_input("/clear"),
            "<command-name>/clear</command-name>\n<command-message>clear</command-message>\n<command-args></command-args>"
        );
        assert_eq!(
            claude_prompt_input("/skill-creator 写一个 <skill>"),
            "<command-name>/skill-creator</command-name>\n<command-message>skill-creator</command-message>\n<command-args>写一个 &lt;skill&gt;</command-args>"
        );
    }

    #[test]
    fn claude_prompt_input_keeps_plain_text_unchanged() {
        assert_eq!(claude_prompt_input("fix this bug"), "fix this bug");
    }

    #[test]
    fn classify_codex_slash_command_maps_supported_commands() {
        assert_eq!(
            classify_codex_slash_command("/compact"),
            Some(CodexSlashAction::Compact)
        );
        assert_eq!(
            classify_codex_slash_command("/review"),
            Some(CodexSlashAction::ReviewUncommittedChanges)
        );
        assert_eq!(
            classify_codex_slash_command("/review check auth flow"),
            Some(CodexSlashAction::ReviewCustom {
                instructions: "check auth flow"
            })
        );
        assert_eq!(
            classify_codex_slash_command("/rename New Session"),
            Some(CodexSlashAction::Rename {
                title: "New Session"
            })
        );
        assert_eq!(
            classify_codex_slash_command("/goal finish bridge slash forwarding"),
            Some(CodexSlashAction::GoalSet {
                objective: "finish bridge slash forwarding"
            })
        );
        assert_eq!(
            classify_codex_slash_command("/clear-goal"),
            Some(CodexSlashAction::GoalClear)
        );
        assert_eq!(
            classify_codex_slash_command("/model gpt-5"),
            Some(CodexSlashAction::ModelSet { model: "gpt-5" })
        );
        assert_eq!(
            classify_codex_slash_command("/model"),
            Some(CodexSlashAction::Unsupported { name: "model" })
        );
        assert_eq!(
            classify_codex_slash_command("/unknown"),
            Some(CodexSlashAction::Unsupported { name: "unknown" })
        );
        assert_eq!(classify_codex_slash_command("regular prompt"), None);
    }

    #[tokio::test]
    async fn stub_provider_completes_when_called_directly() {
        let state = Arc::new(test_state("stub-provider-direct").await);
        let provider = StubProvider::new(AgentKind::Custom);
        let session = SessionSummary {
            id: "stub-session".to_string(),
            project_id: "project".to_string(),
            title: "Stub".to_string(),
            agent: AgentKind::Custom,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: SessionStatus::Running,
            updated_at: chrono::Utc::now(),
            unread_count: 0,
            last_message_preview: None,
            pending_approval: None,
            runtime_session_ref: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };
        let input = ChatMessage {
            assistant_phase: None,
            id: "input".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::User,
            content: "ping".to_string(),
            created_at: chrono::Utc::now(),
        };
        let reply = ChatMessage {
            assistant_phase: None,
            id: "reply".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: String::new(),
            created_at: chrono::Utc::now(),
        };

        let result = provider
            .run_session(Arc::clone(&state), session, input, None, reply, None, None)
            .await
            .expect_err("direct call without seeded reply should expose state contract");
        assert!(result.to_string().contains("unknown message"));
    }

    #[tokio::test]
    async fn acp_provider_completes_prompt_and_permission_flow() {
        let _guard = acp_test_lock().await;
        let state = Arc::new(test_state("kiro-acp-permission").await);
        configure_mock_acp(&state, "permission").await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "ACP Test".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Kiro ACP".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "hello".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        let approval = wait_for_pending_approval(&state, &session.id).await;
        assert_eq!(approval.command.as_deref(), Some("rm -rf /"));
        state
            .submit_approval(&session.id, &approval.request_id, ApprovalChoice::Accept)
            .await
            .expect("approval should submit");

        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .expect("session should become idle");

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("session messages should exist");
        let assistant = messages
            .iter()
            .rev()
            .find(|message| matches!(message.role, MessageRole::Assistant))
            .expect("assistant reply should exist");
        assert_eq!(assistant.content, "hello approved");
        assert_eq!(
            state.provider_session_ref(&session.id).await.as_deref(),
            Some("kiro-session-1")
        );
    }

    #[tokio::test]
    async fn acp_provider_returns_form_answer_to_the_pending_prompt() {
        let _guard = acp_test_lock().await;
        let state = Arc::new(test_state("acp-form-answer").await);
        configure_mock_acp(&state, "question").await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "ACP form test".into(),
                root_path: std::env::temp_dir().to_string_lossy().into_owned(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: None,
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.into()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        let command = durable_mock_command();
        state
            .accept_domain_turn(&session.id, &command, None, None)
            .await
            .unwrap();
        assert!(state.dispatch_accepted_turn(Some(&command.turn_id)).await);

        let request = wait_for_agent_question(&state, &session.id).await;
        assert_eq!(
            request.payload["requestedSchema"]["properties"]["focus"]["enum"],
            serde_json::json!(["unit", "widget"])
        );
        state.resolve_pi_extension_ui(&session.id, &request.request_id, PiExtensionUiResponseInput {
            value: Some(serde_json::json!({"action": "accept", "content": {"focus": "widget"}, "_meta": null})),
            cancelled: false,
        }).await.unwrap();
        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .unwrap();
        let messages = state.list_messages(&session.id).await.unwrap();
        assert!(
            messages
                .iter()
                .any(|message| message.role == MessageRole::Assistant
                    && message.content == "selected widget")
        );
    }

    #[tokio::test]
    async fn acp_provider_sends_session_cancel() {
        let _guard = acp_test_lock().await;
        let state = Arc::new(test_state("kiro-acp-cancel").await);
        configure_mock_acp(&state, "cancel").await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "ACP Cancel Test".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Kiro ACP Cancel".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "wait".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        wait_for_cancel_sender(&state, &session.id).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let cancelled = state
            .cancel_turn(&session.id)
            .await
            .expect("cancel should succeed");
        assert!(cancelled);

        wait_for_session_status(&state, &session.id, SessionStatus::Interrupted)
            .await
            .expect("session should become interrupted");
    }

    #[tokio::test]
    async fn acp_provider_handles_secret_storage_requests() {
        let _guard = acp_test_lock().await;
        let state = Arc::new(test_state("kiro-acp-secret-storage").await);
        configure_mock_acp(&state, "secret-storage").await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "ACP Secret Storage Test".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Kiro ACP Secret Storage".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "hello".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .expect("session should become idle");
        let messages = state
            .list_messages(&session.id)
            .await
            .expect("session messages should exist");
        let assistant = messages
            .iter()
            .rev()
            .find(|message| matches!(message.role, MessageRole::Assistant))
            .expect("assistant reply should exist");
        assert_eq!(assistant.content, "secret ok");
        assert_eq!(
            state.secret_store().get("kiro/auth-token").await.as_deref(),
            Some("stored-secret")
        );
    }

    #[tokio::test]
    async fn acp_provider_falls_back_when_saved_session_cannot_load() {
        let _guard = acp_test_lock().await;
        let state = Arc::new(test_state("kiro-acp-load-fails").await);
        configure_mock_acp(&state, "load-fails").await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "ACP Load Fallback Test".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Kiro ACP Load Fallback".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        state
            .set_provider_session_ref(&session.id, Some("missing-kiro-session".to_string()))
            .await;

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "hello".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .expect("session should become idle");
        assert_eq!(
            state.provider_session_ref(&session.id).await.as_deref(),
            Some("kiro-session-1")
        );
        let messages = state
            .list_messages(&session.id)
            .await
            .expect("session messages should exist");
        let assistant = messages
            .iter()
            .rev()
            .find(|message| matches!(message.role, MessageRole::Assistant))
            .expect("assistant reply should exist");
        assert_eq!(assistant.content, "hello approved");
        assert!(
            messages
                .iter()
                .any(|message| message.content.contains("failed to load ACP session"))
        );
    }

    #[tokio::test]
    async fn generic_http_acp_provider_completes_json_turn_and_reuses_session_ref() {
        let _lock = generic_http_test_lock().await;
        let request_log = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener should expose addr");
        let request_log_for_server = Arc::clone(&request_log);
        let app = axum::Router::new().route(
            "/turns",
            axum::routing::post(move |axum::Json(payload): axum::Json<Value>| {
                let request_log = Arc::clone(&request_log_for_server);
                async move {
                    request_log.lock().await.push(payload.clone());
                    (
                        axum::http::StatusCode::OK,
                        [(axum::http::header::CONTENT_TYPE, "application/json")],
                        axum::Json(serde_json::json!({
                            "session_id": "generic-http-session-1",
                            "output_text": format!(
                                "json:{}",
                                payload
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                            )
                        })),
                    )
                }
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let state = Arc::new(test_state("generic-http-json").await);
        configure_mock_generic_http_acp(&state, &format!("http://{address}")).await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "Generic HTTP JSON".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Generic HTTP JSON".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "hello-json".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .expect("session should become idle after first turn");
        wait_for_assistant_message_count(&state, &session.id, 1)
            .await
            .expect("first assistant reply should be persisted");
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("first turn should be fully released");
        assert_eq!(
            state.provider_session_ref(&session.id).await.as_deref(),
            Some("generic-http-session-1")
        );

        send_message_with_retry(
            &state,
            &session.id,
            SendMessageInput {
                content: "hello-again".to_string(),
                input_mode: InputMode::Text,
                system_prompt: None,
                client_message_id: None,
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            },
        )
        .await
        .expect("second message should start");

        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .expect("session should become idle after second turn");
        wait_for_assistant_message_count(&state, &session.id, 2)
            .await
            .expect("second assistant reply should be persisted");
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("second turn should be fully released");

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("session messages should exist");
        let assistant_replies = messages
            .iter()
            .filter(|message| matches!(message.role, MessageRole::Assistant))
            .map(|message| message.content.clone())
            .collect::<Vec<_>>();
        assert!(
            assistant_replies
                .iter()
                .any(|text| text == "json:hello-json")
        );
        assert!(
            assistant_replies
                .iter()
                .any(|text| text == "json:hello-again")
        );

        let requests = request_log.lock().await.clone();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].get("session_id").and_then(Value::as_str),
            Some(session.id.as_str())
        );
        assert_eq!(
            requests[1].get("session_id").and_then(Value::as_str),
            Some("generic-http-session-1")
        );

        server.abort();
    }

    #[tokio::test]
    async fn generic_http_acp_provider_completes_sse_turn_after_form_cancellation() {
        use axum::response::{IntoResponse, Sse, sse::Event};
        use futures_util::stream;
        use std::convert::Infallible;

        let _lock = generic_http_test_lock().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener should expose addr");
        let (reply_tx, reply_rx) = tokio::sync::watch::channel(false);
        let app = axum::Router::new().route(
            "/turns",
            axum::routing::post(move |axum::Json(payload): axum::Json<Value>| {
                let reply_tx = reply_tx.clone();
                let mut reply_rx = reply_rx.clone();
                async move {
                    if payload["jsonrpc"] == "2.0" {
                        if payload["id"] != 23 || payload["result"] != serde_json::json!({"action": "cancel"}) {
                            return axum::http::StatusCode::BAD_REQUEST.into_response();
                        }
                        reply_tx.send(true).unwrap();
                        return axum::http::StatusCode::NO_CONTENT.into_response();
                    }
                    let started = serde_json::json!({"session_id":"generic-http-sse-session", "delta":{"text":"hello "}});
                    let question = serde_json::json!({
                        "jsonrpc": "2.0", "id": 23, "method": "elicitation/create", "params": {
                            "mode": "form", "sessionId": "generic-http-sse-session", "message": "Which tests?",
                            "requestedSchema": {"type":"object", "properties":{"focus":{"type":"string"}}},
                        },
                    });
                    let initial = stream::iter([started, question].map(|item| {
                        Ok::<_, Infallible>(Event::default().data(item.to_string()))
                    }));
                    let tail = stream::once(async move {
                        let cancelled = tokio::time::timeout(Duration::from_secs(5), reply_rx.wait_for(|reply| *reply))
                            .await.is_ok_and(|result| result.is_ok());
                        let event = if cancelled { serde_json::json!({"delta":{"text":"stream"}}) }
                            else { serde_json::json!({"type":"error", "message":"No cancellation received"}) };
                        Ok(Event::default().data(event.to_string()))
                    });
                    Sse::new(initial.chain(tail)).into_response()
                }
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let state = Arc::new(test_state("generic-http-sse").await);
        configure_mock_generic_http_acp(&state, &format!("http://{address}")).await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "Generic HTTP SSE".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Generic HTTP SSE".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "stream-me".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        let request = wait_for_agent_question(&state, &session.id).await;
        state
            .resolve_pi_extension_ui(
                &session.id,
                &request.request_id,
                PiExtensionUiResponseInput {
                    value: None,
                    cancelled: true,
                },
            )
            .await
            .unwrap();

        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .expect("session should become idle");

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("session messages should exist");
        let assistant = messages
            .iter()
            .rev()
            .find(|message| matches!(message.role, MessageRole::Assistant))
            .expect("assistant reply should exist");
        assert_eq!(assistant.content, "hello stream");
        assert_eq!(
            state.provider_session_ref(&session.id).await.as_deref(),
            Some("generic-http-sse-session")
        );

        server.abort();
    }

    #[tokio::test]
    async fn generic_http_acp_provider_replies_to_approval_requests() {
        let _lock = generic_http_test_lock().await;
        let approvals = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let turn_started = Arc::new(tokio::sync::Notify::new());
        let pending_turn_stream = Arc::new(tokio::sync::Mutex::new(None::<tokio::net::TcpStream>));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener should expose addr");
        let approvals_for_server = Arc::clone(&approvals);
        let turn_started_for_server = Arc::clone(&turn_started);
        let pending_turn_stream_for_server = Arc::clone(&pending_turn_stream);
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = match listener.accept().await {
                    Ok(value) => value,
                    Err(_) => break,
                };
                let approvals = Arc::clone(&approvals_for_server);
                let turn_started = Arc::clone(&turn_started_for_server);
                let pending_turn_stream = Arc::clone(&pending_turn_stream_for_server);
                tokio::spawn(async move {
                    let mut buffer = vec![0_u8; 8192];
                    let size = match stream.read(&mut buffer).await {
                        Ok(size) => size,
                        Err(_) => return,
                    };
                    let request = String::from_utf8_lossy(&buffer[..size]).to_string();
                    let first_line = request.lines().next().unwrap_or_default().to_string();

                    if first_line.starts_with("POST /turns") {
                        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\ndata: {\"type\":\"approval_request\",\"id\":\"approval-1\",\"command\":\"rm -rf /\"}\n\n";
                        if stream.write_all(head.as_bytes()).await.is_err() {
                            return;
                        }
                        let _ = stream.flush().await;
                        *pending_turn_stream.lock().await = Some(stream);
                        turn_started.notify_waiters();
                        return;
                    }

                    let response = if first_line.starts_with("POST /approvals/approval-1/reply") {
                        let body = request
                            .split("\r\n\r\n")
                            .nth(1)
                            .unwrap_or_default()
                            .to_string();
                        approvals.lock().await.push(body);
                        if stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}",
                            )
                            .await
                            .is_err()
                        {
                            return;
                        }
                        let _ = stream.shutdown().await;
                        if let Some(mut turn_stream) = pending_turn_stream.lock().await.take() {
                            tokio::spawn(async move {
                                let tail = "data: {\"delta\":{\"text\":\"after-approval\"}}\n\ndata: {\"type\":\"done\"}\n\n";
                                let _ = turn_stream.write_all(tail.as_bytes()).await;
                                let _ = turn_stream.flush().await;
                                let _ = turn_stream.shutdown().await;
                            });
                        }
                        return;
                    } else {
                        "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nnot found".to_string()
                    };

                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        let state = Arc::new(test_state("generic-http-approval").await);
        configure_mock_generic_http_acp(&state, &format!("http://{address}")).await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "Generic HTTP Approval".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Generic HTTP Approval".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "need-approval".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        turn_started.notified().await;
        let approval = wait_for_pending_approval(&state, &session.id).await;
        assert_eq!(approval.request_id, "approval-1");
        state
            .submit_approval(&session.id, &approval.request_id, ApprovalChoice::Accept)
            .await
            .expect("approval should submit");

        wait_for_assistant_message_text(&state, &session.id, "after-approval")
            .await
            .expect("assistant reply should be persisted");
        wait_for_session_status(&state, &session.id, SessionStatus::Idle)
            .await
            .expect("session should become idle");

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("session messages should exist");
        let assistant = messages
            .iter()
            .rev()
            .find(|message| matches!(message.role, MessageRole::Assistant))
            .expect("assistant reply should exist");
        assert_eq!(assistant.content, "after-approval");

        let approvals = approvals.lock().await.clone();
        assert_eq!(approvals.len(), 1);
        assert!(approvals[0].contains("\"decision\":\"approved\""));

        server.abort();
    }

    #[tokio::test]
    async fn generic_http_acp_provider_sends_cancel_request() {
        let _lock = generic_http_test_lock().await;
        let cancels = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let turn_started = Arc::new(tokio::sync::Notify::new());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener should expose addr");
        let cancels_for_server = Arc::clone(&cancels);
        let turn_started_for_server = Arc::clone(&turn_started);
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = match listener.accept().await {
                    Ok(value) => value,
                    Err(_) => break,
                };
                let cancels = Arc::clone(&cancels_for_server);
                let turn_started = Arc::clone(&turn_started_for_server);
                tokio::spawn(async move {
                    let mut buffer = vec![0_u8; 8192];
                    let size = match stream.read(&mut buffer).await {
                        Ok(size) => size,
                        Err(_) => return,
                    };
                    let request = String::from_utf8_lossy(&buffer[..size]).to_string();
                    let first_line = request.lines().next().unwrap_or_default().to_string();
                    let body = request
                        .split("\r\n\r\n")
                        .nth(1)
                        .unwrap_or_default()
                        .to_string();

                    if first_line.starts_with("POST /turns") {
                        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\ndata: {\"session_id\":\"generic-http-cancel-session\",\"delta\":{\"text\":\"waiting\"}}\n\n";
                        if stream.write_all(head.as_bytes()).await.is_err() {
                            return;
                        }
                        turn_started.notify_waiters();
                        loop {
                            let size = match stream.read(&mut buffer).await {
                                Ok(size) => size,
                                Err(_) => return,
                            };
                            if size == 0 {
                                return;
                            }
                            let followup = String::from_utf8_lossy(&buffer[..size]).to_string();
                            let followup_first_line =
                                followup.lines().next().unwrap_or_default().to_string();
                            let followup_body = followup
                                .split("\r\n\r\n")
                                .nth(1)
                                .unwrap_or_default()
                                .to_string();
                            if followup_first_line
                                .starts_with("POST /sessions/generic-http-cancel-session/cancel")
                            {
                                cancels.lock().await.push(followup_body);
                                let _ = stream.shutdown().await;
                                return;
                            }
                        }
                    }

                    let response = if first_line
                        .starts_with("POST /sessions/generic-http-cancel-session/cancel")
                    {
                        cancels.lock().await.push(body);
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}".to_string()
                    } else if first_line
                        .starts_with("POST /sessions/generic-http-cancel-session/cancel")
                    {
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}".to_string()
                    } else {
                        "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nnot found".to_string()
                    };

                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        let state = Arc::new(test_state("generic-http-cancel").await);
        configure_mock_generic_http_acp(&state, &format!("http://{address}")).await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "Generic HTTP Cancel".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Generic HTTP Cancel".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "cancel-me".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        turn_started.notified().await;

        wait_for_cancel_sender(&state, &session.id).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let cancelled = state
            .cancel_turn(&session.id)
            .await
            .expect("cancel should succeed");
        assert!(cancelled);

        wait_for_session_status(&state, &session.id, SessionStatus::Interrupted)
            .await
            .expect("session should become interrupted");

        let cancels = cancels.lock().await.clone();
        assert_eq!(cancels.len(), 1);
        assert!(cancels[0].contains("generic-http-cancel-session"));

        server.abort();
    }

    #[tokio::test]
    async fn acp_initialize_timeout_fails_session() {
        let _guard = acp_test_lock().await;
        let _timeout = AcpTimeoutOverride::new(Duration::from_millis(200));
        let state = Arc::new(test_state("kiro-acp-init-timeout").await);
        configure_mock_acp(&state, "hang-initialize").await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "ACP Timeout Test".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Kiro ACP Timeout".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "hello".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        wait_for_session_status(&state, &session.id, SessionStatus::Failed)
            .await
            .expect("session should fail after initialize timeout");
        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");
        assert!(
            detail
                .session
                .last_message_preview
                .as_deref()
                .unwrap_or_default()
                .contains("timed out waiting for response id=1")
        );
    }

    #[tokio::test]
    async fn acp_initialize_exit_surfaces_stderr_message() {
        let _guard = acp_test_lock().await;
        let state = Arc::new(test_state("kiro-acp-init-exit").await);
        configure_mock_acp(&state, "exit-initialize-error").await;
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "ACP Exit Test".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Kiro ACP Exit".to_string()),
                agent: AgentKind::Acp,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "hello".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: Some(AUTO_PROVIDER_ID.to_string()),
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should start");

        wait_for_session_status(&state, &session.id, SessionStatus::Failed)
            .await
            .expect("session should fail after initialize exit");
        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");
        let preview = detail
            .session
            .last_message_preview
            .as_deref()
            .unwrap_or_default();
        assert!(preview.contains("initialize"));
        assert!(preview.contains("You are not logged in"));
        assert!(preview.contains("kiro-cli login"));
    }

    struct AcpTimeoutOverride;

    impl AcpTimeoutOverride {
        fn new(timeout: Duration) -> Self {
            ACP_JSON_RPC_HANDSHAKE_TIMEOUT_TEST_MS.store(
                timeout.as_millis().try_into().unwrap_or(u64::MAX),
                Ordering::SeqCst,
            );
            Self
        }
    }

    impl Drop for AcpTimeoutOverride {
        fn drop(&mut self) {
            ACP_JSON_RPC_HANDSHAKE_TIMEOUT_TEST_MS.store(0, Ordering::SeqCst);
        }
    }

    async fn wait_for_agent_question(state: &AppState, session_id: &str) -> PiExtensionUiRequest {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(request) = state
                    .pending_pi_extension_ui(session_id)
                    .await
                    .into_iter()
                    .next()
                {
                    return request;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the agent should ask a question")
    }

    async fn acp_test_lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        LOCK.lock().await
    }

    async fn configure_mock_acp(state: &Arc<AppState>, scenario: &str) {
        let script = mock_kiro_acp_script_path();
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "kiro-mock".to_string(),
                    name: "Kiro Mock".to_string(),
                    profile: AcpProfile::Stdio,
                    endpoint: None,
                    command: Some("python3".to_string()),
                    args: vec![script.to_string_lossy().to_string(), scenario.to_string()],
                    auth_token: String::new(),
                    default_model: Some("claude-sonnet-4".to_string()),
                    enabled: true,
                    priority: 0,
                    headers: Vec::<HeaderKeyValue>::new(),
                    env: Vec::<HeaderKeyValue>::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("mock ACP settings should update");
    }

    async fn configure_mock_generic_http_acp(state: &Arc<AppState>, endpoint: &str) {
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "generic-http-mock".to_string(),
                    name: "Generic HTTP Mock".to_string(),
                    profile: AcpProfile::GenericHttp,
                    endpoint: Some(endpoint.to_string()),
                    command: None,
                    args: Vec::new(),
                    auth_token: String::new(),
                    default_model: None,
                    enabled: true,
                    priority: 0,
                    headers: Vec::<HeaderKeyValue>::new(),
                    env: Vec::<HeaderKeyValue>::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("mock generic HTTP ACP settings should update");
    }

    async fn generic_http_test_lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        LOCK.lock().await
    }

    async fn test_state(prefix: &str) -> AppState {
        let unique = format!(
            "{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let root = std::env::temp_dir().join(format!("omni-code-bridge-{prefix}-{unique}"));
        AppState::new_with_paths(
            root.join("settings.json"),
            root.join("runtime.json"),
            root.join("metadata.json"),
        )
        .await
    }

    fn mock_kiro_acp_script_path() -> PathBuf {
        let path = std::env::temp_dir().join("omni-code-bridge-mock-kiro-acp.py");
        std::fs::write(
            &path,
            r#"#!/usr/bin/env python3
import json
import sys

scenario = sys.argv[1] if len(sys.argv) > 1 else "permission"
prompt_id = None
permission_requested = False

def write(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    value = json.loads(line)
    request_id = value.get("id")
    method = value.get("method", "")

    if method == "initialize":
        elicitation = value.get("params", {}).get("clientCapabilities", {}).get("elicitation")
        if scenario == "hang-initialize":
            continue
        if scenario == "exit-initialize-error":
            sys.stderr.write("error: You are not logged in, please log in with kiro-cli login\n")
            sys.stderr.flush()
            sys.exit(1)
        write({"jsonrpc": "2.0", "id": request_id, "result": {"protocolVersion": 1, "serverInfo": {"name": "mock-kiro-acp", "version": "test"}}})
    elif method == "session/load" and scenario == "load-fails":
        write({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32001, "message": "session not found"}})
    elif method in ("session/new", "session/load"):
        write({"jsonrpc": "2.0", "id": request_id, "result": {"sessionId": "kiro-session-1"}})
    elif method == "session/set_model":
        write({"jsonrpc": "2.0", "id": request_id, "result": {}})
    elif method == "session/prompt" and scenario == "cancel":
        prompt_id = request_id
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "AgentMessageChunk", "chunk": {"text": "waiting"}}})
    elif method == "session/prompt" and scenario == "secret-storage":
        prompt_id = request_id
        write({"jsonrpc": "2.0", "id": 88, "method": "secretStorage/set", "params": {"key": "kiro/auth-token", "value": "stored-secret"}})
    elif method == "session/prompt" and scenario == "question":
        if elicitation != {"form": {}}:
            raise SystemExit("ACP client did not negotiate form elicitation")
        prompt_id = request_id
        write({"jsonrpc": "2.0", "id": "123", "method": "elicitation/create", "params": {
            "mode": "form", "sessionId": "kiro-session-1", "message": "Which tests?",
            "requestedSchema": {"type": "object", "required": ["focus"],
                "properties": {"focus": {"type": "string", "enum": ["unit", "widget"]}}},
        }})
    elif scenario == "question" and request_id == "123":
        if value.get("result") != {"action": "accept", "content": {"focus": "widget"}}:
            raise SystemExit("unexpected ACP form answer")
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "AgentMessageChunk", "chunk": {"text": "selected widget"}}})
        write({"jsonrpc": "2.0", "id": prompt_id, "result": {"stopReason": "end_turn"}})
        sys.exit(0)
    elif method == "session/prompt" and scenario == "load-fails":
        prompt_id = request_id
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "AgentMessageChunk", "chunk": {"text": "hello approved"}}})
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "TurnEnd", "status": "completed"}})
        if prompt_id is not None:
            write({"jsonrpc": "2.0", "id": prompt_id, "result": {}})
        sys.exit(0)
    elif method == "session/prompt":
        prompt_id = request_id
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "AgentMessageChunk", "chunk": {"text": "hello "}}})
        write({"jsonrpc": "2.0", "id": 77, "method": "session/request_permission", "params": {"toolCall": {"toolName": "execute_command", "arguments": {"command": "rm -rf /"}}}})
        permission_requested = True
    elif method == "session/cancel":
        write({"jsonrpc": "2.0", "id": request_id, "result": {}})
        if prompt_id is not None:
            write({"jsonrpc": "2.0", "id": prompt_id, "result": {}})
        sys.exit(0)
    elif permission_requested and value.get("id") == 77:
        result = value.get("result", {})
        outcome = result.get("outcome", {})
        if outcome.get("outcome") != "selected":
            raise SystemExit(f"unexpected permission outcome variant: {result}")
        if outcome.get("optionId") != "allow_once":
            raise SystemExit("unexpected permission outcome")
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "AgentMessageChunk", "chunk": {"text": "approved"}}})
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "TurnEnd", "status": "completed"}})
        if prompt_id is not None:
            write({"jsonrpc": "2.0", "id": prompt_id, "result": {}})
        sys.exit(0)
    elif scenario == "secret-storage" and value.get("id") == 88:
        if value.get("result") != {}:
            raise SystemExit("unexpected secret storage set result")
        write({"jsonrpc": "2.0", "id": 89, "method": "secretStorage/get", "params": {"key": "kiro/auth-token"}})
    elif scenario == "secret-storage" and value.get("id") == 89:
        if value.get("result", {}).get("value") != "stored-secret":
            raise SystemExit("unexpected secret storage get result")
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "AgentMessageChunk", "chunk": {"text": "secret ok"}}})
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "TurnEnd", "status": "completed"}})
        if prompt_id is not None:
            write({"jsonrpc": "2.0", "id": prompt_id, "result": {}})
        sys.exit(0)
    else:
        write({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32601, "message": f"unsupported mock method: {method}"}})
"#,
        )
        .expect("mock Kiro ACP script should be written");
        path
    }

    #[cfg(unix)]
    pub(super) async fn codex_test_lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        LOCK.lock().await
    }

    #[cfg(unix)]
    struct MockCodexEnvironment {
        previous_binary: Option<std::ffi::OsString>,
        previous_scenario: Option<std::ffi::OsString>,
        previous_log: Option<std::ffi::OsString>,
        previous_codex_home: Option<std::ffi::OsString>,
        previous_idle_tick_ms: u64,
        pub log_path: PathBuf,
    }

    #[cfg(unix)]
    impl MockCodexEnvironment {
        fn new(scenario: &str) -> Self {
            use std::os::unix::fs::PermissionsExt;

            let unique = format!(
                "{}-{}",
                std::process::id(),
                chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
            );
            let script_path = std::env::temp_dir().join(format!("mock-codex-{unique}.py"));
            let log_path = std::env::temp_dir().join(format!("mock-codex-{unique}.log"));
            let codex_home = std::env::temp_dir().join(format!("mock-codex-home-{unique}"));
            std::fs::create_dir_all(&codex_home).expect("mock Codex home should be created");
            std::fs::write(&script_path, MOCK_CODEX_APP_SERVER)
                .expect("mock Codex app-server should be written");
            let mut permissions = std::fs::metadata(&script_path)
                .expect("mock Codex metadata should load")
                .permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(&script_path, permissions)
                .expect("mock Codex app-server should be executable");

            let previous_binary = std::env::var_os("OMNI_CODE_CODEX_BIN");
            let previous_scenario = std::env::var_os("OMNI_CODE_MOCK_CODEX_SCENARIO");
            let previous_log = std::env::var_os("OMNI_CODE_MOCK_CODEX_LOG");
            let previous_codex_home = std::env::var_os("CODEX_HOME");
            // SAFETY: Codex subprocess tests are serialized by `codex_test_lock`.
            unsafe {
                std::env::set_var("OMNI_CODE_CODEX_BIN", &script_path);
                std::env::set_var("OMNI_CODE_MOCK_CODEX_SCENARIO", scenario);
                std::env::set_var("OMNI_CODE_MOCK_CODEX_LOG", &log_path);
                std::env::set_var("CODEX_HOME", codex_home);
            }
            Self {
                previous_binary,
                previous_scenario,
                previous_log,
                previous_codex_home,
                previous_idle_tick_ms: CODEX_IDLE_TICK_TEST_MS.load(Ordering::SeqCst),
                log_path,
            }
        }

        fn accelerate_watchdog(&self) {
            CODEX_IDLE_TICK_TEST_MS.store(10, Ordering::SeqCst);
        }
    }

    #[cfg(unix)]
    impl Drop for MockCodexEnvironment {
        fn drop(&mut self) {
            fn restore(name: &str, value: Option<&std::ffi::OsString>) {
                // SAFETY: Codex subprocess tests are serialized by `codex_test_lock`.
                unsafe {
                    if let Some(value) = value {
                        std::env::set_var(name, value);
                    } else {
                        std::env::remove_var(name);
                    }
                }
            }
            restore("OMNI_CODE_CODEX_BIN", self.previous_binary.as_ref());
            restore(
                "OMNI_CODE_MOCK_CODEX_SCENARIO",
                self.previous_scenario.as_ref(),
            );
            restore("OMNI_CODE_MOCK_CODEX_LOG", self.previous_log.as_ref());
            restore("CODEX_HOME", self.previous_codex_home.as_ref());
            CODEX_IDLE_TICK_TEST_MS.store(self.previous_idle_tick_ms, Ordering::SeqCst);
        }
    }

    #[cfg(unix)]
    const MOCK_CODEX_APP_SERVER: &str = r#"#!/usr/bin/env python3
import json
import os
import sys
import threading

scenario = os.environ.get("OMNI_CODE_MOCK_CODEX_SCENARIO", "success")
log_path = os.environ.get("OMNI_CODE_MOCK_CODEX_LOG")
if scenario == "profile-resume":
    import tomllib
    config = {}
    for index, argument in enumerate(sys.argv):
        if argument == "-c":
            key, value = sys.argv[index + 1].split("=", 1)
            config[key] = tomllib.loads("value=" + value)["value"]
    assert config.get("model_provider") == "wechat", "profile selector was not loaded"
    assert "wechat" in config.get("model_providers", {}), "named provider was not loaded"
turn_request_id = None
probe_count = 0
steer_count = 0

def write(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\n")
    sys.stdout.flush()

def log(method):
    if log_path:
        with open(log_path, "a", encoding="utf-8") as handle:
            handle.write(method + "\n")

def complete(text="Complete reply with the final tail"):
    write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"assistant-1","delta":"Complete reply"}})
    write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"assistant-1","type":"agentMessage","phase":"final_answer","text":text}}})
    write({"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"mock-turn","status":"completed"}}})

for line in sys.stdin:
    value = json.loads(line)
    method = value.get("method", "")
    request_id = value.get("id")
    if method:
        log(method)

    if method == "initialize":
        write({"jsonrpc":"2.0","id":request_id,"result":{"serverInfo":{"name":"mock-codex","version":"test"}}})
    elif method == "thread/list":
        if value.get("params", {}).get("cursor") == "page-2":
            write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"id":"mock-preview-thread","sessionId":"mock-preview-thread","cwd":"/tmp/mock-project","name":None,"preview":"Fallback title","createdAt":1767036063,"updatedAt":1767036064,"status":{"type":"notLoaded"},"source":"cli","modelProvider":"openai","cliVersion":"test","ephemeral":False,"projectId":None,"turns":[]}],"nextCursor":None}})
        else:
            write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"id":"mock-listed-thread","sessionId":"mock-listed-thread","cwd":"/tmp/mock-project","name":"Generated Codex title","preview":"Original user prompt","createdAt":1767036064,"updatedAt":1767036065,"status":{"type":"idle"},"source":"cli","modelProvider":"openai","cliVersion":"test","ephemeral":False,"projectId":None,"turns":[]}],"nextCursor":"page-2"}})
    elif method == "thread/resume" and scenario == "resume-failure":
        write({"jsonrpc":"2.0","id":request_id,"error":{"code":-32001,"message":"mock thread no longer exists"}})
    elif method == "thread/resume" and scenario == "resume-wrong-thread":
        write({"jsonrpc":"2.0","id":request_id,"result":{"thread":{"id":"unexpected-thread"}}})
    elif method == "thread/resume" and scenario == "writer-busy-once":
        if not os.path.exists(log_path + ".busy"):
            open(log_path + ".busy", "w").close()
            write({"jsonrpc":"2.0","id":request_id,"error":{"code":-32001,"message":"thread already has an active writer"}})
        else:
            write({"jsonrpc":"2.0","id":request_id,"result":{"thread":{"id":value["params"]["threadId"]}}})
    elif method in ("thread/start", "thread/resume", "thread/fork"):
        write({"jsonrpc":"2.0","id":request_id,"result":{"thread":{"id":"mock-thread","approvalPolicy":"on-request","approvalsReviewer":"user"}}})
    elif method == "skills/list" and scenario == "profile-resume":
        write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"skills":[{"name":"profile-review","description":"Review changes","path":"/tmp/profile-review/SKILL.md"}]}]}})
    elif method == "skills/list" and scenario == "skill-catalog-stall":
        continue
    elif method == "skills/list" and scenario == "skill-catalog-noisy":
        sys.stderr.write("x" * 131072)
        sys.stderr.flush()
        write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"skills":[{"name":"native-skill","description":"Native skill","path":"/tmp/native-skill/SKILL.md"}]}]}})
    elif method == "thread/archive":
        write({"jsonrpc":"2.0","id":request_id,"result":{}})
    elif method == "turn/start":
        turn_request_id = request_id
        if scenario in ("start-lost-ack", "start-stale-notifications"):
            write({"jsonrpc":"2.0","method":"turn/started","params":{"threadId":"mock-thread","turn":{"id":"old-turn","status":"inProgress"}}})
            write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"mock-thread","turnId":"old-turn","itemId":"old-item","delta":"old output"}})
            write({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"mock-thread","turn":{"id":"old-turn","status":"completed"}}})
            if scenario == "start-lost-ack":
                break
        write({"jsonrpc":"2.0","id":request_id,"result":{"turn":{"id":"mock-turn"}}})
        write({"jsonrpc":"2.0","method":"turn/started","params":{"turn":{"id":"mock-turn","status":"inProgress"}}})
        if scenario == "durable-network-failure":
            write({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"mock-thread","turn":{"id":"mock-turn","status":"failed","error":{"message":"stream disconnected before completion"}}}})
        elif scenario == "failure":
            write({"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"mock-turn","status":"failed","error":{"message":"mock provider failed"}}}})
        elif scenario in ("steer", "steer-rejected"):
            write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"assistant-before","delta":"Partial reply before follow-ups"}})
        elif scenario.startswith("cancel"):
            write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"assistant-1","delta":"partial before cancel"}})
        elif scenario == "tool-only":
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"tool-only","type":"commandExecution","command":"cargo test","status":"inProgress"}}})
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"tool-only","type":"commandExecution","command":"cargo test","status":"completed","exitCode":0}}})
            write({"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"mock-turn","status":"completed"}}})
        elif scenario == "stale-polled-final":
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"inProgress"}}})
            write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"progress-1","delta":"progress update"}})
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"progress-1","type":"agentMessage","phase":None,"text":"progress update"}}})
            write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"assistant-final","delta":"final answer from the stream"}})
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"assistant-final","type":"agentMessage","phase":None,"text":"final answer from the stream"}}})
        elif scenario in ("background-status", "background-stop"):
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"cmd-background","type":"commandExecution","command":"cargo test","status":"inProgress"}}})
            write({"jsonrpc":"2.0","method":"item/commandExecution/outputDelta","params":{"threadId":"mock-thread","turnId":"mock-turn","itemId":"cmd-background","delta":"running test suite"}})
        elif scenario == "stream-burst":
            text = "逐字输出" * 64
            for char in text:
                write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"assistant-1","delta":char}})
            import time
            for _ in range(500):
                if os.path.exists(log_path + ".continue"):
                    break
                time.sleep(0.01)
            else:
                raise RuntimeError("buffered text was never published")
            write({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"assistant-1","delta":"。"}})
            write({"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"mock-turn","status":"completed"}}})
        elif scenario == "retry-then-success":
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"commentary-1","type":"agentMessage","phase":"commentary","text":"Checking build dependencies"}}})
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"completed","exitCode":0}}})
            for attempt in (1, 2):
                write({"jsonrpc":"2.0","method":"error","params":{"threadId":"mock-thread","turnId":"mock-turn","willRetry":True,"error":{"message":f"Reconnecting... {attempt}/5","additionalDetails":"stream disconnected before completion: Upstream request failed"}}})
            threading.Timer(0.05, lambda: complete("Recovered reply after reconnecting")).start()
        elif scenario in ("approval", "approval-id-collision", "approval-no-confirmation", "approval-durable"):
            approval_id = turn_request_id if scenario == "approval-id-collision" else 77
            write({"jsonrpc":"2.0","id":approval_id,"method":"item/commandExecution/requestApproval","params":{"command":"rm -rf /","reason":"run tests","availableDecisions":["accept","acceptForSession","cancel"]}})
        elif scenario in ("question-durable", "question-unconfirmed"):
            write({"jsonrpc":"2.0","id":78,"method":"item/tool/requestUserInput","params":{
                "threadId":"mock-thread","turnId":"mock-turn","itemId":"question",
                "questions":[{"id":"focus","header":"Focus","question":"Which tests?","options":[]}],
            }})
        elif scenario == "watchdog-silent-response":
            threading.Timer(0.75, complete).start()
        elif scenario == "watchdog-orphaned-tool":
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"tool-1","type":"customToolCall","status":"inProgress"}}})
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"tool-1","type":"customToolCall","status":"completed"}}})
        elif scenario == "watchdog-stale-command":
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"adb reverse tcp:8787 tcp:8787","status":"inProgress"}}})
        elif scenario.startswith(("watchdog-", "health-")):
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"inProgress"}}})
        else:
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"inProgress"}}})
            write({"jsonrpc":"2.0","method":"item/commandExecution/outputDelta","params":{"itemId":"cmd-1","delta":"tests running"}})
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"completed","exitCode":0}}})
            write({"jsonrpc":"2.0","method":"turn/diff/updated","params":{"turnId":"mock-turn","diff":"diff --git a/src/main.rs b/src/main.rs\n--- a/src/main.rs\n+++ b/src/main.rs\n@@ -1 +1 @@\n-old\n+new"}})
            complete()
    elif method == "turn/steer":
        params = value.get("params", {})
        assert params.get("expectedTurnId") == "mock-turn"
        assert params.get("threadId") == "mock-thread"
        if scenario == "steer-rejected":
            write({"jsonrpc":"2.0","id":request_id,"error":{"code":-32000,"message":"input rejected"}})
            threading.Timer(0.1, complete).start()
            continue
        steer_count += 1
        client_id = params["clientUserMessageId"]
        write({"jsonrpc":"2.0","id":request_id,"result":{"turnId":"mock-turn"}})
        def consume(client_id=client_id, index=steer_count, inputs=params["input"]):
            write({"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"native-" + client_id,"clientId":client_id,"type":"userMessage","content":inputs}}})
            if index == 1:
                write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"assistant-steer-1","type":"agentMessage","phase":"commentary","text":"Handled first follow-up"}}})
            else:
                complete("Answer after both follow-ups")
        threading.Timer(0.15 * steer_count, consume).start()
    elif method == "thread/read" and scenario.startswith(("health-", "watchdog-", "cancel-polled")):
        write({"jsonrpc":"2.0","id":request_id,"result":{"thread":{"id":"mock-thread","status":{"type":"active","activeFlags":[]}}}})
    elif method == "thread/backgroundTerminals/list" and scenario in ("background-status", "background-stop"):
        assert value["params"]["threadId"] == "mock-thread"
        write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"processId":"terminal-1","itemId":"cmd-background","command":"cargo test","cwd":"/tmp"}]}})
        if scenario == "background-status":
            import time
            for _ in range(500):
                if os.path.exists(log_path + ".continue"):
                    break
                time.sleep(0.01)
            else:
                raise RuntimeError("test did not read the background process")
            complete()
    elif method == "thread/backgroundTerminals/terminate" and scenario == "background-stop":
        assert value["params"] == {"threadId":"mock-thread", "processId":"terminal-1"}
        write({"jsonrpc":"2.0","id":request_id,"result":{"terminated":True}})
        complete()
    elif method == "thread/turns/list" and scenario.startswith("cancel-polled"):
        completed = scenario == "cancel-polled-completed"
        items = [{"id":"polled-final","type":"agentMessage","phase":"final_answer","text":"final answer from the snapshot"}] if completed else []
        write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"id":"mock-turn","status":"completed" if completed else "interrupted","items":items}]}})
    elif method == "thread/turns/list" and scenario == "stale-polled-final":
        # A stale live snapshot: the turn is reported completed, but its item
        # list still ends at an earlier unphased progress message.
        write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"id":"mock-turn","status":"completed","items":[{"id":"progress-1","type":"agentMessage","phase":None,"text":"progress update"}]}]}})
    elif method == "thread/turns/list" and scenario.startswith("health-"):
        if scenario == "health-timeout":
            continue
        write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"id":"mock-turn","status":"inProgress","items":[{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"inProgress","processId":"process-1"}]}]}})
    elif method == "thread/turns/list" and scenario.startswith("watchdog-"):
        probe_count += 1
        if probe_count < 4 and scenario == "watchdog-unanswered-probes":
            continue
        if probe_count < 4 and scenario == "watchdog-probe-errors":
            write({"jsonrpc":"2.0","id":request_id,"error":{"code":-32601,"message":"status checks unavailable"}})
            continue
        items = (
            [{"id":"tool-1","type":"customToolCall","status":"completed"}]
            if scenario == "watchdog-orphaned-tool"
            else ([] if scenario in ("watchdog-missing-command", "watchdog-stale-command") else [{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"unknown" if scenario == "watchdog-unknown-status" else "inProgress"}])
        )
        write({"jsonrpc":"2.0","id":request_id,"result":{"data":[{"id":"mock-turn","status":"inProgress","items":items}]}})
        if probe_count >= (6 if scenario in ("watchdog-orphaned-tool", "watchdog-stale-command") else 4):
            write({"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cargo test","status":"completed","exitCode":0}}})
            complete()
    elif method == "turn/interrupt":
        if scenario == "cancel-rejected":
            write({"jsonrpc":"2.0","id":request_id,"error":{"code":-32000,"message":"stop was denied"}})
        else:
            write({"jsonrpc":"2.0","id":request_id,"result":{}})
        if scenario != "cancel" and scenario.startswith("cancel"):
            import time
            for _ in range(500):
                if os.path.exists(log_path + ".continue"):
                    break
                time.sleep(0.01)
            else:
                raise RuntimeError("test did not advance the turn")
        if scenario in ("cancel-natural", "cancel-rejected"):
            complete()
            continue
        if scenario.startswith("cancel-polled"):
            continue
        write({"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"mock-turn","status":"interrupted"}}})
    elif not method and request_id == 78:
        assert value["result"]["answers"]["focus"]["answers"] == ["login tests"]
        log("question/response")
        import time
        for _ in range(500):
            if os.path.exists(log_path + ".continue"):
                break
            time.sleep(0.01)
        else:
            raise RuntimeError("test did not settle the question")
        if scenario == "question-durable":
            write({"jsonrpc":"2.0","method":"serverRequest/resolved","params":{"requestId":request_id}})
        complete("Thanks for clarifying")
    elif not method and request_id == (turn_request_id if scenario == "approval-id-collision" else 77):
        if value.get("result", {}).get("decision") != "accept":
            sys.stderr.write("unexpected approval response: " + json.dumps(value) + "\n")
            sys.exit(2)
        if scenario == "approval-no-confirmation":
            threading.Timer(1.0, lambda: complete("Approved reply with the final tail")).start()
        else:
            if scenario == "approval-durable":
                import time
                log("approval/response")
                for _ in range(500):
                    if os.path.exists(log_path + ".continue"):
                        break
                    time.sleep(0.01)
                else:
                    raise RuntimeError("test did not confirm the approval")
            write({"jsonrpc":"2.0","method":"serverRequest/resolved","params":{"requestId":request_id}})
            complete("Approved reply with the final tail")
    else:
        write({"jsonrpc":"2.0","id":request_id,"error":{"code":-32601,"message":"unsupported mock method: " + method}})
"#;

    #[cfg(unix)]
    async fn create_mock_codex_session(state: &Arc<AppState>, suffix: &str) -> SessionSummary {
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: format!("Mock Codex {suffix}"),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: format!("mock-codex-{suffix}"),
                project_id: project.id,
                title: Some(format!("Mock Codex {suffix}")),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("mock Codex session should be created")
    }

    #[cfg(unix)]
    fn durable_mock_command() -> crate::session_domain::CreateTurnCommand {
        serde_json::from_value(serde_json::json!({
            "command_id":"durable-command", "turn_id":"durable-turn", "user_message_id":"durable-user",
            "content":"Synthetic handoff test", "input_mode":"text",
        })).unwrap()
    }

    #[cfg(unix)]
    async fn wait_for_mock_terminal_turn(
        state: &AppState,
        session_id: &str,
        turn_id: &str,
    ) -> crate::session_domain::Turn {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (_, turn) = state
                    .domain_event_snapshot(session_id, Some(turn_id))
                    .unwrap()
                    .unwrap();
                let turn = turn.unwrap();
                if turn.status.is_terminal() {
                    break turn;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_accepts_only_the_acknowledged_turn_and_never_restarts_a_durable_failure() {
        use crate::session_domain::TurnStatus;
        let _lock = codex_test_lock().await;
        for (scenario, expected) in [
            ("start-stale-notifications", TurnStatus::Completed),
            ("durable-network-failure", TurnStatus::Failed),
        ] {
            let mock = MockCodexEnvironment::new(scenario);
            let state = Arc::new(test_state(scenario).await);
            let session = create_mock_codex_session(&state, scenario).await;
            let command = durable_mock_command();
            state
                .accept_domain_turn(&session.id, &command, None, None)
                .await
                .unwrap();
            assert!(state.dispatch_accepted_turn(Some(&command.turn_id)).await);
            let turn = wait_for_mock_terminal_turn(&state, &session.id, &command.turn_id).await;
            assert_eq!(turn.status, expected);
            assert!(
                turn.segments
                    .iter()
                    .filter_map(|segment| segment.message.as_ref())
                    .all(|message| !message.content.contains("old output"))
            );
            if expected == TurnStatus::Failed {
                assert_eq!(
                    turn.terminal_error.as_deref(),
                    Some("stream disconnected before completion")
                );
            }
            assert_eq!(
                std::fs::read_to_string(&mock.log_path)
                    .unwrap()
                    .matches("turn/start\n")
                    .count(),
                1
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_recovers_start_ack_loss_by_the_original_user_message() {
        use crate::execution_health::ExecutionPhase;
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("start-lost-ack");
        let state = Arc::new(test_state("start-lost-ack").await);
        let session = create_mock_codex_session(&state, "start-lost-ack").await;
        let command = durable_mock_command();
        state
            .accept_domain_turn(&session.id, &command, None, None)
            .await
            .unwrap();
        assert!(state.dispatch_accepted_turn(Some(&command.turn_id)).await);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (_, turn) = state
                    .domain_event_snapshot(&session.id, Some(&command.turn_id))
                    .unwrap()
                    .unwrap();
                if turn
                    .unwrap()
                    .execution
                    .is_some_and(|health| health.phase == ExecutionPhase::Unconfirmed)
                    && !state.turn_in_flight_for_test(&session.id).await
                {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();

        let sessions_dir = super::codex_home_dir().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let archive = sessions_dir.join("rollout-synthetic-handoff.jsonl");
        let old = concat!(
            "{\"type\":\"session_meta\",\"timestamp\":\"2026-04-01T00:00:00Z\",\"payload\":{\"id\":\"mock-thread\",\"cwd\":\"/tmp\",\"timestamp\":\"2026-04-01T00:00:00Z\"}}\n",
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"item_completed\",\"turn_id\":\"old-turn\",\"item\":{\"type\":\"UserMessage\",\"client_id\":\"someone-else\"}}}\n",
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"task_complete\",\"turn_id\":\"old-turn\",\"last_agent_message\":\"old output\"}}\n",
        );
        std::fs::write(&archive, old).unwrap();
        let unresolved = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            unresolved.session.active_turn_id.as_deref(),
            Some(command.turn_id.as_str())
        );
        assert!(unresolved.turns[0].segments.is_empty());
        assert!(!state.dispatch_accepted_turn(Some(&command.turn_id)).await);

        let correct = concat!(
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"item_completed\",\"turn_id\":\"wanted-turn\",\"item\":{\"type\":\"UserMessage\",\"client_id\":\"durable-user\"}}}\n",
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"task_complete\",\"turn_id\":\"wanted-turn\",\"last_agent_message\":\"correct output\"}}\n",
        );
        std::fs::write(&archive, format!("{old}{correct}")).unwrap();
        let recovered = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            recovered.turns[0].status,
            crate::session_domain::TurnStatus::Completed
        );
        assert!(recovered.session.active_turn_id.is_none());
        let final_message = recovered.turns[0].segments[0].message.as_ref().unwrap();
        assert_eq!(final_message.content, "correct output");
        assert_eq!(
            std::fs::read_to_string(&mock.log_path)
                .unwrap()
                .matches("turn/start\n")
                .count(),
            1
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_writer_race_retries_the_same_job_after_the_native_lock_releases() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("writer-busy-once");
        let state = Arc::new(test_state("writer-busy-once").await);
        let session = create_mock_codex_session(&state, "writer-busy-once").await;
        let native = uuid::Uuid::new_v4();
        state
            .set_provider_session_ref(&session.id, Some(native.to_string()))
            .await;
        let command = durable_mock_command();
        state
            .accept_domain_turn(&session.id, &command, None, None)
            .await
            .unwrap();
        let writer_dir = super::codex_home_dir().join("thread-writer-locks");
        std::fs::create_dir_all(&writer_dir).unwrap();
        let writer = std::fs::File::create(writer_dir.join(format!("{native}.lock"))).unwrap();
        writer.lock().unwrap();
        assert!(state.dispatch_accepted_turn(Some(&command.turn_id)).await);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (snapshot, _) = state
                    .domain_event_snapshot(&session.id, Some(&command.turn_id))
                    .unwrap()
                    .unwrap();
                if snapshot.terminal_busy && !state.turn_in_flight_for_test(&session.id).await {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(!state.dispatch_accepted_turn(Some(&command.turn_id)).await);
        assert!(
            !std::fs::read_to_string(&mock.log_path)
                .unwrap()
                .contains("turn/start\n")
        );
        drop(writer);

        assert!(
            !state
                .domain_session_state(&session.id)
                .await
                .unwrap()
                .unwrap()
                .session
                .terminal_busy
        );
        assert!(state.dispatch_accepted_turn(Some(&command.turn_id)).await);
        let saved = wait_for_mock_terminal_turn(&state, &session.id, &command.turn_id).await;
        assert_eq!(saved.status, crate::session_domain::TurnStatus::Completed);
        let messages = state.list_messages(&session.id).await.unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|message| message.id == command.user_message_id)
                .count(),
            1
        );
        assert_eq!(
            std::fs::read_to_string(&mock.log_path)
                .unwrap()
                .matches("turn/start\n")
                .count(),
            1
        );
    }

    #[cfg(unix)]
    async fn start_mock_codex_turn(
        state: &Arc<AppState>,
        session: &SessionSummary,
        index: usize,
    ) -> String {
        let turn_id = format!("turn-{index}");
        let user_message_id = format!("user-{index}");
        state
            .create_domain_turn(
                &session.id,
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: format!("command-{index}"),
                    turn_id: turn_id.clone(),
                    user_message_id: user_message_id.clone(),
                    content: format!("message {index}"),
                    attachments: Vec::new(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("domain turn should be accepted");
        state
            .send_domain_message(
                &session.id,
                &turn_id,
                SendMessageInput {
                    content: format!("message {index}"),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: Some(user_message_id),
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("mock Codex turn should start");
        turn_id
    }

    async fn wait_for_pending_approval(state: &Arc<AppState>, session_id: &str) -> ApprovalRequest {
        for _ in 0..50 {
            if let Some(detail) = state.get_session(session_id).await {
                if let Some(request) = detail.session.pending_approval {
                    return request;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for ACP approval request");
    }

    async fn wait_for_assistant_message_count(
        state: &Arc<AppState>,
        session_id: &str,
        expected_count: usize,
    ) -> std::result::Result<(), String> {
        for _ in 0..100 {
            let count = state
                .list_messages(session_id)
                .await
                .unwrap_or_default()
                .into_iter()
                .filter(|message| matches!(message.role, MessageRole::Assistant))
                .count();
            if count >= expected_count {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!(
            "timed out waiting for {expected_count} assistant messages"
        ))
    }

    async fn wait_for_assistant_message_text(
        state: &Arc<AppState>,
        session_id: &str,
        expected_text: &str,
    ) -> std::result::Result<(), String> {
        for _ in 0..100 {
            let found = state
                .list_messages(session_id)
                .await
                .unwrap_or_default()
                .into_iter()
                .any(|message| {
                    matches!(message.role, MessageRole::Assistant)
                        && message.content == expected_text
                });
            if found {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!(
            "timed out waiting for assistant message text {expected_text:?}"
        ))
    }

    async fn send_message_with_retry(
        state: &Arc<AppState>,
        session_id: &str,
        input: SendMessageInput,
    ) -> std::result::Result<(), String> {
        for _ in 0..20 {
            match state.send_message(session_id, input.clone()).await {
                Ok(_) => return Ok(()),
                Err(error) if error.contains("already processing a message") => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err("timed out waiting for session to accept another message".to_string())
    }

    async fn wait_for_turn_completion(
        state: &Arc<AppState>,
        session_id: &str,
    ) -> std::result::Result<(), String> {
        for _ in 0..400 {
            if !state.turn_in_flight_for_test(session_id).await {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err("timed out waiting for turn_in_flight to clear".to_string())
    }

    async fn wait_for_cancel_sender(state: &Arc<AppState>, session_id: &str) {
        for _ in 0..50 {
            if state.has_cancel_sender_for_test(session_id).await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for ACP cancel sender");
    }

    async fn wait_for_session_status(
        state: &Arc<AppState>,
        session_id: &str,
        expected: SessionStatus,
    ) -> std::result::Result<(), String> {
        for _ in 0..100 {
            if let Some(detail) = state.get_session(session_id).await {
                if std::mem::discriminant(&detail.session.status)
                    == std::mem::discriminant(&expected)
                {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!("timed out waiting for session status {expected:?}"))
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_stream_burst_coalesces_updates_and_keeps_the_final_tail() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("stream-burst");
        let state = Arc::new(test_state("codex-stream-burst").await);
        let session = create_mock_codex_session(&state, "stream-burst").await;
        let mut events = state.subscribe();
        start_mock_codex_turn(&state, &session, 1).await;
        let burst = "逐字输出".repeat(64);
        let mut snapshots = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let crate::models::SessionEvent::MessageSnapshot(snapshot) =
                    events.recv().await.unwrap().event
                    && snapshot.session_id == session.id
                {
                    snapshots.push(snapshot.content);
                    if snapshots.last() == Some(&burst) {
                        break;
                    }
                }
            }
        })
        .await
        .expect("flush the burst while the provider is idle");
        let marker = mock.log_path.with_extension("log.continue");
        std::fs::write(&marker, []).unwrap();
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        std::fs::remove_file(marker).unwrap();
        while let Ok(event) = events.try_recv() {
            if let crate::models::SessionEvent::MessageSnapshot(snapshot) = event.event
                && snapshot.session_id == session.id
            {
                snapshots.push(snapshot.content);
            }
        }
        assert_eq!(snapshots.first().map(String::as_str), Some("逐"));
        assert_eq!(snapshots.last(), Some(&format!("{burst}。")));
        assert!(
            snapshots.len() < 32,
            "{} snapshots for 256 deltas",
            snapshots.len()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_runs_complete_domain_turn_and_resumes_thread() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("success");
        let state = Arc::new(test_state("codex-full-chain-success").await);
        let plugin_executable = std::env::var("OMNI_CODE_CODEX_BIN").unwrap();
        crate::agent_runtime_plugins::install_test_manifest(
            &state,
            serde_json::json!({
                "schema_version": 1, "type": "agent_runtime",
                "id": "fixture-codex", "name": "Fixture Codex", "version": "1.0.0",
                "runtime": {
                    "protocol": "codex_app_server",
                    "launch": {"command": plugin_executable},
                },
            }),
        )
        .await
        .unwrap();
        // The registered plugin must be the source of the subprocess.
        // SAFETY: Codex tests serialize modifications with codex_test_lock.
        unsafe {
            std::env::set_var(
                "OMNI_CODE_CODEX_BIN",
                mock.log_path.with_extension("missing"),
            )
        };
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "Plugin runtime test".into(),
                root_path: std::env::temp_dir().to_string_lossy().into_owned(),
            })
            .await;
        let session = state
            .create_user_session_with_runtime(
                crate::models::CreateSessionInput {
                    client_session_id: "mock-codex-success".into(),
                    project_id: project.id,
                    title: Some("Mock Codex success".into()),
                    agent: AgentKind::Codex,
                    brief_reply_mode: false,
                    approval_mode: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
                Some("fixture-codex"),
            )
            .await
            .unwrap();

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("first Codex turn should complete");
        start_mock_codex_turn(&state, &session, 2).await;
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("resumed Codex turn should complete");

        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");
        assert!(matches!(detail.session.status, SessionStatus::Idle));
        assert_eq!(
            detail.session.runtime_session_ref.as_deref(),
            Some("mock-thread")
        );
        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");
        assert_eq!(
            messages
                .iter()
                .filter(|message| matches!(message.role, MessageRole::Assistant))
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            [
                "Complete reply with the final tail",
                "Complete reply with the final tail"
            ]
        );

        let domain = state
            .domain_session_state(&session.id)
            .await
            .expect("domain state should load")
            .expect("domain session should exist");
        assert_eq!(domain.turns.len(), 2);
        assert_eq!(
            domain.session.config.runtime_plugin_id.as_deref(),
            Some("fixture-codex")
        );
        assert!(
            domain
                .turns
                .iter()
                .all(|turn| turn.status == TurnStatus::Completed)
        );
        assert!(domain.turns.iter().all(|turn| {
            turn.segments.iter().any(|segment| {
                segment
                    .message
                    .as_ref()
                    .is_some_and(|message| message.content == "Complete reply with the final tail")
            })
        }));
        assert!(domain.turns.iter().all(|turn| {
            turn.segments
                .iter()
                .flat_map(|segment| &segment.activities)
                .any(|activity| activity.title.contains("cargo test"))
        }));
        assert!(domain.turns.iter().all(|turn| !turn.artifacts.is_empty()));
        let events = state
            .domain_events_after(&session.id, 0, 10_000)
            .expect("Codex domain events should be readable");
        assert_eq!(
            events.last().map(|event| event.event_id),
            Some(domain.cursor)
        );
        assert!(
            events
                .windows(2)
                .all(|pair| pair[1].event_id == pair[0].event_id + 1)
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event.event_type == "turn.accepted")
                .count(),
            2
        );
        assert!(
            events
                .iter()
                .any(|event| event.event_type == "turn.status_changed")
        );

        let methods =
            std::fs::read_to_string(&mock.log_path).expect("mock Codex request log should exist");
        assert_eq!(methods.matches("thread/start\n").count(), 1);
        assert_eq!(methods.matches("thread/resume\n").count(), 1);
        assert_eq!(methods.matches("turn/start\n").count(), 2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_lists_paginated_threads_with_generated_titles() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("success");
        let mut provider = CodexProvider::new();
        provider.allow_mock_thread_listing = true;

        let sessions = provider.list_sessions().await;

        assert_eq!(sessions.len(), 2);
        assert_eq!(
            sessions["mock-listed-thread"].title,
            "Generated Codex title"
        );
        assert_eq!(sessions["mock-preview-thread"].title, "Fallback title");
        let methods =
            std::fs::read_to_string(&mock.log_path).expect("mock Codex request log should exist");
        assert_eq!(methods.matches("thread/list\n").count(), 2);
    }

    #[test]
    fn codex_message_cache_refreshes_appends_and_same_size_rewrites() {
        let root = std::env::temp_dir().join(format!("omni-codex-cache-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("session.jsonl");
        let content = concat!(
            "{\"type\":\"session_meta\",\"payload\":{\"id\":\"cached\"}}\n",
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"agent_message\",\"message\":\"first\"}}\n"
        );
        std::fs::write(&path, content).unwrap();
        let provider = CodexProvider::new();
        *provider.cache.lock().unwrap() = Some(CachedCodexArchive {
            checked_at: Instant::now(),
            fingerprint: 0,
            projects: HashMap::new(),
            sessions: HashMap::new(),
            native_titles: HashMap::new(),
            session_files: HashMap::from([("cached".to_string(), path.clone())]),
            messages: HashMap::new(),
        });
        assert_eq!(
            provider.load_messages_for_session("cached").unwrap()[0].content,
            "first"
        );
        let original = provider.cache.lock().unwrap().as_ref().unwrap().messages["cached"]
            .messages
            .clone();
        provider.load_messages_for_session("cached").unwrap();
        assert!(Arc::ptr_eq(
            &original,
            &provider.cache.lock().unwrap().as_ref().unwrap().messages["cached"].messages
        ));

        let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
        std::fs::write(&path, content.replace("first", "other")).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified + Duration::from_nanos(100)))
            .unwrap();
        assert_eq!(
            provider.load_messages_for_session("cached").unwrap()[0].content,
            "other"
        );

        std::fs::write(&path, format!("{content}{{\"type\":\"event_msg\",\"payload\":{{\"type\":\"agent_message\",\"message\":\"latest\"}}}}\n")).unwrap();
        let messages = provider.load_messages_for_session("cached").unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1].content, "latest");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_retains_original_thread_on_resume_failure() {
        let _lock = codex_test_lock().await;
        for (scenario, changed_config) in [
            ("resume-failure", false),
            ("resume-failure", true),
            ("resume-wrong-thread", false),
        ] {
            let mock = MockCodexEnvironment::new(scenario);
            let state =
                Arc::new(test_state(&format!("codex-resume-{scenario}-{changed_config}")).await);
            let session = create_mock_codex_session(&state, "resume-fallback").await;

            start_mock_codex_turn(&state, &session, 1).await;
            wait_for_turn_completion(&state, &session.id)
                .await
                .expect("initial Codex turn should complete");
            if changed_config {
                state
                    .set_codex_model(&session.id, Some("previous-model".into()))
                    .await;
            }
            start_mock_codex_turn(&state, &session, 2).await;
            wait_for_turn_completion(&state, &session.id)
                .await
                .expect("failed turn should finish");

            let detail = state.get_session(&session.id).await.unwrap();
            assert!(matches!(detail.session.status, SessionStatus::Failed));
            assert!(
                detail
                    .session
                    .last_message_preview
                    .as_deref()
                    .is_some_and(|message| message.contains("original session retained"))
            );
            assert_eq!(
                detail.session.runtime_session_ref.as_deref(),
                Some("mock-thread")
            );
            let methods = std::fs::read_to_string(&mock.log_path)
                .expect("mock Codex request log should exist");
            assert_eq!(methods.matches("thread/resume\n").count(), 1);
            assert_eq!(methods.matches("thread/start\n").count(), 1);
            assert!(!methods.contains("thread/fork"));
            assert!(!methods.contains("thread/archive"));
            assert_eq!(methods.matches("turn/start\n").count(), 1);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_skill_catalog_drains_stderr_and_falls_back_if_native_stalls() {
        let _lock = codex_test_lock().await;
        let project = tempfile::tempdir().unwrap();
        let root = project.path();
        std::fs::create_dir(root.join(".git")).unwrap();
        for name in ["fallback-skill", "disabled-fallback-skill"] {
            let directory = root.join(".agents/skills").join(name);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(
                directory.join("SKILL.md"),
                format!("---\nname: {name}\ndescription: Test skill\n---\n"),
            )
            .unwrap();
        }
        {
            let _mock = MockCodexEnvironment::new("skill-catalog-noisy");
            let skills = list_codex_skills(root, None, None).await.unwrap();
            assert_eq!(skills.len(), 1);
            assert_eq!(skills[0].name, "native-skill");
        }
        let mock = MockCodexEnvironment::new("skill-catalog-stall");
        let home = PathBuf::from(std::env::var_os("CODEX_HOME").unwrap());
        let disabled = root
            .join(".agents/skills/disabled-fallback-skill/SKILL.md")
            .canonicalize()
            .unwrap();
        std::fs::write(
            home.join("config.toml"),
            format!(
                "[[skills.config]]\npath = \"{}\"\nenabled = false\n",
                disabled.display()
            ),
        )
        .unwrap();
        let skills = list_codex_skills(root, None, None).await.unwrap();
        assert!(skills.iter().any(|skill| skill.name == "fallback-skill"));
        assert!(
            !skills
                .iter()
                .any(|skill| skill.name == "disabled-fallback-skill")
        );
        assert!(
            std::fs::read_to_string(&mock.log_path)
                .unwrap()
                .contains("skills/list")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_resume_loads_the_profile_for_an_older_canonical_session() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("profile-resume");
        let home = PathBuf::from(std::env::var_os("CODEX_HOME").unwrap());
        std::fs::write(
            home.join("wechat.config.toml"),
            r#"
model_provider = "wechat"
model = "fixture-model"
[model_providers.wechat]
name = "fixture"
base_url = "https://example.test/v1"
wire_api = "responses"
"#,
        )
        .unwrap();
        let state = Arc::new(test_state("profile-resume").await);
        let session = create_mock_codex_session(&state, "profile-resume").await;
        assert!(session.profile_id.is_none());
        std::fs::create_dir_all(home.join("sessions")).unwrap();
        std::fs::write(
            home.join("sessions")
                .join(format!("rollout-{}.jsonl", session.id)),
            serde_json::to_string(&serde_json::json!({
                "type":"session_meta", "payload":{"id":session.id,
                    "cwd":std::env::temp_dir(), "model_provider":"wechat",
                    "timestamp":"2026-11-15T00:00:00Z"}
            }))
            .unwrap()
                + "\n",
        )
        .unwrap();
        state
            .set_provider_session_ref(&session.id, Some("mock-thread".into()))
            .await;
        let loaded = state.find_session(&session.id).await.unwrap();
        assert_eq!(loaded.profile_id.as_deref(), Some("wechat"));
        let skills = list_agent_skills(
            &std::env::temp_dir(),
            loaded.agent,
            loaded.profile_id.as_deref(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "profile-review");
        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        let detail = state.get_session(&session.id).await.unwrap();
        assert!(matches!(detail.session.status, SessionStatus::Idle));
        assert_eq!(
            detail.session.runtime_session_ref.as_deref(),
            Some("mock-thread")
        );
        let methods = std::fs::read_to_string(&mock.log_path).unwrap();
        assert_eq!(methods.matches("thread/resume\n").count(), 1);
        assert!(!methods.contains("thread/start"));
        assert!(!methods.contains("thread/fork"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_summary_runs_through_the_mock_app_server() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("success");
        let state = Arc::new(test_state("codex-summary-full-chain").await);
        let session = create_mock_codex_session(&state, "summary").await;

        let summary = summarize_with_codex(state, &session, "long assistant response")
            .await
            .expect("Codex summary should complete");

        assert_eq!(summary, "Complete reply with the final tail");
        let methods =
            std::fs::read_to_string(&mock.log_path).expect("mock Codex request log should exist");
        assert_eq!(methods.matches("initialize\n").count(), 1);
        assert_eq!(methods.matches("thread/start\n").count(), 1);
        assert_eq!(methods.matches("turn/start\n").count(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_waits_for_retries_after_message_and_tool_progress() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("retry-then-success");
        let state = Arc::new(test_state("codex-provider-retries").await);
        let session = create_mock_codex_session(&state, "provider-retries").await;

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("the provider must finish its own retries");

        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
        let activities = domain.turns[0]
            .segments
            .iter()
            .flat_map(|segment| &segment.activities)
            .collect::<Vec<_>>();
        for attempt in [1, 2] {
            assert!(activities.iter().any(|activity| {
                activity
                    .title
                    .contains(&format!("[codex:retry] Reconnecting... {attempt}/5"))
            }));
        }
        assert_eq!(
            activities
                .iter()
                .filter(|activity| activity.title.contains("cargo test"))
                .count(),
            1
        );
        wait_for_assistant_message_text(&state, &session.id, "Recovered reply after reconnecting")
            .await
            .expect("the recovered final reply must be retained");
        let methods = std::fs::read_to_string(&mock.log_path).unwrap();
        assert_eq!(methods.matches("turn/start\n").count(), 1);
        assert!(!methods.contains("turn/interrupt\n"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn execution_health_checks_live_provider_and_rejects_stale_recovery() {
        use crate::execution_health::ExecutionPhase;
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("health-live");
        let state = Arc::new(test_state("execution-health-live").await);
        let session = create_mock_codex_session(&state, "health-live").await;
        let turn_id = start_mock_codex_turn(&state, &session, 1).await;
        for _ in 0..100 {
            if state
                .execution_health(&session.id)
                .is_some_and(|health| health.phase == ExecutionPhase::WaitingForTool)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            state.execution_health(&session.id).unwrap().phase,
            ExecutionPhase::WaitingForTool
        );
        for _ in 0..100 {
            if state
                .request_execution_check(&session.id, &turn_id)
                .await
                .unwrap()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        for _ in 0..100 {
            if state
                .execution_health(&session.id)
                .is_some_and(|health| health.last_checked_at.is_some())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let health = state.execution_health(&session.id).unwrap();
        assert_eq!(health.phase, ExecutionPhase::RunningCommand);
        assert!(health.last_checked_at.is_some());
        assert!(health.check_started_at.is_none());
        assert!(
            state
                .request_execution_check(&session.id, "old-turn")
                .await
                .is_err()
        );
        assert!(
            state
                .cancel_turn_if_current(&session.id, Some("old-turn"))
                .await
                .is_err()
        );
        assert!(state.turn_in_flight_for_test(&session.id).await);
        let methods = std::fs::read_to_string(&mock.log_path).unwrap();
        assert!(methods.contains("thread/turns/list\n"));
        assert!(!methods.contains("turn/interrupt\n"));
        state
            .cancel_turn_if_current(&session.id, Some(&turn_id))
            .await
            .unwrap();
        wait_for_turn_completion(&state, &session.id).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn execution_health_probe_timeout_preserves_the_active_turn() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("health-timeout");
        mock.accelerate_watchdog();
        let state = Arc::new(test_state("execution-health-timeout").await);
        let session = create_mock_codex_session(&state, "health-timeout").await;
        let turn_id = start_mock_codex_turn(&state, &session, 1).await;
        for _ in 0..100 {
            if state
                .request_execution_check(&session.id, &turn_id)
                .await
                .unwrap()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut saw_timeout = false;
        for _ in 0..200 {
            if state
                .execution_health(&session.id)
                .is_some_and(|health| health.check_error.as_deref() == Some("timeout"))
            {
                saw_timeout = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            saw_timeout,
            "a missing status response needs a visible timeout"
        );
        assert!(state.turn_in_flight_for_test(&session.id).await);
        let methods = std::fs::read_to_string(&mock.log_path).unwrap();
        assert!(!methods.contains("turn/interrupt\n"));
        state.cancel_turn(&session.id).await.unwrap();
        wait_for_turn_completion(&state, &session.id).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_approval_clears_before_provider_confirmation() {
        let _lock = codex_test_lock().await;
        let _mock = MockCodexEnvironment::new("approval-no-confirmation");
        let state = Arc::new(test_state("approval-no-confirmation").await);
        let session = create_mock_codex_session(&state, "approval-no-confirmation").await;
        start_mock_codex_turn(&state, &session, 1).await;
        let approval = wait_for_pending_approval(&state, &session.id).await;
        state
            .submit_approval(&session.id, &approval.request_id, ApprovalChoice::Accept)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_millis(750), async {
            loop {
                let snapshot = state
                    .domain_session_state(&session.id)
                    .await
                    .unwrap()
                    .unwrap();
                if snapshot.session.pending_approval_id.is_none() {
                    assert_eq!(snapshot.turns[0].status, TurnStatus::Running);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("approval must clear while the provider is still running");
        wait_for_turn_completion(&state, &session.id).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_durable_approval_holds_until_native_confirmation() {
        use crate::session_domain::DecisionStatus;
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("approval-durable");
        let state = Arc::new(test_state("codex-durable-approval").await);
        let session = create_mock_codex_session(&state, "approval-durable").await;
        let turn = start_mock_codex_turn(&state, &session, 1).await;
        let approval = wait_for_pending_approval(&state, &session.id).await;
        let (receipt, created) = state
            .request_domain_approval(
                &session.id,
                &turn,
                &approval.request_id,
                "approve",
                ApprovalChoice::Accept,
            )
            .await
            .unwrap();
        assert!(created);
        assert_eq!(receipt.status, DecisionStatus::Pending);
        assert!(matches!(
            state
                .request_domain_approval(
                    &session.id,
                    &turn,
                    &approval.request_id,
                    "decline",
                    ApprovalChoice::Decline,
                )
                .await,
            Err(crate::session_domain_store::DomainStoreError::Conflict(_))
        ));
        let (_, created) = state
            .request_domain_approval(
                &session.id,
                &turn,
                &approval.request_id,
                "duplicate",
                ApprovalChoice::Accept,
            )
            .await
            .unwrap();
        assert!(!created);
        tokio::time::timeout(Duration::from_secs(4), async {
            while !std::fs::read_to_string(&mock.log_path)
                .unwrap()
                .contains("approval/response\n")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let pending = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            pending.session.pending_approval_id.as_deref(),
            Some(approval.request_id.as_str())
        );
        assert_eq!(
            state
                .domain_command_result(&session.id, "approve")
                .unwrap()
                .unwrap()["status"],
            "pending"
        );
        let marker = mock.log_path.with_extension("log.continue");
        std::fs::write(&marker, []).unwrap();
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        std::fs::remove_file(marker).unwrap();
        for id in ["approve", "duplicate"] {
            assert_eq!(
                state
                    .domain_command_result(&session.id, id)
                    .unwrap()
                    .unwrap()["status"],
                "confirmed"
            );
        }
        assert_eq!(
            std::fs::read_to_string(&mock.log_path)
                .unwrap()
                .matches("approval/response\n")
                .count(),
            1
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_question_accepts_one_answer_and_distinguishes_confirmation_from_expiry() {
        use crate::{models::PiExtensionUiResponseInput, session_domain::DecisionStatus};
        let _lock = codex_test_lock().await;
        for (scenario, expected) in [
            ("question-durable", "confirmed"),
            ("question-unconfirmed", "expired"),
        ] {
            let mock = MockCodexEnvironment::new(scenario);
            let state = Arc::new(test_state(scenario).await);
            let session = create_mock_codex_session(&state, scenario).await;
            let turn = start_mock_codex_turn(&state, &session, 1).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let snapshot = state
                        .domain_session_state(&session.id)
                        .await
                        .unwrap()
                        .unwrap();
                    if snapshot.turns[0]
                        .segments
                        .iter()
                        .flat_map(|segment| &segment.activities)
                        .any(|activity| {
                            activity.kind == crate::session_domain::ActivityKind::Question
                        })
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let response = |value| PiExtensionUiResponseInput {
                cancelled: false,
                value: Some(serde_json::json!({"focus": value})),
            };
            let (receipt, accepted) = state
                .request_domain_answer(
                    &session.id,
                    &turn,
                    "78",
                    "first-answer",
                    response("login tests"),
                )
                .await
                .unwrap();
            assert!(accepted);
            assert_eq!(receipt.status, DecisionStatus::Pending);
            assert!(matches!(
                state
                    .request_domain_answer(
                        &session.id,
                        &turn,
                        "78",
                        "other-answer",
                        response("logout tests"),
                    )
                    .await,
                Err(crate::session_domain_store::DomainStoreError::Conflict(_))
            ));
            let (_, repeated) = state
                .request_domain_answer(
                    &session.id,
                    &turn,
                    "78",
                    "repeat-answer",
                    response("login tests"),
                )
                .await
                .unwrap();
            assert!(!repeated);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !std::fs::read_to_string(&mock.log_path)
                    .unwrap()
                    .contains("question/response\n")
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let pending = state
                .domain_command_result(&session.id, "first-answer")
                .unwrap()
                .unwrap();
            assert_eq!(pending["status"], "pending");
            assert!(pending.get("response").is_none());
            let marker = mock.log_path.with_extension("log.continue");
            std::fs::write(&marker, []).unwrap();
            wait_for_turn_completion(&state, &session.id).await.unwrap();
            std::fs::remove_file(marker).unwrap();
            for id in ["first-answer", "repeat-answer"] {
                assert_eq!(
                    state
                        .domain_command_result(&session.id, id)
                        .unwrap()
                        .unwrap()["status"],
                    expected
                );
            }
            assert_eq!(
                std::fs::read_to_string(&mock.log_path)
                    .unwrap()
                    .matches("question/response\n")
                    .count(),
                1
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_completes_approval_round_trip() {
        let _lock = codex_test_lock().await;
        let _mock = MockCodexEnvironment::new("approval");
        let state = Arc::new(test_state("codex-full-chain-approval").await);
        let session = create_mock_codex_session(&state, "approval").await;

        start_mock_codex_turn(&state, &session, 1).await;
        let approval = wait_for_pending_approval(&state, &session.id).await;
        assert_eq!(approval.command.as_deref(), Some("rm -rf /"));
        state
            .submit_approval(&session.id, &approval.request_id, ApprovalChoice::Accept)
            .await
            .expect("approval should be forwarded to Codex");
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("approved Codex turn should complete");

        let detail = state.get_session(&session.id).await.unwrap();
        assert!(matches!(detail.session.status, SessionStatus::Idle));
        assert!(detail.session.pending_approval.is_none());
        wait_for_assistant_message_text(&state, &session.id, "Approved reply with the final tail")
            .await
            .expect("approved final reply should be preserved");
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
        assert!(domain.session.pending_approval_id.is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_approval_with_turn_request_id_is_not_swallowed() {
        let _lock = codex_test_lock().await;
        let _mock = MockCodexEnvironment::new("approval-id-collision");
        let state = Arc::new(test_state("approval-id-collision").await);
        let session = create_mock_codex_session(&state, "approval-id-collision").await;
        start_mock_codex_turn(&state, &session, 1).await;
        let approval = wait_for_pending_approval(&state, &session.id).await;
        assert_eq!(approval.request_id, "3");
        state
            .submit_approval(&session.id, &approval.request_id, ApprovalChoice::Accept)
            .await
            .unwrap();
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        assert!(
            state
                .get_session(&session.id)
                .await
                .unwrap()
                .session
                .pending_approval
                .is_none()
        );
    }

    #[test]
    fn json_rpc_response_matching_rejects_server_requests() {
        for id in [3, 77] {
            assert!(!is_json_rpc_response_for(
                &serde_json::json!({"id": id, "method": "item/commandExecution/requestApproval", "params": {}}),
                id
            ));
            assert!(!is_json_rpc_response_for(
                &serde_json::json!({"id": id}),
                id
            ));
            assert!(is_json_rpc_response_for(
                &serde_json::json!({"id": id, "result": {}}),
                id
            ));
            assert!(is_json_rpc_response_for(
                &serde_json::json!({"id": id, "error": {"code": -1}}),
                id
            ));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_accepts_late_results_after_repeated_unverified_probes() {
        let _lock = codex_test_lock().await;
        for scenario in [
            "watchdog-no-process-id",
            "watchdog-missing-command",
            "watchdog-probe-errors",
            "watchdog-unanswered-probes",
            "watchdog-unknown-status",
        ] {
            let mock = MockCodexEnvironment::new(scenario);
            mock.accelerate_watchdog();
            let state = Arc::new(test_state(scenario).await);
            let session = create_mock_codex_session(&state, scenario).await;

            start_mock_codex_turn(&state, &session, 1).await;
            wait_for_turn_completion(&state, &session.id)
                .await
                .unwrap_or_else(|error| panic!("{scenario}: {error}"));

            let domain = state
                .domain_session_state(&session.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(domain.turns[0].status, TurnStatus::Completed, "{scenario}");
            assert!(domain.session.active_turn_id.is_none(), "{scenario}");
            wait_for_assistant_message_text(
                &state,
                &session.id,
                "Complete reply with the final tail",
            )
            .await
            .unwrap_or_else(|error| panic!("{scenario}: {error}"));
            let methods = std::fs::read_to_string(&mock.log_path).unwrap();
            assert_eq!(
                methods.matches("thread/turns/list\n").count(),
                4,
                "{scenario}"
            );
            assert!(!methods.contains("turn/interrupt\n"), "{scenario}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_keeps_streamed_final_answer_when_polled_snapshot_is_stale() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("stale-polled-final");
        mock.accelerate_watchdog();
        let state = Arc::new(test_state("codex-stale-polled-final").await);
        let session = create_mock_codex_session(&state, "stale-polled-final").await;

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("stale snapshot completion should settle the turn");

        // The snapshot reports the turn completed while still ending at an
        // earlier unphased progress message. The persisted final reply must stay
        // the final answer that was streamed, not that progress update.
        wait_for_assistant_message_text(&state, &session.id, "final answer from the stream")
            .await
            .expect("final reply should not be truncated to the polled progress message");
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        let final_reply = domain.turns[0]
            .segments
            .iter()
            .filter_map(|segment| segment.message.as_ref())
            .find(|message| message.purpose == crate::session_domain::MessagePurpose::Final)
            .expect("final assistant segment should exist");
        assert_eq!(final_reply.content, "final answer from the stream");
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_keeps_waiting_for_a_silent_response() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("watchdog-silent-response");
        mock.accelerate_watchdog();
        let state = Arc::new(test_state("codex-silent-response").await);
        let session = create_mock_codex_session(&state, "silent-response").await;

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id).await.unwrap();

        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
        wait_for_assistant_message_text(&state, &session.id, "Complete reply with the final tail")
            .await
            .unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_keeps_waiting_after_visible_internal_items_finish() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("watchdog-orphaned-tool");
        mock.accelerate_watchdog();
        let state = Arc::new(test_state("codex-orphaned-tool").await);
        let session = create_mock_codex_session(&state, "orphaned-tool").await;

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("quiet provider turn should accept its late completion");

        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
        let methods = std::fs::read_to_string(&mock.log_path).unwrap();
        assert_eq!(methods.matches("thread/turns/list\n").count(), 6);
        assert!(!methods.contains("turn/interrupt\n"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_keeps_waiting_when_command_disappears_from_turn_snapshots() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("watchdog-stale-command");
        mock.accelerate_watchdog();
        let state = Arc::new(test_state("codex-stale-command").await);
        let session = create_mock_codex_session(&state, "stale-command").await;

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("missing command snapshots must not cancel the turn");

        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
        let methods = std::fs::read_to_string(&mock.log_path).unwrap();
        assert_eq!(methods.matches("thread/turns/list\n").count(), 6);
        assert!(!methods.contains("turn/interrupt\n"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_consumes_followups_without_interrupting_or_starting_another_turn() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("steer");
        let state = Arc::new(test_state("codex-steering").await);
        let session = create_mock_codex_session(&state, "steering").await;
        let turn = start_mock_codex_turn(&state, &session, 1).await;
        wait_for_assistant_message_text(&state, &session.id, "Partial reply before follow-ups")
            .await
            .unwrap();
        for index in 1..=2 {
            let command = crate::session_domain::SteerTurnCommand {
                body_parts: None,
                system_prompt: None,
                command_id: format!("steer-{index}"),
                user_message_id: format!("follow-up-{index}"),
                content: format!("additional instructions {index}"),
                attachments: vec![],
            };
            let result = state
                .steer_domain_turn(&session.id, &turn, &command)
                .await
                .unwrap()
                .unwrap();
            assert!(result.created);
            assert_eq!(result.message.state, EntityState::Pending);
            assert!(
                !state
                    .steer_domain_turn(&session.id, &turn, &command)
                    .await
                    .unwrap()
                    .unwrap()
                    .created
            );
        }
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns.len(), 1);
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
        let messages = domain.turns[0]
            .segments
            .iter()
            .filter_map(|segment| segment.message.as_ref())
            .collect::<Vec<_>>();
        let users = messages
            .iter()
            .filter(|message| message.purpose == crate::session_domain::MessagePurpose::User)
            .collect::<Vec<_>>();
        assert_eq!(users.len(), 2);
        assert!(
            users
                .iter()
                .all(|message| message.state == EntityState::Completed)
        );
        let texts = messages
            .iter()
            .filter(|message| message.purpose != crate::session_domain::MessagePurpose::User)
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            texts,
            [
                "Partial reply before follow-ups",
                "Handled first follow-up",
                "Answer after both follow-ups"
            ]
        );
        let methods = std::fs::read_to_string(&mock.log_path).unwrap();
        assert_eq!(methods.matches("turn/start\n").count(), 1);
        assert_eq!(methods.matches("turn/steer\n").count(), 2);
        assert!(!methods.contains("turn/interrupt"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejected_followup_does_not_fail_the_active_codex_turn() {
        let _lock = codex_test_lock().await;
        let _mock = MockCodexEnvironment::new("steer-rejected");
        let state = Arc::new(test_state("codex-steering-rejected").await);
        let session = create_mock_codex_session(&state, "steering-rejected").await;
        let turn = start_mock_codex_turn(&state, &session, 1).await;
        wait_for_assistant_message_text(&state, &session.id, "Partial reply before follow-ups")
            .await
            .unwrap();
        let command = crate::session_domain::SteerTurnCommand {
            body_parts: None,
            system_prompt: None,
            command_id: "rejected".into(),
            user_message_id: "rejected-input".into(),
            content: "follow-up".into(),
            attachments: vec![],
        };
        state
            .steer_domain_turn(&session.id, &turn, &command)
            .await
            .unwrap()
            .unwrap();
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Completed);
        let input = domain.turns[0]
            .segments
            .iter()
            .filter_map(|segment| segment.message.as_ref())
            .find(|message| message.id == "rejected-input")
            .unwrap();
        assert_eq!(input.state, EntityState::Failed);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_cancel_interrupts_live_domain_turn() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("cancel");
        let state = Arc::new(test_state("codex-full-chain-cancel").await);
        let session = create_mock_codex_session(&state, "cancel").await;

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_assistant_message_text(&state, &session.id, "partial before cancel")
            .await
            .expect("partial reply should stream before cancellation");
        assert!(
            state
                .cancel_turn(&session.id)
                .await
                .expect("cancel should succeed")
        );
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("cancelled worker should be cleaned up");

        let detail = state.get_session(&session.id).await.unwrap();
        assert!(matches!(detail.session.status, SessionStatus::Interrupted));
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Cancelled);
        assert!(domain.session.active_turn_id.is_none());
        let methods =
            std::fs::read_to_string(&mock.log_path).expect("mock Codex request log should exist");
        assert_eq!(methods.matches("turn/interrupt\n").count(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_durable_cancel_waits_for_a_native_terminal_event_or_rejection() {
        use crate::session_domain::CancelStatus;
        let _lock = codex_test_lock().await;
        for (scenario, status) in [
            ("cancel-confirmed", CancelStatus::Cancelled),
            ("cancel-polled", CancelStatus::Cancelled),
            ("cancel-polled-completed", CancelStatus::Completed),
            ("cancel-natural", CancelStatus::Completed),
            ("cancel-rejected", CancelStatus::Rejected),
        ] {
            let mock = MockCodexEnvironment::new(scenario);
            let state = Arc::new(test_state(scenario).await);
            let session = create_mock_codex_session(&state, scenario).await;
            let turn = start_mock_codex_turn(&state, &session, 1).await;
            wait_for_assistant_message_text(&state, &session.id, "partial before cancel")
                .await
                .unwrap();
            let receipt = state
                .request_domain_cancel(&session.id, &turn, "first-stop")
                .await
                .unwrap();
            assert_eq!(receipt.status, CancelStatus::Pending);
            if status != CancelStatus::Rejected {
                let joined = state
                    .request_domain_cancel(&session.id, &turn, "second-stop")
                    .await
                    .unwrap();
                assert_eq!(joined.status, CancelStatus::Pending);
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let receipt = state
                        .domain_command_result(&session.id, "first-stop")
                        .unwrap()
                        .unwrap();
                    let delivered = std::fs::read_to_string(&mock.log_path)
                        .unwrap()
                        .contains("turn/interrupt\n");
                    if delivered
                        && (status != CancelStatus::Rejected || receipt["status"] == "rejected")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("native interrupt request");
            let snapshot = state
                .domain_session_state(&session.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                snapshot.session.active_turn_id.as_deref(),
                Some(turn.as_str())
            );
            assert_eq!(snapshot.turns[0].status, TurnStatus::Running);
            let marker = mock.log_path.with_extension("log.continue");
            std::fs::write(&marker, []).unwrap();
            if scenario.starts_with("cancel-polled") {
                assert!(
                    state
                        .request_execution_check(&session.id, &turn)
                        .await
                        .unwrap()
                );
            }
            wait_for_turn_completion(&state, &session.id).await.unwrap();
            std::fs::remove_file(marker).unwrap();
            let saved = state
                .request_domain_cancel(&session.id, &turn, "first-stop")
                .await
                .unwrap();
            assert_eq!(saved.status, status);
            assert_eq!(
                std::fs::read_to_string(&mock.log_path)
                    .unwrap()
                    .matches("turn/interrupt\n")
                    .count(),
                1
            );
            let snapshot = state
                .domain_session_state(&session.id)
                .await
                .unwrap()
                .unwrap();
            assert!(snapshot.session.active_turn_id.is_none());
            assert_eq!(
                snapshot.turns[0].status,
                if status == CancelStatus::Cancelled {
                    TurnStatus::Cancelled
                } else {
                    TurnStatus::Completed
                }
            );
            if scenario == "cancel-polled-completed" {
                assert!(
                    snapshot.turns[0]
                        .segments
                        .iter()
                        .filter_map(|segment| segment.message.as_ref())
                        .any(|message| message.content == "final answer from the snapshot")
                );
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_lists_native_background_terminals_without_holding_the_turn_open() {
        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("background-status");
        let state = Arc::new(test_state("codex-background-status").await);
        let session = create_mock_codex_session(&state, "background-status").await;
        start_mock_codex_turn(&state, &session, 1).await;

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if state.background_process_counts().await.get(&session.id) == Some(&1) {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("native terminal should be tracked for the owning session");

        std::fs::write(mock.log_path.with_extension("log.continue"), "").unwrap();
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        assert!(
            !state
                .background_process_counts()
                .await
                .contains_key(&session.id)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_stops_only_the_selected_background_terminal() {
        use axum::{
            Json,
            body::to_bytes,
            extract::{Path, Query, State},
            http::HeaderMap,
            response::IntoResponse,
        };

        let _lock = codex_test_lock().await;
        let mock = MockCodexEnvironment::new("background-stop");
        let mut state = test_state("codex-background-stop").await;
        state.desktop_access_hash = Some(omni_relay_connector::util::hash("test-token"));
        let state = Arc::new(state);
        let session = create_mock_codex_session(&state, "background-stop").await;
        start_mock_codex_turn(&state, &session, 1).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while state.background_process_counts().await.get(&session.id) != Some(&1) {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();

        let mut headers = HeaderMap::new();
        headers.insert("x-omni-local-verified", "1".parse().unwrap());
        headers.insert("x-omni-code-client-id", "test-client".parse().unwrap());
        headers.insert("authorization", "Bearer test-token".parse().unwrap());
        let response = crate::session_status::get_session(
            Path(session.id.clone()),
            Query(serde_json::from_value(serde_json::json!({})).unwrap()),
            headers.clone(),
            State(state.clone()),
        )
        .await
        .unwrap()
        .into_response();
        let payload: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        let task = &payload["data"]["background_tasks"][0];
        assert_eq!(task["can_stop"], true);
        let stop = |id: Value| {
            crate::session_status::stop_process(
                Path(session.id.clone()),
                State(state.clone()),
                headers.clone(),
                Json(serde_json::from_value(serde_json::json!({ "task_id": id })).unwrap()),
            )
        };
        assert!(stop(serde_json::json!("terminal-1")).await.is_err());
        assert!(stop(task["id"].clone()).await.unwrap().is_success());
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        let log = std::fs::read_to_string(&mock.log_path).unwrap();
        assert_eq!(
            log.matches("thread/backgroundTerminals/terminate\n")
                .count(),
            1
        );
        assert!(!log.contains("turn/interrupt"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_tool_only_turn_finishes_without_a_final_reply() {
        let _lock = codex_test_lock().await;
        let _mock = MockCodexEnvironment::new("tool-only");
        let state = Arc::new(test_state("tool-only").await);
        let session = create_mock_codex_session(&state, "tool-only").await;
        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_turn_completion(&state, &session.id).await.unwrap();
        let snapshot = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.turns[0].status, TurnStatus::Completed);
        assert!(snapshot.turns[0].final_assistant_message_id.is_none());
        assert!(
            snapshot.turns[0]
                .segments
                .iter()
                .any(|segment| !segment.activities.is_empty())
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_provider_failure_fails_domain_turn_and_releases_runtime() {
        let _lock = codex_test_lock().await;
        let _mock = MockCodexEnvironment::new("failure");
        let state = Arc::new(test_state("codex-full-chain-failure").await);
        let session = create_mock_codex_session(&state, "failure").await;

        start_mock_codex_turn(&state, &session, 1).await;
        wait_for_session_status(&state, &session.id, SessionStatus::Failed)
            .await
            .expect("provider failure should reach the session");
        wait_for_turn_completion(&state, &session.id)
            .await
            .expect("failed worker should be cleaned up");

        let detail = state.get_session(&session.id).await.unwrap();
        assert!(
            detail
                .session
                .last_message_preview
                .as_deref()
                .is_some_and(|message| message.contains("mock provider failed"))
        );
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(domain.turns[0].status, TurnStatus::Failed);
        assert_eq!(domain.turns[0].user_message.state, EntityState::Failed);
        assert!(domain.session.active_turn_id.is_none());
    }

    #[test]
    fn opencode_streaming_state_parses_session_text_tools_and_errors() {
        let mut state = OpenCodeStreamingState::default();

        match state
            .ingest_line(
                r#"{"type":"step_start","timestamp":1767036059338,"sessionID":"ses_123","part":{"type":"step-start"}}"#,
            )
            .expect("valid step start")
        {
            OpenCodeStreamEvent::Session(session_id) => assert_eq!(session_id, "ses_123"),
            _ => panic!("expected session event"),
        }

        match state
            .ingest_line(
                r#"{"type":"text","timestamp":1767036064268,"sessionID":"ses_123","part":{"type":"text","text":"hello"}}"#,
            )
            .expect("valid text")
        {
            OpenCodeStreamEvent::Content(text) => assert_eq!(text, "hello"),
            _ => panic!("expected text content"),
        }

        match state
            .ingest_line(
                r#"{"type":"tool_use","timestamp":1767036064269,"sessionID":"ses_123","part":{"tool":"bash","status":"completed","input":{"command":"cargo test"}}}"#,
            )
            .expect("valid tool use")
        {
            OpenCodeStreamEvent::Status(status) => assert!(status.contains("cargo test")),
            _ => panic!("expected tool status"),
        }

        match state
            .ingest_line(
                r#"{"type":"step_finish","timestamp":1767036064273,"sessionID":"ses_123","part":{"type":"step-finish","reason":"stop"}}"#,
            )
            .expect("valid step finish")
        {
            OpenCodeStreamEvent::None => {}
            _ => panic!("expected no content on final step"),
        }
        assert_eq!(state.finish_text().as_deref(), Some("hello"));

        match state
            .ingest_line(
                r#"{"type":"error","timestamp":1767036065000,"sessionID":"ses_123","error":{"name":"APIError","data":{"message":"rate limited"}}}"#,
            )
            .expect("valid error")
        {
            OpenCodeStreamEvent::Error(message) => assert!(message.contains("rate limited")),
            _ => panic!("expected error event"),
        }

        assert_eq!(
            render_opencode_event_status(
                "message.part.updated",
                &serde_json::json!({
                    "part": {
                        "type": "tool",
                        "tool": "bash",
                        "state": {
                            "status": "running",
                            "input": { "command": "cargo check" }
                        }
                    }
                })
            )
            .as_deref(),
            Some("[opencode:bash:running] cargo check")
        );
        let patch_diff = opencode_patch_diff(
            &serde_json::json!({
                "part": {
                    "id": "part-patch",
                    "type": "patch",
                    "hash": "snapshot-hash",
                    "files": ["src/main.rs", "Cargo.toml"]
                }
            }),
            "session-1",
            "user-1",
        )
        .expect("OpenCode patch part should produce a diff event");
        assert_eq!(patch_diff.session_id, "session-1");
        assert_eq!(patch_diff.conversation_turn_id.as_deref(), Some("user-1"));
        assert_eq!(patch_diff.files, ["src/main.rs", "Cargo.toml"]);
        assert!(
            opencode_patch_diff(
                &serde_json::json!({ "part": { "type": "tool", "files": ["src/main.rs"] } }),
                "session-1",
                "user-1",
            )
            .is_none()
        );
        assert!(
            opencode_delta_activity(&serde_json::json!({
                "partID": "part-1",
                "field": "state",
                "delta": ""
            }))
            .is_none(),
            "an empty delta must not replace the title from the full part snapshot"
        );
        let delta_activity = opencode_delta_activity(&serde_json::json!({
            "partID": "part-1",
            "field": "state",
            "delta": "running tests"
        }))
        .expect("non-empty tool delta should produce an activity update");
        assert_eq!(
            delta_activity.correlation_key.as_deref(),
            Some("opencode:part:part-1")
        );

        assert_eq!(
            render_opencode_event_status(
                "permission.asked",
                &serde_json::json!({
                    "permission": "bash",
                    "metadata": { "command": "git status" }
                })
            )
            .as_deref(),
            Some("[opencode:permission:asked] bash: git status")
        );

        assert_eq!(
            render_opencode_event_status("unknown.event", &serde_json::json!({})).as_deref(),
            Some("[debug:opencode:event] unhandled type=unknown.event")
        );
    }

    #[test]
    fn opencode_messages_render_tool_only_history_parts() {
        let messages = opencode_messages_from_value(
            "ses_123",
            &serde_json::json!([
                {
                    "info": {
                        "id": "msg_tool",
                        "role": "assistant",
                        "time": { "created": 1767036064268_i64 }
                    },
                    "parts": [
                        { "type": "step-start" },
                        {
                            "type": "tool",
                            "tool": "bash",
                            "state": {
                                "status": "completed",
                                "input": { "command": "cargo test" }
                            }
                        },
                        { "type": "step-finish" }
                    ]
                }
            ]),
        );

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].role, MessageRole::Assistant);
        assert_eq!(
            messages[0].content,
            "[opencode] step started\n[opencode:bash:completed] cargo test\n[opencode] step finished"
        );
    }

    #[test]
    fn opencode_recovers_only_the_correlated_terminal_reply() {
        let mut history = serde_json::json!([
            {"info":{"role":"assistant","parentID":"old","finish":"stop","time":{"completed":1}},
             "parts":[{"type":"text","text":"old reply"}]},
            {"info":{"role":"assistant","parentID":"wanted","finish":"tool-calls","time":{"completed":2}},
             "parts":[{"type":"text","text":"before tool"}]},
            {"info":{"role":"assistant","parentID":"unrelated","finish":"stop","time":{"completed":3}},
             "parts":[{"type":"text","text":"unrelated reply"}]}
        ]);
        assert_eq!(
            opencode_turn_reply(&history, "wanted"),
            OpenCodeTurnReply::Pending
        );
        assert_eq!(
            opencode_turn_reply(&history, "absent"),
            OpenCodeTurnReply::Pending
        );
        let selected = &mut history[1];
        selected["info"]["finish"] = serde_json::json!("stop");
        assert_eq!(
            opencode_turn_reply(&history, "wanted"),
            OpenCodeTurnReply::Completed {
                text: "before tool".into(),
                tools: vec![],
            }
        );
        let tool = serde_json::json!({"id":"tool-1", "type":"tool", "tool":"test", "state":{"status":"completed"}});
        history[1]["parts"] = serde_json::json!([tool]);
        assert_eq!(
            opencode_turn_reply(&history, "wanted"),
            OpenCodeTurnReply::Completed {
                text: String::new(),
                tools: vec![tool.clone()],
            }
        );
        history[1]["info"]["error"] = serde_json::json!({"data":{"message":"execution failed"}});
        assert_eq!(
            opencode_turn_reply(&history, "wanted"),
            OpenCodeTurnReply::Failed {
                reason: "execution failed".into(),
                tools: vec![tool],
            }
        );
    }

    #[test]
    fn opencode_native_history_requires_the_input_in_the_original_session() {
        let root = std::env::temp_dir().join(format!("opencode-history-{}", uuid::Uuid::new_v4()));
        let connection = rusqlite::Connection::open(&root).unwrap();
        connection.execute_batch(
            r#"CREATE TABLE message(id TEXT, session_id TEXT, time_created INTEGER, data TEXT);
               CREATE TABLE part(id TEXT, session_id TEXT, message_id TEXT, time_created INTEGER, data TEXT);
               INSERT INTO message VALUES
                    ('prompt', 'other-session', 1, '{"role":"user"}'),
                    ('reply', 'wanted-session', 2, '{"role":"assistant","parentID":"prompt",
                     "finish":"stop","time":{"created":2,"completed":3}}');
               INSERT INTO part VALUES
                    ('body', 'wanted-session', 'reply', 2, '{"type":"text","text":"answer"}');"#,
        ).unwrap();
        let recover = || opencode_handoff_outcome(&root, "wanted-session", "prompt");
        assert_eq!(recover().unwrap(), OpenCodeTurnReply::Pending);
        connection
            .execute_batch(
                r#"UPDATE message SET session_id = 'wanted-session' WHERE id = 'prompt';
               INSERT INTO message VALUES ('invalid', 'wanted-session', 3, '{bad');"#,
            )
            .unwrap();
        assert!(recover().is_err());
        connection
            .execute("DELETE FROM message WHERE id = 'invalid'", [])
            .unwrap();
        assert_eq!(
            recover().unwrap(),
            OpenCodeTurnReply::Completed {
                text: "answer".into(),
                tools: vec![],
            }
        );
        drop(connection);
        std::fs::remove_file(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn opencode_http_recovers_current_turn_after_event_stream_loss() {
        use crate::{execution_health::ExecutionPhase, session_domain::TurnStatus};
        let case = match std::env::var("OMNI_TEST_OPENCODE_HANDOFF") {
            Ok(case) => case,
            Err(_) => {
                use std::os::unix::fs::PermissionsExt;
                let root =
                    std::env::temp_dir().join(format!("opencode-handoff-{}", uuid::Uuid::new_v4()));
                std::fs::create_dir_all(&root).unwrap();
                let binary = root.join("opencode");
                std::fs::write(
                    &binary,
                    include_str!("../tests/fixtures/opencode_handoff.py"),
                )
                .unwrap();
                std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
                for case in ["partial", "tool-only", "old-only", "non-sse", "question"] {
                    let output = tokio::time::timeout(Duration::from_secs(45), Command::new(std::env::current_exe().unwrap())
                        .args(["--exact", "adapter::tests::opencode_http_recovers_current_turn_after_event_stream_loss", "--nocapture"])
                        .env("OMNI_TEST_OPENCODE_HANDOFF", case)
                        .env("OMNI_CODE_OPENCODE_BIN", &binary)
                        .kill_on_drop(true)
                        .output()).await.unwrap().unwrap();
                    assert!(
                        output.status.success(),
                        "{case}: {}\n{}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                std::fs::remove_dir_all(root).unwrap();
                return;
            }
        };
        let state = Arc::new(test_state(&format!("opencode-handoff-{case}")).await);
        let project = state
            .create_project(crate::models::CreateProjectInput {
                name: "OpenCode simulated handoff".into(),
                root_path: std::env::temp_dir().to_string_lossy().into_owned(),
            })
            .await;
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: format!("opencode-handoff-{case}"),
                project_id: project.id,
                title: None,
                agent: AgentKind::OpenCode,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        state
            .set_provider_session_ref(&session.id, Some("ses_test".into()))
            .await;
        let command = durable_mock_command();
        state
            .accept_domain_turn(&session.id, &command, None, None)
            .await
            .unwrap();
        assert!(state.dispatch_accepted_turn(Some(&command.turn_id)).await);
        if case == "question" {
            let request = wait_for_agent_question(&state, &session.id).await;
            assert_eq!(request.payload["questions"][0]["multiple"], true);
            assert_eq!(request.payload["questions"][0]["isOther"], false);
            state
                .resolve_pi_extension_ui(
                    &session.id,
                    &request.request_id,
                    PiExtensionUiResponseInput {
                        value: Some(serde_json::json!({"0": ["Unit", "Widget"]})),
                        cancelled: false,
                    },
                )
                .await
                .unwrap();
        }
        let turn = tokio::time::timeout(Duration::from_secs(25), async {
            loop {
                let (_, turn) = state
                    .domain_event_snapshot(&session.id, Some(&command.turn_id))
                    .unwrap()
                    .unwrap();
                let turn = turn.unwrap();
                if turn.status.is_terminal()
                    || turn
                        .execution
                        .as_ref()
                        .is_some_and(|health| health.phase == ExecutionPhase::Unconfirmed)
                {
                    break turn;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let texts: Vec<_> = turn
            .segments
            .iter()
            .filter_map(|part| part.message.as_ref())
            .map(|message| message.content.as_str())
            .collect();
        match case.as_str() {
            "question" => {
                assert_eq!(turn.status, TurnStatus::Completed);
                assert_eq!(texts, ["Selected both test suites"]);
            }
            "partial" => {
                assert_eq!(turn.status, TurnStatus::Completed);
                assert_eq!(texts, ["first part and final tail"]);
            }
            "tool-only" => {
                assert_eq!(turn.status, TurnStatus::Completed);
                assert!(texts.is_empty());
                assert!(
                    turn.segments
                        .iter()
                        .flat_map(|segment| &segment.activities)
                        .any(|activity| activity.kind == ActivityKind::ToolResult)
                );
            }
            "old-only" => {
                assert_eq!(turn.execution.unwrap().phase, ExecutionPhase::Unconfirmed);
                assert!(texts.is_empty());
            }
            "non-sse" => {
                assert_eq!(turn.status, TurnStatus::Failed);
                assert!(
                    turn.terminal_error
                        .as_deref()
                        .unwrap_or_default()
                        .contains("requires the OpenCode v1 API")
                );
                assert!(texts.is_empty());
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn opencode_messages_keep_text_around_status_parts() {
        let messages = opencode_messages_from_value(
            "ses_123",
            &serde_json::json!([
                {
                    "info": {
                        "id": "msg_mixed",
                        "role": "assistant",
                        "time": { "created": 1767036064268_i64 }
                    },
                    "parts": [
                        { "type": "text", "text": "hello " },
                        { "type": "text", "text": "world" },
                        { "type": "step-finish" }
                    ]
                }
            ]),
        );

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].content, "hello world\n[opencode] step finished");
    }

    #[test]
    fn opencode_db_path_candidates_include_platform_defaults() {
        let explicit = PathBuf::from("/custom/opencode-data");
        let xdg = PathBuf::from("/xdg-data");
        let home = PathBuf::from("/home/alice");

        let unix = opencode_db_path_candidates_from_values(
            vec![explicit.clone()],
            Some(xdg.clone()),
            Some(home.clone()),
            None,
            None,
            OpenCodeDbPlatform::Unix,
        );
        assert_eq!(unix[0], explicit.join("opencode.db"));
        assert!(unix.contains(&xdg.join("opencode/opencode.db")));
        assert!(unix.contains(&home.join(".local/share/opencode/opencode.db")));
        assert!(unix.contains(&home.join(".opencode/opencode.db")));

        let macos = opencode_db_path_candidates_from_values(
            Vec::new(),
            None,
            Some(home.clone()),
            None,
            None,
            OpenCodeDbPlatform::Macos,
        );
        assert!(macos.contains(&home.join("Library/Application Support/opencode/opencode.db")));

        let windows = opencode_db_path_candidates_from_values(
            Vec::new(),
            None,
            Some(PathBuf::from("C:/Users/Alice")),
            Some(PathBuf::from("C:/Users/Alice/AppData/Local")),
            Some(PathBuf::from("C:/Users/Alice/AppData/Roaming")),
            OpenCodeDbPlatform::Windows,
        );
        assert!(windows.contains(&PathBuf::from(
            "C:/Users/Alice/AppData/Local/opencode/opencode.db"
        )));
        assert!(windows.contains(&PathBuf::from(
            "C:/Users/Alice/AppData/Roaming/opencode/opencode.db"
        )));
    }

    #[test]
    fn opencode_revision_tracks_persisted_writes_without_reader_lock_changes() {
        let root =
            std::env::temp_dir().join(format!("omni-opencode-revision-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("opencode.db");
        std::fs::write(&path, "database").unwrap();
        let initial = file_fingerprint_for_opencode_db(&path).unwrap();
        std::fs::write(root.join("opencode.db-shm"), "reader lock").unwrap();
        assert_eq!(file_fingerprint_for_opencode_db(&path), Some(initial));
        let wal = root.join("opencode.db-wal");
        std::fs::write(&wal, "persisted write").unwrap();
        assert_ne!(file_fingerprint_for_opencode_db(&path), Some(initial));
        let written = file_fingerprint_for_opencode_db(&path).unwrap();
        let modified = std::fs::metadata(&wal).unwrap().modified().unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&wal)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified + Duration::from_nanos(100)))
            .unwrap();
        assert_ne!(file_fingerprint_for_opencode_db(&path), Some(written));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn opencode_v2_catalog_reads_empty_and_populated_databases() {
        let root = std::env::temp_dir().join(format!("omni-opencode-v2-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("opencode.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE session_v2 (id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT, time_updated INTEGER NOT NULL, time_archived INTEGER);").unwrap();
        let empty = load_opencode_archive_from_db(&path).unwrap();
        assert!(empty.sessions.is_empty());
        assert!(empty.projects.is_empty());
        conn.execute_batch(
            "INSERT INTO session_v2 VALUES ('named', '/tmp/project', 'New schema session', 2000, NULL);
             INSERT INTO session_v2 VALUES ('untitled', '/tmp/project', NULL, 1000, NULL);
             INSERT INTO session_v2 VALUES ('archived', '/tmp/project', 'Archived', 3000, 4000);"
        ).unwrap();
        let loaded = load_opencode_archive_from_db(&path).unwrap();
        assert_eq!(loaded.sessions.len(), 2);
        assert_eq!(loaded.sessions["named"].title, "New schema session");
        assert_eq!(loaded.sessions["untitled"].title, "opencode session");
        assert_eq!(loaded.projects.len(), 1);
        assert_eq!(loaded.projects.values().next().unwrap().session_count, 2);
        drop(conn);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn opencode_db_archive_lists_sessions_and_messages() {
        let db_path = std::env::temp_dir().join(format!(
            "omni-code-bridge-opencode-{}.db",
            uuid::Uuid::new_v4()
        ));
        {
            let conn = rusqlite::Connection::open(&db_path).expect("db should open");
            conn.execute_batch(
                r#"
                CREATE TABLE session (
                    id text PRIMARY KEY,
                    project_id text NOT NULL,
                    directory text NOT NULL,
                    title text NOT NULL,
                    time_updated integer NOT NULL,
                    time_archived integer
                );
                CREATE TABLE message (
                    id text PRIMARY KEY,
                    session_id text NOT NULL,
                    time_created integer NOT NULL,
                    data text NOT NULL
                );
                CREATE TABLE part (
                    id text PRIMARY KEY,
                    message_id text NOT NULL,
                    session_id text NOT NULL,
                    time_created integer NOT NULL,
                    data text NOT NULL
                );
                INSERT INTO session (id, project_id, directory, title, time_updated, time_archived)
                VALUES ('ses_local', 'project-local', '/tmp/opencode-project', 'Local OpenCode', 1767036064268, NULL);
                INSERT INTO message (id, session_id, time_created, data)
                VALUES
                    ('msg_user', 'ses_local', 1767036064268, '{"role":"user","time":{"created":1767036064268}}'),
                    ('msg_assistant', 'ses_local', 1767036065268, '{"role":"assistant","time":{"created":1767036065268}}');
                INSERT INTO part (id, message_id, session_id, time_created, data)
                VALUES
                    ('part_user_text', 'msg_user', 'ses_local', 1767036064268, '{"type":"text","text":"hello"}'),
                    ('part_assistant_step', 'msg_assistant', 'ses_local', 1767036065268, '{"type":"step-start"}'),
                    ('part_assistant_tool', 'msg_assistant', 'ses_local', 1767036065269, '{"type":"tool","tool":"bash","state":{"status":"completed","input":{"command":"cargo test"}}}');
                "#,
            )
            .expect("schema should be created");
        }

        let archive = load_opencode_archive_from_db(&db_path).expect("archive should load");
        assert!(archive.sessions.contains_key("ses_local"));
        assert_eq!(archive.projects.len(), 1);

        let messages =
            load_opencode_messages_from_db(&db_path, "ses_local").expect("messages should load");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content, "hello");
        assert_eq!(
            messages[1].content,
            "[opencode] step started\n[opencode:bash:completed] cargo test"
        );

        let _ = std::fs::remove_file(db_path);
    }

    #[test]
    fn acp_notification_parses_agent_message_chunks() {
        let params = serde_json::json!({
            "type": "AgentMessageChunk",
            "chunk": {
                "text": "hello"
            }
        });

        assert_eq!(extract_acp_message_chunk(&params).as_deref(), Some("hello"));

        let session_update = serde_json::json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {
                "type": "text",
                "text": "world"
            }
        });
        assert_eq!(
            extract_acp_message_chunk(&session_update).as_deref(),
            Some("world")
        );
    }

    #[test]
    fn acp_notification_renders_tool_status_and_turn_end() {
        assert_eq!(
            acp_activity_correlation_key(&serde_json::json!({
                "type": "ToolCall",
                "toolCall": { "id": "call-1", "toolName": "execute_command" }
            }))
            .as_deref(),
            Some("acp:update:call-1")
        );
        assert_eq!(
            render_acp_notification_status(&serde_json::json!({
                "type": "ToolCall",
                "toolCall": {
                    "toolName": "execute_command"
                }
            }))
            .as_deref(),
            Some("[acp:execute_command] started")
        );
        assert_eq!(
            render_acp_notification_status(&serde_json::json!({
                "type": "TurnEnd",
                "status": "completed"
            }))
            .as_deref(),
            Some("[acp] turn completed")
        );
        assert_eq!(
            render_acp_notification_status(&serde_json::json!({
                "sessionUpdate": "tool_call",
                "title": "Running: pwd"
            }))
            .as_deref(),
            Some("[acp:Running: pwd] started")
        );
        assert!(acp_turn_end(&serde_json::json!({
            "sessionUpdate": "completed"
        })));
    }

    #[test]
    fn kiro_acp_permission_request_maps_command_approval() {
        let request = acp_permission_request_to_approval(
            "permission-1",
            &serde_json::json!({
            "toolCall": {
                "toolName": "execute_command",
                "arguments": {
                    "command": "cargo test"
                }
            }
            }),
        );

        assert_eq!(request.request_id, "permission-1");
        assert_eq!(request.command.as_deref(), Some("cargo test"));
        assert!(matches!(request.kind, ApprovalKind::ExecCommand));
        assert!(request.allow_accept_for_session);
    }

    #[test]
    fn kiro_acp_permission_result_maps_user_choices() {
        assert_eq!(
            acp_permission_result_json(&ApprovalChoice::Accept)["outcome"]["outcome"],
            "selected"
        );
        assert_eq!(
            acp_permission_result_json(&ApprovalChoice::Accept)["outcome"]["optionId"],
            "allow_once"
        );
        assert_eq!(
            acp_permission_result_json(&ApprovalChoice::AcceptForSession)["outcome"]["outcome"],
            "selected"
        );
        assert_eq!(
            acp_permission_result_json(&ApprovalChoice::AcceptForSession)["outcome"]["optionId"],
            "allow_always"
        );
        assert_eq!(
            acp_permission_result_json(&ApprovalChoice::Decline)["outcome"]["outcome"],
            "selected"
        );
        assert_eq!(
            acp_permission_result_json(&ApprovalChoice::Decline)["outcome"]["optionId"],
            "reject_once"
        );
        assert_eq!(
            acp_permission_result_json(&ApprovalChoice::Cancel)["outcome"]["outcome"],
            "cancelled"
        );
    }

    #[test]
    fn kiro_runtime_exit_error_adds_login_hint() {
        let message = format_acp_runtime_exit_error(
            "initialize",
            1,
            "1",
            "error: You are not logged in, please log in with kiro-cli login",
        );
        assert!(message.contains("exited before responding to initialize"));
        assert!(message.contains("Run `kiro-cli login` and try again."));
    }

    #[tokio::test]
    async fn acp_readiness_message_reports_not_logged_in() {
        let message = acp_readiness_message_for_command_with_args(
            Path::new("/bin/sh"),
            &["-c", "printf \"Not logged in\\n\"; exit 1"],
        )
        .await
        .expect("mock readiness should return a message");
        assert!(message.contains("not ready"));
        assert!(message.contains("Not logged in"));
    }

    #[tokio::test]
    async fn acp_readiness_message_times_out() {
        let message =
            acp_readiness_message_for_command_with_args(Path::new("/bin/sh"), &["-c", "sleep 10"])
                .await
                .expect("timeout readiness should return a message");
        assert!(message.contains("timed out"));
    }
}


/// Resolve the bundled Pi transcript file for a Bridge or native session id.
fn pi_transcript_file(id: &str) -> Option<PathBuf> {
    let dir = std::env::var_os("OMNI_PI_SESSION_DIR")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .map(|home| home.join(".omni-code/pi-sessions"))
        })
        .unwrap_or_else(|| std::env::temp_dir().join("omni-code-pi-sessions"));
    let safe = id
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' { ch } else { '-' })
        .collect::<String>();
    if safe.is_empty() {
        return None;
    }
    let path = dir.join(format!("{safe}.jsonl"));
    path.is_file().then_some(path)
}

/// Read the Pi JSONL transcript written by the official CLI. Only user and
/// assistant text blocks are projected; tool traffic stays in activity events.
fn read_pi_transcript(id: &str) -> Option<Vec<ChatMessage>> {
    let path = pi_transcript_file(id)?;
    let contents = std::fs::read_to_string(path).ok()?;
    let mut messages = Vec::new();
    for line in contents.lines() {
        let Ok(entry) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if entry.get("type").and_then(serde_json::Value::as_str) != Some("message") {
            continue;
        }
        let message = entry.get("message").unwrap_or(&serde_json::Value::Null);
        let role = match message.get("role").and_then(serde_json::Value::as_str) {
            Some("user") => crate::models::MessageRole::User,
            Some("assistant") => crate::models::MessageRole::Assistant,
            _ => continue,
        };
        let content = message
            .get("content")
            .and_then(serde_json::Value::as_array)
            .map(|blocks| {
                blocks
                    .iter()
                    .filter_map(|block| {
                        if block.get("type").and_then(serde_json::Value::as_str) == Some("text") {
                            block
                                .get("text")
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_owned)
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("")
            })
            .unwrap_or_default();
        if content.trim().is_empty() {
            continue;
        }
        let created_at = message
            .get("timestamp")
            .and_then(serde_json::Value::as_i64)
            .and_then(chrono::DateTime::from_timestamp_millis)
            .or_else(|| {
                entry
                    .get("timestamp")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                    .map(|value| value.with_timezone(&chrono::Utc))
            })
            .unwrap_or_else(chrono::Utc::now);
        messages.push(ChatMessage {
            assistant_phase: None,
            id: format!(
                "pi-{}",
                entry
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("message")
            ),
            session_id: id.to_string(),
            role,
            content,
            created_at,
        });
    }
    (!messages.is_empty()).then_some(messages)
}

const ADAPTER_CONTRACT: &str = "omni-agent-adapter/1";
const ADAPTER_CALL_TIMEOUT: Duration = Duration::from_secs(30);
const ADAPTER_EVENT_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
const ADAPTER_CANCEL_GRACE: Duration = Duration::from_secs(8);
const ADAPTER_APPROVAL_TIMEOUT: Duration = Duration::from_secs(600);

struct AdapterProvider {
    kind: AgentKind,
    fallback: Option<Arc<dyn AgentProvider>>,
    settings: Option<Arc<crate::bridge_settings::BridgeSettingsStore>>,
}

enum AdapterRoute {
    Adapter(String),
    Legacy,
    Unavailable,
}

impl AdapterProvider {
    fn new(
        kind: AgentKind,
        fallback: Option<Arc<dyn AgentProvider>>,
        settings: Option<Arc<crate::bridge_settings::BridgeSettingsStore>>,
    ) -> Self {
        Self {
            kind,
            fallback,
            settings,
        }
    }

    async fn adapter_plugin_for_session(
        &self,
        state: &AppState,
        session: &SessionSummary,
    ) -> Result<AdapterRoute, String> {
        if cfg!(test) && self.kind == AgentKind::Pi && self.fallback.is_some() {
            // Unit tests still exercise the legacy Pi runtime directly.
            return Ok(AdapterRoute::Legacy);
        }
        if let Some(id) = state
            .session_runtime_plugin_id(&session.id)
            .map_err(|error| error.to_string())?
        {
            let settings = match &self.settings {
                Some(settings) => settings.get().await,
                None => state.bridge_settings().await,
            };
            if crate::agent_runtime_plugins::legacy_native_plugin_kind(&settings, &id)
                == Some(self.kind)
            {
                return Ok(AdapterRoute::Legacy);
            }
            return Ok(AdapterRoute::Adapter(id));
        }
        let Some(id) = crate::agent_runtime_plugins::native_id(self.kind) else {
            return Ok(AdapterRoute::Unavailable);
        };
        let settings = match &self.settings {
            Some(settings) => settings.get().await,
            None => state.bridge_settings().await,
        };
        if crate::agent_runtime_plugins::adapter_runtime(&settings, id).is_ok() {
            Ok(AdapterRoute::Adapter(id.to_string()))
        } else if cfg!(test) {
            // Unit tests still exercise the legacy providers directly when a
            // session has no explicit runtime binding.
            Ok(AdapterRoute::Legacy)
        } else {
            Ok(AdapterRoute::Unavailable)
        }
    }
}

#[async_trait]
impl AgentProvider for AdapterProvider {
    async fn catalog_revision(&self) -> Option<u64> {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.catalog_revision().await,
            None => None,
        }
    }

    async fn list_projects(&self) -> HashMap<String, ProjectSummary> {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.list_projects().await,
            None => HashMap::new(),
        }
    }

    async fn list_sessions(&self) -> HashMap<String, SessionSummary> {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.list_sessions().await,
            None => HashMap::new(),
        }
    }

    async fn list_sessions_with_titles(
        &self,
    ) -> (HashMap<String, SessionSummary>, HashMap<String, String>) {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.list_sessions_with_titles().await,
            None => (HashMap::new(), HashMap::new()),
        }
    }

    async fn list_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.list_messages(session_id).await,
            None if self.kind == AgentKind::Pi => read_pi_transcript(session_id),
            None => None,
        }
    }

    async fn message_revision(&self, session_id: &str) -> Option<String> {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.message_revision(session_id).await,
            None if self.kind == AgentKind::Pi => pi_transcript_file(session_id)
                .and_then(|path| crate::session_store::file_fingerprint(&path))
                .map(|value| format!("pi:{value}")),
            None => None,
        }
    }

    async fn default_runtime_ref(&self, session_id: &str) -> Option<String> {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.default_runtime_ref(session_id).await,
            None => None,
        }
    }

    async fn cancel_session(
        &self,
        session_id: &str,
        runtime_session_ref: Option<&str>,
    ) -> Result<bool> {
        match self.fallback.as_ref() {
            Some(fallback) => {
                fallback
                    .cancel_session(session_id, runtime_session_ref)
                    .await
            }
            None => Ok(false),
        }
    }

    async fn summarize_reply(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        content: String,
    ) -> Result<String> {
        match self.fallback.as_ref() {
            Some(fallback) => fallback.summarize_reply(state, session, content).await,
            None => bail!("summary is not supported by this agent"),
        }
    }

    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        system_prompt: Option<String>,
        reply: ChatMessage,
        provider_config: Option<ResolvedProviderConfig>,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()> {
        match self.adapter_plugin_for_session(&state, &session).await {
            Ok(AdapterRoute::Adapter(plugin_id)) => {
                run_adapter_turn(
                    state,
                    session,
                    input,
                    system_prompt,
                    reply,
                    provider_config,
                    reasoning_effort,
                    plugin_id,
                )
                .await
            }
            Ok(AdapterRoute::Legacy) => {
                if let Some(fallback) = &self.fallback {
                    fallback
                        .run_session(
                            state,
                            session,
                            input,
                            system_prompt,
                            reply,
                            provider_config,
                            reasoning_effort,
                        )
                        .await
                } else {
                    bail!(
                        "The legacy {:?} runtime is not available in this build",
                        self.kind
                    )
                }
            }
            Ok(AdapterRoute::Unavailable) => bail!(
                "No installed omni-agent-adapter/1 plugin is available for {:?}",
                self.kind
            ),
            Err(error) => Err(anyhow::anyhow!(error)),
        }
    }
}

enum AdapterConnection {
    Stdio {
        child: Child,
        writer: mpsc::UnboundedSender<Value>,
        inbound: mpsc::UnboundedReceiver<std::result::Result<Value, String>>,
        stderr: Arc<tokio::sync::Mutex<String>>,
        pending: VecDeque<Value>,
        next_id: u64,
    },
    Http {
        client: reqwest::Client,
        base: String,
        token: String,
        inbound: mpsc::UnboundedReceiver<std::result::Result<Value, String>>,
        pending: VecDeque<Value>,
        next_id: u64,
        stream_task: tokio::task::JoinHandle<()>,
    },
}

impl AdapterConnection {
    async fn connect(
        runtime: &crate::agent_runtime_plugins::AdapterRuntime,
        session_id: &str,
    ) -> Result<Self> {
        if let Some(endpoint) = &runtime.endpoint {
            let base = endpoint.trim_end_matches('/').to_string();
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                .build()?;
            let (tx, rx) = mpsc::unbounded_channel();
            let stream_task = spawn_adapter_http_events(
                client.clone(),
                base.clone(),
                runtime.auth_token.clone(),
                session_id.to_string(),
                tx,
            );
            return Ok(Self::Http {
                client,
                base,
                token: runtime.auth_token.clone(),
                inbound: rx,
                pending: VecDeque::new(),
                next_id: 1,
                stream_task,
            });
        }
        let program = runtime
            .command
            .as_ref()
            .context("adapter plugin has no executable command")?;
        let mut command = Command::new(program);
        command
            .args(&runtime.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if !runtime.auth_token.is_empty() {
            command.env("OMNI_AGENT_TOKEN", &runtime.auth_token);
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("failed to spawn adapter `{}`", program.display()))?;
        let mut stdin = child.stdin.take().context("adapter did not expose stdin")?;
        let stdout = child
            .stdout
            .take()
            .context("adapter did not expose stdout")?;
        let stderr = child
            .stderr
            .take()
            .context("adapter did not expose stderr")?;

        let stderr_buffer = Arc::new(tokio::sync::Mutex::new(String::new()));
        let stderr_task_buffer = Arc::clone(&stderr_buffer);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = strip_ansi(&line);
                let mut output = stderr_task_buffer.lock().await;
                if output.len() < 16 * 1024 {
                    if !output.is_empty() {
                        output.push('\n');
                    }
                    output.push_str(&line);
                }
            }
        });

        let (writer, mut outbound) = mpsc::unbounded_channel::<Value>();
        tokio::spawn(async move {
            while let Some(value) = outbound.recv().await {
                if write_json_line(&mut stdin, &value).await.is_err() {
                    break;
                }
            }
        });

        let (inbound_tx, inbound) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(line) {
                    Ok(value) => {
                        if inbound_tx.send(Ok(value)).is_err() {
                            break;
                        }
                    }
                    Err(error) => {
                        debug_log!("[adapter] ignoring non-JSON stdout frame: {error}");
                    }
                }
            }
            let _ = inbound_tx.send(Err("adapter closed stdout".to_string()));
        });

        Ok(Self::Stdio {
            child,
            writer,
            inbound,
            stderr: stderr_buffer,
            pending: VecDeque::new(),
            next_id: 1,
        })
    }

    fn next_id(&mut self) -> u64 {
        match self {
            Self::Stdio { next_id, .. } | Self::Http { next_id, .. } => {
                let id = *next_id;
                *next_id += 1;
                id
            }
        }
    }

    async fn send_envelope(&mut self, value: Value) -> Result<()> {
        match self {
            Self::Stdio { writer, .. } => writer
                .send(value)
                .map_err(|_| anyhow::anyhow!("adapter stdin is closed")),
            Self::Http {
                client,
                base,
                token,
                ..
            } => {
                let url = format!("{base}/rpc");
                let request = client.post(url).json(&value);
                let request = if token.is_empty() {
                    request
                } else {
                    request.bearer_auth(token)
                };
                let response = request
                    .timeout(Duration::from_secs(15))
                    .send()
                    .await
                    .context("adapter HTTP request failed")?;
                if !response.status().is_success() {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_default();
                    bail!("adapter HTTP {status}: {body}");
                }
                Ok(())
            }
        }
    }

    async fn notify(&mut self, method: &str, params: Value) -> Result<()> {
        self.send_envelope(serde_json::json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .await
    }

    async fn call(&mut self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        let request_id = self.next_id();
        let message = serde_json::json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params,
        });
        let deadline = Instant::now() + timeout;
        match self {
            Self::Http {
                client,
                base,
                token,
                ..
            } => {
                let url = format!("{base}/rpc");
                let request = client.post(url).json(&message);
                let request = if token.is_empty() {
                    request
                } else {
                    request.bearer_auth(token)
                };
                let response = request
                    .timeout(timeout)
                    .send()
                    .await
                    .context("adapter HTTP request failed")?;
                if !response.status().is_success() {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_default();
                    bail!("adapter HTTP {status}: {body}");
                }
                let value: Value = response
                    .json()
                    .await
                    .context("invalid adapter HTTP response")?;
                return json_rpc_result(value, method);
            }
            Self::Stdio { writer, .. } => writer
                .send(message)
                .map_err(|_| anyhow::anyhow!("adapter stdin is closed"))?,
        }

        loop {
            if let Some(value) = self.pending_message() {
                if is_json_rpc_response_for(&value, request_id) {
                    return json_rpc_result(value, method);
                }
                self.push_pending(value);
                continue;
            }
            let now = Instant::now();
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                bail!("adapter timed out waiting for {method}");
            }
            match tokio::time::timeout(remaining, self.recv_raw()).await {
                Ok(Some(Ok(value))) => {
                    if is_json_rpc_response_for(&value, request_id) {
                        return json_rpc_result(value, method);
                    }
                    self.push_pending(value);
                }
                Ok(Some(Err(error))) => bail!("{error}"),
                Ok(None) => bail!("adapter closed before responding to {method}"),
                Err(_) => bail!("adapter timed out waiting for {method}"),
            }
        }
    }

    fn pending_message(&mut self) -> Option<Value> {
        match self {
            Self::Stdio { pending, .. } | Self::Http { pending, .. } => pending.pop_front(),
        }
    }

    fn push_pending(&mut self, value: Value) {
        match self {
            Self::Stdio { pending, .. } | Self::Http { pending, .. } => pending.push_back(value),
        }
    }

    async fn recv(&mut self) -> Option<std::result::Result<Value, String>> {
        if let Some(value) = self.pending_message() {
            return Some(Ok(value));
        }
        self.recv_raw().await
    }

    async fn recv_raw(&mut self) -> Option<std::result::Result<Value, String>> {
        match self {
            Self::Stdio { inbound, .. } | Self::Http { inbound, .. } => inbound.recv().await,
        }
    }

    async fn stderr_tail(&self) -> String {
        match self {
            Self::Stdio { stderr, .. } => {
                let output = stderr.lock().await;
                output
                    .lines()
                    .rev()
                    .take(8)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
                    .join("\n")
            }
            Self::Http { .. } => String::new(),
        }
    }
}

impl Drop for AdapterConnection {
    fn drop(&mut self) {
        match self {
            Self::Stdio { child, .. } => {
                let _ = child.start_kill();
            }
            Self::Http { stream_task, .. } => stream_task.abort(),
        }
    }
}

pub(crate) fn json_rpc_result(value: Value, method: &str) -> Result<Value> {
    if let Some(error) = value.get("error") {
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("adapter request failed");
        if let Some(code) = error
            .pointer("/data/code")
            .and_then(Value::as_str)
            .filter(|code| !code.is_empty())
        {
            bail!("{method} [{code}]: {message}");
        }
        bail!("{method}: {message}");
    }
    Ok(value.get("result").cloned().unwrap_or(Value::Null))
}

fn spawn_adapter_http_events(
    client: reqwest::Client,
    base: String,
    token: String,
    session_id: String,
    tx: mpsc::UnboundedSender<std::result::Result<Value, String>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_event_id: Option<String> = None;
        loop {
            if tx.is_closed() {
                return;
            }
            let Ok(mut url) = reqwest::Url::parse(&format!("{base}/events")) else {
                let _ = tx.send(Err("invalid adapter events URL".into()));
                return;
            };
            url.query_pairs_mut().append_pair("session_id", &session_id);
            let mut request = client
                .get(url)
                .header(reqwest::header::ACCEPT, "text/event-stream");
            if !token.is_empty() {
                request = request.bearer_auth(&token);
            }
            if let Some(last) = &last_event_id {
                request = request.header("Last-Event-ID", last);
            }
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) => {
                    if tx
                        .send(Err(format!("adapter event stream failed: {error}")))
                        .is_err()
                    {
                        return;
                    }
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            if !response.status().is_success() {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                let _ = tx.send(Err(format!("adapter event stream HTTP {status}: {body}")));
                return;
            }
            let mut stream = response.bytes_stream();
            let mut buffer = Vec::<u8>::new();
            let mut event_data = String::new();
            while let Some(chunk) = stream.next().await {
                let Ok(chunk) = chunk else { break };
                buffer.extend_from_slice(&chunk);
                while let Some(index) = buffer.iter().position(|byte| *byte == b'\n') {
                    let line = String::from_utf8_lossy(&buffer.drain(..=index).collect::<Vec<_>>())
                        .trim_end_matches(['\r', '\n'])
                        .to_string();
                    if let Some(id) = line.strip_prefix("id:") {
                        last_event_id = Some(id.trim().to_string());
                    } else if let Some(data) = line.strip_prefix("data:") {
                        if !event_data.is_empty() {
                            event_data.push('\n');
                        }
                        event_data.push_str(data.trim_start());
                    } else if line.is_empty() && !event_data.is_empty() {
                        if let Ok(value) = serde_json::from_str::<Value>(&event_data)
                            && tx.send(Ok(value)).is_err()
                        {
                            return;
                        }
                        event_data.clear();
                    }
                }
            }
            sleep(Duration::from_secs(1)).await;
        }
    })
}

async fn run_adapter_turn(
    state: Arc<AppState>,
    session: SessionSummary,
    input: ChatMessage,
    system_prompt: Option<String>,
    reply: ChatMessage,
    provider_config: Option<ResolvedProviderConfig>,
    reasoning_effort: Option<ReasoningEffort>,
    plugin_id: String,
) -> Result<()> {
    let settings = state.bridge_settings().await;
    let runtime = crate::agent_runtime_plugins::adapter_runtime(&settings, &plugin_id)?;
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map_err(anyhow::Error::msg)?;
    let _lease = state
        .acquire_agent_runtime_process(&session.id, AgentKind::Custom)
        .await;

    let mut connection = AdapterConnection::connect(&runtime, &session.id).await?;
    let initialize = connection
        .call(
            "initialize",
            serde_json::json!({
                "contract": ADAPTER_CONTRACT,
                "platform_version": env!("CARGO_PKG_VERSION"),
                "client": {
                    "name": "omni-code-bridge",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": [
                    "streaming", "approvals", "diff", "reasoning",
                    "commands", "attachments", "usage"
                ],
                "renderable_item_kinds": [
                    "text", "reasoning", "tool_call", "tool_result",
                    "diff", "progress", "activity"
                ],
                "approval_ui": true,
                "blob": false,
                "flow_control": false,
                "reserved_commands": [],
                "limits": {
                    "max_event_bytes": 256 * 1024,
                    "max_blob_bytes": 16 * 1024 * 1024,
                },
            }),
            ADAPTER_CALL_TIMEOUT,
        )
        .await
        .with_context(|| format!("agent runtime plugin {plugin_id} failed to initialize"))?;
    if let Some(contract) = initialize.get("contract").and_then(Value::as_str)
        && contract != ADAPTER_CONTRACT
    {
        bail!(
            "agent runtime plugin {plugin_id} negotiated {contract}, expected {ADAPTER_CONTRACT}"
        );
    }

    let selected_model = session
        .model
        .clone()
        .or_else(|| {
            provider_config
                .as_ref()
                .and_then(|config| config.model.clone())
        })
        .or_else(|| runtime.default_model.clone());
    let provider_param = provider_config.as_ref().map(|config| {
        serde_json::json!({
            "name": config
                .provider_id
                .clone()
                .unwrap_or_else(|| "omni-bridge".to_string()),
            "base_url": config.base_url,
            "api_key": config.api_key,
            "model": config.model,
        })
    });
    let existing_native = state.provider_session_ref(&session.id).await;
    let native_id = if let Some(native_id) = existing_native {
        let loaded = connection
            .call(
                "session/load",
                serde_json::json!({
                    "session_id": session.id,
                    "native_id": native_id,
                    "cwd": project_root,
                    "instructions": system_prompt,
                    "model": selected_model,
                    "provider": provider_param,
                    "reasoning_effort": reasoning_effort.map(|effort| effort.as_str()),
                    "approval_policy": session.approval_mode,
                }),
                ADAPTER_CALL_TIMEOUT,
            )
            .await
            .with_context(|| {
                format!("agent runtime plugin {plugin_id} could not load the session")
            })?;
        if loaded.get("resumable").and_then(Value::as_bool) == Some(false) {
            let reason = loaded
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("the adapter cannot resume this session");
            bail!("agent runtime plugin {plugin_id} cannot resume this session: {reason}");
        }
        loaded
            .get("native_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or(native_id)
    } else {
        let created = connection
            .call(
                "session/new",
                serde_json::json!({
                    "session_id": session.id,
                    "cwd": project_root,
                    "instructions": system_prompt,
                    "model": selected_model,
                    "provider": provider_param,
                    "reasoning_effort": reasoning_effort.map(|effort| effort.as_str()),
                    "approval_policy": session.approval_mode,
                }),
                ADAPTER_CALL_TIMEOUT,
            )
            .await
            .with_context(|| {
                format!("agent runtime plugin {plugin_id} could not create a session")
            })?;
        let native_id = created
            .get("native_id")
            .or_else(|| created.get("session_id"))
            .and_then(Value::as_str)
            .unwrap_or(&session.id)
            .to_string();
        state
            .set_provider_session_ref(&session.id, Some(native_id.clone()))
            .await;
        native_id
    };

    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    state.set_approval_sender(&session.id, approval_tx).await;
    let (cancel_tx, mut cancel_rx) = mpsc::unbounded_channel();
    state.set_cancel_sender(&session.id, cancel_tx).await;

    let client_turn_id = crate::app_state::DOMAIN_TURN_ID
        .try_with(Clone::clone)
        .ok()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let started = connection
        .call(
            "turn/start",
            serde_json::json!({
                "session_id": session.id,
                "native_id": native_id,
                "client_turn_id": client_turn_id,
                "input": [{ "type": "text", "text": input.content }],
                "model": selected_model,
                "reasoning_effort": reasoning_effort.map(|effort| effort.as_str()),
            }),
            ADAPTER_CALL_TIMEOUT,
        )
        .await
        .with_context(|| format!("agent runtime plugin {plugin_id} could not start a turn"))?;
    let turn_id = started
        .get("turn_id")
        .and_then(Value::as_str)
        .unwrap_or(client_turn_id.as_str())
        .to_string();

    let mut full_text = String::new();
    let mut last_rendered = String::new();
    let mut pending_approval: Option<(ApprovalRequest, Option<Value>, Vec<Value>, Instant)> = None;
    let mut cancel_requested = false;
    let mut cancel_deadline: Option<Instant> = None;
    let mut last_activity = Instant::now();
    let mut last_health = Instant::now();

    let completed = loop {
        tokio::select! {
            incoming = connection.recv() => {
                let Some(incoming) = incoming else {
                    if cancel_requested {
                        break "cancelled".to_string();
                    }
                    let stderr = connection.stderr_tail().await;
                    bail!("agent runtime plugin {plugin_id} closed its event stream{}", if stderr.is_empty() { String::new() } else { format!(": {stderr}") });
                };
                let message = incoming.map_err(anyhow::Error::msg)?;
                last_activity = Instant::now();
                let method = message.get("method").and_then(Value::as_str).unwrap_or_default();
                let params = message.get("params").unwrap_or(&Value::Null);
                if method == "approval/request" {
                    let request = adapter_approval_request(params)?;
                    let options = params
                        .get("options")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let reply_id = message.get("id").cloned();
                    let expires = adapter_approval_deadline(params);
                    state.raise_approval(&session.id, request.clone()).await;
                    pending_approval = Some((request, reply_id, options, expires));
                    continue;
                }
                if method == "health" {
                    if let Some(id) = message.get("id") {
                        let _ = connection.send_envelope(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "status": "ok" },
                        })).await;
                    }
                    continue;
                }
                if method == "shutdown" {
                    if let Some(id) = message.get("id") {
                        let _ = connection.send_envelope(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {},
                        })).await;
                    }
                    break "cancelled".to_string();
                }
                let (kind, event) = adapter_event_envelope(&message);
                if kind == "turn/event" {
                    // `kind` is the method when the payload is nested; re-read the
                    // actual event kind from the event body below.
                }
                if let Some(event_session) = event.get("session_id").and_then(Value::as_str)
                    && event_session != session.id
                {
                    continue;
                }
                match kind {
                    "item/delta" => {
                        if adapter_delta_channel(event) == Some("text")
                            && let Some(delta) = adapter_delta_text(event)
                        {
                            full_text.push_str(delta);
                            push_incremental_text(
                                &state,
                                &session.id,
                                &reply.id,
                                &mut last_rendered,
                                &full_text,
                            )
                            .await;
                        }
                    }
                    "item/started" | "item/updated" | "item/completed" => {
                        if let Some(item) = event.get("item").or_else(|| event.get("item_id").and_then(|_| Some(event))) {
                            if matches!(item.get("kind").and_then(Value::as_str), Some("message")) {
                                if let Some(text) = adapter_item_text(item) {
                                    full_text = text.to_string();
                                    if full_text != last_rendered {
                                        state.emit_assistant_message_snapshot(&session.id, &reply.id, &full_text).await;
                                        last_rendered = full_text.clone();
                                    }
                                }
                            } else if let Some(activity) = adapter_item_activity(item, &plugin_id) {
                                state.emit_provider_activity(&session.id, activity).await;
                            }
                            if item.get("kind").and_then(Value::as_str) == Some("file_change") {
                                if let Some(diff) = adapter_file_change_diff(&session.id, item) {
                                    state.emit_session_diff(diff).await;
                                }
                            }
                        }
                    }
                    "diff/updated" => {
                        if let Some(diff) = adapter_diff_event(&session.id, event) {
                            state.emit_session_diff(diff).await;
                        }
                    }
                    "turn/completed" => {
                        let status = event.get("status").and_then(Value::as_str).unwrap_or("completed");
                        if matches!(status, "failed" | "interrupted") {
                            let reason = event
                                .pointer("/error/message")
                                .or_else(|| event.pointer("/error/code"))
                                .and_then(Value::as_str)
                                .unwrap_or(status);
                            bail!("agent runtime plugin {plugin_id} ended the turn: {reason}");
                        }
                        break status.to_string();
                    }
                    _ => {}
                }
            }
            Some(choice) = approval_rx.recv(), if pending_approval.is_some() => {
                let (request, reply_id, options, _) = pending_approval.take().expect("approval must be pending");
                let decision = adapter_decision_id(&choice, &options);
                if let Some(id) = reply_id {
                    let _ = connection.send_envelope(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "decision_id": decision, "choice": choice },
                    })).await;
                } else {
                    let _ = connection.notify("approval/respond", serde_json::json!({
                        "approval_id": request.request_id,
                        "decision_id": decision,
                    })).await;
                }
                state.resolve_approval(&session.id, &request.request_id, choice).await;
            }
            Some(()) = cancel_rx.recv(), if !cancel_requested => {
                cancel_requested = true;
                cancel_deadline = Some(Instant::now() + ADAPTER_CANCEL_GRACE);
                let _ = connection.notify("turn/cancel", serde_json::json!({
                    "session_id": session.id,
                    "turn_id": turn_id,
                })).await;
            }
            _ = sleep(Duration::from_secs(1)) => {
                let now = Instant::now();
                if let Some((request, _, _, deadline)) = pending_approval.as_ref()
                    && now >= *deadline
                {
                    let request = request.clone();
                    let (_, reply_id, _, _) = pending_approval.take().expect("approval must be pending");
                    if let Some(id) = reply_id {
                        let _ = connection.send_envelope(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "decision_id": "expired", "reason": "expired" },
                        })).await;
                    }
                    state.resolve_approval(&session.id, &request.request_id, ApprovalChoice::Cancel).await;
                }
                if cancel_deadline.is_some_and(|deadline| now >= deadline) {
                    break "cancelled".to_string();
                }
                if last_activity.elapsed() > ADAPTER_EVENT_IDLE_TIMEOUT {
                    let healthy = tokio::time::timeout(
                        Duration::from_secs(3),
                        connection.call("health", serde_json::json!({}), Duration::from_secs(3)),
                    ).await.is_ok_and(|result| result.is_ok());
                    if !healthy {
                        bail!("agent runtime plugin {plugin_id} stopped responding");
                    }
                    last_activity = Instant::now();
                } else if last_health.elapsed() >= Duration::from_secs(30) {
                    last_health = Instant::now();
                    let _ = connection.call("health", serde_json::json!({}), Duration::from_secs(3)).await;
                }
            }
        }
    };

    if completed == "cancelled" {
        state
            .finish_assistant_message(&session.id, &reply.id)
            .await
            .map_err(anyhow::Error::msg)?;
        return Ok(());
    }
    if !full_text.trim().is_empty() {
        state
            .emit_assistant_message_snapshot(&session.id, &reply.id, &full_text)
            .await;
    }
    state
        .finish_assistant_message(&session.id, &reply.id)
        .await
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

fn adapter_event_envelope(message: &Value) -> (&str, &Value) {
    let method = message
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let params = message.get("params").unwrap_or(message);
    if method == "turn/event" {
        let event = params.get("event").unwrap_or(params);
        (
            event.get("kind").and_then(Value::as_str).unwrap_or(""),
            event,
        )
    } else if method.starts_with("item/")
        || method.starts_with("turn/")
        || method.starts_with("diff/")
    {
        (method, params)
    } else {
        (
            params.get("kind").and_then(Value::as_str).unwrap_or(""),
            params,
        )
    }
}

fn adapter_delta_channel(event: &Value) -> Option<&str> {
    event.get("channel").and_then(Value::as_str)
}

fn adapter_delta_text(event: &Value) -> Option<&str> {
    event
        .get("delta")
        .and_then(Value::as_str)
        .or_else(|| event.get("text").and_then(Value::as_str))
}

fn adapter_item_text(item: &Value) -> Option<&str> {
    if let Some(text) = item.get("text").and_then(Value::as_str) {
        return Some(text);
    }
    if let Some(text) = item.get("content").and_then(Value::as_str) {
        return Some(text);
    }
    item.get("content")
        .and_then(Value::as_array)
        .and_then(|blocks| {
            blocks
                .iter()
                .find_map(|block| block.get("text").and_then(Value::as_str))
        })
}

fn adapter_item_activity(item: &Value, plugin_id: &str) -> Option<ProviderActivity> {
    let kind = item.get("kind").and_then(Value::as_str)?;
    if matches!(kind, "message" | "reasoning") {
        return None;
    }
    let status = item
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("running");
    let state = match status {
        "pending" => EntityState::Pending,
        "running" => EntityState::Running,
        "completed" => EntityState::Completed,
        "cancelled" => EntityState::Cancelled,
        _ => EntityState::Failed,
    };
    let activity_kind = if status == "completed" {
        ActivityKind::ToolResult
    } else {
        ActivityKind::ToolCall
    };
    let title = item
        .get("title")
        .and_then(Value::as_str)
        .or_else(|| item.get("command").and_then(Value::as_str))
        .or_else(|| item.get("tool").and_then(Value::as_str))
        .unwrap_or(kind)
        .to_string();
    let item_id = item.get("id").and_then(Value::as_str).unwrap_or_default();
    Some(ProviderActivity {
        correlation_key: Some(format!("adapter:{plugin_id}:{item_id}")),
        kind: activity_kind,
        state,
        title,
        payload: item.clone(),
    })
}

fn adapter_file_change_diff(session_id: &str, item: &Value) -> Option<SessionDiffEvent> {
    let changes = item.get("changes")?.as_array()?;
    let files = changes
        .iter()
        .filter_map(|change| {
            change
                .get("path")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect::<Vec<_>>();
    let patch = changes
        .iter()
        .filter_map(|change| change.get("diff").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    let added = changes
        .iter()
        .filter_map(|change| change.get("additions").and_then(Value::as_i64))
        .reduce(|left, right| left + right);
    let removed = changes
        .iter()
        .filter_map(|change| change.get("deletions").and_then(Value::as_i64))
        .reduce(|left, right| left + right);
    Some(SessionDiffEvent {
        session_id: session_id.to_string(),
        conversation_turn_id: crate::app_state::DOMAIN_TURN_ID.try_with(Clone::clone).ok(),
        files,
        added,
        removed,
        patch: (!patch.is_empty()).then_some(patch),
        summary: None,
    })
}

fn adapter_diff_event(session_id: &str, event: &Value) -> Option<SessionDiffEvent> {
    let files = event
        .get("files")
        .and_then(Value::as_array)
        .map(|files| {
            files
                .iter()
                .filter_map(|file| file.as_str().map(str::to_owned))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let patch = event
        .get("patch")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if files.is_empty() && patch.is_none() {
        return None;
    }
    Some(SessionDiffEvent {
        session_id: session_id.to_string(),
        conversation_turn_id: crate::app_state::DOMAIN_TURN_ID.try_with(Clone::clone).ok(),
        files,
        added: event.get("additions").and_then(Value::as_i64),
        removed: event.get("deletions").and_then(Value::as_i64),
        patch,
        summary: event
            .get("summary")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

fn adapter_approval_request(params: &Value) -> Result<ApprovalRequest> {
    let request_id = params
        .get("approval_id")
        .and_then(Value::as_str)
        .context("approval/request is missing approval_id")?
        .to_string();
    let proposal = params.get("proposal").unwrap_or(&Value::Null);
    let proposal_text = proposal.as_str().map(str::to_owned);
    let command = proposal
        .get("command")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            proposal
                .get("tool")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .or_else(|| proposal_text.clone());
    let reason = proposal
        .get("reason")
        .and_then(Value::as_str)
        .or_else(|| proposal.get("title").and_then(Value::as_str))
        .or_else(|| params.get("reason").and_then(Value::as_str))
        .map(str::to_owned);
    let cwd = proposal
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let kind = match params.get("kind").and_then(Value::as_str).unwrap_or("tool") {
        "command" => ApprovalKind::ExecCommand,
        "file_change" => ApprovalKind::FileChange,
        "network" | "client_operation" | "tool" => ApprovalKind::Permissions,
        _ => ApprovalKind::Permissions,
    };
    let allow_accept_for_session =
        params
            .get("options")
            .and_then(Value::as_array)
            .is_some_and(|options| {
                options.iter().any(|option| {
                    matches!(
                        option.get("scope").and_then(Value::as_str),
                        Some("session" | "always")
                    )
                })
            });
    Ok(ApprovalRequest {
        request_id,
        cwd,
        kind,
        command,
        reason,
        auto_approval_reason: None,
        auto_approval_reason_kind: None,
        allow_accept_for_session,
        allow_cancel: true,
        resolvable: true,
    })
}

fn adapter_approval_deadline(params: &Value) -> Instant {
    params
        .get("expires_at")
        .and_then(Value::as_str)
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .and_then(|expires| {
            let remaining = expires.with_timezone(&chrono::Utc) - chrono::Utc::now();
            remaining.to_std().ok()
        })
        .map(|remaining| Instant::now() + remaining.min(ADAPTER_APPROVAL_TIMEOUT))
        .unwrap_or_else(|| Instant::now() + ADAPTER_APPROVAL_TIMEOUT)
}

fn adapter_decision_id(choice: &ApprovalChoice, options: &[Value]) -> String {
    let wanted_scopes: &[&str] = match choice {
        ApprovalChoice::Accept => &["once"],
        ApprovalChoice::AcceptForSession => &["session"],
        ApprovalChoice::AlwaysAllow => &["always", "session"],
        ApprovalChoice::Decline => &[],
        ApprovalChoice::Cancel => &[],
    };
    if !wanted_scopes.is_empty() {
        for scope in wanted_scopes {
            if let Some(id) = options.iter().find_map(|option| {
                (option.get("scope").and_then(Value::as_str) == Some(scope))
                    .then(|| option.get("id").and_then(Value::as_str))
                    .flatten()
            }) {
                return id.to_string();
            }
        }
    }
    let needle = match choice {
        ApprovalChoice::Decline => "declin",
        ApprovalChoice::Cancel => "cancel",
        _ => "",
    };
    if !needle.is_empty()
        && let Some(id) = options.iter().find_map(|option| {
            let id = option.get("id").and_then(Value::as_str).unwrap_or_default();
            let label = option
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or_default();
            (id.to_ascii_lowercase().contains(needle)
                || label.to_ascii_lowercase().contains(needle))
            .then_some(id)
        })
    {
        return id.to_string();
    }
    match choice {
        ApprovalChoice::Accept => "accept",
        ApprovalChoice::AcceptForSession => "accept_for_session",
        ApprovalChoice::AlwaysAllow => "always_allow",
        ApprovalChoice::Decline => "decline",
        ApprovalChoice::Cancel => "cancel",
    }
    .to_string()
}

#[derive(Clone)]
struct CachedMessageSet {
    fingerprint: u64,
    messages: Arc<Vec<ChatMessage>>,
}

#[derive(Clone)]
struct CachedCodexArchive {
    checked_at: Instant,
    fingerprint: u64,
    projects: HashMap<String, ProjectSummary>,
    sessions: HashMap<String, SessionSummary>,
    native_titles: HashMap<String, String>,
    session_files: HashMap<String, PathBuf>,
    messages: HashMap<String, CachedMessageSet>,
}

#[derive(Clone)]
struct CodexProvider {
    cache: Arc<Mutex<Option<CachedCodexArchive>>>,
    settings: Option<Arc<crate::bridge_settings::BridgeSettingsStore>>,
    #[cfg(test)]
    allow_mock_thread_listing: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AgentSkill {
    pub name: String,
    pub description: String,
    pub path: String,
}

fn parse_codex_skills_response(result: &Value) -> Vec<AgentSkill> {
    parse_codex_skill_entries(result)
        .into_iter()
        .filter_map(|(skill, enabled)| enabled.then_some(skill))
        .collect()
}

fn parse_codex_skill_entries(result: &Value) -> Vec<(AgentSkill, bool)> {
    let mut skills = result
        .get("data")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|entry| {
            entry
                .get("skills")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter_map(|skill| {
            Some((
                AgentSkill {
                    name: skill.get("name")?.as_str()?.to_string(),
                    description: skill.get("description")?.as_str()?.to_string(),
                    path: skill.get("path")?.as_str()?.to_string(),
                },
                skill
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
            ))
        })
        .collect::<Vec<_>>();
    skills.sort_by(|(left, _), (right, _)| {
        left.name.cmp(&right.name).then(left.path.cmp(&right.path))
    });
    skills.dedup_by(|(left, _), (right, _)| left.name == right.name && left.path == right.path);
    skills
}

// Convert attachment markdown to actual vision input at the provider boundary.
fn codex_image_input(content: &str) -> Vec<Value> {
    let mut input = Vec::new();
    let mut cursor = 0;
    let mut text_start = 0;
    while let Some(offset) = content[cursor..].find("![") {
        let start = cursor + offset;
        let Some(label_end) = content[start + 2..].find("](") else {
            break;
        };
        let source_start = start + 2 + label_end + 2;
        let Some(end_offset) = content[source_start..].find(')') else {
            break;
        };
        let end = source_start + end_offset;
        let raw = content[source_start..end].trim();
        let source = raw
            .strip_prefix('<')
            .and_then(|s| s.strip_suffix('>'))
            .unwrap_or(raw);
        let path = Path::new(source);
        let block = if source.starts_with("data:image/") {
            Some(serde_json::json!({"type":"image", "url":source}))
        } else if path.is_absolute()
            && path.is_file()
            && path.extension().and_then(|e| e.to_str()).is_some_and(|e| {
                matches!(
                    e.to_ascii_lowercase().as_str(),
                    "png" | "jpg" | "jpeg" | "webp" | "gif"
                )
            })
        {
            Some(serde_json::json!({"type":"localImage", "path":source}))
        } else {
            None
        };
        cursor = end + 1;
        if let Some(block) = block {
            if start > text_start {
                input.push(serde_json::json!({"type":"text", "text": &content[text_start..start], "text_elements":[]}));
            }
            input.push(block);
            text_start = cursor;
        }
    }
    if text_start < content.len() || input.is_empty() {
        input.push(
            serde_json::json!({"type":"text", "text": &content[text_start..], "text_elements":[]}),
        );
    }
    input
}

fn skill_invocation(content: &str) -> Option<(&str, &str)> {
    let name_and_task = content.trim_start().strip_prefix('$')?;
    let name_end = name_and_task
        .find(char::is_whitespace)
        .unwrap_or(name_and_task.len());
    let (name, task) = name_and_task.split_at(name_end);
    (!name.is_empty()).then(|| (name, task.trim_start()))
}

fn ensure_skill_allowed(name: &str) -> Result<()> {
    if !crate::agent_resources::turn_policy().skills.allows(name) {
        bail!("Skill ${name} is disabled for this session");
    }
    Ok(())
}

fn codex_user_input(content: &str, skills: &[AgentSkill]) -> Vec<Value> {
    let Some((skill_name, prompt)) = skill_invocation(content) else {
        return codex_image_input(content);
    };
    let Some(skill) = skills.iter().find(|skill| skill.name == skill_name) else {
        return codex_image_input(content);
    };

    let mut input = vec![serde_json::json!({
        "type": "skill",
        "name": skill.name,
        "path": skill.path,
    })];
    if !prompt.is_empty() {
        input.extend(codex_image_input(prompt));
    }
    input
}

async fn codex_skill_inventory(
    cwd: &Path,
    profile: Option<&toml::Table>,
    runtime: Option<&NativeLaunch>,
) -> Result<Value> {
    let mut child =
        spawn_codex_app_server_with_config(cwd, None, None, None, profile, &[], runtime)
            .context("failed to spawn Codex skill discovery")?;
    let mut stdin = child
        .stdin
        .take()
        .context("codex process did not expose stdin")?;
    let stdout = child
        .stdout
        .take()
        .context("codex process did not expose stdout")?;
    let mut stderr = child
        .stderr
        .take()
        .context("codex process did not expose stderr")?;
    tokio::spawn(async move {
        let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
    });
    let mut lines = BufReader::new(stdout).lines();
    let (stdout_tx, mut stdout_rx) =
        mpsc::unbounded_channel::<std::result::Result<String, String>>();
    tokio::spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            if stdout_tx.send(Ok(line)).is_err() {
                break;
            }
        }
    });
    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();
    let initialize_id = send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "initialize",
        serde_json::json!({
            "clientInfo": {"name": CODEX_APP_SERVER_CLIENT_NAME, "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"experimentalApi": true},
        }),
    )
    .await?;
    wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, initialize_id).await?;
    send_json_rpc_notification(&mut stdin, "initialized", None).await?;
    let request_id = send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "skills/list",
        serde_json::json!({"cwds": [cwd.to_string_lossy()], "forceReload": false}),
    )
    .await?;
    let result = wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, request_id).await?;
    let _ = child.kill().await;
    Ok(result)
}

fn unquote_skill_value(value: &str) -> String {
    let value = value.trim();
    if value.len() >= 2
        && ((value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\'')))
    {
        value[1..value.len() - 1].to_string()
    } else {
        value.to_string()
    }
}

fn read_skill_metadata(path: &Path) -> Option<AgentSkill> {
    let content = std::fs::read_to_string(path).ok()?;
    let mut lines = content.lines();
    if lines.next()?.trim() != "---" {
        return None;
    }
    let mut name = None;
    let mut description = None;
    for line in lines {
        let line = line.trim();
        if line == "---" {
            break;
        }
        if let Some(value) = line.strip_prefix("name:") {
            name = Some(unquote_skill_value(value));
        } else if let Some(value) = line.strip_prefix("description:") {
            description = Some(unquote_skill_value(value));
        }
    }
    let name = name.filter(|value| !value.is_empty())?;
    Some(AgentSkill {
        name,
        description: description.unwrap_or_default(),
        path: path
            .canonicalize()
            .unwrap_or_else(|_| path.to_path_buf())
            .to_string_lossy()
            .to_string(),
    })
}

fn collect_skill_files(root: &Path, visited: &mut HashSet<PathBuf>, skills: &mut Vec<AgentSkill>) {
    let Ok(real_root) = root.canonicalize() else {
        return;
    };
    if !visited.insert(real_root) {
        return;
    }
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    let mut paths = entries
        .flatten()
        .map(|entry| entry.path())
        .collect::<Vec<_>>();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            collect_skill_files(&path, visited, skills);
        } else if path.file_name().and_then(|name| name.to_str()) == Some("SKILL.md")
            && path.is_file()
            && let Some(skill) = read_skill_metadata(&path)
        {
            skills.push(skill);
        }
    }
}

pub(crate) fn project_skill_roots(cwd: &Path) -> impl Iterator<Item = &Path> {
    let git_root = cwd
        .ancestors()
        .find(|directory| directory.join(".git").exists());
    cwd.ancestors()
        .take_while(move |directory| git_root.is_none_or(|root| directory.starts_with(root)))
}

const MAX_NESTED_SKILL_SCAN_DEPTH: usize = 8;
const MAX_NESTED_SKILL_SCAN_DIRECTORIES: usize = 512;
const MAX_NESTED_SKILL_SCAN_ENTRIES: usize = 4096;

/// Discover `.agents/skills` directories belonging to nested projects below
/// the current project. Directory symlinks and dependency trees are ignored.
fn nested_agent_skill_roots(cwd: &Path) -> Vec<PathBuf> {
    let mut directories = vec![(PathBuf::new(), 0usize)];
    let mut roots = Vec::new();
    let mut cursor = 0;
    let mut entries_seen = 0;
    while cursor < directories.len() {
        let (relative, depth) = directories[cursor].clone();
        cursor += 1;
        let Ok(entries) = std::fs::read_dir(cwd.join(&relative)) else {
            continue;
        };
        let mut children = Vec::new();
        for entry in entries {
            entries_seen += 1;
            if entries_seen > MAX_NESTED_SKILL_SCAN_ENTRIES {
                break;
            }
            let Ok(entry) = entry else {
                continue;
            };
            let name = entry.file_name();
            let name_text = name.to_string_lossy();
            let path = relative.join(&name);
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if !kind.is_dir() {
                continue;
            }
            if name_text == ".agents" {
                let skills = path.join("skills");
                if std::fs::symlink_metadata(cwd.join(&skills))
                    .is_ok_and(|metadata| metadata.is_dir())
                {
                    roots.push(cwd.join(skills));
                }
                continue;
            }
            if name_text.starts_with('.')
                || matches!(
                    name_text.as_ref(),
                    "node_modules"
                        | "target"
                        | "build"
                        | "dist"
                        | "vendor"
                        | "venv"
                        | "coverage"
                        | "Pods"
                        | "__pycache__"
                        | "result"
                )
            {
                continue;
            }
            if depth >= MAX_NESTED_SKILL_SCAN_DEPTH {
                continue;
            }
            children.push(path);
        }
        children.sort();
        for child in children {
            if directories.len() >= MAX_NESTED_SKILL_SCAN_DIRECTORIES {
                break;
            }
            directories.push((child, depth + 1));
        }
        if entries_seen > MAX_NESTED_SKILL_SCAN_ENTRIES {
            break;
        }
    }
    roots.sort();
    roots.dedup();
    roots
}

fn discover_codex_skills_from_disk(cwd: &Path) -> Vec<AgentSkill> {
    let mut roots = project_skill_paths(cwd, AgentKind::Codex);
    roots.extend(global_skill_roots(AgentKind::Codex));

    collect_and_sort_skills(roots)
}

fn discover_nested_codex_skills_from_disk(cwd: &Path) -> Vec<AgentSkill> {
    let inherited = project_skill_roots(cwd)
        .map(|directory| directory.join(".agents/skills"))
        .collect::<HashSet<_>>();
    collect_and_sort_skills(
        nested_agent_skill_roots(cwd)
            .into_iter()
            .filter(|root| !inherited.contains(root))
            .collect(),
    )
}

fn collect_and_sort_skills(roots: Vec<PathBuf>) -> Vec<AgentSkill> {
    let mut skills = collect_skills(roots);
    skills.sort_by(|left, right| left.name.cmp(&right.name).then(left.path.cmp(&right.path)));
    skills.dedup_by(|left, right| left.name == right.name && left.path == right.path);
    skills
}

fn merge_codex_disk_skills(
    mut skills: Vec<AgentSkill>,
    cwd: &Path,
    profile: Option<&toml::Table>,
    disabled_paths: &HashSet<String>,
    include_all_disk_skills: bool,
) -> Vec<AgentSkill> {
    let flags = crate::agent_resources::codex_skill_flags_for_project(cwd, profile);
    let mut disk = if include_all_disk_skills {
        discover_codex_skills_from_disk(cwd)
    } else {
        discover_nested_codex_skills_from_disk(cwd)
    };
    disk.retain(|skill| {
        !disabled_paths.contains(&skill.path) && flags.get(&skill.path) != Some(&false)
    });
    skills.extend(disk);
    skills.sort_by(|left, right| left.name.cmp(&right.name).then(left.path.cmp(&right.path)));
    skills.dedup_by(|left, right| left.name == right.name && left.path == right.path);
    skills
}

async fn list_codex_skills(
    cwd: &Path,
    profile_id: Option<&str>,
    runtime: Option<&NativeLaunch>,
) -> Result<Vec<AgentSkill>> {
    let profile = profile_id
        .map(crate::session_store::codex_profile_config)
        .transpose()
        .map_err(anyhow::Error::msg)?;
    match tokio::time::timeout(
        CODEX_SKILL_CATALOG_TIMEOUT,
        codex_skill_inventory(cwd, profile.as_ref(), runtime),
    )
    .await
    {
        Ok(Ok(skills)) => {
            let entries = parse_codex_skill_entries(&skills);
            let disabled_paths = entries
                .iter()
                .filter_map(|(skill, enabled)| (!enabled).then_some(skill.path.clone()))
                .collect::<HashSet<_>>();
            return Ok(merge_codex_disk_skills(
                entries
                    .into_iter()
                    .filter_map(|(skill, enabled)| enabled.then_some(skill))
                    .collect(),
                cwd,
                profile.as_ref(),
                &disabled_paths,
                false,
            ));
        }
        Ok(Err(error))
            if !error
                .to_string()
                .to_ascii_lowercase()
                .contains("method not found") =>
        {
            return Err(error);
        }
        _ => {}
    }

    let cwd = cwd.to_path_buf();
    Ok(tokio::task::spawn_blocking(move || {
        merge_codex_disk_skills(Vec::new(), &cwd, profile.as_ref(), &HashSet::new(), true)
    })
    .await?)
}

pub(crate) fn collect_skills(roots: Vec<PathBuf>) -> Vec<AgentSkill> {
    let mut skills = Vec::new();
    let mut visited = HashSet::new();
    for root in roots {
        collect_skill_files(&root, &mut visited, &mut skills);
    }
    skills
}

pub(crate) fn project_skill_paths(cwd: &Path, agent: AgentKind) -> Vec<PathBuf> {
    let project_directories: &[&str] = match agent {
        AgentKind::ClaudeCode => &[".claude/skills", ".agents/skills"],
        AgentKind::OpenCode => &[".opencode/skills", ".claude/skills", ".agents/skills"],
        AgentKind::Pi => &[".pi/skills", ".agents/skills"],
        _ => &[".agents/skills"],
    };
    let mut paths = Vec::new();
    let mut seen = HashSet::new();
    for path in project_skill_roots(cwd).flat_map(|directory| {
        project_directories
            .iter()
            .map(move |path| directory.join(path))
    }) {
        if seen.insert(path.clone()) {
            paths.push(path);
        }
    }
    if project_directories.contains(&".agents/skills") {
        for path in nested_agent_skill_roots(cwd) {
            if seen.insert(path.clone()) {
                paths.push(path);
            }
        }
    }
    paths
}

pub(crate) fn global_skill_roots(agent: AgentKind) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let claude_config = std::env::var_os("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .or_else(|| home.as_ref().map(|home| home.join(".claude")));
    match agent {
        AgentKind::ClaudeCode => roots.extend(claude_config.map(|path| path.join("skills"))),
        AgentKind::OpenCode => {
            let config = std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .or_else(|| home.as_ref().map(|home| home.join(".config")));
            roots.extend(
                std::env::var_os("OPENCODE_CONFIG_DIR")
                    .map(|path| PathBuf::from(path).join("skills")),
            );
            roots.extend(config.map(|path| path.join("opencode/skills")));
            roots.extend(claude_config.map(|path| path.join("skills")));
        }
        AgentKind::Pi => roots.push(pi_agent_rust::config::Config::global_dir().join("skills")),
        AgentKind::Codex => {
            roots.push(PathBuf::from("/etc/codex/skills"));
            roots.push(codex_home_dir().join("skills"));
        }
        _ => {}
    }
    roots.extend(home.map(|home| home.join(".agents/skills")));
    roots
}

fn discover_agent_skills(cwd: &Path, agent: AgentKind) -> Vec<AgentSkill> {
    let mut roots = project_skill_paths(cwd, agent);
    roots.extend(global_skill_roots(agent));
    let mut skills = collect_skills(roots);
    let mut names = HashSet::new();
    skills.retain(|skill| names.insert(skill.name.clone()));
    skills.sort_by(|left, right| left.name.cmp(&right.name));
    skills
}

pub(crate) async fn list_agent_skills(
    cwd: &Path,
    agent: AgentKind,
    profile_id: Option<&str>,
    runtime: Option<&NativeLaunch>,
) -> Result<Vec<AgentSkill>> {
    if agent == AgentKind::Codex {
        return list_codex_skills(cwd, profile_id, runtime).await;
    }
    let cwd = cwd.to_path_buf();
    Ok(tokio::task::spawn_blocking(move || discover_agent_skills(&cwd, agent)).await?)
}

async fn resolve_skill_prompt<'a>(
    cwd: &Path,
    agent: AgentKind,
    content: &'a str,
) -> Result<Option<(String, &'a str)>> {
    let Some((name, task)) = skill_invocation(content) else {
        return Ok(None);
    };
    let Some(skill) = list_agent_skills(cwd, agent, None, None)
        .await?
        .into_iter()
        .find(|skill| skill.name == name)
    else {
        return Ok(None);
    };
    ensure_skill_allowed(name)?;
    let instructions = tokio::fs::read_to_string(&skill.path)
        .await
        .with_context(|| format!("read selected skill {}", skill.name))?;
    let directory = Path::new(&skill.path).parent().unwrap_or(cwd);
    let path = escape_command_wrapper_text(&skill.path);
    let directory = escape_command_wrapper_text(&directory.to_string_lossy());
    let name = escape_command_wrapper_text(name);
    Ok(Some((
        format!(
            "Use the following selected skill for this turn. Resolve its relative paths from {directory}.\n<skill name=\"{name}\" location=\"{path}\">\n{instructions}\n</skill>"
        ),
        task,
    )))
}

async fn prompt_with_skill<'a>(
    cwd: &Path,
    agent: AgentKind,
    content: &'a str,
) -> Result<Cow<'a, str>> {
    Ok(match resolve_skill_prompt(cwd, agent, content).await? {
        Some((instructions, task)) if task.is_empty() => Cow::Owned(instructions),
        Some((instructions, task)) => Cow::Owned(format!("{instructions}\n\n{task}")),
        None => Cow::Borrowed(content),
    })
}

async fn list_codex_threads_from_app_server(
    runtime: Option<&NativeLaunch>,
) -> Result<SessionArchiveSummary> {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut child =
        spawn_codex_app_server(&cwd, runtime).context("failed to spawn Codex thread listing")?;
    let mut stdin = child
        .stdin
        .take()
        .context("codex process did not expose stdin")?;
    let stdout = child
        .stdout
        .take()
        .context("codex process did not expose stdout")?;
    let mut lines = BufReader::new(stdout).lines();
    let (stdout_tx, mut stdout_rx) =
        mpsc::unbounded_channel::<std::result::Result<String, String>>();
    tokio::spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            let _ = stdout_tx.send(Ok(line));
        }
    });

    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();
    let initialize_id = send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "initialize",
        serde_json::json!({
            "clientInfo": {"name": CODEX_APP_SERVER_CLIENT_NAME, "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"experimentalApi": true},
        }),
    )
    .await?;
    wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, initialize_id).await?;
    send_json_rpc_notification(&mut stdin, "initialized", None).await?;

    let mut archive = SessionArchiveSummary {
        fingerprint: 0,
        projects: HashMap::new(),
        sessions: HashMap::new(),
        native_titles: HashMap::new(),
        session_files: HashMap::new(),
    };
    let mut cursor: Option<String> = None;
    loop {
        let request_id = send_json_rpc_request(
            &mut stdin,
            &mut next_request_id,
            "thread/list",
            serde_json::json!({
                "cursor": cursor,
                "limit": 100,
                "sortKey": "updated_at",
                "sortDirection": "desc"
            }),
        )
        .await?;
        let result =
            wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, request_id).await?;
        merge_codex_thread_list_page(&mut archive, &result)?;
        cursor = result
            .get("nextCursor")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        if cursor.is_none() {
            break;
        }
    }

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    raw_stdout.hash(&mut hasher);
    archive.fingerprint = hasher.finish();
    let _ = child.kill().await;
    Ok(archive)
}

fn merge_codex_thread_list_page(archive: &mut SessionArchiveSummary, result: &Value) -> Result<()> {
    let threads = result
        .get("data")
        .and_then(Value::as_array)
        .context("Codex thread/list response missing data")?;
    for thread in threads {
        let id = thread
            .get("id")
            .and_then(Value::as_str)
            .context("Codex thread/list item missing id")?
            .to_string();
        let session_file = thread
            .get("path")
            .and_then(Value::as_str)
            .map(PathBuf::from);
        if crate::session_store::is_codex_subagent(&thread["source"], &thread["threadSource"]) {
            if let Some(path) = session_file {
                archive.session_files.insert(id, path);
            }
            continue;
        }
        let cwd = thread
            .get("cwd")
            .and_then(Value::as_str)
            .context("Codex thread/list item missing cwd")?
            .to_string();
        let preview = thread
            .get("preview")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string);
        let native_title = thread
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string);
        if let Some(title) = &native_title {
            archive.native_titles.insert(id.clone(), title.clone());
        }
        let title = native_title
            .or_else(|| preview.as_deref().map(|value| truncate_preview(value, 32)))
            .unwrap_or_else(|| id.clone());
        let updated_at = thread
            .get("updatedAt")
            .and_then(Value::as_i64)
            .and_then(|seconds| chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, 0))
            .unwrap_or_else(chrono::Utc::now);
        let status = match thread.pointer("/status/type").and_then(Value::as_str) {
            Some("active") => crate::models::SessionStatus::Running,
            Some("systemError") => crate::models::SessionStatus::Failed,
            _ => crate::models::SessionStatus::Idle,
        };
        let project_id = project_id_for_path(&cwd);
        let profile = session_file
            .as_deref()
            .and_then(codex_profile_for_session_file)
            .or_else(|| crate::session_store::codex_profile_for_session(&id));

        let session = SessionSummary {
            id: id.clone(),
            project_id: project_id.clone(),
            title,
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status,
            updated_at,
            unread_count: 0,
            last_message_preview: preview.clone(),
            pending_approval: None,
            runtime_session_ref: Some(id.clone()),
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: profile.as_ref().map(|value| value.0.clone()),
            profile_name: profile.map(|value| value.1),
        };
        archive.sessions.insert(id.clone(), session);
        if let Some(path) = session_file {
            archive.session_files.insert(id, path);
        }

        archive
            .projects
            .entry(project_id.clone())
            .and_modify(|project| {
                project.session_count += 1;
                if updated_at > project.updated_at {
                    project.updated_at = updated_at;
                    project.last_session_preview = preview.clone();
                }
            })
            .or_insert_with(|| ProjectSummary {
                icon_data_uri: None,
                id: project_id,
                name: Path::new(&cwd)
                    .file_name()
                    .and_then(|name| name.to_str())
                    .filter(|name| !name.is_empty())
                    .unwrap_or(&cwd)
                    .to_string(),
                root_path: cwd,
                updated_at,
                session_count: 1,
                last_session_preview: preview,
                git_branch: None,
                git_status: None,
            });
    }
    Ok(())
}

impl CodexProvider {
    const ARCHIVE_CACHE_TTL: Duration = Duration::from_secs(2);

    fn new() -> Self {
        Self {
            cache: Arc::new(Mutex::new(None)),
            settings: None,
            #[cfg(test)]
            allow_mock_thread_listing: false,
        }
    }

    async fn load_live_catalog(&self) -> Result<SessionArchiveSummary> {
        // Mock subprocess settings are process-wide; only the provider under
        // test may enumerate threads while unrelated tests run concurrently.
        #[cfg(test)]
        if std::env::var_os("OMNI_CODE_CODEX_BIN").is_some() && !self.allow_mock_thread_listing {
            bail!("Codex thread/list is disabled for unrelated mock app-server tests");
        }
        let runtime = match &self.settings {
            Some(settings) => crate::agent_runtime_plugins::native_launch(
                &settings.get().await,
                AgentKind::Codex,
            )?,
            None => None,
        };
        list_codex_threads_from_app_server(runtime.as_ref()).await
    }

    fn cached_archive(&self) -> Option<CachedCodexArchive> {
        {
            let cache = self.cache.lock().expect("codex cache poisoned");
            if let Some(existing) = cache.as_ref()
                && existing.checked_at.elapsed() < Self::ARCHIVE_CACHE_TTL
                && existing.fingerprint
                    == crate::session_store::session_archive_fingerprint().unwrap_or(0)
            {
                return Some(existing.clone());
            }
        }

        None
    }

    async fn ensure_archive(&self) -> CachedCodexArchive {
        if let Some(existing) = self.cached_archive() {
            return existing;
        }

        let disk_summary =
            tokio::task::spawn_blocking(crate::session_store::load_session_catalog_summary)
                .await
                .expect("Codex catalog task should complete");
        // The lightweight JSONL catalog is the only source that spans every Codex profile.
        // It also avoids spawning one app-server process for every refresh.
        // Use thread/list only when no archive exists yet (for a brand-new
        // session that has not flushed its first JSONL record).
        let summary = if disk_summary.sessions.is_empty() {
            match self.load_live_catalog().await {
                Ok(summary) => summary,
                Err(error) => {
                    debug_log!("[codex] thread/list failed; using empty JSONL archive: {error}");
                    disk_summary
                }
            }
        } else {
            disk_summary
        };

        let mut cache = self.cache.lock().expect("codex cache poisoned");
        if let Some(existing) = cache.as_mut()
            && existing.fingerprint == summary.fingerprint
        {
            existing.checked_at = Instant::now();
            return existing.clone();
        }

        let messages = cache
            .as_ref()
            .map(|existing| existing.messages.clone())
            .unwrap_or_default();
        let archive = CachedCodexArchive {
            checked_at: Instant::now(),
            fingerprint: summary.fingerprint,
            projects: summary.projects,
            sessions: summary.sessions,
            native_titles: summary.native_titles,
            session_files: summary.session_files,
            messages,
        };
        *cache = Some(archive.clone());
        archive
    }

    fn load_messages_for_session(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        let mut archive = self
            .cache
            .lock()
            .expect("codex cache poisoned")
            .clone()
            .unwrap_or_else(|| {
                let summary = crate::session_store::load_session_catalog_summary();
                CachedCodexArchive {
                    checked_at: Instant::now(),
                    fingerprint: summary.fingerprint,
                    projects: summary.projects,
                    sessions: summary.sessions,
                    native_titles: summary.native_titles,
                    session_files: summary.session_files,
                    messages: HashMap::new(),
                }
            });
        if !archive.session_files.contains_key(session_id) {
            let summary = crate::session_store::load_session_catalog_summary();
            archive.session_files = summary.session_files;
        }
        let path = archive.session_files.get(session_id)?.clone();
        if let Some(existing) = archive.messages.get(session_id)
            && Some(existing.fingerprint) == crate::session_store::file_fingerprint(&path)
        {
            return Some(existing.messages.as_ref().clone());
        }
        let loaded = load_session_messages(&path)?;

        let mut cache = self.cache.lock().expect("codex cache poisoned");
        let current = cache.get_or_insert(archive);
        current.session_files.insert(session_id.to_string(), path);
        current.messages.insert(
            session_id.to_string(),
            CachedMessageSet {
                fingerprint: loaded.fingerprint,
                messages: Arc::new(loaded.messages.clone()),
            },
        );
        Some(loaded.messages)
    }
}

#[async_trait]
impl AgentProvider for CodexProvider {
    async fn message_revision(&self, session_id: &str) -> Option<String> {
        let path = self
            .cache
            .lock()
            .ok()?
            .as_ref()
            .and_then(|archive| archive.session_files.get(session_id).cloned());
        let file_revision = |path: &Path| {
            crate::session_store::file_fingerprint(path)
                .map(|revision| format!("{}:{revision}", path.display()))
        };
        if let Some(revision) = path.as_deref().and_then(file_revision) {
            return Some(revision);
        }
        Some(
            self.ensure_archive()
                .await
                .session_files
                .get(session_id)
                .and_then(|path| file_revision(path))
                .unwrap_or_else(|| "no transcript".to_owned()),
        )
    }

    async fn catalog_revision(&self) -> Option<u64> {
        crate::session_store::session_catalog_revision()
    }

    async fn list_projects(&self) -> HashMap<String, ProjectSummary> {
        self.ensure_archive().await.projects
    }

    async fn list_sessions(&self) -> HashMap<String, SessionSummary> {
        self.ensure_archive().await.sessions
    }

    async fn list_sessions_with_titles(
        &self,
    ) -> (HashMap<String, SessionSummary>, HashMap<String, String>) {
        let archive = self.ensure_archive().await;
        (archive.sessions, archive.native_titles)
    }

    async fn list_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        #[cfg(test)]
        if std::env::var_os("OMNI_CODE_CODEX_BIN").is_some() {
            return None;
        }
        let provider = self.clone();
        let session_id = session_id.to_string();
        tokio::task::spawn_blocking(move || provider.load_messages_for_session(&session_id))
            .await
            .ok()
            .flatten()
    }

    async fn default_runtime_ref(&self, session_id: &str) -> Option<String> {
        self.ensure_archive()
            .await
            .sessions
            .contains_key(session_id)
            .then(|| session_id.to_string())
    }

    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        system_prompt: Option<String>,
        reply: ChatMessage,
        provider_config: Option<ResolvedProviderConfig>,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()> {
        // Register the stop channel before waiting for a process slot so a
        // turn that is still queued can be cancelled.
        let (cancel_tx, mut cancel_rx) = mpsc::unbounded_channel();
        state.set_cancel_sender(&session.id, cancel_tx).await;
        let cancelled = async {
            let _ = cancel_rx.recv().await;
        };
        let Some(runtime_lease) = state
            .acquire_agent_runtime_process_until(&session.id, AgentKind::Codex, cancelled)
            .await
        else {
            state
                .finish_native_cancel(&session.id)
                .await
                .map_err(anyhow::Error::msg)?;
            return Ok(());
        };
        if !state.bound_domain_turn_is_active(&session.id) {
            return Ok(());
        }
        if cancel_rx.try_recv().is_ok() {
            state
                .finish_native_cancel(&session.id)
                .await
                .map_err(anyhow::Error::msg)?;
            return Ok(());
        }
        let runtime_activity = runtime_lease.activity();
        let mut last_error = None;
        for attempt in 0..=CODEX_MAX_NETWORK_RETRIES {
            if cancel_rx.try_recv().is_ok() {
                state
                    .finish_native_cancel(&session.id)
                    .await
                    .map_err(anyhow::Error::msg)?;
                return Ok(());
            }
            match runtime_lease
                .run_with_idle_timeout(run_codex(
                    state.clone(),
                    &session,
                    &input,
                    system_prompt.as_deref(),
                    &reply,
                    provider_config.clone(),
                    reasoning_effort,
                    runtime_activity.clone(),
                    runtime_lease.shutdown_grace(),
                    &mut cancel_rx,
                ))
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) => {
                    if error.is::<CodexWriterBusy>()
                        && state
                            .defer_codex_dispatch(&session.id)
                            .map_err(anyhow::Error::msg)?
                    {
                        return Ok(());
                    }
                    if error.is::<NativeOutcomeCommitError>() {
                        return Err(error);
                    }
                    if state.codex_handoff_may_have_run() {
                        if error.is::<CodexConfirmedTurnError>() {
                            return Err(error);
                        }
                        state.emit_execution_check(
                            &session.id,
                            false,
                            Some(crate::execution_health::ExecutionPhase::Unconfirmed),
                            Some(format!(
                                "Codex could not confirm the execution outcome: {error}"
                            )),
                        );
                        return Ok(());
                    }
                    let turn_can_retry = state.codex_turn_can_retry(&session.id, &reply.id).await;
                    if !should_retry_codex_stream(&error, turn_can_retry, attempt) {
                        return Err(error);
                    }
                    let retry_number = attempt + 1;
                    let delay = codex_retry_delay(retry_number);
                    state
                        .emit_progress(
                            &session.id,
                            format!(
                                "[codex:retry] network request failed; retrying in {}s ({retry_number}/{CODEX_MAX_NETWORK_RETRIES})",
                                delay.as_secs()
                            ),
                        )
                        .await;
                    debug_log!(
                        "[codex] transient upstream stream failure; retrying attempt {retry_number}/{CODEX_MAX_NETWORK_RETRIES} after {:?}: {}",
                        delay,
                        error
                    );
                    sleep(delay).await;
                    // Cancellation can arrive while no app-server receiver is
                    // alive. Never start another process after that backoff.
                    if !state.codex_turn_can_retry(&session.id, &reply.id).await {
                        return Ok(());
                    }
                    last_error = Some(error);
                }
            }
        }
        Err(last_error.expect("retry loop must retain the last error"))
    }

    async fn summarize_reply(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        content: String,
    ) -> Result<String> {
        let _runtime_lease = state
            .acquire_agent_runtime_process(&session.id, AgentKind::Codex)
            .await;
        summarize_with_codex(state, &session, &content).await
    }
}

fn is_retryable_codex_stream_error(error: &anyhow::Error) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    if [
        "401",
        "403",
        "404",
        "422",
        "429",
        "unauthorized",
        "forbidden",
        "quota",
        "rate limit",
        "invalid request",
    ]
    .iter()
    .any(|marker| message.contains(marker))
    {
        return false;
    }

    [
        "error sending request",
        "failed to connect",
        "connection refused",
        "connection reset",
        "connection closed",
        "network is unreachable",
        "dns",
        "timed out",
        "broken pipe",
        "stream disconnected before completion",
    ]
    .iter()
    .any(|marker| message.contains(marker))
}

fn should_retry_codex_stream(error: &anyhow::Error, turn_can_retry: bool, attempt: usize) -> bool {
    attempt < CODEX_MAX_NETWORK_RETRIES && turn_can_retry && is_retryable_codex_stream_error(error)
}

fn codex_retry_delay(retry_number: usize) -> Duration {
    match retry_number {
        0 | 1 => Duration::from_secs(2),
        2 => Duration::from_secs(5),
        3 => Duration::from_secs(10),
        _ => Duration::from_secs(30),
    }
}

#[derive(Clone)]
struct CachedClaudeArchive {
    checked_at: Instant,
    fingerprint: u64,
    projects: HashMap<String, ProjectSummary>,
    sessions: HashMap<String, SessionSummary>,
    native_titles: HashMap<String, String>,
    session_files: HashMap<String, PathBuf>,
    messages: HashMap<String, CachedMessageSet>,
}

#[derive(Clone)]
struct ClaudeCodeProvider {
    cache: Arc<Mutex<Option<CachedClaudeArchive>>>,
}

impl ClaudeCodeProvider {
    const ARCHIVE_CACHE_TTL: Duration = Duration::from_secs(2);

    fn new() -> Self {
        Self {
            cache: Arc::new(Mutex::new(None)),
        }
    }

    fn ensure_archive(&self) -> CachedClaudeArchive {
        {
            let cache = self.cache.lock().expect("claude cache poisoned");
            if let Some(existing) = cache.as_ref()
                && existing.checked_at.elapsed() < Self::ARCHIVE_CACHE_TTL
                && existing.fingerprint
                    == crate::claude_store::claude_archive_fingerprint().unwrap_or(0)
            {
                return existing.clone();
            }
        }

        if let Some(fingerprint) = crate::claude_store::claude_archive_fingerprint() {
            let mut cache = self.cache.lock().expect("claude cache poisoned");
            if let Some(existing) = cache.as_mut()
                && existing.fingerprint == fingerprint
            {
                existing.checked_at = Instant::now();
                return existing.clone();
            }
        }
        let summary = load_claude_archive_summary();
        let mut cache = self.cache.lock().expect("claude cache poisoned");
        if let Some(existing) = cache.as_mut()
            && existing.fingerprint == summary.fingerprint
        {
            existing.checked_at = Instant::now();
            return existing.clone();
        }

        let messages = cache
            .as_ref()
            .map(|existing| existing.messages.clone())
            .unwrap_or_default();
        let archive = CachedClaudeArchive {
            checked_at: Instant::now(),
            fingerprint: summary.fingerprint,
            projects: summary.projects,
            sessions: summary.sessions,
            native_titles: summary.native_titles,
            session_files: summary.session_files,
            messages,
        };
        *cache = Some(archive.clone());
        archive
    }

    fn load_messages_for_session(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        let archive = self.ensure_archive();
        let path = archive.session_files.get(session_id)?.clone();
        if let Some(existing) = archive.messages.get(session_id)
            && Some(existing.fingerprint) == crate::claude_store::file_fingerprint(&path)
        {
            return Some(existing.messages.as_ref().clone());
        }
        let loaded = load_claude_messages(&path)?;

        let mut cache = self.cache.lock().expect("claude cache poisoned");
        cache.get_or_insert(archive).messages.insert(
            session_id.to_string(),
            CachedMessageSet {
                fingerprint: loaded.fingerprint,
                messages: Arc::new(loaded.messages.clone()),
            },
        );
        Some(loaded.messages)
    }
}

#[async_trait]
impl AgentProvider for ClaudeCodeProvider {
    async fn catalog_revision(&self) -> Option<u64> {
        crate::claude_store::claude_archive_fingerprint()
    }

    async fn list_projects(&self) -> HashMap<String, ProjectSummary> {
        let provider = self.clone();
        tokio::task::spawn_blocking(move || provider.ensure_archive().projects)
            .await
            .expect("Claude catalog task should complete")
    }

    async fn list_sessions(&self) -> HashMap<String, SessionSummary> {
        let provider = self.clone();
        tokio::task::spawn_blocking(move || provider.ensure_archive().sessions)
            .await
            .expect("Claude catalog task should complete")
    }

    async fn list_sessions_with_titles(
        &self,
    ) -> (HashMap<String, SessionSummary>, HashMap<String, String>) {
        let provider = self.clone();
        tokio::task::spawn_blocking(move || {
            let archive = provider.ensure_archive();
            (archive.sessions, archive.native_titles)
        })
        .await
        .expect("Claude catalog task should complete")
    }

    async fn list_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        let provider = self.clone();
        let session_id = session_id.to_string();
        tokio::task::spawn_blocking(move || provider.load_messages_for_session(&session_id))
            .await
            .ok()
            .flatten()
    }

    async fn default_runtime_ref(&self, session_id: &str) -> Option<String> {
        self.list_sessions()
            .await
            .contains_key(session_id)
            .then(|| session_id.to_string())
    }

    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        system_prompt: Option<String>,
        reply: ChatMessage,
        provider_config: Option<ResolvedProviderConfig>,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()> {
        let runtime_lease = state
            .acquire_agent_runtime_process(&session.id, AgentKind::ClaudeCode)
            .await;
        let runtime_activity = runtime_lease.activity();
        runtime_lease
            .run_with_idle_timeout(run_claude_code(
                state,
                &session,
                &input,
                system_prompt.as_deref(),
                &reply,
                provider_config,
                reasoning_effort,
                runtime_activity,
                runtime_lease.shutdown_grace(),
            ))
            .await
    }

    async fn summarize_reply(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        content: String,
    ) -> Result<String> {
        let _runtime_lease = state
            .acquire_agent_runtime_process(&session.id, AgentKind::ClaudeCode)
            .await;
        summarize_with_claude_code(state, &session, &content).await
    }
}

#[derive(Clone)]
struct CachedOpenCodeArchive {
    checked_at: Instant,
    fingerprint: u64,
    db_path: PathBuf,
    projects: HashMap<String, ProjectSummary>,
    sessions: HashMap<String, SessionSummary>,
    messages: HashMap<String, CachedMessageSet>,
}

struct OpenCodeProvider {
    cache: Mutex<Option<CachedOpenCodeArchive>>,
}

impl OpenCodeProvider {
    const ARCHIVE_CACHE_TTL: Duration = Duration::from_secs(2);

    fn new() -> Self {
        Self {
            cache: Mutex::new(None),
        }
    }

    fn ensure_archive(&self) -> Option<CachedOpenCodeArchive> {
        let db_path = opencode_db_path();
        let fingerprint = file_fingerprint_for_opencode_db(&db_path)?;
        {
            let cache = self.cache.lock().expect("opencode cache poisoned");
            if let Some(existing) = cache.as_ref()
                && existing.db_path == db_path
                && existing.fingerprint == fingerprint
                && existing.checked_at.elapsed() < Self::ARCHIVE_CACHE_TTL
            {
                return Some(existing.clone());
            }
        }

        let loaded = load_opencode_archive_from_db(&db_path).ok()?;
        let mut cache = self.cache.lock().expect("opencode cache poisoned");
        if let Some(existing) = cache.as_mut()
            && existing.db_path == db_path
            && existing.fingerprint == fingerprint
        {
            existing.checked_at = Instant::now();
            return Some(existing.clone());
        }

        let messages = cache
            .as_ref()
            .filter(|existing| existing.db_path == db_path && existing.fingerprint == fingerprint)
            .map(|existing| existing.messages.clone())
            .unwrap_or_default();
        let archive = CachedOpenCodeArchive {
            checked_at: Instant::now(),
            fingerprint,
            db_path,
            projects: loaded.projects,
            sessions: loaded.sessions,
            messages,
        };
        *cache = Some(archive.clone());
        Some(archive)
    }

    fn load_messages_for_session(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        let mut archive = self.ensure_archive()?;
        if let Some(existing) = archive.messages.get(session_id) {
            return Some(existing.messages.as_ref().clone());
        }
        let loaded = load_opencode_messages_from_db(&archive.db_path, session_id).ok()?;
        archive.messages.insert(
            session_id.to_string(),
            CachedMessageSet {
                fingerprint: archive.fingerprint,
                messages: Arc::new(loaded.clone()),
            },
        );
        let mut cache = self.cache.lock().expect("opencode cache poisoned");
        *cache = Some(archive);
        Some(loaded)
    }
}

struct AcpProvider {
    state: OnceLock<std::sync::Weak<AppState>>,
    settings: Option<Arc<crate::bridge_settings::BridgeSettingsStore>>,
    archive: Mutex<AcpSessionCache>,
}

#[derive(Default)]
struct AcpSessionCache {
    sessions: HashMap<String, SessionSummary>,
    native_titles: HashMap<String, String>,
    projects: HashMap<String, ProjectSummary>,
    messages: HashMap<String, Vec<ChatMessage>>,
}

impl AcpProvider {
    fn new() -> Self {
        Self {
            state: OnceLock::new(),
            settings: None,
            archive: Mutex::new(AcpSessionCache::default()),
        }
    }

    fn ensure_state(&self) -> Option<Arc<AppState>> {
        self.state.get().and_then(std::sync::Weak::upgrade)
    }

    fn store_state(&self, state: &Arc<AppState>) {
        let _ = self.state.set(Arc::downgrade(state));
    }

    async fn acp_stdio_configs(&self) -> Vec<crate::models::AcpServerConfig> {
        let settings = if let Some(settings) = &self.settings {
            let mut settings = settings.get().await;
            crate::agent_runtime_plugins::merge_acp_servers(&mut settings);
            settings
        } else if let Some(state) = self.ensure_state() {
            state.agent_runtime_settings().await
        } else {
            return Vec::new();
        };
        settings
            .acp_servers
            .into_iter()
            .filter(|s| s.enabled)
            .filter(|s| matches!(s.profile, AcpProfile::Stdio))
            .collect()
    }

    async fn active_acp_config(
        &self,
        selected_provider: Option<&str>,
    ) -> Option<crate::models::AcpServerConfig> {
        self.acp_stdio_configs()
            .await
            .into_iter()
            .filter(|s| {
                selected_provider
                    .is_none_or(|id| id == crate::models::AUTO_PROVIDER_ID || id == s.id)
            })
            .min_by_key(|s| s.priority)
    }

    async fn spawn_and_init(
        config: &crate::models::AcpServerConfig,
    ) -> Result<(
        Child,
        impl AsyncWrite + Unpin,
        mpsc::UnboundedReceiver<std::result::Result<String, String>>,
        tokio::task::JoinHandle<std::result::Result<String, std::io::Error>>,
        Arc<tokio::sync::Mutex<String>>,
        String,
    )> {
        let command_name = config
            .command
            .clone()
            .unwrap_or_else(|| "kiro-cli".to_string());
        let args = if config.args.is_empty()
            && !crate::agent_runtime_plugins::is_plugin_provider(&config.id)
        {
            vec!["acp".to_string()]
        } else {
            config.args.clone()
        };

        let mut command = Command::new(&command_name);
        command
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for entry in &config.env {
            command.env(&entry.key, &entry.value);
        }
        if !config.auth_token.is_empty() {
            command.env("ACP_API_KEY", &config.auth_token);
        }

        let mut child = command
            .spawn()
            .with_context(|| format!("failed to spawn ACP runtime `{command_name}`"))?;
        let stdin = child
            .stdin
            .take()
            .context("ACP runtime did not expose stdin")?;
        let stdout = child
            .stdout
            .take()
            .context("ACP runtime did not expose stdout")?;
        let stderr = child
            .stderr
            .take()
            .context("ACP runtime did not expose stderr")?;

        let stderr_buffer = Arc::new(tokio::sync::Mutex::new(String::new()));
        let stderr_buffer_task = Arc::clone(&stderr_buffer);
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr).lines();
            let mut output = String::new();
            while let Some(line) = reader.next_line().await? {
                let line = strip_ansi(&line);
                if !output.is_empty() {
                    output.push('\n');
                }
                output.push_str(&line);
                let mut shared = stderr_buffer_task.lock().await;
                if !shared.is_empty() {
                    shared.push('\n');
                }
                shared.push_str(&line);
            }
            Ok::<_, std::io::Error>(output)
        });

        let (stdout_tx, stdout_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        let _ = stdout_tx.send(Ok(line));
                    }
                    Ok(None) => break,
                    Err(error) => {
                        let _ = stdout_tx.send(Err(error.to_string()));
                        break;
                    }
                }
            }
        });

        Ok((
            child,
            stdin,
            stdout_rx,
            stderr_task,
            stderr_buffer,
            command_name,
        ))
    }

    async fn initialize_acp(
        stdin: &mut (impl AsyncWrite + Unpin),
        stdout_rx: &mut mpsc::UnboundedReceiver<std::result::Result<String, String>>,
        child: &mut Child,
        stderr_buffer: &Arc<tokio::sync::Mutex<String>>,
        raw_stdout: &mut String,
        next_request_id: &mut u64,
        client_name: &str,
    ) -> Result<()> {
        let init_request =
            crate::acp_client::build_initialize_request(client_name, env!("CARGO_PKG_VERSION"));
        let init_params = crate::acp_client::serialize_to_json_value(&init_request)?;
        let init_id =
            send_json_rpc_request(stdin, next_request_id, "initialize", init_params).await?;
        wait_for_acp_json_rpc_response(
            child,
            stdout_rx,
            raw_stdout,
            stderr_buffer,
            init_id,
            acp_json_rpc_handshake_timeout(),
            "initialize",
        )
        .await?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SlashCommand<'a> {
    name: &'a str,
    args: &'a str,
}

fn parse_slash_command(input: &str) -> Option<SlashCommand<'_>> {
    let trimmed = input.trim();
    if !trimmed.starts_with('/') || trimmed.len() <= 1 {
        return None;
    }

    let without_slash = &trimmed[1..];
    let command_end = without_slash
        .find(char::is_whitespace)
        .unwrap_or(without_slash.len());
    let name = without_slash[..command_end].trim();
    if name.is_empty() || name.contains('/') {
        return None;
    }

    let args = without_slash[command_end..].trim();
    Some(SlashCommand { name, args })
}

fn escape_command_wrapper_text(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

fn claude_prompt_input(text: &str) -> String {
    let Some(command) = parse_slash_command(text) else {
        return text.to_string();
    };

    format!(
        "<command-name>/{}</command-name>\n<command-message>{}</command-message>\n<command-args>{}</command-args>",
        escape_command_wrapper_text(command.name),
        escape_command_wrapper_text(command.name),
        escape_command_wrapper_text(command.args),
    )
}

#[async_trait]
impl AgentProvider for OpenCodeProvider {
    async fn catalog_revision(&self) -> Option<u64> {
        file_fingerprint_for_opencode_db(&opencode_db_path())
    }

    async fn list_projects(&self) -> HashMap<String, ProjectSummary> {
        if let Some(archive) = self.ensure_archive() {
            return archive.projects;
        }
        match OpenCodeHttpClient::start().await {
            Ok(mut client) => {
                let result = client.list_projects().await.unwrap_or_default();
                client.shutdown().await;
                result
            }
            Err(_) => HashMap::new(),
        }
    }

    async fn list_sessions(&self) -> HashMap<String, SessionSummary> {
        if let Some(archive) = self.ensure_archive() {
            return archive.sessions;
        }
        match OpenCodeHttpClient::start().await {
            Ok(mut client) => {
                let result = client.list_sessions().await.unwrap_or_default();
                client.shutdown().await;
                result
            }
            Err(_) => HashMap::new(),
        }
    }

    async fn list_sessions_with_titles(
        &self,
    ) -> (HashMap<String, SessionSummary>, HashMap<String, String>) {
        let sessions = self.list_sessions().await;
        let titles = sessions
            .iter()
            .map(|(id, session)| (id.clone(), session.title.clone()))
            .collect();
        (sessions, titles)
    }

    async fn list_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        if let Some(messages) = self.load_messages_for_session(session_id) {
            return Some(messages);
        }
        let mut client = OpenCodeHttpClient::start().await.ok()?;
        let result = client.list_messages(session_id).await.ok();
        client.shutdown().await;
        result
    }

    async fn default_runtime_ref(&self, session_id: &str) -> Option<String> {
        self.ensure_archive().and_then(|archive| {
            archive
                .sessions
                .contains_key(session_id)
                .then(|| session_id.to_string())
        })
    }

    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        system_prompt: Option<String>,
        reply: ChatMessage,
        provider_config: Option<ResolvedProviderConfig>,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()> {
        let _ = reasoning_effort;
        run_opencode(
            state,
            &session,
            &input,
            system_prompt.as_deref(),
            &reply,
            provider_config,
        )
        .await
    }

    async fn summarize_reply(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        content: String,
    ) -> Result<String> {
        summarize_with_opencode(state, &session, &content).await
    }
}

#[async_trait]
impl AgentProvider for AcpProvider {
    async fn list_projects(&self) -> HashMap<String, ProjectSummary> {
        let archive = self.archive.lock().unwrap();
        archive.projects.clone()
    }

    async fn list_sessions(&self) -> HashMap<String, SessionSummary> {
        let configs = self.acp_stdio_configs().await;
        let legacy_id = configs
            .iter()
            .filter(|server| !crate::agent_runtime_plugins::is_plugin_provider(&server.id))
            .min_by_key(|server| server.priority)
            .map(|server| server.id.clone());
        let configs = configs.into_iter().filter(|server| {
            legacy_id.as_deref() == Some(server.id.as_str())
                || crate::agent_runtime_plugins::is_plugin_provider(&server.id)
        });
        let catalogs = futures_util::stream::iter(configs)
            .map(|config| async move { list_acp_sessions(&config).await })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        let mut archive = self.archive.lock().unwrap();
        for catalog in catalogs.into_iter().flatten() {
            archive.sessions.extend(catalog.sessions);
            archive.native_titles.extend(catalog.native_titles);
            archive.projects.extend(catalog.projects);
        }
        archive.sessions.clone()
    }

    async fn list_sessions_with_titles(
        &self,
    ) -> (HashMap<String, SessionSummary>, HashMap<String, String>) {
        let sessions = self.list_sessions().await;
        let titles = self.archive.lock().unwrap().native_titles.clone();
        (sessions, titles)
    }

    async fn list_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        let archived = {
            let archive = self.archive.lock().unwrap();
            if let Some(messages) = archive.messages.get(session_id) {
                if !messages.is_empty() {
                    return Some(messages.clone());
                }
            }
            archive.sessions.get(session_id).cloned()
        };
        let Some(config) = self
            .active_acp_config(
                archived
                    .as_ref()
                    .and_then(|session| session.provider_id.as_deref()),
            )
            .await
        else {
            return None;
        };
        if archived.is_none() && crate::agent_runtime_plugins::is_plugin_provider(&config.id) {
            return None;
        }
        let native_id = archived
            .as_ref()
            .and_then(|session| session.runtime_session_ref.as_deref())
            .unwrap_or(session_id);
        match load_acp_session_messages(&config, native_id).await {
            Ok(mut messages) => {
                messages
                    .iter_mut()
                    .for_each(|message| message.session_id = session_id.to_string());
                let mut archive = self.archive.lock().unwrap();
                archive
                    .messages
                    .insert(session_id.to_string(), messages.clone());
                Some(messages)
            }
            Err(_) => None,
        }
    }

    async fn default_runtime_ref(&self, session_id: &str) -> Option<String> {
        let archive = self.archive.lock().unwrap();
        archive
            .sessions
            .get(session_id)
            .and_then(|session| session.runtime_session_ref.clone())
    }

    async fn cancel_session(
        &self,
        _session_id: &str,
        _runtime_session_ref: Option<&str>,
    ) -> Result<bool> {
        // In-band cancellation is handled inside run_session via the cancel channel.
        // Here we just signal that cancellation was accepted.
        Ok(true)
    }

    async fn run_session(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        input: ChatMessage,
        system_prompt: Option<String>,
        reply: ChatMessage,
        provider_config: Option<ResolvedProviderConfig>,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<()> {
        self.store_state(&state);
        let runtime_lease = state
            .acquire_agent_runtime_process(&session.id, AgentKind::Acp)
            .await;
        let runtime_activity = runtime_lease.activity();
        let provider_id = provider_config
            .as_ref()
            .and_then(|config| config.provider_id.clone());
        runtime_lease
            .run_with_idle_timeout(run_acp(
                state.clone(),
                &session,
                &input,
                system_prompt.as_deref(),
                &reply,
                provider_config,
                reasoning_effort,
                runtime_activity,
                runtime_lease.shutdown_grace(),
            ))
            .await?;
        let mut session = session;
        session.provider_id = provider_id.or(session.provider_id);
        session.runtime_session_ref = state.provider_session_ref_chain(&session.id).await.pop();
        let mut archive = self.archive.lock().unwrap();
        archive.messages.remove(&session.id);
        archive.sessions.insert(session.id.clone(), session.clone());
        Ok(())
    }

    async fn summarize_reply(
        &self,
        state: Arc<AppState>,
        session: SessionSummary,
        content: String,
    ) -> Result<String> {
        self.store_state(&state);
        let Some(config) = self.active_acp_config(session.provider_id.as_deref()).await else {
            return Ok(content.chars().take(120).collect());
        };
        let _runtime_lease = state
            .acquire_agent_runtime_process(&session.id, AgentKind::Acp)
            .await;
        summarize_with_acp(&config, &content).await
    }
}

pub(crate) fn spawn_codex_mcp_server(
    profile: &str,
    cwd: &Path,
    runtime: Option<&NativeLaunch>,
) -> Result<Child> {
    let config = crate::session_store::codex_profile_config(profile).map_err(anyhow::Error::msg)?;
    spawn_codex_app_server_with_config(cwd, None, None, None, Some(&config), &[], runtime)
}

pub(crate) fn spawn_codex_app_server(cwd: &Path, runtime: Option<&NativeLaunch>) -> Result<Child> {
    spawn_codex_app_server_with_config(cwd, None, None, None, None, &[], runtime)
}

// Some Codex-compatible providers accept app-server traffic only when Codex
// reports one of its official client originators.
const CODEX_APP_SERVER_CLIENT_NAME: &str = "codex-tui";

fn codex_profile_overrides(config: &toml::Table) -> Vec<String> {
    fn inline_value(value: &toml::Value) -> String {
        match value {
            toml::Value::Table(table) => format!(
                "{{{}}}",
                table
                    .iter()
                    .map(|(key, value)| {
                        format!(
                            "{}={}",
                            serde_json::to_string(key).expect("string serializes"),
                            inline_value(value)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            toml::Value::Array(values) => format!(
                "[{}]",
                values
                    .iter()
                    .map(inline_value)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            value => value.to_string(),
        }
    }
    // Codex splits override paths on literal dots; it does not parse quoted
    // TOML keys there. Keep nested keys inside the parsed TOML value instead.
    config
        .iter()
        .map(|(key, value)| format!("{key}={}", inline_value(value)))
        .collect()
}

fn codex_mcp_startup_grace_override(profile_config: Option<&toml::Table>) -> Option<String> {
    // Codex's default one-second grace can omit slow HTTP MCP servers from
    // the model's first-turn tool catalog. Bridge starts a process per turn.
    let configured = profile_config
        .and_then(|c| c.get("mcp_optional_startup_grace_ms"))
        .is_some()
        || crate::session_store::codex_profile_config("default")
            .ok()
            .is_some_and(|c| c.contains_key("mcp_optional_startup_grace_ms"));
    (!configured).then(|| "mcp_optional_startup_grace_ms=30000".to_owned())
}

fn spawn_codex_app_server_with_config(
    cwd: &Path,
    provider_config: Option<&ResolvedProviderConfig>,
    codex_provider_name: Option<&str>,
    _reasoning_effort: Option<ReasoningEffort>,
    profile_config: Option<&toml::Table>,
    resource_overrides: &[String],
    runtime: Option<&NativeLaunch>,
) -> Result<Child> {
    let mut command = runtime
        .map(NativeLaunch::command)
        .unwrap_or_else(|| Command::new(codex_binary_path()));
    command
        .args(["app-server", "--listen", "stdio://"])
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut c_overrides: Vec<String> = Vec::new();
    let push_arg = |cmd: &mut Command, vec: &mut Vec<String>, kv: String| {
        cmd.args(["-c", &kv]);
        vec.push(kv);
    };
    let toml_string = |value: &str| serde_json::to_string(value).expect("string serializes");

    if let Some(config) = profile_config {
        for argument in codex_profile_overrides(config) {
            command.args(["-c", &argument]);
        }
    }
    for argument in resource_overrides {
        command.args(["-c", argument]);
    }
    if let Some(argument) = codex_mcp_startup_grace_override(profile_config) {
        command.args(["-c", &argument]);
    }
    // Force manual approval routing for app-server clients. `approval_policy`
    // alone is not enough when Codex config enables an automatic reviewer.
    push_arg(
        &mut command,
        &mut c_overrides,
        "approval_policy=\"on-request\"".to_string(),
    );
    push_arg(
        &mut command,
        &mut c_overrides,
        "approvals_reviewer=\"user\"".to_string(),
    );
    // Apply provider configuration via -c config overrides while preserving the
    // user's CODEX_HOME for MCP, trust, and other Codex settings.
    if let Some(config) = provider_config {
        let name = codex_provider_name.unwrap_or("omni-bridge");
        let display_name =
            find_codex_provider_display_name(name).unwrap_or_else(|| name.to_string());

        push_arg(
            &mut command,
            &mut c_overrides,
            format!("model_provider={}", toml_string(name)),
        );
        push_arg(
            &mut command,
            &mut c_overrides,
            format!("model_providers.{name}.name={}", toml_string(&display_name)),
        );
        push_arg(
            &mut command,
            &mut c_overrides,
            format!(
                "model_providers.{name}.base_url={}",
                toml_string(&config.base_url)
            ),
        );
        push_arg(
            &mut command,
            &mut c_overrides,
            format!("model_providers.{name}.requires_openai_auth=false"),
        );
        push_arg(
            &mut command,
            &mut c_overrides,
            format!("model_providers.{name}.wire_api=\"responses\""),
        );
        if !config.api_key.is_empty() {
            let auth_env_var = "OMNI_CODEX_PROVIDER_KEY";
            command.env(auth_env_var, &config.api_key);
            push_arg(
                &mut command,
                &mut c_overrides,
                format!(
                    "model_providers.{name}.env_key={}",
                    toml_string(auth_env_var)
                ),
            );
        }
        if let Some(ref model) = config.model {
            push_arg(
                &mut command,
                &mut c_overrides,
                format!("model={}", toml_string(model)),
            );
            push_arg(
                &mut command,
                &mut c_overrides,
                format!("model_providers.{name}.model={}", toml_string(model)),
            );
        }
    }
    debug_log!("[codex] full -c args: {c_overrides:#?}");

    let program = command.as_std().get_program().to_owned();
    command
        .spawn()
        .with_context(|| format!("failed to spawn `{}`", program.to_string_lossy()))
}

fn find_codex_provider_name() -> Option<String> {
    let path = codex_home_dir().join("config.toml");
    let content = std::fs::read_to_string(path).ok()?;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("model_provider") && trimmed.contains('=') {
            let value = trimmed.splitn(2, '=').nth(1)?.trim();
            return Some(value.trim_matches('"').trim_matches('\'').to_string());
        }
    }
    None
}

/// Read the `name` field from a model_providers section in config.toml.
fn find_codex_provider_display_name(provider_key: &str) -> Option<String> {
    let path = codex_home_dir().join("config.toml");
    let content = std::fs::read_to_string(path).ok()?;
    let section_header = format!("[model_providers.{provider_key}]");
    let mut in_section = false;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed == section_header {
            in_section = true;
            continue;
        }
        if in_section {
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                break;
            }
            if trimmed.starts_with("name") && trimmed.contains('=') {
                let value = trimmed.splitn(2, '=').nth(1)?.trim();
                return Some(value.trim_matches('"').trim_matches('\'').to_string());
            }
        }
    }
    None
}

/// Read the model_provider from codex's session data file for a given session ID.
/// Session files are stored at ~/.codex/sessions/YYYY/MM/DD/rollout-*-<session_id>.jsonl
fn read_codex_session_provider(session_id: &str) -> Option<String> {
    let sessions_dir = codex_home_dir().join("sessions");
    find_session_file(&sessions_dir, session_id).and_then(|path| {
        let content = std::fs::read_to_string(path).ok()?;
        let first_line = content.lines().next()?;
        let meta: serde_json::Value = serde_json::from_str(first_line).ok()?;
        meta.pointer("/payload/model_provider")
            .and_then(|v| v.as_str())
            .map(String::from)
    })
}

fn find_session_file(dir: &Path, session_id: &str) -> Option<PathBuf> {
    for entry in std::fs::read_dir(dir).ok()? {
        let entry = entry.ok()?;
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = find_session_file(&path, session_id) {
                return Some(found);
            }
        } else {
            let name = path.file_name()?.to_string_lossy();
            if name.contains(session_id) && name.ends_with(".jsonl") {
                return Some(path);
            }
        }
    }
    None
}

/// Path to the codex home directory (~/.codex)
pub(crate) fn codex_home_dir() -> PathBuf {
    if let Some(codex_home) = std::env::var_os("CODEX_HOME").map(PathBuf::from) {
        codex_home
    } else if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        home.join(".codex")
    } else {
        PathBuf::from(".codex")
    }
}

pub(crate) async fn fork_codex_thread(
    cwd: &Path,
    thread_id: &str,
    profile_id: Option<&str>,
    provider_config: Option<&ResolvedProviderConfig>,
    runtime: Option<&NativeLaunch>,
) -> Result<String> {
    let profile = profile_id
        .map(crate::session_store::codex_profile_config)
        .transpose()
        .map_err(anyhow::Error::msg)?;
    let provider_name = read_codex_session_provider(thread_id)
        .or_else(|| provider_config.and_then(|provider| provider.provider_id.clone()));
    let source = thread_id.to_owned();
    let boundary =
        tokio::task::spawn_blocking(move || crate::session_store::codex_fork_boundary(&source))
            .await?;
    let mut child = spawn_codex_app_server_with_config(
        cwd,
        provider_config,
        provider_name.as_deref(),
        None,
        profile.as_ref(),
        &[],
        runtime,
    )?;
    let mut stdin = child.stdin.take().context("Codex stdin unavailable")?;
    let stdout = child.stdout.take().context("Codex stdout unavailable")?;
    let mut stderr = child.stderr.take().context("Codex stderr unavailable")?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if tx.send(Ok(line)).is_err() {
                break;
            }
        }
    });
    tokio::spawn(async move {
        let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
    });
    let mut request = 1;
    let mut output = String::new();
    let initialize = send_json_rpc_request(&mut stdin, &mut request, "initialize", serde_json::json!({
        "clientInfo": {"name": CODEX_APP_SERVER_CLIENT_NAME, "version": env!("CARGO_PKG_VERSION")},
        "capabilities": {"experimentalApi": true},
    })).await?;
    wait_for_json_rpc_response(&mut rx, &mut output, initialize).await?;
    send_json_rpc_notification(&mut stdin, "initialized", None).await?;
    let mut params = serde_json::json!({
        "threadId": thread_id, "ephemeral": false, "deferGoalContinuation": true, "excludeTurns": true,
        "modelProvider": provider_name, "model": provider_config.and_then(|provider| provider.model.as_deref()),
    });
    if let Some(before) = &boundary {
        params["beforeTurnId"] = serde_json::json!(before);
    }
    let fork = send_json_rpc_request(&mut stdin, &mut request, "thread/fork", params).await?;
    let response = wait_for_json_rpc_response(&mut rx, &mut output, fork).await?;
    let id = response
        .pointer("/thread/id")
        .and_then(Value::as_str)
        .filter(|id| *id != thread_id && uuid::Uuid::parse_str(id).is_ok())
        .context("Codex did not return a distinct forked thread")?
        .to_owned();
    drop(stdin);
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
    Ok(id)
}

pub(crate) async fn mutate_idle_codex_goal(
    cwd: &Path,
    thread: &str,
    method: &str,
    params: Value,
    runtime: Option<&NativeLaunch>,
) -> Result<Value> {
    anyhow::ensure!(
        !crate::session_store::codex_writer_busy(&codex_home_dir(), thread),
        "This Codex thread already has a live writer. Manage its goal in that connection."
    );
    let mut child = spawn_codex_app_server(cwd, runtime)?;
    let mut stdin = child.stdin.take().context("Codex stdin unavailable")?;
    let stdout = child.stdout.take().context("Codex stdout unavailable")?;
    let mut stderr = child.stderr.take().context("Codex stderr unavailable")?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if tx.send(Ok(line)).is_err() {
                break;
            }
        }
    });
    tokio::spawn(async move {
        let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
    });
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        let mut request = 1;
        let mut output = String::new();
        let init = send_json_rpc_request(&mut stdin, &mut request, "initialize", serde_json::json!({
            "clientInfo": {"name": CODEX_APP_SERVER_CLIENT_NAME, "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"experimentalApi": true},
        })).await?;
        wait_for_json_rpc_response(&mut rx, &mut output, init).await?;
        send_json_rpc_notification(&mut stdin, "initialized", None).await?;
        anyhow::ensure!(
            !crate::session_store::codex_writer_busy(&codex_home_dir(), thread),
            "A Codex writer opened this thread. Refresh and try again."
        );
        let id = send_json_rpc_request(&mut stdin, &mut request, method, params).await?;
        wait_for_json_rpc_response(&mut rx, &mut output, id).await
    }).await.context("Codex did not confirm the goal change. Refresh its status.")?;
    drop(stdin);
    let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
    result
}

async fn start_codex_thread(
    stdin: &mut (impl tokio::io::AsyncWrite + Unpin),
    next_request_id: &mut u64,
    stdout_rx: &mut mpsc::UnboundedReceiver<std::result::Result<String, String>>,
    raw_stdout: &mut String,
    state: &AppState,
    session: &SessionSummary,
    developer_instructions: &Option<String>,
) -> Result<serde_json::Value> {
    let request_id = send_json_rpc_request(
        stdin,
        next_request_id,
        "thread/start",
        serde_json::json!({
            "cwd": state
                .project_root_path_for_session(&session.id)
                .await
                .map_err(anyhow::Error::msg)?,
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "sandbox": "workspace-write",
            "persistExtendedHistory": false,
            "developerInstructions": developer_instructions,
        }),
    )
    .await?;
    wait_for_json_rpc_response(stdout_rx, raw_stdout, request_id).await
}

fn brief_reply_developer_prompt(session: &SessionSummary) -> Option<&'static str> {
    session.brief_reply_mode.then_some(
        "回复要求：请简短说明你做了什么和结果，尽量不超过 50 个汉字。只保留关键动作、结果或结论，避免展开解释。",
    )
}

fn log_codex_thread_response(session_id: &str, response: &Value) {
    let thread_id = response
        .pointer("/thread/id")
        .or_else(|| response.pointer("/thread/threadId"))
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    let approval_policy = response
        .pointer("/thread/approvalPolicy")
        .or_else(|| response.pointer("/thread/approval_policy"))
        .or_else(|| response.pointer("/approvalPolicy"))
        .or_else(|| response.pointer("/approval_policy"))
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    let approvals_reviewer = response
        .pointer("/thread/approvalsReviewer")
        .or_else(|| response.pointer("/thread/approvals_reviewer"))
        .or_else(|| response.pointer("/approvalsReviewer"))
        .or_else(|| response.pointer("/approvals_reviewer"))
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    debug_log!(
        "[codex] thread response session={session_id} thread={thread_id} approvalPolicy={approval_policy} approvalsReviewer={approvals_reviewer}"
    );
}

fn turn_system_prompt<'a>(
    session: &SessionSummary,
    system_prompt: Option<&'a str>,
) -> Option<String> {
    let mut prompts = Vec::new();
    if let Some(prompt) = brief_reply_developer_prompt(session) {
        prompts.push(prompt.to_string());
    }
    if let Some(prompt) = system_prompt
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        prompts.push(prompt.to_string());
    }
    (!prompts.is_empty()).then(|| prompts.join("\n\n"))
}

fn combine_developer_instructions(
    base: Option<String>,
    migration: Option<String>,
) -> Option<String> {
    match (base, migration) {
        (Some(base), Some(migration)) => Some(format!("{base}\n\n{migration}")),
        (Some(base), None) => Some(base),
        (None, Some(migration)) => Some(migration),
        (None, None) => None,
    }
}

fn build_context_migration_instructions(
    messages: &[ChatMessage],
    current_input: &ChatMessage,
    pending_reply: &ChatMessage,
) -> Option<String> {
    const MAX_MESSAGES: usize = 12;
    const MAX_CHARS_PER_MESSAGE: usize = 600;
    const MAX_TOTAL_CHARS: usize = 4000;

    let mut selected = messages
        .iter()
        .filter(|message| message.id != current_input.id && message.id != pending_reply.id)
        .filter_map(|message| {
            let content = message.content.trim();
            if content.is_empty() {
                return None;
            }
            let role = match message.role {
                crate::models::MessageRole::User => "用户",
                crate::models::MessageRole::Assistant => "助手",
                crate::models::MessageRole::System => "系统",
            };
            let truncated = truncate_chars(content, MAX_CHARS_PER_MESSAGE);
            Some(format!("{role}: {truncated}"))
        })
        .collect::<Vec<_>>();

    if selected.is_empty() {
        return None;
    }

    if selected.len() > MAX_MESSAGES {
        selected = selected.split_off(selected.len() - MAX_MESSAGES);
    }

    let mut body = String::new();
    for line in selected {
        let extra_len = if body.is_empty() {
            line.chars().count()
        } else {
            line.chars().count() + 1
        };
        if body.chars().count() + extra_len > MAX_TOTAL_CHARS {
            break;
        }
        if !body.is_empty() {
            body.push('\n');
        }
        body.push_str(&line);
    }

    if body.is_empty() {
        return None;
    }

    Some(format!(
        "这是一次模型或提供方切换后的新线程。请把下面历史对话当作延续上下文，仅用于理解先前约束、决策和未完成事项，不要重复复述给用户。\n\n历史对话摘录：\n{body}"
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodexThreadDecision {
    StartFresh,
    Resume,
    ResumeWithChangedConfig,
}

fn decide_codex_thread_action(
    existing_runtime_ref: Option<&str>,
    stored_provider_name: Option<&str>,
    current_provider_name: Option<&str>,
    stored_model: Option<&str>,
    current_model: Option<&str>,
) -> CodexThreadDecision {
    if existing_runtime_ref.is_none() {
        return CodexThreadDecision::StartFresh;
    }

    match (stored_provider_name, current_provider_name) {
        (Some(stored), Some(current)) if stored != current => {
            CodexThreadDecision::ResumeWithChangedConfig
        }
        _ if stored_model != current_model => CodexThreadDecision::ResumeWithChangedConfig,
        _ => CodexThreadDecision::Resume,
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut result = String::new();
    for (index, ch) in text.chars().enumerate() {
        if index >= max_chars {
            result.push_str("...");
            break;
        }
        result.push(ch);
    }
    result
}

pub(crate) fn codex_binary_path() -> PathBuf {
    if let Some(path) = std::env::var_os("OMNI_CODE_CODEX_BIN")
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
    {
        return path;
    }

    if let Some(path) = find_executable_in_path("codex") {
        return path;
    }

    let mut candidates = Vec::new();
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        candidates.push(home.join(".bun/bin/codex"));
        candidates.push(home.join(".local/bin/codex"));

        let node_versions = home.join(".nvm/versions/node");
        if let Ok(entries) = std::fs::read_dir(node_versions) {
            let mut codex_bins = entries
                .filter_map(Result::ok)
                .map(|entry| entry.path().join("bin/codex"))
                .filter(|path| path.is_file())
                .collect::<Vec<_>>();
            codex_bins.sort();
            candidates.extend(codex_bins.into_iter().rev());
        }
    }
    candidates.push(PathBuf::from("/usr/local/bin/codex"));
    candidates.push(PathBuf::from("/usr/bin/codex"));

    candidates
        .into_iter()
        .find(|path| path.is_file())
        .unwrap_or_else(|| PathBuf::from("codex"))
}

fn opencode_binary_path() -> PathBuf {
    if let Some(path) = std::env::var_os("OMNI_CODE_OPENCODE_BIN")
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
    {
        return path;
    }

    find_executable_in_path("opencode").unwrap_or_else(|| PathBuf::from("opencode"))
}

fn opencode_config_path() -> PathBuf {
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        home.join(".config/opencode/opencode.json")
    } else {
        PathBuf::from(".config/opencode/opencode.json")
    }
}

/// Create a temporary opencode config file with the given provider's base_url.
/// Returns the path to the temp config file.
fn write_opencode_overlay_config(config: &ResolvedProviderConfig) -> Result<PathBuf> {
    let original_path = opencode_config_path();
    let original = std::fs::read_to_string(&original_path)
        .unwrap_or_else(|_| r#"{"provider":{}}"#.to_string());
    let modified = modify_opencode_config(&original, config);
    let overlay = crate::bridge_settings::project_tmp_dir("opencode-overlay");
    std::fs::create_dir_all(&overlay)?;
    let path = overlay.join("opencode.json");
    std::fs::write(&path, &modified)?;
    Ok(path)
}

/// Modify opencode config: find a provider with matching base_url AND npm package, and update it,
/// or create a new provider if none found.
fn modify_opencode_config(original: &str, config: &ResolvedProviderConfig) -> String {
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(original) else {
        return original.to_string();
    };

    let providers = value.get_mut("provider").and_then(|v| v.as_object_mut());
    let Some(providers) = providers else {
        return original.to_string();
    };

    let npm = match config.format {
        crate::models::ApiFormat::AnthropicMessages => "@ai-sdk/anthropic",
        _ => "@ai-sdk/openai-compatible",
    };

    // Find provider to update: must match both base_url AND npm package
    // This prevents updating an OpenAI-compatible provider when we need Anthropic
    let target_key = providers
        .iter()
        .find(|(_, v)| {
            let base_url_match = v
                .get("options")
                .and_then(|o| o.get("baseURL"))
                .and_then(|u| u.as_str())
                == Some(&config.base_url);
            let npm_match = v.get("npm").and_then(|n| n.as_str()) == Some(npm);
            base_url_match && npm_match
        })
        .map(|(k, _)| k.clone());

    if let Some(key) = target_key {
        // Update existing provider with matching base_url and npm
        if let Some(provider) = providers.get_mut(&key).and_then(|v| v.as_object_mut()) {
            let options = provider
                .entry("options")
                .or_insert_with(|| serde_json::json!({}));
            if let Some(obj) = options.as_object_mut() {
                obj.insert("baseURL".to_string(), serde_json::json!(config.base_url));
                if !config.api_key.is_empty() {
                    obj.insert("apiKey".to_string(), serde_json::json!(config.api_key));
                }
            }
            provider.insert("npm".to_string(), serde_json::json!(npm));
        }
    } else {
        // Create new provider with a unique name based on npm package
        let provider_name = match config.format {
            crate::models::ApiFormat::AnthropicMessages => "omni-bridge-anthropic",
            crate::models::ApiFormat::Codex => "omni-bridge-codex",
            _ => "omni-bridge",
        };
        let mut options = serde_json::json!({ "baseURL": config.base_url });
        if !config.api_key.is_empty() {
            options["apiKey"] = serde_json::json!(config.api_key);
        }
        providers.insert(
            provider_name.to_string(),
            serde_json::json!({ "npm": npm, "options": options }),
        );
    }

    serde_json::to_string_pretty(&value).unwrap_or_else(|_| original.to_string())
}

struct OpenCodeHttpClient {
    base_url: String,
    http: reqwest::Client,
    child: Child,
    stderr_task: tokio::task::JoinHandle<std::result::Result<String, std::io::Error>>,
}

impl OpenCodeHttpClient {
    async fn start() -> Result<Self> {
        Self::start_with_config(None).await
    }

    async fn start_with_config(provider_config: Option<&ResolvedProviderConfig>) -> Result<Self> {
        let mut command = Command::new(opencode_binary_path());
        command
            .arg("serve")
            .arg("--hostname")
            .arg("127.0.0.1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        // Apply provider configuration via OPENCODE_CONFIG overlay file
        if let Some(config) = provider_config {
            match write_opencode_overlay_config(config) {
                Ok(path) => {
                    command.env("OPENCODE_CONFIG", &path);
                    debug_log!(
                        "[opencode] using overlay config: base_url={}",
                        config.base_url
                    );
                }
                Err(err) => {
                    eprintln!("[opencode] warning: failed to create overlay config: {err}");
                }
            }
            if let Some(ref model) = config.model {
                command.env("OPENCODE_MODEL", model);
            }
        }

        let mut child = command
            .spawn()
            .context("failed to spawn `opencode serve`")?;
        let stdout = child
            .stdout
            .take()
            .context("opencode server did not expose stdout")?;
        let stderr = child
            .stderr
            .take()
            .context("opencode server did not expose stderr")?;
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr).lines();
            let mut output = String::new();
            while let Some(line) = reader.next_line().await? {
                if !output.is_empty() {
                    output.push('\n');
                }
                output.push_str(&strip_ansi(&line));
            }
            Ok::<_, std::io::Error>(output)
        });
        let base_url = read_opencode_server_url(stdout).await?;
        Ok(Self {
            base_url,
            http: reqwest::Client::new(),
            child,
            stderr_task,
        })
    }

    async fn shutdown(&mut self) {
        let _ = self.child.kill().await;
        self.stderr_task.abort();
    }

    async fn list_projects(&self) -> Result<HashMap<String, ProjectSummary>> {
        let sessions = self.get_json("/session").await?;
        let mut projects = HashMap::new();
        for session in sessions.as_array().into_iter().flatten() {
            let Some(directory) = session.get("directory").and_then(Value::as_str) else {
                continue;
            };
            let project_id = crate::session_store::project_id_for_path(directory);
            let updated_at = opencode_time(session.pointer("/time/updated"));
            let preview = session
                .get("title")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            projects
                .entry(project_id.clone())
                .and_modify(|project: &mut ProjectSummary| {
                    project.session_count += 1;
                    if updated_at > project.updated_at {
                        project.updated_at = updated_at;
                        project.last_session_preview = preview.clone();
                    }
                })
                .or_insert_with(|| ProjectSummary {
                    icon_data_uri: None,
                    id: project_id,
                    name: project_name_from_path(directory),
                    root_path: directory.to_string(),
                    updated_at,
                    session_count: 1,
                    last_session_preview: preview,
                    git_branch: None,
                    git_status: None,
                });
        }
        Ok(projects)
    }

    async fn list_sessions(&self) -> Result<HashMap<String, SessionSummary>> {
        let sessions = self.get_json("/session").await?;
        Ok(sessions
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(opencode_session_summary)
            .map(|session| (session.id.clone(), session))
            .collect())
    }

    async fn list_messages(&self, session_id: &str) -> Result<Vec<ChatMessage>> {
        let value = self
            .get_json(&format!("/session/{}/message", url_path_escape(session_id)))
            .await?;
        Ok(opencode_messages_from_value(session_id, &value))
    }

    async fn turn_reply(
        &self,
        session_id: &str,
        project_root: &Path,
        parent_id: &str,
    ) -> Result<OpenCodeTurnReply> {
        let route = format!("/session/{}/message", url_path_escape(session_id));
        let query = [("directory", project_root.display().to_string())];
        let value = tokio::time::timeout(
            Duration::from_secs(2),
            self.get_json_with_query(&route, &query),
        )
        .await
        .context("OpenCode did not return prompt history in time")??;
        Ok(opencode_turn_reply(&value, parent_id))
    }

    async fn create_session(&self, project_root: &Path, title: Option<&str>) -> Result<String> {
        let mut body = serde_json::json!({
            "permission": [{"permission": "bash", "pattern": "*", "action": "ask"}],
        });
        if let Some(title) = title {
            body["title"] = Value::String(title.to_owned());
        }
        let value = self
            .post_json_with_query(
                "/session",
                &[("directory", project_root.display().to_string())],
                body,
            )
            .await?;
        value
            .get("id")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .context("opencode session create did not return id")
    }

    async fn prompt_async(
        &self,
        session_id: &str,
        project_root: &Path,
        prompt: &str,
        message_id: &str,
        system: Option<&str>,
        model: Option<&str>,
        provider_id: Option<&str>,
    ) -> Result<()> {
        let mut body = serde_json::json!({
            "messageID": message_id,
            "parts": [{
                "type": "text",
                "text": prompt,
            }],
        });
        if let Some(system) = system {
            body["system"] = serde_json::Value::String(system.to_string());
        }
        if let Some(model) = model {
            // opencode expects model as an object with provider and model fields
            // Use the provider_id if provided, otherwise default to "omni-bridge"
            // Note: The provider name must match what modify_opencode_config creates
            let provider = provider_id.unwrap_or("omni-bridge");
            body["model"] = serde_json::json!({
                "provider": provider,
                "model": model,
            });
        }
        self.http
            .post(format!(
                "{}/session/{}/prompt_async",
                self.base_url,
                url_path_escape(session_id)
            ))
            .query(&[("directory", project_root.display().to_string())])
            .json(&body)
            .timeout(Duration::from_secs(15))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    async fn reply_permission(&self, request_id: &str, choice: &ApprovalChoice) -> Result<()> {
        let reply = match choice {
            ApprovalChoice::Accept => "once",
            ApprovalChoice::AcceptForSession | ApprovalChoice::AlwaysAllow => "always",
            ApprovalChoice::Decline | ApprovalChoice::Cancel => "reject",
        };
        self.post_json(
            &format!("/permission/{}/reply", url_path_escape(request_id)),
            serde_json::json!({ "reply": reply }),
        )
        .await?;
        Ok(())
    }

    async fn reply_question(
        &self,
        project_root: &Path,
        request_id: &str,
        answers: Option<Vec<Vec<String>>>,
    ) -> Result<()> {
        let (action, body) = match answers {
            Some(answers) => ("reply", serde_json::json!({"answers": answers})),
            None => ("reject", serde_json::json!({})),
        };
        let response = self
            .http
            .post(format!(
                "{}/question/{}/{action}",
                self.base_url,
                url_path_escape(request_id)
            ))
            .query(&[("directory", project_root.display().to_string())])
            .json(&body)
            .timeout(Duration::from_secs(15))
            .send()
            .await?;
        // A reply made through OpenCode itself can win the race with the app.
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }

    async fn event_stream(
        &self,
        project_root: &Path,
    ) -> Result<mpsc::UnboundedReceiver<Result<String>>> {
        let request = self
            .http
            .get(format!("{}/event", self.base_url))
            .query(&[("directory", project_root.display().to_string())])
            .send();
        let response = tokio::time::timeout(Duration::from_secs(10), request)
            .await
            .context("OpenCode event stream connection timed out")?
            .context("failed to connect opencode event stream")?
            .error_for_status()
            .context("opencode event stream failed")?;
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next());
        if !content_type.is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"))
        {
            bail!(
                "OpenCode /event did not return an event stream. This adapter requires the OpenCode v1 API."
            );
        }
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut stream = response.bytes_stream();
            let mut buffer = Vec::<u8>::new();
            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(bytes) => {
                        buffer.extend_from_slice(&bytes);
                        while let Some(index) = buffer.iter().position(|byte| *byte == b'\n') {
                            let line = buffer.drain(..=index).collect::<Vec<_>>();
                            let line = String::from_utf8_lossy(&line).trim().to_string();
                            let _ = tx.send(Ok(line));
                        }
                    }
                    Err(error) => {
                        let _ = tx.send(Err(error.into()));
                        return;
                    }
                }
            }
        });
        Ok(rx)
    }

    async fn get_json(&self, path: &str) -> Result<Value> {
        self.get_json_with_query(path, &[]).await
    }

    async fn get_json_with_query(&self, path: &str, query: &[(&str, String)]) -> Result<Value> {
        let response = self
            .http
            .get(format!("{}{}", self.base_url, path))
            .query(query)
            .send()
            .await?
            .error_for_status()?;
        Ok(response.json().await?)
    }

    async fn post_json(&self, path: &str, body: Value) -> Result<Value> {
        self.post_json_with_query(path, &[], body).await
    }

    async fn post_json_with_query(
        &self,
        path: &str,
        query: &[(&str, String)],
        body: Value,
    ) -> Result<Value> {
        let url = format!("{}{}", self.base_url, path);
        let response = self.http.post(&url).query(query).json(&body).send().await?;
        let status = response.status();
        if status.is_success() {
            Ok(response.json().await.unwrap_or(Value::Null))
        } else {
            let body_text = response.text().await.unwrap_or_default();
            eprintln!("[opencode] HTTP {status} {url} body={body_text}");
            bail!("opencode HTTP {status}: {body_text}");
        }
    }
}

async fn read_opencode_server_url(stdout: impl AsyncRead + Unpin) -> Result<String> {
    let mut lines = BufReader::new(stdout).lines();
    let deadline = tokio::time::sleep(Duration::from_secs(10));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            line = lines.next_line() => {
                let Some(line) = line? else {
                    bail!("opencode server exited before printing URL");
                };
                if let Some(url) = extract_first_http_url(&strip_ansi(&line)) {
                    return Ok(url);
                }
            }
            _ = &mut deadline => {
                bail!("timed out waiting for opencode server URL");
            }
        }
    }
}

fn extract_first_http_url(text: &str) -> Option<String> {
    text.split_whitespace()
        .find(|part| part.starts_with("http://") || part.starts_with("https://"))
        .map(|part| part.trim_end_matches('/').to_string())
}

pub fn find_executable_in_path(name: &str) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    std::env::split_paths(&paths)
        .map(|dir| dir.join(name))
        .find(|path| path.is_file())
}

async fn run_codex(
    state: Arc<AppState>,
    session: &SessionSummary,
    input: &ChatMessage,
    system_prompt: Option<&str>,
    reply: &ChatMessage,
    provider_config: Option<ResolvedProviderConfig>,
    reasoning_effort: Option<ReasoningEffort>,
    runtime_activity: Arc<crate::agent_runtime_plugins::RuntimeProcessActivity>,
    shutdown_grace: Duration,
    cancel_rx: &mut mpsc::UnboundedReceiver<()>,
) -> Result<()> {
    let runtime = state
        .native_agent_launch_for_session(AgentKind::Codex, Some(&session.id))
        .await?;
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;
    let profile_config = session
        .profile_id
        .as_deref()
        .map(crate::session_store::codex_profile_config)
        .transpose()
        .map_err(anyhow::Error::msg)?;
    let resources = crate::agent_resources::turn_policy();
    let mut resource_overrides = Vec::new();
    if resources.skills.restricted() {
        let entries =
            codex_skill_inventory(&project_root, profile_config.as_ref(), runtime.as_ref()).await?;
        let native_entries = parse_codex_skill_entries(&entries);
        let disabled_paths = native_entries
            .iter()
            .filter_map(|(skill, enabled)| (!enabled).then_some(skill.path.clone()))
            .collect::<HashSet<_>>();
        let skills = merge_codex_disk_skills(
            native_entries
                .iter()
                .filter_map(|(skill, enabled)| enabled.then_some(skill.clone()))
                .collect(),
            &project_root,
            profile_config.as_ref(),
            &disabled_paths,
            false,
        );
        if let Some((name, _)) = skill_invocation(&input.content)
            && skills.iter().any(|skill| skill.name == name)
        {
            ensure_skill_allowed(name)?;
        }
        let disabled = native_entries
            .into_iter()
            .filter(|(_, enabled)| !enabled)
            .map(|(skill, _)| skill)
            .chain(
                skills
                    .into_iter()
                    .filter(|skill| !resources.skills.allows(&skill.name)),
            )
            .map(|skill| {
                toml::Value::Table(toml::Table::from_iter([
                    ("path".into(), toml::Value::String(skill.path)),
                    ("enabled".into(), toml::Value::Boolean(false)),
                ]))
            })
            .collect();
        resource_overrides.push(format!("skills.config={}", toml::Value::Array(disabled)));
    }
    let restricted_profile = resources
        .mcp
        .restricted()
        .then(|| {
            crate::agent_resources::codex_mcp_profile(
                &project_root,
                profile_config.as_ref(),
                &resources.mcp,
            )
        })
        .transpose()?;
    let existing_runtime_ref = state.provider_session_ref(&session.id).await;
    if existing_runtime_ref.as_deref() == Some(session.id.as_str()) {
        // Pin a CLI-imported thread before attempting resume. A failed first
        // handoff must not make later retries depend on catalog availability.
        state
            .set_provider_session_ref(&session.id, existing_runtime_ref.clone())
            .await;
    }
    // A native thread keeps its original provider name in the rollout header.
    // Apply the selected bridge config under that process-local name so Codex
    // can resume even if the CLI originally used a transient -c provider.
    let native_provider_name = provider_config.as_ref().and_then(|_| {
        existing_runtime_ref
            .as_deref()
            .and_then(read_codex_session_provider)
    });
    // For new threads, use the resolved bridge provider ID. For native threads,
    // the process-local alias above receives exactly the same selected config.
    //
    // Fallback chain when the bridge did not inject a provider config:
    // 1. Codex session data file (model_provider in session_meta)
    // 2. Current config.toml's model_provider
    // 3. No override
    let codex_provider_name = native_provider_name.or_else(|| {
        match provider_config.as_ref().and_then(|c| c.provider_id.clone()) {
            Some(id) => Some(id),
            None => profile_config
                .as_ref()
                .and_then(|config| config.get("model_provider"))
                .and_then(toml::Value::as_str)
                .map(str::to_string)
                .or_else(|| profile_config.as_ref().map(|_| "openai".to_string()))
                .or_else(|| read_codex_session_provider(&session.id))
                .or_else(find_codex_provider_name),
        }
    });
    let mut child = spawn_codex_app_server_with_config(
        &project_root,
        provider_config.as_ref(),
        codex_provider_name.as_deref(),
        reasoning_effort,
        restricted_profile.as_ref().or(profile_config.as_ref()),
        &resource_overrides,
        runtime.as_ref(),
    )
    .context("failed to spawn `codex app-server`")?;

    let mut stdin = child
        .stdin
        .take()
        .context("codex process did not expose stdin")?;
    let stdout = child
        .stdout
        .take()
        .context("codex process did not expose stdout")?;
    let stderr = child
        .stderr
        .take()
        .context("codex process did not expose stderr")?;

    let stderr_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr).lines();
        let mut output = String::new();
        while let Some(line) = reader.next_line().await? {
            debug_log!("[codex:stderr] {line}");
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&line);
        }
        Ok::<_, std::io::Error>(output)
    });

    let (stdout_tx, mut stdout_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    let _ = stdout_tx.send(Ok(line));
                }
                Ok(None) => break,
                Err(error) => {
                    let _ = stdout_tx.send(Err(error.to_string()));
                    break;
                }
            }
        }
    });

    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    state.set_approval_sender(&session.id, approval_tx).await;
    let (execution_check_tx, mut execution_check_rx) = mpsc::unbounded_channel();
    state
        .set_execution_check_sender(&session.id, execution_check_tx)
        .await;
    let (steering_tx, mut steering_rx) = mpsc::unbounded_channel();
    state.set_steering_sender(&session.id, steering_tx).await;
    let (user_input_tx, mut user_input_rx) = mpsc::unbounded_channel();

    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();
    let mut parsed = CodexAppServerStreamingState::default();

    send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "initialize",
        serde_json::json!({
            "clientInfo": {
                "name": CODEX_APP_SERVER_CLIENT_NAME,
                "title": "omni-code-bridge",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "experimentalApi": true,
            }
        }),
    )
    .await?;
    wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, next_request_id - 1).await?;
    send_json_rpc_notification(&mut stdin, "initialized", None).await?;

    if resources.skills.restricted() {
        let id = send_json_rpc_request(
            &mut stdin,
            &mut next_request_id,
            "skills/list",
            serde_json::json!({"cwds":[project_root.to_string_lossy()]}),
        )
        .await?;
        let listing = wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, id).await?;
        if listing["data"].as_array().is_none_or(Vec::is_empty)
            || parse_codex_skills_response(&listing)
                .iter()
                .any(|skill| !resources.skills.allows(&skill.name))
        {
            bail!("Codex could not enforce the session's skill selection");
        }
    }

    let current_model = provider_config
        .as_ref()
        .and_then(|c| c.model.clone())
        .or_else(|| {
            profile_config
                .as_ref()
                .and_then(|config| config.get("model"))
                .and_then(toml::Value::as_str)
                .map(str::to_string)
        });
    let stored_model = state.codex_model(&session.id).await;
    let stored_provider_name = state.codex_provider_name(&session.id).await;
    let thread_decision = decide_codex_thread_action(
        existing_runtime_ref.as_deref(),
        stored_provider_name.as_deref(),
        codex_provider_name.as_deref(),
        stored_model.as_deref(),
        current_model.as_deref(),
    );
    let developer_instructions = turn_system_prompt(session, system_prompt);

    if thread_decision == CodexThreadDecision::ResumeWithChangedConfig {
        debug_log!(
            "[codex] resuming thread with changed configuration for session={}: old_provider={:?} new_provider={:?} old_model={:?} new_model={:?}",
            session.id,
            stored_provider_name,
            codex_provider_name,
            stored_model,
            current_model,
        );
    }
    // Keep the native thread and full context on continuation. Failed resume
    // must not silently fork or start a replacement thread.
    let thread_response = if let Some(thread_id) = existing_runtime_ref.as_deref() {
        let resume_id = send_json_rpc_request(
            &mut stdin,
            &mut next_request_id,
            "thread/resume",
            serde_json::json!({
                "threadId": thread_id,
                "modelProvider": codex_provider_name,
                "model": current_model,
                "approvalPolicy": "on-request",
                "approvalsReviewer": "user",
                "sandbox": "workspace-write",
                "persistExtendedHistory": false,
                "developerInstructions": developer_instructions,
            }),
        )
        .await?;
        match wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, resume_id).await {
            Ok(response) => response,
            Err(error) if error.to_string().contains("already has an active writer") => {
                return Err(CodexWriterBusy.into());
            }
            Err(error) => {
                return Err(error.context(format!(
                    "failed to resume Codex thread {thread_id}; original session retained"
                )));
            }
        }
    } else {
        let developer_instructions = combine_developer_instructions(
            developer_instructions,
            state
                .list_messages(&session.id)
                .await
                .and_then(|messages| build_context_migration_instructions(&messages, input, reply)),
        );
        start_codex_thread(
            &mut stdin,
            &mut next_request_id,
            &mut stdout_rx,
            &mut raw_stdout,
            &state,
            &session,
            &developer_instructions,
        )
        .await?
    };
    log_codex_thread_response(&session.id, &thread_response);
    let thread_id = thread_response
        .pointer("/thread/id")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            thread_response
                .pointer("/thread/threadId")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .context("codex app-server did not provide a thread id")?;
    if let Some(expected) = existing_runtime_ref.as_deref() {
        anyhow::ensure!(
            thread_id == expected,
            "Codex resumed an unexpected thread {thread_id} instead of {expected}; original session retained"
        );
    }
    state
        .set_provider_session_ref(&session.id, Some(thread_id.clone()))
        .await;
    // Store the provider name only for bridge-managed provider sessions.
    if provider_config.is_some() {
        let name = codex_provider_name.unwrap_or_else(|| "omni-bridge".to_string());
        state.set_codex_provider_name(&session.id, Some(name)).await;
        state.set_codex_model(&session.id, current_model).await;
    }
    parsed.session_id = Some(thread_id.clone());

    if let Some(response_text) = handle_codex_immediate_slash_command(
        &state,
        session,
        &mut stdin,
        &mut next_request_id,
        &mut stdout_rx,
        &mut raw_stdout,
        &thread_id,
        input,
    )
    .await?
    {
        let mut last_rendered = String::new();
        push_incremental_text(
            &state,
            &session.id,
            &reply.id,
            &mut last_rendered,
            &response_text,
        )
        .await;
        release_codex_writer(&mut child, stdin, shutdown_grace).await;
        stderr_task.abort();
        state
            .finish_assistant_message(&session.id, &reply.id)
            .await
            .map_err(anyhow::Error::msg)?;
        return Ok(());
    }

    let slash_action = classify_codex_slash_command(&input.content);
    if resources.mcp.restricted() {
        let mut cursor = Value::Null;
        loop {
            let id = send_json_rpc_request(
                &mut stdin, &mut next_request_id, "mcpServerStatus/list",
                serde_json::json!({"threadId":thread_id,"cursor":cursor,"detail":"toolsAndAuthOnly"}),
            ).await?;
            let listing = wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, id).await?;
            let servers = listing["data"]
                .as_array()
                .context("Codex could not verify the session's MCP selection")?;
            if servers.iter().any(|server| {
                server["runtimeStatus"] != "disabled"
                    && server["name"]
                        .as_str()
                        .is_none_or(|name| !resources.mcp.allows(name))
            }) {
                bail!(
                    "Codex exposed an MCP server outside the session's selection. Check project and plugin configuration."
                );
            }
            let next = &listing["nextCursor"];
            if next.is_null() {
                break;
            }
            if next == &cursor {
                bail!("Codex returned an invalid MCP listing");
            }
            cursor = next.clone();
        }
    }
    if slash_action.is_some() {
        state
            .record_codex_handoff(&thread_id, None)
            .map_err(anyhow::Error::msg)?;
    }
    let (turn_request_id, slash_status_message) = match slash_action {
        Some(CodexSlashAction::Compact) => (
            send_json_rpc_request(
                &mut stdin,
                &mut next_request_id,
                "thread/compact/start",
                serde_json::json!({
                    "threadId": thread_id,
                }),
            )
            .await?,
            Some("[codex] running /compact".to_string()),
        ),
        Some(CodexSlashAction::ReviewUncommittedChanges) => (
            send_json_rpc_request(
                &mut stdin,
                &mut next_request_id,
                "review/start",
                serde_json::json!({
                    "threadId": thread_id,
                    "target": {
                        "type": "uncommittedChanges"
                    },
                    "delivery": "inline",
                }),
            )
            .await?,
            Some("[codex] running /review".to_string()),
        ),
        Some(CodexSlashAction::ReviewCustom { instructions }) => (
            send_json_rpc_request(
                &mut stdin,
                &mut next_request_id,
                "review/start",
                serde_json::json!({
                    "threadId": thread_id,
                    "target": {
                        "type": "custom",
                        "instructions": instructions,
                    },
                    "delivery": "inline",
                }),
            )
            .await?,
            Some(format!("[codex] running /review {}", instructions)),
        ),
        Some(CodexSlashAction::GoalSet { objective }) => (
            send_json_rpc_request(
                &mut stdin,
                &mut next_request_id,
                "thread/goal/set",
                serde_json::json!({
                    "threadId": thread_id,
                    "objective": objective,
                    "status": "active",
                    "origin": "user",
                }),
            )
            .await?,
            Some(format!("[codex] goal started: {objective}")),
        ),
        Some(CodexSlashAction::GoalResume { objective }) => {
            let get = send_json_rpc_request(
                &mut stdin,
                &mut next_request_id,
                "thread/goal/get",
                serde_json::json!({"threadId": thread_id}),
            )
            .await?;
            let current = wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, get).await?;
            if current.pointer("/goal/objective").and_then(Value::as_str) != Some(objective)
                || current.pointer("/goal/status").and_then(Value::as_str) == Some("complete")
            {
                return Err(CodexConfirmedTurnError(
                    "The goal changed before it could be resumed".into(),
                )
                .into());
            }
            (
                send_json_rpc_request(
                    &mut stdin, &mut next_request_id, "thread/goal/set",
                    serde_json::json!({"threadId": thread_id, "status": "active", "origin": "user"}),
                ).await?,
                Some("[codex] goal resumed".to_string()),
            )
        }
        Some(CodexSlashAction::Rename { .. })
        | Some(CodexSlashAction::GoalClear)
        | Some(CodexSlashAction::ModelSet { .. })
        | Some(CodexSlashAction::Unsupported { .. }) => unreachable!("handled above"),
        None => {
            let (skills, disabled_paths) = if input.content.trim_start().starts_with('$') {
                let skills_request_id = send_json_rpc_request(
                    &mut stdin,
                    &mut next_request_id,
                    "skills/list",
                    serde_json::json!({
                        "cwds": [project_root.to_string_lossy()],
                        "forceReload": false,
                    }),
                )
                .await?;
                match wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, skills_request_id)
                    .await
                {
                    Ok(result) => {
                        let entries = parse_codex_skill_entries(&result);
                        let disabled_paths = entries
                            .iter()
                            .filter_map(|(skill, enabled)| (!enabled).then_some(skill.path.clone()))
                            .collect::<HashSet<_>>();
                        (
                            entries
                                .into_iter()
                                .filter_map(|(skill, enabled)| enabled.then_some(skill))
                                .collect(),
                            disabled_paths,
                        )
                    }
                    Err(error)
                        if error
                            .to_string()
                            .to_ascii_lowercase()
                            .contains("method not found") =>
                    {
                        (
                            discover_codex_skills_from_disk(&project_root),
                            HashSet::new(),
                        )
                    }
                    Err(error) => return Err(error),
                }
            } else {
                (Vec::new(), HashSet::new())
            };
            let skills = merge_codex_disk_skills(
                skills,
                &project_root,
                profile_config.as_ref(),
                &disabled_paths,
                false,
            );
            let user_input = codex_user_input(&input.content, &skills);
            state
                .record_codex_handoff(&thread_id, Some(&input.id))
                .map_err(anyhow::Error::msg)?;
            (
                send_json_rpc_request(
                    &mut stdin,
                    &mut next_request_id,
                    "turn/start",
                    serde_json::json!({
                        "threadId": thread_id,
                        "clientUserMessageId": input.id,
                        "input": user_input,
                        "effort": reasoning_effort.map(ReasoningEffort::as_str),
                    }),
                )
                .await?,
                None,
            )
        }
    };
    let mut awaiting_turn_ack = slash_status_message.is_none();
    if let Some(status_message) = slash_status_message {
        state.emit_progress(&session.id, status_message).await;
    }

    // Query the same runtime that receives turn/start. Do not block the turn
    // on inventory or substitute a management peer's connection state.
    let mcp_status_request = send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "mcpServerStatus/list",
        serde_json::json!({"threadId": thread_id, "detail": "toolsAndAuthOnly"}),
    )
    .await
    .ok();
    crate::mcp::record_session_runtime(&session.id, Value::Null);

    let idle_deadline = codex_idle_tick_duration();
    let idle_sleep = tokio::time::sleep(idle_deadline);
    tokio::pin!(idle_sleep);
    let mut pending_approval: Option<PendingApproval> = None;
    let mut sent_answers = HashMap::<String, bool>::new();
    let mut queued_approvals: VecDeque<PendingApproval> = VecDeque::new();
    let mut command_status_probe: Option<CommandStatusProbe> = None;
    let mut turn_status_probe: Option<TurnStatusProbe> = None;
    let mut thread_status_probe: Option<TurnStatusProbe> = None;
    let mut last_execution_progress: Option<Instant> = None;
    let mut execution_tick = tokio::time::interval(codex_idle_tick_duration());
    execution_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut turn_finished = false;
    let mut polled_final_reply = None;
    let mut active_turn_id: Option<String> = None;
    let mut deferred_notifications = VecDeque::<String>::new();
    let mut deferred_bytes = 0;
    let turn_ack_deadline = tokio::time::sleep(CODEX_JSON_RPC_RESPONSE_TIMEOUT);
    tokio::pin!(turn_ack_deadline);
    let mut steering_requests = HashMap::<u64, String>::new();
    let mut current_reply = reply.clone();
    let mut interrupt_requested = false;
    let mut interrupt_sent = false;
    let mut interrupt_request_id = None;
    let mut turn_interrupted = false;
    let mut last_rendered = String::new();
    let mut snapshots = CodexSnapshotBuffer::default();
    let mut background_waiting = false;
    let mut goal_mode = matches!(
        classify_codex_slash_command(&input.content),
        Some(CodexSlashAction::GoalSet { .. } | CodexSlashAction::GoalResume { .. })
    );
    if goal_mode {
        parsed.goal_status = Some("active".to_string());
    }
    let (control_tx, mut control_rx) = mpsc::channel::<ActivityControl>(1);
    parsed.background_processes().controls = Some(control_tx);
    state
        .follow_background_processes(&session.id, &parsed.background_processes)
        .await;
    let mut pending_control: Option<PendingActivityControl> = None;
    let mut terminal_poll = tokio::time::interval(Duration::from_secs(4));
    terminal_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut terminal_probe = None::<(u64, Instant)>;
    let mut terminal_pages = Vec::new();
    let mut terminal_cursor = None::<String>;
    let mut terminal_polling = false;
    let mut terminal_list_supported = true;

    loop {
        tokio::select! {
            Some(control) = control_rx.recv(), if pending_control.is_none() && !awaiting_turn_ack => {
                if control.reply.is_closed() {
                    continue;
                }
                let (method, params, process_id) = match control.command {
                    ActivityCommand::Goal { method, params } => {
                        if params["threadId"].as_str() != Some(thread_id.as_str()) {
                            let _ = control.reply.send(Err("The native session changed".into()));
                            continue;
                        }
                        (method, params, None)
                    }
                    ActivityCommand::Stop { task_id } => {
                        let process = parsed.background_processes().terminal_for_stop(&task_id);
                        let Some(process_id) = process else {
                            let _ = control.reply.send(Err("The background task changed. Refresh the task list.".into()));
                            continue;
                        };
                        (
                            "thread/backgroundTerminals/terminate",
                            serde_json::json!({"threadId": thread_id, "processId": process_id}),
                            Some(process_id),
                        )
                    }
                };
                let resumes_goal = method == "thread/goal/set" && params["status"] == "active";
                match send_json_rpc_request(&mut stdin, &mut next_request_id, method, params).await {
                    Ok(id) => pending_control = Some(PendingActivityControl {
                        id, process_id, resumes_goal, reply: control.reply,
                        deadline: tokio::time::Instant::now() + Duration::from_secs(12),
                    }),
                    Err(error) => { let _ = control.reply.send(Err(error.to_string())); }
                }
            }
            _ = async { tokio::time::sleep_until(pending_control.as_ref().expect("pending command").deadline).await; }, if pending_control.is_some() => {
                if let Some(control) = pending_control.take() {
                    let _ = control.reply.send(Err("Codex did not confirm the operation. Refresh to check its status.".into()));
                }
            }
            _ = tokio::time::sleep_until(snapshots.next_flush), if snapshots.pending.is_some() => {
                snapshots.flush(&state, &session.id, &current_reply.id, &mut last_rendered).await;
            }
            _ = &mut turn_ack_deadline, if awaiting_turn_ack => break,
            maybe_line = async {
                if !awaiting_turn_ack && let Some(line) = deferred_notifications.pop_front() {
                    Some(Ok(line))
                } else {
                    stdout_rx.recv().await
                }
            } => {
                let Some(line) = maybe_line else {
                    break;
                };
                let line = match line {
                    Ok(line) => line,
                    Err(error) => {
                        eprintln!("[codex] Lost output for {}: {error}", session.id);
                        break;
                    }
                };
                runtime_activity.touch();
                debug_log!("[codex:stdout] {line}");
                let value = serde_json::from_str::<Value>(&line)
                    .unwrap_or_else(|_| serde_json::json!({ "raw_line": line }));
                if pending_control.as_ref().is_some_and(|control| is_json_rpc_response_for(&value, control.id)) {
                    let control = pending_control.take().expect("matched control response");
                    let result = if let Some(error) = value.get("error") {
                        if control.process_id.is_some() && error["code"].as_i64() == Some(-32601) {
                            parsed.background_processes().stop_unsupported = true;
                        }
                        Err(error["message"].as_str().unwrap_or("Codex rejected the operation").to_owned())
                    } else if let Some(process_id) = control.process_id {
                        if value.pointer("/result/terminated").and_then(Value::as_bool) == Some(true) {
                            parsed.background_processes().exited(&process_id);
                            terminal_probe = None;
                            terminal_pages.clear();
                            terminal_cursor = None;
                            Ok(value["result"].clone())
                        } else {
                            Err("Codex no longer lists this process as running".into())
                        }
                    } else {
                        if control.resumes_goal {
                            goal_mode = true;
                            parsed.goal_status = Some("active".to_owned());
                        }
                        Ok(value["result"].clone())
                    };
                    let _ = control.reply.send(result);
                    continue;
                }
                // A list response does not show progress on the active turn.
                if terminal_probe.is_some_and(|(id, _)| is_json_rpc_response_for(&value, id)) {
                    terminal_probe = None;
                    let mut updated = false;
                    if let Some(page) = value.pointer("/result/data").and_then(Value::as_array) {
                        terminal_pages.extend(page.iter().cloned());
                        let cursor = value.pointer("/result/nextCursor").and_then(Value::as_str);
                        if let Some(cursor) = cursor
                            && !page.is_empty()
                            && terminal_cursor.as_deref() != Some(cursor)
                        {
                            terminal_cursor = Some(cursor.to_owned());
                            if let Ok(id) = send_json_rpc_request(
                                &mut stdin, &mut next_request_id, "thread/backgroundTerminals/list",
                                serde_json::json!({"threadId": thread_id, "limit": 100, "cursor": cursor}),
                            ).await {
                                terminal_probe = Some((id, Instant::now()));
                                continue;
                            }
                        } else if cursor.is_none() {
                            updated = parsed.background_processes()
                                .update_terminals(std::mem::take(&mut terminal_pages));
                        }
                    }
                    terminal_cursor = None;
                    terminal_pages.clear();
                    if !updated {
                        parsed.background_processes().terminal_list_unavailable();
                    }
                    terminal_list_supported = value.pointer("/error/code").and_then(Value::as_i64) != Some(-32601);
                    continue;
                }
                idle_sleep.as_mut().reset(tokio::time::Instant::now() + idle_deadline);
                if !codex_event_matches_turn(&value, &thread_id, active_turn_id.as_deref(), goal_mode) {
                    continue;
                }
                if awaiting_turn_ack && !is_json_rpc_response_for(&value, turn_request_id) {
                    deferred_bytes += line.len();
                    if deferred_bytes > 1024 * 1024 {
                        break;
                    }
                    deferred_notifications.push_back(line);
                    continue;
                }
                if !raw_stdout.is_empty() {
                    raw_stdout.push('\n');
                }
                raw_stdout.push_str(&line);
                if interrupt_request_id.is_some_and(|id| is_json_rpc_response_for(&value, id)) {
                    interrupt_request_id = None;
                    if let Some(error) = value.get("error") {
                        interrupt_requested = false;
                        interrupt_sent = false;
                        let reason = error.get("message").and_then(Value::as_str)
                            .unwrap_or("The execution tool rejected the stop request");
                        state.reject_native_cancel(&session.id, reason);
                    }
                    continue;
                }
                if let Some(request_id) = value.get("id").and_then(Value::as_u64)
                    .filter(|id| is_json_rpc_response_for(&value, *id))
                    && let Some(message_id) = steering_requests.remove(&request_id)
                {
                    if value.get("error").is_some() {
                        state.fail_steered_input(&session.id, &message_id);
                    }
                    continue;
                }
                if matches!(value.get("method").and_then(Value::as_str), Some("item/started" | "item/completed"))
                    && value.pointer("/params/item/type").and_then(Value::as_str) == Some("userMessage")
                    && let Some(client_id) = value.pointer("/params/item/clientId")
                        .or_else(|| value.pointer("/params/item/id")).and_then(Value::as_str)
                    && client_id != input.id
                {
                    snapshots.flush(&state, &session.id, &current_reply.id, &mut last_rendered).await;
                    if let Some(next_reply) = state.consume_steered_input(&session.id, client_id, &current_reply.id).await {
                        current_reply = next_reply;
                        parsed.start_input_response();
                        last_rendered.clear();
                        snapshots = CodexSnapshotBuffer::default();
                    }
                }
                if mcp_status_request.is_some_and(|id| is_json_rpc_response_for(&value, id)) {
                    if let Some(servers) = value.pointer("/result/data").filter(|v| v.is_array()) {
                        crate::mcp::record_session_runtime(&session.id, servers.clone());
                    }
                    continue;
                }
                if let Some(phase) = codex_execution_progress(&value) {
                    if last_execution_progress.is_none_or(|at| at.elapsed() >= Duration::from_secs(2)) {
                        state.emit_execution_progress(&session.id, phase);
                        last_execution_progress = Some(Instant::now());
                    }
                }
                let previous_status = parsed.current_status().map(ToString::to_string);
                if value.get("method").and_then(Value::as_str) == Some("turn/started") {
                    turn_finished = false;
                    active_turn_id = value
                        .pointer("/params/turn/id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .or(active_turn_id);
                    if let Some(native_turn_id) = &active_turn_id
                        && value.pointer("/params/threadId").and_then(Value::as_str)
                            .is_none_or(|native_thread| native_thread == thread_id)
                    {
                        state.observe_codex_native_start(&session.id, &thread_id, native_turn_id, !goal_mode);
                    }
                    if interrupt_requested && !interrupt_sent
                        && let Some(turn_id) = active_turn_id.as_deref()
                    {
                        interrupt_sent = true;
                        interrupt_request_id = Some(send_json_rpc_request(
                            &mut stdin, &mut next_request_id, "turn/interrupt",
                            serde_json::json!({"threadId": thread_id, "turnId": turn_id}),
                        ).await?);
                    }
                }
                let probe_response = command_status_probe.as_ref().is_some_and(|probe| {
                    is_json_rpc_response_for(&value, probe.request_id)
                });
                if probe_response {
                    let probe = command_status_probe
                        .take()
                        .context("command status probe disappeared unexpectedly")?;
                    if parsed.running_command.as_ref().map(|command| &command.item_id)
                        != Some(&probe.item_id)
                    {
                        continue;
                    }
                    if let Some(error) = value.get("error") {
                        debug_log!(
                            "[codex:watchdog] session={} command status check failed; continuing to wait for {}: {}",
                            session.id,
                            probe.command,
                            error
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("unknown error")
                        );
                        parsed.latest_status = Some(render_command_stalled_summary(
                            &probe.command,
                            "status check failed; continuing to wait",
                        ));
                    } else {
                        let snapshot = command_status_snapshot(
                            value.get("result").unwrap_or(&Value::Null),
                            active_turn_id.as_deref(),
                            &probe.item_id,
                        );
                        parsed.observe_command_status_snapshot(&probe.item_id, &snapshot);
                        match snapshot.turn_status.as_deref() {
                            Some("interrupted") => {
                                turn_interrupted = true;
                                break;
                            }
                            Some("completed") => {
                                parsed.running_command = None;
                                turn_finished = true;
                                polled_final_reply = codex_snapshot_final_reply(
                                    value.get("result").unwrap_or(&Value::Null), active_turn_id.as_deref(),
                                );
                            }
                            Some("failed") => return Err(CodexConfirmedTurnError(
                                snapshot.turn_error.unwrap_or_else(|| "codex turn failed".to_owned()),
                            ).into()),
                            _ => {}
                        }
                        if !turn_finished {
                            match snapshot.command_status.as_deref() {
                                Some("inProgress") if snapshot.process_id.is_some() => {
                                    let process_id = snapshot.process_id.expect("guarded above");
                                    let confirmed = parsed
                                        .confirm_running_command(&probe.item_id, process_id.clone());
                                    debug_log!(
                                        "[codex:watchdog] session={} command is confirmed in progress process_id={}: {}",
                                        session.id, process_id, probe.command
                                    );
                                    if confirmed {
                                        parsed.latest_status = Some(render_command_stalled_summary(
                                            &probe.command,
                                            "task is still running; confirmed by Codex",
                                        ));
                                    }
                                }
                                Some(status) => {
                                    if matches!(status, "completed" | "failed" | "declined") {
                                        debug_log!(
                                            "[codex:watchdog] session={} recovered terminal command status={}: {}",
                                            session.id, status, probe.command
                                        );
                                        parsed.running_command = None;
                                        parsed.latest_status = Some(render_command_summary(
                                            &probe.command,
                                            status,
                                            None,
                                        ));
                                    } else {
                                        debug_log!(
                                            "[codex:watchdog] session={} command status={status} does not confirm completion; continuing to wait: {}",
                                            session.id, probe.command
                                        );
                                        parsed.latest_status = Some(render_command_stalled_summary(
                                            &probe.command,
                                            "completion is unconfirmed; continuing to wait",
                                        ));
                                    }
                                }
                                None => {
                                    debug_log!(
                                        "[codex:watchdog] session={} command status check did not contain item={}; continuing to wait",
                                        session.id, probe.item_id
                                    );
                                    parsed.latest_status = Some(render_command_stalled_summary(
                                        &probe.command,
                                        "command status is unavailable; continuing to wait",
                                    ));
                                }
                            }
                        }
                    }
                    if !turn_finished {
                        state.emit_execution_check(
                            &session.id, false,
                            Some(execution_phase_from_snapshot(&turn_items_snapshot_for_turn(value.get("result").unwrap_or(&Value::Null), active_turn_id.as_deref()), pending_approval.is_some())),
                            value.get("error").map(|_| "unavailable".to_string()),
                        );
                    }
                }
                if thread_status_probe.as_ref().is_some_and(|probe| {
                    is_json_rpc_response_for(&value, probe.request_id)
                }) {
                    thread_status_probe = None;
                    let (phase, error) = execution_thread_status(&value, pending_approval.is_some());
                    state.emit_execution_check(&session.id, false, phase, error);
                    continue;
                }
                let orphan_probe_response = turn_status_probe.as_ref().is_some_and(|request_id| {
                    is_json_rpc_response_for(&value, request_id.request_id)
                });
                if orphan_probe_response {
                    turn_status_probe = None;
                    if thread_status_probe.is_none() {
                        let request_id = send_json_rpc_request(
                            &mut stdin, &mut next_request_id, "thread/read",
                            serde_json::json!({ "threadId": thread_id, "includeTurns": false }),
                        ).await?;
                        thread_status_probe = Some(TurnStatusProbe { request_id, started_at: Instant::now() });
                    }
                    let result = value.get("result").unwrap_or(&Value::Null);
                    let snapshot = turn_items_snapshot_for_turn(result, active_turn_id.as_deref());
                    if let Some(items) = snapshot.items.as_deref() {
                        parsed.reconcile_turn_items(items);
                    }
                    match snapshot.turn_status.as_deref() {
                        Some("interrupted") => {
                            turn_interrupted = true;
                            break;
                        }
                        Some("completed") => {
                            turn_finished = true;
                            polled_final_reply = codex_snapshot_final_reply(result, active_turn_id.as_deref());
                        }
                        Some("failed") => return Err(CodexConfirmedTurnError(
                            snapshot.turn_error.unwrap_or_else(|| "codex turn failed".to_owned()),
                        ).into()),
                        Some("inProgress")
                            if (parsed.orphan_recovery_ready()
                                || parsed.command_recovery_ready)
                                && !interrupt_requested =>
                        {
                            debug_log!(
                                "[codex:watchdog] session={} visible work items are unconfirmed but turn is still in progress; continuing to wait",
                                session.id
                            );
                            parsed.latest_status = Some("[status] waiting for Codex response".to_string());
                        }
                        _ => {}
                    }
                    if !turn_finished {
                        state.emit_execution_check(&session.id, false,
                            Some(execution_phase_from_snapshot(&snapshot, pending_approval.is_some())),
                            value.get("error").map(|_| "unavailable".to_string()));
                    }
                }
                if is_json_rpc_response_for(&value, turn_request_id) {
                    if let Some(error) = value.get("error") {
                        let message = error
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("codex request failed");
                        return Err(CodexConfirmedTurnError(message.to_owned()).into());
                    }
                    active_turn_id = value
                        .pointer("/result/turn/id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .or(active_turn_id);
                    if let Some(native_turn_id) = &active_turn_id {
                        awaiting_turn_ack = false;
                        state.observe_codex_native_start(&session.id, &thread_id, native_turn_id, !goal_mode);
                    }
                    continue;
                }

                if !terminal_polling && terminal_list_supported
                    && value.pointer("/params/item/type").and_then(Value::as_str) == Some("commandExecution")
                {
                    terminal_polling = true;
                    terminal_poll.reset_immediately();
                }
                let event = parsed.ingest_value(&value);
                // Preserve ordering at item boundaries. Ignored protocol notifications
                // between deltas should not force an intermediate database write.
                if !matches!(event, CodexAppServerEvent::Commentary { .. })
                    && (!matches!(event, CodexAppServerEvent::None | CodexAppServerEvent::Content(_))
                        || parsed.current_status() != previous_status.as_deref())
                {
                    snapshots.flush(&state, &session.id, &current_reply.id, &mut last_rendered).await;
                }
                match event {
                    CodexAppServerEvent::None => {}
                    CodexAppServerEvent::Content(text) => {
                        snapshots.pending = Some(text);
                        if tokio::time::Instant::now() >= snapshots.next_flush {
                            snapshots.flush(&state, &session.id, &current_reply.id, &mut last_rendered).await;
                        }
                    }
                    CodexAppServerEvent::Commentary { item_id, text } => {
                        let remaining = parsed.render_assistant_text().unwrap_or_default();
                        snapshots.pending = None;
                        if last_rendered != remaining {
                            state.emit_assistant_message_snapshot(&session.id, &current_reply.id, &remaining).await;
                            last_rendered = remaining;
                        }
                        state.emit_codex_commentary(&session.id, &item_id, text).await;
                    }
                    CodexAppServerEvent::Status(status) => {
                        parsed.latest_status = Some(status);
                    }
                    CodexAppServerEvent::Diff(diff) => {
                        state.emit_session_diff(SessionDiffEvent {
                            session_id: session.id.clone(),
                            conversation_turn_id: Some(input.id.clone()),
                            files: diff.files,
                            added: diff.added,
                            removed: diff.removed,
                            patch: diff.patch,
                            summary: diff.summary,
                        }).await;
                    }
                    CodexAppServerEvent::ApprovalRequested(mut pending) => {
                        if let Some(choice) = auto_approve_codex_request_for_state(&state, &session.id, &mut pending.request, &project_root).await? {
                            send_json_rpc_response(
                                &mut stdin,
                                &pending.request.request_id,
                                approval_result_for_pending(&choice, &pending),
                            )
                            .await?;
                        } else {
                            if pending_approval.is_some() {
                                queued_approvals.push_back(pending);
                            } else {
                                state.raise_approval(&session.id, pending.request.clone()).await;
                                pending_approval = Some(pending);
                            }
                        }
                    }
                    CodexAppServerEvent::UserInputRequested { request_id, params } => {
                        runtime_activity.set_waiting(true);
                        let request = codex_user_input_ui_request(&request_id, &params);
                        match state.request_pi_extension_ui(&session.id, request).await {
                            Ok(receiver) => {
                                let user_input_tx = user_input_tx.clone();
                                tokio::spawn(async move {
                                    let response = receiver.await.ok();
                                    let _ = user_input_tx.send((request_id, response, false));
                                });
                            }
                            Err(error) => {
                                send_json_rpc_error(&mut stdin, &request_id, -32603, &error).await?;
                            }
                        }
                    }
                    CodexAppServerEvent::McpElicitationRequested { request_id, params } => {
                        runtime_activity.set_waiting(true);
                        let request = crate::models::PiExtensionUiRequest {
                            request_id: request_id.clone(), method: "mcp_elicitation".into(),
                            payload: params, extension_id: Some("codex-mcp".into()), timeout_ms: None,
                        };
                        match state.request_pi_extension_ui(&session.id, request).await {
                            Ok(receiver) => {
                                let user_input_tx = user_input_tx.clone();
                                tokio::spawn(async move { let _ = user_input_tx.send((request_id, receiver.await.ok(), true)); });
                            }
                            Err(error) => { send_json_rpc_error(&mut stdin, &request_id, -32603, &error).await?; }
                        }
                    }
                    CodexAppServerEvent::UnsupportedServerRequest { request_id, method } => {
                        send_json_rpc_error(
                            &mut stdin,
                            &request_id,
                            -32601,
                            &format!("omni-code-bridge does not support app-server request `{method}`"),
                        )
                        .await?;
                    }
                    CodexAppServerEvent::ApprovalResolved { request_id } => {
                        if let Some(cancelled) = sent_answers.remove(&request_id) {
                            state.confirm_native_answer(&session.id, &request_id, cancelled);
                            continue;
                        }
                        let resolved_current = pending_approval
                            .as_ref()
                            .map(|pending| pending.request.request_id == request_id)
                            .unwrap_or(false);
                        if resolved_current {
                            let pending = pending_approval
                                .take()
                                .context("approval state disappeared unexpectedly")?;
                            let choice = pending.last_choice.unwrap_or(ApprovalChoice::Accept);
                            state.resolve_approval(&session.id, &request_id, choice).await;
                            if let Some(next) = queued_approvals.pop_front() {
                                state.raise_approval(&session.id, next.request.clone()).await;
                                pending_approval = Some(next);
                            }
                        } else {
                            eprintln!(
                                "[approval] ignoring resolved request for non-current approval session={} request={}",
                                session.id, request_id
                            );
                        }
                    }
                    CodexAppServerEvent::TurnCompleted => {
                        turn_finished = true;
                        turn_interrupted = value.pointer("/params/turn/status")
                            .and_then(Value::as_str) == Some("interrupted");
                        if turn_interrupted {
                            break;
                        }
                        // A turn can complete without a final commandExecution
                        // update (for example when the app-server batches the
                        // terminal item notification). In that case the last
                        // watchdog status remains "command still running" in
                        // the conversation forever. Publish a terminal
                        // activity before leaving the loop so the correlated
                        // running activity is closed in the domain projection.
                        if let Some(command) = parsed
                            .running_command
                            .as_ref()
                            .map(|running| running.command.clone())
                        {
                            state
                                .emit_progress(
                                    &session.id,
                                    render_command_summary(&command, "completed", None),
                                )
                                .await;
                            parsed.running_command = None;
                        }
                        if parsed.has_background_processes() && !background_waiting {
                            background_waiting = true;
                            state
                                .emit_progress(
                                    &session.id,
                                    "[codex] turn completed; waiting for background tasks",
                                )
                                .await;
                        } else if goal_mode && !parsed.goal_is_terminal() {
                            state
                                .emit_progress(
                                    &session.id,
                                    "[codex] goal active; waiting for automatic continuation",
                                )
                                .await;
                        }
                    }
                    CodexAppServerEvent::TurnFailed(message) => {
                        if value.get("method").and_then(Value::as_str) == Some("turn/completed")
                            || !state.codex_handoff_may_have_run()
                        {
                            return Err(CodexConfirmedTurnError(message).into());
                        }
                        state.emit_progress(&session.id, message).await;
                    }
                }
                let next_status = parsed.current_status().map(ToString::to_string);
                if next_status.is_some() && next_status != previous_status {
                    if let Some(activity) = parsed.current_activity() {
                        state.emit_provider_activity(&session.id, activity).await;
                    }
                }
                runtime_activity.set_active_work(
                    parsed.running_command.is_some()
                        || parsed.has_background_processes()
                        || !parsed.active_items.is_empty(),
                );
                runtime_activity.set_waiting(pending_approval.is_some());
                if turn_finished
                    && pending_control.is_none()
                    && !parsed.has_background_processes()
                    && (!goal_mode || parsed.goal_is_terminal())
                {
                    break;
                }
            }
            _ = terminal_poll.tick(), if terminal_polling && terminal_list_supported => {
                if terminal_probe.is_some_and(|(_, started)| started.elapsed() >= Duration::from_secs(4)) {
                    terminal_probe = None;
                    terminal_pages.clear();
                    terminal_cursor = None;
                    parsed.background_processes().terminal_list_unavailable();
                } else if terminal_probe.is_none() {
                    match send_json_rpc_request(
                        &mut stdin, &mut next_request_id, "thread/backgroundTerminals/list",
                        serde_json::json!({"threadId": thread_id, "limit": 100}),
                    ).await {
                        Ok(id) => terminal_probe = Some((id, Instant::now())),
                        Err(_) => {
                            terminal_list_supported = false;
                            parsed.background_processes().terminal_list_unavailable();
                        }
                    }
                }
            }
            Some(message) = steering_rx.recv(), if active_turn_id.is_some() && !turn_finished && !interrupt_requested => {
                let request_id = send_json_rpc_request(
                    &mut stdin, &mut next_request_id, "turn/steer",
                    serde_json::json!({
                        "threadId": thread_id,
                        "expectedTurnId": active_turn_id,
                        "clientUserMessageId": message.id,
                        "input": codex_image_input(&message.provider_content()),
                    }),
                ).await?;
                steering_requests.insert(request_id, message.id);
            }
            Some(choice) = approval_rx.recv(), if pending_approval.is_some() => {
                let request = pending_approval
                    .as_mut()
                    .context("approval state disappeared unexpectedly")?;
                send_json_rpc_response(
                    &mut stdin,
                    &request.request.request_id,
                    approval_result_for_pending(&choice, &request),
                )
                .await?;
                if state.approval_requires_confirmation(&session.id, &request.request.request_id) {
                    request.last_choice = Some(choice);
                    continue;
                }
                let request_id = request.request.request_id.clone();
                pending_approval = None;
                state.resolve_approval(&session.id, &request_id, choice).await;
                if let Some(next) = queued_approvals.pop_front() {
                    state.raise_approval(&session.id, next.request.clone()).await;
                    pending_approval = Some(next);
                }
            }
            Some((request_id, response, is_mcp)) = user_input_rx.recv() => {
                runtime_activity.set_waiting(false);
                sent_answers.insert(request_id.clone(), response.as_ref().is_none_or(|item| item.cancelled));
                if is_mcp {
                    let value = response.filter(|response| !response.cancelled).and_then(|response| response.value)
                        .filter(|value| crate::mcp::validate_elicitation_response(value).is_ok())
                        .unwrap_or_else(|| serde_json::json!({"action":"cancel","content":null,"_meta":null}));
                    send_json_rpc_response(&mut stdin, &request_id, value).await?;
                    continue;
                }
                match response {
                    Some(response) if !response.cancelled => {
                        send_json_rpc_response(
                            &mut stdin,
                            &request_id,
                            codex_user_input_result(response.value),
                        )
                        .await?;
                    }
                    _ => {
                        send_json_rpc_response(
                            &mut stdin,
                            &request_id,
                            serde_json::json!({ "answers": {} }),
                        )
                        .await?;
                    }
                }
            }
            requested = async {
                tokio::select! {
                    Some(()) = execution_check_rx.recv() => true,
                    _ = execution_tick.tick() => false,
                }
            } => {
                let probe_timeout = codex_idle_tick_duration().saturating_mul(2).max(Duration::from_millis(500));
                let timed_out = turn_status_probe.as_ref().is_some_and(|probe| probe.started_at.elapsed() >= probe_timeout)
                    || command_status_probe.as_ref().is_some_and(|probe| probe.started_at.elapsed() >= probe_timeout)
                    || thread_status_probe.as_ref().is_some_and(|probe| probe.started_at.elapsed() >= probe_timeout);
                if timed_out {
                    thread_status_probe = None;
                    turn_status_probe = None;
                    command_status_probe = None;
                    let phase = if pending_approval.is_some() { crate::execution_health::ExecutionPhase::AwaitingApproval } else { crate::execution_health::ExecutionPhase::Unconfirmed };
                    state.emit_execution_check(&session.id, false, Some(phase), Some("timeout".to_string()));
                }
                let health = state.execution_health(&session.id);
                let automatic = health.as_ref().is_some_and(|health| {
                    health.needs_attention(chrono::Utc::now())
                        && health.last_checked_at.is_none_or(|at| chrono::Utc::now().signed_duration_since(at).num_seconds() >= 60)
                });
                if (requested || automatic) && turn_status_probe.is_none() && command_status_probe.is_none() {
                    let request_id = send_json_rpc_request(
                        &mut stdin, &mut next_request_id, "thread/turns/list",
                        serde_json::json!({ "threadId": thread_id, "cursor": null, "limit": 1, "sortDirection": "desc", "itemsView": "full" }),
                    ).await?;
                    turn_status_probe = Some(TurnStatusProbe { request_id, started_at: Instant::now() });
                    state.emit_execution_check(&session.id, true, None, None);
                }
            }
            Some(()) = cancel_rx.recv(), if !interrupt_requested => {
                interrupt_requested = true;
                if let Some(turn_id) = active_turn_id.as_deref() {
                    interrupt_sent = true;
                    interrupt_request_id = Some(send_json_rpc_request(
                        &mut stdin,
                        &mut next_request_id,
                        "turn/interrupt",
                        serde_json::json!({
                            "threadId": thread_id,
                            "turnId": turn_id,
                        }),
                    )
                    .await?);
                }
            }
            _ = &mut idle_sleep => {
                let previous_status = parsed.current_status().map(ToString::to_string);
                let watchdog_action = parsed.mark_idle_waiting(pending_approval.is_some());
                // Silence and unsuccessful probes are diagnostic only. Codex
                // owns the work; only a terminal event or user cancellation
                // can end the turn.
                match watchdog_action {
                    Some(CommandWatchdogAction::SoftRecovery { command }) => {
                        debug_log!(
                            "[codex:watchdog] session={} command stalled; waiting once more: {}",
                            session.id, command
                        );
                    }
                    Some(CommandWatchdogAction::Probe { item_id, command }) if command_status_probe.is_none() && turn_status_probe.is_none() => {
                        if command_status_probe.take().is_some() {
                            debug_log!(
                                "[codex:watchdog] session={} command status probe is still unanswered; retrying: {}",
                                session.id, command
                            );
                            parsed.latest_status = Some(render_command_stalled_summary(
                                &command,
                                "waiting for Codex to confirm whether the task is still running",
                            ));
                        }
                        let request_id = send_json_rpc_request(
                            &mut stdin,
                            &mut next_request_id,
                            "thread/turns/list",
                            serde_json::json!({
                                "threadId": thread_id,
                                "cursor": null,
                                "limit": 1,
                                "sortDirection": "desc",
                                "itemsView": "full",
                            }),
                        )
                        .await?;
                        command_status_probe = Some(CommandStatusProbe {
                            request_id,
                            item_id,
                            command: command.clone(),
                            started_at: Instant::now(),
                        });
                        state.emit_execution_check(&session.id, true, None, None);
                        debug_log!(
                            "[codex:watchdog] session={} checking command status after missing completion event: {}",
                            session.id, command
                        );
                    }
                    Some(CommandWatchdogAction::ProbeTurn) if command_status_probe.is_none() && turn_status_probe.is_none() => {
                        if turn_status_probe.take().is_some() {
                            debug_log!(
                                "[codex:watchdog] session={} turn status probe is still unanswered; retrying orphan check",
                                session.id
                            );
                        }
                        let request_id = send_json_rpc_request(
                            &mut stdin,
                            &mut next_request_id,
                            "thread/turns/list",
                            serde_json::json!({
                                "threadId": thread_id,
                                "cursor": null,
                                "limit": 1,
                                "sortDirection": "desc",
                                "itemsView": "full",
                            }),
                        )
                        .await?;
                        turn_status_probe = Some(TurnStatusProbe { request_id, started_at: Instant::now() });
                        state.emit_execution_check(&session.id, true, None, None);
                        debug_log!(
                            "[codex:watchdog] session={} checking turn status for an orphaned internal task",
                            session.id
                        );
                    }
                    _ => {}
                }
                let next_status = parsed.current_status().map(ToString::to_string);
                if next_status.is_some() && next_status != previous_status {
                    if let Some(activity) = parsed.current_activity() {
                        state.emit_provider_activity(&session.id, activity).await;
                    }
                }
                idle_sleep.as_mut().reset(tokio::time::Instant::now() + idle_deadline);
            }
        }
    }

    if turn_interrupted {
        snapshots
            .flush(&state, &session.id, &current_reply.id, &mut last_rendered)
            .await;
        release_codex_writer(&mut child, stdin, shutdown_grace).await;
        stderr_task.abort();
        state
            .finish_native_cancel(&session.id)
            .await
            .map_err(NativeOutcomeCommitError)?;
        return Ok(());
    }
    if !turn_finished {
        snapshots
            .flush(&state, &session.id, &current_reply.id, &mut last_rendered)
            .await;
        stderr_task.abort();
        state.emit_execution_check(
            &session.id,
            false,
            Some(crate::execution_health::ExecutionPhase::Unconfirmed),
            Some("Lost the execution connection before its outcome could be confirmed".into()),
        );
        return Ok(());
    }

    let text = select_codex_final_reply(
        polled_final_reply,
        parsed.finish_text(),
        parsed.last_completed_agent_message_text(),
    )
    .or_else(|| fallback_text(&raw_stdout))
    .unwrap_or_default();
    // The final item is authoritative and may not share a prefix with the last
    // commentary snapshot, so it must bypass streaming-prefix throttling.
    state
        .emit_assistant_message_snapshot(&session.id, &current_reply.id, &text)
        .await;

    release_codex_writer(&mut child, stdin, shutdown_grace).await;
    stderr_task.abort();
    state
        .finish_assistant_message(&session.id, &current_reply.id)
        .await
        .map_err(NativeOutcomeCommitError)?;
    Ok(())
}

async fn release_codex_writer(
    child: &mut Child,
    stdin: tokio::process::ChildStdin,
    shutdown_grace: Duration,
) {
    // Follow-up requests can arrive as soon as Bridge publishes the terminal
    // event. Reap the App Server first so its native writer lock is released.
    drop(stdin);
    if !matches!(
        tokio::time::timeout(shutdown_grace, child.wait()).await,
        Ok(Ok(_))
    ) {
        let _ = child.kill().await;
    }
}

async fn handle_codex_immediate_slash_command(
    state: &AppState,
    session: &SessionSummary,
    stdin: &mut (impl AsyncWrite + Unpin),
    next_request_id: &mut u64,
    stdout_rx: &mut mpsc::UnboundedReceiver<Result<String, String>>,
    raw_stdout: &mut String,
    thread_id: &str,
    input: &ChatMessage,
) -> Result<Option<String>> {
    let Some(command) = classify_codex_slash_command(&input.content) else {
        return Ok(None);
    };

    let (method, params, response_text, updated_title) = match command {
        CodexSlashAction::Rename { title } => (
            "thread/name/set",
            serde_json::json!({
                "threadId": thread_id,
                "name": title,
            }),
            format!("Session renamed to: {title}"),
            Some(title.to_string()),
        ),
        CodexSlashAction::GoalSet { .. } | CodexSlashAction::GoalResume { .. } => return Ok(None),
        CodexSlashAction::GoalClear => (
            "thread/goal/clear",
            serde_json::json!({
                "threadId": thread_id,
                "origin": "user",
            }),
            "Goal cleared.".to_string(),
            None,
        ),
        CodexSlashAction::ModelSet { model } => (
            "thread/settings/update",
            serde_json::json!({
                "threadId": thread_id,
                "model": model,
            }),
            format!("Model changed to: {model}"),
            None,
        ),
        CodexSlashAction::Unsupported { name } => {
            return Ok(Some(format!(
                "Unsupported Codex command: /{name}. Supported commands: /compact, /review, /rename, /goal, /clear-goal, /model <id>."
            )));
        }
        CodexSlashAction::Compact
        | CodexSlashAction::ReviewUncommittedChanges
        | CodexSlashAction::ReviewCustom { .. } => return Ok(None),
    };

    let request_id = send_json_rpc_request(stdin, next_request_id, method, params).await?;
    let response = wait_for_json_rpc_response(stdout_rx, raw_stdout, request_id).await?;
    if let Some(error) = response.get("error") {
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("codex request failed");
        bail!("{message}");
    }

    if let Some(title) = updated_title {
        state
            .update_session_title(&session.id, title)
            .await
            .map_err(anyhow::Error::msg)?;
    }
    if let CodexSlashAction::ModelSet { model } = command {
        state
            .update_session_settings(&session.id, None, None, Some(Some(model.to_string())))
            .await
            .map_err(anyhow::Error::msg)?;
        state
            .set_codex_model(&session.id, Some(model.to_string()))
            .await;
    }
    Ok(Some(response_text))
}

fn claude_question_request(request_id: &str, input: &Value) -> PiExtensionUiRequest {
    let questions = input["questions"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, question)| {
            serde_json::json!({
                "id": index.to_string(),
                "header": question["header"],
                "question": question["question"],
                "options": question["options"],
                "multiple": question["multiSelect"] == true,
                "isOther": true,
            })
        })
        .collect::<Vec<_>>();
    PiExtensionUiRequest {
        request_id: request_id.to_owned(),
        method: "custom".into(),
        payload: serde_json::json!({"type": "agent_question", "questions": questions}),
        extension_id: Some("claude-code".into()),
        timeout_ms: None,
    }
}

fn question_answers(
    response: &PiExtensionUiResponseInput,
    count: usize,
) -> Option<Vec<Vec<String>>> {
    let values = response.value.as_ref()?.as_object()?;
    if response.cancelled || values.len() != count || count == 0 {
        return None;
    }
    (0..count)
        .map(|index| {
            let answers = values.get(&index.to_string())?.as_array()?;
            if answers.is_empty() {
                return None;
            }
            answers
                .iter()
                .map(|value| value.as_str().map(str::to_owned))
                .collect()
        })
        .collect()
}

fn claude_question_decision(mut input: Value, response: PiExtensionUiResponseInput) -> Value {
    let answers = input["questions"].as_array().and_then(|questions| {
        let answers = question_answers(&response, questions.len())?;
        questions
            .iter()
            .zip(answers)
            .map(|(question, answers)| {
                Some((
                    question["question"].as_str()?.to_owned(),
                    Value::String(answers.join(", ")),
                ))
            })
            .collect::<Option<serde_json::Map<_, _>>>()
    });
    if let Some(answers) = answers {
        input["answers"] = Value::Object(answers);
        serde_json::json!({"behavior":"allow", "updatedInput":input})
    } else {
        serde_json::json!({"behavior":"deny", "message":"The user did not answer the questions."})
    }
}

fn claude_permission_response(request_id: &str, response: Value) -> Value {
    serde_json::json!({"type":"control_response", "response":{
        "subtype":"success", "request_id":request_id, "response":response,
    }})
}

async fn run_claude_code(
    state: Arc<AppState>,
    session: &SessionSummary,
    input: &ChatMessage,
    system_prompt: Option<&str>,
    reply: &ChatMessage,
    provider_config: Option<ResolvedProviderConfig>,
    reasoning_effort: Option<ReasoningEffort>,
    runtime_activity: Arc<crate::agent_runtime_plugins::RuntimeProcessActivity>,
    shutdown_grace: Duration,
) -> Result<()> {
    let state_dir = claude_state_dir();
    ensure_runtime_dirs(&state_dir).await?;
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;
    let prompt = prompt_with_skill(&project_root, AgentKind::ClaudeCode, &input.content).await?;
    let resources = crate::agent_resources::turn_policy();
    let mcp_config = if resources.mcp.restricted() {
        let config = tempfile::Builder::new()
            .suffix(".json")
            .tempfile()
            .context("Create Claude session MCP configuration")?;
        serde_json::to_writer(
            config.as_file(),
            &crate::agent_resources::claude_mcp_override(&project_root, &resources.mcp),
        )?;
        Some(config)
    } else {
        None
    };
    let current_provider_id = provider_config.as_ref().and_then(|c| c.provider_id.clone());
    let current_model = provider_config.as_ref().and_then(|c| c.model.clone());
    let stored_provider_id = state.claude_provider_id(&session.id).await;
    let stored_model = state.claude_model(&session.id).await;
    let existing_runtime_ref = state.provider_session_ref(&session.id).await;
    let can_resume_existing_session = existing_runtime_ref.is_some()
        && stored_provider_id == current_provider_id
        && stored_model == current_model;
    let should_fork_existing_session =
        existing_runtime_ref.is_some() && !can_resume_existing_session;
    if should_fork_existing_session {
        debug_log!(
            "[claude] forking session for session={}: provider/model changed old_provider={:?} new_provider={:?} old_model={:?} new_model={:?}",
            session.id,
            stored_provider_id,
            current_provider_id,
            stored_model,
            current_model,
        );
    }
    let runtime_ref = select_claude_runtime_ref(
        &session.id,
        existing_runtime_ref.as_deref(),
        can_resume_existing_session,
    );
    let run_id = uuid::Uuid::new_v4().to_string();
    let current_exe = std::env::current_exe().context("failed to resolve current executable")?;
    let hook_command = format!(
        "{} claude-permission-hook --state-dir {} --session-id {} --run-id {}",
        shell_quote(current_exe.to_string_lossy().as_ref()),
        shell_quote(state_dir.display().to_string().as_str()),
        shell_quote(session.id.as_str()),
        shell_quote(run_id.as_str()),
    );
    let hook_command = format!(
        "{hook_command} --project-root {}",
        shell_quote(project_root.display().to_string().as_str())
    );
    // Build settings, including env overrides to suppress global ~/.claude/settings.json env
    let mut settings_value = serde_json::json!({
        "permissions": {
            "allow": ["Bash(*)", "WebSearch(*)", "WebFetch(*)"],
            "defaultMode": "acceptEdits"
        },
        "hooks": {
            "PreToolUse": [{
                "hooks": [{"type": "command", "command": hook_command}]
            }],
            "PostToolUse": [{
                "hooks": [{"type": "command", "command": hook_command}]
            }]
        }
    });

    // Apply provider configuration
    if let Some(ref config) = provider_config {
        // Inject env overrides into settings so they take precedence over
        // ~/.claude/settings.json env (ANTHROPIC_AUTH_TOKEN, ANTHROPIC_BASE_URL, etc.)
        let mut env_overrides = serde_json::Map::new();
        if !config.api_key.is_empty() {
            env_overrides.insert(
                "ANTHROPIC_AUTH_TOKEN".to_string(),
                serde_json::json!(config.api_key),
            );
            env_overrides.insert(
                "ANTHROPIC_API_KEY".to_string(),
                serde_json::json!(config.api_key),
            );
        }
        if !config.base_url.is_empty() {
            env_overrides.insert(
                "ANTHROPIC_BASE_URL".to_string(),
                serde_json::json!(config.base_url),
            );
        }
        if !env_overrides.is_empty() {
            settings_value["env"] = serde_json::Value::Object(env_overrides);
        }
    }

    let mut command = state
        .native_agent_launch_for_session(AgentKind::ClaudeCode, Some(&session.id))
        .await?
        .as_ref()
        .map(NativeLaunch::command)
        .unwrap_or_else(|| Command::new("claude"));
    if resources.skills.restricted() {
        command.args(["--disallowed-tools", "Skill", "--disable-slash-commands"]);
    }
    if let Some(config) = &mcp_config {
        command
            .arg("--strict-mcp-config")
            .arg("--mcp-config")
            .arg(config.path());
    }
    command
        .arg("-p")
        .arg("--verbose")
        .args([
            "--input-format",
            "stream-json",
            "--permission-prompt-tool",
            "stdio",
        ])
        .arg("--output-format")
        .arg("stream-json")
        .arg("--include-partial-messages")
        .arg("--settings")
        .arg(settings_value.to_string());
    if let Some(reasoning_effort) = reasoning_effort {
        command.arg("--effort").arg(reasoning_effort.as_str());
    }

    // Also set env vars directly on the process as a fallback
    if let Some(ref config) = provider_config {
        if !config.api_key.is_empty() {
            command.env("ANTHROPIC_AUTH_TOKEN", &config.api_key);
            command.env("ANTHROPIC_API_KEY", &config.api_key);
        }
        if !config.base_url.is_empty() {
            command.env("ANTHROPIC_BASE_URL", &config.base_url);
        }
        if let Some(ref model) = config.model {
            command.arg("--model").arg(model);
        }
    }

    let combined_system_prompt = {
        let base = turn_system_prompt(session, system_prompt);
        base
    };
    if let Some(system_prompt) = combined_system_prompt {
        command.arg("--append-system-prompt").arg(system_prompt);
    }
    if should_fork_existing_session {
        command.arg("-r").arg(&runtime_ref).arg("--fork-session");
    } else if can_resume_existing_session {
        command.arg("-r").arg(&runtime_ref);
    } else {
        command.arg("--session-id").arg(&runtime_ref);
    }
    command
        .current_dir(&project_root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = command.spawn().context("failed to spawn `claude`")?;
    state
        .set_claude_provider_id(&session.id, current_provider_id)
        .await;
    state.set_claude_model(&session.id, current_model).await;
    let mut stdin = child
        .stdin
        .take()
        .context("claude process did not expose stdin")?;
    write_json_line(
        &mut stdin,
        &serde_json::json!({
            "type": "user",
            "session_id": "",
            "message": { "role": "user", "content": claude_prompt_input(&prompt) },
            "parent_tool_use_id": null,
        }),
    )
    .await?;
    let stdout = child
        .stdout
        .take()
        .context("claude process did not expose stdout")?;
    let stderr = child
        .stderr
        .take()
        .context("claude process did not expose stderr")?;

    let stderr_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr).lines();
        let mut output = String::new();
        while let Some(line) = reader.next_line().await? {
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&line);
        }
        Ok::<_, std::io::Error>(output)
    });

    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    state.set_approval_sender(&session.id, approval_tx).await;

    let mut last_rendered = String::new();
    let mut parsed = ClaudeStreamingState::default();
    let mut final_text = None;
    let mut reader = BufReader::new(stdout).lines();
    let mut pending_approval: Option<String> = None;
    let mut seen_permission_requests = std::collections::HashSet::new();
    let mut seen_status_events = std::collections::HashSet::new();
    let mut permission_poll = tokio::time::interval(Duration::from_millis(200));
    let mut question_replies = AgentInputReplies::<Value>::new();

    loop {
        tokio::select! {
            maybe_line = reader.next_line() => {
                let Some(line) = maybe_line? else {
                    break;
                };
                runtime_activity.touch();
                let clean_line = strip_ansi(&line);
                if clean_line.trim().is_empty() {
                    continue;
                }
                if let Ok(event) = serde_json::from_str::<Value>(&clean_line) {
                    if event["type"] == "control_request" {
                        let request_id = event["request_id"].as_str()
                            .context("Claude control request has no request ID")?;
                        let request = &event["request"];
                        let result = if request["subtype"] == "can_use_tool"
                            && request["tool_name"] == "AskUserQuestion"
                        {
                            let input = request["input"].clone();
                            queue_agent_input(
                                &mut question_replies, &state, &session.id,
                                claude_question_request(request_id, &input), input,
                            ).await
                        } else {
                            Err("This tool requires permission under the current Claude Code settings".into())
                        };
                        if let Err(message) = result {
                            write_json_line(&mut stdin, &claude_permission_response(request_id,
                                serde_json::json!({"behavior":"deny", "message":message}))).await?;
                        }
                        runtime_activity.set_waiting(pending_approval.is_some() || !question_replies.is_empty());
                        continue;
                    }
                    if event["type"] == "control_cancel_request" {
                        if let Some(id) = event["request_id"].as_str() {
                            state.cancel_pi_extension_ui_sync(&session.id, id);
                            state.confirm_native_answer(&session.id, id, true);
                        }
                        continue;
                    }
                    if event["type"] == "result" {
                        if let Some(text) = parsed.ingest_line(&clean_line)? {
                            push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &text).await;
                        }
                        break;
                    }
                }
                let previous_status = parsed.current_status().map(ToString::to_string);
                if let Some(text) = parsed.ingest_line(&clean_line)? {
                    final_text = parsed.finish_text();
                    push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &text).await;
                }
                for (id, path) in std::mem::take(&mut parsed.written_files) {
                    state.record_generated_file(&session.id, &id, path);
                }
                let next_status = parsed.current_status().map(ToString::to_string);
                if next_status.is_some() && next_status != previous_status {
                    if let Some(activity) = parsed.current_activity() {
                        state.emit_provider_activity(&session.id, activity).await;
                        parsed.clear_completed_activity();
                    }
                }
                runtime_activity.set_active_work(agent_status_is_active(parsed.current_status()));
                runtime_activity.set_waiting(pending_approval.is_some() || !question_replies.is_empty());
            }
            Some((request_id, input, response)) = question_replies.next(), if !question_replies.is_empty() => {
                if let Some(response) = response {
                    let cancelled = response.cancelled;
                    let decision = claude_question_decision(input, response);
                    write_json_line(&mut stdin, &claude_permission_response(&request_id, decision)).await?;
                    state.confirm_native_answer(&session.id, &request_id, cancelled);
                }
                runtime_activity.set_waiting(pending_approval.is_some() || !question_replies.is_empty());
            }
            _ = permission_poll.tick() => {
                if let Some(event) = next_claude_status_event(&state_dir, &run_id, &mut seen_status_events).await? {
                    runtime_activity.touch();
                    let previous_status = parsed.current_status().map(ToString::to_string);
                    if let Some(text) = parsed.ingest_external_status(event.summary) {
                        push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &text).await;
                    }
                    let next_status = parsed.current_status().map(ToString::to_string);
                    if next_status.is_some() && next_status != previous_status {
                        state
                            .emit_progress(&session.id, next_status.unwrap_or_default())
                            .await;
                    }
                }
                if pending_approval.is_none() {
                    if let Some(request) = next_claude_permission_request(&state_dir, &run_id, &mut seen_permission_requests).await? {
                        let mut approval = request.as_approval_request();
                        let smart = state.session_approval_mode(&session.id).await == crate::models::ApprovalMode::Smart;
                        let remembered = if smart {
                            let allowed = crate::claude_hook::load_always_allow_commands(&state_dir).await;
                            approval.command.as_deref().is_some_and(|command|
                                !ai_approval::is_hard_blocked(command, &project_root)
                                && (crate::claude_hook::is_auto_allowed_bash_command(command, &allowed)
                                    || approval_policy::should_auto_approve(command, &project_root).is_some()))
                        } else { false };
                        let choice = if remembered { Some(ApprovalChoice::Accept) } else {
                            auto_approve_codex_request_for_state(&state, &session.id, &mut approval, &project_root).await?
                        };
                        if let Some(choice) = choice {
                            let mut response = response_from_choice(&choice);
                            response.request_id = approval.request_id.clone();
                            tokio::fs::write(
                                response_path(&state_dir, &approval.request_id),
                                serde_json::to_vec_pretty(&response)?,
                            )
                            .await?;
                            state.resolve_approval(&session.id, &approval.request_id, choice).await;
                        } else {
                            pending_approval = Some(approval.request_id.clone());
                            state.raise_approval(&session.id, approval).await;
                        }
                    }
                }
                    runtime_activity.set_active_work(agent_status_is_active(parsed.current_status()));
                runtime_activity.set_waiting(pending_approval.is_some() || !question_replies.is_empty());
            }
            Some(choice) = approval_rx.recv(), if pending_approval.is_some() => {
                let request_id = pending_approval.clone().context("approval state disappeared unexpectedly")?;
                let mut response = response_from_choice(&choice);
                response.request_id = request_id.clone();
                if matches!(choice, ApprovalChoice::AlwaysAllow) {
                    let runtime_request_path = request_path(&state_dir, &request_id);
                    if let Ok(body) = tokio::fs::read(&runtime_request_path).await {
                        if let Ok(request) = serde_json::from_slice::<ClaudePermissionRequest>(&body) {
                            if let Some(command) = request.as_approval_request().command {
                                append_always_allow_command(&state_dir, &command).await?;
                            }
                        }
                    }
                }
                tokio::fs::write(
                    response_path(&state_dir, &request_id),
                    serde_json::to_vec_pretty(&response)?,
                )
                .await?;
                state.resolve_approval(&session.id, &request_id, choice).await;
                pending_approval = None;
                runtime_activity.set_waiting(!question_replies.is_empty());
            }
        }
    }

    drop(stdin);
    let status = match tokio::time::timeout(shutdown_grace, child.wait()).await {
        Ok(status) => status?,
        Err(_) => {
            child.kill().await?;
            child.wait().await?
        }
    };
    let stderr = stderr_task
        .await
        .context("failed to join claude stderr reader")??;

    if !status.success() {
        let code = status.code().unwrap_or(1);
        let stderr = stderr.trim();
        if stderr.is_empty() {
            bail!("claude exited with status {code}");
        } else {
            bail!("claude exited with status {code}: {stderr}");
        }
    }

    final_text = final_text.or_else(|| parsed.finish_text());
    if final_text.is_none() {
        bail!("claude response did not include assistant text");
    }

    state
        .set_provider_session_ref(&session.id, Some(parsed.session_id.unwrap_or(runtime_ref)))
        .await;

    state
        .finish_assistant_message(&session.id, &reply.id)
        .await
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

async fn run_opencode(
    state: Arc<AppState>,
    session: &SessionSummary,
    input: &ChatMessage,
    system_prompt: Option<&str>,
    reply: &ChatMessage,
    provider_config: Option<ResolvedProviderConfig>,
) -> Result<()> {
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;

    if let Some(cmd) = parse_slash_command(&input.content) {
        if cmd.name == "rename" {
            let new_title = if cmd.args.is_empty() {
                "OpenCode session"
            } else {
                cmd.args
            };
            state
                .update_session_title(&session.id, new_title.to_string())
                .await
                .ok();
            state
                .emit_progress(&session.id, format!("Session renamed to: {new_title}"))
                .await;
            state
                .finish_assistant_message(&session.id, &reply.id)
                .await
                .map_err(anyhow::Error::msg)?;
            return Ok(());
        }
    }

    let prompt = prompt_with_skill(&project_root, AgentKind::OpenCode, &input.content).await?;
    let mut client = OpenCodeHttpClient::start_with_config(provider_config.as_ref()).await?;
    let opencode_session_id =
        if let Some(session_id) = state.provider_session_ref(&session.id).await {
            session_id
        } else {
            let title = state.persisted_session_title(&session.id).await;
            let session_id = client
                .create_session(&project_root, title.as_deref())
                .await
                .context("failed to create opencode session")?;
            state
                .set_provider_session_ref(&session.id, Some(session_id.clone()))
                .await;
            session_id
        };

    let mut last_rendered = String::new();
    let mut full_text = String::new();
    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    state.set_approval_sender(&session.id, approval_tx).await;
    let system = turn_system_prompt(session, system_prompt);
    let model = provider_config.as_ref().and_then(|c| c.model.as_deref());
    // Use opencode_provider_name which matches what modify_opencode_config creates
    let opencode_provider = provider_config
        .as_ref()
        .and_then(|c| c.opencode_provider_name.as_deref());
    let mut event_stream = client
        .event_stream(&project_root)
        .await
        .context("failed to subscribe to opencode events")?;
    let message_id = opencode_prompt_message_id(chrono::Utc::now().timestamp_millis());
    state
        .record_opencode_handoff(
            &session.id,
            &opencode_session_id,
            &message_id,
            &reply.id,
            &std::path::absolute(opencode_db_path())?,
        )
        .map_err(anyhow::Error::msg)?;
    let mut recovery_deadline = None;
    let mut prompt_ack_uncertain = false;
    if let Err(error) = client
        .prompt_async(
            &opencode_session_id,
            &project_root,
            &prompt,
            &message_id,
            system.as_deref(),
            model,
            opencode_provider,
        )
        .await
    {
        if error
            .downcast_ref::<reqwest::Error>()
            .and_then(reqwest::Error::status)
            .is_some_and(|status| status.is_client_error() && status.as_u16() != 408)
        {
            return Err(error).context("failed to send opencode prompt");
        }
        prompt_ack_uncertain = true;
        recovery_deadline = Some(tokio::time::Instant::now() + OPENCODE_HANDOFF_RECOVERY_TIMEOUT);
        debug_log!(
            "[opencode] prompt acknowledgement unavailable for {}: {error}",
            session.id
        );
    }
    let mut pending_approval: Option<PendingApproval> = None;
    let mut reply_ids = HashSet::new();
    let mut question_replies = AgentInputReplies::<usize>::new();
    let mut seen_questions = HashSet::new();
    let mut observed_input = false;
    let mut stream_closed = false;
    let mut recovery_tick = tokio::time::interval(Duration::from_millis(250));
    recovery_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let outcome = loop {
        tokio::select! {
            _ = recovery_tick.tick(), if recovery_deadline.is_some() => {
                let outcome = client.turn_reply(&opencode_session_id, &project_root, &message_id).await
                    .unwrap_or(OpenCodeTurnReply::Pending);
                if outcome != OpenCodeTurnReply::Pending || recovery_deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
                    break outcome;
                }
            }
            maybe_line = event_stream.recv(), if !stream_closed => {
                let Some(Ok(line)) = maybe_line else {
                    stream_closed = true;
                    recovery_deadline.get_or_insert_with(|| tokio::time::Instant::now() + OPENCODE_HANDOFF_RECOVERY_TIMEOUT);
                    continue;
                };
                let Some(event) = parse_sse_json_event(&line) else {
                    continue;
                };
                let event_type = event.get("type").and_then(Value::as_str).unwrap_or_default();
                let properties = event.get("properties").unwrap_or(&Value::Null);
                let event_session_id = properties
                    .get("sessionID")
                    .or_else(|| properties.pointer("/info/sessionID"))
                    .or_else(|| properties.pointer("/part/sessionID"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !event_session_id.is_empty() && event_session_id != opencode_session_id {
                    continue;
                }

                match event_type {
                    "message.updated" => {
                        if let Some(info) = properties.get("info")
                            && let Some(id) = info.get("id").and_then(Value::as_str)
                        {
                            if opencode_is_reply_to(info, &message_id) {
                                observed_input = true;
                                reply_ids.insert(id.to_owned());
                            } else if id == message_id && info.get("role").and_then(Value::as_str) == Some("user") {
                                observed_input = true;
                            }
                            if observed_input && prompt_ack_uncertain && !stream_closed {
                                prompt_ack_uncertain = false;
                                recovery_deadline = None;
                            }
                        }
                    }
                    "message.part.delta" => {
                        if !opencode_event_matches_reply(properties, &reply_ids) {
                            continue;
                        }
                        let delta = properties.get("delta").and_then(Value::as_str).unwrap_or_default();
                        if properties.get("field").and_then(Value::as_str).unwrap_or("text") == "text"
                            && !delta.is_empty()
                        {
                            full_text.push_str(delta);
                            push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &full_text).await;
                        } else if let Some(activity) = opencode_delta_activity(properties) {
                            state.emit_provider_activity(&session.id, activity).await;
                        }
                    }
                    "question.asked" if event_session_id == opencode_session_id => {
                        let Some((request, count)) = opencode_question_request(properties) else {
                            continue;
                        };
                        if seen_questions.insert(request.request_id.clone()) {
                            queue_agent_input(&mut question_replies, &state, &session.id, request, count)
                                .await.map_err(anyhow::Error::msg)?;
                        }
                    }
                    "question.replied" | "question.rejected" if event_session_id == opencode_session_id => {
                        if let Some(id) = properties["requestID"].as_str()
                            && seen_questions.contains(id)
                        {
                            state.cancel_pi_extension_ui_sync(&session.id, id);
                            state.confirm_native_answer(&session.id, id, event_type == "question.rejected");
                        }
                    }
                    "permission.asked" => {
                        if properties.pointer("/tool/messageID").and_then(Value::as_str)
                            .is_some_and(|id| !reply_ids.contains(id))
                        {
                            continue;
                        }
                        let mut request = opencode_permission_to_approval(properties);
                        if let Some(choice) = auto_approve_codex_request_for_state(&state, &session.id, &mut request, &project_root).await? {
                            client.reply_permission(&request.request_id, &choice).await?;
                            state.resolve_approval(&session.id, &request.request_id, choice).await;
                        } else {
                            pending_approval = Some(PendingApproval {
                                request: request.clone(),
                                last_choice: None,
                                protocol_payload: None,
                            });
                            state.raise_approval(&session.id, request).await;
                        }
                    }
                    "permission.replied" => {
                        let request_id = properties
                            .get("requestID")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        if pending_approval.as_ref().is_some_and(|pending| pending.request.request_id == request_id)
                            && let Some(pending) = pending_approval.take() {
                            let choice = pending.last_choice.unwrap_or(ApprovalChoice::Accept);
                            state.resolve_approval(&session.id, request_id, choice).await;
                        }
                    }
                    "session.error" | "session.idle" | "session.status" => {
                        if event_session_id != opencode_session_id {
                            continue;
                        }
                        if event_type == "session.status" && properties.pointer("/status/type").and_then(Value::as_str) != Some("idle") {
                            continue;
                        }
                        if event_type == "session.error"
                            && let Some(failed_id) = properties.get("messageID").and_then(Value::as_str)
                        {
                            if failed_id == message_id || reply_ids.contains(failed_id) {
                                break OpenCodeTurnReply::Failed {
                                    reason: render_opencode_error(properties),
                                    tools: Vec::new(),
                                };
                            }
                            continue;
                        }
                        let outcome = client.turn_reply(&opencode_session_id, &project_root, &message_id).await
                            .unwrap_or(OpenCodeTurnReply::Pending);
                        if outcome != OpenCodeTurnReply::Pending {
                            break outcome;
                        }
                        if observed_input || event_type == "session.error" {
                            recovery_deadline.get_or_insert_with(|| tokio::time::Instant::now() + OPENCODE_HANDOFF_RECOVERY_TIMEOUT);
                        }
                    }
                    _ => {
                        if event_type == "message.part.updated" {
                            if !opencode_event_matches_reply(properties, &reply_ids) {
                                continue;
                            }
                            if let Some(diff) = opencode_patch_diff(properties, &session.id, &input.id) {
                                state.emit_session_diff(diff).await;
                            }
                        }
                        if let Some(activity) = opencode_event_activity(event_type, properties) {
                            debug_log!(
                                "[opencode] system event session={} type={} status={}",
                                opencode_session_id,
                                event_type,
                                activity.title
                            );
                            state.emit_provider_activity(&session.id, activity).await;
                        }
                    }
                }
            }
            Some((request_id, count, Some(response))) = question_replies.next(), if !question_replies.is_empty() => {
                let answers = question_answers(&response, count);
                let cancelled = answers.is_none();
                client.reply_question(&project_root, &request_id, answers).await?;
                state.confirm_native_answer(&session.id, &request_id, cancelled);
            }
            Some(choice) = approval_rx.recv(), if pending_approval.is_some() => {
                let request = pending_approval
                    .take()
                    .context("approval state disappeared unexpectedly")?;
                client.reply_permission(&request.request.request_id, &choice).await?;
                state.resolve_approval(&session.id, &request.request.request_id, choice).await;
            }
        }
    };
    client.shutdown().await;
    // Clean up overlay config if we created one
    if provider_config.is_some() {
        let overlay = crate::bridge_settings::project_tmp_dir("opencode-overlay");
        let _ = std::fs::remove_dir_all(&overlay);
    }
    match outcome {
        OpenCodeTurnReply::Completed { text, tools } => {
            state
                .finish_assistant_message_with_text(
                    &session.id,
                    &reply.id,
                    Some(text),
                    opencode_tool_activities(tools),
                )
                .await
                .map_err(NativeOutcomeCommitError)?;
        }
        OpenCodeTurnReply::Failed { reason, tools } => {
            for activity in opencode_tool_activities(tools) {
                state.emit_provider_activity(&session.id, activity).await;
            }
            bail!("{reason}");
        }
        OpenCodeTurnReply::Pending => state.emit_execution_check(
            &session.id,
            false,
            Some(crate::execution_health::ExecutionPhase::Unconfirmed),
            Some("OpenCode ended its event stream before confirming this turn".into()),
        ),
    }
    Ok(())
}

fn opencode_question_request(properties: &Value) -> Option<(PiExtensionUiRequest, usize)> {
    let request_id = properties["id"].as_str()?.to_owned();
    let questions = properties["questions"]
        .as_array()?
        .iter()
        .enumerate()
        .map(|(index, question)| {
            serde_json::json!({
                "id": index.to_string(),
                "header": question["header"],
                "question": question["question"],
                "options": question["options"],
                "multiple": question["multiple"] == true,
                "isOther": question["custom"] != false,
            })
        })
        .collect::<Vec<_>>();
    if questions.is_empty() {
        return None;
    }
    let count = questions.len();
    Some((
        PiExtensionUiRequest {
            request_id,
            method: "custom".into(),
            payload: serde_json::json!({"type": "agent_question", "questions": questions}),
            extension_id: Some("opencode".into()),
            timeout_ms: None,
        },
        count,
    ))
}

fn acp_elicitation_request(id: &Value, params: &Value) -> Result<PiExtensionUiRequest> {
    use agent_client_protocol::schema::v1::{CreateElicitationRequest, ElicitationMode};

    let request_id = jsonrpc_id_to_string(id).context("Missing ACP elicitation request ID")?;
    let request: CreateElicitationRequest = serde_json::from_value(params.clone())?;
    if !matches!(request.mode, ElicitationMode::Form(_)) {
        bail!("Only ACP form elicitation was negotiated");
    }
    Ok(PiExtensionUiRequest {
        request_id,
        method: "mcp_elicitation".into(),
        payload: serde_json::to_value(request)?,
        extension_id: Some("acp".into()),
        timeout_ms: None,
    })
}

fn acp_elicitation_result(response: Option<PiExtensionUiResponseInput>) -> Value {
    use agent_client_protocol::schema::v1::{CreateElicitationResponse, ElicitationAction};

    response
        .filter(|response| !response.cancelled)
        .and_then(|response| response.value)
        .and_then(|value| serde_json::from_value::<CreateElicitationResponse>(value).ok())
        .and_then(|response| serde_json::to_value(response).ok())
        .unwrap_or_else(|| {
            serde_json::to_value(CreateElicitationResponse::new(ElicitationAction::Cancel))
                .expect("ACP cancellation is serializable")
        })
}

async fn run_acp(
    state: Arc<AppState>,
    session: &SessionSummary,
    input: &ChatMessage,
    system_prompt: Option<&str>,
    reply: &ChatMessage,
    provider_config: Option<ResolvedProviderConfig>,
    reasoning_effort: Option<ReasoningEffort>,
    runtime_activity: Arc<crate::agent_runtime_plugins::RuntimeProcessActivity>,
    shutdown_grace: Duration,
) -> Result<()> {
    let Some(config) = provider_config else {
        bail!("ACP agent requires an ACP server configuration");
    };
    if matches!(config.acp_profile, Some(AcpProfile::Stdio)) {
        run_stdio_acp(
            state,
            session,
            input,
            system_prompt,
            reply,
            config,
            reasoning_effort,
            runtime_activity,
            shutdown_grace,
        )
        .await
    } else {
        run_acp_http(
            state,
            session,
            input,
            system_prompt,
            reply,
            config,
            reasoning_effort,
            runtime_activity,
        )
        .await
    }
}

async fn run_acp_http(
    state: Arc<AppState>,
    session: &SessionSummary,
    input: &ChatMessage,
    system_prompt: Option<&str>,
    reply: &ChatMessage,
    config: ResolvedProviderConfig,
    reasoning_effort: Option<ReasoningEffort>,
    runtime_activity: Arc<crate::agent_runtime_plugins::RuntimeProcessActivity>,
) -> Result<()> {
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;
    let client = reqwest::Client::new();
    let session_ref = state.provider_session_ref(&session.id).await;
    let headers = build_acp_http_headers(&config.api_key, &config.extra_headers)?;
    let base_url = config.base_url.clone();

    let combined_system = turn_system_prompt(session, system_prompt);
    let prompt = prompt_with_skill(&project_root, AgentKind::Acp, &input.content).await?;
    let mut body = serde_json::json!({
        "session_id": session_ref.clone().unwrap_or_else(|| session.id.clone()),
        "thread_id": session_ref.clone().unwrap_or_else(|| session.id.clone()),
        "conversation_id": session_ref.clone().unwrap_or_else(|| session.id.clone()),
        "cwd": project_root.display().to_string(),
        "project_root": project_root.display().to_string(),
        "input": prompt,
        "message": prompt,
        "prompt": prompt,
    });
    if let Some(system) = combined_system {
        body["system"] = serde_json::json!(system);
    }
    if let Some(model) = &config.model {
        body["model"] = serde_json::json!(model);
    }
    if let Some(reasoning_effort) = reasoning_effort {
        body["reasoning_effort"] = serde_json::json!(reasoning_effort.as_str());
    }

    let candidate_urls = acp_http_candidate_urls(&config.base_url, &session.id);
    let mut response = None;
    let mut last_error = None;
    for url in candidate_urls {
        let request = client
            .post(&url)
            .headers(headers.clone())
            .header(
                reqwest::header::ACCEPT,
                "text/event-stream, application/json",
            )
            .json(&body)
            .send()
            .await;
        match request {
            Ok(resp) if resp.status().is_success() => {
                response = Some((url, resp));
                break;
            }
            Ok(resp) => {
                let status = resp.status();
                let body_text = resp.text().await.unwrap_or_default();
                last_error = Some(format!("ACP HTTP {status} {url}: {body_text}"));
            }
            Err(error) => {
                last_error = Some(format!("ACP request failed for {url}: {error}"));
            }
        }
    }
    let (prompt_url, response) = response.ok_or_else(|| {
        anyhow::anyhow!(last_error.unwrap_or_else(|| "ACP request failed".to_string()))
    })?;

    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    state.set_approval_sender(&session.id, approval_tx).await;
    let (cancel_tx, mut cancel_rx) = mpsc::unbounded_channel();
    state.set_cancel_sender(&session.id, cancel_tx).await;
    let mut last_rendered = String::new();
    let mut full_text = String::new();
    let mut pending_approval: Option<PendingApproval> = None;
    let mut elicitation_replies = AgentInputReplies::<Value>::new();

    if content_type.contains("application/json") {
        runtime_activity.touch();
        let value: Value = response
            .json()
            .await
            .context("failed to decode ACP JSON response")?;
        if let Some(runtime_ref) = acp_extract_session_ref(&value) {
            state
                .set_provider_session_ref(&session.id, Some(runtime_ref))
                .await;
        }
        if let Some(text) = acp_extract_text(&value) {
            full_text = text;
        }
        if let Some(status) = acp_extract_status(&value) {
            state.emit_progress(&session.id, status).await;
        }
    } else {
        let mut buffer = Vec::<u8>::new();
        let mut stream = response.bytes_stream();
        let mut stream_completed = false;
        while !stream_completed {
            tokio::select! {
                maybe_chunk = stream.next() => {
                    let Some(chunk) = maybe_chunk else {
                        break;
                    };
                    let chunk = chunk.context("failed to read ACP event stream")?;
                    runtime_activity.touch();
                    buffer.extend_from_slice(&chunk);
                    while let Some(index) = buffer.iter().position(|byte| *byte == b'\n') {
                        let line = String::from_utf8_lossy(&buffer.drain(..=index).collect::<Vec<_>>())
                            .trim()
                            .to_string();
                        let Some(event) = parse_sse_json_event(&line) else {
                            continue;
                        };
                        if event["method"] == "elicitation/create" {
                            let id = &event["id"];
                            let params = &event["params"];
                            let active_session = state.provider_session_ref(&session.id).await;
                            if let Some(active_session) = active_session
                                && !params["sessionId"].is_null()
                                && params["sessionId"] != active_session
                            {
                                continue;
                            }
                            let request = acp_elicitation_request(id, params)?;
                            queue_agent_input(&mut elicitation_replies, &state, &session.id, request, id.clone())
                                .await.map_err(anyhow::Error::msg)?;
                            runtime_activity.set_waiting(true);
                            continue;
                        }
                        if let Some(runtime_ref) = acp_extract_session_ref(&event) {
                            state
                                .set_provider_session_ref(&session.id, Some(runtime_ref))
                                .await;
                        }
                        if let Some(mut request) = acp_event_to_approval(&event) {
                            if let Some(choice) =
                                auto_approve_codex_request_for_state(&state, &session.id, &mut request, &project_root).await?
                            {
                                send_acp_http_approval_decision(
                                    &client,
                                    &base_url,
                                    &headers,
                                    &request.request_id,
                                    &choice,
                                    &request.kind,
                                )
                                .await?;
                                state
                                    .resolve_approval(&session.id, &request.request_id, choice)
                                    .await;
                            } else {
                                pending_approval = Some(PendingApproval {
                                    request: request.clone(),
                                    last_choice: None,
                                    protocol_payload: None,
                                });
                                state.raise_approval(&session.id, request).await;
                            }
                        }
                        runtime_activity.set_waiting(pending_approval.is_some() || !elicitation_replies.is_empty());
                        if let Some(text) = acp_extract_text(&event) {
                            full_text.push_str(&text);
                            push_incremental_text(
                                &state,
                                &session.id,
                                &reply.id,
                                &mut last_rendered,
                                &full_text,
                            )
                            .await;
                        }
                        if let Some(status) = acp_extract_status(&event) {
                            runtime_activity.set_active_work(agent_status_is_active(Some(&status)));
                            state.emit_progress(&session.id, status).await;
                        }
                        if acp_event_is_error(&event) {
                            bail!("{}", acp_extract_error(&event));
                        }
                        if acp_event_is_done(&event) {
                            stream_completed = true;
                            break;
                        }
                    }
                }
                Some((request_id, id, response)) = elicitation_replies.next(), if !elicitation_replies.is_empty() => {
                    let result = acp_elicitation_result(response);
                    client.post(&prompt_url).headers(headers.clone())
                        .json(&serde_json::json!({"jsonrpc":"2.0", "id":id, "result":result}))
                        .timeout(Duration::from_secs(15)).send().await?.error_for_status()?;
                    state.confirm_native_answer(&session.id, &request_id, result["action"] != "accept");
                    runtime_activity.set_waiting(pending_approval.is_some() || !elicitation_replies.is_empty());
                }
                Some(choice) = approval_rx.recv(), if pending_approval.is_some() => {
                    let request = pending_approval
                        .as_mut()
                        .context("approval state disappeared unexpectedly")?;
                    request.last_choice = Some(choice.clone());
                    send_acp_http_approval_decision(
                        &client,
                        &base_url,
                        &headers,
                        &request.request.request_id,
                        &choice,
                        &request.request.kind,
                    )
                    .await?;
                    state
                        .resolve_approval(&session.id, &request.request.request_id, choice)
                        .await;
                    pending_approval = None;
                    runtime_activity.set_waiting(!elicitation_replies.is_empty());
                }
                Some(()) = cancel_rx.recv() => {
                    let runtime_session_ref = state.provider_session_ref(&session.id).await;
                    let _ = send_acp_http_cancel(
                        &client,
                        &base_url,
                        &headers,
                        runtime_session_ref.as_deref(),
                        &session.id,
                    )
                    .await;
                    return Ok(());
                }
            }
        }
    }

    let text = full_text.trim().to_string();
    if text.is_empty() {
        bail!("ACP response did not include assistant text");
    }
    push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &text).await;
    state
        .finish_assistant_message(&session.id, &reply.id)
        .await
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

async fn run_stdio_acp(
    state: Arc<AppState>,
    session: &SessionSummary,
    input: &ChatMessage,
    system_prompt: Option<&str>,
    reply: &ChatMessage,
    config: ResolvedProviderConfig,
    reasoning_effort: Option<ReasoningEffort>,
    runtime_activity: Arc<crate::agent_runtime_plugins::RuntimeProcessActivity>,
    shutdown_grace: Duration,
) -> Result<()> {
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;
    let command_name = config
        .acp_command
        .clone()
        .unwrap_or_else(|| "kiro-cli".to_string());
    let args = if config.acp_args.is_empty()
        && !config
            .provider_id
            .as_deref()
            .is_some_and(crate::agent_runtime_plugins::is_plugin_provider)
    {
        vec!["acp".to_string()]
    } else {
        config.acp_args.clone()
    };

    let mut command = Command::new(&command_name);
    command
        .args(&args)
        .current_dir(&project_root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for (key, value) in &config.acp_env {
        command.env(key, value);
    }
    if !config.api_key.is_empty() {
        command.env("ACP_API_KEY", &config.api_key);
    }

    let mut child = command
        .spawn()
        .with_context(|| format!("failed to spawn ACP runtime `{command_name}`"))?;
    let mut stdin = child
        .stdin
        .take()
        .context("ACP runtime did not expose stdin")?;
    let stdout = child
        .stdout
        .take()
        .context("ACP runtime did not expose stdout")?;
    let stderr = child
        .stderr
        .take()
        .context("ACP runtime did not expose stderr")?;

    let stderr_buffer = Arc::new(tokio::sync::Mutex::new(String::new()));
    let stderr_buffer_task = Arc::clone(&stderr_buffer);
    let stderr_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr).lines();
        let mut output = String::new();
        while let Some(line) = reader.next_line().await? {
            let line = strip_ansi(&line);
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&line);
            let mut shared = stderr_buffer_task.lock().await;
            if !shared.is_empty() {
                shared.push('\n');
            }
            shared.push_str(&line);
        }
        Ok::<_, std::io::Error>(output)
    });

    let (stdout_tx, mut stdout_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    let _ = stdout_tx.send(Ok(line));
                }
                Ok(None) => break,
                Err(error) => {
                    let _ = stdout_tx.send(Err(error.to_string()));
                    break;
                }
            }
        }
    });

    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();
    let init_request =
        crate::acp_client::build_initialize_request("omni-code-bridge", env!("CARGO_PKG_VERSION"));
    let mut init_params = crate::acp_client::serialize_to_json_value(&init_request)?;
    init_params["clientCapabilities"]["elicitation"] = serde_json::json!({"form": {}});
    let init_request_id =
        send_json_rpc_request(&mut stdin, &mut next_request_id, "initialize", init_params).await?;
    wait_for_acp_json_rpc_response(
        &mut child,
        &mut stdout_rx,
        &mut raw_stdout,
        &stderr_buffer,
        init_request_id,
        acp_json_rpc_handshake_timeout(),
        "initialize",
    )
    .await?;

    let existing_runtime_ref = state.provider_session_ref(&session.id).await;
    let session_response = if let Some(runtime_ref) = existing_runtime_ref.as_deref() {
        let load_request = crate::acp_client::build_load_session_request(
            runtime_ref,
            &project_root.display().to_string(),
        );
        let load_params = crate::acp_client::serialize_to_json_value(&load_request)?;
        let load_request_id = send_json_rpc_request(
            &mut stdin,
            &mut next_request_id,
            "session/load",
            load_params,
        )
        .await?;
        match wait_for_acp_json_rpc_response(
            &mut child,
            &mut stdout_rx,
            &mut raw_stdout,
            &stderr_buffer,
            load_request_id,
            acp_json_rpc_handshake_timeout(),
            "session/load",
        )
        .await
        {
            Ok(response) => response,
            Err(error) => {
                let message = format!(
                    "[acp] failed to load ACP session {runtime_ref}; starting a new session: {error}"
                );
                state.emit_progress(&session.id, message).await;
                state.set_provider_session_ref(&session.id, None).await;
                let new_request = crate::acp_client::build_new_session_request(
                    &project_root.display().to_string(),
                );
                let new_params = crate::acp_client::serialize_to_json_value(&new_request)?;
                let new_request_id = send_json_rpc_request(
                    &mut stdin,
                    &mut next_request_id,
                    "session/new",
                    new_params,
                )
                .await?;
                wait_for_acp_json_rpc_response(
                    &mut child,
                    &mut stdout_rx,
                    &mut raw_stdout,
                    &stderr_buffer,
                    new_request_id,
                    acp_json_rpc_handshake_timeout(),
                    "session/new",
                )
                .await?
            }
        }
    } else {
        let new_request =
            crate::acp_client::build_new_session_request(&project_root.display().to_string());
        let new_params = crate::acp_client::serialize_to_json_value(&new_request)?;
        let new_request_id =
            send_json_rpc_request(&mut stdin, &mut next_request_id, "session/new", new_params)
                .await?;
        wait_for_acp_json_rpc_response(
            &mut child,
            &mut stdout_rx,
            &mut raw_stdout,
            &stderr_buffer,
            new_request_id,
            acp_json_rpc_handshake_timeout(),
            "session/new",
        )
        .await?
    };
    let runtime_session_id = session_response
        .get("sessionId")
        .or_else(|| session_response.pointer("/session/id"))
        .or_else(|| session_response.get("id"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| session.id.clone());
    state
        .set_provider_session_ref(&session.id, Some(runtime_session_id.clone()))
        .await;

    if let Some(model) = config.model.as_deref() {
        let mut set_model_params = serde_json::json!({
            "sessionId": runtime_session_id,
        });
        add_acp_model_id_fields(&mut set_model_params, Some(model));
        let set_model_request_id = send_json_rpc_request(
            &mut stdin,
            &mut next_request_id,
            "session/set_model",
            set_model_params,
        )
        .await?;
        let _ = wait_for_acp_json_rpc_response(
            &mut child,
            &mut stdout_rx,
            &mut raw_stdout,
            &stderr_buffer,
            set_model_request_id,
            acp_json_rpc_handshake_timeout(),
            "session/set_model",
        )
        .await;
    }

    let prompt = prompt_with_skill(&project_root, AgentKind::Acp, &input.content).await?;
    let mut content_blocks = vec![crate::acp_client::make_text_block(prompt.as_ref())];
    // Handle slash commands
    if let Some(cmd) = parse_slash_command(&input.content) {
        match cmd.name {
            "rename" => {
                let new_title = if cmd.args.is_empty() {
                    "ACP session"
                } else {
                    cmd.args
                };
                state
                    .update_session_title(&session.id, new_title.to_string())
                    .await
                    .ok();
            }
            _ => {}
        }
    }
    if let Some(system) = turn_system_prompt(session, system_prompt) {
        content_blocks.insert(
            0,
            crate::acp_client::make_text_block(format!("System instructions:\n{system}")),
        );
    }
    if let Some(reasoning_effort) = reasoning_effort {
        content_blocks.push(crate::acp_client::make_text_block(format!(
            "Reasoning effort: {}",
            reasoning_effort.as_str()
        )));
    }
    let prompt_request =
        crate::acp_client::build_prompt_with_blocks(&runtime_session_id, content_blocks.clone());
    let mut prompt_params = crate::acp_client::serialize_to_json_value(&prompt_request)?;
    if let Some(obj) = prompt_params.as_object_mut() {
        let prompt_val = obj["prompt"].clone();
        obj.insert("input".to_string(), prompt_val.clone());
        obj.insert("content".to_string(), prompt_val);
    }
    add_acp_model_id_fields(&mut prompt_params, config.model.as_deref());
    let prompt_request_id = send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "session/prompt",
        prompt_params,
    )
    .await?;

    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    state.set_approval_sender(&session.id, approval_tx).await;
    let (cancel_tx, mut cancel_rx) = mpsc::unbounded_channel();
    state.set_cancel_sender(&session.id, cancel_tx).await;
    let mut pending_approval: Option<PendingApproval> = None;
    let mut last_rendered = String::new();
    let mut full_text = String::new();
    let mut turn_finished = false;
    let mut cancelled = false;
    let mut elicitation_replies = AgentInputReplies::<Value>::new();

    loop {
        tokio::select! {
            maybe_line = stdout_rx.recv() => {
                let Some(line) = maybe_line else {
                    break;
                };
                let line = line.map_err(anyhow::Error::msg)?;
                runtime_activity.touch();
                if !raw_stdout.is_empty() {
                    raw_stdout.push('\n');
                }
                raw_stdout.push_str(&line);

                let value = serde_json::from_str::<Value>(&line)
                    .unwrap_or_else(|_| serde_json::json!({ "raw_line": line }));
                if is_json_rpc_response_for(&value, prompt_request_id) {
                    if let Some(error) = value.get("error") {
                        let message = error
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("ACP stdio prompt failed");
                        bail!("{message}");
                    }
                    if let Some(result) = value.get("result") {
                        if let Ok(prompt_resp) = crate::acp_client::AcpMessageParser::parse_prompt_response(result) {
                            let stop_desc = crate::acp_client::acp_stop_reason_description(&prompt_resp.stop_reason);
                            state.emit_progress(&session.id, format!("[acp] {stop_desc}")).await;
                        }
                    }
                    turn_finished = true;
                    break;
                }

                if value.get("method").and_then(Value::as_str) == Some("session/notification") {
                    let params = value.get("params").unwrap_or(&Value::Null);
                    if let Some(status) = render_acp_notification_status(params) {
                        let mut activity = provider_activity_from_status(status);
                        activity.correlation_key = acp_activity_correlation_key(params);
                        activity.payload = serde_json::json!({ "source": "acp", "update": params });
                        state.emit_provider_activity(&session.id, activity).await;
                    }
                    if let Some(delta) = extract_acp_message_chunk(params) {
                        full_text.push_str(&delta);
                        push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &full_text).await;
                    }
                    if acp_turn_end(params) {
                        turn_finished = true;
                        break;
                    }
                } else if value.get("method").and_then(Value::as_str) == Some("session/update") {
                    let params = value
                        .pointer("/params/update")
                        .or_else(|| value.get("params"))
                        .unwrap_or(&Value::Null);
                    if let Ok(notif) = crate::acp_client::AcpMessageParser::parse_session_update(params) {
                        if let Some(delta) = crate::acp_client::extract_text_from_update(&notif.update) {
                            full_text.push_str(&delta);
                            push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &full_text).await;
                        }
                        if let Some(status) = render_acp_notification_status(params) {
                            let mut activity = provider_activity_from_status(status);
                            activity.correlation_key = acp_activity_correlation_key(params);
                            activity.payload = serde_json::json!({ "source": "acp", "update": params });
                            state.emit_provider_activity(&session.id, activity).await;
                        }
                    } else {
                        if let Some(status) = render_acp_notification_status(params) {
                            let mut activity = provider_activity_from_status(status);
                            activity.correlation_key = acp_activity_correlation_key(params);
                            activity.payload = serde_json::json!({ "source": "acp", "update": params });
                            state.emit_provider_activity(&session.id, activity).await;
                        }
                        if let Some(delta) = extract_acp_message_chunk(params) {
                            full_text.push_str(&delta);
                            push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &full_text).await;
                        }
                    }
                    if acp_turn_end(params) {
                        turn_finished = true;
                        break;
                    }
                } else if value["method"] == "elicitation/create" {
                    let id = &value["id"];
                    let params = &value["params"];
                    let request = if params["sessionId"].as_str() == Some(&runtime_session_id)
                        || (params["sessionId"].is_null() && jsonrpc_id_to_string(&params["requestId"]).as_deref() == Some(&prompt_request_id.to_string()))
                    {
                        acp_elicitation_request(id, params).map_err(|error| error.to_string())
                    } else {
                        Err("ACP elicitation is outside the active session request".into())
                    };
                    let queued = match request {
                        Ok(request) => queue_agent_input(&mut elicitation_replies, &state, &session.id, request, id.clone()).await,
                        Err(error) => Err(error),
                    };
                    if let Err(message) = queued {
                        write_json_line(&mut stdin, &serde_json::json!({
                            "jsonrpc":"2.0", "id":id, "error":{"code":-32602, "message":message},
                        })).await?;
                    }
                } else if value.get("method").and_then(Value::as_str) == Some("session/request_permission") {
                    let request_id = value
                        .get("id")
                        .and_then(jsonrpc_id_to_string)
                        .context("ACP stdio permission request did not include id")?;
                    let params = value.get("params").unwrap_or(&Value::Null);
                    let mut request = acp_permission_request_to_approval(&request_id, params);
                    if let Some(choice) = auto_approve_codex_request_for_state(&state, &session.id, &mut request, &project_root).await? {
                        send_json_rpc_response(
                            &mut stdin,
                            &request_id,
                            acp_permission_result_json(&choice),
                        )
                        .await?;
                        state.resolve_approval(&session.id, &request.request_id, choice).await;
                    } else {
                        pending_approval = Some(PendingApproval {
                            request: request.clone(),
                            last_choice: None,
                            protocol_payload: None,
                        });
                        state.raise_approval(&session.id, request).await;
                    }
                } else if let Some(method) = value.get("method").and_then(Value::as_str) {
                    let request_id = value.get("id").and_then(jsonrpc_id_to_string);
                    let params = value.get("params").cloned().unwrap_or(Value::Null);
                    if let Some(request_id) = request_id {
                        handle_acp_client_method_request(&state, &mut stdin, &request_id, method, params)
                            .await?;
                    }
                }
                runtime_activity.set_waiting(pending_approval.is_some() || !elicitation_replies.is_empty());
            }
            Some((request_id, id, response)) = elicitation_replies.next(), if !elicitation_replies.is_empty() => {
                let result = acp_elicitation_result(response);
                write_json_line(&mut stdin, &serde_json::json!({"jsonrpc":"2.0", "id":id, "result":result})).await?;
                state.confirm_native_answer(&session.id, &request_id, result["action"] != "accept");
                runtime_activity.set_waiting(pending_approval.is_some() || !elicitation_replies.is_empty());
            }
            Some(choice) = approval_rx.recv(), if pending_approval.is_some() => {
                if let Some(pending) = pending_approval.as_mut() {
                    pending.last_choice = Some(choice.clone());
                    send_json_rpc_response(
                        &mut stdin,
                        &pending.request.request_id,
                        acp_permission_result_json(&choice),
                    )
                    .await?;
                    state.resolve_approval(&session.id, &pending.request.request_id, choice).await;
                }
                pending_approval = None;
                runtime_activity.set_waiting(!elicitation_replies.is_empty());
            }
            Some(()) = cancel_rx.recv() => {
                let cancel_notif = crate::acp_client::build_cancel_notification(&runtime_session_id);
                let cancel_params = crate::acp_client::serialize_to_json_value(&cancel_notif)?;
                send_json_rpc_notification(
                    &mut stdin,
                    "session/cancel",
                    Some(cancel_params),
                )
                .await?;
                cancelled = true;
                break;
            }
        }
    }

    drop(stdin);
    let status = match tokio::time::timeout(shutdown_grace, child.wait()).await {
        Ok(status) => status?,
        Err(_) => {
            child.kill().await?;
            child.wait().await?
        }
    };
    let stderr = stderr_task
        .await
        .context("failed to join ACP stderr reader")??;
    if !status.success() {
        let code = status.code().unwrap_or(1);
        let stderr = stderr.trim();
        if stderr.is_empty() {
            bail!("ACP runtime exited with status {code}");
        } else {
            bail!("ACP runtime exited with status {code}: {stderr}");
        }
    }
    if cancelled {
        return Ok(());
    }
    if !turn_finished && full_text.trim().is_empty() {
        bail!("ACP stdio response did not include assistant text");
    }
    let text = full_text.trim().to_string();
    if text.is_empty() {
        bail!("ACP stdio response did not include assistant text");
    }
    push_incremental_text(&state, &session.id, &reply.id, &mut last_rendered, &text).await;
    state
        .finish_assistant_message(&session.id, &reply.id)
        .await
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

async fn summarize_with_codex(
    state: Arc<AppState>,
    session: &SessionSummary,
    content: &str,
) -> Result<String> {
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;
    let runtime = state
        .native_agent_launch_for_session(AgentKind::Codex, Some(&session.id))
        .await?;
    let mut child = spawn_codex_app_server(&project_root, runtime.as_ref())
        .context("failed to spawn `codex app-server` for summary")?;

    let mut stdin = child
        .stdin
        .take()
        .context("codex summary process did not expose stdin")?;
    let stdout = child
        .stdout
        .take()
        .context("codex summary process did not expose stdout")?;
    let stderr = child
        .stderr
        .take()
        .context("codex summary process did not expose stderr")?;

    let stderr_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr).lines();
        let mut output = String::new();
        while let Some(line) = reader.next_line().await? {
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&line);
        }
        Ok::<_, std::io::Error>(output)
    });

    let (stdout_tx, mut stdout_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    let _ = stdout_tx.send(Ok(line));
                }
                Ok(None) => break,
                Err(error) => {
                    let _ = stdout_tx.send(Err(error.to_string()));
                    break;
                }
            }
        }
    });

    let mut next_request_id = 1_u64;
    let mut raw_stdout = String::new();
    let mut parsed = CodexAppServerStreamingState::default();

    send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "initialize",
        serde_json::json!({
            "clientInfo": {
                "name": CODEX_APP_SERVER_CLIENT_NAME,
                "title": "omni-code-bridge",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "experimentalApi": true,
            }
        }),
    )
    .await?;
    wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, next_request_id - 1).await?;
    send_json_rpc_notification(&mut stdin, "initialized", None).await?;

    let thread_request_id = send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "thread/start",
        serde_json::json!({
            "cwd": state
                .project_root_path_for_session(&session.id)
                .await
                .map_err(anyhow::Error::msg)?,
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "sandbox": "workspace-write",
            "persistExtendedHistory": false,
        }),
    )
    .await?;
    let thread_response =
        wait_for_json_rpc_response(&mut stdout_rx, &mut raw_stdout, thread_request_id).await?;
    let thread_id = thread_response
        .pointer("/thread/id")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            thread_response
                .pointer("/thread/threadId")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .context("codex summary thread did not provide a thread id")?;

    let turn_request_id = send_json_rpc_request(
        &mut stdin,
        &mut next_request_id,
        "turn/start",
        serde_json::json!({
            "threadId": thread_id,
            "input": [{
                "type": "text",
                "text": summary_prompt(content),
                "text_elements": [],
            }],
        }),
    )
    .await?;

    loop {
        let Some(line) = stdout_rx.recv().await else {
            break;
        };
        let line = line.map_err(anyhow::Error::msg)?;
        if !raw_stdout.is_empty() {
            raw_stdout.push('\n');
        }
        raw_stdout.push_str(&line);

        let value = serde_json::from_str::<Value>(&line)
            .unwrap_or_else(|_| serde_json::json!({ "raw_line": line }));
        if is_json_rpc_response_for(&value, turn_request_id) {
            if let Some(error) = value.get("error") {
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("codex summary failed");
                bail!("{message}");
            }
            continue;
        }

        match parsed.ingest_value(&value) {
            CodexAppServerEvent::TurnCompleted => break,
            CodexAppServerEvent::TurnFailed(message) => bail!("{message}"),
            CodexAppServerEvent::ApprovalRequested(_) => {
                bail!("codex summary unexpectedly requested approval")
            }
            _ => {}
        }
    }

    // Signal that no more JSON-RPC requests will be sent so a stdio app-server
    // can finish its read loop before we wait for it to exit.
    drop(stdin);
    let status = child.wait().await?;
    let stderr = stderr_task
        .await
        .context("failed to join codex summary stderr reader")??;
    if !status.success() {
        let code = status.code().unwrap_or(1);
        let stderr = stderr.trim();
        if stderr.is_empty() {
            bail!("codex summary exited with status {code}");
        } else {
            bail!("codex summary exited with status {code}: {stderr}");
        }
    }

    let text = parsed
        .finish_text()
        .or_else(|| fallback_text(&raw_stdout))
        .context("codex summary did not include assistant text")?;
    Ok(normalize_summary_output(&text))
}

async fn summarize_with_claude_code(
    state: Arc<AppState>,
    session: &SessionSummary,
    content: &str,
) -> Result<String> {
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;

    let mut child = state
        .native_agent_launch_for_session(AgentKind::ClaudeCode, Some(&session.id))
        .await?
        .as_ref()
        .map(NativeLaunch::command)
        .unwrap_or_else(|| Command::new("claude"));
    child
        .arg("-p")
        .arg("--output-format")
        .arg("stream-json")
        .arg(summary_prompt(content))
        .current_dir(project_root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = child
        .spawn()
        .context("failed to spawn `claude` for summary")?;
    let stdout = child
        .stdout
        .take()
        .context("claude summary process did not expose stdout")?;
    let stderr = child
        .stderr
        .take()
        .context("claude summary process did not expose stderr")?;

    let stderr_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr).lines();
        let mut output = String::new();
        while let Some(line) = reader.next_line().await? {
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&line);
        }
        Ok::<_, std::io::Error>(output)
    });

    let mut parsed = ClaudeStreamingState::default();
    let mut final_text = None;
    let mut reader = BufReader::new(stdout).lines();

    while let Some(line) = reader.next_line().await? {
        let clean_line = strip_ansi(&line);
        if clean_line.trim().is_empty() {
            continue;
        }
        if parsed.ingest_line(&clean_line)?.is_some() {
            final_text = parsed.finish_text();
        }
    }

    let status = child.wait().await?;
    let stderr = stderr_task
        .await
        .context("failed to join claude summary stderr reader")??;
    if !status.success() {
        let code = status.code().unwrap_or(1);
        let stderr = stderr.trim();
        if stderr.is_empty() {
            bail!("claude summary exited with status {code}");
        } else {
            bail!("claude summary exited with status {code}: {stderr}");
        }
    }

    let text = final_text
        .or_else(|| parsed.finish_text())
        .context("claude summary did not include assistant text")?;
    Ok(normalize_summary_output(&text))
}

async fn summarize_with_opencode(
    state: Arc<AppState>,
    session: &SessionSummary,
    content: &str,
) -> Result<String> {
    let project_root = state
        .project_root_path_for_session(&session.id)
        .await
        .map(PathBuf::from)
        .map_err(anyhow::Error::msg)?;
    let mut client = OpenCodeHttpClient::start().await?;
    let session_id = client
        .create_session(&project_root, Some("omni-code summary"))
        .await
        .context("failed to create opencode summary session")?;
    let stream = client.event_stream(&project_root).await?;
    let message_id = opencode_prompt_message_id(chrono::Utc::now().timestamp_millis());
    client
        .prompt_async(
            &session_id,
            &project_root,
            &summary_prompt(content),
            &message_id,
            None,
            None,
            None,
        )
        .await
        .context("failed to send opencode summary prompt")?;
    let observed = wait_for_opencode_session_idle(stream, &session_id).await;
    let reply = client
        .turn_reply(&session_id, &project_root, &message_id)
        .await?;
    client.shutdown().await;
    match reply {
        OpenCodeTurnReply::Completed { text, .. } if !text.trim().is_empty() => {
            Ok(normalize_summary_output(&text))
        }
        OpenCodeTurnReply::Failed { reason, .. } => bail!("{reason}"),
        _ => {
            observed?;
            bail!("OpenCode summary did not include a confirmed assistant reply")
        }
    }
}

fn summary_prompt(content: &str) -> String {
    format!(
        "请把下面这段 AI 回复压缩成 50 到 60 个汉字，只输出最终摘要，不要标题、不要引号、不要列表、不要解释、不要补充新信息。\n\n原文如下：\n{content}"
    )
}

fn normalize_summary_output(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
        .trim_matches('"')
        .trim_matches('“')
        .trim_matches('”')
        .trim()
        .to_string()
}

struct CodexSnapshotBuffer {
    pending: Option<String>,
    next_flush: tokio::time::Instant,
}

impl Default for CodexSnapshotBuffer {
    fn default() -> Self {
        Self {
            pending: None,
            next_flush: tokio::time::Instant::now(),
        }
    }
}

impl CodexSnapshotBuffer {
    async fn flush(
        &mut self,
        state: &AppState,
        session_id: &str,
        reply_id: &str,
        rendered: &mut String,
    ) {
        if let Some(text) = self.pending.take() {
            push_incremental_text(state, session_id, reply_id, rendered, &text).await;
            self.next_flush = tokio::time::Instant::now() + Duration::from_millis(100);
        }
    }
}

async fn push_incremental_text(
    state: &AppState,
    session_id: &str,
    message_id: &str,
    last_rendered: &mut String,
    next_text: &str,
) {
    if let Some(delta) = next_text.strip_prefix(last_rendered.as_str()) {
        if !delta.is_empty() {
            state
                .emit_assistant_message_snapshot(session_id, message_id, next_text)
                .await;
            *last_rendered = next_text.to_string();
        }
    }
}

fn build_acp_http_headers(
    api_key: &str,
    extra_headers: &[(String, String)],
) -> Result<reqwest::header::HeaderMap> {
    let mut headers = reqwest::header::HeaderMap::new();
    if !api_key.is_empty() {
        let value = format!("Bearer {}", api_key);
        headers.insert(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_str(&value)
                .context("invalid ACP authorization header")?,
        );
    }
    for (key, value) in extra_headers {
        headers.insert(
            reqwest::header::HeaderName::from_bytes(key.as_bytes())
                .context("invalid ACP header name")?,
            reqwest::header::HeaderValue::from_str(value).context("invalid ACP header value")?,
        );
    }
    Ok(headers)
}

fn acp_http_candidate_urls(endpoint: &str, session_id: &str) -> Vec<String> {
    let endpoint = endpoint.trim_end_matches('/').to_string();
    vec![
        format!("{endpoint}/turns"),
        format!("{endpoint}/turn"),
        format!("{endpoint}/sessions/{}/turns", url_path_escape(session_id)),
        endpoint,
    ]
}

fn acp_http_turn_url_templates(endpoint: &str) -> Vec<String> {
    let endpoint = endpoint.trim_end_matches('/').to_string();
    vec![
        format!("{endpoint}/turns"),
        format!("{endpoint}/turn"),
        format!("{endpoint}/sessions/{{session_id}}/turns"),
        endpoint,
    ]
}

fn acp_http_approval_reply_urls(base_url: &str, request_id: &str) -> Vec<String> {
    let base_url = base_url.trim_end_matches('/').to_string();
    let request_id = url_path_escape(request_id);
    vec![
        format!("{base_url}/approvals/{request_id}/reply"),
        format!("{base_url}/approval/{request_id}/reply"),
        format!("{base_url}/permissions/{request_id}/reply"),
        format!("{base_url}/permission/{request_id}/reply"),
        format!("{base_url}/approvals/{request_id}"),
        format!("{base_url}/approval/{request_id}"),
    ]
}

fn acp_http_approval_reply_url_templates(base_url: &str) -> Vec<String> {
    let base_url = base_url.trim_end_matches('/').to_string();
    vec![
        format!("{base_url}/approvals/{{request_id}}/reply"),
        format!("{base_url}/approval/{{request_id}}/reply"),
        format!("{base_url}/permissions/{{request_id}}/reply"),
        format!("{base_url}/permission/{{request_id}}/reply"),
        format!("{base_url}/approvals/{{request_id}}"),
        format!("{base_url}/approval/{{request_id}}"),
    ]
}

fn acp_http_cancel_urls(
    base_url: &str,
    runtime_session_ref: Option<&str>,
    fallback_session_id: &str,
) -> Vec<String> {
    let base_url = base_url.trim_end_matches('/').to_string();
    let session_ref = runtime_session_ref.unwrap_or(fallback_session_id);
    let session_ref = url_path_escape(session_ref);
    vec![
        format!("{base_url}/sessions/{session_ref}/cancel"),
        format!("{base_url}/session/{session_ref}/cancel"),
        format!("{base_url}/turns/cancel"),
        format!("{base_url}/turn/cancel"),
        format!("{base_url}/cancel"),
    ]
}

fn acp_http_cancel_url_templates(base_url: &str) -> Vec<String> {
    let base_url = base_url.trim_end_matches('/').to_string();
    vec![
        format!("{base_url}/sessions/{{session_ref}}/cancel"),
        format!("{base_url}/session/{{session_ref}}/cancel"),
        format!("{base_url}/turns/cancel"),
        format!("{base_url}/turn/cancel"),
        format!("{base_url}/cancel"),
    ]
}

async fn send_acp_http_approval_decision(
    client: &reqwest::Client,
    base_url: &str,
    headers: &reqwest::header::HeaderMap,
    request_id: &str,
    choice: &ApprovalChoice,
    kind: &ApprovalKind,
) -> Result<()> {
    let body = approval_result_json(choice, kind);
    let mut last_error = None;
    for url in acp_http_approval_reply_urls(base_url, request_id) {
        match client
            .post(&url)
            .headers(headers.clone())
            .json(&body)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => {
                let status = response.status();
                let body_text = response.text().await.unwrap_or_default();
                last_error = Some(format!("ACP approval reply {status} {url}: {body_text}"));
            }
            Err(error) => {
                last_error = Some(format!("ACP approval reply failed for {url}: {error}"));
            }
        }
    }
    bail!(
        "{}",
        last_error.unwrap_or_else(|| "ACP approval reply failed".to_string())
    )
}

async fn send_acp_http_cancel(
    client: &reqwest::Client,
    base_url: &str,
    headers: &reqwest::header::HeaderMap,
    runtime_session_ref: Option<&str>,
    fallback_session_id: &str,
) -> Result<()> {
    let body = serde_json::json!({
        "session_id": runtime_session_ref.unwrap_or(fallback_session_id),
        "thread_id": runtime_session_ref.unwrap_or(fallback_session_id),
        "conversation_id": runtime_session_ref.unwrap_or(fallback_session_id),
    });
    let mut last_error = None;
    for url in acp_http_cancel_urls(base_url, runtime_session_ref, fallback_session_id) {
        match client
            .post(&url)
            .headers(headers.clone())
            .json(&body)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => {
                let status = response.status();
                let body_text = response.text().await.unwrap_or_default();
                last_error = Some(format!("ACP cancel {status} {url}: {body_text}"));
            }
            Err(error) => {
                last_error = Some(format!("ACP cancel failed for {url}: {error}"));
            }
        }
    }
    bail!(
        "{}",
        last_error.unwrap_or_else(|| "ACP cancel failed".to_string())
    )
}

async fn read_acp_probe_response(
    response: reqwest::Response,
) -> Result<(String, Option<String>, Option<String>, bool)> {
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();

    if content_type.contains("text/event-stream") {
        let mut full_text = String::new();
        let mut session_ref = None;
        let mut stream = response.bytes_stream();
        let mut buffer = Vec::<u8>::new();
        let mut done = false;

        while let Some(chunk) = stream.next().await {
            let chunk = chunk.context("failed to read ACP probe event stream")?;
            buffer.extend_from_slice(&chunk);
            while let Some(index) = buffer.iter().position(|byte| *byte == b'\n') {
                let line = String::from_utf8_lossy(&buffer.drain(..=index).collect::<Vec<_>>())
                    .trim()
                    .to_string();
                let Some(event) = parse_sse_json_event(&line) else {
                    continue;
                };
                if session_ref.is_none() {
                    session_ref = acp_extract_session_ref(&event);
                }
                if let Some(text) = acp_extract_text(&event) {
                    full_text.push_str(&text);
                }
                if acp_event_is_error(&event) {
                    bail!("{}", acp_extract_error(&event));
                }
                if acp_event_is_done(&event) {
                    done = true;
                    break;
                }
            }
            if done {
                break;
            }
        }

        return Ok((content_type, session_ref, Some(full_text), done));
    }

    let body_text = response.text().await.unwrap_or_default();
    let trimmed_body = body_text.trim().to_string();
    let parsed_json = serde_json::from_str::<Value>(&trimmed_body).ok();
    let session_ref = parsed_json.as_ref().and_then(acp_extract_session_ref);
    let text = parsed_json
        .as_ref()
        .and_then(acp_extract_text)
        .or_else(|| (!trimmed_body.is_empty()).then_some(trimmed_body));
    Ok((content_type, session_ref, text, false))
}

#[derive(Default)]
struct CodexAppServerStreamingState {
    display_blocks: Vec<String>,
    assistant_blocks: Vec<String>,
    partial_agent_messages: BTreeMap<String, String>,
    last_agent_message_delta: BTreeMap<String, String>,
    completed_agent_message_ids: HashSet<String>,
    latest_status: Option<String>,
    latest_activity_key: Option<String>,
    latest_reasoning_key: Option<String>,
    latest_mcp_activity: Option<ProviderActivity>,
    session_id: Option<String>,
    running_command: Option<RunningCommand>,
    background_processes: Arc<Mutex<BackgroundProcesses>>,
    active_item_details: BTreeMap<String, String>,
    goal_status: Option<String>,
    command_missing_item_confirmations: u32,
    command_recovery_ready: bool,
    observed_items: bool,
    active_items: HashSet<String>,
    orphan_idle_ticks: u32,
    orphan_probe_confirmations: u32,
    final_answer_received: bool,
}

enum CodexAppServerEvent {
    None,
    Content(String),
    Commentary { item_id: String, text: String },
    Status(String),
    Diff(CodexDiff),
    ApprovalRequested(PendingApproval),
    UserInputRequested { request_id: String, params: Value },
    McpElicitationRequested { request_id: String, params: Value },
    UnsupportedServerRequest { request_id: String, method: String },
    ApprovalResolved { request_id: String },
    TurnCompleted,
    TurnFailed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CodexDiff {
    files: Vec<String>,
    added: Option<i64>,
    removed: Option<i64>,
    patch: Option<String>,
    summary: Option<String>,
}

#[derive(Clone)]
struct RunningCommand {
    item_id: String,
    command: String,
    process_id: Option<String>,
    idle_ticks: u32,
    recovery_requested: bool,
}

struct CommandStatusProbe {
    request_id: u64,
    item_id: String,
    command: String,
    started_at: Instant,
}

struct TurnStatusProbe {
    request_id: u64,
    started_at: Instant,
}

struct PendingActivityControl {
    id: u64,
    process_id: Option<String>,
    resumes_goal: bool,
    reply: tokio::sync::oneshot::Sender<Result<Value, String>>,
    deadline: tokio::time::Instant,
}

#[derive(Debug, PartialEq, Eq)]
struct CommandStatusSnapshot {
    item_found: bool,
    command_status: Option<String>,
    process_id: Option<String>,
    turn_status: Option<String>,
    turn_error: Option<String>,
}

#[derive(Clone)]
struct PendingApproval {
    request: ApprovalRequest,
    last_choice: Option<ApprovalChoice>,
    protocol_payload: Option<Value>,
}

fn codex_active_item_detail(item: &Value) -> Option<String> {
    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("item");
    let detail = match item_type {
        "commandExecution" => item
            .get("command")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        "mcpToolCall" => {
            let server = item.get("server").and_then(Value::as_str);
            let tool = item.get("tool").and_then(Value::as_str);
            match (server, tool) {
                (Some(server), Some(tool)) => Some(format!("MCP {server} / {tool}")),
                (None, Some(tool)) => Some(format!("MCP {tool}")),
                _ => None,
            }
        }
        "webSearch" => item
            .get("query")
            .and_then(Value::as_str)
            .map(|query| format!("web search: {query}")),
        _ => item
            .get("name")
            .or_else(|| item.get("title"))
            .or_else(|| item.get("description"))
            .and_then(Value::as_str)
            .map(ToString::to_string),
    }?;
    let detail = truncate_tool_text(&detail, 160);
    (!detail.trim().is_empty()).then_some(detail)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodexSlashAction<'a> {
    Compact,
    ReviewUncommittedChanges,
    ReviewCustom { instructions: &'a str },
    Rename { title: &'a str },
    GoalSet { objective: &'a str },
    GoalResume { objective: &'a str },
    GoalClear,
    ModelSet { model: &'a str },
    Unsupported { name: &'a str },
}

fn classify_codex_slash_command(input: &str) -> Option<CodexSlashAction<'_>> {
    let command = parse_slash_command(input)?;
    match command.name {
        "compact" if command.args.is_empty() => Some(CodexSlashAction::Compact),
        "review" if command.args.is_empty() => Some(CodexSlashAction::ReviewUncommittedChanges),
        "review" => Some(CodexSlashAction::ReviewCustom {
            instructions: command.args,
        }),
        "rename" if !command.args.is_empty() => Some(CodexSlashAction::Rename {
            title: command.args,
        }),
        "goal" if !command.args.is_empty() => Some(CodexSlashAction::GoalSet {
            objective: command.args,
        }),
        "resume-goal" if !command.args.is_empty() => Some(CodexSlashAction::GoalResume {
            objective: command.args,
        }),
        "clear-goal" if command.args.is_empty() => Some(CodexSlashAction::GoalClear),
        "model" if !command.args.is_empty() => Some(CodexSlashAction::ModelSet {
            model: command.args,
        }),
        _ => Some(CodexSlashAction::Unsupported { name: command.name }),
    }
}

impl CodexAppServerStreamingState {
    fn start_input_response(&mut self) {
        self.display_blocks.clear();
        self.assistant_blocks.clear();
        self.partial_agent_messages.clear();
        self.last_agent_message_delta.clear();
        self.final_answer_received = false;
    }

    fn current_status(&self) -> Option<&str> {
        self.latest_status.as_deref()
    }

    fn current_activity(&self) -> Option<ProviderActivity> {
        if let Some(activity) = &self.latest_mcp_activity {
            if self.latest_status.as_ref() == Some(&activity.title) {
                return Some(activity.clone());
            }
        }
        let mut activity = provider_activity_from_status(self.latest_status.clone()?);
        if matches!(
            activity.kind,
            ActivityKind::ToolCall | ActivityKind::ToolResult
        ) {
            if let Some(key) = &self.latest_activity_key {
                activity.correlation_key = Some(key.clone());
            }
            if let Some(command) = &self.running_command {
                activity.payload = serde_json::json!({
                    "source": "codex",
                    "item_id": command.item_id,
                    "process_id": command.process_id,
                    "command": command.command,
                });
            }
        } else if activity.kind == ActivityKind::Reasoning
            && let Some(key) = &self.latest_reasoning_key
        {
            activity.correlation_key = Some(key.clone());
        }
        Some(activity)
    }

    /// Codex streams reasoning per token. Each distinct status becomes a domain
    /// activity and republishes the whole turn, so keep one status per
    /// reasoning item instead of one per token.
    fn ingest_reasoning_progress(&mut self, params: &Value) -> CodexAppServerEvent {
        let key = params
            .get("itemId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(|id| format!("codex:item:{id}"));
        let showing_reasoning = self
            .latest_status
            .as_deref()
            .is_some_and(|status| status.starts_with("[reasoning"));
        if showing_reasoning && (key.is_none() || key == self.latest_reasoning_key) {
            return CodexAppServerEvent::None;
        }
        self.latest_reasoning_key = key;
        CodexAppServerEvent::Status("[reasoning] thinking".to_string())
    }

    fn active_item_summary(&self) -> Option<String> {
        let details = self
            .active_item_details
            .values()
            .take(3)
            .cloned()
            .collect::<Vec<_>>();
        (!details.is_empty()).then(|| details.join(", "))
    }

    fn ingest_value(&mut self, value: &Value) -> CodexAppServerEvent {
        let Some(map) = value.as_object() else {
            return CodexAppServerEvent::None;
        };

        if map.get("id").is_some() && map.get("method").is_some() {
            return self.ingest_app_server_request(value);
        }

        if let Some(method) = map.get("method").and_then(Value::as_str) {
            let params = map.get("params").unwrap_or(&Value::Null);
            return match method {
                "thread/started" => {
                    if self.session_id.is_none() {
                        self.session_id = params
                            .pointer("/thread/id")
                            .and_then(Value::as_str)
                            .map(ToString::to_string);
                    }
                    CodexAppServerEvent::None
                }
                "thread/tokenUsage/updated" | "account/rateLimits/updated" => {
                    CodexAppServerEvent::None
                }
                "thread/goal/updated" => {
                    self.goal_status = params
                        .pointer("/goal/status")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    render_codex_status_notification(method, params)
                        .map(CodexAppServerEvent::Status)
                        .unwrap_or(CodexAppServerEvent::None)
                }
                "thread/goal/cleared" => {
                    self.goal_status = None;
                    render_codex_status_notification(method, params)
                        .map(CodexAppServerEvent::Status)
                        .unwrap_or(CodexAppServerEvent::None)
                }
                "thread/status/changed" => render_codex_thread_status(params)
                    .map(CodexAppServerEvent::Status)
                    .unwrap_or(CodexAppServerEvent::None),
                "item/mcpToolCall/progress" => {
                    let id = params
                        .get("itemId")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let message = params
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let title = format!("[mcp:running] {message}");
                    self.latest_activity_key = Some(format!("codex:item:{id}"));
                    let previous = self
                        .latest_mcp_activity
                        .as_ref()
                        .filter(|activity| activity.payload["item_id"] == id);
                    let mut payload = previous
                        .map(|activity| activity.payload.clone())
                        .unwrap_or_else(|| serde_json::json!({"source":"codex_mcp","item_id":id}));
                    payload["progress"] = serde_json::json!(message);
                    self.latest_mcp_activity = Some(ProviderActivity {
                        correlation_key: self.latest_activity_key.clone(),
                        kind: ActivityKind::ToolCall,
                        state: EntityState::Running,
                        title: title.clone(),
                        payload,
                    });
                    self.latest_status = Some(title);
                    CodexAppServerEvent::None
                }
                "item/commandExecution/outputDelta" => {
                    let item_id = params.get("itemId").and_then(Value::as_str);
                    self.mark_command_activity(item_id);
                    if let Some(id) = item_id
                        && let Some(delta) = params.get("delta").and_then(Value::as_str)
                    {
                        self.background_processes()
                            .command_output(id, delta.as_bytes(), false);
                    }
                    self.latest_activity_key = item_id.map(|id| format!("codex:item:{id}"));
                    render_codex_status_notification(method, params)
                        .map(CodexAppServerEvent::Status)
                        .unwrap_or(CodexAppServerEvent::None)
                }
                "process/outputDelta" => {
                    let handle = process_handle(params);
                    if let Some(id) = &handle {
                        let bytes = params
                            .get("deltaBase64")
                            .and_then(Value::as_str)
                            .and_then(|encoded| {
                                base64::engine::general_purpose::STANDARD
                                    .decode(encoded)
                                    .ok()
                            })
                            .unwrap_or_default();
                        let truncated = params
                            .get("capReached")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        self.background_processes()
                            .process_output(id.clone(), &bytes, truncated);
                    }
                    self.latest_activity_key = handle.map(|id| format!("codex:process:{id}"));
                    render_codex_status_notification(method, params)
                        .map(CodexAppServerEvent::Status)
                        .unwrap_or(CodexAppServerEvent::None)
                }
                "process/exited" => {
                    let handle = process_handle(params);
                    if let Some(id) = &handle {
                        self.background_processes().exited(id);
                    }
                    self.latest_activity_key = handle.map(|id| format!("codex:process:{id}"));
                    render_codex_status_notification(method, params)
                        .map(CodexAppServerEvent::Status)
                        .unwrap_or(CodexAppServerEvent::None)
                }
                "turn/diff/updated" | "item/fileChange/patchUpdated" => {
                    CodexAppServerEvent::Diff(parse_codex_turn_diff(params))
                }
                "item/agentMessage/delta" => {
                    let item_id = params
                        .get("itemId")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let delta = params
                        .get("delta")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if item_id.is_empty()
                        || delta.is_empty()
                        || self.completed_agent_message_ids.contains(&item_id)
                    {
                        CodexAppServerEvent::None
                    } else {
                        if self.last_agent_message_delta.get(&item_id) == Some(&delta.to_string()) {
                            return CodexAppServerEvent::None;
                        }
                        self.last_agent_message_delta
                            .insert(item_id.clone(), delta.to_string());
                        let entry = self.partial_agent_messages.entry(item_id).or_default();
                        entry.push_str(delta);
                        self.render_assistant_text()
                            .map(CodexAppServerEvent::Content)
                            .unwrap_or(CodexAppServerEvent::None)
                    }
                }
                "item/started" | "item/completed" => {
                    self.ingest_app_server_item(params.get("item").unwrap_or(&Value::Null), method)
                }
                "item/reasoning/textDelta"
                | "item/reasoning/summaryTextDelta"
                | "item/reasoning/summaryPartAdded" => self.ingest_reasoning_progress(params),
                "serverRequest/resolved" => {
                    let request_id = params
                        .get("requestId")
                        .and_then(jsonrpc_id_to_string)
                        .unwrap_or_default();
                    if request_id.is_empty() {
                        CodexAppServerEvent::None
                    } else {
                        self.latest_status = None;
                        CodexAppServerEvent::ApprovalResolved { request_id }
                    }
                }
                "turn/completed" => {
                    let status = params
                        .pointer("/turn/status")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    match status {
                        "completed" | "interrupted" => CodexAppServerEvent::TurnCompleted,
                        "failed" => {
                            let message = params
                                .pointer("/turn/error/message")
                                .and_then(Value::as_str)
                                .unwrap_or("codex turn failed")
                                .to_string();
                            CodexAppServerEvent::TurnFailed(message)
                        }
                        _ => CodexAppServerEvent::None,
                    }
                }
                "error" => {
                    let error = &params["error"];
                    let message = error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("codex app-server error");
                    let details = error
                        .get("additionalDetails")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let full = if details.is_empty() {
                        message.to_string()
                    } else {
                        format!("{message}: {details}")
                    };
                    if params.get("willRetry").and_then(Value::as_bool) == Some(true) {
                        // The provider owns this retry within the active turn.
                        // Treating its warning as terminal would abort recovery.
                        CodexAppServerEvent::Status(format!("[codex:retry] {full}"))
                    } else {
                        CodexAppServerEvent::TurnFailed(full)
                    }
                }
                _ => render_codex_status_notification(method, params)
                    .map(CodexAppServerEvent::Status)
                    .unwrap_or_else(|| {
                        CodexAppServerEvent::Status(format!(
                            "[debug:codex:method] unhandled method={method}{}",
                            summarize_event_fields(params)
                        ))
                    }),
            };
        }

        CodexAppServerEvent::None
    }

    fn mark_command_activity(&mut self, item_id: Option<&str>) {
        let Some(running) = self.running_command.as_mut() else {
            return;
        };
        if item_id.is_none_or(|item_id| item_id.is_empty() || item_id == running.item_id) {
            running.idle_ticks = 0;
            running.recovery_requested = false;
        }
    }

    fn has_background_processes(&self) -> bool {
        self.background_processes().has_streamed_processes()
    }

    fn background_processes(&self) -> std::sync::MutexGuard<'_, BackgroundProcesses> {
        self.background_processes
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn goal_is_terminal(&self) -> bool {
        matches!(
            self.goal_status.as_deref(),
            Some("paused" | "blocked" | "usageLimited" | "budgetLimited" | "complete") | None
        )
    }

    fn ingest_app_server_request(&mut self, value: &Value) -> CodexAppServerEvent {
        let method = value
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let request_id = value
            .get("id")
            .and_then(jsonrpc_id_to_string)
            .unwrap_or_default();
        let params = value.get("params").unwrap_or(&Value::Null);
        if request_id.is_empty() {
            return CodexAppServerEvent::None;
        }

        let request = match method {
            "item/commandExecution/requestApproval" => Some(PendingApproval {
                request: ApprovalRequest {
                    request_id: request_id.clone(),
                    cwd: params.get("cwd").and_then(Value::as_str).map(str::to_owned),
                    kind: ApprovalKind::CommandExecution,
                    command: params
                        .get("command")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    reason: params
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    auto_approval_reason: None,
                    auto_approval_reason_kind: None,
                    allow_accept_for_session: approval_decisions_contain(
                        params.get("availableDecisions"),
                        "acceptForSession",
                    ),
                    allow_cancel: approval_decisions_contain(
                        params.get("availableDecisions"),
                        "cancel",
                    ),
                    resolvable: true,
                },
                last_choice: None,
                protocol_payload: None,
            }),
            "item/fileChange/requestApproval" => Some(PendingApproval {
                request: ApprovalRequest {
                    request_id: request_id.clone(),
                    cwd: params.get("cwd").and_then(Value::as_str).map(str::to_owned),
                    kind: ApprovalKind::FileChange,
                    command: render_file_change_approval_command(params),
                    reason: params
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .or_else(|| Some("Apply proposed edits".to_string())),
                    auto_approval_reason: None,
                    auto_approval_reason_kind: None,
                    allow_accept_for_session: approval_decisions_contain(
                        params.get("availableDecisions"),
                        "acceptForSession",
                    ),
                    allow_cancel: approval_decisions_contain(
                        params.get("availableDecisions"),
                        "cancel",
                    ),
                    resolvable: true,
                },
                last_choice: None,
                protocol_payload: None,
            }),
            "execCommandApproval" => Some(PendingApproval {
                request: ApprovalRequest {
                    request_id: request_id.clone(),
                    cwd: params.get("cwd").and_then(Value::as_str).map(str::to_owned),
                    kind: ApprovalKind::ExecCommand,
                    command: params
                        .get("command")
                        .and_then(Value::as_array)
                        .map(|parts| {
                            parts
                                .iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(" ")
                        })
                        .filter(|command| !command.is_empty()),
                    reason: params
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    auto_approval_reason: None,
                    auto_approval_reason_kind: None,
                    allow_accept_for_session: true,
                    allow_cancel: true,
                    resolvable: true,
                },
                last_choice: None,
                protocol_payload: None,
            }),
            "applyPatchApproval" => Some(PendingApproval {
                request: ApprovalRequest {
                    request_id: request_id.clone(),
                    cwd: params.get("cwd").and_then(Value::as_str).map(str::to_owned),
                    kind: ApprovalKind::ApplyPatch,
                    command: render_file_change_approval_command(params),
                    reason: params
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .or_else(|| Some("Apply proposed edits".to_string())),
                    auto_approval_reason: None,
                    auto_approval_reason_kind: None,
                    allow_accept_for_session: true,
                    allow_cancel: true,
                    resolvable: true,
                },
                last_choice: None,
                protocol_payload: None,
            }),
            "item/permissions/requestApproval" => Some(PendingApproval {
                request: ApprovalRequest {
                    request_id: request_id.clone(),
                    cwd: params.get("cwd").and_then(Value::as_str).map(str::to_owned),
                    kind: ApprovalKind::Permissions,
                    command: params
                        .get("permissions")
                        .map(|permissions| format!("Requested permissions: {permissions}")),
                    reason: params
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    auto_approval_reason: None,
                    auto_approval_reason_kind: None,
                    allow_accept_for_session: false,
                    allow_cancel: true,
                    resolvable: true,
                },
                last_choice: None,
                protocol_payload: params.get("permissions").cloned(),
            }),
            "mcpServer/elicitation/request" => {
                return CodexAppServerEvent::McpElicitationRequested {
                    request_id,
                    params: params.clone(),
                };
            }
            "item/tool/requestUserInput" => {
                return CodexAppServerEvent::UserInputRequested {
                    request_id,
                    params: params.clone(),
                };
            }
            _ => None,
        };

        if let Some(request) = request {
            self.latest_status = Some(render_approval_summary(&request.request));
            CodexAppServerEvent::ApprovalRequested(request)
        } else {
            CodexAppServerEvent::UnsupportedServerRequest {
                request_id,
                method: method.to_string(),
            }
        }
    }

    fn ingest_app_server_item(&mut self, item: &Value, method: &str) -> CodexAppServerEvent {
        let item_type = item.get("type").and_then(Value::as_str).unwrap_or_default();
        self.observe_item_lifecycle(item, method);
        match item_type {
            "agentMessage" if method == "item/completed" => {
                let item_id = item.get("id").and_then(Value::as_str).unwrap_or_default();
                if item_id.is_empty()
                    || !self.completed_agent_message_ids.insert(item_id.to_string())
                {
                    return CodexAppServerEvent::None;
                }
                let Some(text) = item.get("text").and_then(Value::as_str) else {
                    return CodexAppServerEvent::None;
                };
                let text = text.trim().to_string();
                if text.is_empty() {
                    return CodexAppServerEvent::None;
                }
                let is_final = item
                    .get("phase")
                    .and_then(Value::as_str)
                    .is_some_and(|phase| phase == "final_answer");
                if is_final {
                    self.final_answer_received = true;
                }
                self.partial_agent_messages.remove(item_id);
                self.last_agent_message_delta.remove(item_id);
                if item.get("phase").and_then(Value::as_str) == Some("commentary") {
                    return CodexAppServerEvent::Commentary {
                        item_id: item_id.to_string(),
                        text,
                    };
                }
                if is_final {
                    self.display_blocks.clear();
                    self.assistant_blocks.clear();
                }
                self.display_blocks.push(text.clone());
                self.assistant_blocks.push(text);
                self.render_assistant_text()
                    .map(CodexAppServerEvent::Content)
                    .unwrap_or(CodexAppServerEvent::None)
            }
            "agentMessage" => CodexAppServerEvent::None,
            "userMessage" => CodexAppServerEvent::None,
            "reasoning" => {
                let phase = if method == "item/started" {
                    "thinking"
                } else {
                    "complete"
                };
                let detail = item
                    .get("summary")
                    .or_else(|| item.get("text"))
                    .or_else(|| item.get("description"))
                    .or_else(|| item.get("title"))
                    .and_then(extract_display_text)
                    .map(|text| truncate_tool_text(&text, 240))
                    .filter(|text| !text.trim().is_empty());
                self.latest_reasoning_key = item
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .map(|id| format!("codex:item:{id}"));
                self.latest_status = Some(match detail {
                    Some(detail) => format!("[reasoning:{phase}] {detail}"),
                    None => format!("[reasoning] {phase}"),
                });
                CodexAppServerEvent::None
            }
            "commandExecution" => {
                let item_id = item.get("id").and_then(Value::as_str).unwrap_or_default();
                if !item_id.is_empty()
                    && let Some(output) = item.get("aggregatedOutput").and_then(Value::as_str)
                    && !output.is_empty()
                {
                    self.background_processes()
                        .command_output(item_id, output.as_bytes(), true);
                }
                let command = item
                    .get("command")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let status = item
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !item_id.is_empty() {
                    self.latest_activity_key = Some(format!("codex:item:{item_id}"));
                }
                if method == "item/started" || status == "inProgress" {
                    if !item_id.is_empty() {
                        self.command_missing_item_confirmations = 0;
                        self.command_recovery_ready = false;
                        self.running_command = Some(RunningCommand {
                            item_id: item_id.to_string(),
                            command: command.to_string(),
                            process_id: item
                                .get("processId")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                            idle_ticks: 0,
                            recovery_requested: false,
                        });
                    }
                } else if method == "item/completed" {
                    let completed_running = self
                        .running_command
                        .as_ref()
                        .map(|running| item_id.is_empty() || running.item_id == item_id)
                        .unwrap_or(false);
                    if completed_running {
                        self.running_command = None;
                        self.command_missing_item_confirmations = 0;
                        self.command_recovery_ready = false;
                    }
                }
                self.latest_status = Some(render_command_summary(
                    command,
                    match status {
                        "inProgress" => "running",
                        other => other,
                    },
                    item.get("exitCode").and_then(Value::as_i64),
                ));
                CodexAppServerEvent::None
            }
            "mcpToolCall" => {
                let id = item.get("id").and_then(Value::as_str).unwrap_or_default();
                let server = item.get("server").and_then(Value::as_str).unwrap_or("MCP");
                let tool = item.get("tool").and_then(Value::as_str).unwrap_or("tool");
                let completed = method == "item/completed";
                let failed = item.get("error").is_some_and(|value| !value.is_null())
                    || item.get("status").and_then(Value::as_str) == Some("failed")
                    || item.pointer("/result/isError").and_then(Value::as_bool) == Some(true);
                let phase = if failed {
                    "failed"
                } else if completed {
                    "completed"
                } else {
                    "running"
                };
                let title = format!("[mcp:{phase}] {server} / {tool}");
                self.latest_status = Some(title.clone());
                self.latest_activity_key = Some(format!("codex:item:{id}"));
                self.latest_mcp_activity = Some(ProviderActivity {
                    correlation_key: self.latest_activity_key.clone(),
                    kind: if completed {
                        ActivityKind::ToolResult
                    } else {
                        ActivityKind::ToolCall
                    },
                    state: if failed {
                        EntityState::Failed
                    } else if completed {
                        EntityState::Completed
                    } else {
                        EntityState::Running
                    },
                    title,
                    payload: serde_json::json!({"source":"codex_mcp", "item_id":id, "server":server,
                        "tool_name":tool, "args":item.get("arguments"), "result":item.get("result"),
                        "error":item.get("error"), "is_error":failed, "duration_ms":item.get("durationMs")}),
                });
                CodexAppServerEvent::None
            }
            "webSearch" => {
                self.latest_status = Some(render_web_search_summary(
                    item.get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                    method,
                ));
                CodexAppServerEvent::None
            }
            _ => {
                self.latest_status = render_generic_item_summary(item_type, item, method)
                    .or_else(|| {
                        let phase = if method == "item/started" {
                            "started"
                        } else {
                            "completed"
                        };
                        let detail = item
                            .get("summary")
                            .or_else(|| item.get("title"))
                            .or_else(|| item.get("description"))
                            .or_else(|| item.get("name"))
                            .and_then(extract_display_text)
                            .map(|text| truncate_tool_text(&text, 160))
                            .filter(|text| !text.trim().is_empty());
                        Some(match detail {
                            Some(detail) => {
                                format!("[debug:codex:item] {item_type} {phase}: {detail}")
                            }
                            None => format!(
                                "[debug:codex:item] unhandled item_type={item_type} phase={phase}{}",
                                summarize_event_fields(item)
                            ),
                        })
                    });
                CodexAppServerEvent::None
            }
        }
    }

    fn observe_item_lifecycle(&mut self, item: &Value, method: &str) {
        let Some(item_id) = item.get("id").and_then(Value::as_str) else {
            return;
        };
        self.observed_items = true;
        let status = item.get("status").and_then(Value::as_str);
        let terminal = matches!(
            status,
            Some("completed" | "failed" | "declined" | "cancelled" | "interrupted")
        );
        if method == "item/completed" || terminal {
            self.active_items.remove(item_id);
            self.active_item_details.remove(item_id);
        } else {
            self.active_items.insert(item_id.to_string());
            if let Some(detail) = codex_active_item_detail(item) {
                self.active_item_details.insert(item_id.to_string(), detail);
            }
        }
        self.orphan_probe_confirmations = 0;
        self.orphan_idle_ticks = 0;
    }

    fn reconcile_turn_items(&mut self, items: &[Value]) {
        if self.command_recovery_ready {
            let recovery_item_is_present = self.running_command.as_ref().is_some_and(|running| {
                items.iter().any(|item| {
                    item.get("id").and_then(Value::as_str) == Some(running.item_id.as_str())
                })
            });
            if recovery_item_is_present {
                self.command_missing_item_confirmations = 0;
                self.command_recovery_ready = false;
            }
        }
        if items.is_empty() {
            if self.observed_items && self.active_items.is_empty() {
                self.orphan_probe_confirmations = self.orphan_probe_confirmations.saturating_add(1);
            }
            return;
        }
        self.observed_items = true;
        self.active_items.clear();
        self.active_item_details.clear();
        for item in items {
            if item
                .get("phase")
                .and_then(Value::as_str)
                .is_some_and(|phase| phase == "final_answer")
            {
                self.final_answer_received = true;
            }
            let Some(item_id) = item.get("id").and_then(Value::as_str) else {
                continue;
            };
            let status = item.get("status").and_then(Value::as_str);
            let terminal = matches!(
                status,
                Some("completed" | "failed" | "declined" | "cancelled" | "interrupted")
            );
            if !terminal {
                self.active_items.insert(item_id.to_string());
                if let Some(detail) = codex_active_item_detail(item) {
                    self.active_item_details.insert(item_id.to_string(), detail);
                }
            }
        }
        if self.active_items.is_empty() {
            self.orphan_probe_confirmations = self.orphan_probe_confirmations.saturating_add(1);
        } else {
            self.orphan_probe_confirmations = 0;
        }
    }

    fn orphan_recovery_ready(&self) -> bool {
        self.observed_items
            && !self.final_answer_received
            && self.active_items.is_empty()
            && self.orphan_probe_confirmations >= CODEX_ORPHAN_PROBE_CONFIRMATIONS
    }

    fn observe_command_status_snapshot(&mut self, item_id: &str, snapshot: &CommandStatusSnapshot) {
        let Some(running) = self
            .running_command
            .as_ref()
            .filter(|running| running.item_id == item_id)
        else {
            return;
        };
        if snapshot.item_found || snapshot.turn_status.as_deref() != Some("inProgress") {
            self.command_missing_item_confirmations = 0;
            self.command_recovery_ready = false;
            return;
        }
        let _ = running;
        self.command_missing_item_confirmations =
            self.command_missing_item_confirmations.saturating_add(1);
        if self.command_missing_item_confirmations >= CODEX_COMMAND_MISSING_ITEM_CONFIRMATIONS {
            self.command_recovery_ready = true;
        }
    }

    fn mark_idle_waiting(&mut self, pending_approval: bool) -> Option<CommandWatchdogAction> {
        let waiting = if pending_approval {
            "[status] waiting for approval"
        } else if self.command_recovery_ready {
            let command = self
                .running_command
                .as_ref()
                .map(|running| running.command.clone())
                .unwrap_or_else(|| "command".to_string());
            self.latest_status = Some(render_command_stalled_summary(
                &command,
                "command status is unconfirmed; continuing to wait",
            ));
            self.orphan_idle_ticks = self.orphan_idle_ticks.saturating_add(1);
            if self.orphan_idle_ticks >= CODEX_ORPHAN_PROBE_IDLE_TICKS {
                self.orphan_idle_ticks = 0;
                return Some(CommandWatchdogAction::ProbeTurn);
            }
            return None;
        } else if let Some(running) = self.running_command.as_mut() {
            running.idle_ticks += 1;
            let waiting = if running.process_id.is_some() {
                "[status] command still running"
            } else {
                "[status] waiting for command result"
            };
            if running.idle_ticks == 1 {
                waiting
            } else if running.idle_ticks >= CODEX_COMMAND_SOFT_RECOVERY_IDLE_TICKS
                && !running.recovery_requested
            {
                running.recovery_requested = true;
                self.latest_status = Some(render_command_stalled_summary(
                    &running.command,
                    "no output yet; waiting once more",
                ));
                return Some(CommandWatchdogAction::SoftRecovery {
                    command: running.command.clone(),
                });
            } else if running.idle_ticks >= CODEX_COMMAND_STALLED_IDLE_TICKS {
                // A foreground command can legitimately stay silent for a long time (for
                // example, curl waiting for a synchronous model-processing endpoint). The
                // app-server owns the command lifecycle, so absence of output is not proof
                // that it has stalled. Keep the watchdog diagnostic-only and start another
                // observation window instead of aborting the whole bridge turn.
                running.idle_ticks = 0;
                running.recovery_requested = false;
                self.latest_status = Some(render_command_stalled_summary(
                    &running.command,
                    "no completion event yet; continuing to wait",
                ));
                return Some(CommandWatchdogAction::Probe {
                    item_id: running.item_id.clone(),
                    command: running.command.clone(),
                });
            } else {
                waiting
            }
        } else if self.has_background_processes() {
            "[status] waiting for background tasks"
        } else if !self.active_items.is_empty() {
            self.orphan_idle_ticks = 0;
            self.orphan_probe_confirmations = 0;
            if let Some(detail) = self.active_item_summary() {
                let waiting = format!("[status] waiting for Codex task: {detail}");
                if self.latest_status.as_deref() != Some(waiting.as_str()) {
                    self.latest_status = Some(waiting);
                }
                return None;
            }
            "[status] waiting for Codex task"
        } else if self.final_answer_received {
            "[status] waiting for Codex response"
        } else if self.observed_items {
            self.orphan_idle_ticks = self.orphan_idle_ticks.saturating_add(1);
            if self.orphan_idle_ticks >= CODEX_ORPHAN_PROBE_IDLE_TICKS {
                self.orphan_idle_ticks = 0;
                return Some(CommandWatchdogAction::ProbeTurn);
            }
            "[status] waiting for Codex response"
        } else {
            "[status] waiting for Codex response"
        };
        if self.latest_status.as_deref() == Some(waiting) {
            None
        } else {
            self.latest_status = Some(waiting.to_string());
            None
        }
    }

    fn confirm_running_command(&mut self, item_id: &str, process_id: String) -> bool {
        let Some(running) = self
            .running_command
            .as_mut()
            .filter(|running| running.item_id == item_id)
        else {
            return false;
        };
        running.process_id = Some(process_id);
        true
    }

    fn finish_text(&self) -> Option<String> {
        let mut blocks = self.assistant_blocks.clone();
        for partial in self.partial_agent_messages.values() {
            let partial = partial.trim();
            if !partial.is_empty() {
                blocks.push(partial.to_string());
            }
        }
        let text = blocks.join("\n\n---\n\n");
        if text.is_empty() { None } else { Some(text) }
    }

    /// The most recent completed `agentMessage` item. Once a turn finishes this
    /// is the reply the provider reports as final; while an item is still
    /// streaming, `partial_agent_messages` owns the newest text and callers must
    /// fall back to the aggregate rendering instead.
    fn last_completed_agent_message_text(&self) -> Option<String> {
        if !self.partial_agent_messages.is_empty() {
            return None;
        }
        self.assistant_blocks
            .last()
            .map(|text| text.trim())
            .filter(|text| !text.is_empty())
            .map(ToString::to_string)
    }

    fn render_assistant_text(&self) -> Option<String> {
        let mut blocks = self.display_blocks.clone();
        for partial in self.partial_agent_messages.values() {
            let partial = partial.trim();
            if !partial.is_empty() {
                blocks.push(partial.to_string());
            }
        }
        let text = blocks.join("\n\n---\n\n").trim().to_string();
        if text.is_empty() { None } else { Some(text) }
    }
}

fn process_handle(value: &Value) -> Option<String> {
    let handle = ["processHandle", "processId", "process_id", "id"]
        .into_iter()
        .find_map(|key| {
            value
                .get(key)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .or_else(|| value.get("process").and_then(process_handle))
        .or_else(|| {
            value
                .get("processHandle")
                .and_then(|value| value.as_object().and_then(|object| object.get("id")))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })?;
    let handle = handle.trim();
    (!handle.is_empty()).then(|| handle.to_string())
}

enum CommandWatchdogAction {
    SoftRecovery { command: String },
    Probe { item_id: String, command: String },
    ProbeTurn,
}

struct TurnItemsSnapshot {
    turn_status: Option<String>,
    turn_error: Option<String>,
    items: Option<Vec<Value>>,
}

fn codex_event_matches_turn(
    value: &Value,
    thread_id: &str,
    turn_id: Option<&str>,
    goal_mode: bool,
) -> bool {
    if value
        .pointer("/params/threadId")
        .and_then(Value::as_str)
        .is_some_and(|id| id != thread_id)
    {
        return false;
    }
    let method = value.get("method").and_then(Value::as_str);
    if goal_mode && method == Some("turn/started") {
        return true;
    }
    let event_turn_id = value
        .pointer("/params/turnId")
        .or_else(|| value.pointer("/params/turn/id"))
        .and_then(Value::as_str);
    match (turn_id, event_turn_id) {
        (Some(expected), Some(observed)) => expected == observed,
        _ => true,
    }
}

fn codex_turn_in_snapshot<'a>(value: &'a Value, turn_id: Option<&str>) -> Option<&'a Value> {
    let turn_id = turn_id?;
    value
        .get("data")
        .or_else(|| value.pointer("/thread/turns"))
        .and_then(Value::as_array)
        .and_then(|turns| {
            turns
                .iter()
                .find(|turn| turn.get("id").and_then(Value::as_str) == Some(turn_id))
        })
}

fn turn_items_snapshot_for_turn(value: &Value, turn_id: Option<&str>) -> TurnItemsSnapshot {
    let turn = codex_turn_in_snapshot(value, turn_id).unwrap_or(&Value::Null);
    TurnItemsSnapshot {
        turn_status: turn
            .get("status")
            .and_then(Value::as_str)
            .map(str::to_owned),
        turn_error: turn
            .pointer("/error/message")
            .and_then(Value::as_str)
            .map(str::to_owned),
        items: turn.get("items").and_then(Value::as_array).cloned(),
    }
}

fn codex_snapshot_final_reply(value: &Value, turn_id: Option<&str>) -> Option<String> {
    let items = codex_turn_in_snapshot(value, turn_id)?
        .get("items")?
        .as_array()?;
    items.iter().rev().find_map(|item| {
        let kind = item.get("type").and_then(Value::as_str);
        let phase = item.get("phase").and_then(Value::as_str);
        if kind != Some("agentMessage") || phase == Some("commentary") {
            return None;
        }
        item.get("text")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
            .map(str::to_owned)
    })
}

/// Choose the text persisted for a completed Codex turn.
///
/// `polled` comes from a `thread/turns/list` snapshot. A live turn snapshot can
/// lag behind the notification stream: it may end at an intermediate
/// `agentMessage` (those are unphased in some Codex versions, so they cannot be
/// filtered out) while the stream already delivered the final answer. In that
/// case the polled text is a progress block that was already streamed, so keep
/// the last streamed `agentMessage` instead of truncating the reply to the
/// progress update.
fn select_codex_final_reply(
    polled: Option<String>,
    streamed: Option<String>,
    last_streamed_agent_message: Option<String>,
) -> Option<String> {
    let Some(polled) = polled else {
        return streamed;
    };
    let polled_text = polled.trim();
    if polled_text.is_empty() {
        return streamed;
    }
    let snapshot_is_stale = streamed.as_deref().is_some_and(|streamed| {
        let streamed = streamed.trim();
        streamed.len() > polled_text.len()
            && streamed.contains(polled_text)
            && !streamed.ends_with(polled_text)
    });
    if snapshot_is_stale {
        last_streamed_agent_message.or(streamed)
    } else {
        Some(polled)
    }
}

#[cfg(test)]
#[test]
fn codex_final_reply_ignores_polled_progress_block() {
    let streamed = Some("progress update\n\n---\n\nfinal answer from the stream".to_string());
    // A slow `thread/turns/list` snapshot ends at an unphased progress message.
    // Keep the final agent message that was already streamed instead of
    // truncating the reply to that progress update.
    assert_eq!(
        select_codex_final_reply(
            Some("progress update".to_string()),
            streamed.clone(),
            Some("final answer from the stream".to_string()),
        ),
        Some("final answer from the stream".to_string())
    );
    // A snapshot that matches the streamed tail is authoritative as-is.
    assert_eq!(
        select_codex_final_reply(
            Some("final answer from the stream".to_string()),
            streamed.clone(),
            Some("final answer from the stream".to_string()),
        ),
        Some("final answer from the stream".to_string())
    );
    // A final reply that never streamed still comes from the snapshot.
    assert_eq!(
        select_codex_final_reply(
            Some("polled answer".to_string()),
            Some("progress update".to_string()),
            Some("progress update".to_string()),
        ),
        Some("polled answer".to_string())
    );
    // Without a snapshot the streamed aggregate stays authoritative.
    assert_eq!(
        select_codex_final_reply(None, streamed.clone(), None),
        streamed
    );
}

#[cfg(test)]
#[test]
fn execution_health_ignores_terminal_snapshot_of_another_turn() {
    let result = serde_json::json!({"data":[{"id":"old","status":"completed","items":[]}]});
    assert!(
        turn_items_snapshot_for_turn(&result, Some("current"))
            .turn_status
            .is_none()
    );
    assert_eq!(
        turn_items_snapshot_for_turn(&result, Some("old"))
            .turn_status
            .as_deref(),
        Some("completed")
    );
}

fn execution_thread_status(
    value: &Value,
    pending_approval: bool,
) -> (
    Option<crate::execution_health::ExecutionPhase>,
    Option<String>,
) {
    use crate::execution_health::ExecutionPhase;
    if pending_approval {
        return (Some(ExecutionPhase::AwaitingApproval), None);
    }
    let status = value.pointer("/result/thread/status");
    let flags = status
        .and_then(|s| s.get("activeFlags"))
        .and_then(Value::as_array);
    if flags.is_some_and(|flags| flags.iter().any(|f| f == "waitingOnApproval")) {
        return (
            Some(ExecutionPhase::AwaitingApproval),
            Some("provider_waiting_on_approval".into()),
        );
    }
    let reason = if flags.is_some_and(|flags| flags.iter().any(|f| f == "waitingOnUserInput")) {
        Some("provider_waiting_on_user_input")
    } else {
        match status.and_then(|s| s.get("type")).and_then(Value::as_str) {
            Some("systemError") => Some("provider_system_error"),
            Some("idle") => Some("provider_idle_without_turn_completion"),
            Some("notLoaded") => Some("provider_thread_not_loaded"),
            Some("active") => None,
            _ => Some("provider_status_unavailable"),
        }
    };
    // Active thread metadata cannot confirm that a particular command is running.
    (
        reason.map(|_| ExecutionPhase::Unconfirmed),
        reason.map(str::to_string),
    )
}

#[cfg(test)]
#[test]
fn execution_health_thread_status_distinguishes_waits_and_errors() {
    use crate::execution_health::ExecutionPhase;
    for (status, expected) in [
        (
            serde_json::json!({"type":"active","activeFlags":["waitingOnApproval"]}),
            "provider_waiting_on_approval",
        ),
        (
            serde_json::json!({"type":"active","activeFlags":["waitingOnUserInput"]}),
            "provider_waiting_on_user_input",
        ),
        (
            serde_json::json!({"type":"systemError"}),
            "provider_system_error",
        ),
        (
            serde_json::json!({"type":"idle"}),
            "provider_idle_without_turn_completion",
        ),
    ] {
        let (_, error) = execution_thread_status(
            &serde_json::json!({"result":{"thread":{"status":status}}}),
            false,
        );
        assert_eq!(error.as_deref(), Some(expected));
    }
    assert_eq!(
        execution_thread_status(&Value::Null, true).0,
        Some(ExecutionPhase::AwaitingApproval)
    );
    assert_eq!(
        execution_thread_status(
            &serde_json::json!({"result":{"thread":{"status":{"type":"active","activeFlags":[]}}}}),
            false
        ),
        (None, None)
    );
}

fn execution_phase_from_snapshot(
    snapshot: &TurnItemsSnapshot,
    pending_approval: bool,
) -> crate::execution_health::ExecutionPhase {
    use crate::execution_health::ExecutionPhase;
    if pending_approval {
        return ExecutionPhase::AwaitingApproval;
    }
    let Some(items) = &snapshot.items else {
        return ExecutionPhase::Unconfirmed;
    };
    for item in items {
        if item.get("status").and_then(Value::as_str) != Some("inProgress") {
            continue;
        }
        return match item.get("type").and_then(Value::as_str) {
            Some("commandExecution") if item.get("processId").and_then(Value::as_str).is_some() => {
                ExecutionPhase::RunningCommand
            }
            Some("commandExecution" | "customToolCall" | "mcpToolCall" | "dynamicToolCall") => {
                ExecutionPhase::WaitingForTool
            }
            Some("reasoning" | "agentMessage") => ExecutionPhase::Thinking,
            _ => ExecutionPhase::Unconfirmed,
        };
    }
    ExecutionPhase::Unconfirmed
}

fn codex_execution_progress(value: &Value) -> Option<crate::execution_health::ExecutionPhase> {
    use crate::execution_health::ExecutionPhase;
    if !value
        .pointer("/params/delta")
        .and_then(Value::as_str)
        .is_some_and(|delta| !delta.is_empty())
    {
        return None;
    }
    match value.get("method").and_then(Value::as_str) {
        Some("item/commandExecution/outputDelta") => Some(ExecutionPhase::RunningCommand),
        Some("process/outputDelta") => Some(ExecutionPhase::Background),
        Some("item/reasoning/textDelta" | "item/reasoning/summaryTextDelta") => {
            Some(ExecutionPhase::Thinking)
        }
        _ => None,
    }
}

fn command_status_snapshot(
    value: &Value,
    turn_id: Option<&str>,
    item_id: &str,
) -> CommandStatusSnapshot {
    let turn = codex_turn_in_snapshot(value, turn_id).unwrap_or(&Value::Null);
    let item = turn
        .get("items")
        .and_then(Value::as_array)
        .and_then(|items| {
            items.iter().find(|item| {
                item.get("type").and_then(Value::as_str) == Some("commandExecution")
                    && item.get("id").and_then(Value::as_str) == Some(item_id)
            })
        });
    CommandStatusSnapshot {
        item_found: item.is_some(),
        command_status: item
            .and_then(|item| item.get("status"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        process_id: item
            .and_then(|item| item.get("processId"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        turn_status: turn
            .get("status")
            .and_then(Value::as_str)
            .map(str::to_owned),
        turn_error: turn
            .pointer("/error/message")
            .and_then(Value::as_str)
            .map(str::to_owned),
    }
}

pub(crate) async fn send_json_rpc_request(
    writer: &mut (impl AsyncWrite + Unpin),
    next_request_id: &mut u64,
    method: &str,
    params: Value,
) -> Result<u64> {
    let request_id = *next_request_id;
    *next_request_id += 1;
    write_json_line(
        writer,
        &serde_json::json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params,
        }),
    )
    .await?;
    debug_log!("[codex:jsonrpc:send] id={request_id} method={method}");
    Ok(request_id)
}

async fn send_json_rpc_response(
    writer: &mut (impl AsyncWrite + Unpin),
    request_id: &str,
    result: Value,
) -> Result<()> {
    let id = request_id
        .parse::<u64>()
        .map(Value::from)
        .unwrap_or_else(|_| Value::String(request_id.to_string()));
    write_json_line(
        writer,
        &serde_json::json!({
            "id": id,
            "result": result,
        }),
    )
    .await?;
    debug_log!("[codex:jsonrpc:send-response] id={request_id}");
    Ok(())
}

async fn send_json_rpc_error(
    writer: &mut (impl AsyncWrite + Unpin),
    request_id: &str,
    code: i64,
    message: &str,
) -> Result<()> {
    let id = request_id
        .parse::<u64>()
        .map(Value::from)
        .unwrap_or_else(|_| Value::String(request_id.to_string()));
    write_json_line(
        writer,
        &serde_json::json!({
            "id": id,
            "error": {
                "code": code,
                "message": message,
            },
        }),
    )
    .await?;
    debug_log!("[codex:jsonrpc:send-error] id={request_id} code={code} message={message}");
    Ok(())
}

pub(crate) async fn send_json_rpc_notification(
    writer: &mut (impl AsyncWrite + Unpin),
    method: &str,
    params: Option<Value>,
) -> Result<()> {
    let mut message = serde_json::json!({
        "jsonrpc": "2.0",
        "method": method,
    });
    if let Some(params) = params {
        message["params"] = params;
    }
    write_json_line(writer, &message).await
}

async fn handle_acp_client_method_request(
    state: &AppState,
    writer: &mut (impl AsyncWrite + Unpin),
    request_id: &str,
    method: &str,
    params: Value,
) -> Result<()> {
    match method {
        "fs/read_text_file" => {
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .context("fs/read_text_file missing path")?;
            let line = params.get("line").and_then(|v| v.as_u64());
            let limit = params.get("limit").and_then(|v| v.as_u64());
            let session_proj = state
                .project_root_path_for_session(
                    params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                )
                .await
                .ok();
            let full_path = if Path::new(path).is_absolute() {
                PathBuf::from(path)
            } else if let Some(ref root) = session_proj {
                Path::new(root).join(path)
            } else {
                PathBuf::from(path)
            };
            let contents = tokio::fs::read_to_string(&full_path)
                .await
                .context(format!("failed to read file: {}", full_path.display()))?;
            let lines: Vec<&str> = contents.lines().collect();
            let start = line.unwrap_or(1).saturating_sub(1) as usize;
            let content = if let Some(limit) = limit {
                let end = (start + limit as usize).min(lines.len());
                lines[start..end].join("\n")
            } else if start > 0 {
                lines[start..].join("\n")
            } else {
                contents
            };
            send_json_rpc_response(
                writer,
                request_id,
                serde_json::json!({ "content": content }),
            )
            .await
        }
        "fs/write_text_file" => {
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .context("fs/write_text_file missing path")?;
            let content = params
                .get("content")
                .and_then(Value::as_str)
                .context("fs/write_text_file missing content")?;
            let session_proj = state
                .project_root_path_for_session(
                    params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                )
                .await
                .ok();
            let full_path = if Path::new(path).is_absolute() {
                PathBuf::from(path)
            } else if let Some(ref root) = session_proj {
                Path::new(root).join(path)
            } else {
                PathBuf::from(path)
            };
            if let Some(parent) = full_path.parent() {
                tokio::fs::create_dir_all(parent).await.context(format!(
                    "failed to create parent dirs for: {}",
                    full_path.display()
                ))?;
            }
            tokio::fs::write(&full_path, content)
                .await
                .context(format!("failed to write file: {}", full_path.display()))?;
            send_json_rpc_response(writer, request_id, serde_json::json!({})).await
        }
        "secretStorage/get" | "secretStorage/getSecret" | "secrets/get" => {
            let key = secret_storage_key_from_params(&params)?;
            let value = state.secret_store().get(&key).await;
            send_json_rpc_response(
                writer,
                request_id,
                serde_json::json!({
                    "value": value,
                }),
            )
            .await
        }
        "secretStorage/set" | "secretStorage/setSecret" | "secrets/set" => {
            let (key, value) = secret_storage_key_value_from_params(&params)?;
            state.secret_store().set(key, value).await?;
            send_json_rpc_response(writer, request_id, serde_json::json!({})).await
        }
        "secretStorage/delete" | "secretStorage/deleteSecret" | "secrets/delete" => {
            let key = secret_storage_key_from_params(&params)?;
            state.secret_store().delete(&key).await?;
            send_json_rpc_response(writer, request_id, serde_json::json!({})).await
        }
        "terminal/create"
        | "terminal/kill"
        | "terminal/output"
        | "terminal/release"
        | "terminal/wait_for_exit" => {
            send_json_rpc_error(
                writer,
                request_id,
                -32601,
                "terminal methods not supported by bridge",
            )
            .await
        }
        _ => {
            send_json_rpc_error(
                writer,
                request_id,
                -32601,
                &format!("Method not found: {method}"),
            )
            .await
        }
    }
}

fn secret_storage_key_from_params(params: &Value) -> Result<String> {
    params
        .get("key")
        .or_else(|| params.get("name"))
        .or_else(|| params.pointer("/secret/key"))
        .or_else(|| params.pointer("/secret/name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .context("secret storage request did not include a key")
}

fn secret_storage_key_value_from_params(params: &Value) -> Result<(String, String)> {
    let key = secret_storage_key_from_params(params)?;
    let value = params
        .get("value")
        .or_else(|| params.pointer("/secret/value"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .context("secret storage set request did not include a value")?;
    Ok((key, value))
}

pub(crate) async fn write_json_line(
    writer: &mut (impl AsyncWrite + Unpin),
    value: &Value,
) -> Result<()> {
    let mut bytes = serde_json::to_vec(value)?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

// Server requests use an independent ID sequence. Match response envelopes only.
fn is_json_rpc_response_for(value: &Value, request_id: u64) -> bool {
    value.get("method").is_none()
        && (value.get("result").is_some() || value.get("error").is_some())
        && value.get("id").and_then(jsonrpc_id_to_string).as_deref()
            == Some(&request_id.to_string())
}

async fn wait_for_json_rpc_response(
    stdout_rx: &mut mpsc::UnboundedReceiver<std::result::Result<String, String>>,
    raw_stdout: &mut String,
    request_id: u64,
) -> Result<Value> {
    tokio::time::timeout(
        CODEX_JSON_RPC_RESPONSE_TIMEOUT,
        wait_for_json_rpc_response_unbounded(stdout_rx, raw_stdout, request_id),
    )
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "JSON-RPC runtime timed out waiting for response id={request_id} after {}s",
            CODEX_JSON_RPC_RESPONSE_TIMEOUT.as_secs()
        )
    })?
}

async fn wait_for_json_rpc_response_unbounded(
    stdout_rx: &mut mpsc::UnboundedReceiver<std::result::Result<String, String>>,
    raw_stdout: &mut String,
    request_id: u64,
) -> Result<Value> {
    loop {
        let line = stdout_rx
            .recv()
            .await
            .context("JSON-RPC runtime closed before responding")?
            .map_err(anyhow::Error::msg)?;
        if !raw_stdout.is_empty() {
            raw_stdout.push('\n');
        }
        raw_stdout.push_str(&line);
        debug_log!("[codex:jsonrpc:recv] {line}");
        let value: Value = serde_json::from_str(&line)
            .with_context(|| "JSON-RPC runtime produced invalid JSON")?;
        if is_json_rpc_response_for(&value, request_id) {
            if let Some(error) = value.get("error") {
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("JSON-RPC runtime request failed");
                bail!("{message}");
            }
            return Ok(value.get("result").cloned().unwrap_or(Value::Null));
        }
    }
}

async fn wait_for_json_rpc_response_with_timeout(
    stdout_rx: &mut mpsc::UnboundedReceiver<std::result::Result<String, String>>,
    raw_stdout: &mut String,
    request_id: u64,
    timeout: Duration,
) -> Result<Value> {
    match tokio::time::timeout(
        timeout,
        wait_for_json_rpc_response(stdout_rx, raw_stdout, request_id),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => bail!(
            "JSON-RPC runtime timed out waiting for response id={request_id} after {}ms",
            timeout.as_millis()
        ),
    }
}

async fn wait_for_acp_json_rpc_response(
    child: &mut Child,
    stdout_rx: &mut mpsc::UnboundedReceiver<std::result::Result<String, String>>,
    raw_stdout: &mut String,
    stderr_buffer: &Arc<tokio::sync::Mutex<String>>,
    request_id: u64,
    timeout: Duration,
    request_name: &str,
) -> Result<Value> {
    match wait_for_json_rpc_response_with_timeout(stdout_rx, raw_stdout, request_id, timeout).await
    {
        Ok(value) => Ok(value),
        Err(error) => {
            let stderr = stderr_buffer.lock().await.clone();
            if let Some(status) = child.try_wait()? {
                let code = status
                    .code()
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "signal".to_string());
                bail!(
                    "{}",
                    format_acp_runtime_exit_error(request_name, request_id, &code, stderr.trim())
                );
            }
            let stderr = stderr.trim();
            if stderr.is_empty() {
                Err(error)
            } else {
                Err(error.context(format!(
                    "ACP stdio runtime stderr while waiting for {request_name}: {stderr}"
                )))
            }
        }
    }
}

async fn wait_for_stdout_line(
    child: &mut Child,
    stdout_rx: &mut mpsc::UnboundedReceiver<std::result::Result<String, String>>,
    stderr_buffer: &Arc<tokio::sync::Mutex<String>>,
    timeout: Duration,
    request_name: &str,
) -> Result<String> {
    match tokio::time::timeout(timeout, stdout_rx.recv()).await {
        Ok(Some(Ok(line))) => Ok(line),
        Ok(Some(Err(error))) => {
            bail!("ACP stdio runtime stdout error during {request_name}: {error}")
        }
        Ok(None) => {
            let status = child
                .try_wait()
                .context("failed to poll ACP stdio runtime while reading stdout")?;
            let status_code = status
                .map(|value| value.to_string())
                .unwrap_or_else(|| "running".to_string());
            let stderr = stderr_buffer.lock().await.clone();
            bail!(
                "{}",
                format_acp_runtime_exit_error(request_name, 0, &status_code, stderr.trim())
            );
        }
        Err(_) => bail!(
            "ACP stdio runtime timed out waiting for {request_name} output after {}ms",
            timeout.as_millis()
        ),
    }
}

fn format_acp_runtime_exit_error(
    request_name: &str,
    request_id: u64,
    status_code: &str,
    stderr: &str,
) -> String {
    let mut message = if stderr.is_empty() {
        format!(
            "ACP stdio runtime exited before responding to {request_name} (id={request_id}, status={status_code})"
        )
    } else {
        format!(
            "ACP stdio runtime exited before responding to {request_name} (id={request_id}, status={status_code}): {stderr}"
        )
    };
    let stderr_lower = stderr.to_ascii_lowercase();
    if stderr_lower.contains("not logged in") || stderr_lower.contains("please log in") {
        message.push_str(". Run `kiro-cli login` and try again.");
    }
    message
}

fn fallback_text(raw_stdout: &str) -> Option<String> {
    raw_stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|value| {
            if value.pointer("/params/item/phase").and_then(Value::as_str) == Some("commentary") {
                return None;
            }
            value
                .pointer("/params/item/text")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .map(ToString::to_string)
        })
        .next_back()
}

pub(crate) fn jsonrpc_id_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

fn approval_decisions_contain(value: Option<&Value>, expected: &str) -> bool {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items.iter().any(|item| {
                item.as_str() == Some(expected)
                    || item
                        .as_object()
                        .map(|map| map.contains_key(expected))
                        .unwrap_or(false)
            })
        })
        .unwrap_or(false)
}

fn render_file_change_approval_command(params: &Value) -> Option<String> {
    let files = params
        .get("files")
        .or_else(|| params.get("fileChanges"))
        .or_else(|| params.get("changes"))
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(file_change_path)
                .take(5)
                .collect::<Vec<_>>()
        })
        .filter(|paths| !paths.is_empty());

    if let Some(paths) = files {
        let suffix = if paths.len() == 5 { "..." } else { "" };
        return Some(format!("edit files: {}{}", paths.join(", "), suffix));
    }

    params
        .get("path")
        .or_else(|| params.get("file"))
        .or_else(|| params.pointer("/file/path"))
        .and_then(Value::as_str)
        .map(|path| format!("edit file: {path}"))
        .or_else(|| Some("apply proposed edits".to_string()))
}

fn file_change_path(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(ToString::to_string)
        .or_else(|| {
            value
                .get("path")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .or_else(|| {
            value
                .get("file")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .or_else(|| {
            value
                .get("relativePath")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
}

fn render_approval_summary(request: &ApprovalRequest) -> String {
    let command = request
        .command
        .as_deref()
        .filter(|command| !command.is_empty())
        .unwrap_or("unknown command");
    let reason = request.reason.as_deref().unwrap_or("等待用户审批");
    format!("[approval] {reason}: {command}")
}

fn render_command_summary(command: &str, status: &str, exit_code: Option<i64>) -> String {
    let command = if command.trim().is_empty() {
        "command"
    } else {
        command
    };
    match exit_code {
        Some(code) => format!("[command:{status}] {command} (exit {code})"),
        None => format!("[command:{status}] {command}"),
    }
}

fn render_command_stalled_summary(command: &str, reason: &str) -> String {
    let command = if command.trim().is_empty() {
        "command"
    } else {
        command
    };
    format!("[command:stalled] {command} ({reason})")
}

fn render_web_search_summary(query: &str, method: &str) -> String {
    let query = if query.trim().is_empty() {
        "search"
    } else {
        query
    };
    match method {
        "item/started" => format!("[web] searching: {query}"),
        _ => format!("[web] finished: {query}"),
    }
}

fn render_codex_startup_status(params: &Value) -> Option<String> {
    let status = params
        .get("status")
        .or_else(|| params.pointer("/startupStatus/status"))
        .and_then(Value::as_str)?;
    match status {
        "ready" | "completed" => None,
        other => {
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("server");
            let error = params
                .get("error")
                .and_then(extract_display_text)
                .unwrap_or_default();
            Some(format!(
                "[mcp] {name}: startup {other}{}",
                if error.is_empty() {
                    String::new()
                } else {
                    format!(": {error}")
                }
            ))
        }
    }
}

fn render_codex_thread_status(params: &Value) -> Option<String> {
    let status = params
        .get("status")
        .or_else(|| params.pointer("/thread/status"))
        .and_then(extract_status_text)?;
    let summary = match status {
        "running" => "[thread] running",
        "waiting" => "[thread] waiting",
        "idle" => return None,
        other => return Some(format!("[thread] {other}")),
    };
    Some(summary.to_string())
}

fn extract_status_text(value: &Value) -> Option<&str> {
    match value {
        Value::String(status) if !status.trim().is_empty() => Some(status.trim()),
        Value::Object(map) => map
            .get("status")
            .or_else(|| map.get("type"))
            .or_else(|| map.get("state"))
            .and_then(extract_status_text),
        _ => None,
    }
}

fn render_codex_plan_update(params: &Value) -> Option<String> {
    let steps = params
        .get("steps")
        .or_else(|| params.pointer("/plan/steps"))
        .or_else(|| params.get("items"))
        .or_else(|| params.pointer("/plan/items"))
        .and_then(Value::as_array)?;
    let previews = steps
        .iter()
        .filter_map(|step| {
            step.get("title")
                .or_else(|| step.get("step"))
                .or_else(|| step.get("content"))
                .or_else(|| step.get("text"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .map(ToString::to_string)
        })
        .take(3)
        .collect::<Vec<_>>();
    let count = steps.len();
    if previews.is_empty() {
        Some(format!("[plan] updated ({count} steps)"))
    } else {
        Some(format!("[plan] {} ({count} steps)", previews.join(" | ")))
    }
}

fn render_codex_file_change_delta(params: &Value) -> Option<String> {
    let files = collect_file_paths(params);
    let preview = if files.is_empty() {
        params
            .get("delta")
            .and_then(Value::as_str)
            .or_else(|| params.get("output").and_then(Value::as_str))
            .or_else(|| params.get("text").and_then(Value::as_str))
            .map(|text| truncate_tool_text(text, 120))
            .filter(|text| !text.is_empty())?
    } else {
        format_file_preview(&files)
    };
    Some(format!("[file:delta] {preview}"))
}

fn render_codex_turn_diff(params: &Value) -> Option<String> {
    let diff = parse_codex_turn_diff(params);
    let mut segments = Vec::new();
    if !diff.files.is_empty() {
        segments.push(format_file_preview(&diff.files));
    }
    match (diff.added, diff.removed) {
        (Some(added), Some(removed)) => segments.push(format!("+{added} -{removed}")),
        (Some(added), None) => segments.push(format!("+{added}")),
        (None, Some(removed)) => segments.push(format!("-{removed}")),
        (None, None) => {}
    }

    if let Some(summary) = diff.summary {
        segments.push(summary);
    }

    Some(if segments.is_empty() {
        "[diff] updated".to_string()
    } else {
        format!("[diff] {}", segments.join(" | "))
    })
}

fn parse_codex_turn_diff(params: &Value) -> CodexDiff {
    let patch = find_first_text(params, &["diff", "patch", "unifiedDiff", "unified_diff"]);
    let mut files = collect_file_paths(params);
    if let Some(patch) = patch.as_deref() {
        files.extend(collect_unified_diff_paths(patch));
    }
    files.sort();
    files.dedup();
    let patch_counts = patch.as_deref().map(count_unified_diff_changes);
    let added = find_first_i64(
        params,
        &[
            "added",
            "insertions",
            "linesAdded",
            "additions",
            "totalAdded",
        ],
    )
    .or(patch_counts.map(|counts| counts.0));
    let removed = find_first_i64(
        params,
        &[
            "removed",
            "deletions",
            "linesRemoved",
            "totalRemoved",
            "deletionsCount",
        ],
    )
    .or(patch_counts.map(|counts| counts.1));
    let summary = params
        .get("summary")
        .or_else(|| params.get("title"))
        .or_else(|| params.get("description"))
        .and_then(extract_display_text)
        .map(|text| truncate_tool_text(&text, 80))
        .filter(|text| !text.is_empty());
    CodexDiff {
        files,
        added,
        removed,
        patch,
        summary,
    }
}

fn render_codex_status_notification(method: &str, params: &Value) -> Option<String> {
    match method {
        "mcpServer/startupStatus/updated" => render_codex_startup_status(params),
        "thread/status/changed" => render_codex_thread_status(params),
        "turn/started" => Some("[turn] started".to_string()),
        "turn/plan/updated" => render_codex_plan_update(params),
        "item/fileChange/outputDelta" | "item/fileChange/patchUpdated" => {
            render_codex_file_change_delta(params)
        }
        "turn/diff/updated" => render_codex_turn_diff(params),
        "thread/archived" => render_codex_thread_lifecycle(params, "archived"),
        "thread/deleted" => render_codex_thread_lifecycle(params, "deleted"),
        "thread/unarchived" => render_codex_thread_lifecycle(params, "unarchived"),
        "thread/closed" => render_codex_thread_lifecycle(params, "closed"),
        "skills/changed" => Some("[skills] changed".to_string()),
        "thread/name/updated" => render_codex_thread_name(params),
        "thread/goal/updated" => render_codex_thread_goal(params, "updated"),
        "thread/goal/cleared" => Some("[goal] cleared".to_string()),
        "thread/settings/updated" => Some("[thread] settings updated".to_string()),
        "thread/compacted" => Some("[context] compacted".to_string()),
        "hook/started" => Some("[hook] started".to_string()),
        "hook/completed" => Some("[hook] completed".to_string()),
        "item/reasoning/textDelta" | "item/reasoning/summaryTextDelta" => {
            render_codex_delta_status(params, "[reasoning]", "delta")
        }
        "item/reasoning/summaryPartAdded" => Some("[reasoning] summary updated".to_string()),
        "item/plan/delta" => render_codex_delta_status(params, "[plan]", "delta"),
        "command/exec/outputDelta" => render_codex_base64_output_status(params, "[exec]"),
        "process/outputDelta" => render_codex_base64_output_status(params, "[process]"),
        "process/exited" => render_codex_process_exit(params),
        "item/commandExecution/outputDelta" => {
            render_codex_delta_status(params, "[command:output]", "delta")
        }
        "item/commandExecution/terminalInteraction" => {
            Some("[command] terminal interaction".to_string())
        }
        "item/autoApprovalReview/started" => Some("[approval] auto review started".to_string()),
        "item/autoApprovalReview/completed" => Some("[approval] auto review completed".to_string()),
        "rawResponseItem/completed" => None,
        "mcpServer/oauthLogin/completed" => {
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("server");
            let success = params.get("success").and_then(Value::as_bool) == Some(true);
            let error = params
                .get("error")
                .and_then(extract_display_text)
                .unwrap_or_default();
            Some(format!(
                "[mcp] {name}: oauth login {}{}",
                if success { "completed" } else { "failed" },
                if error.is_empty() {
                    String::new()
                } else {
                    format!(": {error}")
                }
            ))
        }
        "account/updated" => render_codex_account_updated(params),
        "app/list/updated" => render_codex_app_list_updated(params),
        "remoteControl/status/changed" => render_codex_remote_control_status(params),
        "externalAgentConfig/import/completed" => {
            Some("[external-agent] config import completed".to_string())
        }
        "fs/changed" => render_codex_fs_changed(params),
        "item/mcpToolCall/progress" => render_codex_mcp_tool_progress(params),
        "model/rerouted" => render_codex_model_reroute(params),
        "model/verification" => render_codex_model_verification(params),
        "turn/moderationMetadata" => Some("[moderation] metadata updated".to_string()),
        "warning" | "guardianWarning" | "deprecationNotice" | "configWarning" => {
            render_codex_notice(params, method)
        }
        "fuzzyFileSearch/sessionUpdated" => render_codex_fuzzy_search(params, "updated"),
        "fuzzyFileSearch/sessionCompleted" => render_codex_fuzzy_search(params, "completed"),
        "thread/realtime/started" => Some("[realtime] started".to_string()),
        "thread/realtime/itemAdded" => render_codex_realtime_item(params),
        "thread/realtime/transcript/delta" => render_codex_realtime_transcript(params, "delta"),
        "thread/realtime/transcript/done" => render_codex_realtime_transcript(params, "done"),
        "thread/realtime/outputAudio/delta" => Some("[realtime] output audio".to_string()),
        "thread/realtime/sdp" => Some("[realtime] sdp received".to_string()),
        "thread/realtime/error" => render_codex_notice(params, "warning")
            .map(|message| message.replacen("[warning]", "[realtime:error]", 1)),
        "thread/realtime/closed" => render_codex_realtime_closed(params),
        "windows/worldWritableWarning" => render_codex_windows_world_writable(params),
        "windowsSandbox/setupCompleted" => render_codex_windows_sandbox(params),
        "account/login/completed" => render_codex_account_login(params),
        _ => None,
    }
}

fn render_codex_thread_lifecycle(params: &Value, action: &str) -> Option<String> {
    let thread_id = params
        .get("threadId")
        .or_else(|| params.pointer("/thread/id"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 16));
    Some(match thread_id {
        Some(thread_id) if !thread_id.is_empty() => format!("[thread] {action}: {thread_id}"),
        _ => format!("[thread] {action}"),
    })
}

fn render_codex_thread_name(params: &Value) -> Option<String> {
    let name = params
        .get("threadName")
        .or_else(|| params.pointer("/thread/name"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 80))
        .filter(|text| !text.is_empty())?;
    Some(format!("[thread] renamed: {name}"))
}

fn render_codex_thread_goal(params: &Value, action: &str) -> Option<String> {
    let goal = params
        .pointer("/goal/objective")
        .or_else(|| params.pointer("/goal/text"))
        .or_else(|| params.pointer("/goal/title"))
        .or_else(|| params.get("goal"))
        .and_then(extract_text_from_json)
        .map(|text| truncate_tool_text(&text, 100))
        .filter(|text| !text.is_empty())?;
    Some(format!("[goal] {action}: {goal}"))
}

fn render_codex_delta_status(params: &Value, label: &str, key: &str) -> Option<String> {
    let text = params
        .get(key)
        .and_then(Value::as_str)
        .or_else(|| params.get("text").and_then(Value::as_str))
        .or_else(|| params.get("message").and_then(Value::as_str))
        .map(|text| truncate_tool_text(text, 120))
        .filter(|text| !text.is_empty())?;
    Some(format!("{label} {text}"))
}

fn render_codex_base64_output_status(params: &Value, label: &str) -> Option<String> {
    use base64::Engine;

    let stream = params
        .get("stream")
        .and_then(Value::as_str)
        .unwrap_or("output");
    let encoded = params.get("deltaBase64").and_then(Value::as_str)?;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .map(|text| truncate_tool_text(&text, 120))
        .filter(|text| !text.is_empty())?;
    Some(format!("{label}:{stream} {decoded}"))
}

fn render_codex_process_exit(params: &Value) -> Option<String> {
    let exit_code = params.get("exitCode").and_then(Value::as_i64)?;
    let mut segments = vec![format!("exit {exit_code}")];
    for key in ["stdout", "stderr"] {
        if let Some(text) = params
            .get(key)
            .and_then(Value::as_str)
            .map(|text| truncate_tool_text(text, 80))
            .filter(|text| !text.is_empty())
        {
            segments.push(format!("{key}: {text}"));
        }
    }
    Some(format!("[process] {}", segments.join(" | ")))
}

fn render_codex_mcp_tool_progress(params: &Value) -> Option<String> {
    params
        .get("message")
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 120))
        .filter(|text| !text.is_empty())
        .map(|message| format!("[mcp:tool] {message}"))
}

fn render_codex_account_updated(params: &Value) -> Option<String> {
    let auth = params
        .get("authMode")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let plan = params.get("planType").and_then(Value::as_str);
    Some(match plan {
        Some(plan) => format!("[account] updated auth={auth} plan={plan}"),
        None => format!("[account] updated auth={auth}"),
    })
}

fn render_codex_app_list_updated(params: &Value) -> Option<String> {
    let count = params
        .get("data")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    Some(format!("[apps] list updated ({count})"))
}

fn render_codex_remote_control_status(params: &Value) -> Option<String> {
    let status = params
        .get("status")
        .and_then(extract_text_from_json)
        .unwrap_or_else(|| "updated".to_string());
    let server = params
        .get("serverName")
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 60));
    Some(match server {
        Some(server) if !server.is_empty() => format!("[remote-control] {status}: {server}"),
        _ => format!("[remote-control] {status}"),
    })
}

fn render_codex_fs_changed(params: &Value) -> Option<String> {
    let paths = params
        .get("changedPaths")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    Some(if paths.is_empty() {
        "[fs] changed".to_string()
    } else {
        format!("[fs] changed {}", format_file_preview(&paths))
    })
}

fn render_codex_model_reroute(params: &Value) -> Option<String> {
    let from = params
        .get("fromModel")
        .and_then(Value::as_str)
        .unwrap_or("model");
    let to = params
        .get("toModel")
        .and_then(Value::as_str)
        .unwrap_or("model");
    let reason = params
        .get("reason")
        .and_then(extract_text_from_json)
        .map(|text| truncate_tool_text(&text, 80))
        .filter(|text| !text.is_empty());
    Some(match reason {
        Some(reason) => format!("[model] rerouted {from} -> {to}: {reason}"),
        None => format!("[model] rerouted {from} -> {to}"),
    })
}

fn render_codex_model_verification(params: &Value) -> Option<String> {
    let count = params
        .get("verifications")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    Some(if count == 0 {
        "[model] verification updated".to_string()
    } else {
        format!("[model] verification updated ({count})")
    })
}

fn render_codex_notice(params: &Value, method: &str) -> Option<String> {
    let label = match method {
        "guardianWarning" => "[guardian]",
        "deprecationNotice" => "[deprecation]",
        "configWarning" => "[config]",
        _ => "[warning]",
    };
    let text = params
        .get("message")
        .or_else(|| params.get("summary"))
        .or_else(|| params.get("details"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 160))
        .filter(|text| !text.is_empty())?;
    Some(format!("{label} {text}"))
}

fn render_codex_fuzzy_search(params: &Value, action: &str) -> Option<String> {
    let query = params
        .get("query")
        .or_else(|| params.get("pattern"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 80));
    Some(match query {
        Some(query) if !query.is_empty() => format!("[file-search] {action}: {query}"),
        _ => format!("[file-search] {action}"),
    })
}

fn render_codex_realtime_item(params: &Value) -> Option<String> {
    let item_type = params
        .pointer("/item/type")
        .and_then(Value::as_str)
        .unwrap_or("item");
    Some(format!("[realtime] item added: {item_type}"))
}

fn render_codex_realtime_transcript(params: &Value, phase: &str) -> Option<String> {
    let role = params
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("audio");
    let text = params
        .get(if phase == "done" { "text" } else { "delta" })
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 120))
        .filter(|text| !text.is_empty())?;
    Some(format!("[realtime:{role}:{phase}] {text}"))
}

fn render_codex_realtime_closed(params: &Value) -> Option<String> {
    let reason = params
        .get("reason")
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 80))
        .filter(|text| !text.is_empty());
    Some(match reason {
        Some(reason) => format!("[realtime] closed: {reason}"),
        None => "[realtime] closed".to_string(),
    })
}

fn render_codex_windows_world_writable(params: &Value) -> Option<String> {
    let extra = params
        .get("extraCount")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let paths = params
        .get("samplePaths")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let failed_scan = params
        .get("failedScan")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if failed_scan {
        return Some("[windows] world-writable path scan failed".to_string());
    }
    Some(if paths.is_empty() {
        format!("[windows] world-writable paths detected (+{extra})")
    } else {
        format!(
            "[windows] world-writable paths: {} (+{extra})",
            format_file_preview(&paths)
        )
    })
}

fn render_codex_windows_sandbox(params: &Value) -> Option<String> {
    let mode = params
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("setup");
    let success = params
        .get("success")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let error = params
        .get("error")
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 100))
        .filter(|text| !text.is_empty());
    Some(match (success, error) {
        (true, _) => format!("[windows-sandbox] {mode} ready"),
        (false, Some(error)) => format!("[windows-sandbox] {mode} failed: {error}"),
        (false, None) => format!("[windows-sandbox] {mode} failed"),
    })
}

fn render_codex_account_login(params: &Value) -> Option<String> {
    let success = params
        .get("success")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let error = params
        .get("error")
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 100))
        .filter(|text| !text.is_empty());
    Some(match (success, error) {
        (true, _) => "[account] login completed".to_string(),
        (false, Some(error)) => format!("[account] login failed: {error}"),
        (false, None) => "[account] login failed".to_string(),
    })
}

fn render_generic_item_summary(item_type: &str, item: &Value, method: &str) -> Option<String> {
    let normalized = item_type.trim();
    if normalized.is_empty() {
        return None;
    }

    let phase = if method == "item/started" {
        "running"
    } else {
        "done"
    };

    if normalized.to_ascii_lowercase().contains("todo") {
        let todo_items = item
            .get("todos")
            .or_else(|| item.get("items"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|entry| {
                        entry
                            .get("content")
                            .or_else(|| entry.get("text"))
                            .or_else(|| entry.get("title"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|text| !text.is_empty())
                            .map(ToString::to_string)
                    })
                    .take(3)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let count = item
            .get("todos")
            .or_else(|| item.get("items"))
            .and_then(Value::as_array)
            .map(|items| items.len())
            .unwrap_or(todo_items.len());
        return Some(if todo_items.is_empty() {
            format!("[todo:{phase}] {count} items")
        } else {
            format!("[todo:{phase}] {} ({count} items)", todo_items.join(" | "))
        });
    }

    let files = collect_file_paths(item);
    if !files.is_empty() {
        let preview = files.iter().take(3).cloned().collect::<Vec<_>>().join(", ");
        return Some(format!(
            "[file:{phase}] {}{}",
            preview,
            if files.len() > 3 {
                format!(" +{} more", files.len() - 3)
            } else {
                String::new()
            }
        ));
    }

    let output = item
        .get("stdout")
        .or_else(|| item.get("stderr"))
        .or_else(|| item.get("output"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 120));
    if let Some(output) = output.filter(|text| !text.is_empty()) {
        return Some(format!("[{normalized}:{phase}] {output}"));
    }

    let title = item
        .get("title")
        .or_else(|| item.get("description"))
        .or_else(|| item.get("name"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 120));
    title.map(|title| format!("[{normalized}:{phase}] {title}"))
}

fn collect_file_paths(value: &Value) -> Vec<String> {
    let mut results = Vec::new();
    collect_file_paths_inner(value, &mut results);
    results.sort();
    results.dedup();
    results
}

fn format_file_preview(files: &[String]) -> String {
    let preview = files.iter().take(3).cloned().collect::<Vec<_>>().join(", ");
    if files.len() > 3 {
        format!("{preview} +{} more", files.len() - 3)
    } else {
        preview
    }
}

fn find_first_i64(value: &Value, keys: &[&str]) -> Option<i64> {
    match value {
        Value::Object(map) => {
            for key in keys {
                if let Some(number) = map.get(*key).and_then(Value::as_i64) {
                    return Some(number);
                }
            }
            for nested in map.values() {
                if let Some(number) = find_first_i64(nested, keys) {
                    return Some(number);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(|item| find_first_i64(item, keys)),
        _ => None,
    }
}

fn find_first_text(value: &Value, keys: &[&str]) -> Option<String> {
    match value {
        Value::Object(map) => {
            for key in keys {
                if let Some(text) = map.get(*key).and_then(Value::as_str) {
                    if !text.trim().is_empty() {
                        return Some(text.to_string());
                    }
                }
            }
            map.values()
                .find_map(|nested| find_first_text(nested, keys))
        }
        Value::Array(items) => items.iter().find_map(|item| find_first_text(item, keys)),
        _ => None,
    }
}

fn collect_unified_diff_paths(patch: &str) -> Vec<String> {
    let mut paths = Vec::new();
    for line in patch.lines() {
        let path = line
            .strip_prefix("diff --git a/")
            .and_then(|value| value.split_once(" b/").map(|(_, path)| path))
            .or_else(|| line.strip_prefix("+++ b/"))
            .or_else(|| line.strip_prefix("--- a/"));
        if let Some(path) = path
            .map(str::trim)
            .filter(|path| !path.is_empty() && *path != "/dev/null")
        {
            paths.push(path.to_string());
        }
    }
    paths.sort();
    paths.dedup();
    paths
}

fn count_unified_diff_changes(patch: &str) -> (i64, i64) {
    patch.lines().fold((0, 0), |(added, removed), line| {
        if line.starts_with("+++") {
            (added, removed)
        } else if line.starts_with("---") {
            (added, removed)
        } else if line.starts_with('+') {
            (added + 1, removed)
        } else if line.starts_with('-') {
            (added, removed + 1)
        } else {
            (added, removed)
        }
    })
}

fn collect_file_paths_inner(value: &Value, results: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for key in ["filePath", "file_path", "path", "target_file"] {
                if let Some(path) = map.get(key).and_then(Value::as_str) {
                    let path = path.trim();
                    if !path.is_empty() && looks_like_file_path(path) {
                        results.push(path.to_string());
                    }
                }
            }
            for nested in map.values() {
                collect_file_paths_inner(nested, results);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_file_paths_inner(item, results);
            }
        }
        _ => {}
    }
}

fn looks_like_file_path(path: &str) -> bool {
    path.contains('/') || path.contains('.') || path.contains('\\')
}

/// Returns the first human-readable text carried by a provider event.
/// Providers use both flat strings and nested summary/content-part structures.
fn extract_display_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => (!text.trim().is_empty()).then(|| text.trim().to_string()),
        Value::Array(items) => items.iter().find_map(extract_display_text),
        Value::Object(map) => [
            "text",
            "summary",
            "content",
            "description",
            "title",
            "message",
            "reasoning",
        ]
        .iter()
        .find_map(|key| map.get(*key).and_then(extract_display_text)),
        _ => None,
    }
}

/// Adds a compact explanation to unknown protocol events without dumping payloads.
fn summarize_event_fields(value: &Value) -> String {
    let Some(map) = value.as_object() else {
        return String::new();
    };
    let details = [
        "message",
        "summary",
        "description",
        "title",
        "name",
        "status",
        "reason",
        "error",
    ]
    .iter()
    .filter_map(|key| {
        map.get(*key)
            .and_then(extract_display_text)
            .map(|text| format!("{key}={}", truncate_tool_text(&text, 120)))
    })
    .take(2)
    .collect::<Vec<_>>();
    if details.is_empty() {
        String::new()
    } else {
        format!(" ({})", details.join(", "))
    }
}

fn truncate_tool_text(text: &str, max_chars: usize) -> String {
    let text = text.trim().replace('\n', " ");
    let mut chars = text.chars();
    let truncated: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{truncated}...")
    } else {
        truncated
    }
}

#[derive(Default)]
struct ClaudeStreamingState {
    display_blocks: Vec<String>,
    assistant_blocks: Vec<String>,
    latest_status: Option<String>,
    latest_activity_key: Option<String>,
    current_block_is_tool: bool,
    partial_text: Option<String>,
    stream_text: String,
    session_id: Option<String>,
    pending_writes: HashMap<String, String>,
    written_files: Vec<(String, String)>,
}

fn agent_status_is_active(status: Option<&str>) -> bool {
    let Some(status) = status else {
        return false;
    };
    let status = status.to_ascii_lowercase();
    ["tool", "running", "working", "executing"]
        .iter()
        .any(|marker| status.contains(marker))
}

impl ClaudeStreamingState {
    fn current_status(&self) -> Option<&str> {
        self.latest_status.as_deref()
    }

    fn current_activity(&self) -> Option<ProviderActivity> {
        let mut activity = provider_activity_from_status(self.latest_status.clone()?);
        if matches!(
            activity.kind,
            ActivityKind::ToolCall | ActivityKind::ToolResult
        ) {
            activity.correlation_key = self.latest_activity_key.clone();
            if let Some(key) = &self.latest_activity_key {
                activity.payload = serde_json::json!({ "source": "claude", "tool_use_id": key });
            }
        }
        Some(activity)
    }

    fn clear_completed_activity(&mut self) {
        if self.latest_status.as_deref() == Some("[claude:tool] completed") {
            self.latest_activity_key = None;
            self.latest_status = None;
        }
    }

    fn ingest_line(&mut self, line: &str) -> Result<Option<String>> {
        let value = serde_json::from_str::<Value>(line)
            .with_context(|| "Claude stream produced invalid JSON")?;
        let Some(map) = value.as_object() else {
            return Ok(None);
        };

        match map.get("type").and_then(Value::as_str).unwrap_or_default() {
            "assistant" => {
                if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                    for block in blocks {
                        if block["type"].as_str() == Some("tool_use")
                            && matches!(
                                block["name"].as_str(),
                                Some("Write" | "Edit" | "MultiEdit" | "NotebookEdit")
                            )
                            && let Some(id) = block["id"].as_str()
                            && let Some(path) = block["input"]["file_path"]
                                .as_str()
                                .or_else(|| block["input"]["notebook_path"].as_str())
                        {
                            self.pending_writes.insert(id.to_owned(), path.to_owned());
                        }
                    }
                }
                Ok(self.ingest_assistant_text(
                    map.get("message")
                        .and_then(extract_text_from_json)
                        .or_else(|| map.get("content").and_then(extract_text_from_json))
                        .or_else(|| map.get("text").and_then(extract_text_from_json)),
                ))
            }
            "user" => {
                if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                    for block in blocks {
                        if block["type"].as_str() == Some("tool_result")
                            && let Some(id) = block["tool_use_id"].as_str()
                            && let Some(path) = self.pending_writes.remove(id)
                            && block["is_error"].as_bool() != Some(true)
                        {
                            self.written_files.push((id.to_owned(), path));
                        }
                    }
                }
                Ok(None)
            }
            "stream_event" => {
                Ok(self.ingest_stream_event(map.get("event").or_else(|| map.get("stream_event"))))
            }
            "system" => {
                if self.session_id.is_none() {
                    self.session_id = map
                        .get("session_id")
                        .or_else(|| map.get("sessionId"))
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                }
                self.latest_status = map
                    .get("subtype")
                    .and_then(Value::as_str)
                    .map(|subtype| format!("[claude] {subtype}"));
                Ok(None)
            }
            "result" => {
                if map
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    let message = map
                        .get("result")
                        .and_then(extract_text_from_json)
                        .unwrap_or_else(|| "claude run failed".to_string());
                    bail!("{message}");
                }
                if let Some(text) = map
                    .get("result")
                    .and_then(extract_text_from_json)
                    .or_else(|| map.get("output_text").and_then(extract_text_from_json))
                    .or_else(|| map.get("text").and_then(extract_text_from_json))
                {
                    self.partial_text = None;
                    if self.assistant_blocks.last() != Some(&text) {
                        self.display_blocks.push(text.clone());
                        self.assistant_blocks.push(text);
                    }
                    self.latest_status = None;
                    Ok(self.render_assistant_text())
                } else {
                    Ok(None)
                }
            }
            other => {
                self.latest_status = Some(format!(
                    "[debug:claude:type] unhandled type={other}{}",
                    summarize_event_fields(&value)
                ));
                Ok(None)
            }
        }
    }

    fn ingest_stream_event(&mut self, event: Option<&Value>) -> Option<String> {
        let Some(event_value) = event else {
            return None;
        };
        let Some(event) = event_value.as_object() else {
            return None;
        };

        let event_type = event
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        match event_type {
            "content_block_start" => {
                let block = event.get("content_block").or_else(|| event.get("block"));
                self.current_block_is_tool = block
                    .and_then(|block| block.get("type"))
                    .and_then(Value::as_str)
                    == Some("tool_use");
                self.latest_activity_key = block
                    .and_then(|block| block.get("id"))
                    .and_then(Value::as_str)
                    .filter(|_| self.current_block_is_tool)
                    .map(|id| format!("claude:tool:{id}"));
                if let Some(text) = event
                    .get("content_block")
                    .and_then(extract_text_from_json)
                    .or_else(|| event.get("block").and_then(extract_text_from_json))
                {
                    self.stream_text.push_str(&text);
                    self.partial_text = Some(self.stream_text.clone());
                    self.latest_status = None;
                    return self.render_assistant_text();
                }
                self.latest_status = render_claude_stream_event_status(event_type, event_value);
                None
            }
            "content_block_delta" => {
                let text = event
                    .get("delta")
                    .and_then(extract_stream_delta_text)
                    .or_else(|| {
                        event
                            .get("text")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })?;
                self.stream_text.push_str(&text);
                self.partial_text = Some(self.stream_text.clone());
                self.latest_status = None;
                self.render_assistant_text()
            }
            "content_block_stop" | "message_stop" => {
                let text = self.stream_text.trim().to_string();
                if !text.is_empty() && self.assistant_blocks.last() != Some(&text) {
                    self.display_blocks.push(text.clone());
                    self.assistant_blocks.push(text);
                }
                self.partial_text = None;
                self.stream_text.clear();
                self.latest_status = if event_type == "content_block_stop"
                    && self.current_block_is_tool
                    && self.latest_activity_key.is_some()
                {
                    Some("[claude:tool] completed".to_string())
                } else {
                    None
                };
                self.current_block_is_tool = false;
                self.render_assistant_text()
            }
            "message_start" | "message_delta" => {
                self.latest_status = render_claude_stream_event_status(event_type, event_value);
                None
            }
            _ => {
                self.latest_status = render_claude_stream_event_status(event_type, event_value)
                    .or_else(|| {
                        Some(format!(
                            "[debug:claude:event] unhandled type={event_type}{}",
                            summarize_event_fields(event_value)
                        ))
                    });
                None
            }
        }
    }

    fn ingest_assistant_text(&mut self, text: Option<String>) -> Option<String> {
        let text = text?.trim().to_string();
        if text.is_empty() {
            return None;
        }
        self.partial_text = Some(text);
        self.latest_status = None;
        self.render_assistant_text()
    }

    fn ingest_external_status(&mut self, summary: String) -> Option<String> {
        self.latest_status = Some(summary);
        None
    }

    fn finish_text(&self) -> Option<String> {
        if let Some(text) = self.partial_text.as_ref() {
            let text = text.trim();
            if !text.is_empty() {
                return Some(text.to_string());
            }
        }
        let text = self.assistant_blocks.join("\n\n---\n\n");
        if text.trim().is_empty() {
            None
        } else {
            Some(text)
        }
    }

    fn render_assistant_text(&self) -> Option<String> {
        let mut blocks = self.display_blocks.clone();
        if let Some(text) = self.partial_text.as_ref() {
            let text = text.trim();
            if !text.is_empty() {
                blocks.push(text.to_string());
            }
        }
        let text = blocks.join("\n\n---\n\n").trim().to_string();
        if text.is_empty() { None } else { Some(text) }
    }
}

fn render_claude_stream_event_status(event_type: &str, event: &Value) -> Option<String> {
    match event_type {
        "message_start" => {
            let model = event
                .pointer("/message/model")
                .or_else(|| event.get("model"))
                .and_then(Value::as_str)
                .map(|text| truncate_tool_text(text, 80));
            Some(match model {
                Some(model) if !model.is_empty() => format!("[claude] message started: {model}"),
                _ => "[claude] message started".to_string(),
            })
        }
        "message_delta" => {
            let stop_reason = event
                .pointer("/delta/stop_reason")
                .or_else(|| event.get("stop_reason"))
                .and_then(Value::as_str)
                .map(|text| truncate_tool_text(text, 80));
            Some(match stop_reason {
                Some(reason) if !reason.is_empty() => format!("[claude] stop reason: {reason}"),
                _ => "[claude] message updated".to_string(),
            })
        }
        "content_block_start" => render_claude_content_block_status(
            event
                .get("content_block")
                .or_else(|| event.get("block"))
                .unwrap_or(&Value::Null),
            "started",
        ),
        "content_block_delta" => render_claude_delta_status(event),
        "content_block_stop" => Some("[claude] content block completed".to_string()),
        "message_stop" => Some("[claude] message completed".to_string()),
        "ping" => Some("[claude] ping".to_string()),
        "error" => render_claude_error_status(event),
        _ => None,
    }
}

fn render_claude_content_block_status(block: &Value, phase: &str) -> Option<String> {
    let block_type = block
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("content");
    match block_type {
        "tool_use" => {
            let tool = block.get("name").and_then(Value::as_str).unwrap_or("tool");
            let command = block
                .get("input")
                .and_then(extract_command_like_text)
                .map(|text| truncate_tool_text(&text, 120));
            Some(match command.filter(|text| !text.is_empty()) {
                Some(command) => format!("[claude:{tool}] {phase}: {command}"),
                None => format!("[claude:{tool}] {phase}"),
            })
        }
        "thinking" | "redacted_thinking" => {
            let detail = block
                .get("thinking")
                .or_else(|| block.get("text"))
                .and_then(extract_display_text)
                .map(|text| truncate_tool_text(&text, 240));
            Some(match detail {
                Some(detail) => format!("[claude:thinking] {phase}: {detail}"),
                None => format!("[claude] thinking {phase}"),
            })
        }
        "text" => None,
        other => Some(format!("[claude:{other}] {phase}")),
    }
}

fn render_claude_delta_status(event: &Value) -> Option<String> {
    let delta = event.get("delta").unwrap_or(&Value::Null);
    let delta_type = delta.get("type").and_then(Value::as_str).unwrap_or("delta");
    match delta_type {
        "text_delta" => None,
        "thinking_delta" => delta
            .get("thinking")
            .or_else(|| delta.get("text"))
            .and_then(Value::as_str)
            .map(|text| truncate_tool_text(text, 120))
            .filter(|text| !text.is_empty())
            .map(|text| format!("[claude:thinking] {text}")),
        "signature_delta" => Some("[claude:thinking] signature updated".to_string()),
        "input_json_delta" => delta
            .get("partial_json")
            .and_then(Value::as_str)
            .map(|text| truncate_tool_text(text, 120))
            .filter(|text| !text.is_empty())
            .map(|text| format!("[claude:tool-input] {text}")),
        other => Some(format!("[claude:{other}] delta")),
    }
}

fn render_claude_error_status(event: &Value) -> Option<String> {
    let text = event
        .pointer("/error/message")
        .or_else(|| event.pointer("/error/type"))
        .or_else(|| event.get("message"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 160))
        .filter(|text| !text.is_empty())?;
    Some(format!("[claude:error] {text}"))
}

#[cfg(test)]
#[derive(Default)]
struct OpenCodeStreamingState {
    session_id: Option<String>,
    assistant_text: String,
    latest_status: Option<String>,
    finished: bool,
}

#[cfg(test)]
enum OpenCodeStreamEvent {
    None,
    Content(String),
    Status(String),
    Session(String),
    Error(String),
}

#[cfg(test)]
impl OpenCodeStreamingState {
    fn ingest_line(&mut self, line: &str) -> Result<OpenCodeStreamEvent> {
        let value = serde_json::from_str::<Value>(line)
            .with_context(|| "opencode produced invalid JSON")?;
        let Some(map) = value.as_object() else {
            return Ok(OpenCodeStreamEvent::None);
        };

        if self.session_id.is_none()
            && let Some(session_id) = value.get("sessionID").and_then(Value::as_str)
        {
            self.session_id = Some(session_id.to_string());
            return Ok(OpenCodeStreamEvent::Session(session_id.to_string()));
        }

        match map.get("type").and_then(Value::as_str).unwrap_or_default() {
            "text" => {
                let text = value
                    .pointer("/part/text")
                    .or_else(|| value.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if text.is_empty() {
                    return Ok(OpenCodeStreamEvent::None);
                }
                self.assistant_text.push_str(text);
                Ok(OpenCodeStreamEvent::Content(self.assistant_text.clone()))
            }
            "step_start" | "step-start" => Ok(OpenCodeStreamEvent::Status(
                "[opencode] step started".to_string(),
            )),
            "step_finish" | "step-finish" => {
                self.finished = true;
                self.latest_status = None;
                Ok(OpenCodeStreamEvent::None)
            }
            "tool_use" | "tool-use" => render_opencode_tool_use_status(&value)
                .map(OpenCodeStreamEvent::Status)
                .map(Ok)
                .unwrap_or(Ok(OpenCodeStreamEvent::None)),
            "error" => Ok(OpenCodeStreamEvent::Error(render_opencode_error(&value))),
            "session" => value
                .get("id")
                .or_else(|| value.get("sessionID"))
                .and_then(Value::as_str)
                .map(|session_id| {
                    self.session_id = Some(session_id.to_string());
                    OpenCodeStreamEvent::Session(session_id.to_string())
                })
                .map(Ok)
                .unwrap_or(Ok(OpenCodeStreamEvent::None)),
            other if other.is_empty() => Ok(OpenCodeStreamEvent::None),
            other => Ok(OpenCodeStreamEvent::Status(format!(
                "[debug:opencode:type] unhandled type={other}{}",
                summarize_event_fields(&value)
            ))),
        }
    }

    fn finish_text(&self) -> Option<String> {
        let text = self.assistant_text.trim();
        if text.is_empty() {
            None
        } else {
            Some(text.to_string())
        }
    }
}

#[cfg(test)]
fn render_opencode_tool_use_status(value: &Value) -> Option<String> {
    let part = value.get("part").unwrap_or(value);
    let mut normalized = part.clone();
    if normalized.get("type").is_none() {
        normalized["type"] = Value::String("tool".to_string());
    }
    if normalized.pointer("/state/status").is_none() {
        let status = part
            .get("status")
            .or_else(|| value.get("status"))
            .cloned()
            .unwrap_or_else(|| Value::String("running".to_string()));
        normalized["state"]["status"] = status;
    }
    if normalized.pointer("/state/input").is_none() {
        if let Some(input) = part.get("input").or_else(|| part.get("args")) {
            normalized["state"]["input"] = input.clone();
        }
    }
    if normalized.get("tool").is_none() {
        if let Some(tool) = part.get("name").or_else(|| value.get("tool")) {
            normalized["tool"] = tool.clone();
        }
    }
    render_opencode_part_status(&normalized)
}

fn render_opencode_error(value: &Value) -> String {
    value
        .pointer("/error/data/message")
        .or_else(|| value.pointer("/error/message"))
        .or_else(|| value.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("opencode run failed")
        .to_string()
}

fn acp_extract_session_ref(value: &Value) -> Option<String> {
    value
        .pointer("/session/id")
        .or_else(|| value.pointer("/session_id"))
        .or_else(|| value.pointer("/thread/id"))
        .or_else(|| value.pointer("/thread_id"))
        .or_else(|| value.pointer("/conversation/id"))
        .or_else(|| value.pointer("/conversation_id"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

fn acp_extract_text(value: &Value) -> Option<String> {
    value
        .pointer("/delta/text")
        .or_else(|| value.pointer("/message/delta"))
        .or_else(|| value.pointer("/message/text"))
        .or_else(|| value.pointer("/text"))
        .or_else(|| value.pointer("/output_text"))
        .or_else(|| value.pointer("/content"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

fn acp_extract_status(value: &Value) -> Option<String> {
    let event_type = value
        .get("type")
        .or_else(|| value.get("event"))
        .and_then(Value::as_str)?;
    let summary = value
        .pointer("/status")
        .or_else(|| value.pointer("/state"))
        .or_else(|| value.pointer("/message"))
        .and_then(extract_text_from_json)
        .unwrap_or_default();
    Some(if summary.is_empty() {
        format!("[acp] {event_type}")
    } else {
        format!("[acp:{event_type}] {}", truncate_tool_text(&summary, 120))
    })
}

fn acp_event_is_done(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("done" | "turn.completed" | "response.completed" | "session.idle")
    ) || matches!(
        value.get("event").and_then(Value::as_str),
        Some("done" | "turn.completed" | "response.completed" | "session.idle")
    )
}

fn acp_event_is_error(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("error" | "turn.failed" | "response.failed")
    ) || value.get("error").is_some()
}

fn acp_extract_error(value: &Value) -> String {
    value
        .pointer("/error/message")
        .or_else(|| value.pointer("/message"))
        .or_else(|| value.pointer("/error"))
        .and_then(extract_text_from_json)
        .unwrap_or_else(|| "ACP run failed".to_string())
}

fn acp_event_to_approval(value: &Value) -> Option<ApprovalRequest> {
    let event_type = value
        .get("type")
        .or_else(|| value.get("event"))
        .and_then(Value::as_str)?;
    if !event_type.contains("approval") && !event_type.contains("permission") {
        return None;
    }
    let request_id = value
        .pointer("/approval/id")
        .or_else(|| value.pointer("/request_id"))
        .or_else(|| value.pointer("/id"))
        .and_then(Value::as_str)
        .unwrap_or("acp-approval")
        .to_string();
    let command = value
        .pointer("/approval/command")
        .or_else(|| value.pointer("/command"))
        .or_else(|| value.pointer("/tool/input/command"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    Some(ApprovalRequest {
        request_id,
        cwd: None,
        kind: if command.is_some() {
            ApprovalKind::ExecCommand
        } else {
            ApprovalKind::Permissions
        },
        command,
        reason: Some("ACP 请求执行审批".to_string()),
        auto_approval_reason: None,
        auto_approval_reason_kind: None,
        allow_accept_for_session: true,
        allow_cancel: true,
        resolvable: true,
    })
}

fn extract_acp_message_chunk(params: &Value) -> Option<String> {
    if let Some("agent_message_chunk") = params.get("sessionUpdate").and_then(Value::as_str) {
        return params
            .pointer("/content/text")
            .or_else(|| params.pointer("/delta/text"))
            .or_else(|| params.pointer("/text"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
    }
    let notification_type = params
        .get("type")
        .or_else(|| params.get("notification"))
        .and_then(Value::as_str)?;
    if notification_type != "AgentMessageChunk" {
        return None;
    }
    params
        .pointer("/chunk/text")
        .or_else(|| params.pointer("/text"))
        .or_else(|| params.pointer("/delta"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

fn acp_turn_end(params: &Value) -> bool {
    if matches!(
        params.get("sessionUpdate").and_then(Value::as_str),
        Some("completed")
            | Some("turn_completed")
            | Some("end_turn")
            | Some("finished")
            | Some("error")
    ) {
        return true;
    }
    matches!(
        params
            .get("type")
            .or_else(|| params.get("notification"))
            .and_then(Value::as_str),
        Some("TurnEnd")
    )
}

fn render_acp_notification_status(params: &Value) -> Option<String> {
    if let Some(update_kind) = params.get("sessionUpdate").and_then(Value::as_str) {
        return match update_kind {
            "tool_call" | "tool_call_chunk" => {
                let tool = params
                    .pointer("/title")
                    .or_else(|| params.pointer("/kind"))
                    .or_else(|| params.pointer("/tool/name"))
                    .and_then(Value::as_str)
                    .unwrap_or("tool");
                Some(format!("[acp:{}] started", truncate_tool_text(tool, 80)))
            }
            "completed" | "turn_completed" | "end_turn" | "finished" => {
                Some("[acp] turn completed".to_string())
            }
            "error" => {
                let status = params
                    .pointer("/message")
                    .and_then(extract_text_from_json)
                    .unwrap_or_else(|| "failed".to_string());
                Some(format!("[acp] turn {}", truncate_tool_text(&status, 80)))
            }
            _ => None,
        };
    }
    match params
        .get("type")
        .or_else(|| params.get("notification"))
        .and_then(Value::as_str)?
    {
        "ToolCall" => {
            let tool = params
                .pointer("/toolCall/toolName")
                .or_else(|| params.pointer("/tool/name"))
                .or_else(|| params.pointer("/name"))
                .and_then(Value::as_str)
                .unwrap_or("tool");
            Some(format!("[acp:{tool}] started"))
        }
        "ToolCallUpdate" => {
            let tool = params
                .pointer("/toolCall/toolName")
                .or_else(|| params.pointer("/tool/name"))
                .or_else(|| params.pointer("/name"))
                .and_then(Value::as_str)
                .unwrap_or("tool");
            let status = params
                .pointer("/status")
                .or_else(|| params.pointer("/message"))
                .and_then(extract_text_from_json)
                .unwrap_or_else(|| "updated".to_string());
            Some(format!("[acp:{tool}] {}", truncate_tool_text(&status, 120)))
        }
        "TurnEnd" => {
            let status = params
                .pointer("/result")
                .or_else(|| params.pointer("/status"))
                .and_then(extract_text_from_json)
                .unwrap_or_else(|| "completed".to_string());
            Some(format!("[acp] turn {}", truncate_tool_text(&status, 80)))
        }
        _ => None,
    }
}

fn acp_activity_correlation_key(params: &Value) -> Option<String> {
    params
        .get("id")
        .or_else(|| params.get("toolCallId"))
        .or_else(|| params.get("tool_call_id"))
        .or_else(|| params.pointer("/toolCall/id"))
        .or_else(|| params.pointer("/toolCall/toolCallId"))
        .or_else(|| params.pointer("/toolCall/tool_call_id"))
        .or_else(|| params.pointer("/tool/id"))
        .and_then(Value::as_str)
        .map(|id| format!("acp:update:{id}"))
}

fn acp_permission_request_to_approval(request_id: &str, params: &Value) -> ApprovalRequest {
    let tool_name = params
        .pointer("/toolCall/title")
        .or_else(|| params.pointer("/toolCall/name"))
        .or_else(|| params.pointer("/tool/title"))
        .or_else(|| params.pointer("/tool/name"))
        .or_else(|| params.pointer("/toolCall/toolName"))
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .to_string();
    let command = params
        .pointer("/toolCall/arguments/command")
        .or_else(|| params.pointer("/toolCall/input/command"))
        .or_else(|| params.pointer("/tool/input/command"))
        .or_else(|| params.pointer("/arguments/command"))
        .and_then(Value::as_str)
        .map(ToString::to_string);

    ApprovalRequest {
        request_id: request_id.to_string(),
        cwd: None,
        kind: if command.is_some() {
            ApprovalKind::ExecCommand
        } else {
            ApprovalKind::Permissions
        },
        command,
        reason: Some(format!("Kiro 请求执行 {tool_name}")),
        auto_approval_reason: None,
        auto_approval_reason_kind: None,
        allow_accept_for_session: true,
        allow_cancel: true,
        resolvable: true,
    }
}

fn acp_permission_result_json(choice: &ApprovalChoice) -> Value {
    match choice {
        ApprovalChoice::Accept => serde_json::json!({
            "outcome": {
                "outcome": "selected",
                "optionId": "allow_once",
            },
        }),
        ApprovalChoice::AlwaysAllow | ApprovalChoice::AcceptForSession => serde_json::json!({
            "outcome": {
                "outcome": "selected",
                "optionId": "allow_always",
            },
        }),
        ApprovalChoice::Decline => serde_json::json!({
            "outcome": {
                "outcome": "selected",
                "optionId": "reject_once",
            },
        }),
        ApprovalChoice::Cancel => serde_json::json!({
            "outcome": {
                "outcome": "cancelled",
            },
        }),
    }
}

fn add_acp_model_id_fields(params: &mut Value, model: Option<&str>) {
    let Some(model) = model.map(str::trim).filter(|value| !value.is_empty()) else {
        return;
    };
    let Some(object) = params.as_object_mut() else {
        return;
    };
    object.insert("model".to_string(), Value::String(model.to_string()));
    object.insert("modelId".to_string(), Value::String(model.to_string()));
}

fn acp_json_rpc_handshake_timeout() -> Duration {
    #[cfg(test)]
    {
        let override_ms = ACP_JSON_RPC_HANDSHAKE_TIMEOUT_TEST_MS.load(Ordering::SeqCst);
        if override_ms > 0 {
            return Duration::from_millis(override_ms);
        }
    }
    ACP_JSON_RPC_HANDSHAKE_TIMEOUT
}

fn parse_sse_json_event(line: &str) -> Option<Value> {
    line.strip_prefix("data:")
        .map(str::trim)
        .filter(|data| !data.is_empty() && *data != "[DONE]")
        .and_then(|data| serde_json::from_str::<Value>(data).ok())
}

struct LoadedOpenCodeArchive {
    projects: HashMap<String, ProjectSummary>,
    sessions: HashMap<String, SessionSummary>,
}

fn opencode_db_path() -> PathBuf {
    if let Some(path) = env_path("OMNI_CODE_OPENCODE_DB") {
        return path;
    }

    let candidates = opencode_db_path_candidates();
    candidates
        .iter()
        .find(|path| path.is_file())
        .cloned()
        .or_else(|| candidates.into_iter().next())
        .unwrap_or_else(|| PathBuf::from("opencode.db"))
}

fn opencode_db_path_candidates() -> Vec<PathBuf> {
    let platform = if cfg!(target_os = "macos") {
        OpenCodeDbPlatform::Macos
    } else if cfg!(target_os = "windows") {
        OpenCodeDbPlatform::Windows
    } else {
        OpenCodeDbPlatform::Unix
    };
    opencode_db_path_candidates_from_values(
        [
            env_path("OMNI_CODE_OPENCODE_DATA_DIR"),
            env_path("OPENCODE_DATA_DIR"),
        ]
        .into_iter()
        .flatten()
        .collect(),
        env_path("XDG_DATA_HOME"),
        env_path("HOME"),
        env_path("LOCALAPPDATA"),
        env_path("APPDATA"),
        platform,
    )
}

#[derive(Clone, Copy)]
enum OpenCodeDbPlatform {
    Unix,
    Macos,
    Windows,
}

fn opencode_db_path_candidates_from_values(
    explicit_data_dirs: Vec<PathBuf>,
    xdg_data_home: Option<PathBuf>,
    home: Option<PathBuf>,
    local_app_data: Option<PathBuf>,
    app_data: Option<PathBuf>,
    platform: OpenCodeDbPlatform,
) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    dirs.extend(
        explicit_data_dirs
            .into_iter()
            .filter(|path| !path.as_os_str().is_empty()),
    );
    if let Some(xdg_data_home) = xdg_data_home.filter(|path| !path.as_os_str().is_empty()) {
        dirs.push(xdg_data_home.join("opencode"));
    }
    match platform {
        OpenCodeDbPlatform::Macos => {
            if let Some(home) = home.as_ref().filter(|path| !path.as_os_str().is_empty()) {
                dirs.push(home.join("Library/Application Support/opencode"));
            }
        }
        OpenCodeDbPlatform::Windows => {
            if let Some(local_app_data) = local_app_data.filter(|path| !path.as_os_str().is_empty())
            {
                dirs.push(local_app_data.join("opencode"));
            }
            if let Some(app_data) = app_data.filter(|path| !path.as_os_str().is_empty()) {
                dirs.push(app_data.join("opencode"));
            }
        }
        OpenCodeDbPlatform::Unix => {}
    }
    if let Some(home) = home.filter(|path| !path.as_os_str().is_empty()) {
        dirs.push(home.join(".local/share/opencode"));
        dirs.push(home.join(".opencode"));
    }

    let mut db_paths = Vec::new();
    for path in dirs {
        let db_path = path.join("opencode.db");
        if !db_paths.contains(&db_path) {
            db_paths.push(db_path);
        }
    }
    db_paths
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
}

fn file_fingerprint_for_opencode_db(path: &Path) -> Option<u64> {
    if !path.is_file() {
        return None;
    }

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hash_file_metadata_for_opencode(path, &mut hasher)?;
    hash_file_metadata_for_opencode(
        &PathBuf::from(format!("{}-wal", path.display())),
        &mut hasher,
    );
    // Reader locks in the shared-memory index do not change persisted history.
    Some(hasher.finish())
}

fn hash_file_metadata_for_opencode(
    path: &Path,
    hasher: &mut std::collections::hash_map::DefaultHasher,
) -> Option<()> {
    let metadata = std::fs::metadata(path).ok()?;
    path.hash(hasher);
    metadata.len().hash(hasher);
    metadata
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos()
        .hash(hasher);
    Some(())
}

fn load_opencode_archive_from_db(path: &Path) -> Result<LoadedOpenCodeArchive> {
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.execute_batch("PRAGMA query_only = ON;")?;

    let mut sessions = HashMap::new();
    let mut projects = HashMap::<String, ProjectSummary>::new();
    let has_v2: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'session_v2')",
        [],
        |row| row.get(0),
    )?;
    let table = if has_v2 { "session_v2" } else { "session" };
    let mut stmt = conn.prepare(&format!(
        "SELECT id, directory, COALESCE(title, ''), time_updated FROM {table} WHERE time_archived IS NULL ORDER BY time_updated DESC, id"
    ))?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
        ))
    })?;

    for row in rows {
        let (id, directory, title, time_updated) = row?;
        let title = if title.trim().is_empty() {
            "opencode session".to_string()
        } else {
            title
        };
        let updated_at = opencode_time_from_millis(time_updated);
        let project_id = crate::session_store::project_id_for_path(&directory);
        let session = SessionSummary {
            id: id.clone(),
            project_id: project_id.clone(),
            title: title.clone(),
            agent: AgentKind::OpenCode,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: crate::models::SessionStatus::Idle,
            updated_at,
            unread_count: 0,
            last_message_preview: Some(title.clone()),
            pending_approval: None,
            runtime_session_ref: Some(id.clone()),
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };

        projects
            .entry(project_id.clone())
            .and_modify(|project| {
                project.session_count += 1;
                if updated_at > project.updated_at {
                    project.updated_at = updated_at;
                    project.last_session_preview = Some(title.clone());
                }
            })
            .or_insert_with(|| ProjectSummary {
                icon_data_uri: None,
                id: project_id,
                name: project_name_from_path(&directory),
                root_path: directory,
                updated_at,
                session_count: 1,
                last_session_preview: Some(title.clone()),
                git_branch: None,
                git_status: None,
            });
        sessions.insert(id, session);
    }

    Ok(LoadedOpenCodeArchive { projects, sessions })
}

fn load_opencode_messages_from_db(path: &Path, session_id: &str) -> Result<Vec<ChatMessage>> {
    let history = read_opencode_history(path, session_id, false)?;
    Ok(opencode_messages_from_value(session_id, &history))
}

fn read_opencode_history(path: &Path, session_id: &str, strict: bool) -> Result<Value> {
    let mut connection =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if strict {
        connection.busy_timeout(Duration::from_millis(100))?;
    }
    let transaction = connection.transaction()?;
    let mut parts_by_message = HashMap::<String, Vec<Value>>::new();
    let mut parts = transaction.prepare(
        "SELECT message_id, id, data FROM part WHERE session_id = ?1 ORDER BY time_created, id",
    )?;
    let mut rows = parts.query([session_id])?;
    while let Some(row) = rows.next()? {
        let raw: String = row.get(2)?;
        if let Some(mut part) = read_opencode_record(&raw, strict)? {
            let message_id: String = row.get(0)?;
            part["id"] = Value::String(row.get(1)?);
            part["messageID"] = Value::String(message_id.clone());
            part["sessionID"] = Value::String(session_id.to_owned());
            parts_by_message.entry(message_id).or_default().push(part);
        }
    }

    let mut history = Vec::new();
    let mut messages = transaction.prepare(
        "SELECT id, time_created, data FROM message WHERE session_id = ?1 ORDER BY time_created, id",
    )?;
    let mut rows = messages.query([session_id])?;
    while let Some(row) = rows.next()? {
        let raw: String = row.get(2)?;
        let Some(mut info) = read_opencode_record(&raw, strict)? else {
            continue;
        };
        let id: String = row.get(0)?;
        info["id"] = Value::String(id.clone());
        if !strict && !info.pointer("/time/created").is_some_and(Value::is_i64) {
            info["time"] = serde_json::json!({"created": row.get::<_, i64>(1)?});
        }
        history.push(serde_json::json!({
            "info": info,
            "parts": parts_by_message.remove(&id).unwrap_or_default(),
        }));
    }
    Ok(Value::Array(history))
}

fn read_opencode_record(raw: &str, strict: bool) -> Result<Option<Value>> {
    match serde_json::from_str::<Value>(raw) {
        Ok(value) if value.is_object() => Ok(Some(value)),
        Err(error) if strict => Err(error.into()),
        Ok(_) if strict => bail!("OpenCode history record is not a JSON object"),
        _ => Ok(None),
    }
}

pub(crate) fn opencode_handoff_outcome(
    path: &Path,
    runtime_session_id: &str,
    input_id: &str,
) -> Result<OpenCodeTurnReply> {
    let history = read_opencode_history(path, runtime_session_id, true)?;
    let has_input = history.as_array().into_iter().flatten().any(|entry| {
        entry.pointer("/info/id").and_then(Value::as_str) == Some(input_id)
            && entry.pointer("/info/role").and_then(Value::as_str) == Some("user")
    });
    if !has_input {
        return Ok(OpenCodeTurnReply::Pending);
    }
    Ok(opencode_turn_reply(&history, input_id))
}

fn opencode_session_summary(value: &Value) -> Option<SessionSummary> {
    let id = value.get("id").and_then(Value::as_str)?.to_string();
    let directory = value.get("directory").and_then(Value::as_str)?;
    let title = value
        .get("title")
        .and_then(Value::as_str)
        .filter(|title| !title.trim().is_empty())
        .unwrap_or("opencode session")
        .to_string();
    Some(SessionSummary {
        id: id.clone(),
        project_id: crate::session_store::project_id_for_path(directory),
        title: title.clone(),
        agent: AgentKind::OpenCode,
        brief_reply_mode: false,
        approval_mode: Default::default(),
        status: crate::models::SessionStatus::Idle,
        updated_at: opencode_time(value.pointer("/time/updated")),
        unread_count: 0,
        last_message_preview: Some(title),
        pending_approval: None,
        runtime_session_ref: Some(id),
        provider_id: None,
        reasoning_effort: None,
        model: None,
        profile_id: None,
        profile_name: None,
    })
}

fn opencode_messages_from_value(session_id: &str, value: &Value) -> Vec<ChatMessage> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let info = entry.get("info")?;
            let role = match info.get("role").and_then(Value::as_str)? {
                "user" => crate::models::MessageRole::User,
                "assistant" => crate::models::MessageRole::Assistant,
                _ => return None,
            };
            let content = opencode_parts_text(entry.get("parts").unwrap_or(&Value::Null));
            if content.trim().is_empty() {
                return None;
            }
            Some(ChatMessage {
                assistant_phase: None,
                id: info
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                session_id: session_id.to_string(),
                role,
                content,
                created_at: opencode_time(info.pointer("/time/created")),
            })
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OpenCodeTurnReply {
    Pending,
    Completed { text: String, tools: Vec<Value> },
    Failed { reason: String, tools: Vec<Value> },
}

fn opencode_prompt_message_id(timestamp_ms: i64) -> String {
    // OpenCode sorts messages by its time-prefixed IDs. Reserve counter zero
    // so a reply generated in the same millisecond sorts after this input.
    let time_prefix = ((timestamp_ms as u64) << 12) & 0xffff_ffff_ffff;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    format!("msg_{time_prefix:012x}{}", &suffix[..14])
}

fn opencode_is_reply_to(info: &Value, parent_id: &str) -> bool {
    info.get("role").and_then(Value::as_str) == Some("assistant")
        && info.get("parentID").and_then(Value::as_str) == Some(parent_id)
}

fn opencode_event_matches_reply(properties: &Value, reply_ids: &HashSet<String>) -> bool {
    properties
        .get("messageID")
        .or_else(|| properties.pointer("/part/messageID"))
        .and_then(Value::as_str)
        .is_some_and(|id| reply_ids.contains(id))
}

fn opencode_turn_reply(value: &Value, parent_id: &str) -> OpenCodeTurnReply {
    let mut replies: Vec<_> = value
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| {
            message
                .get("info")
                .is_some_and(|info| opencode_is_reply_to(info, parent_id))
        })
        .collect();
    replies.sort_by_key(|reply| {
        (
            reply.pointer("/info/time/created").and_then(Value::as_i64),
            reply.pointer("/info/id").and_then(Value::as_str),
        )
    });
    let Some(message) = replies.last() else {
        return OpenCodeTurnReply::Pending;
    };
    let info = &message["info"];
    let tools: Vec<_> = replies
        .iter()
        .flat_map(|reply| {
            reply
                .get("parts")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("tool"))
        .cloned()
        .collect();
    if let Some(error) = info.get("error").filter(|error| !error.is_null()) {
        let reason = error
            .pointer("/data/message")
            .or_else(|| error.get("message"))
            .or_else(|| error.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("OpenCode reported an execution error");
        return OpenCodeTurnReply::Failed {
            reason: reason.to_owned(),
            tools,
        };
    }
    let Some(finish) = info.get("finish").and_then(Value::as_str) else {
        return OpenCodeTurnReply::Pending;
    };
    if matches!(finish, "tool-calls" | "unknown")
        || !info
            .pointer("/time/completed")
            .is_some_and(Value::is_number)
    {
        return OpenCodeTurnReply::Pending;
    }
    if finish == "error" {
        return OpenCodeTurnReply::Failed {
            reason: "OpenCode reported an execution error".into(),
            tools,
        };
    }
    if tools.iter().any(|part| {
        !matches!(
            part.pointer("/state/status").and_then(Value::as_str),
            Some("completed" | "error" | "failed")
        )
    }) {
        return OpenCodeTurnReply::Pending;
    }
    let text = message
        .get("parts")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|part| part.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    OpenCodeTurnReply::Completed { text, tools }
}

fn opencode_parts_text(parts: &Value) -> String {
    let mut blocks = Vec::new();
    let mut text_buffer = String::new();

    for part in parts.as_array().into_iter().flatten() {
        if part.get("type").and_then(Value::as_str) == Some("text") {
            if let Some(text) = part.get("text").and_then(Value::as_str) {
                text_buffer.push_str(text);
            }
            continue;
        }

        let text = text_buffer.trim().to_string();
        if !text.is_empty() {
            blocks.push(text);
        }
        text_buffer.clear();

        if let Some(status) = render_opencode_part_status(part) {
            blocks.push(status);
        }
    }

    let text = text_buffer.trim().to_string();
    if !text.is_empty() {
        blocks.push(text);
    }

    blocks.join("\n").trim().to_string()
}

fn opencode_time(value: Option<&Value>) -> chrono::DateTime<chrono::Utc> {
    opencode_time_from_millis(value.and_then(Value::as_i64).unwrap_or(0))
}

fn opencode_time_from_millis(millis: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(millis).unwrap_or_else(chrono::Utc::now)
}

fn project_name_from_path(path: &str) -> String {
    Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(path)
        .to_string()
}

fn select_claude_runtime_ref(
    session_id: &str,
    existing_runtime_ref: Option<&str>,
    can_resume_existing_session: bool,
) -> String {
    if can_resume_existing_session {
        existing_runtime_ref
            .map(ToString::to_string)
            .unwrap_or_else(|| session_id.to_string())
    } else if existing_runtime_ref.is_some() {
        existing_runtime_ref
            .map(ToString::to_string)
            .unwrap_or_else(|| session_id.to_string())
    } else {
        session_id.to_string()
    }
}

fn opencode_permission_to_approval(value: &Value) -> ApprovalRequest {
    let request_id = value
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let permission = value
        .get("permission")
        .and_then(Value::as_str)
        .unwrap_or("permission");
    let patterns = value
        .get("patterns")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|text| !text.is_empty());
    let metadata_command = value
        .pointer("/metadata/command")
        .or_else(|| value.pointer("/metadata/description"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let command = metadata_command.or(patterns);
    ApprovalRequest {
        request_id,
        cwd: None,
        kind: if command.is_some() {
            ApprovalKind::ExecCommand
        } else {
            ApprovalKind::Permissions
        },
        command,
        reason: Some(format!("OpenCode 请求 {permission} 权限")),
        auto_approval_reason: None,
        auto_approval_reason_kind: None,
        allow_accept_for_session: true,
        allow_cancel: true,
        resolvable: true,
    }
}

fn render_opencode_part_status(part: &Value) -> Option<String> {
    match part.get("type").and_then(Value::as_str)? {
        "tool" => {
            let tool = part.get("tool").and_then(Value::as_str).unwrap_or("tool");
            let status = part
                .pointer("/state/status")
                .and_then(Value::as_str)
                .unwrap_or("running");
            let command = part
                .pointer("/state/input/command")
                .or_else(|| part.pointer("/state/title"))
                .and_then(Value::as_str)
                .map(|text| truncate_tool_text(text, 120));
            Some(match command.filter(|text| !text.is_empty()) {
                Some(command) => format!("[opencode:{tool}:{status}] {command}"),
                None => format!("[opencode:{tool}:{status}]"),
            })
        }
        "step-start" => Some("[opencode] step started".to_string()),
        "step-finish" => Some("[opencode] step finished".to_string()),
        "patch" => render_opencode_patch_status(part),
        _ => None,
    }
}

fn render_opencode_event_status(event_type: &str, properties: &Value) -> Option<String> {
    match event_type {
        "message.part.updated" => {
            render_opencode_part_status(properties.get("part").unwrap_or(&Value::Null))
        }
        "message.updated" => render_opencode_message_status(properties),
        "message.removed" => Some("[opencode] message removed".to_string()),
        "message.part.delta" => None,
        "permission.asked" => render_opencode_permission_status(properties, "asked"),
        "permission.replied" => render_opencode_permission_status(properties, "replied"),
        "session.status" => {
            let status = properties
                .pointer("/status/type")
                .or_else(|| properties.get("status"))
                .and_then(extract_text_from_json)
                .map(|text| truncate_tool_text(&text, 80))
                .filter(|text| !text.is_empty())?;
            (status != "idle").then(|| format!("[opencode] {status}"))
        }
        "session.updated" => Some("[opencode] session updated".to_string()),
        "session.deleted" => Some("[opencode] session deleted".to_string()),
        "session.error" => Some(format!(
            "[opencode:error] {}",
            render_opencode_error(properties)
        )),
        "session.idle" => None,
        "storage.write" => properties
            .get("key")
            .and_then(Value::as_str)
            .map(|key| format!("[opencode:storage] write {}", truncate_tool_text(key, 80)))
            .or_else(|| Some("[opencode:storage] write".to_string())),
        "file.edited" | "file.watcher.updated" => {
            render_opencode_file_event_status(event_type, properties)
        }
        other if other.is_empty() => None,
        other => Some(format!(
            "[debug:opencode:event] unhandled type={other}{}",
            summarize_event_fields(properties)
        )),
    }
}

pub(crate) fn opencode_tool_activities(parts: Vec<Value>) -> Vec<ProviderActivity> {
    parts
        .into_iter()
        .filter_map(|part| {
            opencode_event_activity("message.part.updated", &serde_json::json!({"part": part}))
        })
        .collect()
}

fn opencode_event_activity(event_type: &str, properties: &Value) -> Option<ProviderActivity> {
    let part = properties.get("part").unwrap_or(properties);
    let mut activity =
        provider_activity_from_status(render_opencode_event_status(event_type, properties)?);
    let mut payload =
        serde_json::json!({"source":"opencode", "event_type":event_type, "properties":properties});
    if part.get("type").and_then(Value::as_str) == Some("tool") {
        if let Some(name) = part.get("tool") {
            payload["tool_name"] = name.clone();
        }
        if let Some(args) = part.pointer("/state/input") {
            payload["args"] = args.clone();
        }
        match part.pointer("/state/status").and_then(Value::as_str) {
            Some("completed") => {
                activity.kind = ActivityKind::ToolResult;
                activity.state = EntityState::Completed;
                payload["result"] = part
                    .pointer("/state/output")
                    .cloned()
                    .unwrap_or(Value::Null);
            }
            Some("error" | "failed") => {
                activity.kind = ActivityKind::ToolResult;
                activity.state = EntityState::Failed;
                payload["result"] = part.pointer("/state/error").cloned().unwrap_or(Value::Null);
                payload["is_error"] = Value::Bool(true);
            }
            _ => {}
        }
    }
    activity.correlation_key = part
        .get("id")
        .and_then(Value::as_str)
        .map(|id| format!("opencode:part:{id}"));
    activity.payload = payload;
    Some(activity)
}

fn opencode_delta_activity(properties: &Value) -> Option<ProviderActivity> {
    let delta = properties.get("delta").and_then(Value::as_str)?;
    if delta.is_empty() {
        return None;
    }
    let part_id = properties
        .get("partID")
        .or_else(|| properties.get("partId"))
        .or_else(|| properties.pointer("/part/id"))
        .and_then(Value::as_str)?;
    let mut activity = provider_activity_from_status(format!(
        "[opencode:tool:running] {}",
        truncate_tool_text(delta, 120)
    ));
    activity.correlation_key = Some(format!("opencode:part:{part_id}"));
    activity.payload = serde_json::json!({
        "source": "opencode",
        "event_type": "message.part.delta",
        "properties": properties,
    });
    Some(activity)
}

fn render_opencode_message_status(properties: &Value) -> Option<String> {
    let role = properties
        .pointer("/info/role")
        .or_else(|| properties.pointer("/message/info/role"))
        .or_else(|| properties.get("role"))
        .and_then(Value::as_str)
        .unwrap_or("message");
    let status = properties
        .pointer("/info/status")
        .or_else(|| properties.pointer("/message/info/status"))
        .or_else(|| properties.get("status"))
        .and_then(extract_text_from_json)
        .map(|text| truncate_tool_text(&text, 80));
    Some(match status {
        Some(status) if !status.is_empty() => format!("[opencode:{role}] {status}"),
        _ => format!("[opencode:{role}] updated"),
    })
}

fn render_opencode_permission_status(properties: &Value, phase: &str) -> Option<String> {
    let permission = properties
        .get("permission")
        .and_then(Value::as_str)
        .unwrap_or("permission");
    let command = properties
        .pointer("/metadata/command")
        .or_else(|| properties.pointer("/metadata/description"))
        .or_else(|| properties.get("patterns"))
        .and_then(extract_text_from_json)
        .map(|text| truncate_tool_text(&text, 120));
    Some(match command.filter(|text| !text.is_empty()) {
        Some(command) => format!("[opencode:permission:{phase}] {permission}: {command}"),
        None => format!("[opencode:permission:{phase}] {permission}"),
    })
}

fn render_opencode_file_event_status(event_type: &str, properties: &Value) -> Option<String> {
    let path = properties
        .get("path")
        .or_else(|| properties.get("file"))
        .and_then(Value::as_str)
        .map(|text| truncate_tool_text(text, 120));
    let label = match event_type {
        "file.edited" => "[opencode:file] edited",
        "file.watcher.updated" => "[opencode:file] watcher updated",
        _ => "[opencode:file] updated",
    };
    Some(match path {
        Some(path) if !path.is_empty() => format!("{label}: {path}"),
        _ => label.to_string(),
    })
}

fn render_opencode_patch_status(part: &Value) -> Option<String> {
    let files = part.get("files").and_then(Value::as_array)?;
    let paths = files
        .iter()
        .filter_map(Value::as_str)
        .take(3)
        .collect::<Vec<_>>();
    if paths.is_empty() {
        None
    } else {
        Some(format!("[opencode:patch] {}", paths.join(", ")))
    }
}

fn opencode_patch_diff(
    properties: &Value,
    session_id: &str,
    conversation_turn_id: &str,
) -> Option<SessionDiffEvent> {
    let part = properties.get("part")?;
    if part.get("type").and_then(Value::as_str) != Some("patch") {
        return None;
    }
    let files = part
        .get("files")
        .and_then(Value::as_array)?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect::<Vec<_>>();
    if files.is_empty() {
        return None;
    }
    Some(SessionDiffEvent {
        session_id: session_id.to_string(),
        conversation_turn_id: Some(conversation_turn_id.to_string()),
        summary: Some(format!("Changed {} file(s)", files.len())),
        files,
        added: None,
        removed: None,
        patch: None,
    })
}

async fn wait_for_opencode_session_idle(
    mut stream: mpsc::UnboundedReceiver<Result<String>>,
    session_id: &str,
) -> Result<()> {
    while let Some(line) = stream.recv().await {
        let line = line?;
        let Some(event) = parse_sse_json_event(&line) else {
            continue;
        };
        let event_type = event
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let properties = event.get("properties").unwrap_or(&Value::Null);
        let event_session_id = properties
            .get("sessionID")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !event_session_id.is_empty() && event_session_id != session_id {
            continue;
        }
        match event_type {
            "session.idle" => return Ok(()),
            "session.error" => bail!("{}", render_opencode_error(properties)),
            _ => {}
        }
    }
    bail!("opencode event stream closed before session became idle")
}

fn url_path_escape(value: &str) -> String {
    value
        .bytes()
        .flat_map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                vec![byte as char]
            }
            other => format!("%{other:02X}").chars().collect::<Vec<_>>(),
        })
        .collect()
}

fn extract_text_from_json(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => {
            let text = text.trim();
            if text.is_empty() {
                None
            } else {
                Some(text.to_string())
            }
        }
        Value::Array(items) => {
            let text = items
                .iter()
                .filter_map(|item| match item.get("type").and_then(Value::as_str) {
                    Some("text") => item
                        .get("text")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    _ => extract_text_from_json(item),
                })
                .collect::<Vec<_>>()
                .join("");
            let text = text.trim();
            if text.is_empty() {
                None
            } else {
                Some(text.to_string())
            }
        }
        Value::Object(map) => map
            .get("content")
            .and_then(extract_text_from_json)
            .or_else(|| map.get("message").and_then(extract_text_from_json))
            .or_else(|| map.get("text").and_then(extract_text_from_json))
            .or_else(|| map.get("result").and_then(extract_text_from_json))
            .or_else(|| map.get("output_text").and_then(extract_text_from_json)),
        _ => None,
    }
}

fn extract_command_like_text(value: &Value) -> Option<String> {
    value
        .get("command")
        .or_else(|| value.get("cmd"))
        .or_else(|| value.get("query"))
        .or_else(|| value.get("url"))
        .or_else(|| value.get("file_path"))
        .or_else(|| value.get("path"))
        .or_else(|| value.get("description"))
        .or_else(|| value.get("pattern"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(ToString::to_string)
}

fn extract_stream_delta_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.to_string()),
        Value::Array(items) => {
            let text = items
                .iter()
                .filter_map(extract_stream_delta_text)
                .collect::<Vec<_>>()
                .join("");
            Some(text)
        }
        Value::Object(map) => map
            .get("text")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| map.get("delta").and_then(extract_stream_delta_text))
            .or_else(|| map.get("content").and_then(extract_stream_delta_text)),
        _ => None,
    }
}

pub(crate) fn strip_ansi(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            if matches!(chars.peek(), Some('[') | Some(']')) {
                chars.next();
                while let Some(next) = chars.next() {
                    if ('@'..='~').contains(&next) {
                        break;
                    }
                }
                continue;
            }
        }
        result.push(ch);
    }
    result
}

async fn next_claude_permission_request(
    state_dir: &std::path::Path,
    run_id: &str,
    seen: &mut std::collections::HashSet<String>,
) -> Result<Option<ClaudePermissionRequest>> {
    let mut entries = match tokio::fs::read_dir(state_dir.join("requests")).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };

    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let Some(stem) = path.file_stem().and_then(|value| value.to_str()) else {
            continue;
        };
        if seen.contains(stem) {
            continue;
        }
        let body = tokio::fs::read(&path).await?;
        if body.is_empty() {
            continue;
        }
        let request: ClaudePermissionRequest = serde_json::from_slice(&body)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        if request.run_id != run_id {
            continue;
        }
        seen.insert(request.request_id.clone());
        return Ok(Some(request));
    }
    Ok(None)
}

async fn next_claude_status_event(
    state_dir: &std::path::Path,
    run_id: &str,
    seen: &mut std::collections::HashSet<String>,
) -> Result<Option<ClaudeHookStatusEvent>> {
    let mut entries = match tokio::fs::read_dir(state_dir.join("events")).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };

    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let Some(stem) = path.file_stem().and_then(|value| value.to_str()) else {
            continue;
        };
        if seen.contains(stem) {
            continue;
        }
        let body = tokio::fs::read(&path).await?;
        if body.is_empty() {
            let _ = tokio::fs::remove_file(&path).await;
            continue;
        }
        let event: ClaudeHookStatusEvent = serde_json::from_slice(&body)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        if event.run_id != run_id {
            continue;
        }
        seen.insert(event.event_id.clone());
        let _ = tokio::fs::remove_file(&path).await;
        return Ok(Some(event));
    }
    Ok(None)
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

pub(crate) async fn auto_approve_codex_request_for_state(
    state: &AppState,
    session_id: &str,
    request: &mut ApprovalRequest,
    project_root: &std::path::Path,
) -> Result<Option<ApprovalChoice>> {
    if !request.resolvable {
        return Ok(None);
    }
    // Read the live session for every request: another open session's choice
    // and the last-used default never change an existing session's policy.
    match state.session_approval_mode(session_id).await {
        crate::models::ApprovalMode::Manual => return Ok(None),
        crate::models::ApprovalMode::Auto if request.resolvable => {
            return Ok(Some(ApprovalChoice::Accept));
        }
        crate::models::ApprovalMode::Auto => return Ok(None),
        crate::models::ApprovalMode::Smart => {}
    }
    let context = state.acceptance.approval_context(session_id).await;
    if context
        .as_ref()
        .is_some_and(|context| crate::acceptance_approval::permits(request, project_root, context))
    {
        request.auto_approval_reason =
            Some("已确认验收范围内的常规构建或只读诊断，本地核实通过".into());
        request.auto_approval_reason_kind = Some("acceptance_scope".into());
        state
            .emit_system_message(
                session_id,
                "[approval:auto] 已确认验收范围内的常规构建或只读诊断，本地核实通过",
            )
            .await;
        return Ok(Some(ApprovalChoice::Accept));
    }
    if context.is_none()
        && matches!(
            request.kind,
            ApprovalKind::CommandExecution | ApprovalKind::ExecCommand
        )
        && request.command.as_deref().is_some_and(|command| {
            approval_policy::should_auto_approve(command, project_root).is_some()
        })
    {
        return Ok(Some(ApprovalChoice::Accept));
    }
    // Approval settings belong to the active Bridge instance. Reading only the
    // process-global settings file lets isolated ACP/Codex sessions inherit a
    // stale enabled flag and unexpectedly make a network AI-review request.
    if !state.settings_store().get().await.ai_approval.enabled {
        return Ok(None);
    }
    if matches!(
        request.kind,
        ApprovalKind::CommandExecution | ApprovalKind::ExecCommand
    ) && request.command.as_deref().is_some_and(|command| {
        state
            .acceptance
            .environments
            .permits_image_inspection(session_id, command)
    }) {
        return Ok(Some(ApprovalChoice::Accept));
    }
    let decision = auto_approve_codex_request(request, project_root, context).await?;
    // A remote review can finish after the user changes the current mode.
    Ok(
        match state
            .find_session(session_id)
            .await
            .map(|s| s.approval_mode)
            .unwrap_or_default()
        {
            crate::models::ApprovalMode::Manual => None,
            crate::models::ApprovalMode::Auto if request.resolvable => Some(ApprovalChoice::Accept),
            crate::models::ApprovalMode::Auto => None,
            crate::models::ApprovalMode::Smart => decision,
        },
    )
}

async fn auto_approve_codex_request(
    request: &mut ApprovalRequest,
    project_root: &std::path::Path,
    context: Option<ai_approval::ApprovalContext>,
) -> Result<Option<ApprovalChoice>> {
    match request.kind {
        ApprovalKind::CommandExecution
        | ApprovalKind::ExecCommand
        | ApprovalKind::FileChange
        | ApprovalKind::ApplyPatch
        | ApprovalKind::Permissions => {
            if !matches!(
                request.kind,
                ApprovalKind::CommandExecution | ApprovalKind::ExecCommand
            ) && context.is_none()
            {
                return Ok(None);
            }
            let Some(command) = request.command.as_deref() else {
                return Ok(None);
            };
            if context.is_none()
                && let Some(decision) = approval_policy::should_auto_approve(command, project_root)
            {
                return Ok(match decision {
                    AutoApprovalDecision::Accept => Some(ApprovalChoice::Accept),
                });
            }
            let preferred_language = APPROVAL_LANGUAGE.try_with(Clone::clone).ok();
            let trusted_acceptance = context.is_some();
            let review = if trusted_acceptance {
                ai_approval::review_request_with_context(
                    request,
                    project_root,
                    preferred_language.as_deref(),
                    context,
                )
                .await
            } else {
                ai_approval::review_request(request, project_root, preferred_language.as_deref())
                    .await
            };
            let decision = match review {
                Ok(decision) => decision,
                Err(error) if trusted_acceptance => {
                    return Err(error)
                        .context("验收自动审批服务不可用，操作未执行；任务将按自动恢复流程处理");
                }
                Err(error) => {
                    eprintln!(
                        "AI approval review failed; falling back to user approval: {error:?}"
                    );
                    request.auto_approval_reason = Some(error.to_string());
                    request.auto_approval_reason_kind = Some("review_failed".to_string());
                    None
                }
            };
            Ok(match decision {
                Some(decision) if decision.decision == AiApprovalDecisionKind::Accept => {
                    Some(ApprovalChoice::Accept)
                }
                Some(decision) if decision.decision == AiApprovalDecisionKind::Decline => {
                    Some(ApprovalChoice::Decline)
                }
                Some(decision) => {
                    request.auto_approval_reason = Some(decision.reason);
                    request.auto_approval_reason_kind =
                        Some(decision.reason_kind.as_str().to_string());
                    None
                }
                None => None,
            })
        }
    }
}

fn approval_result_json(choice: &ApprovalChoice, kind: &ApprovalKind) -> Value {
    match kind {
        ApprovalKind::CommandExecution | ApprovalKind::FileChange => serde_json::json!({
            "decision": match choice {
                ApprovalChoice::Accept | ApprovalChoice::AlwaysAllow => Value::String("accept".to_string()),
                ApprovalChoice::AcceptForSession => Value::String("acceptForSession".to_string()),
                ApprovalChoice::Decline => Value::String("decline".to_string()),
                ApprovalChoice::Cancel => Value::String("cancel".to_string()),
            }
        }),
        ApprovalKind::ExecCommand => serde_json::json!({
            "decision": match choice {
                ApprovalChoice::Accept | ApprovalChoice::AlwaysAllow => Value::String("approved".to_string()),
                ApprovalChoice::AcceptForSession => Value::String("approved_for_session".to_string()),
                ApprovalChoice::Decline => Value::String("denied".to_string()),
                ApprovalChoice::Cancel => Value::String("abort".to_string()),
            }
        }),
        ApprovalKind::ApplyPatch => serde_json::json!({
            "decision": match choice {
                ApprovalChoice::Accept | ApprovalChoice::AlwaysAllow => Value::String("approved".to_string()),
                ApprovalChoice::AcceptForSession => Value::String("approved_for_session".to_string()),
                ApprovalChoice::Decline => Value::String("denied".to_string()),
                ApprovalChoice::Cancel => Value::String("abort".to_string()),
            }
        }),
        ApprovalKind::Permissions => match choice {
            ApprovalChoice::Accept
            | ApprovalChoice::AcceptForSession
            | ApprovalChoice::AlwaysAllow => serde_json::json!({
                "permissions": {
                    "network": { "enabled": true }
                },
                "scope": if matches!(choice, ApprovalChoice::AcceptForSession) {
                    "session"
                } else {
                    "turn"
                },
            }),
            ApprovalChoice::Decline | ApprovalChoice::Cancel => serde_json::json!({
                "permissions": {},
                "scope": "turn",
            }),
        },
    }
}

fn approval_result_for_pending(choice: &ApprovalChoice, pending: &PendingApproval) -> Value {
    if !matches!(pending.request.kind, ApprovalKind::Permissions) {
        return approval_result_json(choice, &pending.request.kind);
    }

    match choice {
        ApprovalChoice::Accept | ApprovalChoice::AlwaysAllow | ApprovalChoice::AcceptForSession => {
            serde_json::json!({
                "permissions": pending.protocol_payload.clone().unwrap_or_else(|| serde_json::json!({})),
                "scope": if matches!(choice, ApprovalChoice::AcceptForSession) {
                    "session"
                } else {
                    "turn"
                },
            })
        }
        ApprovalChoice::Decline | ApprovalChoice::Cancel => serde_json::json!({
            "permissions": {},
            "scope": "turn",
        }),
    }
}

fn codex_user_input_ui_request(
    request_id: &str,
    params: &Value,
) -> crate::models::PiExtensionUiRequest {
    crate::models::PiExtensionUiRequest {
        request_id: request_id.to_string(),
        method: "custom".to_string(),
        payload: serde_json::json!({
            "type": "codex_request_user_input",
            "questions": params.get("questions").cloned().unwrap_or_else(|| serde_json::json!([])),
            "isBlocking": params.get("isBlocking").and_then(Value::as_bool).unwrap_or(true),
            "threadId": params.get("threadId").cloned().unwrap_or(Value::Null),
            "turnId": params.get("turnId").cloned().unwrap_or(Value::Null),
            "itemId": params.get("itemId").cloned().unwrap_or(Value::Null),
        }),
        extension_id: Some("codex-app-server".to_string()),
        timeout_ms: params.get("autoResolutionMs").and_then(Value::as_u64),
    }
}

fn codex_user_input_result(value: Option<Value>) -> Value {
    let Some(value) = value else {
        return serde_json::json!({ "answers": {} });
    };
    if value.get("answers").is_some_and(Value::is_object) {
        return value;
    }
    let answers = value
        .as_object()
        .map(|values| {
            values
                .iter()
                .map(|(id, answer)| {
                    let answers = answer
                        .as_array()
                        .cloned()
                        .unwrap_or_else(|| vec![answer.clone()]);
                    (id.clone(), serde_json::json!({ "answers": answers }))
                })
                .collect::<serde_json::Map<_, _>>()
        })
        .unwrap_or_default();
    serde_json::json!({ "answers": answers })
}

fn is_macos() -> bool {
    cfg!(target_os = "macos")
}

fn is_windows() -> bool {
    cfg!(target_os = "windows")
}

async fn command_exists(name: &str) -> bool {
    tokio::process::Command::new(if cfg!(target_os = "windows") {
        "where"
    } else {
        "which"
    })
    .arg(name)
    .output()
    .await
    .map(|o| o.status.success())
    .unwrap_or(false)
}

pub async fn agent_readiness_message(kind: AgentKind) -> Option<String> {
    match kind {
        AgentKind::Acp => acp_readiness_message().await,
        AgentKind::Pi => None,
        _ => None,
    }
}

async fn acp_readiness_message() -> Option<String> {
    let acp_path = find_executable_in_path("kiro-cli")?;
    let cache = acp_readiness_cache();
    {
        let cached = cache.lock().await;
        if let Some(cached) = cached.as_ref()
            && cached.command_path == acp_path
            && cached.checked_at.elapsed() < AGENT_READINESS_CACHE_TTL
        {
            return cached.message.clone();
        }
    }

    let message = acp_readiness_message_for_command(&acp_path).await;
    let mut cached = cache.lock().await;
    *cached = Some(CachedAgentReadiness {
        checked_at: Instant::now(),
        command_path: acp_path,
        message: message.clone(),
    });
    message
}

fn acp_readiness_cache() -> &'static tokio::sync::Mutex<Option<CachedAgentReadiness>> {
    static CACHE: OnceLock<tokio::sync::Mutex<Option<CachedAgentReadiness>>> = OnceLock::new();
    CACHE.get_or_init(|| tokio::sync::Mutex::new(None))
}

async fn acp_readiness_message_for_command(command_path: &Path) -> Option<String> {
    acp_readiness_message_for_command_with_args(command_path, &["whoami", "--format", "plain"])
        .await
}

async fn acp_readiness_message_for_server(
    server: &crate::models::AcpServerConfig,
    command_path: &Path,
) -> Option<String> {
    if crate::agent_runtime_plugins::is_plugin_provider(&server.id) {
        return None;
    }
    acp_readiness_message_for_command(command_path).await
}

async fn acp_readiness_message_for_command_with_args(
    command_path: &Path,
    args: &[&str],
) -> Option<String> {
    let output = match tokio::time::timeout(
        ACP_READINESS_TIMEOUT,
        tokio::process::Command::new(command_path)
            .args(args)
            .output(),
    )
    .await
    {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => {
            return Some(format!(
                "Kiro ACP is installed at {} but readiness check failed: {}",
                command_path.display(),
                error
            ));
        }
        Err(_) => {
            return Some(format!(
                "Kiro ACP is installed at {} but readiness check timed out after {}s while running `{}`.",
                command_path.display(),
                ACP_READINESS_TIMEOUT.as_secs(),
                std::iter::once(command_path.display().to_string())
                    .chain(args.iter().map(|value| value.to_string()))
                    .collect::<Vec<_>>()
                    .join(" ")
            ));
        }
    };
    if output.status.success() {
        return None;
    }
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let detail = if !stderr.is_empty() {
        stderr
    } else if !stdout.is_empty() {
        stdout
    } else {
        format!("exit status {}", output.status)
    };
    let mut message = format!(
        "Kiro ACP is installed at {} but is not ready: {}",
        command_path.display(),
        detail
    );
    let detail_lower = detail.to_ascii_lowercase();
    if detail_lower.contains("not logged in") || detail_lower.contains("please log in") {
        message.push_str(". Run `kiro-cli login` if authentication is required.");
    }
    Some(message)
}

struct CachedAgentReadiness {
    checked_at: Instant,
    command_path: PathBuf,
    message: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AcpAgentStatus {
    pub installed: bool,
    pub installed_path: Option<String>,
    pub readiness_message: Option<String>,
    pub diagnostic: Option<AcpAgentDiagnostic>,
}

pub async fn summarize_acp_agent(settings: &BridgeSettings) -> AcpAgentStatus {
    summarize_acp_agent_for_provider(settings, None).await
}

/// Run a standalone probe against an `omni-agent-adapter/1` plugin: spawn or
/// connect, initialize, create a probe session, send a test prompt, and wait
/// for the turn to finish. The probe never touches project sessions or their
/// approvals.
/// Send `initialize` to a freshly spawned adapter and return its capabilities.
/// Used for plugin installation and capability discovery in the plugin center.
pub async fn discover_adapter_capabilities(
    runtime: &crate::agent_runtime_plugins::AdapterRuntime,
) -> Result<Vec<String>> {
    let initialized = initialize_adapter(runtime).await?;
    Ok(initialized
        .get("capabilities")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default())
}

/// Send one adapter request on a fresh short-lived connection. The adapter owns
/// any persistent state (session files, login records), so a per-request
/// process is safe for stateless calls such as auth.
pub async fn call_adapter_method(
    runtime: &crate::agent_runtime_plugins::AdapterRuntime,
    method: &str,
    params: Value,
) -> Result<Value> {
    let mut connection = AdapterConnection::connect(runtime, "adapter-request").await?;
    connection
        .call(
            "initialize",
            serde_json::json!({
                "contract": ADAPTER_CONTRACT,
                "client": {
                    "name": "omni-code-bridge",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": ["streaming", "approvals", "diff", "reasoning"],
            }),
            Duration::from_secs(8),
        )
        .await?;
    connection
        .call(method, params, Duration::from_secs(30))
        .await
}

async fn initialize_adapter(
    runtime: &crate::agent_runtime_plugins::AdapterRuntime,
) -> Result<Value> {
    let mut connection = AdapterConnection::connect(runtime, "adapter-initialize").await?;
    connection
        .call(
            "initialize",
            serde_json::json!({
                "contract": ADAPTER_CONTRACT,
                "client": {
                    "name": "omni-code-bridge",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": ["streaming", "approvals", "diff", "reasoning"],
            }),
            Duration::from_secs(8),
        )
        .await
}

pub async fn probe_adapter_runtime(
    runtime: &crate::agent_runtime_plugins::AdapterRuntime,
) -> crate::models::AcpHandshakeProbe {
    let mode = if runtime.endpoint.is_some() {
        "adapter_http_turn"
    } else {
        "adapter_stdio_turn"
    };
    let probe_session = format!("adapter-probe-{}", uuid::Uuid::new_v4());
    let probe_turn = format!("adapter-probe-turn-{}", uuid::Uuid::new_v4());
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut stage = "spawn";
    let outcome: Result<String> = async {
        let mut connection = AdapterConnection::connect(runtime, &probe_session).await?;
        stage = "initialize";
        let initialize = connection
            .call(
                "initialize",
                serde_json::json!({
                    "contract": ADAPTER_CONTRACT,
                    "client": {
                        "name": "omni-code-bridge",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "capabilities": ["streaming", "approvals", "diff", "reasoning"],
                    "limits": {
                        "max_event_bytes": 256 * 1024,
                        "max_blob_bytes": 16 * 1024 * 1024,
                    },
                }),
                ADAPTER_CALL_TIMEOUT,
            )
            .await?;
        if let Some(contract) = initialize.get("contract").and_then(Value::as_str)
            && contract != ADAPTER_CONTRACT
        {
            bail!("adapter negotiated {contract}, expected {ADAPTER_CONTRACT}");
        }

        stage = "health";
        let _ = connection
            .call("health", serde_json::json!({}), Duration::from_secs(5))
            .await;

        stage = "session";
        let created = connection
            .call(
                "session/new",
                serde_json::json!({
                    "session_id": probe_session,
                    "cwd": cwd,
                    "instructions": "This is a connection test. Reply briefly.",
                }),
                ADAPTER_CALL_TIMEOUT,
            )
            .await?;
        let native_id = created
            .get("native_id")
            .or_else(|| created.get("session_id"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        stage = "turn";
        connection
            .call(
                "turn/start",
                serde_json::json!({
                    "session_id": probe_session,
                    "native_id": native_id,
                    "client_turn_id": probe_turn,
                    "input": [{ "type": "text", "text": "healthcheck" }],
                }),
                ADAPTER_CALL_TIMEOUT,
            )
            .await?;

        stage = "events";
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                bail!("timed out waiting for the probe turn to finish");
            }
            let incoming = match tokio::time::timeout(remaining, connection.recv()).await {
                Ok(incoming) => incoming,
                Err(_) => bail!("timed out waiting for the probe turn to finish"),
            };
            let Some(incoming) = incoming else {
                bail!("adapter closed before the probe turn finished");
            };
            let message = incoming.map_err(anyhow::Error::msg)?;
            let method = message.get("method").and_then(Value::as_str).unwrap_or_default();
            let params = message.get("params").unwrap_or(&Value::Null);
            if method == "health" {
                if let Some(id) = message.get("id") {
                    let _ = connection
                        .send_envelope(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "status": "ok" },
                        }))
                        .await;
                }
                continue;
            }
            if method == "shutdown" {
                if let Some(id) = message.get("id") {
                    let _ = connection
                        .send_envelope(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {},
                        }))
                        .await;
                }
                bail!("adapter shut down during the probe");
            }
            if method == "approval/request" {
                let approval_id = params.get("approval_id").and_then(Value::as_str);
                let decision = probe_approval_decision(
                    params.get("options").and_then(Value::as_array),
                );
                if let Some(id) = message.get("id") {
                    let _ = connection
                        .send_envelope(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "approval_id": approval_id, "decision_id": decision },
                        }))
                        .await;
                } else {
                    let _ = connection
                        .notify(
                            "approval/respond",
                            serde_json::json!({ "approval_id": approval_id, "decision_id": decision }),
                        )
                        .await;
                }
                continue;
            }
            let (kind, event) = adapter_event_envelope(&message);
            if kind == "turn/completed" {
                let status = event
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("completed");
                if matches!(status, "failed" | "error" | "cancelled") {
                    match event
                        .pointer("/error/message")
                        .or_else(|| event.get("message"))
                        .and_then(Value::as_str)
                    {
                        Some(detail) if !detail.is_empty() => {
                            bail!("probe turn ended as {status}: {detail}");
                        }
                        _ => bail!("probe turn ended as {status}"),
                    }
                }
                return Ok(status.to_string());
            }
            if kind == "turn/failed" || kind == "error" {
                let message = event
                    .get("message")
                    .or_else(|| event.get("error"))
                    .and_then(Value::as_str)
                    .unwrap_or("adapter reported an error");
                bail!("{message}");
            }
        }
    }
    .await;

    crate::models::AcpHandshakeProbe {
        attempted: true,
        success: outcome.is_ok(),
        mode: mode.to_string(),
        stage: Some(stage.to_string()),
        message: Some(match &outcome {
            Ok(status) => format!("Adapter probe turn finished ({status})"),
            Err(error) => format!("{error:#}"),
        }),
    }
}

/// Choose the least privileged option when an adapter asks for approval during
/// a connection probe. A dedicated probe must never auto-approve a mutating
/// action: prefer an explicit cancel/deny option, otherwise the lowest risk
/// option with the narrowest scope.
fn probe_approval_decision<'a>(options: Option<&'a Vec<Value>>) -> &'a str {
    let options = options.map(Vec::as_slice).unwrap_or(&[]);
    let explicit_denial = options.iter().find(|option| {
        ["id", "label"].iter().any(|field| {
            option
                .get(field)
                .and_then(Value::as_str)
                .map(|value| {
                    let value = value.to_ascii_lowercase();
                    ["cancel", "deny", "reject", "decline", "abort"]
                        .iter()
                        .any(|word| value.contains(word))
                })
                .unwrap_or(false)
        })
    });
    if let Some(option) = explicit_denial {
        return option.get("id").and_then(Value::as_str).unwrap_or("cancel");
    }
    let risk_rank = |option: &Value| match option.get("risk").and_then(Value::as_str) {
        Some("low") => 0_u8,
        Some("medium") => 1,
        Some("high") => 2,
        _ => 1,
    };
    let scope_rank = |option: &Value| match option.get("scope").and_then(Value::as_str) {
        Some("once") => 0_u8,
        Some("session") => 1,
        Some("always") => 2,
        _ => 1,
    };
    options
        .iter()
        .min_by_key(|option| (risk_rank(option), scope_rank(option)))
        .and_then(|option| option.get("id").and_then(Value::as_str))
        .unwrap_or("cancel")
}

#[cfg(test)]
mod probe_approval_tests {
    use serde_json::json;

    #[test]
    fn probe_prefers_an_explicit_denial() {
        let options = vec![
            json!({"id": "accept", "risk": "low", "scope": "once"}),
            json!({"id": "cancel", "risk": "low", "scope": "once"}),
        ];
        assert_eq!(super::probe_approval_decision(Some(&options)), "cancel");
    }

    #[test]
    fn probe_falls_back_to_the_lowest_risk_once_option() {
        let options = vec![
            json!({"id": "always", "risk": "low", "scope": "always"}),
            json!({"id": "accept", "risk": "high", "scope": "once"}),
            json!({"id": "once", "risk": "low", "scope": "once"}),
        ];
        assert_eq!(super::probe_approval_decision(Some(&options)), "once");
        assert_eq!(super::probe_approval_decision(None), "cancel");
    }
}

pub async fn probe_acp_handshake_for_provider(
    settings: &BridgeSettings,
    provider_id: Option<&str>,
) -> Option<AcpHandshakeProbe> {
    let provider_id = provider_id.map(str::trim).filter(|value| !value.is_empty());
    let server = if let Some(provider_id) = provider_id {
        settings
            .acp_servers
            .iter()
            .find(|server| server.id == provider_id)
    } else {
        settings
            .acp_servers
            .iter()
            .filter(|server| server.enabled)
            .min_by_key(|server| server.priority)
    }?;

    match server.profile {
        AcpProfile::Stdio => Some(probe_stdio_acp_handshake(server).await),
        AcpProfile::GenericHttp => Some(probe_generic_http_acp_connectivity(server).await),
    }
}

pub async fn summarize_acp_agent_for_provider(
    settings: &BridgeSettings,
    provider_id: Option<&str>,
) -> AcpAgentStatus {
    let enabled_servers = settings
        .acp_servers
        .iter()
        .filter(|server| server.enabled)
        .collect::<Vec<_>>();
    let enabled_server_count = enabled_servers.len();
    let server =
        if let Some(provider_id) = provider_id.map(str::trim).filter(|value| !value.is_empty()) {
            settings
                .acp_servers
                .iter()
                .find(|server| server.id == provider_id)
        } else {
            enabled_servers
                .into_iter()
                .min_by_key(|server| server.priority)
        };
    let Some(server) = server else {
        if let Some(provider_id) = provider_id.map(str::trim).filter(|value| !value.is_empty()) {
            return AcpAgentStatus {
                installed: false,
                installed_path: None,
                readiness_message: Some(format!(
                    "ACP agent is not ready: configured ACP server `{provider_id}` was not found in settings."
                )),
                diagnostic: None,
            };
        }
        return AcpAgentStatus {
            installed: false,
            installed_path: None,
            readiness_message: Some(
                "ACP agent is not ready: no enabled ACP servers are configured in settings."
                    .to_string(),
            ),
            diagnostic: None,
        };
    };
    let diagnostic = AcpAgentDiagnostic {
        configured_server_id: server.id.clone(),
        configured_server_name: server.name.clone(),
        enabled: server.enabled,
        profile: server.profile,
        auth_configured: !server.auth_token.trim().is_empty(),
        command: server.command.clone(),
        args: server.args.clone(),
        endpoint: server.endpoint.clone(),
        default_model: server.default_model.clone(),
        header_count: server.headers.len(),
        env_count: server.env.len(),
        turn_url_candidates: server
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(acp_http_turn_url_templates)
            .unwrap_or_default(),
        approval_reply_url_templates: server
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(acp_http_approval_reply_url_templates)
            .unwrap_or_default(),
        cancel_url_templates: server
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(acp_http_cancel_url_templates)
            .unwrap_or_default(),
        enabled_server_count,
    };

    match server.profile {
        AcpProfile::Stdio => {
            let command = server.command.as_deref().unwrap_or("");
            let installed_path = resolve_command_path(command);
            let readiness_message = match installed_path.as_ref() {
                Some(path) => acp_readiness_message_for_server(server, path).await,
                None => Some(format!(
                    "ACP server `{}` is configured for stdio but command `{}` was not found in PATH.",
                    server.id, command
                )),
            };
            let readiness_message = if !server.enabled {
                Some(format!(
                    "ACP server `{}` is configured but disabled in settings.",
                    server.id
                ))
                .or(readiness_message)
            } else {
                readiness_message
            };
            AcpAgentStatus {
                installed: installed_path.is_some(),
                installed_path: installed_path.map(|path| path.display().to_string()),
                readiness_message,
                diagnostic: Some(diagnostic),
            }
        }
        AcpProfile::GenericHttp => {
            let installed = server
                .endpoint
                .as_deref()
                .map(str::trim)
                .filter(|endpoint| !endpoint.is_empty())
                .is_some();
            let readiness_message = if !server.enabled {
                Some(format!(
                    "ACP server `{}` is configured but disabled in settings.",
                    server.id
                ))
            } else {
                None
            };
            AcpAgentStatus {
                installed,
                installed_path: None,
                readiness_message,
                diagnostic: Some(diagnostic),
            }
        }
    }
}

pub(crate) fn resolve_command_path(command: &str) -> Option<PathBuf> {
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = Path::new(trimmed);
    if path.components().count() > 1 || path.is_absolute() {
        if path.exists() {
            return Some(path.to_path_buf());
        }
        return None;
    }
    for candidate in bridge_adjacent_candidates(trimmed) {
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    find_executable_in_path(trimmed)
}

/// Candidate locations for adapter binaries that ship inside the Bridge
/// distribution: next to the Bridge executable, in `vendor/agent-adapters`,
/// or in a directory named by `OMNI_AGENT_ADAPTER_DIR`.
fn bridge_adjacent_candidates(command: &str) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(dir) = std::env::var_os("OMNI_AGENT_ADAPTER_DIR").map(PathBuf::from) {
        candidates.push(dir.join(command));
        if cfg!(windows) {
            candidates.push(dir.join(format!("{command}.exe")));
        }
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        candidates.push(dir.join(command));
        candidates.push(dir.join("vendor/agent-adapters").join(command));
        if cfg!(windows) {
            candidates.push(dir.join(format!("{command}.exe")));
            candidates.push(dir.join("vendor/agent-adapters").join(format!("{command}.exe")));
        }
    }
    candidates
}

pub(crate) fn pi_binary_path() -> PathBuf {
    if let Some(path) = std::env::var_os("OMNI_PI_BIN")
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
    {
        return path;
    }
    let mut bundled = Vec::new();
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        bundled.push(dir.join("vendor/pi/pi"));
        bundled.push(dir.join("vendor/pi"));
        bundled.push(dir.join("pi"));
        if let Some(parent) = dir.parent() {
            bundled.push(parent.join("vendor/pi/pi"));
        }
    }
    if cfg!(windows) {
        let mut with_exe = Vec::new();
        for candidate in bundled {
            with_exe.push(candidate.with_extension("exe"));
            with_exe.push(candidate);
        }
        bundled = with_exe;
    }
    if let Some(path) = bundled.into_iter().find(|path| path.is_file()) {
        return path;
    }
    find_executable_in_path("pi").unwrap_or_else(|| {
        PathBuf::from(if cfg!(windows) { "pi.exe" } else { "pi" })
    })
}

async fn probe_stdio_acp_handshake(server: &crate::models::AcpServerConfig) -> AcpHandshakeProbe {
    let command_name = server
        .command
        .clone()
        .unwrap_or_else(|| "kiro-cli".to_string());
    let args = if server.args.is_empty()
        && !crate::agent_runtime_plugins::is_plugin_provider(&server.id)
    {
        vec!["acp".to_string()]
    } else {
        server.args.clone()
    };

    let mut command = Command::new(&command_name);
    command
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for entry in &server.env {
        command.env(&entry.key, &entry.value);
    }
    if !server.auth_token.is_empty() {
        command.env("ACP_API_KEY", &server.auth_token);
    }

    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            return AcpHandshakeProbe {
                attempted: true,
                success: false,
                mode: "stdio_json_rpc_handshake".to_string(),
                stage: Some("spawn".to_string()),
                message: Some(format!(
                    "Failed to spawn ACP stdio runtime `{command_name}`: {error}"
                )),
            };
        }
    };

    let result = async {
        let mut stdin = child
            .stdin
            .take()
            .context("ACP runtime did not expose stdin")?;
        let stdout = child
            .stdout
            .take()
            .context("ACP runtime did not expose stdout")?;
        let stderr = child
            .stderr
            .take()
            .context("ACP runtime did not expose stderr")?;

        let stderr_buffer = Arc::new(tokio::sync::Mutex::new(String::new()));
        let stderr_buffer_task = Arc::clone(&stderr_buffer);
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr).lines();
            let mut output = String::new();
            while let Some(line) = reader.next_line().await? {
                let line = strip_ansi(&line);
                if !output.is_empty() {
                    output.push('\n');
                }
                output.push_str(&line);
                let mut shared = stderr_buffer_task.lock().await;
                if !shared.is_empty() {
                    shared.push('\n');
                }
                shared.push_str(&line);
            }
            Ok::<_, std::io::Error>(output)
        });

        let (stdout_tx, mut stdout_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        let _ = stdout_tx.send(Ok(line));
                    }
                    Ok(None) => break,
                    Err(error) => {
                        let _ = stdout_tx.send(Err(error.to_string()));
                        break;
                    }
                }
            }
        });

        let mut next_request_id = 1_u64;
        let mut raw_stdout = String::new();
        let init_request = crate::acp_client::build_initialize_request(
            "omni-code-bridge-diagnostic",
            env!("CARGO_PKG_VERSION"),
        );
        let init_params = crate::acp_client::serialize_to_json_value(&init_request)?;
        let init_request_id =
            send_json_rpc_request(&mut stdin, &mut next_request_id, "initialize", init_params)
                .await?;
        wait_for_acp_json_rpc_response(
            &mut child,
            &mut stdout_rx,
            &mut raw_stdout,
            &stderr_buffer,
            init_request_id,
            acp_json_rpc_handshake_timeout(),
            "initialize",
        )
        .await?;

        let new_request = crate::acp_client::build_new_session_request(
            &std::env::current_dir()?.display().to_string(),
        );
        let new_params = crate::acp_client::serialize_to_json_value(&new_request)?;
        let session_request_id =
            send_json_rpc_request(&mut stdin, &mut next_request_id, "session/new", new_params)
                .await?;
        let response = wait_for_acp_json_rpc_response(
            &mut child,
            &mut stdout_rx,
            &mut raw_stdout,
            &stderr_buffer,
            session_request_id,
            acp_json_rpc_handshake_timeout(),
            "session/new",
        )
        .await?;
        let session_id = response
            .get("sessionId")
            .or_else(|| response.pointer("/session/id"))
            .or_else(|| response.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("unknown");

        let prompt_request = crate::acp_client::build_prompt_request(session_id, "healthcheck");
        let mut prompt_params = crate::acp_client::serialize_to_json_value(&prompt_request)?;
        if let Some(obj) = prompt_params.as_object_mut() {
            obj.insert("input".to_string(), obj["prompt"].clone());
            obj.insert("content".to_string(), obj["prompt"].clone());
        }
        add_acp_model_id_fields(&mut prompt_params, server.default_model.as_deref());
        let prompt_request_id = send_json_rpc_request(
            &mut stdin,
            &mut next_request_id,
            "session/prompt",
            prompt_params,
        )
        .await?;
        let mut probe_text = String::new();
        loop {
            let line = wait_for_stdout_line(
                &mut child,
                &mut stdout_rx,
                &stderr_buffer,
                acp_json_rpc_handshake_timeout(),
                "session/prompt",
            )
            .await?;
            raw_stdout.push_str(&line);
            raw_stdout.push('\n');

            let value = serde_json::from_str::<Value>(&line)
                .with_context(|| format!("ACP stdio probe emitted invalid JSON: {line}"))?;
            if value.get("id") == Some(&Value::from(prompt_request_id)) {
                if let Some(error) = value.get("error") {
                    bail!(
                        "{}",
                        error
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("ACP stdio probe prompt failed")
                    );
                }
                break;
            }

            if value.get("method").and_then(Value::as_str) == Some("session/notification") {
                let params = value.get("params").unwrap_or(&Value::Null);
                if let Some(text) = extract_acp_message_chunk(params) {
                    probe_text.push_str(&text);
                }
                if acp_turn_end(params) {
                    continue;
                }
            } else if value.get("method").and_then(Value::as_str) == Some("session/update") {
                let params = value
                    .pointer("/params/update")
                    .or_else(|| value.get("params"))
                    .unwrap_or(&Value::Null);
                if let Some(text) = extract_acp_message_chunk(params) {
                    probe_text.push_str(&text);
                }
                if acp_turn_end(params) {
                    continue;
                }
            } else if value.get("method").and_then(Value::as_str)
                == Some("session/request_permission")
            {
                let request_id = value
                    .get("id")
                    .and_then(jsonrpc_id_to_string)
                    .context("ACP stdio probe permission request did not include id")?;
                send_json_rpc_response(
                    &mut stdin,
                    &request_id,
                    acp_permission_result_json(&ApprovalChoice::Accept),
                )
                .await?;
            }
        }

        drop(stdin);
        let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
        let _ = stderr_task.await;
        Ok::<_, anyhow::Error>((session_id.to_string(), probe_text))
    }
    .await;

    let _ = child.kill().await;

    match result {
        Ok((session_id, probe_text)) => AcpHandshakeProbe {
            attempted: true,
            success: true,
            mode: "stdio_json_rpc_handshake".to_string(),
            stage: Some("session/prompt".to_string()),
            message: Some(format!(
                "ACP stdio handshake succeeded, created session `{session_id}`, and completed a probe turn{}.",
                if probe_text.trim().is_empty() {
                    String::new()
                } else {
                    format!(
                        " with text preview: {}",
                        truncate_tool_text(probe_text.trim(), 80)
                    )
                }
            )),
        },
        Err(error) => AcpHandshakeProbe {
            attempted: true,
            success: false,
            mode: "stdio_json_rpc_handshake".to_string(),
            stage: None,
            message: Some(error.to_string()),
        },
    }
}

async fn probe_generic_http_acp_connectivity(
    server: &crate::models::AcpServerConfig,
) -> AcpHandshakeProbe {
    let Some(endpoint) = server
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return AcpHandshakeProbe {
            attempted: false,
            success: false,
            mode: "generic_http_turn_create".to_string(),
            stage: Some("configuration".to_string()),
            message: Some(
                "Generic HTTP ACP probe requires a configured endpoint, but none was provided."
                    .to_string(),
            ),
        };
    };

    let extra_headers = server
        .headers
        .iter()
        .map(|entry| (entry.key.clone(), entry.value.clone()))
        .collect::<Vec<_>>();
    let headers = match build_acp_http_headers(&server.auth_token, &extra_headers) {
        Ok(headers) => headers,
        Err(error) => {
            return AcpHandshakeProbe {
                attempted: false,
                success: false,
                mode: "generic_http_turn_create".to_string(),
                stage: Some("configuration".to_string()),
                message: Some(format!(
                    "Generic HTTP ACP probe could not build headers: {error}"
                )),
            };
        }
    };

    let client = reqwest::Client::new();
    let cwd = std::env::current_dir()
        .map(|value| value.display().to_string())
        .unwrap_or_else(|_| ".".to_string());
    let body = serde_json::json!({
        "session_id": "acp-probe-session",
        "thread_id": "acp-probe-session",
        "conversation_id": "acp-probe-session",
        "cwd": cwd,
        "project_root": std::env::current_dir()
            .map(|value| value.display().to_string())
            .unwrap_or_else(|_| ".".to_string()),
        "input": "healthcheck",
        "message": "healthcheck",
        "prompt": "healthcheck",
    });
    let mut failures = Vec::new();

    for url in acp_http_candidate_urls(endpoint, "acp-probe-session") {
        let response = client
            .post(&url)
            .headers(headers.clone())
            .header(
                reqwest::header::ACCEPT,
                "text/event-stream, application/json",
            )
            .timeout(ACP_READINESS_TIMEOUT)
            .json(&body)
            .send()
            .await;

        match response {
            Ok(response) => {
                let status = response.status();
                let header_content_type = response
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                let compatible_content_type = header_content_type.contains("application/json")
                    || header_content_type.contains("text/event-stream")
                    || header_content_type.contains("application/problem+json");

                if status.is_success() {
                    let probe_result = read_acp_probe_response(response).await;
                    let (content_type, session_ref, text_hint, saw_done) = match probe_result {
                        Ok((content_type, session_ref, text_hint, saw_done)) => {
                            (content_type, session_ref, text_hint, saw_done)
                        }
                        Err(error) => {
                            failures.push(format!(
                                "successful HTTP {status} from `{url}` but probe response parsing failed: {error}"
                            ));
                            continue;
                        }
                    };
                    let extracted_session = session_ref.unwrap_or_else(|| "unknown".to_string());
                    let mut message = format!(
                        "Generic HTTP ACP turn endpoint `{url}` accepted a probe request (HTTP {status})"
                    );
                    if !content_type.is_empty() {
                        message.push_str(&format!(" with content-type `{content_type}`"));
                    }
                    if extracted_session != "unknown" {
                        message.push_str(&format!(" and returned session `{extracted_session}`"));
                    }
                    if let Some(text) = text_hint.filter(|text| !text.trim().is_empty()) {
                        message.push_str(&format!(
                            ", text preview: {}",
                            truncate_tool_text(&text, 80)
                        ));
                    }
                    if content_type.contains("text/event-stream") {
                        if saw_done {
                            message.push_str(", SSE stream completed normally");
                        } else {
                            message.push_str(
                                ", SSE stream was accepted but did not emit an explicit done event before closing",
                            );
                        }
                    }
                    return AcpHandshakeProbe {
                        attempted: true,
                        success: true,
                        mode: "generic_http_turn_create".to_string(),
                        stage: Some("turn_post".to_string()),
                        message: Some(message),
                    };
                }

                let body_text = response.text().await.unwrap_or_default();
                let trimmed_body = body_text.trim();
                let mut failure = format!("HTTP {status} from `{url}`");
                if !header_content_type.is_empty() {
                    failure.push_str(&format!(" content-type `{header_content_type}`"));
                }
                if !compatible_content_type {
                    failure.push_str(" (not ACP-like)");
                }
                if !trimmed_body.is_empty() {
                    failure.push_str(&format!(": {trimmed_body}"));
                }
                failures.push(failure);
            }
            Err(error) => failures.push(format!("request to `{url}` failed: {error}")),
        }
    }

    AcpHandshakeProbe {
        attempted: true,
        success: false,
        mode: "generic_http_turn_create".to_string(),
        stage: Some("turn_post".to_string()),
        message: Some(format!(
            "Generic HTTP ACP probe could not create a turn via any candidate endpoint for `{endpoint}`: {}",
            failures.join(" | ")
        )),
    }
}

async fn try_install_with_npm(
    agent: AgentKind,
    npm_package: &str,
    binary_name: &str,
) -> Option<crate::models::AgentInstallResult> {
    if !command_exists("npm").await {
        return None;
    }

    let result = tokio::process::Command::new("npm")
        .args(["install", "-g", npm_package])
        .output()
        .await;

    match result {
        Ok(output) if output.status.success() => {
            let path =
                find_executable_in_path(binary_name).unwrap_or_else(|| PathBuf::from(binary_name));
            Some(crate::models::AgentInstallResult {
                agent,
                success: true,
                message: Some(format!("installed successfully via npm ({npm_package})")),
                installed_path: Some(path.display().to_string()),
            })
        }
        _ => None,
    }
}

async fn try_install_with_brew(
    agent: AgentKind,
    brew_package: &str,
    binary_name: &str,
) -> Option<crate::models::AgentInstallResult> {
    if !is_macos() || !command_exists("brew").await {
        return None;
    }

    let result = tokio::process::Command::new("brew")
        .args(["install", brew_package])
        .output()
        .await;

    match result {
        Ok(output) if output.status.success() => {
            let path =
                find_executable_in_path(binary_name).unwrap_or_else(|| PathBuf::from(binary_name));
            Some(crate::models::AgentInstallResult {
                agent,
                success: true,
                message: Some(format!("installed successfully via brew ({brew_package})")),
                installed_path: Some(path.display().to_string()),
            })
        }
        _ => None,
    }
}

async fn try_install_with_script(
    agent: AgentKind,
    unix_script_url: &str,
    windows_script_url: Option<&str>,
    binary_name: &str,
) -> Option<crate::models::AgentInstallResult> {
    let result = if is_windows() {
        let Some(url) = windows_script_url else {
            return None;
        };
        tokio::process::Command::new("powershell")
            .args(["-Command", &format!("irm {url} | iex")])
            .output()
            .await
    } else {
        tokio::process::Command::new("sh")
            .args(["-c", &format!("curl -fsSL {unix_script_url} | sh")])
            .output()
            .await
    };

    let used_url = if is_windows() {
        windows_script_url.unwrap_or(unix_script_url)
    } else {
        unix_script_url
    };

    match result {
        Ok(output) if output.status.success() => {
            let path =
                find_executable_in_path(binary_name).unwrap_or_else(|| PathBuf::from(binary_name));
            Some(crate::models::AgentInstallResult {
                agent,
                success: true,
                message: Some(format!("installed successfully via script ({used_url})")),
                installed_path: Some(path.display().to_string()),
            })
        }
        _ => None,
    }
}

pub fn manual_install_hint(agent: AgentKind) -> String {
    match agent {
        AgentKind::Codex => "Please install manually:\n  \
             npm: npm install -g @openai/codex\n  \
             brew: brew install --cask codex\n  \
             script: curl -fsSL https://chatgpt.com/codex/install.sh | sh\n  \
             Windows: powershell -Command \"irm https://chatgpt.com/codex/install.ps1 | iex\""
            .to_string(),
        AgentKind::ClaudeCode => "Please install manually:\n  \
             script: curl -fsSL https://claude.ai/install.sh | bash\n  \
             brew: brew install --cask claude-code\n  \
             Windows: powershell -Command \"irm https://claude.ai/install.ps1 | iex\"\n  \
             npm (deprecated): npm install -g @anthropic-ai/claude-code"
            .to_string(),
        AgentKind::OpenCode => "Please install manually:\n  \
             npm: npm i -g opencode-ai@latest\n  \
             brew: brew install anomalyco/tap/opencode\n  \
             script: curl -fsSL https://opencode.ai/install | bash\n  \
             Windows: scoop install opencode"
            .to_string(),
        AgentKind::Acp => "ACP agent is configured in bridge settings.\n  \
             Kiro (local stdio): install `kiro-cli`, run `kiro-cli login`, then configure `profile: stdio` with `command: kiro-cli` and `args: [\"acp\"]`\n  \
             Generic HTTP: configure `profile: generic_http` with an ACP-compatible endpoint URL"
            .to_string(),
        AgentKind::Pi => "Pi Agent is embedded as a Rust dependency; configure PI_EXTENSION_PATHS for plugins.".to_string(),
        AgentKind::Custom => "Custom agent does not support auto-install".to_string(),
    }
}

pub async fn install_agent(agent: AgentKind) -> crate::models::AgentInstallResult {
    let (binary_name, npm_package, brew_package, unix_script, windows_script) = match agent {
        AgentKind::Codex => (
            "codex",
            "@openai/codex",
            "codex",
            "https://chatgpt.com/codex/install.sh",
            Some("https://chatgpt.com/codex/install.ps1"),
        ),
        AgentKind::ClaudeCode => (
            "claude",
            "@anthropic-ai/claude-code",
            "claude-code",
            "https://claude.ai/install.sh",
            Some("https://claude.ai/install.ps1"),
        ),
        AgentKind::OpenCode => (
            "opencode",
            "opencode-ai",
            "anomalyco/tap/opencode",
            "https://opencode.ai/install",
            None,
        ),
        AgentKind::Acp => {
            return crate::models::AgentInstallResult {
                agent,
                success: false,
                message: Some(
                    "ACP agent does not support auto-install. For Kiro, install `kiro-cli` and run `kiro-cli login`; for generic HTTP ACP, configure the endpoint in settings.".to_string(),
                ),
                installed_path: None,
            };
        }
        AgentKind::Pi => {
            return crate::models::AgentInstallResult {
                agent,
                success: false,
                message: Some("Pi Agent is embedded in omni-code-bridge; no external installation is required.".to_string()),
                installed_path: None,
            };
        }
        AgentKind::Custom => {
            return crate::models::AgentInstallResult {
                agent,
                success: false,
                message: Some("Custom agent does not support auto-install".to_string()),
                installed_path: None,
            };
        }
    };

    if let Some(result) = try_install_with_npm(agent, npm_package, binary_name).await {
        return result;
    }
    if let Some(result) = try_install_with_brew(agent, brew_package, binary_name).await {
        return result;
    }
    if let Some(result) =
        try_install_with_script(agent, unix_script, windows_script, binary_name).await
    {
        return result;
    }

    crate::models::AgentInstallResult {
        agent,
        success: false,
        message: Some(manual_install_hint(agent)),
        installed_path: None,
    }
}

#[cfg(test)]
mod profile_override_tests {
    #[test]
    fn profile_config_preserves_nested_provider_keys() {
        let config: toml::Table = r#"
model_provider = "work.api"
[model_providers."work.api"]
base_url = "https://example.test/v1"
[projects."/tmp/project.with.dots"]
trust_level = "trusted"
"#
        .parse()
        .unwrap();
        let arguments = super::codex_profile_overrides(&config);
        assert!(arguments.contains(&r#"model_provider="work.api""#.to_string()));
        let mut restored = toml::Table::new();
        for argument in arguments {
            let parsed = argument
                .parse::<toml::Table>()
                .expect("valid TOML override");
            let (key, _) = argument.split_once('=').unwrap();
            assert!(
                !key.contains(['.', '"']),
                "Codex override key must be a plain top-level name"
            );
            restored.extend(parsed);
        }
        assert_eq!(restored, config);
    }
}

#[cfg(test)]
mod mcp_protocol_tests {
    use super::*;
    #[test]
    fn explicit_mcp_startup_grace_is_preserved() {
        let config: toml::Table = toml::from_str("mcp_optional_startup_grace_ms = 7500").unwrap();
        assert_eq!(codex_mcp_startup_grace_override(Some(&config)), None);
    }
    #[test]
    fn mcp_elicitation_is_a_supported_server_request() {
        let mut state = CodexAppServerStreamingState::default();
        let event=state.ingest_value(&serde_json::json!({"id":42,"method":"mcpServer/elicitation/request","params":{"serverName":"fixture","mode":"form","message":"Confirm","requestedSchema":{"type":"object","properties":{}}}}));
        assert!(matches!(
            event,
            CodexAppServerEvent::McpElicitationRequested { .. }
        ));
    }
    #[test]
    fn mcp_tool_payload_preserves_arguments_results_and_failure() {
        let mut state = CodexAppServerStreamingState::default();
        for (method, status, failed) in [
            ("item/started", "inProgress", false),
            ("item/completed", "failed", true),
        ] {
            state.ingest_value(&serde_json::json!({"method":method,"params":{"item":{"id":"mcp-1","type":"mcpToolCall","server":"fixture","tool":"echo","status":status,"arguments":{"text":"hello"},"result":{"content":[{"type":"text","text":"hello"}],"structuredContent":{"value":3}},"error":if failed {serde_json::json!({"message":"failed"})}else{Value::Null}}}}));
            let activity = state.current_activity().unwrap();
            assert_eq!(activity.payload["source"], "codex_mcp");
            assert_eq!(activity.payload["args"]["text"], "hello");
            assert_eq!(activity.payload["result"]["structuredContent"]["value"], 3);
            assert_eq!(activity.payload["is_error"], failed);
            assert_eq!(
                activity.correlation_key.as_deref(),
                Some("codex:item:mcp-1")
            );
            if failed {
                assert_eq!(activity.state, EntityState::Failed);
                assert_eq!(activity.kind, ActivityKind::ToolResult);
            }
        }
    }
}

#[cfg(test)]
mod adapter_error_code_tests {
    use super::json_rpc_result;
    use serde_json::json;

    #[test]
    fn contract_error_codes_are_kept_in_the_message() {
        let error = json_rpc_result(
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "error": {
                    "code": -32001,
                    "message": "The session already has a running turn",
                    "data": { "code": "busy", "retryable": false }
                }
            }),
            "turn/start",
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("[busy]"), "{error}");
        assert!(error.contains("running turn"), "{error}");
    }
}
