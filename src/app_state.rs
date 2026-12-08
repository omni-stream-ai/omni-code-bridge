use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc, Mutex as StdMutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{Mutex, RwLock, broadcast, mpsc, oneshot, watch},
    task::AbortHandle,
};
use uuid::Uuid;

tokio::task_local! {
    pub(crate) static DOMAIN_TURN_ID: String;
}

tokio::task_local! {
    pub(crate) static APPROVAL_LANGUAGE: String;
}

use crate::{
    adapter::{OpenCodeTurnReply, ProviderActivity, ProviderRegistry},
    bridge_settings::{BridgeSettings, BridgeSettingsStore},
    client_auth_store::ClientAuthStore,
    debug_log,
    device_store::{load_device_registrations, save_device_registrations},
    message_projection::MessageProjection,
    models::{
        AUTO_PROVIDER_ID, AgentErrorEvent, AgentKind, ApiFormat, ApprovalChoice, ApprovalRequest,
        ApprovalRequestEvent, ApprovalResolvedEvent, ChatMessage, ClientAuthRecord,
        ClientAuthRequestInput, ClientAuthStatus, CreateProjectInput, CreateSessionInput,
        GitStatusDetail, InputMode, MessageRole, MessageSnapshotEvent, ModelProviderConfig,
        PiExtensionCommand, PiExtensionCommandsEvent, PiExtensionUiRequest,
        PiExtensionUiRequestEvent, PiExtensionUiResolvedEvent, PiExtensionUiResponseInput,
        ProfileSummary, ProjectGitStatus, ProjectSummary, PushDeviceRegistration,
        RegisterPushDeviceInput, ResolvedProviderConfig, SendMessageInput, SessionDetail,
        SessionDiffEvent, SessionEvent, SessionStatus, SessionStatusEvent, SessionSummary,
        TriggerClientMessageInput, TriggerClientMessageResult, is_internal_acceptance_session_id,
    },
    push::PushService,
    secret_store::SecretStore,
    session_domain::{
        ActivityKind, ActivityUpdate, AgentProjection, ArtifactKind, CreateTurnCommand,
        CreateTurnResult, DomainMessage, DomainSessionStatus, EntityState, MessagePurpose,
        SessionDomainEvent, SessionState, StartTurnResult, SteerTurnCommand, SteerTurnResult,
        TurnStatus,
    },
    session_domain_store::{DomainStoreError, SessionDomainStore},
    session_status::BackgroundProcesses,
    session_store::project_id_for_path,
};

fn provider_activity_id(session_id: &str, turn_id: &str, key: &str) -> String {
    let digest = Sha256::digest(format!("{session_id}\0{turn_id}\0{key}").as_bytes());
    format!("provider:{digest:x}")
}

fn provider_activity_updates(
    session_id: &str,
    turn_id: &str,
    activities: impl IntoIterator<Item = ProviderActivity>,
) -> Vec<ActivityUpdate> {
    activities
        .into_iter()
        .filter_map(|activity| {
            let key = activity.correlation_key.as_deref()?;
            Some(ActivityUpdate {
                id: provider_activity_id(session_id, turn_id, key),
                kind: activity.kind,
                state: activity.state,
                title: activity.title,
                primary: None,
                secondary: Vec::new(),
                payload: activity.payload,
            })
        })
        .collect()
}

#[derive(Default)]
struct SessionRuntimeState {
    current_turn_id: Option<String>,
    background_processes: Weak<StdMutex<BackgroundProcesses>>,
    provider_session_ref: Option<String>,
    /// The codex model_provider name used when creating the current thread.
    /// Stored so we can resume with the same provider (codex binds threads to providers).
    codex_provider_name: Option<String>,
    /// The model used when creating the current Codex thread.
    /// Stored so model changes do not accidentally resume an incompatible thread.
    codex_model: Option<String>,
    /// The provider ID used when creating the current Claude session.
    claude_provider_id: Option<String>,
    /// The model used when creating the current Claude session.
    claude_model: Option<String>,
    pending_approval: Option<ApprovalRequest>,
    submitted_approval: Option<(String, ApprovalChoice)>,
    last_resolved_approval_request_id: Option<String>,
    approval_tx: Option<mpsc::UnboundedSender<ApprovalChoice>>,
    cancel_tx: Option<mpsc::UnboundedSender<()>>,
    execution_check_tx: Option<mpsc::UnboundedSender<()>>,
    steering_tx: Option<mpsc::UnboundedSender<DomainMessage>>,
    turn_abort: Option<AbortHandle>,
    turn_in_flight: bool,
    interrupted: bool,
    interruption_reason: Option<String>,
}

struct PendingPiExtensionUi {
    request: PiExtensionUiRequest,
    sender: oneshot::Sender<PiExtensionUiResponseInput>,
    turn_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedSessionRuntimeState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_session_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    codex_provider_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    codex_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claude_provider_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claude_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_approval: Option<ApprovalRequest>,
    #[serde(default, skip_serializing_if = "is_false")]
    interrupted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    interruption_reason: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedSessionMetadata {
    #[serde(default)]
    sessions: HashMap<String, PersistedSessionMetadataEntry>,
    #[serde(default)]
    projects: HashMap<String, ProjectSummary>,
}

impl PersistedSessionMetadata {
    fn restore_session_creations(&mut self, store: &SessionDomainStore) -> Result<(), String> {
        for (session, project) in store.session_creations()? {
            self.projects.entry(project.id.clone()).or_insert(project);
            self.sessions
                .entry(session.id.clone())
                .or_default()
                .session
                .get_or_insert(session);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedSessionMetadataEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session: Option<SessionSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_unread_message_id: Option<String>,
    #[serde(default)]
    diffs: Vec<SessionDiffEvent>,
    #[serde(default)]
    system_messages: Vec<ChatMessage>,
    #[serde(default)]
    user_messages: Vec<ChatMessage>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl SessionRuntimeState {
    fn from_persisted(value: PersistedSessionRuntimeState) -> Self {
        let pending_approval = value.pending_approval.map(|mut request| {
            request.resolvable = false;
            request.allow_accept_for_session = false;
            request.reason = request.reason.or_else(|| {
                Some(
                    "审批请求已从持久化状态恢复，但原运行通道不可用，请重新发送消息继续。"
                        .to_string(),
                )
            });
            request
        });
        Self {
            current_turn_id: None,
            background_processes: Weak::new(),
            provider_session_ref: value.provider_session_ref,
            codex_provider_name: value.codex_provider_name,
            codex_model: value.codex_model,
            claude_provider_id: value.claude_provider_id,
            claude_model: value.claude_model,
            pending_approval,
            submitted_approval: None,
            last_resolved_approval_request_id: None,
            approval_tx: None,
            cancel_tx: None,
            execution_check_tx: None,
            steering_tx: None,
            turn_abort: None,
            turn_in_flight: false,
            interrupted: value.interrupted,
            interruption_reason: value.interruption_reason,
        }
    }

    fn to_persisted(&self) -> PersistedSessionRuntimeState {
        PersistedSessionRuntimeState {
            provider_session_ref: self.provider_session_ref.clone(),
            codex_provider_name: self.codex_provider_name.clone(),
            codex_model: self.codex_model.clone(),
            claude_provider_id: self.claude_provider_id.clone(),
            claude_model: self.claude_model.clone(),
            pending_approval: self.pending_approval.clone(),
            interrupted: self.interrupted,
            interruption_reason: self.interruption_reason.clone(),
        }
    }
}

fn provider_session_ref_chain_from_runtime(
    runtime: &HashMap<String, SessionRuntimeState>,
    session_id: &str,
) -> Vec<String> {
    let refs = runtime
        .iter()
        .filter_map(|(id, state)| {
            state
                .provider_session_ref
                .as_ref()
                .map(|session_ref| (id.clone(), session_ref.clone()))
        })
        .collect::<HashMap<_, _>>();
    provider_session_ref_chain_from_refs(&refs, session_id)
}

fn provider_session_ref_chain_from_refs(
    refs: &HashMap<String, String>,
    session_id: &str,
) -> Vec<String> {
    let mut chain = Vec::new();
    let mut visited = std::collections::HashSet::from([session_id.to_string()]);
    let mut current = session_id;
    while let Some(next) = refs.get(current) {
        if !visited.insert(next.clone()) {
            break;
        }
        chain.push(next.clone());
        current = next;
    }
    chain
}

#[derive(Clone)]
struct AggregatedListCache {
    checked_at: Instant,
    git_fingerprint: u64,
    provider_revisions: HashMap<AgentKind, Option<u64>>,
    projects: Vec<ProjectSummary>,
    sessions: Vec<SessionSummary>,
    project_sessions: HashMap<String, Vec<SessionSummary>>,
    projects_by_id: HashMap<String, ProjectSummary>,
    sessions_by_id: HashMap<String, SessionSummary>,
    native_titles: HashMap<String, String>,
}

#[derive(PartialEq, Eq)]
enum NativeArchiveRevision {
    Codex(Vec<(String, Option<String>)>),
    Pi(u64),
}

#[derive(PartialEq, Eq)]
struct NativeHistoryPosition {
    archive: NativeArchiveRevision,
    active_turn_id: Option<String>,
}

type NativeHistoryPoll = Arc<Mutex<Option<NativeHistoryPosition>>>;

pub struct AppState {
    pub(crate) workspace_agent: Arc<crate::workspace_agent::WorkspaceAgent>,
    pub(crate) agent_resources: crate::agent_resources::Store,
    projects: RwLock<HashMap<String, ProjectSummary>>,
    sessions: RwLock<HashMap<String, SessionSummary>>,
    session_title_overrides: RwLock<HashMap<String, String>>,
    unread_message_ids: RwLock<HashMap<String, String>>,
    messages: RwLock<HashMap<String, Arc<Vec<ChatMessage>>>>,
    native_history_polls: Mutex<HashMap<String, NativeHistoryPoll>>,
    native_title_catalog_revision: Mutex<Option<HashMap<AgentKind, Option<u64>>>>,
    session_diffs: RwLock<HashMap<String, Vec<SessionDiffEvent>>>,
    metadata_writes: Arc<MetadataWriteState>,
    client_message_results: RwLock<HashMap<(String, String), (ChatMessage, ChatMessage)>>,
    devices: RwLock<HashMap<String, PushDeviceRegistration>>,
    list_cache: Mutex<Option<AggregatedListCache>>,
    list_refresh_lock: Mutex<()>,
    runtime: Mutex<HashMap<String, SessionRuntimeState>>,
    pending_pi_ui: StdMutex<HashMap<(String, String), PendingPiExtensionUi>>,
    pi_extension_commands: StdMutex<HashMap<String, Vec<PiExtensionCommand>>>,
    event_tx: broadcast::Sender<SequencedSessionEvent>,
    event_stream: StdMutex<EventStreamState>,
    stream_snapshots: StreamSnapshotState,
    session_stream_shutdown: watch::Sender<bool>,
    providers: ProviderRegistry,
    settings: Arc<BridgeSettingsStore>,
    client_auth: ClientAuthStore,
    pub(crate) relay: Option<Arc<omni_relay_connector::Host>>,
    pub(crate) relay_owner_hash: Option<String>,
    pub(crate) desktop_access_hash: Option<String>,
    secret_store: SecretStore,
    push: PushService,
    session_domain: Arc<SessionDomainStore>,
    pub(crate) pi_plugins: crate::pi_plugin_store::PiPluginStore,
    pub(crate) runtime_plugins: Arc<crate::runtime_plugin::RuntimePluginStore>,
    pub(crate) acceptance: Arc<crate::acceptance::AcceptanceStore>,
    pub(crate) project_runtimes: Arc<crate::project_runtime::ProjectRuntimeStore>,
    pub(crate) agent_runtime_processes: Arc<crate::agent_runtime_plugins::RuntimeProcessManager>,
    pub(crate) desktop_gateway: crate::desktop_gateway::DesktopGateway,
    runtime_store_path: PathBuf,
    session_metadata_store_path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct SequencedSessionEvent {
    pub id: u64,
    pub event: SessionEvent,
}

struct EventStreamState {
    next_event_id: u64,
    log: VecDeque<SequencedSessionEvent>,
}

#[derive(Default)]
struct MetadataWriteState {
    lock: Arc<Mutex<()>>,
    generation: AtomicU64,
    persisted_generation: AtomicU64,
    worker_started: AtomicBool,
}

/// Coalesces streamed assistant text before it reaches the event log and the
/// domain store. Providers emit one snapshot per token chunk; projecting each
/// chunk rewrites the whole turn/session row, appends an AG-UI frame and
/// broadcasts a full turn snapshot. Trailing-edge coalescing bounds that cost
/// while keeping the first chunk immediate and every structural boundary
/// ordered after the text that preceded it.
#[derive(Default)]
struct StreamSnapshotState {
    slots: StdMutex<HashMap<String, StreamSnapshotSlot>>,
    notify: tokio::sync::Notify,
    worker_started: AtomicBool,
}

struct StreamSnapshotSlot {
    message_id: String,
    turn_id: Option<String>,
    pending: Option<String>,
    last_emitted: String,
    next_flush: tokio::time::Instant,
    last_touch: tokio::time::Instant,
}

pub enum EventReplay {
    Events(Vec<SequencedSessionEvent>),
    SyncRequired,
}

pub struct EventSubscription {
    pub receiver: broadcast::Receiver<SequencedSessionEvent>,
    pub replay: EventReplay,
    pub high_watermark: u64,
}

#[derive(Debug)]
pub enum MarkSessionReadError {
    NotFound(String),
    Persistence(String),
}

impl AppState {
    const LIST_CACHE_TTL: Duration = Duration::from_secs(5);
    const METADATA_FLUSH_INTERVAL: Duration = Duration::from_secs(5);
    const MAX_PERSISTED_DIFF_CHARS: usize = 200_000;
    const STALE_RUNNING_SESSION_DAYS: i64 = 7;
    const STREAM_SNAPSHOT_INTERVAL: Duration = Duration::from_millis(80);
    const STREAM_SNAPSHOT_IDLE_EVICTION: Duration = Duration::from_secs(300);

    /// Stable on-disk Pi transcript location for a bridge session.
    ///
    /// Pi owns the JSONL format; the bridge only allocates one isolated file
    /// per Omni session so subsequent prompts can reuse the same context.
    pub(crate) fn pi_session_path(&self, session_id: &str) -> PathBuf {
        let root = self
            .session_metadata_store_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("pi-sessions");
        root.join(format!("{session_id}.jsonl"))
    }

    #[allow(dead_code)]
    pub async fn new() -> Self {
        let settings_path = crate::bridge_settings::settings_path();
        let runtime_store_path = runtime_store_path();
        let session_metadata_store_path = session_metadata_store_path();
        Self::new_with_paths(
            settings_path,
            runtime_store_path,
            session_metadata_store_path,
        )
        .await
    }

    pub async fn new_strict() -> anyhow::Result<Self> {
        let settings_path = crate::bridge_settings::settings_path();
        let runtime_store_path = runtime_store_path();
        let session_metadata_store_path = session_metadata_store_path();
        Self::new_with_paths_strict(
            settings_path,
            runtime_store_path,
            session_metadata_store_path,
        )
        .await
    }

    #[allow(dead_code)]
    pub(crate) async fn new_with_paths(
        settings_path: PathBuf,
        runtime_store_path: PathBuf,
        session_metadata_store_path: PathBuf,
    ) -> Self {
        let (event_tx, _) = broadcast::channel(512);
        let persisted_runtime = load_persisted_runtime(&runtime_store_path).await;
        let mut persisted_metadata =
            load_persisted_session_metadata(&session_metadata_store_path).await;
        let session_domain = Arc::new(
            SessionDomainStore::open(&domain_store_path(&session_metadata_store_path))
                .expect("session domain store should open"),
        );
        persisted_metadata
            .restore_session_creations(&session_domain)
            .expect("session creations should restore");
        let runtime_plugins = Arc::new(crate::runtime_plugin::RuntimePluginStore::new(
            session_metadata_store_path.with_extension("acceptance"),
            crate::runtime_plugin::RuntimeConfig::from_env(),
        ));
        let settings = Arc::new(BridgeSettingsStore::load_from_path(settings_path).await);
        let state = Self {
            workspace_agent: Arc::new(
                crate::workspace_agent::WorkspaceAgent::open(
                    session_metadata_store_path.with_extension("workspace-agent.json"),
                )
                .expect("workspace agent store"),
            ),
            projects: RwLock::new(persisted_metadata.projects.clone()),
            sessions: RwLock::new(
                persisted_metadata
                    .sessions
                    .values()
                    .filter_map(|entry| entry.session.clone())
                    .map(|session| (session.id.clone(), session))
                    .collect(),
            ),
            session_title_overrides: RwLock::new(
                persisted_metadata
                    .sessions
                    .clone()
                    .into_iter()
                    .filter_map(|(session_id, entry)| {
                        entry
                            .title
                            .map(|title| title.trim().to_string())
                            .filter(|title| !title.is_empty())
                            .map(|title| (session_id, title))
                    })
                    .collect(),
            ),
            unread_message_ids: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .filter_map(|(session_id, entry)| {
                        entry
                            .last_unread_message_id
                            .as_ref()
                            .map(|message_id| (session_id.clone(), message_id.clone()))
                    })
                    .collect(),
            ),
            messages: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .filter_map(|(id, entry)| {
                        let mut messages = entry.user_messages.clone();
                        messages.extend(entry.system_messages.clone());
                        (!messages.is_empty()).then(|| (id.clone(), Arc::new(messages)))
                    })
                    .collect(),
            ),
            native_history_polls: Mutex::new(HashMap::new()),
            native_title_catalog_revision: Mutex::new(None),
            session_diffs: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .map(|(id, entry)| (id.clone(), entry.diffs.clone()))
                    .collect(),
            ),
            metadata_writes: Arc::new(MetadataWriteState::default()),
            client_message_results: RwLock::new(HashMap::new()),
            devices: RwLock::new(load_device_registrations()),
            list_cache: Mutex::new(None),
            list_refresh_lock: Mutex::new(()),
            runtime: Mutex::new(
                persisted_runtime
                    .into_iter()
                    .map(|(session_id, value)| {
                        (session_id, SessionRuntimeState::from_persisted(value))
                    })
                    .collect(),
            ),
            pending_pi_ui: StdMutex::new(HashMap::new()),
            pi_extension_commands: StdMutex::new(HashMap::new()),
            event_tx,
            event_stream: StdMutex::new(EventStreamState {
                next_event_id: 1,
                log: VecDeque::new(),
            }),
            session_stream_shutdown: watch::Sender::new(false),
            providers: ProviderRegistry::with_settings(Arc::clone(&settings)),
            settings,
            client_auth: ClientAuthStore::load().await,
            relay: None,
            relay_owner_hash: None,
            desktop_access_hash: None,
            secret_store: SecretStore::load().await,
            push: PushService::new(),
            session_domain,
            acceptance: Arc::new(crate::acceptance::AcceptanceStore::new(Arc::clone(
                &runtime_plugins,
            ))),
            project_runtimes: Arc::new(crate::project_runtime::ProjectRuntimeStore::new(
                &runtime_plugins,
            )),
            agent_runtime_processes: Arc::new(
                crate::agent_runtime_plugins::RuntimeProcessManager::new(),
            ),
            runtime_plugins,
            desktop_gateway: crate::desktop_gateway::DesktopGateway::default(),
            pi_plugins: crate::pi_plugin_store::PiPluginStore::new(pi_plugin_store_path(
                &session_metadata_store_path,
            )),
            runtime_store_path,
            session_metadata_store_path: session_metadata_store_path.clone(),
            stream_snapshots: StreamSnapshotState::default(),
            agent_resources: crate::agent_resources::Store::new(
                session_metadata_store_path.with_extension("agent-resources.json"),
            ),
        };
        state.ensure_domain_sessions().await;
        if let Err(error) = state.recover_domain_active_turns().await {
            debug_log!("[domain] failed to recover active turns: {error}");
        }
        state.interrupt_stale_running_sessions(Utc::now()).await;
        state
    }

    #[cfg(test)]
    pub(crate) async fn new_with_paths_and_providers(
        settings_path: PathBuf,
        runtime_store_path: PathBuf,
        session_metadata_store_path: PathBuf,
        providers: ProviderRegistry,
    ) -> Self {
        let (event_tx, _) = broadcast::channel(512);
        let persisted_runtime = load_persisted_runtime(&runtime_store_path).await;
        let mut persisted_metadata =
            load_persisted_session_metadata(&session_metadata_store_path).await;
        let session_domain = Arc::new(
            SessionDomainStore::open(&domain_store_path(&session_metadata_store_path))
                .expect("session domain store should open"),
        );
        persisted_metadata
            .restore_session_creations(&session_domain)
            .expect("session creations should restore");
        let runtime_plugins = Arc::new(crate::runtime_plugin::RuntimePluginStore::new(
            session_metadata_store_path.with_extension("acceptance"),
            crate::runtime_plugin::RuntimeConfig::from_env(),
        ));
        let state = Self {
            workspace_agent: Arc::new(
                crate::workspace_agent::WorkspaceAgent::open(
                    session_metadata_store_path.with_extension("workspace-agent.json"),
                )
                .expect("workspace agent store"),
            ),
            projects: RwLock::new(persisted_metadata.projects.clone()),
            sessions: RwLock::new(
                persisted_metadata
                    .sessions
                    .values()
                    .filter_map(|entry| entry.session.clone())
                    .map(|session| (session.id.clone(), session))
                    .collect(),
            ),
            session_title_overrides: RwLock::new(
                persisted_metadata
                    .sessions
                    .clone()
                    .into_iter()
                    .filter_map(|(session_id, entry)| {
                        entry
                            .title
                            .map(|title| title.trim().to_string())
                            .filter(|title| !title.is_empty())
                            .map(|title| (session_id, title))
                    })
                    .collect(),
            ),
            unread_message_ids: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .filter_map(|(session_id, entry)| {
                        entry
                            .last_unread_message_id
                            .as_ref()
                            .map(|message_id| (session_id.clone(), message_id.clone()))
                    })
                    .collect(),
            ),
            messages: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .filter_map(|(id, entry)| {
                        let mut messages = entry.user_messages.clone();
                        messages.extend(entry.system_messages.clone());
                        (!messages.is_empty()).then(|| (id.clone(), Arc::new(messages)))
                    })
                    .collect(),
            ),
            native_history_polls: Mutex::new(HashMap::new()),
            native_title_catalog_revision: Mutex::new(None),
            session_diffs: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .map(|(id, entry)| (id.clone(), entry.diffs.clone()))
                    .collect(),
            ),
            metadata_writes: Arc::new(MetadataWriteState::default()),
            client_message_results: RwLock::new(HashMap::new()),
            devices: RwLock::new(load_device_registrations()),
            list_cache: Mutex::new(None),
            list_refresh_lock: Mutex::new(()),
            runtime: Mutex::new(
                persisted_runtime
                    .into_iter()
                    .map(|(session_id, value)| {
                        (session_id, SessionRuntimeState::from_persisted(value))
                    })
                    .collect(),
            ),
            pending_pi_ui: StdMutex::new(HashMap::new()),
            pi_extension_commands: StdMutex::new(HashMap::new()),
            event_tx,
            event_stream: StdMutex::new(EventStreamState {
                next_event_id: 1,
                log: VecDeque::new(),
            }),
            session_stream_shutdown: watch::Sender::new(false),
            providers,
            settings: Arc::new(BridgeSettingsStore::load_from_path(settings_path).await),
            client_auth: ClientAuthStore::load().await,
            relay: None,
            relay_owner_hash: None,
            desktop_access_hash: None,
            secret_store: SecretStore::load().await,
            push: PushService::new(),
            session_domain,
            acceptance: Arc::new(crate::acceptance::AcceptanceStore::new(Arc::clone(
                &runtime_plugins,
            ))),
            project_runtimes: Arc::new(crate::project_runtime::ProjectRuntimeStore::new(
                &runtime_plugins,
            )),
            agent_runtime_processes: Arc::new(
                crate::agent_runtime_plugins::RuntimeProcessManager::new(),
            ),
            runtime_plugins,
            desktop_gateway: crate::desktop_gateway::DesktopGateway::default(),
            pi_plugins: crate::pi_plugin_store::PiPluginStore::new(pi_plugin_store_path(
                &session_metadata_store_path,
            )),
            runtime_store_path,
            session_metadata_store_path: session_metadata_store_path.clone(),
            stream_snapshots: StreamSnapshotState::default(),
            agent_resources: crate::agent_resources::Store::new(
                session_metadata_store_path.with_extension("agent-resources.json"),
            ),
        };
        state.ensure_domain_sessions().await;
        if let Err(error) = state.recover_domain_active_turns().await {
            debug_log!("[domain] failed to recover active turns: {error}");
        }
        state.interrupt_stale_running_sessions(Utc::now()).await;
        state
    }

    pub(crate) async fn new_with_paths_strict(
        settings_path: PathBuf,
        runtime_store_path: PathBuf,
        session_metadata_store_path: PathBuf,
    ) -> anyhow::Result<Self> {
        let (event_tx, _) = broadcast::channel(512);
        let persisted_runtime = load_persisted_runtime(&runtime_store_path).await;
        let mut persisted_metadata =
            load_persisted_session_metadata(&session_metadata_store_path).await;
        let session_domain = Arc::new(
            SessionDomainStore::open(&domain_store_path(&session_metadata_store_path))
                .map_err(anyhow::Error::msg)?,
        );
        persisted_metadata
            .restore_session_creations(&session_domain)
            .map_err(anyhow::Error::msg)?;
        let runtime_plugins = Arc::new(crate::runtime_plugin::RuntimePluginStore::new(
            session_metadata_store_path.with_extension("acceptance"),
            crate::runtime_plugin::RuntimeConfig::from_env(),
        ));
        let settings = Arc::new(BridgeSettingsStore::load_from_path_strict(settings_path).await?);
        let state = Self {
            workspace_agent: Arc::new(
                crate::workspace_agent::WorkspaceAgent::open(
                    session_metadata_store_path.with_extension("workspace-agent.json"),
                )
                .map_err(anyhow::Error::msg)?,
            ),
            projects: RwLock::new(persisted_metadata.projects.clone()),
            sessions: RwLock::new(
                persisted_metadata
                    .sessions
                    .values()
                    .filter_map(|entry| entry.session.clone())
                    .map(|session| (session.id.clone(), session))
                    .collect(),
            ),
            session_title_overrides: RwLock::new(
                persisted_metadata
                    .sessions
                    .clone()
                    .into_iter()
                    .filter_map(|(session_id, entry)| {
                        entry
                            .title
                            .map(|title| title.trim().to_string())
                            .filter(|title| !title.is_empty())
                            .map(|title| (session_id, title))
                    })
                    .collect(),
            ),
            unread_message_ids: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .filter_map(|(session_id, entry)| {
                        entry
                            .last_unread_message_id
                            .as_ref()
                            .map(|message_id| (session_id.clone(), message_id.clone()))
                    })
                    .collect(),
            ),
            messages: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .filter_map(|(id, entry)| {
                        let mut messages = entry.user_messages.clone();
                        messages.extend(entry.system_messages.clone());
                        (!messages.is_empty()).then(|| (id.clone(), Arc::new(messages)))
                    })
                    .collect(),
            ),
            native_history_polls: Mutex::new(HashMap::new()),
            native_title_catalog_revision: Mutex::new(None),
            session_diffs: RwLock::new(
                persisted_metadata
                    .sessions
                    .iter()
                    .map(|(id, entry)| (id.clone(), entry.diffs.clone()))
                    .collect(),
            ),
            metadata_writes: Arc::new(MetadataWriteState::default()),
            client_message_results: RwLock::new(HashMap::new()),
            devices: RwLock::new(load_device_registrations()),
            list_cache: Mutex::new(None),
            list_refresh_lock: Mutex::new(()),
            runtime: Mutex::new(
                persisted_runtime
                    .into_iter()
                    .map(|(session_id, value)| {
                        (session_id, SessionRuntimeState::from_persisted(value))
                    })
                    .collect(),
            ),
            pending_pi_ui: StdMutex::new(HashMap::new()),
            pi_extension_commands: StdMutex::new(HashMap::new()),
            event_tx,
            event_stream: StdMutex::new(EventStreamState {
                next_event_id: 1,
                log: VecDeque::new(),
            }),
            session_stream_shutdown: watch::Sender::new(false),
            providers: ProviderRegistry::with_settings(Arc::clone(&settings)),
            settings,
            client_auth: ClientAuthStore::load().await,
            relay: None,
            relay_owner_hash: None,
            desktop_access_hash: None,
            secret_store: SecretStore::load().await,
            push: PushService::new(),
            session_domain,
            acceptance: Arc::new(crate::acceptance::AcceptanceStore::new(Arc::clone(
                &runtime_plugins,
            ))),
            project_runtimes: Arc::new(crate::project_runtime::ProjectRuntimeStore::new(
                &runtime_plugins,
            )),
            agent_runtime_processes: Arc::new(
                crate::agent_runtime_plugins::RuntimeProcessManager::new(),
            ),
            runtime_plugins,
            desktop_gateway: crate::desktop_gateway::DesktopGateway::default(),
            pi_plugins: crate::pi_plugin_store::PiPluginStore::new(pi_plugin_store_path(
                &session_metadata_store_path,
            )),
            runtime_store_path,
            session_metadata_store_path: session_metadata_store_path.clone(),
            stream_snapshots: StreamSnapshotState::default(),
            agent_resources: crate::agent_resources::Store::new(
                session_metadata_store_path.with_extension("agent-resources.json"),
            ),
        };
        state.ensure_domain_sessions().await;
        state
            .recover_domain_active_turns()
            .await
            .map_err(anyhow::Error::msg)?;
        state.interrupt_stale_running_sessions(Utc::now()).await;
        Ok(state)
    }

    pub async fn is_runtime_client_id_allowed(&self, client_id: &str) -> bool {
        if client_id == omni_relay_connector::UPSTREAM_CLIENT_ID {
            return self.relay.as_ref().is_some_and(|relay| relay.enabled());
        }
        self.client_auth.has_approved_client_id(client_id).await
    }

    async fn ensure_domain_sessions(&self) {
        let sessions = self
            .sessions
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        if let Err(error) = self.session_domain.sync_session_summaries(&sessions) {
            debug_log!("[domain] failed to synchronize sessions: {error}");
        }
    }

    async fn recover_domain_active_turns(&self) -> Result<(), String> {
        let interrupted = self
            .session_domain
            .interrupt_active_turns()?
            .into_iter()
            .collect::<HashSet<_>>();
        self.reconcile_unconfirmed_codex_turns(None).await?;
        self.reconcile_unconfirmed_opencode_turns(None).await?;
        let legacy_active_session_ids = self
            .sessions
            .read()
            .await
            .values()
            .filter(|session| {
                matches!(
                    session.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::Waiting
                ) || session.pending_approval.is_some()
            })
            .map(|session| session.id.clone())
            .collect::<Vec<_>>();
        for session_id in legacy_active_session_ids {
            let Some(domain_state) = self.session_domain.session_state(&session_id)? else {
                continue;
            };
            if domain_state.session.active_turn_id.is_some() {
                continue;
            }
            let recovered_status = if interrupted.contains(&session_id) {
                SessionStatus::Interrupted
            } else {
                match domain_state.session.status {
                    DomainSessionStatus::Idle => SessionStatus::Idle,
                    DomainSessionStatus::Interrupted => SessionStatus::Interrupted,
                    DomainSessionStatus::Failed => SessionStatus::Failed,
                    DomainSessionStatus::Running | DomainSessionStatus::AwaitingApproval => {
                        continue;
                    }
                }
            };
            let was_interrupted = matches!(recovered_status, SessionStatus::Interrupted);
            let summary = {
                let mut sessions = self.sessions.write().await;
                let Some(session) = sessions.get_mut(&session_id) else {
                    continue;
                };
                session.status = recovered_status;
                session.pending_approval = None;
                session.last_message_preview = domain_state.session.last_message_preview;
                session.updated_at = Utc::now();
                session.clone()
            };
            self.update_runtime_state(&session_id, |runtime| {
                runtime.interrupted = was_interrupted;
                runtime.interruption_reason =
                    was_interrupted.then(|| "bridge_restart_recovery".to_string());
                runtime.turn_in_flight = false;
                runtime.turn_abort = None;
                runtime.cancel_tx = None;
                runtime.approval_tx = None;
                runtime.pending_approval = None;
            })
            .await;
            if was_interrupted {
                debug_log!(
                    "[domain] recovered interrupted turn session={session_id} reason=bridge_restart_recovery"
                );
            }
            self.persist_canonical_session(&summary).await?;
            self.publish_event(SessionEvent::SessionSnapshot(summary));
            if was_interrupted {
                self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
                    session_id: session_id.clone(),
                    status: SessionStatus::Interrupted,
                    error_message: Some(
                        "bridge_restart_recovery: bridge 在本轮完成前重启或连接中断".to_string(),
                    ),
                }));
            }
        }
        self.invalidate_list_cache().await;
        Ok(())
    }

    async fn reconcile_unconfirmed_codex_turns(
        &self,
        session_id: Option<&str>,
    ) -> Result<(), String> {
        let mut candidates = self.session_domain.unconfirmed_native_turns(session_id)?;
        if candidates.is_empty() {
            return Ok(());
        }
        {
            let runtime = self.runtime.lock().await;
            candidates.retain(|candidate| {
                runtime.get(&candidate.session_id).is_none_or(|entry| {
                    entry.current_turn_id.as_ref() != Some(&candidate.turn_id)
                        || !entry.turn_in_flight
                })
            });
        }
        if candidates.is_empty() {
            return Ok(());
        }
        let archive =
            tokio::task::spawn_blocking(crate::session_store::load_session_catalog_summary)
                .await
                .map_err(|error| error.to_string())?;
        let home = crate::adapter::codex_home_dir();
        for candidate in candidates {
            // A coordinated writer check may hold a home-wide lock. Commit
            // each result before checking another thread in the same home.
            let outcome = if let Some(path) = archive.session_files.get(&candidate.thread_id) {
                let path = path.clone();
                let home = home.clone();
                let thread_id = candidate.thread_id.clone();
                let native_turn_id = candidate.native_turn_id.clone();
                let client_message_id = candidate.client_message_id.clone();
                tokio::task::spawn_blocking(move || {
                    crate::session_store::reconcile_codex_handoff(
                        &home,
                        &path,
                        &thread_id,
                        native_turn_id.as_deref(),
                        client_message_id.as_deref(),
                    )
                })
                .await
                .map_err(|error| error.to_string())?
            } else {
                None
            };
            let session = candidate.session_id;
            let turn = candidate.turn_id;
            if self.session_domain.active_turn_id(&session)?.as_deref() != Some(&turn) {
                continue;
            }
            if let Some((native_turn_id, outcome, _writer_guard)) = outcome {
                if candidate.native_turn_id.is_none() {
                    self.session_domain.bind_native_turn(
                        &session,
                        &turn,
                        &candidate.thread_id,
                        &native_turn_id,
                    )?;
                }
                self.session_domain.project_agent_event(
                    &session,
                    &turn,
                    AgentProjection::RecoveredCodexOutcome {
                        status: outcome.status,
                        final_text: outcome.final_text,
                        error: outcome.error,
                    },
                )?;
                continue;
            }
            let is_unknown = self
                .session_domain
                .event_snapshot(&session, Some(&turn))?
                .and_then(|(_, turn)| turn)
                .and_then(|turn| turn.execution)
                .is_some_and(|execution| {
                    execution.phase == crate::execution_health::ExecutionPhase::Unconfirmed
                });
            if !is_unknown
                && let Err(error) = self.session_domain.project_agent_event(
                    &session,
                    &turn,
                    AgentProjection::ExecutionCheck {
                        phase: Some(crate::execution_health::ExecutionPhase::Unconfirmed),
                        checking: false,
                        error: Some(
                            "The execution tool closed before its outcome could be saved".into(),
                        ),
                    },
                )
                && self.session_domain.active_turn_id(&session)?.as_deref() == Some(&turn)
            {
                return Err(error);
            }
        }
        Ok(())
    }

    async fn reconcile_unconfirmed_opencode_turns(
        &self,
        session_id: Option<&str>,
    ) -> Result<(), String> {
        let mut candidates = self.session_domain.unconfirmed_opencode_turns(session_id)?;
        {
            let runtime = self.runtime.lock().await;
            candidates.retain(|candidate| {
                runtime.get(&candidate.session_id).is_none_or(|entry| {
                    entry.current_turn_id.as_ref() != Some(&candidate.turn_id)
                        || !entry.turn_in_flight
                })
            });
        }
        if candidates.is_empty() {
            return Ok(());
        }
        let observed = tokio::task::spawn_blocking(move || {
            candidates
                .into_iter()
                .map(|candidate| {
                    let outcome = crate::adapter::opencode_handoff_outcome(
                        &candidate.database_path,
                        &candidate.runtime_session_id,
                        &candidate.input_id,
                    );
                    (candidate, outcome)
                })
                .collect::<Vec<_>>()
        })
        .await
        .map_err(|error| error.to_string())?;
        for (candidate, outcome) in observed {
            let session = &candidate.session_id;
            let turn = &candidate.turn_id;
            let (outcome, tools) = match outcome {
                Ok(OpenCodeTurnReply::Completed { text, tools }) => (Ok(text), tools),
                Ok(OpenCodeTurnReply::Failed { reason, tools }) => (Err(reason), tools),
                pending => {
                    if let Err(error) = pending {
                        debug_log!("[opencode] unable to read history for {session}: {error}");
                    }
                    let is_unknown = self
                        .session_domain
                        .event_snapshot(session, Some(turn))?
                        .and_then(|(_, turn)| turn)
                        .and_then(|turn| turn.execution)
                        .is_some_and(|execution| {
                            execution.phase == crate::execution_health::ExecutionPhase::Unconfirmed
                        });
                    if !is_unknown
                        && self.session_domain.active_turn_id(session)?.as_deref() == Some(turn)
                        && let Err(error) = self.session_domain.project_agent_event(
                            session,
                            turn,
                            AgentProjection::ExecutionCheck {
                                phase: Some(crate::execution_health::ExecutionPhase::Unconfirmed),
                                checking: false,
                                error: Some(
                                    "OpenCode closed before its outcome could be saved".into(),
                                ),
                            },
                        )
                        && self.session_domain.active_turn_id(session)?.as_deref() == Some(turn)
                    {
                        return Err(error);
                    }
                    continue;
                }
            };
            self.session_domain.project_agent_event(
                session,
                turn,
                AgentProjection::RecoveredOpenCodeOutcome {
                    reply_id: candidate.reply_id,
                    activities: provider_activity_updates(
                        session,
                        turn,
                        crate::adapter::opencode_tool_activities(tools),
                    ),
                    outcome,
                },
            )?;
        }
        Ok(())
    }

    async fn refresh_codex_terminal_activity(
        &self,
        session_id: Option<&str>,
    ) -> Result<(), String> {
        let candidates = self.session_domain.codex_terminal_checks(session_id)?;
        if candidates.is_empty() {
            return Ok(());
        }
        let sessions = {
            let runtime = self.runtime.lock().await;
            candidates
                .into_iter()
                .filter(|session_id| {
                    runtime
                        .get(session_id)
                        .is_none_or(|entry| !entry.turn_in_flight)
                })
                .map(|session_id| {
                    let thread_id = runtime
                        .get(&session_id)
                        .and_then(|entry| entry.provider_session_ref.clone())
                        .unwrap_or_else(|| session_id.clone());
                    (session_id, thread_id)
                })
                .collect::<Vec<_>>()
        };
        let observed = tokio::task::spawn_blocking(move || {
            let mut archive = None;
            let home = crate::adapter::codex_home_dir();
            sessions
                .into_iter()
                .filter_map(|(session_id, thread_id)| {
                    let writer = crate::session_store::codex_writer_state(&home, &thread_id);
                    // On lock-aware Codex versions a verified free lock also
                    // covers a killed terminal that never wrote its final event.
                    let busy = writer.or_else(|| {
                        archive
                            .get_or_insert_with(crate::session_store::load_session_catalog_summary)
                            .session_files
                            .get(&thread_id)
                            .and_then(|path| {
                                if crate::session_store::codex_idle_writer_guard(
                                    &home, path, &thread_id,
                                )
                                .is_some()
                                {
                                    Some(false)
                                } else {
                                    crate::session_store::codex_terminal_busy(path, &thread_id)
                                }
                            })
                    });
                    busy.map(|busy| (session_id, busy))
                })
                .collect::<Vec<_>>()
        })
        .await
        .map_err(|error| error.to_string())?;
        for (session_id, busy) in observed {
            self.session_domain.set_terminal_busy(&session_id, busy)?;
        }
        Ok(())
    }

    pub async fn client_token_matches(&self, client_id: &str, token: &str) -> bool {
        if client_id == omni_relay_connector::UPSTREAM_CLIENT_ID {
            return self
                .relay
                .as_ref()
                .is_some_and(|relay| relay.authenticates(token));
        }
        self.client_auth.token_matches(client_id, token).await
    }

    pub async fn request_client_auth(
        &self,
        input: ClientAuthRequestInput,
    ) -> Result<ClientAuthRecord, String> {
        let client_id = input.client_id.trim();
        if client_id.is_empty() {
            return Err("client_id is required".to_string());
        }

        let now = Utc::now();
        let record = ClientAuthRecord {
            device_kind: input
                .device_kind
                .filter(|kind| matches!(kind.as_str(), "phone" | "tablet" | "laptop" | "desktop")),
            request_id: Uuid::new_v4().to_string(),
            client_id: client_id.to_string(),
            device_name: input
                .device_name
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            status: ClientAuthStatus::Pending,
            token: None,
            created_at: now,
            updated_at: now,
        };
        self.client_auth
            .upsert(record)
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn get_client_auth_request(&self, request_id: &str) -> Option<ClientAuthRecord> {
        self.client_auth.get(request_id).await
    }

    pub async fn withdraw_client_auth_request(
        &self,
        request_id: &str,
    ) -> anyhow::Result<ClientAuthRecord> {
        self.client_auth.withdraw(request_id).await
    }

    #[cfg(test)]
    pub(crate) async fn clear_push_devices_for_test(&self) {
        self.devices.write().await.clear();
    }

    #[cfg(test)]
    pub(crate) async fn set_client_auth_path_for_test(&mut self, path: PathBuf) {
        self.client_auth = ClientAuthStore::load_from_path(path).await;
    }

    #[cfg(test)]
    pub async fn approve_client_auth_for_test(
        &self,
        request_id: &str,
    ) -> Result<ClientAuthRecord, String> {
        self.client_auth
            .approve(request_id)
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn bridge_settings(&self) -> BridgeSettings {
        self.settings.get().await
    }

    pub(crate) async fn agent_runtime_settings(&self) -> BridgeSettings {
        let mut settings = self.bridge_settings().await;
        crate::agent_runtime_plugins::merge_acp_servers(&mut settings);
        settings
    }

    pub(crate) async fn native_agent_launch(
        &self,
        kind: AgentKind,
    ) -> anyhow::Result<Option<crate::agent_runtime_plugins::NativeLaunch>> {
        crate::agent_runtime_plugins::native_launch(&self.settings.get().await, kind)
    }

    pub(crate) async fn native_agent_launch_for_session(
        &self,
        kind: AgentKind,
        session_id: Option<&str>,
    ) -> anyhow::Result<Option<crate::agent_runtime_plugins::NativeLaunch>> {
        if let Some(session_id) = session_id
            && let Some(id) = self
                .session_domain
                .runtime_plugin_id(session_id)
                .map_err(anyhow::Error::msg)?
        {
            let settings = self.settings.get().await;
            if crate::agent_runtime_plugins::adapter_plugin_enabled(&settings, &id) {
                return Ok(crate::agent_runtime_plugins::native_cli_for_adapter(kind));
            }
            return crate::agent_runtime_plugins::launch_for_plugin(&settings, &id, kind).map(Some);
        }
        let settings = self.settings.get().await;
        if let Some(id) = crate::agent_runtime_plugins::native_id(kind)
            && crate::agent_runtime_plugins::adapter_plugin_enabled(&settings, id)
        {
            return Ok(crate::agent_runtime_plugins::native_cli_for_adapter(kind));
        }
        crate::agent_runtime_plugins::native_launch(&settings, kind)
    }

    pub(crate) fn session_runtime_plugin_id(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, String> {
        self.session_domain.runtime_plugin_id(session_id)
    }

    pub(crate) async fn acquire_agent_runtime_process(
        &self,
        session_id: &str,
        kind: AgentKind,
    ) -> crate::agent_runtime_plugins::RuntimeProcessLease {
        self.acquire_agent_runtime_process_until(session_id, kind, std::future::pending())
            .await
            .expect("a pending cancellation future never completes")
    }

    pub(crate) async fn acquire_agent_runtime_process_until<F>(
        &self,
        session_id: &str,
        kind: AgentKind,
        cancel: F,
    ) -> Option<crate::agent_runtime_plugins::RuntimeProcessLease>
    where
        F: std::future::Future<Output = ()>,
    {
        let settings = self.settings.get().await;
        let session_plugin_id = self
            .session_domain
            .runtime_plugin_id(session_id)
            .ok()
            .flatten();
        let id =
            crate::agent_runtime_plugins::policy_id_for_session(kind, session_plugin_id.as_deref());
        let policy = crate::agent_runtime_plugins::policy_for(&settings, &id);
        self.agent_runtime_processes
            .acquire_until(id, policy, cancel)
            .await
    }

    pub async fn update_bridge_settings(
        &self,
        input: crate::bridge_settings::BridgeSettingsInput,
    ) -> Result<BridgeSettings, String> {
        if let Some(ref servers) = input.acp_servers {
            crate::bridge_settings::validate_acp_servers(servers)?;
        }
        if let Some(ref policy) = input.agent_runtime_policy {
            crate::bridge_settings::validate_agent_runtime_policy(policy)?;
        }
        if let Some(ref overrides) = input.agent_runtime_policy_overrides {
            for (id, policy) in overrides {
                if id.trim().is_empty() {
                    return Err("agent runtime policy override id must not be empty".into());
                }
                crate::bridge_settings::validate_agent_runtime_policy(policy)?;
            }
        }

        let settings = self
            .settings
            .try_update(|settings| {
                if let Some(mut model_providers) = input.model_providers {
                    crate::bridge_settings::merge_redacted_model_provider_keys(
                        &mut model_providers,
                        &settings.model_providers,
                    );
                    crate::bridge_settings::validate_model_provider_update(
                        &model_providers,
                        &settings.model_providers,
                    )
                    .map_err(anyhow::Error::msg)?;
                    settings.model_providers = model_providers;
                }
                if let Some(mut ai_approval) = input.ai_approval {
                    crate::bridge_settings::merge_redacted_ai_approval_key(
                        &mut ai_approval,
                        &settings.ai_approval,
                        &settings.model_providers,
                    );
                    settings.ai_approval = ai_approval;
                }
                if let Some(mut acp_servers) = input.acp_servers {
                    crate::bridge_settings::merge_redacted_acp_server_secrets(
                        &mut acp_servers,
                        &settings.acp_servers,
                    );
                    settings.acp_servers = acp_servers;
                }
                if let Some(agent_runtime_policy) = input.agent_runtime_policy {
                    settings.agent_runtime_policy = agent_runtime_policy;
                }
                if let Some(agent_runtime_policy_overrides) = input.agent_runtime_policy_overrides {
                    settings.agent_runtime_policy_overrides = agent_runtime_policy_overrides;
                }
                Ok(())
            })
            .await
            .map_err(|error| error.to_string())?;
        self.agent_runtime_processes.refresh_limits(&settings);
        Ok(settings)
    }

    pub fn settings_store(&self) -> &BridgeSettingsStore {
        &self.settings
    }

    pub async fn update_ai_approval_prompt(&self, prompt: String) -> Result<String, String> {
        let saved_prompt = prompt.trim().to_string();
        let result = saved_prompt.clone();
        self.settings
            .update(|settings| settings.ai_approval.prompt = saved_prompt)
            .await
            .map_err(|error| error.to_string())?;
        Ok(result)
    }

    pub async fn project_ai_approval_settings(
        &self,
        project_id: &str,
    ) -> Result<crate::bridge_settings::ProjectAiApprovalSettings, String> {
        let project = self
            .find_project(project_id)
            .await
            .ok_or_else(|| format!("unknown project: {project_id}"))?;
        Ok(self
            .settings
            .get()
            .await
            .project_ai_approval
            .get(&project.root_path)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn update_project_ai_approval_settings(
        &self,
        project_id: &str,
        input: crate::bridge_settings::ProjectAiApprovalInput,
    ) -> Result<crate::bridge_settings::ProjectAiApprovalSettings, String> {
        let project = self
            .find_project(project_id)
            .await
            .ok_or_else(|| format!("unknown project: {project_id}"))?;
        let project_root = project.root_path;
        let lookup_root = project_root.clone();
        let updated = self
            .settings
            .update(|settings| {
                let project_settings = settings
                    .project_ai_approval
                    .entry(project_root)
                    .or_default();
                project_settings.prompt = input.prompt;
            })
            .await
            .map_err(|error| error.to_string())?;
        Ok(updated
            .project_ai_approval
            .get(&lookup_root)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn remember_ai_approval_rule(
        &self,
        project_root: &std::path::Path,
        command: &str,
    ) -> Result<(), String> {
        let project_root = project_root.to_string_lossy().to_string();
        let command = command.trim().to_string();
        if command.is_empty() {
            return Ok(());
        }
        self.settings
            .update(|settings| {
                let project = settings
                    .project_ai_approval
                    .entry(project_root)
                    .or_default();
                let rule = always_allow_prompt_rule(&command);
                if !project.prompt.lines().any(|line| line.trim() == rule) {
                    if !project.prompt.trim().is_empty() {
                        project.prompt.push_str("\n\n");
                    }
                    project.prompt.push_str(&rule);
                }
            })
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub fn secret_store(&self) -> &SecretStore {
        &self.secret_store
    }

    pub(crate) async fn workspace_agent_participated_sessions(
        &self,
    ) -> std::collections::HashSet<String> {
        let mut ids: std::collections::HashSet<String> =
            self.sessions.read().await.keys().cloned().collect();
        ids.extend(self.runtime.lock().await.keys().cloned());
        ids
    }

    pub(crate) async fn workspace_agent_message_revision(
        &self,
        session: &SessionSummary,
    ) -> Option<String> {
        if session.agent == AgentKind::Pi
            && let Some(value) =
                crate::session_store::file_fingerprint(&self.pi_session_path(&session.id))
        {
            return Some(format!("pi:{value}"));
        }
        let provider = self.provider_for_agent(session.agent)?;
        let mut ids = vec![session.id.clone()];
        ids.extend(self.provider_session_ref_chain(&session.id).await);
        let mut revisions = Vec::new();
        for id in ids {
            revisions.push((id.clone(), provider.message_revision(&id).await?));
        }
        serde_json::to_string(&revisions).ok()
    }

    pub async fn list_projects(&self) -> Vec<ProjectSummary> {
        self.ensure_list_cache().await.projects
    }

    async fn interrupt_stale_running_sessions(&self, now: DateTime<Utc>) -> usize {
        let cutoff = now - chrono::TimeDelta::days(Self::STALE_RUNNING_SESSION_DAYS);
        let stale_session_ids = self
            .ensure_list_cache()
            .await
            .sessions
            .into_iter()
            .filter(|session| {
                matches!(session.status, SessionStatus::Running) && session.updated_at < cutoff
            })
            .map(|session| session.id)
            .collect::<Vec<_>>();
        if stale_session_ids.is_empty() {
            return 0;
        }

        let snapshot = {
            let mut runtime = self.runtime.lock().await;
            for session_id in &stale_session_ids {
                let entry = runtime
                    .entry(session_id.clone())
                    .or_insert_with(SessionRuntimeState::default);
                entry.interrupted = true;
                entry.turn_in_flight = false;
                entry.turn_abort = None;
                entry.cancel_tx = None;
                entry.approval_tx = None;
                entry.pending_approval = None;
            }
            runtime
                .iter()
                .map(|(session_id, state)| (session_id.clone(), state.to_persisted()))
                .collect::<HashMap<_, _>>()
        };
        if let Err(error) = write_persisted_runtime(&self.runtime_store_path, &snapshot).await {
            eprintln!(
                "failed to persist stale session interruption state at {}: {error}",
                self.runtime_store_path.display()
            );
        }
        self.invalidate_list_cache().await;
        debug_log!(
            "[startup] interrupted {} session(s) still running after more than {} days",
            stale_session_ids.len(),
            Self::STALE_RUNNING_SESSION_DAYS
        );
        stale_session_ids.len()
    }

    pub async fn list_sessions(&self) -> Vec<SessionSummary> {
        let cache = self.ensure_list_cache().await;
        let mut sessions = self
            .with_runtime_approvals(
                self.overlay_session_titles(cache.sessions, &cache.native_titles)
                    .await,
            )
            .await;
        self.annotate_codex_profiles(&mut sessions);
        sessions.retain(|session| self.accepted_requirement_session(&session.id));
        sessions
    }

    pub fn codex_profile_summaries(&self) -> Vec<ProfileSummary> {
        crate::session_store::codex_profile_summaries()
    }

    fn accepted_requirement_session(&self, id: &str) -> bool {
        !crate::models::is_workspace_requirement_session_id(id)
            || self.session_domain.has_turns(id).unwrap_or(true)
    }

    pub(crate) fn app_created_sessions(&self) -> Result<HashSet<String>, String> {
        self.session_domain.app_created_sessions()
    }

    pub async fn list_codex_session_summaries(
        &self,
        project_id: Option<&str>,
    ) -> Result<Vec<SessionSummary>, String> {
        self.list_domain_session_summaries(project_id).await
    }

    fn annotate_codex_profiles(&self, sessions: &mut [SessionSummary]) {
        if !sessions
            .iter()
            .any(|session| session.agent == AgentKind::Codex && session.profile_id.is_none())
        {
            return;
        }
        let profile_by_session = crate::session_store::codex_session_profiles();
        for session in sessions {
            if session.agent != AgentKind::Codex || session.profile_id.is_some() {
                continue;
            }
            if let Some((id, name)) = profile_by_session.get(&session.id).cloned() {
                session.profile_id = Some(id);
                session.profile_name = Some(name);
            }
        }
    }

    pub async fn list_project_sessions(&self, project_id: &str) -> Option<Vec<SessionSummary>> {
        let cache = self.ensure_list_cache().await;
        let mut items = cache
            .project_sessions
            .get(project_id)
            .cloned()
            .unwrap_or_default();
        if items.is_empty() {
            let project_exists = cache.projects_by_id.contains_key(project_id);
            if !project_exists {
                return None;
            }
        }
        items.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        let items = self
            .overlay_session_titles(items, &cache.native_titles)
            .await;
        let mut items = self.with_runtime_approvals(items).await;
        self.annotate_codex_profiles(&mut items);
        Some(items)
    }

    async fn with_runtime_approvals(
        &self,
        mut sessions: Vec<SessionSummary>,
    ) -> Vec<SessionSummary> {
        let local_session_ids = self
            .sessions
            .read()
            .await
            .keys()
            .cloned()
            .collect::<HashSet<_>>();
        let runtime = self.runtime.lock().await;
        for session in &mut sessions {
            Self::apply_runtime_overlay(
                session,
                runtime.get(&session.id),
                local_session_ids.contains(&session.id),
            );
        }
        sessions
    }

    async fn with_runtime_approval(&self, mut session: SessionSummary) -> SessionSummary {
        session.title = self
            .display_session_title(
                &session.id,
                &session.project_id,
                session.agent,
                &session.title,
                None,
            )
            .await;
        let is_local_session = self.sessions.read().await.contains_key(&session.id);
        let runtime = self.runtime.lock().await;
        let session_id = session.id.clone();
        Self::apply_runtime_overlay(&mut session, runtime.get(&session_id), is_local_session);
        session
    }

    async fn overlay_session_titles(
        &self,
        mut sessions: Vec<SessionSummary>,
        native_titles: &HashMap<String, String>,
    ) -> Vec<SessionSummary> {
        for session in &mut sessions {
            self.overlay_session_title(session, native_titles).await;
        }
        sessions
    }

    async fn overlay_session_title(
        &self,
        session: &mut SessionSummary,
        native_titles: &HashMap<String, String>,
    ) {
        session.title = self
            .display_session_title(
                &session.id,
                &session.project_id,
                session.agent,
                &session.title,
                native_titles.get(&session.id).map(String::as_str),
            )
            .await;
    }

    async fn display_session_title(
        &self,
        session_id: &str,
        project_id: &str,
        agent: AgentKind,
        title: &str,
        native_title: Option<&str>,
    ) -> String {
        if let Some(title) = self.persisted_session_title(session_id).await {
            return title;
        }
        if let Some(title) = native_title {
            return title.to_owned();
        }
        if agent == AgentKind::ClaudeCode && title.contains("<paste") {
            return crate::claude_store::claude_title(title);
        }
        let is_project_default = self
            .projects
            .read()
            .await
            .get(project_id)
            .is_some_and(|project| title == format!("{} 会话", project.name));
        if !is_project_default
            && !crate::workspace_agent::is_placeholder_title(title)
            && title != session_id
        {
            return title.to_owned();
        }
        if let Ok(Some(input)) = self.session_domain.first_session_input(session_id)
            && !input.trim().is_empty()
        {
            return message_title(&input);
        }
        let fallback = self
            .workspace_agent
            .fallback_title(session_id, if is_project_default { "" } else { title })
            .await;
        if fallback.is_empty() {
            title.to_owned()
        } else {
            fallback
        }
    }

    pub(crate) async fn persisted_session_title(&self, session_id: &str) -> Option<String> {
        self.session_title_overrides
            .read()
            .await
            .get(session_id)
            .cloned()
    }

    fn apply_runtime_overlay(
        session: &mut SessionSummary,
        runtime: Option<&SessionRuntimeState>,
        is_local_session: bool,
    ) {
        session.pending_approval = runtime.and_then(|entry| entry.pending_approval.clone());
        session.runtime_session_ref = runtime
            .and_then(|entry| entry.provider_session_ref.clone())
            .or_else(|| (!is_local_session).then(|| session.id.clone()));
        if session.pending_approval.is_some() {
            session.status = SessionStatus::AwaitingApproval;
        } else if matches!(session.status, SessionStatus::Interrupted)
            && runtime.is_some_and(|entry| entry.turn_in_flight && !entry.interrupted)
        {
            // A cancellation that already finished must not leave the stale
            // interrupted state on a turn that started afterwards.
            session.status = SessionStatus::Running;
        } else if runtime.map(Self::is_recoverable_runtime).unwrap_or(false)
            || (matches!(session.status, SessionStatus::Running)
                && runtime.map(Self::is_detached_running).unwrap_or(false))
        {
            session.status = SessionStatus::Interrupted;
        }
    }

    fn is_recoverable_runtime(entry: &SessionRuntimeState) -> bool {
        entry.interrupted && !entry.turn_in_flight
    }

    fn is_detached_running(entry: &SessionRuntimeState) -> bool {
        !entry.turn_in_flight
            && entry.turn_abort.is_none()
            && entry.approval_tx.is_none()
            && entry.pending_approval.is_none()
            && entry.provider_session_ref.is_some()
    }

    pub async fn list_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        let Some(session) = self.find_session(session_id).await else {
            return None;
        };
        let legacy_pi_messages = if session.agent == AgentKind::Pi {
            self.pi_transcript_messages(session_id).await
        } else {
            None
        };
        let provider_messages = if legacy_pi_messages.is_some() {
            legacy_pi_messages
        } else if let Some(provider) = self.provider_for_agent(session.agent) {
            let mut provider_session_ids = vec![session_id.to_string()];
            provider_session_ids.extend(self.provider_session_ref_chain(session_id).await);
            let mut combined = Vec::new();
            let mut found = false;
            for provider_session_id in provider_session_ids {
                if let Some(messages) = provider.list_messages(&provider_session_id).await {
                    found = true;
                    combined = MessageProjection::from_sources(session_id, messages, combined);
                }
            }
            found.then(|| MessageProjection::normalize_provider(session_id, combined))
        } else {
            None
        };
        let archived_inputs = provider_messages
            .as_ref()
            .map(|messages| {
                messages
                    .iter()
                    .filter(|message| message.role == MessageRole::User)
                    .map(|message| {
                        (
                            message.id.clone(),
                            message.content.clone(),
                            message.created_at,
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let messages = self
            .merge_cached_messages(session_id, provider_messages)
            .await;
        let mut messages = MessageProjection::normalize_provider(session_id, messages);
        if session.agent == AgentKind::ClaudeCode {
            messages.retain(|message| {
                message.role != MessageRole::User
                    || !crate::claude_store::is_local_command_metadata(&message.content)
            });
        }
        if let Ok(Some(domain)) = self.session_domain.session_state(session_id) {
            // Failed before dispatch is still a local draft. Inputs accepted by
            // the provider remain part of the transcript even if execution fails.
            let unaccepted = domain
                .turns
                .iter()
                .filter(|turn| turn.status == TurnStatus::Failed)
                .filter(|turn| {
                    let content = turn.user_message.provider_content();
                    !archived_inputs.iter().any(|(id, archived, at)| {
                        *id == turn.user_message.id
                            || (archived.trim() == content.trim()
                                && (*at - turn.user_message.created_at).num_seconds().abs() <= 30)
                    })
                })
                .map(|turn| turn.user_message.id.as_str())
                .collect::<HashSet<_>>();
            messages.retain(|message| !unaccepted.contains(message.id.as_str()));
            if session.agent == AgentKind::Codex {
                let mirror_ids = mirrored_imported_turns(&domain)
                    .map(|turn| turn.user_message.id.as_str())
                    .collect::<HashSet<_>>();
                messages.retain(|message| {
                    !mirror_ids.contains(message.id.as_str())
                        && (message.role != MessageRole::Assistant
                            || !message.content.trim().is_empty())
                });
            }
        }
        Some(sort_messages(messages))
    }

    async fn merge_cached_messages(
        &self,
        session_id: &str,
        provider_messages: Option<Vec<ChatMessage>>,
    ) -> Vec<ChatMessage> {
        let mut cached = self.messages.read().await.get(session_id).cloned();
        let Some(provider_messages) = provider_messages else {
            return cached.map(Arc::unwrap_or_clone).unwrap_or_default();
        };
        let provider_messages = Arc::new(provider_messages);
        let mut retries = 0;
        loop {
            let revision = cached.as_ref().map(Arc::downgrade);
            let merged = if let Some(cached) = cached {
                let session_id = session_id.to_owned();
                let provider_messages = Arc::clone(&provider_messages);
                Arc::new(
                    tokio::task::spawn_blocking(move || {
                        let cached = Arc::unwrap_or_clone(cached);
                        MessageProjection::from_sources(
                            &session_id,
                            (*provider_messages).clone(),
                            cached,
                        )
                    })
                    .await
                    .expect("message projection task should complete"),
                )
            } else {
                Arc::clone(&provider_messages)
            };

            let mut cache = self.messages.write().await;
            let current = cache.get(session_id);
            let unchanged = match (&revision, current) {
                (Some(revision), Some(current)) => revision.as_ptr() == Arc::as_ptr(current),
                (None, None) => true,
                _ => false,
            };
            if unchanged {
                let previous = cache.insert(session_id.to_owned(), Arc::clone(&merged));
                drop(cache);
                drop(previous);
                return Arc::unwrap_or_clone(merged);
            }
            // A continuously streaming turn can update the cache during every
            // merge. Return a consistent read and leave the newer cache intact.
            if retries == 2 {
                drop(cache);
                return Arc::unwrap_or_clone(merged);
            }
            cached = current.cloned();
            retries += 1;
        }
    }

    #[allow(dead_code)]
    async fn pi_transcript_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
        use pi::{
            model::{ContentBlock, UserContent},
            session::{Session, SessionEntry, SessionMessage},
        };
        let path = self.pi_session_path(session_id);
        let transcript = Session::open(path.to_str()?).await.ok()?;
        let text = |blocks: &[ContentBlock]| {
            blocks
                .iter()
                .filter_map(|block| {
                    if let ContentBlock::Text(text) = block {
                        Some(text.text.as_str())
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>()
                .join("\n")
        };
        Some(
            transcript
                .entries_for_current_path()
                .into_iter()
                .filter_map(|entry| {
                    let SessionEntry::Message(entry) = entry else {
                        return None;
                    };
                    let (role, content) = match &entry.message {
                        SessionMessage::User { content, .. } => (
                            MessageRole::User,
                            match content {
                                UserContent::Text(text) => text.clone(),
                                UserContent::Blocks(blocks) => text(blocks),
                            },
                        ),
                        SessionMessage::Assistant { message } => {
                            (MessageRole::Assistant, text(&message.content))
                        }
                        SessionMessage::ToolResult {
                            tool_name, content, ..
                        } => (
                            MessageRole::System,
                            format!("[tool:{tool_name}:output] {}", text(content)),
                        ),
                        _ => return None,
                    };
                    if content.trim().is_empty() {
                        return None;
                    }
                    Some(ChatMessage {
                        assistant_phase: None,
                        id: format!("pi-entry-{}", entry.base.id.as_ref()?),
                        session_id: session_id.into(),
                        role,
                        content,
                        created_at: DateTime::parse_from_rfc3339(&entry.base.timestamp)
                            .ok()?
                            .with_timezone(&Utc),
                    })
                })
                .collect(),
        )
    }

    pub async fn codex_turn_can_retry(&self, session_id: &str, message_id: &str) -> bool {
        let no_message_progress = self
            .messages
            .read()
            .await
            .get(session_id)
            .and_then(|messages| {
                let reply_index = messages
                    .iter()
                    .position(|message| message.id == message_id)?;
                Some(
                    messages[reply_index].content.trim().is_empty()
                        // Provider status/retry notices are not model progress.
                        && messages[reply_index + 1..]
                            .iter()
                            .all(|message| matches!(message.role, MessageRole::System)),
                )
            })
            .unwrap_or(false);
        if !no_message_progress {
            return false;
        }
        let no_tool_progress =
            self.session_domain
                .session_state(session_id)
                .ok()
                .flatten()
                .and_then(|state| {
                    let turn = state
                        .turns
                        .iter()
                        .find(|turn| turn.user_message.id == message_id)
                        .or_else(|| {
                            state.session.active_turn_id.as_ref().and_then(|turn_id| {
                                state.turns.iter().find(|turn| &turn.id == turn_id)
                            })
                        })?;
                    Some(
                        !turn
                            .segments
                            .iter()
                            .flat_map(|segment| &segment.activities)
                            .any(|activity| {
                                matches!(
                                    activity.kind,
                                    ActivityKind::ToolCall
                                        | ActivityKind::ToolResult
                                        | ActivityKind::Approval
                                )
                            }),
                    )
                })
                .unwrap_or(false);
        if !no_tool_progress {
            return false;
        }
        self.runtime
            .lock()
            .await
            .get(session_id)
            .is_some_and(|runtime| runtime.pending_approval.is_none() && !runtime.interrupted)
    }

    pub async fn get_session(&self, session_id: &str) -> Option<SessionDetail> {
        let session = self.find_session(session_id).await?;
        let mut session = self.with_runtime_approval(session).await;
        self.resolve_session_summary_title(&mut session).await;
        let git_status = self
            .find_project(&session.project_id)
            .await
            .and_then(|project| {
                git_status_for_project(&project.root_path).map(|state| state.detail)
            });
        Some(SessionDetail {
            session,
            git_status,
            diffs: dedupe_session_diffs(
                self.session_diffs
                    .read()
                    .await
                    .get(session_id)
                    .cloned()
                    .unwrap_or_default(),
            ),
        })
    }

    pub(crate) async fn session_information(
        &self,
        id: &str,
    ) -> Option<crate::session_information::SessionInformation> {
        let session = self.find_session(id).await?;
        let project = self.find_project(&session.project_id).await;
        let root = project.as_ref().map(|project| project.root_path.as_str());
        let diffs = self
            .session_diffs
            .read()
            .await
            .get(id)
            .cloned()
            .unwrap_or_default();
        let changed_files = tokio::task::spawn_blocking({
            let domain = Arc::clone(&self.session_domain);
            let id = id.to_owned();
            let root = root.map(str::to_owned);
            move || {
                let state = domain.session_state(&id).ok().flatten();
                let turns = state
                    .as_ref()
                    .map_or(&[][..], |state| state.turns.as_slice());
                crate::session_information::changed_files(turns, &diffs, root.as_deref())
            }
        });
        let repositories = async {
            match root {
                Some(root) => crate::session_information::repositories(root).await,
                None => None,
            }
        };
        let settings = self.settings_store().get().await;
        let overview_sections = crate::built_in_plugins::overview_sections(root, &settings);
        let (repositories, overview_sections) = tokio::join!(repositories, overview_sections);
        let changed_files = changed_files.await.unwrap_or_default();
        Some(crate::session_information::SessionInformation {
            repositories,
            changed_files,
            overview_sections,
        })
    }

    /// Runtime approvals read only canonical state. Provider-only archives have
    /// the legacy smart policy until an explicit session setting is saved.
    pub(crate) async fn session_approval_mode(
        &self,
        session_id: &str,
    ) -> crate::models::ApprovalMode {
        self.sessions
            .read()
            .await
            .get(session_id)
            .map(|s| s.approval_mode)
            .unwrap_or_default()
    }

    pub(crate) async fn pending_session_approval(
        &self,
        session_id: &str,
    ) -> Option<ApprovalRequest> {
        self.runtime
            .lock()
            .await
            .get(session_id)?
            .pending_approval
            .clone()
    }

    pub async fn create_project(&self, input: CreateProjectInput) -> ProjectSummary {
        let mut project = ProjectSummary {
            icon_data_uri: None,
            id: project_id_for_path(&input.root_path),
            name: input.name,
            root_path: input.root_path,
            updated_at: Utc::now(),
            session_count: 0,
            last_session_preview: Some("项目已创建".to_string()),
            git_branch: None,
            git_status: None,
        };

        self.projects
            .write()
            .await
            .insert(project.id.clone(), project.clone());
        self.invalidate_list_cache().await;

        let root = project.root_path.clone();
        project.icon_data_uri =
            tokio::task::spawn_blocking(move || crate::project_icon::discover(&root))
                .await
                .unwrap_or_default();
        project
    }

    pub async fn create_session(
        &self,
        input: CreateSessionInput,
    ) -> Result<SessionSummary, String> {
        self.create_session_inner(input, false, None).await
    }

    #[cfg(test)]
    pub(crate) async fn create_user_session(
        &self,
        input: CreateSessionInput,
    ) -> Result<SessionSummary, String> {
        self.create_user_session_with_runtime(input, None).await
    }

    pub(crate) async fn create_user_session_with_runtime(
        &self,
        input: CreateSessionInput,
        runtime_plugin_id: Option<&str>,
    ) -> Result<SessionSummary, String> {
        self.create_session_inner(input, true, runtime_plugin_id)
            .await
    }

    async fn create_session_inner(
        &self,
        input: CreateSessionInput,
        user_named: bool,
        runtime_plugin_id: Option<&str>,
    ) -> Result<SessionSummary, String> {
        let canonical_id = input.client_session_id.trim().to_string();
        if canonical_id.is_empty() {
            return Err("client_session_id is required".to_string());
        }
        if canonical_id.len() > 128 {
            return Err("client_session_id is too long".to_string());
        }
        if let Some(existing) = self.find_session(&canonical_id).await {
            if existing.project_id != input.project_id
                || existing.agent != input.agent
                || self
                    .session_domain
                    .runtime_plugin_id(&canonical_id)?
                    .as_deref()
                    != runtime_plugin_id
            {
                return Err("client_session_id is already used by another session".to_string());
            }
            return Ok(existing);
        }
        if let Some(id) = runtime_plugin_id {
            crate::agent_runtime_plugins::ensure_plugin_for_kind(
                &self.settings.get().await,
                id,
                input.agent,
            )
            .map_err(|error| error.to_string())?;
        } else {
            crate::agent_runtime_plugins::ensure_enabled(
                &self.settings.get().await,
                input.agent,
                input.provider_id.as_deref(),
            )?;
        }
        let project = self
            .find_project(&input.project_id)
            .await
            .ok_or_else(|| format!("unknown project: {}", input.project_id))?;

        let explicit_title = input
            .title
            .map(|title| title.trim().to_owned())
            .filter(|title| !title.is_empty());
        let provider_id = if input.agent == AgentKind::Acp
            && input.provider_id.as_deref() == Some(AUTO_PROVIDER_ID)
        {
            self.agent_runtime_settings()
                .await
                .acp_servers
                .into_iter()
                .filter(|server| server.enabled)
                .min_by_key(|server| server.priority)
                .filter(|server| crate::agent_runtime_plugins::is_plugin_provider(&server.id))
                .map(|server| server.id)
                .or(input.provider_id)
        } else {
            input.provider_id
        };
        let session = SessionSummary {
            id: canonical_id,
            project_id: project.id.clone(),
            title: explicit_title
                .clone()
                .unwrap_or_else(|| format!("{} 会话", project.name)),
            agent: input.agent,
            brief_reply_mode: input.brief_reply_mode,
            approval_mode: input
                .approval_mode
                .unwrap_or(self.settings.get().await.default_approval_mode),
            status: SessionStatus::Idle,
            updated_at: Utc::now(),
            unread_count: 0,
            last_message_preview: Some("新会话已创建".to_string()),
            pending_approval: None,
            runtime_session_ref: None,
            provider_id,
            reasoning_effort: input.reasoning_effort,
            model: input.model,
            profile_id: None,
            profile_name: None,
        };

        {
            let mut overrides = self.session_title_overrides.write().await;
            let mut sessions = self.sessions.write().await;
            if let Some(existing) = sessions.get(&session.id) {
                if existing.project_id != session.project_id
                    || existing.agent != session.agent
                    || self
                        .session_domain
                        .runtime_plugin_id(&session.id)?
                        .as_deref()
                        != runtime_plugin_id
                {
                    return Err("client_session_id is already used by another session".to_string());
                }
                return Ok(existing.clone());
            }
            self.session_domain
                .persist_session_creation(&session, &project, runtime_plugin_id)?;
            sessions.insert(session.id.clone(), session.clone());
            if user_named && let Some(title) = explicit_title {
                overrides.insert(session.id.clone(), title);
            }
        }
        self.runtime.lock().await.insert(
            session.id.clone(),
            SessionRuntimeState {
                current_turn_id: None,
                background_processes: Weak::new(),
                provider_session_ref: None,
                codex_provider_name: None,
                codex_model: None,
                claude_provider_id: None,
                claude_model: None,
                pending_approval: None,
                submitted_approval: None,
                last_resolved_approval_request_id: None,
                approval_tx: None,
                cancel_tx: None,
                execution_check_tx: None,
                steering_tx: None,
                turn_abort: None,
                turn_in_flight: false,
                interrupted: false,
                interruption_reason: None,
            },
        );
        self.projects
            .write()
            .await
            .entry(project.id.clone())
            .or_insert(project);
        self.invalidate_list_cache().await;
        self.schedule_session_metadata_write().await?;
        self.publish_event(SessionEvent::SessionSnapshot(session.clone()));

        Ok(session)
    }

    pub(crate) async fn fork_codex_session(
        &self,
        session_id: &str,
    ) -> Result<SessionSummary, DomainStoreError> {
        if crate::workspace_agent::session_management::is_deleted(self, session_id).await {
            return Err(DomainStoreError::NotFound(
                "Session no longer exists".into(),
            ));
        }
        let mut fork = self
            .find_session(session_id)
            .await
            .ok_or_else(|| DomainStoreError::NotFound("Session not found".into()))?;
        if fork.agent != AgentKind::Codex {
            return Err(DomainStoreError::Invalid(
                "This session does not support Codex forks".into(),
            ));
        }
        let thread_id = self.provider_session_ref(session_id).await.ok_or_else(|| {
            DomainStoreError::Conflict("The session has no saved Codex thread to fork".into())
        })?;
        let cwd = self
            .project_root_path_for_session(session_id)
            .await
            .map_err(DomainStoreError::Storage)?;
        let provider = self.resolve_provider_config(&fork, &None).await;
        let runtime = self
            .native_agent_launch_for_session(AgentKind::Codex, Some(session_id))
            .await
            .map_err(|error| DomainStoreError::Conflict(error.to_string()))?;
        let id = crate::adapter::fork_codex_thread(
            Path::new(&cwd),
            &thread_id,
            fork.profile_id.as_deref(),
            provider.as_ref(),
            runtime.as_ref(),
        )
        .await
        .map_err(|error| {
            DomainStoreError::Conflict(format!("Codex could not fork this session: {error:#}"))
        })?;
        fork.id = id.clone();
        fork.title = format!("{} (Fork)", fork.title);
        fork.status = SessionStatus::Idle;
        fork.updated_at = Utc::now();
        fork.unread_count = 0;
        fork.pending_approval = None;
        fork.runtime_session_ref = Some(id.clone());
        let runtime_plugin_id = self
            .session_domain
            .runtime_plugin_id(session_id)
            .map_err(DomainStoreError::Storage)?;
        self.session_domain.ensure_forked_session(
            &fork,
            crate::session_domain::ForkOrigin {
                session_id: session_id.to_owned(),
                turn_id: None,
                item_sequence: None,
            },
            runtime_plugin_id.as_deref(),
        )?;
        self.sessions.write().await.insert(id.clone(), fork.clone());
        self.set_provider_session_ref(&id, Some(id.clone())).await;
        self.persist_canonical_session(&fork).await?;
        self.publish_event(SessionEvent::SessionSnapshot(fork.clone()));
        Ok(fork)
    }

    pub async fn trigger_client_message(
        &self,
        input: TriggerClientMessageInput,
    ) -> Result<TriggerClientMessageResult, String> {
        let content = input.content.trim().to_string();
        if content.is_empty() {
            return Err("content cannot be empty".to_string());
        }

        let now = Utc::now();
        let project_id = input
            .project_id
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "client-inbox".to_string());
        let project = {
            let mut projects = self.projects.write().await;
            let entry = projects
                .entry(project_id.clone())
                .or_insert_with(|| ProjectSummary {
                    icon_data_uri: None,
                    id: project_id.clone(),
                    name: input
                        .project_name
                        .as_deref()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .unwrap_or("客户端消息")
                        .to_string(),
                    root_path: format!("omni-code://{project_id}"),
                    updated_at: now,
                    session_count: 0,
                    last_session_preview: None,
                    git_branch: None,
                    git_status: None,
                });
            if let Some(name) = input
                .project_name
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                entry.name = name.to_string();
            }
            entry.updated_at = now;
            entry.last_session_preview = Some(content.clone());
            entry.clone()
        };

        let title = input
            .title
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| message_title(&content));
        let session = SessionSummary {
            id: Uuid::new_v4().to_string(),
            project_id: project.id.clone(),
            title,
            agent: AgentKind::Custom,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: SessionStatus::Idle,
            updated_at: now,
            unread_count: 1,
            last_message_preview: Some(content.clone()),
            pending_approval: None,
            runtime_session_ref: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };
        let message = ChatMessage {
            assistant_phase: None,
            id: Uuid::new_v4().to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: content.clone(),
            created_at: now,
        };

        self.unread_message_ids
            .write()
            .await
            .insert(session.id.clone(), message.id.clone());
        self.sessions
            .write()
            .await
            .insert(session.id.clone(), session.clone());
        self.messages
            .write()
            .await
            .insert(session.id.clone(), Arc::new(vec![message.clone()]));
        self.runtime
            .lock()
            .await
            .insert(session.id.clone(), SessionRuntimeState::default());
        self.persist_canonical_session(&session).await?;
        self.invalidate_list_cache().await;
        self.refresh_project_summary(&session.project_id).await;

        self.publish_event(SessionEvent::SessionSnapshot(session.clone()));
        self.publish_event(SessionEvent::MessageCreated(message.clone()));

        let devices = self
            .devices
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        self.push
            .send_assistant_reply(session.clone(), content, devices)
            .await;

        let project = self
            .find_project(&session.project_id)
            .await
            .unwrap_or(project);
        Ok(TriggerClientMessageResult {
            project,
            session,
            message,
        })
    }

    #[cfg(test)]
    pub fn subscribe(&self) -> broadcast::Receiver<SequencedSessionEvent> {
        self.event_tx.subscribe()
    }

    pub(crate) fn close_session_streams(&self) {
        self.session_stream_shutdown.send_replace(true);
    }

    pub(crate) async fn session_streams_closing(&self) {
        let mut shutdown = self.session_stream_shutdown.subscribe();
        let _ = shutdown.wait_for(|&closing| closing).await;
    }

    pub fn subscribe_with_replay(&self, event_id: Option<u64>) -> EventSubscription {
        let Ok(stream) = self.event_stream.lock() else {
            return EventSubscription {
                receiver: self.event_tx.subscribe(),
                replay: EventReplay::SyncRequired,
                high_watermark: 0,
            };
        };
        let receiver = self.event_tx.subscribe();
        let high_watermark = stream.next_event_id.saturating_sub(1);
        let replay = event_id
            .map(|event_id| replay_events_from_stream(&stream, event_id))
            .unwrap_or_else(|| EventReplay::Events(Vec::new()));
        EventSubscription {
            receiver,
            replay,
            high_watermark,
        }
    }

    pub(crate) fn domain_event_position(
        &self,
        session_id: &str,
    ) -> Result<Option<(AgentKind, i64, crate::session_ag_ui::Cursor)>, String> {
        self.session_domain.session_event_position(session_id)
    }

    pub(crate) async fn poll_native_title_catalog(&self) -> Result<(), String> {
        let Ok(mut previous) = self.native_title_catalog_revision.try_lock() else {
            return Ok(());
        };
        let revision = self.providers.catalog_revisions().await;
        if previous.as_ref() != Some(&revision) {
            self.list_domain_session_summaries(None).await?;
            *previous = Some(revision);
        }
        Ok(())
    }

    pub(crate) async fn poll_native_session(
        &self,
        session_id: &str,
        agent: AgentKind,
    ) -> Result<(), String> {
        if !matches!(agent, AgentKind::Codex | AgentKind::Pi) {
            if matches!(
                agent,
                AgentKind::ClaudeCode | AgentKind::OpenCode | AgentKind::Acp
            ) && let Some((session, _)) = self.domain_event_snapshot(session_id, None)?
            {
                self.sync_display_session_title(&session).await?;
            }
            return Ok(());
        }
        let poll = Arc::clone(
            self.native_history_polls
                .lock()
                .await
                .entry(session_id.to_owned())
                .or_default(),
        );
        // Multiple clients can watch the same transcript.
        let mut last_revision = poll.lock().await;
        let revision = match agent {
            AgentKind::Pi => {
                crate::session_store::file_fingerprint(&self.pi_session_path(session_id))
                    .map(NativeArchiveRevision::Pi)
            }
            AgentKind::Codex => {
                let mut revisions = Vec::new();
                if let Some(provider) = self.provider_for_agent(agent) {
                    let refs = self.provider_session_ref_chain(session_id).await;
                    for id in std::iter::once(session_id).chain(refs.iter().map(String::as_str)) {
                        revisions.push((id.to_owned(), provider.message_revision(id).await));
                    }
                }
                revisions
                    .iter()
                    .any(|(_, revision)| revision.is_some())
                    .then_some(NativeArchiveRevision::Codex(revisions))
            }
            _ => return Ok(()),
        };
        // A live turn can defer importing completed history. Check again once
        // the turn ends, even if the provider has already flushed its transcript.
        let position = revision
            .map(|archive| {
                self.session_domain
                    .active_turn_id(session_id)
                    .map(|active_turn_id| NativeHistoryPosition {
                        archive,
                        active_turn_id,
                    })
            })
            .transpose()?;
        if position.is_some() && *last_revision == position {
            if agent == AgentKind::Codex {
                self.reconcile_unconfirmed_codex_turns(Some(session_id))
                    .await?;
                self.refresh_codex_terminal_activity(Some(session_id))
                    .await?;
                if let Some((session, _)) = self.domain_event_snapshot(session_id, None)? {
                    self.sync_display_session_title(&session).await?;
                }
            }
        } else {
            self.domain_session_state(session_id).await?;
            *last_revision = position;
        }
        Ok(())
    }

    pub async fn domain_session_state(
        &self,
        session_id: &str,
    ) -> Result<Option<SessionState>, String> {
        self.domain_session_state_page(session_id, None).await
    }

    pub(crate) async fn domain_session_state_page(
        &self,
        session_id: &str,
        page: Option<(Option<i64>, usize)>,
    ) -> Result<Option<SessionState>, String> {
        self.reconcile_unconfirmed_codex_turns(Some(session_id))
            .await?;
        self.reconcile_unconfirmed_opencode_turns(Some(session_id))
            .await?;
        self.refresh_codex_terminal_activity(Some(session_id))
            .await?;
        if let Some(state) = self.session_domain.session_state(session_id)?
            && !state.turns.is_empty()
            && !crate::session_domain_store::legacy_turns_need_reimport(&state.turns)
        {
            let is_codex = state.session.agent == AgentKind::Codex;
            let can_import = state.session.active_turn_id.is_none()
                && (is_codex
                    || state.session.agent == AgentKind::Pi
                    || state
                        .turns
                        .iter()
                        .all(|turn| turn.id.starts_with("imported-turn-")));
            if (can_import || is_codex)
                && let Some(messages) = self.list_messages(session_id).await
            {
                if can_import {
                    self.session_domain
                        .import_message_history(session_id, &messages)?;
                }
                if is_codex
                    && (messages.iter().any(|message| {
                        message.assistant_phase == Some(crate::models::AssistantPhase::FinalAnswer)
                    }) || (can_import && completed_codex_history_is_ready(&state, &messages)))
                {
                    self.session_domain
                        .refresh_completed_assistant_history(session_id, &messages)?;
                }
            }
            let diffs = self
                .session_diffs
                .read()
                .await
                .get(session_id)
                .cloned()
                .unwrap_or_default();
            self.session_domain
                .import_diff_history(session_id, &diffs)?;
            return self.display_session_history(session_id, page).await;
        }
        let session = if let Some(session) = self.find_session(session_id).await {
            session
        } else {
            self.invalidate_list_cache().await;
            let Some(session) = self.find_session(session_id).await else {
                return Ok(None);
            };
            session
        };
        self.session_domain.ensure_session(&session)?;
        self.session_domain.sync_session_metadata(&session)?;
        self.refresh_codex_terminal_activity(Some(&session.id))
            .await?;
        if let Some(messages) = self.list_messages(session_id).await {
            self.session_domain
                .import_message_history(session_id, &messages)?;
        }
        let diffs = self
            .session_diffs
            .read()
            .await
            .get(session_id)
            .cloned()
            .unwrap_or_default();
        self.session_domain
            .import_diff_history(session_id, &diffs)?;
        self.display_session_history(session_id, page).await
    }

    async fn display_session_history(
        &self,
        session_id: &str,
        page: Option<(Option<i64>, usize)>,
    ) -> Result<Option<SessionState>, String> {
        let Some((state, latest_turn_cancelled)) =
            self.session_domain.session_state_page(session_id, page)?
        else {
            return Ok(None);
        };
        if self.sync_display_session_title(&state.session).await? {
            return Ok(self
                .session_domain
                .session_state_page(session_id, page)?
                .map(|(state, latest_turn_cancelled)| {
                    project_session_history(state, latest_turn_cancelled)
                }));
        }
        Ok(Some(project_session_history(state, latest_turn_cancelled)))
    }

    async fn sync_display_session_title(
        &self,
        session: &crate::session_domain::DomainSession,
    ) -> Result<bool, String> {
        let cache = self.ensure_list_cache().await;
        let fallback = cache
            .sessions_by_id
            .get(&session.id)
            .map_or(session.title.as_str(), |row| row.title.as_str());
        let title = self
            .display_session_title(
                &session.id,
                &session.project_id,
                session.agent,
                fallback,
                cache.native_titles.get(&session.id).map(String::as_str),
            )
            .await;
        let overrides = self.session_title_overrides.read().await;
        let title = overrides.get(&session.id).unwrap_or(&title);
        if *title == session.title {
            return Ok(false);
        }
        self.session_domain
            .update_generated_title(&session.id, &session.title, title)?;
        Ok(true)
    }

    async fn resolve_session_summary_title(&self, session: &mut SessionSummary) {
        if let Some(title) = self.persisted_session_title(&session.id).await {
            session.title = title;
            return;
        }
        let cache = self.ensure_list_cache().await;
        if let Some(catalog) = cache.sessions_by_id.get(&session.id) {
            session.title.clone_from(&catalog.title);
        }
        self.overlay_session_title(session, &cache.native_titles)
            .await;
    }

    pub async fn list_domain_session_summaries(
        &self,
        project_id: Option<&str>,
    ) -> Result<Vec<SessionSummary>, String> {
        // Provider revisions invalidate the catalog when a CLI adds a session.
        // Unchanged snapshots can share the aggregate across client polls.
        let mut legacy_sessions = self.list_sessions().await;
        {
            let overrides = self.session_title_overrides.read().await;
            for session in &mut legacy_sessions {
                if let Some(title) = overrides.get(&session.id) {
                    session.title.clone_from(title);
                }
            }
            self.session_domain
                .sync_session_summaries(&legacy_sessions)?;
        }
        let domain_sessions = self.session_domain.list_sessions(project_id)?;
        let legacy = legacy_sessions
            .into_iter()
            .map(|session| (session.id.clone(), session))
            .collect::<HashMap<_, _>>();
        let runtime = self.runtime.lock().await;
        let mut summaries = domain_sessions
            .into_iter()
            .filter_map(|domain| {
                let base = legacy.get(&domain.id)?;
                let pending_approval = runtime
                    .get(&domain.id)
                    .and_then(|entry| entry.pending_approval.clone());
                Some(SessionSummary {
                    id: domain.id,
                    project_id: domain.project_id,
                    title: if domain.agent == AgentKind::ClaudeCode
                        && domain.title.contains("<paste")
                    {
                        base.title.clone()
                    } else {
                        domain.title
                    },
                    agent: domain.agent,
                    brief_reply_mode: domain.config.brief_reply_mode,
                    approval_mode: domain.config.approval_mode,
                    status: match domain.status {
                        DomainSessionStatus::Idle
                            if matches!(base.status, SessionStatus::Interrupted) =>
                        {
                            SessionStatus::Interrupted
                        }
                        DomainSessionStatus::Idle => SessionStatus::Idle,
                        DomainSessionStatus::Interrupted => SessionStatus::Interrupted,
                        DomainSessionStatus::Running => SessionStatus::Running,
                        DomainSessionStatus::AwaitingApproval => SessionStatus::AwaitingApproval,
                        DomainSessionStatus::Failed => SessionStatus::Failed,
                    },
                    // The provider/canonical summary is the source of truth for
                    // archived-session activity. Domain timestamps can reflect a
                    // local import or projection rather than a conversation update.
                    updated_at: base.updated_at,
                    unread_count: domain.unread_count,
                    last_message_preview: domain.last_message_preview,
                    pending_approval,
                    runtime_session_ref: base.runtime_session_ref.clone(),
                    provider_id: domain.config.provider_id,
                    reasoning_effort: domain.config.reasoning_effort,
                    model: domain.config.model,
                    profile_id: base.profile_id.clone(),
                    profile_name: base.profile_name.clone(),
                })
            })
            .collect::<Vec<_>>();
        summaries.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
        Ok(summaries)
    }

    pub async fn create_domain_turn(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
    ) -> Result<CreateTurnResult, DomainStoreError> {
        self.create_domain_turn_inner(session_id, command, None, None)
            .await?
            .into_turn()
            .map_err(DomainStoreError::Conflict)
    }

    pub(crate) async fn accept_domain_turn(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        approval_language: Option<String>,
        claims: Option<&crate::session_uploads::UploadClaims<'_>>,
    ) -> Result<CreateTurnResult, DomainStoreError> {
        self.create_domain_turn_inner(session_id, command, Some(approval_language), claims)
            .await?
            .into_turn()
            .map_err(DomainStoreError::Conflict)
    }

    pub(crate) async fn accept_start_command(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        approval_language: Option<String>,
        claims: &crate::session_uploads::UploadClaims<'_>,
    ) -> Result<StartTurnResult, DomainStoreError> {
        self.create_domain_turn_inner(session_id, command, Some(approval_language), Some(claims))
            .await
    }

    pub(crate) fn session_upload_root(&self) -> &Path {
        self.session_domain.upload_root()
    }

    pub(crate) fn register_session_upload(
        &self,
        upload: &crate::session_uploads::StagedUpload<'_>,
    ) -> Result<(), String> {
        self.session_domain.register_upload(upload)
    }

    pub(crate) fn session_upload(
        &self,
        id: &str,
    ) -> Result<Option<crate::session_uploads::UploadRecord>, String> {
        self.session_domain.session_upload(id)
    }

    pub(crate) fn domain_command_result(
        &self,
        session_id: &str,
        command_id: &str,
    ) -> Result<Option<serde_json::Value>, String> {
        self.session_domain
            .session_command_result(session_id, command_id)
    }

    pub(crate) async fn enqueue_domain_turn(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        approval_language: Option<String>,
        claims: Option<&crate::session_uploads::UploadClaims<'_>>,
    ) -> Result<crate::session_domain::QueueCommandResult, DomainStoreError> {
        if crate::workspace_agent::session_management::is_deleted(self, session_id).await {
            return Err(DomainStoreError::NotFound(
                "Session no longer exists".into(),
            ));
        }
        self.domain_session_state(session_id)
            .await
            .map_err(DomainStoreError::Storage)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        self.session_domain
            .queue_turn_with_uploads(session_id, command, approval_language, claims)
    }

    pub(crate) async fn retry_domain_reply(
        self: &Arc<Self>,
        session_id: &str,
        command_id: &str,
        failed_turn_id: &str,
        approval_language: Option<String>,
    ) -> Result<CreateTurnResult, DomainStoreError> {
        let result = self.session_domain.retry_failed_turn(
            session_id,
            command_id,
            failed_turn_id,
            approval_language,
        )?;
        if result.created {
            self.dispatch_accepted_turn(Some(&result.turn.id)).await;
        }
        Ok(result)
    }

    pub(crate) fn withdraw_domain_queue_item(
        &self,
        session_id: &str,
        command_id: &str,
        queue_id: &str,
    ) -> Result<crate::session_domain::QueueCommandResult, DomainStoreError> {
        self.session_domain
            .withdraw_queued_turn(session_id, command_id, queue_id)
    }

    pub(crate) fn start_turn_dispatch(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            let mut upload_gc = tokio::time::interval(Duration::from_secs(60 * 60));
            let mut reconcile = tokio::time::interval(Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = upload_gc.tick() => {
                        let state = Arc::clone(&state);
                        tokio::task::spawn_blocking(move || {
                            if let Err(error) = state.session_domain.expire_uploads() {
                                eprintln!("Unable to expire staged attachments: {error}");
                            }
                        });
                        continue;
                    }
                    _ = reconcile.tick() => {
                        let state = Arc::clone(&state);
                        tokio::spawn(async move {
                            if let Err(error) = state.reconcile_unconfirmed_codex_turns(None).await {
                                eprintln!("Unable to reconcile Codex execution history: {error}");
                            }
                            if let Err(error) = state.reconcile_unconfirmed_opencode_turns(None).await {
                                eprintln!("Unable to reconcile OpenCode execution history: {error}");
                            }
                        });
                        continue;
                    }
                }
                if let Err(error) = state.refresh_codex_terminal_activity(None).await {
                    eprintln!(
                        "Unable to verify terminal activity before promoting queued work: {error}"
                    );
                    continue;
                }
                loop {
                    match state.session_domain.promote_next_queued_turn() {
                        Ok(true) => continue,
                        Ok(false) => break,
                        Err(_) => {
                            eprintln!("Unable to move persisted queued work to dispatch");
                            break;
                        }
                    }
                }
                while state.dispatch_accepted_turn(None).await {}
            }
        })
    }

    pub(crate) async fn dispatch_accepted_turn(self: &Arc<Self>, turn_id: Option<&str>) -> bool {
        let claimed = {
            let runtime = self.runtime.lock().await;
            let running = runtime
                .iter()
                .filter(|(_, entry)| entry.turn_in_flight)
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>();
            self.session_domain
                .claim_ready_turn_dispatch(turn_id, &running)
        };
        let (session_id, job) = match claimed {
            Ok(Some(job)) => job,
            Ok(None) => return false,
            Err(error) => {
                eprintln!("Unable to claim a persisted session task: {error}");
                return false;
            }
        };
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let command = job.command;
            let turn = match state.session_domain.session_state(&session_id) {
                Ok(Some(snapshot)) => match snapshot
                    .turns
                    .into_iter()
                    .find(|turn| turn.id == command.turn_id && !turn.status.is_terminal())
                {
                    Some(turn) => turn,
                    None => return,
                },
                Ok(None) => return,
                Err(error) => {
                    state
                        .fail_domain_turn(&session_id, &command.turn_id, error)
                        .await;
                    return;
                }
            };
            let message = match crate::session_uploads::provider_message(
                state.session_upload_root(),
                &turn.user_message,
            ) {
                Ok(message) => message,
                Err(error) => {
                    state
                        .fail_domain_turn(&session_id, &command.turn_id, error)
                        .await;
                    return;
                }
            };
            let input = SendMessageInput {
                content: message.provider_content(),
                input_mode: command.input_mode,
                system_prompt: command.system_prompt,
                client_message_id: Some(command.user_message_id),
                provider_id: command.provider_id,
                reasoning_effort: command.reasoning_effort,
                model: command.model,
            };
            if let Err(error) = state
                .send_domain_message_with_approval_language(
                    &session_id,
                    &command.turn_id,
                    input,
                    job.approval_language,
                )
                .await
            {
                state
                    .fail_domain_turn(&session_id, &command.turn_id, error)
                    .await;
            }
        });
        true
    }

    async fn create_domain_turn_inner(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        dispatch: Option<Option<String>>,
        claims: Option<&crate::session_uploads::UploadClaims<'_>>,
    ) -> Result<StartTurnResult, DomainStoreError> {
        if crate::workspace_agent::session_management::is_deleted(self, session_id).await {
            return Err(DomainStoreError::NotFound(
                "Session no longer exists".into(),
            ));
        }
        let snapshot = self
            .domain_session_state(session_id)
            .await
            .map_err(DomainStoreError::Storage)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".to_string()))?;
        let result = if let Some(language) = dispatch {
            self.session_domain
                .create_dispatchable_turn_with_uploads(session_id, command, language, claims)?
        } else {
            StartTurnResult::Turn(self.session_domain.create_turn(session_id, command)?)
        };
        let created = matches!(&result, StartTurnResult::Turn(turn) if turn.created);
        if created {
            let session = &snapshot.session;
            let title = self
                .display_session_title(
                    &session.id,
                    &session.project_id,
                    session.agent,
                    &session.title,
                    None,
                )
                .await;
            if let Err(error) =
                self.session_domain
                    .update_generated_title(session_id, &session.title, &title)
            {
                eprintln!("failed to update generated session title for {session_id}: {error}");
            }
        }
        if created && crate::models::is_workspace_requirement_session_id(session_id) {
            self.invalidate_list_cache().await;
            self.refresh_project_summary(&snapshot.session.project_id)
                .await;
        }
        Ok(result)
    }

    #[cfg(test)]
    pub async fn steer_domain_turn(
        &self,
        session_id: &str,
        turn_id: &str,
        command: &SteerTurnCommand,
    ) -> Result<Option<SteerTurnResult>, DomainStoreError> {
        self.steer_domain_turn_with_uploads(session_id, turn_id, command, None)
            .await
    }

    pub(crate) async fn steer_domain_turn_with_uploads(
        &self,
        session_id: &str,
        turn_id: &str,
        command: &SteerTurnCommand,
        claims: Option<&crate::session_uploads::UploadClaims<'_>>,
    ) -> Result<Option<SteerTurnResult>, DomainStoreError> {
        if crate::workspace_agent::session_management::is_deleted(self, session_id).await {
            return Err(DomainStoreError::NotFound(
                "Session no longer exists".into(),
            ));
        }
        if let Some(receipt) = self
            .session_domain
            .existing_steered_input(session_id, turn_id, command)?
        {
            return Ok(Some(receipt));
        }
        let snapshot = self
            .session_domain
            .session_state(session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        if snapshot.session.agent != AgentKind::Codex {
            return Ok(None);
        }
        let runtime = self.runtime.lock().await;
        let sender = runtime
            .get(session_id)
            .filter(|entry| entry.current_turn_id.as_deref() == Some(turn_id))
            .and_then(|entry| entry.steering_tx.as_ref());
        let Some(sender) = sender else {
            return Err(DomainStoreError::Conflict(
                "the active runtime is not ready for additional input".into(),
            ));
        };
        let result = self
            .session_domain
            .enqueue_turn_input_with_uploads(session_id, turn_id, command, claims)?;
        if result.created
            && crate::session_uploads::provider_message(self.session_upload_root(), &result.message)
                .map_or(true, |mut message| {
                    if let Some(prompt) = &command.system_prompt {
                        let prefix = format!("{prompt}\n\n");
                        if let Some(parts) = &mut message.body_parts {
                            parts.insert(0, crate::session_domain::BodyPart::Text { text: prefix });
                        } else {
                            message.content.insert_str(0, &prefix);
                        }
                    }
                    sender.send(message).is_err()
                })
        {
            let _ = self.session_domain.project_agent_event(
                session_id,
                turn_id,
                AgentProjection::UserInputState {
                    message_id: result.message.id.clone(),
                    state: EntityState::Failed,
                },
            );
        }
        Ok(Some(result))
    }

    pub async fn set_steering_sender(
        &self,
        session_id: &str,
        sender: mpsc::UnboundedSender<DomainMessage>,
    ) {
        let mut runtime = self.runtime.lock().await;
        let entry = runtime.entry(session_id.to_string()).or_default();
        if DOMAIN_TURN_ID.try_with(Clone::clone).ok().as_deref() == entry.current_turn_id.as_deref()
        {
            entry.steering_tx = Some(sender);
        }
    }

    pub fn fail_steered_input(&self, session_id: &str, message_id: &str) {
        self.project_agent_event(
            session_id,
            AgentProjection::UserInputState {
                message_id: message_id.to_string(),
                state: EntityState::Failed,
            },
        );
    }

    pub async fn consume_steered_input(
        &self,
        session_id: &str,
        message_id: &str,
        reply_id: &str,
    ) -> Option<ChatMessage> {
        self.flush_stream_snapshot(session_id);
        let snapshot = self.session_domain.session_state(session_id).ok()??;
        let turn_id = snapshot.session.active_turn_id.as_deref()?;
        let message = snapshot
            .turns
            .iter()
            .find(|turn| turn.id == turn_id)?
            .segments
            .iter()
            .filter_map(|segment| segment.message.as_ref())
            .find(|message| {
                message.id == message_id
                    && message.purpose == MessagePurpose::User
                    && message.state == EntityState::Pending
            })?
            .clone();
        let prior_reply = self
            .messages
            .read()
            .await
            .get(session_id)?
            .iter()
            .find(|message| message.id == reply_id)
            .cloned();
        if let Some(prior) = prior_reply.filter(|message| !message.content.trim().is_empty()) {
            self.try_project_agent_event(
                session_id,
                AgentProjection::AssistantMessage {
                    message_id: prior.id.clone(),
                    purpose: MessagePurpose::Commentary,
                    state: EntityState::Completed,
                    content: prior.content.clone(),
                },
            )
            .ok()?;
            self.publish_event(SessionEvent::MessageCreated(prior));
        }
        self.try_project_agent_event(
            session_id,
            AgentProjection::UserInputState {
                message_id: message.id.clone(),
                state: EntityState::Completed,
            },
        )
        .ok()?;
        let user = ChatMessage {
            assistant_phase: None,
            id: message.id.clone(),
            session_id: session_id.to_string(),
            role: MessageRole::User,
            content: message.provider_content(),
            created_at: Utc::now(),
        };
        self.push_message(user.clone()).await;
        self.publish_event(SessionEvent::MessageCreated(user));
        let reply = ChatMessage {
            assistant_phase: None,
            id: Uuid::new_v4().to_string(),
            session_id: session_id.to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            created_at: Utc::now(),
        };
        self.push_message(reply.clone()).await;
        self.publish_event(SessionEvent::MessageCreated(reply.clone()));
        Some(reply)
    }

    pub async fn mark_domain_session_read(&self, session_id: &str) -> Result<(), String> {
        self.domain_session_state(session_id)
            .await?
            .ok_or_else(|| "session not found".to_string())?;
        self.clear_session_unread(session_id).await
    }

    pub fn domain_events_after(
        &self,
        session_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<SessionDomainEvent>, String> {
        self.session_domain.events_after(session_id, after, limit)
    }

    pub(crate) fn ag_ui_frames_after(
        &self,
        session_id: &str,
        cursor: &crate::session_ag_ui::Cursor,
    ) -> Result<Vec<crate::session_ag_ui::Frame>, crate::session_ag_ui::ReplayError> {
        self.session_domain.ag_ui_frames_after(session_id, cursor)
    }

    pub(crate) fn accepts_session_command_epoch(
        &self,
        session_id: &str,
        command_id: &str,
        epoch: &str,
    ) -> Result<bool, String> {
        self.session_domain
            .accepts_command_epoch(session_id, command_id, epoch)
    }

    pub fn subscribe_domain_events(&self) -> broadcast::Receiver<SessionDomainEvent> {
        self.session_domain.subscribe()
    }

    pub(crate) fn latest_completed_analysis_turn(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, String> {
        self.session_domain
            .latest_completed_analysis_turn(session_id)
    }

    pub(crate) fn analysis_turn_active(&self, session_id: &str) -> Result<bool, String> {
        self.session_domain
            .active_turn_id(session_id)
            .map(|id| id.is_some())
    }

    pub fn domain_event_snapshot(
        &self,
        session_id: &str,
        turn_id: Option<&str>,
    ) -> Result<
        Option<(
            crate::session_domain::DomainSession,
            Option<crate::session_domain::Turn>,
        )>,
        String,
    > {
        self.session_domain.event_snapshot(session_id, turn_id)
    }

    fn try_project_agent_event(
        &self,
        session_id: &str,
        event: AgentProjection,
    ) -> Result<(), String> {
        let turn_id = DOMAIN_TURN_ID.try_with(Clone::clone);
        let Ok(turn_id) = turn_id else {
            return Ok(());
        };
        self.session_domain
            .project_agent_event(session_id, &turn_id, event)
    }

    pub(crate) fn observe_codex_native_start(
        &self,
        session_id: &str,
        thread_id: &str,
        native_turn_id: &str,
        recoverable: bool,
    ) {
        let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) else {
            return;
        };
        if recoverable
            && let Err(error) = self.session_domain.bind_native_turn(
                session_id,
                &turn_id,
                thread_id,
                native_turn_id,
            )
        {
            eprintln!("Unable to record Codex execution ID for {session_id}: {error}");
            return;
        }
        let awaiting_start = self
            .session_domain
            .event_snapshot(session_id, Some(&turn_id))
            .ok()
            .flatten()
            .and_then(|(_, turn)| turn)
            .is_some_and(|turn| turn.status == TurnStatus::Accepted);
        if awaiting_start {
            self.project_agent_event(
                session_id,
                AgentProjection::TurnStatus {
                    status: TurnStatus::Running,
                    error: None,
                },
            );
        }
    }

    pub(crate) fn record_codex_handoff(
        &self,
        thread_id: &str,
        client_message_id: Option<&str>,
    ) -> Result<(), String> {
        let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) else {
            return Ok(());
        };
        self.session_domain
            .record_codex_handoff(&turn_id, thread_id, client_message_id)
    }

    pub(crate) fn record_opencode_handoff(
        &self,
        session_id: &str,
        native_session_id: &str,
        input_id: &str,
        reply_id: &str,
        database_path: &Path,
    ) -> Result<(), String> {
        let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) else {
            return Ok(());
        };
        self.session_domain.record_opencode_handoff(
            session_id,
            &turn_id,
            native_session_id,
            input_id,
            reply_id,
            database_path,
        )
    }

    pub(crate) fn codex_handoff_may_have_run(&self) -> bool {
        DOMAIN_TURN_ID
            .try_with(|turn_id| self.session_domain.has_codex_handoff(turn_id))
            .is_ok_and(|record| record.unwrap_or(true))
    }

    pub(crate) fn defer_codex_dispatch(&self, session_id: &str) -> Result<bool, String> {
        let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) else {
            return Ok(false);
        };
        self.session_domain
            .defer_codex_dispatch(session_id, &turn_id)
    }

    fn project_agent_event(&self, session_id: &str, event: AgentProjection) {
        self.flush_stream_snapshot(session_id);
        if let Err(error) = self.try_project_agent_event(session_id, event) {
            debug_log!("[domain] failed to project event for session={session_id}: {error}");
        }
    }

    pub(crate) fn bound_domain_turn_is_active(&self, session_id: &str) -> bool {
        let Ok(expected_turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) else {
            return true;
        };
        let active_turn_id = self
            .session_domain
            .active_turn_id(session_id)
            .ok()
            .flatten();
        let is_active = active_turn_id.as_deref() == Some(expected_turn_id.as_str());
        if !is_active {
            debug_log!(
                "[domain] ignored stale provider callback for session={session_id}, turn={expected_turn_id}"
            );
        }
        is_active
    }

    fn project_active_turn_event(&self, session_id: &str, event: AgentProjection) {
        self.flush_stream_snapshot(session_id);
        let turn_id = self
            .session_domain
            .active_turn_id(session_id)
            .ok()
            .flatten();
        let Some(turn_id) = turn_id else {
            return;
        };
        if let Err(error) = self
            .session_domain
            .project_agent_event(session_id, &turn_id, event)
        {
            debug_log!(
                "[domain] failed to project control event for session={session_id}: {error}"
            );
        }
    }

    pub fn publish_event(&self, event: SessionEvent) {
        if let SessionEvent::SessionSnapshot(session) = &event {
            if !self.accepted_requirement_session(&session.id) {
                return;
            }
        }
        const EVENT_LOG_CAPACITY: usize = 512;
        let Ok(mut stream) = self.event_stream.lock() else {
            return;
        };
        let sequenced = SequencedSessionEvent {
            id: stream.next_event_id,
            event,
        };
        stream.next_event_id += 1;
        stream.log.push_back(sequenced.clone());
        while stream.log.len() > EVENT_LOG_CAPACITY {
            stream.log.pop_front();
        }
        let _ = self.event_tx.send(sequenced);
    }

    /// Starts the trailing-edge flusher for coalesced assistant text snapshots.
    ///
    /// Production starts this once per bridge; without it text still lands on
    /// structural boundaries and turn completion, only the timed flush is off.
    pub(crate) fn start_stream_snapshot_flusher(self: &Arc<Self>) {
        if self
            .stream_snapshots
            .worker_started
            .swap(true, Ordering::SeqCst)
        {
            return;
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Some(state) = weak.upgrade() else {
                    return;
                };
                let Some(deadline) = state.next_stream_snapshot_deadline() else {
                    state.stream_snapshots.notify.notified().await;
                    continue;
                };
                let notified = state.stream_snapshots.notify.notified();
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => {}
                    _ = notified => {}
                }
                state.flush_due_stream_snapshots();
            }
        });
    }

    fn next_stream_snapshot_deadline(&self) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        let Ok(mut slots) = self.stream_snapshots.slots.lock() else {
            return None;
        };
        slots.retain(|_, slot| {
            slot.pending.is_some()
                || now.duration_since(slot.last_touch) < Self::STREAM_SNAPSHOT_IDLE_EVICTION
        });
        slots
            .values()
            .filter(|slot| slot.pending.is_some())
            .map(|slot| slot.next_flush)
            .min()
    }

    fn flush_due_stream_snapshots(&self) {
        let now = tokio::time::Instant::now();
        let due: Vec<String> = {
            let Ok(slots) = self.stream_snapshots.slots.lock() else {
                return;
            };
            slots
                .iter()
                .filter(|(_, slot)| slot.pending.is_some() && slot.next_flush <= now)
                .map(|(session_id, _)| session_id.clone())
                .collect()
        };
        for session_id in due {
            self.flush_stream_snapshot(&session_id);
        }
    }

    /// Emits the newest queued text for a session, if it has not already been
    /// emitted. Called by the timed flusher and by every structural projection
    /// so ordering stays `text -> activity/approval/diff/terminal`.
    pub(crate) fn flush_stream_snapshot(&self, session_id: &str) {
        let pending = {
            let Ok(mut slots) = self.stream_snapshots.slots.lock() else {
                return;
            };
            let Some(slot) = slots.get_mut(session_id) else {
                return;
            };
            slot.last_touch = tokio::time::Instant::now();
            let Some(text) = slot.pending.take() else {
                return;
            };
            slot.next_flush = tokio::time::Instant::now() + Self::STREAM_SNAPSHOT_INTERVAL;
            if text == slot.last_emitted {
                return;
            }
            slot.last_emitted = text.clone();
            (slot.message_id.clone(), slot.turn_id.clone(), text)
        };
        self.emit_stream_snapshot_now(session_id, pending.0, pending.1, pending.2);
    }

    fn emit_stream_snapshot_now(
        &self,
        session_id: &str,
        message_id: String,
        turn_id: Option<String>,
        content: String,
    ) {
        if let Some(turn_id) = turn_id.as_deref()
            && self
                .session_domain
                .active_turn_id(session_id)
                .ok()
                .flatten()
                .as_deref()
                != Some(turn_id)
        {
            return;
        }
        self.publish_event(SessionEvent::MessageSnapshot(MessageSnapshotEvent {
            session_id: session_id.to_string(),
            message_id: message_id.clone(),
            content: content.clone(),
        }));
        if let Some(turn_id) = turn_id.as_deref()
            && let Err(error) = self.session_domain.project_agent_event(
                session_id,
                turn_id,
                AgentProjection::AssistantMessage {
                    message_id,
                    purpose: MessagePurpose::Final,
                    state: EntityState::Running,
                    content,
                },
            )
        {
            debug_log!(
                "[domain] failed to project streamed snapshot for session={session_id}: {error}"
            );
        }
    }

    fn enqueue_stream_snapshot(
        &self,
        session_id: &str,
        message_id: &str,
        content: &str,
        turn_id: Option<String>,
    ) {
        let now = tokio::time::Instant::now();
        let mut superseded = None;
        let flush_now;
        let mut deferred = false;
        {
            let Ok(mut slots) = self.stream_snapshots.slots.lock() else {
                return;
            };
            match slots.get_mut(session_id) {
                Some(slot) if slot.message_id == message_id => {
                    if slot.pending.is_none() && slot.last_emitted == content {
                        return;
                    }
                    slot.pending = Some(content.to_string());
                    slot.turn_id = turn_id.or_else(|| slot.turn_id.clone());
                    slot.last_touch = now;
                    flush_now = slot.next_flush <= now;
                    deferred = !flush_now;
                }
                Some(slot) => {
                    if let Some(text) = slot.pending.take()
                        && text != slot.last_emitted
                    {
                        slot.last_emitted = text.clone();
                        superseded = Some((slot.message_id.clone(), slot.turn_id.clone(), text));
                    }
                    slot.message_id = message_id.to_string();
                    slot.turn_id = turn_id;
                    slot.pending = Some(content.to_string());
                    slot.last_emitted.clear();
                    slot.next_flush = now;
                    slot.last_touch = now;
                    flush_now = true;
                }
                None => {
                    slots.insert(
                        session_id.to_string(),
                        StreamSnapshotSlot {
                            message_id: message_id.to_string(),
                            turn_id,
                            pending: Some(content.to_string()),
                            last_emitted: String::new(),
                            next_flush: now,
                            last_touch: now,
                        },
                    );
                    flush_now = true;
                }
            }
        }
        if let Some((message_id, turn_id, text)) = superseded {
            self.emit_stream_snapshot_now(session_id, message_id, turn_id, text);
        }
        if flush_now {
            self.flush_stream_snapshot(session_id);
        } else if deferred {
            self.stream_snapshots.notify.notify_one();
        }
    }

    #[cfg(test)]
    pub fn replay_events_after(&self, event_id: u64) -> EventReplay {
        let Ok(stream) = self.event_stream.lock() else {
            return EventReplay::SyncRequired;
        };
        replay_events_from_stream(&stream, event_id)
    }

    /// Resolve provider configuration for a message based on priority:
    /// 1. Message-level provider_id
    /// 2. Session-level provider_id
    /// 3. Project-level provider (highest priority enabled provider matching agent format)
    /// 4. Global provider (highest priority enabled provider matching agent format)
    pub async fn resolve_provider_config(
        &self,
        session: &SessionSummary,
        message_provider_id: &Option<String>,
    ) -> Option<ResolvedProviderConfig> {
        let settings = self.agent_runtime_settings().await;
        let agent = session.agent;
        let requested_provider_id = message_provider_id
            .clone()
            .or_else(|| session.provider_id.clone());

        // Helper: check if a format is compatible with the agent
        let is_format_compatible = |format: &ApiFormat| match agent {
            AgentKind::ClaudeCode => *format == ApiFormat::AnthropicMessages,
            AgentKind::Codex => *format == ApiFormat::Codex,
            AgentKind::OpenCode => {
                *format == ApiFormat::OpenAiCompatible
                    || *format == ApiFormat::AnthropicMessages
                    || *format == ApiFormat::Codex
                    || *format == ApiFormat::Acp
            }
            AgentKind::Acp => *format == ApiFormat::Acp,
            AgentKind::Pi => {
                *format == ApiFormat::OpenAiCompatible
                    || *format == ApiFormat::AnthropicMessages
                    || *format == ApiFormat::Codex
            }
            AgentKind::Custom => *format == ApiFormat::OpenAiCompatible,
        };

        // Helper: find best provider from a list
        let find_best_provider =
            |providers: &[ModelProviderConfig]| -> Option<ResolvedProviderConfig> {
                providers
                    .iter()
                    .filter(|p| p.enabled)
                    .filter(|p| is_format_compatible(&p.format))
                    .min_by_key(|p| p.priority)
                    .map(|p| {
                        let mut config = ResolvedProviderConfig {
                            base_url: p.base_url.clone(),
                            api_key: p.api_key.clone(),
                            model: p.model.clone(),
                            format: p.format,
                            acp_profile: None,
                            provider_id: Some(p.id.clone()),
                            extra_headers: Vec::new(),
                            acp_command: None,
                            acp_args: Vec::new(),
                            acp_env: Vec::new(),
                            opencode_provider_name: match p.format {
                                ApiFormat::AnthropicMessages => {
                                    Some("omni-bridge-anthropic".to_string())
                                }
                                ApiFormat::Codex => Some("omni-bridge-codex".to_string()),
                                ApiFormat::Acp => Some("omni-bridge-acp".to_string()),
                                _ => Some("omni-bridge".to_string()),
                            },
                        };
                        if let Some(model) = &session.model {
                            config.model = Some(model.clone());
                        }
                        config
                    })
            };

        let find_best_acp_server = || -> Option<ResolvedProviderConfig> {
            settings
                .acp_servers
                .iter()
                .filter(|server| server.enabled)
                .min_by_key(|server| server.priority)
                .map(|server| {
                    let mut config = ResolvedProviderConfig {
                        base_url: server.endpoint.clone().unwrap_or_default(),
                        api_key: server.auth_token.clone(),
                        model: server.default_model.clone(),
                        format: ApiFormat::Acp,
                        acp_profile: Some(server.profile),
                        provider_id: Some(server.id.clone()),
                        extra_headers: server
                            .headers
                            .iter()
                            .map(|header| (header.key.clone(), header.value.clone()))
                            .collect(),
                        acp_command: server.command.clone(),
                        acp_args: server.args.clone(),
                        acp_env: server
                            .env
                            .iter()
                            .map(|entry| (entry.key.clone(), entry.value.clone()))
                            .collect(),
                        opencode_provider_name: Some("omni-bridge-acp".to_string()),
                    };
                    if let Some(model) = &session.model {
                        config.model = Some(model.clone());
                    }
                    config
                })
        };

        // Message/session provider handling:
        // - missing provider_id => do not resolve any bridge provider
        // - "AUTO" => use priority-based auto-selection
        // - explicit id => direct lookup, no fallback
        if let Some(provider_id) = requested_provider_id {
            if provider_id != AUTO_PROVIDER_ID {
                debug_log!("[provider] looking up explicit provider_id={provider_id}");
                if agent == AgentKind::Acp {
                    if let Some(config) = settings
                        .acp_servers
                        .iter()
                        .find(|server| {
                            server.id == provider_id
                                && (!crate::agent_runtime_plugins::is_plugin_provider(&server.id)
                                    || server.enabled)
                        })
                        .map(|server| {
                            let mut config = ResolvedProviderConfig {
                                base_url: server.endpoint.clone().unwrap_or_default(),
                                api_key: server.auth_token.clone(),
                                model: server.default_model.clone(),
                                format: ApiFormat::Acp,
                                acp_profile: Some(server.profile),
                                provider_id: Some(server.id.clone()),
                                extra_headers: server
                                    .headers
                                    .iter()
                                    .map(|header| (header.key.clone(), header.value.clone()))
                                    .collect(),
                                acp_command: server.command.clone(),
                                acp_args: server.args.clone(),
                                acp_env: server
                                    .env
                                    .iter()
                                    .map(|entry| (entry.key.clone(), entry.value.clone()))
                                    .collect(),
                                opencode_provider_name: Some("omni-bridge-acp".to_string()),
                            };
                            if let Some(model) = &session.model {
                                config.model = Some(model.clone());
                            }
                            config
                        })
                    {
                        return Some(config);
                    }
                }
                if let Some(mut config) = self
                    .find_provider_by_id(&provider_id, agent, &settings)
                    .await
                {
                    if let Some(model) = &session.model {
                        config.model = Some(model.clone());
                    }
                    debug_log!(
                        "[provider] resolved explicit provider: base_url={} model={:?} format={:?}",
                        config.base_url,
                        config.model,
                        config.format
                    );
                    return Some(config);
                }
                eprintln!("[provider] error: provider_id={provider_id} not found in settings");
                return None;
            }
            debug_log!("[provider] explicit AUTO provider requested");
        } else {
            debug_log!(
                "[provider] no provider_id requested for session={}; skipping bridge provider resolution",
                session.id
            );
            return None;
        }

        if agent == AgentKind::Acp {
            return find_best_acp_server();
        }

        // 3. Project-level providers
        if let Some(project_providers) = self.load_project_providers(&session.project_id).await {
            if let Some(config) = find_best_provider(&project_providers) {
                debug_log!(
                    "[provider] using project-level provider for session={}: base_url={} format={:?}",
                    session.id,
                    config.base_url,
                    config.format
                );
                return Some(config);
            }
        }

        // 4. Global providers (sorted by priority)
        let config = find_best_provider(&settings.model_providers);
        if let Some(ref c) = config {
            debug_log!(
                "[provider] using global provider: base_url={} model={:?} format={:?}",
                c.base_url,
                c.model,
                c.format
            );
        }
        config
    }

    /// Load project-level provider configuration from .omni-code/providers.json
    async fn load_project_providers(&self, project_id: &str) -> Option<Vec<ModelProviderConfig>> {
        let project_root = self.find_project(project_id).await?.root_path;
        let config_path = std::path::PathBuf::from(&project_root)
            .join(".omni-code")
            .join("providers.json");

        if !config_path.exists() {
            return None;
        }

        match tokio::fs::read_to_string(&config_path).await {
            Ok(body) => match serde_json::from_str::<Vec<ModelProviderConfig>>(&body) {
                Ok(providers) => {
                    debug_log!(
                        "[provider] loaded {} project-level providers from {}",
                        providers.len(),
                        config_path.display()
                    );
                    Some(providers)
                }
                Err(error) => {
                    debug_log!(
                        "[provider] warning: failed to parse {}: {}",
                        config_path.display(),
                        error
                    );
                    None
                }
            },
            Err(error) => {
                debug_log!(
                    "[provider] warning: failed to read {}: {}",
                    config_path.display(),
                    error
                );
                None
            }
        }
    }

    /// Find a provider by ID and validate it's compatible with the agent
    async fn find_provider_by_id(
        &self,
        provider_id: &str,
        agent: AgentKind,
        settings: &BridgeSettings,
    ) -> Option<ResolvedProviderConfig> {
        let provider = settings
            .model_providers
            .iter()
            .find(|p| p.id == provider_id)?;

        // Validate format compatibility
        let is_compatible = match agent {
            AgentKind::ClaudeCode => provider.format == ApiFormat::AnthropicMessages,
            AgentKind::Codex => provider.format == ApiFormat::Codex,
            AgentKind::OpenCode => {
                provider.format == ApiFormat::OpenAiCompatible
                    || provider.format == ApiFormat::AnthropicMessages
                    || provider.format == ApiFormat::Codex
                    || provider.format == ApiFormat::Acp
            }
            AgentKind::Acp => provider.format == ApiFormat::Acp,
            AgentKind::Pi => {
                provider.format == ApiFormat::OpenAiCompatible
                    || provider.format == ApiFormat::AnthropicMessages
                    || provider.format == ApiFormat::Codex
            }
            AgentKind::Custom => provider.format == ApiFormat::OpenAiCompatible,
        };

        if !is_compatible {
            debug_log!(
                "[provider] warning: provider {} format {:?} is not compatible with agent {:?}",
                provider_id,
                provider.format,
                agent
            );
            // Allow it anyway but log warning
        }

        Some(ResolvedProviderConfig {
            base_url: provider.base_url.clone(),
            api_key: provider.api_key.clone(),
            model: provider.model.clone(),
            format: provider.format,
            acp_profile: None,
            provider_id: Some(provider_id.to_string()),
            extra_headers: Vec::new(),
            acp_command: None,
            acp_args: Vec::new(),
            acp_env: Vec::new(),
            opencode_provider_name: match provider.format {
                ApiFormat::AnthropicMessages => Some("omni-bridge-anthropic".to_string()),
                ApiFormat::Codex => Some("omni-bridge-codex".to_string()),
                ApiFormat::Acp => Some("omni-bridge-acp".to_string()),
                _ => Some("omni-bridge".to_string()),
            },
        })
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn send_message(
        self: &Arc<Self>,
        session_id: &str,
        input: SendMessageInput,
    ) -> Result<(ChatMessage, ChatMessage), String> {
        self.send_message_with_approval_language(session_id, input, None)
            .await
    }

    pub async fn send_message_with_approval_language(
        self: &Arc<Self>,
        session_id: &str,
        input: SendMessageInput,
        approval_language: Option<String>,
    ) -> Result<(ChatMessage, ChatMessage), String> {
        let domain_turn_id = DOMAIN_TURN_ID.try_with(Clone::clone).ok();
        let client_message_id = input
            .client_message_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned);
        let cached = if let Some(client_message_id) = &client_message_id {
            self.client_message_results
                .read()
                .await
                .get(&(session_id.to_string(), client_message_id.clone()))
                .cloned()
        } else {
            None
        };
        if let Some(result) = &cached
            && !domain_turn_id
                .as_deref()
                .map(|turn_id| self.session_domain.can_resume_pre_handoff_dispatch(turn_id))
                .transpose()?
                .unwrap_or(false)
        {
            return Ok(result.clone());
        }
        let mut already_processing = false;
        self.update_runtime_state(session_id, |entry| {
            if let Some(expected) = &domain_turn_id
                && self
                    .session_domain
                    .active_turn_id(session_id)
                    .ok()
                    .flatten()
                    .as_ref()
                    != Some(expected)
            {
                already_processing = true;
                return;
            }
            if entry.turn_in_flight {
                already_processing = true;
                return;
            }
            entry.turn_in_flight = true;
            entry.background_processes = Weak::new();
            entry.interrupted = false;
            entry.interruption_reason = None;
            entry.current_turn_id = domain_turn_id.clone();
            entry.submitted_approval = None;
            entry.last_resolved_approval_request_id = None;
        })
        .await;
        if already_processing {
            return Err("session is already processing a message".to_string());
        }

        let selected_model = input
            .model
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned);
        if let Some(model) = selected_model.clone()
            && let Err(error) = self
                .update_session_settings(session_id, None, None, Some(Some(model)))
                .await
        {
            self.finish_turn(session_id).await;
            return Err(error);
        }

        let session_snapshot = self
            .find_session(session_id)
            .await
            .ok_or_else(|| format!("unknown session: {session_id}"));
        let session_snapshot = match session_snapshot {
            Ok(session) => session,
            Err(error) => {
                self.finish_turn(session_id).await;
                return Err(error);
            }
        };
        if session_snapshot.agent == AgentKind::Acp
            && let Some(bound) = session_snapshot
                .provider_id
                .as_deref()
                .filter(|id| crate::agent_runtime_plugins::is_plugin_provider(id))
            && input.provider_id.as_deref().is_some_and(|id| id != bound)
        {
            self.finish_turn(session_id).await;
            return Err("This session is bound to an Agent runtime plugin".into());
        }
        let bound_runtime_plugin = self.session_runtime_plugin_id(session_id)?;
        let runtime_available = if let Some(id) = bound_runtime_plugin.as_deref() {
            crate::agent_runtime_plugins::ensure_plugin_for_kind(
                &self.settings.get().await,
                id,
                session_snapshot.agent,
            )
            .map_err(|error| error.to_string())
        } else if matches!(
            session_snapshot.agent,
            AgentKind::Codex | AgentKind::ClaudeCode
        ) {
            self.native_agent_launch_for_session(session_snapshot.agent, Some(session_id))
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        } else {
            crate::agent_runtime_plugins::ensure_enabled(
                &self.settings.get().await,
                session_snapshot.agent,
                input
                    .provider_id
                    .as_deref()
                    .or(session_snapshot.provider_id.as_deref()),
            )
        };
        if let Err(error) = runtime_available {
            self.finish_turn(session_id).await;
            return Err(error);
        }
        if let Err(error) = self.clear_session_unread(session_id).await {
            self.finish_turn(session_id).await;
            return Err(error);
        }

        if matches!(session_snapshot.agent, AgentKind::Custom) && bound_runtime_plugin.is_none() {
            let user_message = ChatMessage {
                assistant_phase: None,
                id: if domain_turn_id.is_some() {
                    client_message_id
                        .clone()
                        .unwrap_or_else(|| Uuid::new_v4().to_string())
                } else {
                    Uuid::new_v4().to_string()
                },
                session_id: session_id.to_string(),
                role: MessageRole::User,
                content: decorate_user_content(&input),
                created_at: Utc::now(),
            };
            self.ensure_inbox_seeded(session_id, session_snapshot.agent)
                .await;
            self.push_message(user_message.clone()).await;
            self.patch_session(
                session_id,
                SessionStatus::Idle,
                Some(user_message.content.clone()),
            )
            .await;
            self.finish_turn(session_id).await;
            if let Some(client_message_id) = client_message_id {
                self.client_message_results.write().await.insert(
                    (session_id.to_string(), client_message_id),
                    (user_message.clone(), user_message.clone()),
                );
            }
            self.publish_event(SessionEvent::MessageCreated(user_message.clone()));
            self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
                session_id: session_id.to_string(),
                status: SessionStatus::Idle,
                error_message: None,
            }));
            self.project_agent_event(
                session_id,
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                },
            );
            return Ok((user_message.clone(), user_message));
        }

        let user_message = ChatMessage {
            assistant_phase: None,
            id: if domain_turn_id.is_some() {
                client_message_id
                    .clone()
                    .unwrap_or_else(|| Uuid::new_v4().to_string())
            } else {
                Uuid::new_v4().to_string()
            },
            session_id: session_id.to_string(),
            role: MessageRole::User,
            content: decorate_user_content(&input),
            created_at: Utc::now(),
        };
        let mut system_prompt = input
            .system_prompt
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        match self
            .project_runtimes
            .agent_instructions(self, session_id, &session_snapshot.project_id)
            .await
        {
            Ok(Some(instructions)) => {
                system_prompt = Some(match system_prompt {
                    Some(prompt) => format!("{prompt}\n\n{instructions}"),
                    None => instructions,
                });
            }
            Ok(None) => {}
            Err(error) => {
                debug_log!("[project-runtime] Agent context unavailable: {error:#}");
            }
        }
        debug_log!(
            "[messages] send session={session_id} input_mode={:?} system_prompt_present={} system_prompt_len={} message_provider_id={:?} session_provider_id={:?} reasoning_effort={:?}",
            input.input_mode,
            system_prompt.is_some(),
            system_prompt.as_ref().map(|value| value.len()).unwrap_or(0),
            input.provider_id,
            session_snapshot.provider_id,
            input.reasoning_effort.or(session_snapshot.reasoning_effort),
        );
        let pending_reply = ChatMessage {
            assistant_phase: None,
            id: Uuid::new_v4().to_string(),
            session_id: session_id.to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            created_at: Utc::now(),
        };

        let (user_message, pending_reply) = if let Some(pair) = cached {
            pair
        } else {
            self.ensure_inbox_seeded(session_id, session_snapshot.agent)
                .await;
            self.push_message(user_message.clone()).await;
            self.push_message(pending_reply.clone()).await;
            if let Some(client_message_id) = client_message_id {
                self.client_message_results.write().await.insert(
                    (session_id.to_string(), client_message_id),
                    (user_message.clone(), pending_reply.clone()),
                );
            }
            self.publish_event(SessionEvent::MessageCreated(user_message.clone()));
            self.publish_event(SessionEvent::MessageCreated(pending_reply.clone()));
            (user_message, pending_reply)
        };
        self.patch_session(
            session_id,
            SessionStatus::Running,
            Some(user_message.content.clone()),
        )
        .await;
        self.clear_pending_approval(session_id).await;
        self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: session_id.to_string(),
            status: SessionStatus::Running,
            error_message: None,
        }));
        if session_snapshot.agent != AgentKind::Codex {
            self.project_agent_event(
                session_id,
                AgentProjection::TurnStatus {
                    status: TurnStatus::Running,
                    error: None,
                },
            );
        }
        // Resolve provider configuration
        let provider_config = self
            .resolve_provider_config(&session_snapshot, &input.provider_id)
            .await;
        if let Some(ref config) = provider_config {
            debug_log!(
                "[provider] resolved provider for session={session_id}: base_url={} model={:?} format={:?}",
                config.base_url,
                config.model,
                config.format
            );
        } else {
            self.set_codex_provider_name(session_id, None).await;
            self.set_codex_model(session_id, None).await;
            self.set_claude_provider_id(session_id, None).await;
            self.set_claude_model(session_id, None).await;
        }

        let state = Arc::clone(self);
        let reasoning_effort = input.reasoning_effort.or(session_snapshot.reasoning_effort);
        let Some(provider) = self.provider_for_agent(session_snapshot.agent) else {
            let error = format!("unsupported agent: {:?}", session_snapshot.agent);
            self.fail_session(session_id, error.clone()).await;
            self.finish_turn(session_id).await;
            return Err(error);
        };
        let session_id = session_id.to_string();
        let session_id_for_task = session_id.clone();
        let user_message_for_task = user_message.clone();
        let pending_reply_for_task = pending_reply.clone();
        let domain_turn_id_for_runtime = domain_turn_id.clone();
        let worker_state = Arc::clone(&state);
        let worker_turn_id = domain_turn_id.clone();
        let worker_approval_language = approval_language.clone();
        let worker = tokio::spawn(async move {
            let run = async {
                let resources = worker_state
                    .agent_resources
                    .for_session(&session_snapshot)
                    .await?;
                crate::agent_resources::TURN_POLICY
                    .scope(
                        resources,
                        provider.run_session(
                            worker_state.clone(),
                            session_snapshot,
                            user_message_for_task,
                            system_prompt,
                            pending_reply_for_task,
                            provider_config,
                            reasoning_effort,
                        ),
                    )
                    .await
            };
            let run = async {
                if let Some(turn_id) = worker_turn_id {
                    DOMAIN_TURN_ID.scope(turn_id, run).await
                } else {
                    run.await
                }
            };
            if let Some(language) = worker_approval_language {
                APPROVAL_LANGUAGE.scope(language, run).await
            } else {
                run.await
            }
        });
        let abort_handle = worker.abort_handle();
        tokio::spawn(async move {
            let cleanup = async {
                match worker.await {
                    Ok(Ok(())) => {}
                    Ok(Err(error))
                        if error.is::<crate::adapter::NativeOutcomeCommitError>()
                            && DOMAIN_TURN_ID.try_with(|_| ()).is_ok() =>
                    {
                        eprintln!(
                            "[session] could not commit native outcome for {session_id_for_task}: {error}"
                        );
                    }
                    Ok(Err(error)) => {
                        let message = format!("{error:#}");
                        eprintln!(
                            "[session] session={} failed: {}",
                            session_id_for_task, message
                        );
                        state.fail_session(&session_id_for_task, message).await;
                    }
                    Err(error) if error.is_cancelled() => {}
                    Err(error) => {
                        let message = format!("provider task terminated unexpectedly: {error}");
                        eprintln!(
                            "[session] session={} failed: {message}",
                            session_id_for_task
                        );
                        state.fail_session(&session_id_for_task, message).await;
                    }
                }
                state.finish_turn(&session_id_for_task).await;
                state.clear_approval_sender(&session_id_for_task).await;
            };
            if let Some(turn_id) = domain_turn_id {
                DOMAIN_TURN_ID.scope(turn_id, cleanup).await;
            } else {
                cleanup.await;
            }
        });
        if let Some(turn_id) = domain_turn_id_for_runtime {
            self.set_turn_abort_for_turn(&session_id, &turn_id, Some(abort_handle))
                .await;
        } else {
            self.set_turn_abort(&session_id, Some(abort_handle)).await;
        }

        Ok((user_message, pending_reply))
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn send_domain_message(
        self: &Arc<Self>,
        session_id: &str,
        turn_id: &str,
        input: SendMessageInput,
    ) -> Result<(ChatMessage, ChatMessage), String> {
        DOMAIN_TURN_ID
            .scope(turn_id.to_string(), self.send_message(session_id, input))
            .await
    }

    pub async fn send_domain_message_with_approval_language(
        self: &Arc<Self>,
        session_id: &str,
        turn_id: &str,
        input: SendMessageInput,
        approval_language: Option<String>,
    ) -> Result<(ChatMessage, ChatMessage), String> {
        DOMAIN_TURN_ID
            .scope(
                turn_id.to_string(),
                self.send_message_with_approval_language(session_id, input, approval_language),
            )
            .await
    }

    #[cfg(test)]
    pub async fn cancel_turn(&self, session_id: &str) -> Result<bool, String> {
        self.cancel_turn_if_current(session_id, None).await
    }

    pub(crate) async fn request_domain_cancel(
        &self,
        session_id: &str,
        turn_id: &str,
        command_id: &str,
    ) -> Result<crate::session_domain::CancelTurnResult, DomainStoreError> {
        if crate::workspace_agent::session_management::is_deleted(self, session_id).await {
            return Err(DomainStoreError::NotFound(
                "Session no longer exists".into(),
            ));
        }
        let mut runtime = self.runtime.lock().await;
        let has_current_sender = runtime.get(session_id).is_some_and(|entry| {
            entry.current_turn_id.as_deref() == Some(turn_id)
                && entry
                    .cancel_tx
                    .as_ref()
                    .is_some_and(|sender| !sender.is_closed())
        });
        if !has_current_sender
            && self
                .session_domain
                .active_turn_id(session_id)
                .map_err(DomainStoreError::Storage)?
                .as_deref()
                == Some(turn_id)
        {
            drop(runtime);
            self.reconcile_unconfirmed_codex_turns(Some(session_id))
                .await
                .map_err(DomainStoreError::Storage)?;
            runtime = self.runtime.lock().await;
        }
        let sender = runtime
            .get(session_id)
            .filter(|entry| entry.current_turn_id.as_deref() == Some(turn_id))
            .and_then(|entry| entry.cancel_tx.as_ref());
        let (mut receipt, should_dispatch, finalize_pre_handoff) = self
            .session_domain
            .accept_cancel(session_id, turn_id, command_id, sender.is_some())?;
        if finalize_pre_handoff {
            // The turn never crossed the agent boundary, so there is no
            // execution process to signal. Finish the cancellation here.
            self.finish_native_cancel(session_id)
                .await
                .map_err(DomainStoreError::Storage)?;
            receipt.status = crate::session_domain::CancelStatus::Cancelled;
            receipt.reason = None;
            return Ok(receipt);
        }
        if should_dispatch && sender.is_none_or(|sender| sender.send(()).is_err()) {
            let reason = "The execution tool is no longer receiving stop requests";
            self.session_domain
                .reject_cancel(session_id, turn_id, reason)?;
            receipt.status = crate::session_domain::CancelStatus::Rejected;
            receipt.reason = Some(reason.into());
        }
        Ok(receipt)
    }

    pub(crate) fn reject_native_cancel(&self, session_id: &str, reason: &str) {
        if let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone)
            && let Err(error) = self
                .session_domain
                .reject_cancel(session_id, &turn_id, reason)
        {
            eprintln!("Unable to record rejected stop request for {session_id}: {error}");
        }
    }

    pub(crate) async fn finish_native_cancel(&self, session_id: &str) -> Result<(), String> {
        if !self.bound_domain_turn_is_active(session_id) {
            return Ok(());
        }
        self.try_project_agent_event(
            session_id,
            AgentProjection::TurnStatus {
                status: TurnStatus::Cancelled,
                error: None,
            },
        )?;
        self.clear_pending_approval(session_id).await;
        let preview = self.latest_assistant_preview(session_id).await;
        self.patch_session(session_id, SessionStatus::Interrupted, preview)
            .await;
        self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: session_id.to_owned(),
            status: SessionStatus::Interrupted,
            error_message: None,
        }));
        Ok(())
    }

    pub async fn cancel_turn_if_current(
        &self,
        session_id: &str,
        expected_turn_id: Option<&str>,
    ) -> Result<bool, String> {
        let canonical_session_id = self.resolve_session_id(session_id).await;
        let session_snapshot = self
            .find_session(&canonical_session_id)
            .await
            .ok_or_else(|| format!("unknown session: {session_id}"))?;
        let runtime_session_ref = self.provider_session_ref(&canonical_session_id).await;
        let cancelled_domain_turn_id = self
            .session_domain
            .session_state(&canonical_session_id)?
            .and_then(|snapshot| snapshot.session.active_turn_id);
        let stale_running_without_runtime = matches!(
            session_snapshot.status,
            SessionStatus::Running | SessionStatus::AwaitingApproval
        );
        let (abort_handle, cancel_tx, should_interrupt, should_try_provider_cancel) = {
            let mut runtime = self.runtime.lock().await;
            if let Some(expected) = expected_turn_id {
                let current = self
                    .session_domain
                    .session_state(&canonical_session_id)?
                    .and_then(|snapshot| snapshot.session.active_turn_id);
                if current.as_deref() != Some(expected) {
                    return Err(
                        "The active turn changed. Refresh the session before recovering it."
                            .to_string(),
                    );
                }
            }
            let entry = runtime
                .entry(canonical_session_id.clone())
                .or_insert_with(SessionRuntimeState::default);
            let abort_handle = entry.turn_abort.take();
            let cancel_tx = entry.cancel_tx.take();
            entry.execution_check_tx = None;
            entry.steering_tx = None;
            let had_active_turn = entry.turn_in_flight || abort_handle.is_some();
            let had_detached_running = Self::is_detached_running(entry);
            let should_interrupt = had_active_turn
                || had_detached_running
                || stale_running_without_runtime
                || cancelled_domain_turn_id.is_some();
            let should_try_provider_cancel = runtime_session_ref.is_some() && !had_active_turn;
            entry.turn_in_flight = false;
            entry.approval_tx = None;
            entry.pending_approval = None;
            if should_interrupt {
                entry.interrupted = true;
                entry.interruption_reason = Some("client_cancel".to_string());
            }
            let snapshot = runtime
                .iter()
                .map(|(session_id, state)| (session_id.clone(), state.to_persisted()))
                .collect::<HashMap<_, _>>();
            drop(runtime);
            if let Err(error) = write_persisted_runtime(&self.runtime_store_path, &snapshot).await {
                eprintln!(
                    "failed to persist session runtime metadata at {}: {error}",
                    self.runtime_store_path.display()
                );
            }
            (
                abort_handle,
                cancel_tx,
                should_interrupt,
                should_try_provider_cancel,
            )
        };

        // Commit cancellation before notifying the provider. A fast interrupt
        // response can otherwise finish the domain turn during the grace period.
        if should_interrupt && let Some(turn_id) = cancelled_domain_turn_id.as_deref() {
            self.flush_stream_snapshot(&canonical_session_id);
            self.session_domain.project_agent_event(
                &canonical_session_id,
                turn_id,
                AgentProjection::TurnStatus {
                    status: TurnStatus::Cancelled,
                    error: None,
                },
            )?;
        }
        if let Some(cancel_tx) = cancel_tx {
            let _ = cancel_tx.send(());
            if let Some(handle) = abort_handle.as_ref() {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                while !handle.is_finished() && tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            } else {
                // Legacy runtimes have no join handle. Let the cancellation
                // receiver observe the signal before publishing final status.
                tokio::task::yield_now().await;
            }
        }

        if let Some(abort_handle) = abort_handle {
            if !abort_handle.is_finished() {
                abort_handle.abort();
            }
            // Abort is asynchronous; recovery must wait for the old task to exit.
            while !abort_handle.is_finished() {
                tokio::task::yield_now().await;
            }
        }

        let provider_cancelled = if should_try_provider_cancel {
            match self.provider_for_agent(session_snapshot.agent) {
                Some(provider) => provider
                    .cancel_session(&canonical_session_id, runtime_session_ref.as_deref())
                    .await
                    .map_err(|error| error.to_string())?,
                None => false,
            }
        } else {
            false
        };

        debug_log!(
            "[cancel] session={canonical_session_id} interrupted={} provider_cancel={} result={}",
            should_interrupt,
            provider_cancelled,
            should_interrupt || provider_cancelled,
        );

        if should_interrupt || provider_cancelled {
            let active_turn_id = self
                .session_domain
                .session_state(&canonical_session_id)?
                .and_then(|snapshot| snapshot.session.active_turn_id);
            if active_turn_id.is_some() && active_turn_id != cancelled_domain_turn_id {
                return Ok(true);
            }
            let preview = self
                .latest_assistant_preview(&canonical_session_id)
                .await
                .or(Some("本次运行已中断，可继续发送消息恢复。".to_string()));
            self.patch_session(&canonical_session_id, SessionStatus::Interrupted, preview)
                .await;
            self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
                session_id: canonical_session_id.clone(),
                status: SessionStatus::Interrupted,
                error_message: None,
            }));
            if !should_interrupt {
                self.project_active_turn_event(
                    &canonical_session_id,
                    AgentProjection::TurnStatus {
                        status: TurnStatus::Cancelled,
                        error: None,
                    },
                );
            }
        }
        Ok(should_interrupt || provider_cancelled)
    }

    pub async fn submit_approval(
        &self,
        session_id: &str,
        request_id: &str,
        choice: ApprovalChoice,
    ) -> Result<(), String> {
        self.forward_approval(session_id, request_id, choice, None)
            .await
    }

    pub(crate) async fn request_domain_approval(
        self: &Arc<Self>,
        session_id: &str,
        turn_id: &str,
        request_id: &str,
        command_id: &str,
        choice: ApprovalChoice,
    ) -> Result<(crate::session_domain::ApprovalDecisionResult, bool), DomainStoreError> {
        if crate::workspace_agent::session_management::is_deleted(self, session_id).await {
            return Err(DomainStoreError::NotFound(
                "Session no longer exists".into(),
            ));
        }
        let (receipt, dispatch) = self.session_domain.accept_approval_decision(
            session_id,
            turn_id,
            request_id,
            command_id,
            choice.clone(),
        )?;
        if dispatch {
            let state = Arc::clone(self);
            let (session, turn, request) = (
                session_id.to_owned(),
                turn_id.to_owned(),
                request_id.to_owned(),
            );
            tokio::spawn(async move {
                let result = state
                    .forward_approval(&session, &request, choice, Some(&turn))
                    .await;
                if let Err(reason) = result
                    && let Err(error) = state
                        .session_domain
                        .reject_approval_decision(&session, &turn, &request, &reason)
                {
                    eprintln!("Unable to record rejected approval for {session}: {error}");
                }
            });
        }
        Ok((receipt, dispatch))
    }

    pub(crate) fn approval_requires_confirmation(
        &self,
        session_id: &str,
        request_id: &str,
    ) -> bool {
        let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) else {
            return false;
        };
        self.session_domain
            .event_snapshot(session_id, Some(&turn_id))
            .ok()
            .flatten()
            .and_then(|(_, turn)| turn)
            .is_some_and(|turn| {
                turn.segments
                    .iter()
                    .flat_map(|segment| &segment.activities)
                    .any(|activity| {
                        activity.id == request_id
                            && activity.kind == ActivityKind::Approval
                            && activity.payload.get("submitted_choice").is_some()
                    })
            })
    }

    async fn forward_approval(
        &self,
        session_id: &str,
        request_id: &str,
        choice: ApprovalChoice,
        expected_turn_id: Option<&str>,
    ) -> Result<(), String> {
        debug_log!("[approval] submit session={session_id} request={request_id} choice={choice:?}");
        let always_allow_command = {
            let mut runtime = self.runtime.lock().await;
            let session = runtime
                .get_mut(session_id)
                .ok_or_else(|| format!("unknown session: {session_id}"))?;
            if let Some(expected) = expected_turn_id
                && (session.current_turn_id.as_deref() != Some(expected)
                    || self.session_domain.active_turn_id(session_id)?.as_deref() != Some(expected))
            {
                return Err("The active turn changed".into());
            }
            if let Some((_, submitted)) = session
                .submitted_approval
                .as_ref()
                .filter(|(id, _)| id == request_id)
            {
                return if *submitted == choice {
                    Ok(())
                } else {
                    Err("another device already submitted a decision for this request".into())
                };
            }
            let already_resolved =
                session.last_resolved_approval_request_id.as_deref() == Some(request_id);
            let pending = match session.pending_approval.as_ref() {
                Some(pending) => pending,
                None if already_resolved => return Ok(()),
                None => return Err("no pending approval for this session".to_string()),
            };
            if pending.request_id != request_id {
                if already_resolved {
                    return Ok(());
                }
                return Err(format!("unknown approval request: {request_id}"));
            }
            if !pending.resolvable {
                return Err("this approval request cannot be resolved from client".to_string());
            }
            let sender = session
                .approval_tx
                .as_ref()
                .ok_or("approval channel is not available")?;
            let command = (expected_turn_id.is_none()
                && matches!(choice, ApprovalChoice::AlwaysAllow))
            .then(|| pending.command.clone())
            .flatten();
            sender
                .send(choice.clone())
                .map_err(|_| "failed to forward approval to provider process")?;
            session.submitted_approval = Some((request_id.to_owned(), choice));
            command
        };

        if let Some(command) = always_allow_command {
            let project_root = self.project_root_path_for_session(session_id).await?;
            self.remember_ai_approval_rule(std::path::Path::new(&project_root), &command)
                .await?;
        }

        Ok(())
    }

    pub async fn summarize_reply(
        self: &Arc<Self>,
        session_id: &str,
        content: String,
    ) -> Result<String, String> {
        let session = self
            .find_session(session_id)
            .await
            .ok_or_else(|| format!("unknown session: {session_id}"))?;
        let provider = self
            .provider_for_agent(session.agent)
            .ok_or_else(|| format!("unsupported agent: {:?}", session.agent))?;

        provider
            .summarize_reply(Arc::clone(self), session, content)
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn register_push_device(
        &self,
        client_id: &str,
        input: RegisterPushDeviceInput,
    ) -> PushDeviceRegistration {
        let device = PushDeviceRegistration {
            client_id: client_id.to_string(),
            platform: input.platform,
            manufacturer: input.manufacturer,
            model: input.model,
            app_version: input.app_version,
            fcm_token: input
                .fcm_token
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            mi_push_reg_id: input
                .mi_push_reg_id
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            disabled_notifications: ["approval", "reply", "input", "failure"]
                .into_iter()
                .filter(|kind| input.disabled_notifications.iter().any(|item| item == kind))
                .map(str::to_owned)
                .collect(),
            notification_sound_mode: input
                .notification_sound_mode
                .filter(|mode| matches!(mode.as_str(), "all" | "importantOnly" | "muted")),
            bridge_target: input.bridge_target.filter(|target| {
                target.len() == 64
                    && target
                        .bytes()
                        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            }),
            updated_at: Utc::now(),
        };

        {
            let mut devices = self.devices.write().await;
            // A regenerated client ID must not register the same physical
            // push destination twice.
            devices.retain(|existing_id, existing| {
                existing_id == client_id
                    || !(device.fcm_token.is_some() && device.fcm_token == existing.fcm_token
                        || device.mi_push_reg_id.is_some()
                            && device.mi_push_reg_id == existing.mi_push_reg_id)
            });
            devices.insert(client_id.to_string(), device.clone());
            save_device_registrations(&devices);
        }
        device
    }

    pub async fn emit_codex_commentary(&self, session_id: &str, item_id: &str, content: String) {
        if !self.bound_domain_turn_is_active(session_id) {
            return;
        }
        self.flush_stream_snapshot(session_id);
        let message_id = format!("codex-commentary-{item_id}");
        let message = ChatMessage {
            assistant_phase: Some(crate::models::AssistantPhase::Commentary),
            id: message_id.clone(),
            session_id: session_id.to_string(),
            role: MessageRole::Assistant,
            content: content.clone(),
            created_at: Utc::now(),
        };
        self.push_message(message.clone()).await;
        self.publish_event(SessionEvent::MessageCreated(message));
        self.project_agent_event(
            session_id,
            AgentProjection::AssistantMessage {
                message_id,
                purpose: MessagePurpose::Commentary,
                state: EntityState::Completed,
                content,
            },
        );
    }

    pub async fn emit_assistant_message_snapshot(
        &self,
        session_id: &str,
        message_id: &str,
        content: &str,
    ) {
        if !self.bound_domain_turn_is_active(session_id) {
            return;
        }
        let content = content.to_string();
        {
            let mut messages = self.messages.write().await;
            if let Some(message) = messages
                .get_mut(session_id)
                .map(Arc::make_mut)
                .and_then(|items| items.iter_mut().find(|item| item.id == message_id))
            {
                message.content = content.clone();
            }
        }
        let turn_id = DOMAIN_TURN_ID.try_with(Clone::clone).ok();
        self.enqueue_stream_snapshot(session_id, message_id, &content, turn_id);
    }

    pub async fn emit_system_message(&self, session_id: &str, content: impl Into<String>) {
        if !self.bound_domain_turn_is_active(session_id) {
            return;
        }
        let content = content.into().trim().to_string();
        if content.is_empty() {
            return;
        }

        self.emit_activity(
            session_id,
            classify_activity_kind(&content),
            content.clone(),
            None,
            Vec::new(),
            serde_json::json!({ "raw": content }),
        )
        .await;

        let message = ChatMessage {
            assistant_phase: None,
            id: Uuid::new_v4().to_string(),
            session_id: session_id.to_string(),
            role: MessageRole::System,
            content: content.clone(),
            created_at: Utc::now(),
        };
        self.push_message(message.clone()).await;
        if let Err(error) = self.schedule_session_metadata_write().await {
            eprintln!("failed to persist session activity: {error}");
        }
        self.publish_event(SessionEvent::MessageCreated(message));
    }

    pub async fn emit_progress(&self, session_id: &str, content: impl Into<String>) {
        let activity = crate::adapter::provider_activity_from_status(content);
        self.emit_provider_activity(session_id, activity).await;
    }

    pub async fn emit_provider_activity(
        &self,
        session_id: &str,
        activity: crate::adapter::ProviderActivity,
    ) {
        if !self.bound_domain_turn_is_active(session_id) {
            return;
        }
        let content = activity.title.trim().to_string();
        if content.is_empty() {
            return;
        }
        self.emit_activity_with_state(
            session_id,
            activity.correlation_key.as_deref().map(|key| {
                let turn_id = DOMAIN_TURN_ID.try_with(Clone::clone).unwrap_or_default();
                provider_activity_id(session_id, &turn_id, key)
            }),
            activity.kind,
            activity.state,
            content.clone(),
            None,
            Vec::new(),
            activity.payload,
        )
        .await;
        self.publish_provider_activity_message(session_id, content)
            .await;
    }

    async fn publish_provider_activity_message(&self, session_id: &str, content: String) {
        let message = ChatMessage {
            assistant_phase: None,
            id: Uuid::new_v4().to_string(),
            session_id: session_id.to_string(),
            role: MessageRole::System,
            content,
            created_at: Utc::now(),
        };
        self.push_message(message.clone()).await;
        if let Err(error) = self.schedule_session_metadata_write().await {
            eprintln!("failed to persist session activity: {error}");
        }
        self.publish_event(SessionEvent::MessageCreated(message));
    }

    pub async fn emit_activity(
        &self,
        session_id: &str,
        kind: ActivityKind,
        title: impl Into<String>,
        primary: Option<String>,
        secondary: Vec<String>,
        payload: serde_json::Value,
    ) {
        self.emit_activity_with_state(
            session_id,
            None,
            kind,
            EntityState::Running,
            title,
            primary,
            secondary,
            payload,
        )
        .await;
    }

    async fn emit_activity_with_state(
        &self,
        session_id: &str,
        activity_id: Option<String>,
        kind: ActivityKind,
        state: EntityState,
        title: impl Into<String>,
        primary: Option<String>,
        secondary: Vec<String>,
        payload: serde_json::Value,
    ) {
        if !self.bound_domain_turn_is_active(session_id) {
            return;
        }
        let title = title.into().trim().to_string();
        if title.is_empty() {
            return;
        }
        self.project_agent_event(
            session_id,
            AgentProjection::Activity {
                activity_id: activity_id.unwrap_or_else(|| Uuid::new_v4().to_string()),
                kind,
                state,
                title,
                primary,
                secondary,
                payload,
            },
        );
    }

    pub(crate) fn record_generated_file(&self, session_id: &str, tool_id: &str, path: String) {
        if path.trim().is_empty() {
            return;
        }
        self.project_agent_event(
            session_id,
            AgentProjection::Artifact {
                artifact_id: format!("claude:written-file:{tool_id}"),
                kind: ArtifactKind::GeneratedFile,
                state: EntityState::Completed,
                source_activity_id: None,
                payload: serde_json::json!({"path": path}),
            },
        );
    }

    pub async fn emit_session_diff(&self, mut event: SessionDiffEvent) {
        if !self.bound_domain_turn_is_active(&event.session_id) {
            return;
        }
        self.flush_stream_snapshot(&event.session_id);
        if let Some(patch) = event.patch.as_mut() {
            if patch.chars().count() > Self::MAX_PERSISTED_DIFF_CHARS {
                *patch = format!(
                    "{}\n\n[diff truncated by omni-code-bridge]",
                    patch
                        .chars()
                        .take(Self::MAX_PERSISTED_DIFF_CHARS)
                        .collect::<String>()
                );
            }
        }
        let mut diffs = self.session_diffs.write().await;
        let entries = diffs.entry(event.session_id.clone()).or_default();
        let key = session_diff_key(&event);
        entries.retain(|item| session_diff_key(item) != key);
        entries.push(event.clone());
        drop(diffs);
        if let Err(error) = self.schedule_session_metadata_write().await {
            eprintln!("failed to persist session diff: {error}");
        }
        self.publish_event(SessionEvent::SessionDiff(event.clone()));
        let artifact_owner = DOMAIN_TURN_ID.try_with(Clone::clone).unwrap_or_else(|_| {
            event
                .conversation_turn_id
                .clone()
                .unwrap_or_else(|| event.session_id.clone())
        });
        let artifact_id = format!("{artifact_owner}:turn-diff");
        self.project_agent_event(
            &event.session_id,
            AgentProjection::Artifact {
                artifact_id,
                kind: ArtifactKind::TurnCumulativeDiff,
                state: EntityState::Running,
                source_activity_id: None,
                payload: serde_json::to_value(&event).unwrap_or_default(),
            },
        );
    }

    pub async fn finish_assistant_message(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> Result<(), String> {
        self.finish_assistant_message_with_text(session_id, message_id, None, Vec::new())
            .await
    }

    pub(crate) async fn finish_assistant_message_with_text(
        &self,
        session_id: &str,
        message_id: &str,
        final_text: Option<String>,
        provider_activities: Vec<ProviderActivity>,
    ) -> Result<(), String> {
        if !self.bound_domain_turn_is_active(session_id) {
            return Ok(());
        }
        self.flush_stream_snapshot(session_id);
        let mut assistant_message = self
            .messages
            .read()
            .await
            .get(session_id)
            .and_then(|items| items.iter().find(|item| item.id == message_id))
            .cloned()
            .ok_or_else(|| format!("unknown message: {message_id}"))?;
        if let Some(final_text) = final_text {
            assistant_message.content = final_text;
        } else if let Some(provider_message) = self
            .refresh_provider_final_assistant_message(session_id, &assistant_message)
            .await
        {
            assistant_message = provider_message;
        }
        let content = assistant_message.content.clone();
        let assistant_message_id = assistant_message.id.clone();
        let activity_titles = provider_activities
            .iter()
            .map(|activity| activity.title.clone())
            .collect::<Vec<_>>();
        let turn_id = DOMAIN_TURN_ID.try_with(Clone::clone).unwrap_or_default();
        let activities = provider_activity_updates(session_id, &turn_id, provider_activities);
        self.try_project_agent_event(
            session_id,
            AgentProjection::FinalReply {
                message_id: assistant_message_id.clone(),
                content: content.clone(),
                activities,
            },
        )?;
        for title in activity_titles {
            self.publish_provider_activity_message(session_id, title)
                .await;
        }
        if let Some(cached) = self
            .messages
            .write()
            .await
            .get_mut(session_id)
            .map(Arc::make_mut)
            .and_then(|messages| messages.iter_mut().find(|message| message.id == message_id))
        {
            *cached = assistant_message.clone();
        }

        // Metadata persistence must not keep a completed provider turn alive.
        // `patch_session` updates the in-memory session before awaiting disk I/O,
        // so a later metadata retry can safely converge the durable copy.
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            self.patch_session(session_id, SessionStatus::Idle, Some(content.clone())),
        )
        .await;
        self.clear_interrupted(session_id).await;
        self.clear_pending_approval(session_id).await;
        self.publish_event(SessionEvent::MessageCreated(assistant_message));
        self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: session_id.to_string(),
            status: SessionStatus::Idle,
            error_message: None,
        }));
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            self.mark_session_unread(session_id, &assistant_message_id),
        )
        .await;
        if let Some(session) = self.find_session(session_id).await {
            let devices = self
                .devices
                .read()
                .await
                .values()
                .cloned()
                .collect::<Vec<_>>();
            self.push
                .send_assistant_reply(session, content, devices)
                .await;
        }
        Ok(())
    }

    async fn refresh_provider_final_assistant_message(
        &self,
        session_id: &str,
        current: &ChatMessage,
    ) -> Option<ChatMessage> {
        let session = self.find_session(session_id).await?;
        let provider = self.provider_for_agent(session.agent)?;
        let provider_session_id = self
            .provider_session_ref(session_id)
            .await
            .unwrap_or_else(|| session_id.to_string());
        let provider_messages = provider.list_messages(&provider_session_id).await?;
        let provider_messages =
            MessageProjection::normalize_provider(session_id, provider_messages);
        let provider_final = provider_messages
            .iter()
            .rev()
            .find(|message| Self::is_final_assistant_candidate(current, message))
            .cloned()?;
        if provider_final.content.len() < current.content.len()
            && !Self::is_assistant_message_final_block(current, &provider_final)
        {
            return None;
        }
        Some(ChatMessage {
            assistant_phase: provider_final.assistant_phase,
            id: current.id.clone(),
            session_id: current.session_id.clone(),
            role: current.role.clone(),
            content: provider_final.content,
            // Never let provider clock skew move the reply before the bridge's
            // turn anchor, while retaining provider order for multi-part replies.
            created_at: provider_final.created_at.max(current.created_at),
        })
    }

    fn is_final_assistant_candidate(current: &ChatMessage, candidate: &ChatMessage) -> bool {
        if current.role != MessageRole::Assistant
            || candidate.role != MessageRole::Assistant
            || candidate.assistant_phase == Some(crate::models::AssistantPhase::Commentary)
        {
            return false;
        }
        if current.session_id != candidate.session_id {
            return false;
        }
        if current.id == candidate.id {
            return true;
        }
        let seconds_apart = current
            .created_at
            .signed_duration_since(candidate.created_at)
            .num_seconds()
            .abs();
        if seconds_apart > 10 * 60 {
            return false;
        }
        let current_content = current.content.trim();
        let candidate_content = candidate.content.trim();
        if current_content.is_empty() || candidate_content.is_empty() {
            return false;
        }
        if Self::is_assistant_message_aggregate(current, candidate) {
            // De-aggregating may only pick the aggregate's final block. Anything
            // earlier inside it is a progress block from a provider snapshot
            // that trails the stream; replacing the aggregate with it would
            // truncate a completed reply.
            return Self::is_assistant_message_final_block(current, candidate);
        }
        candidate_content.starts_with(current_content)
            || current_content.starts_with(candidate_content)
            || current_content == candidate_content
    }

    fn is_assistant_message_aggregate(current: &ChatMessage, candidate: &ChatMessage) -> bool {
        let current_content = current.content.trim();
        let candidate_content = candidate.content.trim();
        current_content.len() > candidate_content.len()
            && current_content.contains(candidate_content)
            && current_content.contains("\n\n---\n\n")
    }

    /// True when `candidate` is the trailing block of a multi-block aggregate.
    ///
    /// A `thread/turns/list` snapshot can trail the notification stream and end
    /// at an earlier progress message. Such a fragment must never replace the
    /// aggregate that already holds the final answer.
    fn is_assistant_message_final_block(current: &ChatMessage, candidate: &ChatMessage) -> bool {
        let current_content = current.content.trim();
        let candidate_content = candidate.content.trim();
        current_content
            .rsplit_once("\n\n---\n\n")
            .is_some_and(|(_, last_block)| last_block.trim() == candidate_content)
    }

    pub async fn fail_session(&self, session_id: &str, message: String) {
        if !self.bound_domain_turn_is_active(session_id) {
            return;
        }
        self.flush_stream_snapshot(session_id);
        // A client message is cached optimistically before the provider starts. A
        // failed turn must not make a retry with the same id look successful. There
        // can only be one in-flight message per session, so remove all cached
        // results for this session when that turn fails.
        self.client_message_results
            .write()
            .await
            .retain(|(cached_session_id, _), _| cached_session_id != session_id);
        self.patch_session(session_id, SessionStatus::Failed, Some(message.clone()))
            .await;
        self.clear_interrupted(session_id).await;
        self.clear_pending_approval(session_id).await;
        self.publish_event(SessionEvent::AgentError(AgentErrorEvent {
            session_id: session_id.to_string(),
            message: message.clone(),
        }));
        self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: session_id.to_string(),
            status: SessionStatus::Failed,
            error_message: Some(message.clone()),
        }));
        self.project_agent_event(
            session_id,
            AgentProjection::TurnStatus {
                status: TurnStatus::Failed,
                error: Some(message),
            },
        );
        self.send_session_alert(session_id, "failure", "任务失败")
            .await;
    }

    pub async fn fail_domain_turn(&self, session_id: &str, turn_id: &str, message: String) {
        DOMAIN_TURN_ID
            .scope(turn_id.to_string(), self.fail_session(session_id, message))
            .await;
    }

    pub async fn set_provider_session_ref(&self, session_id: &str, session_ref: Option<String>) {
        self.update_runtime_state(session_id, |entry| {
            entry.provider_session_ref = session_ref;
        })
        .await;
    }

    pub async fn set_codex_provider_name(&self, session_id: &str, name: Option<String>) {
        self.update_runtime_state(session_id, |entry| {
            entry.codex_provider_name = name;
        })
        .await;
    }

    pub async fn codex_provider_name(&self, session_id: &str) -> Option<String> {
        self.runtime
            .lock()
            .await
            .get(session_id)
            .and_then(|item| item.codex_provider_name.clone())
    }

    pub async fn set_codex_model(&self, session_id: &str, model: Option<String>) {
        self.update_runtime_state(session_id, |entry| {
            entry.codex_model = model;
        })
        .await;
    }

    pub async fn codex_model(&self, session_id: &str) -> Option<String> {
        self.runtime
            .lock()
            .await
            .get(session_id)
            .and_then(|item| item.codex_model.clone())
    }

    pub async fn set_claude_provider_id(&self, session_id: &str, provider_id: Option<String>) {
        self.update_runtime_state(session_id, |entry| {
            entry.claude_provider_id = provider_id;
        })
        .await;
    }

    pub async fn claude_provider_id(&self, session_id: &str) -> Option<String> {
        self.runtime
            .lock()
            .await
            .get(session_id)
            .and_then(|item| item.claude_provider_id.clone())
    }

    pub async fn set_claude_model(&self, session_id: &str, model: Option<String>) {
        self.update_runtime_state(session_id, |entry| {
            entry.claude_model = model;
        })
        .await;
    }

    pub async fn claude_model(&self, session_id: &str) -> Option<String> {
        self.runtime
            .lock()
            .await
            .get(session_id)
            .and_then(|item| item.claude_model.clone())
    }

    pub async fn provider_session_ref(&self, session_id: &str) -> Option<String> {
        let session_ref = {
            let runtime = self.runtime.lock().await;
            provider_session_ref_chain_from_runtime(&runtime, session_id)
                .pop()
                .or_else(|| {
                    runtime
                        .get(session_id)
                        .and_then(|entry| entry.provider_session_ref.as_ref())
                        .filter(|id| *id == session_id)
                        .cloned()
                })
        };
        if let Some(session_ref) = session_ref {
            return Some(session_ref);
        }
        let session = self.find_session(session_id).await?;
        let provider = self.provider_for_agent(session.agent)?;
        provider.default_runtime_ref(session_id).await
    }

    pub(crate) async fn provider_session_ref_chain(&self, session_id: &str) -> Vec<String> {
        let runtime = self.runtime.lock().await;
        provider_session_ref_chain_from_runtime(&runtime, session_id)
    }

    async fn resolve_session_id(&self, session_id: &str) -> String {
        if self.sessions.read().await.contains_key(session_id) {
            return session_id.to_string();
        }

        let runtime = self.runtime.lock().await;
        if let Some(local_session_id) = runtime.iter().find_map(|(candidate_id, state)| {
            (state.provider_session_ref.as_deref() == Some(session_id))
                .then(|| candidate_id.clone())
        }) {
            drop(runtime);
            if self.sessions.read().await.contains_key(&local_session_id) {
                return local_session_id;
            }
            return session_id.to_string();
        }

        session_id.to_string()
    }

    async fn update_runtime_state<F>(&self, session_id: &str, update: F)
    where
        F: FnOnce(&mut SessionRuntimeState),
    {
        let snapshot = {
            let mut runtime = self.runtime.lock().await;
            let entry = runtime
                .entry(session_id.to_string())
                .or_insert_with(SessionRuntimeState::default);
            update(entry);
            runtime
                .iter()
                .map(|(session_id, state)| (session_id.clone(), state.to_persisted()))
                .collect::<HashMap<_, _>>()
        };
        if let Err(error) = write_persisted_runtime(&self.runtime_store_path, &snapshot).await {
            eprintln!(
                "failed to persist session runtime metadata at {}: {error}",
                self.runtime_store_path.display()
            );
        }
        // Runtime provider links affect session aggregation. Do not serve a
        // stale list while a model/provider migration is being established.
        self.invalidate_list_cache().await;
    }

    pub async fn project_root_path_for_session(&self, session_id: &str) -> Result<String, String> {
        let session = self
            .find_session(session_id)
            .await
            .ok_or_else(|| format!("unknown session: {session_id}"))?;
        let project = self
            .find_project(&session.project_id)
            .await
            .ok_or_else(|| format!("unknown project: {}", session.project_id))?;
        Ok(project.root_path)
    }

    pub async fn set_approval_sender(
        &self,
        session_id: &str,
        sender: mpsc::UnboundedSender<ApprovalChoice>,
    ) {
        let mut runtime = self.runtime.lock().await;
        let entry = runtime
            .entry(session_id.to_string())
            .or_insert_with(SessionRuntimeState::default);
        let allowed = DOMAIN_TURN_ID
            .try_with(Clone::clone)
            .map(|turn| entry.current_turn_id.as_deref() == Some(turn.as_str()))
            .unwrap_or(true);
        if allowed {
            entry.approval_tx = Some(sender);
        }
    }

    pub(crate) async fn follow_background_processes(
        &self,
        session_id: &str,
        processes: &Arc<StdMutex<BackgroundProcesses>>,
    ) {
        if let Some(entry) = self.runtime.lock().await.get_mut(session_id)
            && entry.turn_in_flight
            && DOMAIN_TURN_ID
                .try_with(|turn| entry.current_turn_id.as_ref() == Some(turn))
                .unwrap_or(true)
        {
            entry.background_processes = Arc::downgrade(processes);
        }
    }

    pub(crate) async fn background_processes_for(
        &self,
        session_id: &str,
    ) -> Option<Arc<StdMutex<BackgroundProcesses>>> {
        let runtime = self.runtime.lock().await;
        let entry = runtime.get(session_id)?;
        entry
            .turn_in_flight
            .then(|| entry.background_processes.upgrade())
            .flatten()
    }

    pub(crate) async fn background_process_counts(&self) -> HashMap<String, usize> {
        self.runtime
            .lock()
            .await
            .iter()
            .filter_map(|(id, entry)| {
                if !entry.turn_in_flight {
                    return None;
                }
                let processes = entry.background_processes.upgrade()?;
                let count = processes
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .count();
                (count != 0).then(|| (id.clone(), count))
            })
            .collect()
    }

    pub async fn clear_approval_sender(&self, session_id: &str) {
        let mut runtime = self.runtime.lock().await;
        if let Some(entry) = runtime.get_mut(session_id) {
            let allowed = DOMAIN_TURN_ID
                .try_with(Clone::clone)
                .map(|turn| entry.current_turn_id.as_deref() == Some(turn.as_str()))
                .unwrap_or(true);
            if allowed {
                entry.approval_tx = None;
            }
        }
    }

    pub async fn finish_turn(&self, session_id: &str) {
        self.update_runtime_state(session_id, |entry| {
            let allowed = DOMAIN_TURN_ID
                .try_with(Clone::clone)
                .map(|turn| entry.current_turn_id.as_deref() == Some(turn.as_str()))
                .unwrap_or(true);
            if allowed {
                entry.turn_in_flight = false;
                entry.turn_abort = None;
                entry.cancel_tx = None;
                entry.execution_check_tx = None;
                entry.steering_tx = None;
                entry.current_turn_id = None;
            }
        })
        .await;
        if let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) {
            let expired = {
                let mut pending = self
                    .pending_pi_ui
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let keys = pending
                    .iter()
                    .filter(|((id, _), question)| {
                        id == session_id && question.turn_id.as_ref() == Some(&turn_id)
                    })
                    .map(|(key, _)| key.clone())
                    .collect::<Vec<_>>();
                for key in &keys {
                    pending.remove(key);
                }
                keys
            };
            for (session, request_id) in expired {
                self.publish_event(SessionEvent::PiExtensionUiResolved(
                    PiExtensionUiResolvedEvent {
                        session_id: session,
                        request_id,
                        cancelled: true,
                    },
                ));
            }
        }
        if let Err(error) = self.flush_pending_session_metadata().await {
            eprintln!("failed to flush session metadata at turn completion: {error}");
        }
    }

    pub async fn set_cancel_sender(&self, session_id: &str, sender: mpsc::UnboundedSender<()>) {
        let mut runtime = self.runtime.lock().await;
        let entry = runtime
            .entry(session_id.to_string())
            .or_insert_with(SessionRuntimeState::default);
        let allowed = DOMAIN_TURN_ID
            .try_with(Clone::clone)
            .map(|turn| entry.current_turn_id.as_deref() == Some(turn.as_str()))
            .unwrap_or(true);
        if allowed {
            entry.cancel_tx = Some(sender);
        }
    }

    pub async fn set_execution_check_sender(
        &self,
        session_id: &str,
        sender: mpsc::UnboundedSender<()>,
    ) {
        let mut runtime = self.runtime.lock().await;
        let entry = runtime.entry(session_id.to_string()).or_default();
        if DOMAIN_TURN_ID.try_with(Clone::clone).ok().as_deref() == entry.current_turn_id.as_deref()
        {
            entry.execution_check_tx = Some(sender);
        }
    }

    pub async fn request_execution_check(
        &self,
        session_id: &str,
        turn_id: &str,
    ) -> Result<bool, String> {
        let session_id = self.resolve_session_id(session_id).await;
        let runtime = self.runtime.lock().await;
        let snapshot = self.session_domain.session_state(&session_id)?;
        if snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.session.active_turn_id.as_deref())
            != Some(turn_id)
        {
            return Err(
                "The active turn changed. Refresh the session before checking it.".to_string(),
            );
        }
        let sender = runtime
            .get(&session_id)
            .filter(|entry| entry.current_turn_id.as_deref() == Some(turn_id))
            .and_then(|entry| entry.execution_check_tx.as_ref())
            .filter(|sender| !sender.is_closed());
        let Some(sender) = sender else {
            drop(runtime);
            self.reconcile_unconfirmed_codex_turns(Some(&session_id))
                .await?;
            return Ok(self.session_domain.active_turn_id(&session_id)?.as_deref() != Some(turn_id));
        };
        let already_checking = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.turns.iter().find(|turn| turn.id == turn_id))
            .and_then(|turn| turn.execution.as_ref())
            .and_then(|health| health.check_started_at)
            .is_some_and(|started| Utc::now().signed_duration_since(started).num_seconds() < 30);
        if already_checking {
            return Ok(true);
        }
        let requested = sender.send(()).is_ok();
        if requested {
            self.session_domain.project_agent_event(
                &session_id,
                turn_id,
                AgentProjection::ExecutionCheck {
                    phase: None,
                    checking: true,
                    error: None,
                },
            )?;
        }
        Ok(requested)
    }

    pub fn execution_health(
        &self,
        session_id: &str,
    ) -> Option<crate::execution_health::ExecutionHealth> {
        let snapshot = self
            .session_domain
            .session_state(session_id)
            .ok()
            .flatten()?;
        let turn_id = snapshot.session.active_turn_id?;
        snapshot
            .turns
            .iter()
            .find(|turn| turn.id == turn_id)?
            .execution
            .clone()
    }

    pub fn emit_execution_check(
        &self,
        session_id: &str,
        checking: bool,
        phase: Option<crate::execution_health::ExecutionPhase>,
        error: Option<String>,
    ) {
        self.project_agent_event(
            session_id,
            AgentProjection::ExecutionCheck {
                phase,
                checking,
                error,
            },
        );
    }

    pub fn emit_execution_progress(
        &self,
        session_id: &str,
        phase: crate::execution_health::ExecutionPhase,
    ) {
        self.project_agent_event(session_id, AgentProjection::ExecutionProgress { phase });
    }

    #[cfg(test)]
    pub async fn has_cancel_sender_for_test(&self, session_id: &str) -> bool {
        self.runtime
            .lock()
            .await
            .get(session_id)
            .and_then(|entry| entry.cancel_tx.as_ref())
            .is_some()
    }

    #[cfg(test)]
    pub async fn turn_in_flight_for_test(&self, session_id: &str) -> bool {
        self.runtime
            .lock()
            .await
            .get(session_id)
            .map(|entry| entry.turn_in_flight)
            .unwrap_or(false)
    }

    pub async fn set_turn_abort(&self, session_id: &str, abort_handle: Option<AbortHandle>) {
        let mut runtime = self.runtime.lock().await;
        let entry = runtime
            .entry(session_id.to_string())
            .or_insert_with(SessionRuntimeState::default);
        entry.turn_abort = abort_handle;
    }

    async fn set_turn_abort_for_turn(
        &self,
        session_id: &str,
        turn_id: &str,
        abort_handle: Option<AbortHandle>,
    ) {
        let mut runtime = self.runtime.lock().await;
        if let Some(entry) = runtime.get_mut(session_id)
            && entry.current_turn_id.as_deref() == Some(turn_id)
        {
            entry.turn_abort = abort_handle;
        }
    }

    pub async fn raise_approval(&self, session_id: &str, request: ApprovalRequest) {
        self.update_runtime_state(session_id, |entry| {
            entry.pending_approval = Some(request.clone());
            entry.last_resolved_approval_request_id = None;
            entry.interrupted = false;
            self.project_agent_event(
                session_id,
                AgentProjection::Activity {
                    activity_id: request.request_id.clone(),
                    kind: ActivityKind::Approval,
                    state: EntityState::AwaitingApproval,
                    title: "等待审批".to_string(),
                    primary: request.command.clone().or_else(|| request.reason.clone()),
                    secondary: Vec::new(),
                    payload: serde_json::to_value(&request).unwrap_or_default(),
                },
            );
            self.project_agent_event(
                session_id,
                AgentProjection::TurnStatus {
                    status: TurnStatus::AwaitingApproval,
                    error: None,
                },
            );
        })
        .await;
        self.patch_session(
            session_id,
            SessionStatus::AwaitingApproval,
            request
                .reason
                .clone()
                .or_else(|| request.command.clone())
                .or(Some("等待审批".to_string())),
        )
        .await;
        if let Some(session) = self.find_session(session_id).await {
            let mut session = session;
            session.pending_approval = Some(request.clone());
            let devices = self
                .devices
                .read()
                .await
                .values()
                .cloned()
                .collect::<Vec<_>>();
            self.push
                .send_approval_request(session, request.clone(), devices)
                .await;
        }
        self.publish_event(SessionEvent::ApprovalRequested(ApprovalRequestEvent {
            session_id: session_id.to_string(),
            request: request.clone(),
        }));
        self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: session_id.to_string(),
            status: SessionStatus::AwaitingApproval,
            error_message: None,
        }));
    }

    pub async fn request_pi_extension_ui(
        &self,
        session_id: &str,
        request: PiExtensionUiRequest,
    ) -> Result<oneshot::Receiver<PiExtensionUiResponseInput>, String> {
        let session = self
            .find_session(session_id)
            .await
            .ok_or("session not found")?;
        let needs_input = request.needs_user_input();
        let is_agent_question = request.is_agent_question();
        let turn_id = DOMAIN_TURN_ID
            .try_with(Clone::clone)
            .ok()
            .filter(|_| needs_input || is_agent_question);
        let projects_question = needs_input
            && (session.agent == AgentKind::Codex
                || is_agent_question
                || request.method == "mcp_elicitation");
        let key = (session_id.to_string(), request.request_id.clone());
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self
                .pending_pi_ui
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if pending.contains_key(&key) {
                return Err("duplicate Pi extension UI request id".to_string());
            }
            if let Some(turn_id) = &turn_id
                && projects_question
            {
                self.session_domain.project_agent_event(
                    session_id,
                    turn_id,
                    AgentProjection::Activity {
                        activity_id: crate::session_domain_store::question_activity_id(
                            &request.request_id,
                        ),
                        kind: ActivityKind::Question,
                        state: EntityState::Pending,
                        title: "等待补充信息".into(),
                        primary: None,
                        secondary: vec![],
                        payload: serde_json::to_value(&request)
                            .map_err(|error| error.to_string())?,
                    },
                )?;
            }
            pending.insert(
                key,
                PendingPiExtensionUi {
                    request: request.clone(),
                    sender: tx,
                    turn_id: turn_id.clone(),
                },
            );
        }
        self.publish_event(SessionEvent::PiExtensionUiRequested(
            PiExtensionUiRequestEvent {
                session_id: session_id.to_string(),
                request,
            },
        ));
        if needs_input {
            self.send_session_alert(session_id, "input", "需要输入")
                .await;
        }
        Ok(rx)
    }

    async fn send_session_alert(&self, session_id: &str, kind: &'static str, title: &'static str) {
        let Some(mut session) = self.find_session(session_id).await else {
            return;
        };
        let devices = self
            .devices
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        if devices.is_empty() {
            return;
        }
        self.resolve_session_summary_title(&mut session).await;
        let push = self.push.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                push.send_session_alert(session, kind, title, devices).await;
            });
        } else {
            // Pi extension host calls can poll this future outside a Tokio
            // reactor; run the fire-and-forget push on its own thread there.
            std::thread::spawn(move || {
                match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => {
                        runtime.block_on(push.send_session_alert(session, kind, title, devices))
                    }
                    Err(_) => {}
                }
            });
        }
    }

    pub fn publish_pi_extension_commands(
        &self,
        session_id: &str,
        commands: Vec<PiExtensionCommand>,
    ) {
        self.pi_extension_commands
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id.to_string(), commands.clone());
        self.publish_event(SessionEvent::PiExtensionCommandsUpdated(
            PiExtensionCommandsEvent {
                session_id: session_id.to_string(),
                commands,
            },
        ));
    }

    pub fn pi_extension_commands(&self, session_id: &str) -> Vec<PiExtensionCommand> {
        self.pi_extension_commands
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(session_id)
            .cloned()
            .unwrap_or_default()
    }

    pub async fn pending_pi_extension_ui(&self, session_id: &str) -> Vec<PiExtensionUiRequest> {
        self.pending_pi_ui
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|((pending_session_id, _), _)| pending_session_id == session_id)
            .map(|(_, pending)| pending.request.clone())
            .collect()
    }

    pub async fn resolve_pi_extension_ui(
        &self,
        session_id: &str,
        request_id: &str,
        response: PiExtensionUiResponseInput,
    ) -> Result<(), String> {
        let key = (session_id.to_string(), request_id.to_string());
        let pending = {
            let mut pending = self
                .pending_pi_ui
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if pending
                .get(&key)
                .is_some_and(|entry| entry.request.is_agent_question())
                && !response.cancelled
                && !response
                    .value
                    .as_ref()
                    .is_some_and(serde_json::Value::is_object)
            {
                return Err("Agent question answers must be provided by question ID".into());
            }
            pending.remove(&key).ok_or_else(|| {
                "Pi extension UI request not found or already resolved".to_string()
            })?
        };
        let cancelled = response.cancelled;
        pending
            .sender
            .send(response)
            .map_err(|_| "Pi extension UI request is no longer active".to_string())?;
        self.publish_event(SessionEvent::PiExtensionUiResolved(
            PiExtensionUiResolvedEvent {
                session_id: session_id.to_string(),
                request_id: request_id.to_string(),
                cancelled,
            },
        ));
        Ok(())
    }

    pub(crate) async fn request_domain_answer(
        &self,
        session_id: &str,
        turn_id: &str,
        request_id: &str,
        command_id: &str,
        response: PiExtensionUiResponseInput,
    ) -> Result<(crate::session_domain::AnswerDecisionResult, bool), DomainStoreError> {
        if crate::workspace_agent::session_management::is_deleted(self, session_id).await {
            return Err(DomainStoreError::NotFound(
                "Session no longer exists".into(),
            ));
        }
        let key = (session_id.to_owned(), request_id.to_owned());
        let mut pending = self
            .pending_pi_ui
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let available = pending
            .get(&key)
            .is_some_and(|entry| entry.turn_id.as_deref() == Some(turn_id));
        let (receipt, dispatch) = self.session_domain.accept_answer(
            session_id, turn_id, request_id, command_id, &response, available,
        )?;
        if dispatch {
            let sender = pending
                .remove(&key)
                .expect("checked the question under the pending lock")
                .sender;
            if sender.send(response).is_err() {
                let reason = "The execution tool is no longer receiving an answer";
                self.session_domain
                    .settle_answer(session_id, turn_id, request_id, Some(reason))?;
                return Ok((
                    crate::session_domain::AnswerDecisionResult {
                        status: crate::session_domain::DecisionStatus::Rejected,
                        reason: Some(reason.into()),
                        ..receipt
                    },
                    false,
                ));
            }
        }
        Ok((receipt, dispatch))
    }

    pub(crate) fn confirm_native_answer(
        &self,
        session_id: &str,
        request_id: &str,
        cancelled: bool,
    ) {
        let Ok(turn_id) = DOMAIN_TURN_ID.try_with(Clone::clone) else {
            return;
        };
        if let Err(error) = self
            .session_domain
            .settle_answer(session_id, &turn_id, request_id, None)
        {
            eprintln!("Unable to record confirmed answer for {session_id}: {error}");
            return;
        }
        self.publish_event(SessionEvent::PiExtensionUiResolved(
            PiExtensionUiResolvedEvent {
                session_id: session_id.to_owned(),
                request_id: request_id.to_owned(),
                cancelled,
            },
        ));
    }

    pub(crate) fn cancel_pi_extension_ui_sync(&self, session_id: &str, request_id: &str) {
        let removed = self
            .pending_pi_ui
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&(session_id.to_string(), request_id.to_string()));
        if removed.is_some() {
            self.publish_event(SessionEvent::PiExtensionUiResolved(
                PiExtensionUiResolvedEvent {
                    session_id: session_id.to_owned(),
                    request_id: request_id.to_owned(),
                    cancelled: true,
                },
            ));
        }
    }

    pub async fn resolve_approval(
        &self,
        session_id: &str,
        request_id: &str,
        choice: ApprovalChoice,
    ) {
        debug_log!(
            "[approval] resolved session={session_id} request={request_id} choice={choice:?}"
        );
        let preview = approval_choice_preview(&choice).to_string();
        let mut resolved = false;
        let mut remember_rule = None;
        let durable = matches!(choice, ApprovalChoice::AlwaysAllow)
            && self.approval_requires_confirmation(session_id, request_id);
        self.update_runtime_state(session_id, |entry| {
            if entry.last_resolved_approval_request_id.as_deref() == Some(request_id)
                || entry
                    .pending_approval
                    .as_ref()
                    .is_some_and(|pending| pending.request_id != request_id)
            {
                return;
            }
            resolved = true;
            if durable {
                remember_rule = entry
                    .pending_approval
                    .as_ref()
                    .and_then(|pending| pending.command.clone());
            }
            entry.pending_approval = None;
            entry.last_resolved_approval_request_id = Some(request_id.to_string());
            entry.interrupted = false;
        })
        .await;
        if !resolved {
            return;
        }
        self.patch_session(session_id, SessionStatus::Running, Some(preview.clone()))
            .await;
        self.emit_system_message(session_id, preview.clone()).await;
        self.publish_event(SessionEvent::ApprovalResolved(ApprovalResolvedEvent {
            session_id: session_id.to_string(),
            request_id: request_id.to_string(),
            choice: choice.clone(),
        }));
        self.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: session_id.to_string(),
            status: SessionStatus::Running,
            error_message: None,
        }));
        self.project_active_turn_event(
            session_id,
            AgentProjection::Activity {
                activity_id: request_id.to_string(),
                kind: ActivityKind::Approval,
                state: EntityState::Completed,
                title: preview,
                primary: None,
                secondary: Vec::new(),
                payload: serde_json::json!({ "choice": choice }),
            },
        );
        if let Some(command) = remember_rule
            && let Ok(project_root) = self.project_root_path_for_session(session_id).await
            && let Err(error) = self
                .remember_ai_approval_rule(Path::new(&project_root), &command)
                .await
        {
            eprintln!("Unable to remember the confirmed approval rule: {error}");
        }
        self.project_active_turn_event(
            session_id,
            AgentProjection::TurnStatus {
                status: TurnStatus::Running,
                error: None,
            },
        );
    }

    async fn clear_pending_approval(&self, session_id: &str) {
        self.update_runtime_state(session_id, |entry| {
            entry.pending_approval = None;
        })
        .await;
    }

    async fn clear_interrupted(&self, session_id: &str) {
        self.update_runtime_state(session_id, |entry| {
            entry.interrupted = false;
            entry.interruption_reason = None;
        })
        .await;
    }

    async fn push_message(&self, message: ChatMessage) {
        let mut messages = self.messages.write().await;
        Arc::make_mut(messages.entry(message.session_id.clone()).or_default()).push(message);
    }

    /// If the in-memory message cache has no entry for this session yet,
    /// pre-seed it from the provider's archive so that later `list_messages`
    /// calls don't shadow the historical conversation.
    async fn ensure_inbox_seeded(&self, session_id: &str, agent: AgentKind) {
        if self
            .messages
            .read()
            .await
            .get(session_id)
            .is_some_and(|messages| !messages.is_empty())
        {
            return;
        }
        let Some(provider) = self.provider_for_agent(agent) else {
            return;
        };
        let provider_session_id = self
            .provider_session_ref(session_id)
            .await
            .unwrap_or_else(|| session_id.to_string());
        if let Some(existing) = provider.list_messages(&provider_session_id).await {
            let existing = MessageProjection::normalize_provider(session_id, existing);
            let mut messages = self.messages.write().await;
            let cached = messages.entry(session_id.to_string()).or_default();
            if cached.is_empty() {
                *cached = Arc::new(existing);
            }
        }
    }

    async fn latest_assistant_preview(&self, session_id: &str) -> Option<String> {
        self.messages
            .read()
            .await
            .get(session_id)
            .and_then(|items| {
                items
                    .iter()
                    .rev()
                    .find(|item| matches!(item.role, MessageRole::Assistant))
            })
            .map(|message| message.content.trim().to_string())
            .filter(|content| !content.is_empty())
    }

    async fn patch_session(
        &self,
        session_id: &str,
        status: SessionStatus,
        last_message_preview: Option<String>,
    ) {
        let mut sessions = self.sessions.write().await;
        let mut session = sessions.remove(session_id);
        drop(sessions);
        if session.is_none() {
            session = self.find_session(session_id).await;
        }
        if let Some(current) = session.as_mut() {
            current.status = status;
            current.updated_at = Utc::now();
            current.last_message_preview = last_message_preview;
        }
        if let Some(current) = session {
            let project_id = current.project_id.clone();
            let summary = current.clone();
            self.sessions
                .write()
                .await
                .insert(current.id.clone(), current);
            let _ = self.persist_canonical_session(&summary).await;
            self.invalidate_list_cache().await;
            self.refresh_project_summary(&project_id).await;
        }
    }

    /// Only replies completed by this bridge reach this method. Provider-only
    /// archive updates therefore never create unread state.
    async fn mark_session_unread(&self, session_id: &str, message_id: &str) -> Result<(), String> {
        let mut unread_message_ids = self.unread_message_ids.write().await;
        let mut sessions = self.sessions.write().await;
        let Some(session) = sessions.get_mut(session_id) else {
            return Ok(());
        };
        session.unread_count = 1;
        let mut summary = session.clone();
        unread_message_ids.insert(session_id.to_string(), message_id.to_string());
        drop(sessions);
        drop(unread_message_ids);
        self.persist_canonical_session(&summary).await?;
        self.invalidate_list_cache().await;
        self.resolve_session_summary_title(&mut summary).await;
        self.publish_event(SessionEvent::SessionSnapshot(summary));
        Ok(())
    }

    pub async fn mark_session_read(
        &self,
        session_id: &str,
        last_message_id: &str,
    ) -> Result<SessionSummary, MarkSessionReadError> {
        let expected_message_id_before = self
            .unread_message_ids
            .read()
            .await
            .get(session_id)
            .cloned();
        let acknowledges_visible_reply = self
            .message_is_at_or_after(
                session_id,
                expected_message_id_before.as_deref(),
                last_message_id,
            )
            .await;
        let mut unread_message_ids = self.unread_message_ids.write().await;
        let mut sessions = self.sessions.write().await;
        let session = sessions.get_mut(session_id).ok_or_else(|| {
            MarkSessionReadError::NotFound(format!("unknown bridge session: {session_id}"))
        })?;
        let expected_message_id = unread_message_ids.get(session_id).cloned();
        let changed = (expected_message_id.is_none()
            || expected_message_id.as_deref() == Some(last_message_id)
            || (expected_message_id == expected_message_id_before && acknowledges_visible_reply))
            && (session.unread_count != 0 || expected_message_id.is_some());
        if changed {
            session.unread_count = 0;
            unread_message_ids.remove(session_id);
        }
        let mut summary = session.clone();
        drop(sessions);
        drop(unread_message_ids);
        if changed {
            self.persist_canonical_session(&summary)
                .await
                .map_err(MarkSessionReadError::Persistence)?;
            self.invalidate_list_cache().await;
        }
        self.resolve_session_summary_title(&mut summary).await;
        if changed {
            self.publish_event(SessionEvent::SessionSnapshot(summary.clone()));
            self.session_domain
                .mark_read(session_id)
                .map_err(MarkSessionReadError::Persistence)?;
        }
        Ok(summary)
    }

    async fn clear_session_unread(&self, session_id: &str) -> Result<(), String> {
        let mut unread_message_ids = self.unread_message_ids.write().await;
        let mut sessions = self.sessions.write().await;
        let Some(session) = sessions.get_mut(session_id) else {
            return Ok(());
        };
        let changed = session.unread_count != 0 || unread_message_ids.contains_key(session_id);
        if !changed {
            return Ok(());
        }
        session.unread_count = 0;
        unread_message_ids.remove(session_id);
        let mut summary = session.clone();
        drop(sessions);
        drop(unread_message_ids);
        self.persist_canonical_session(&summary).await?;
        self.invalidate_list_cache().await;
        self.resolve_session_summary_title(&mut summary).await;
        self.publish_event(SessionEvent::SessionSnapshot(summary));
        self.session_domain.mark_read(session_id)?;
        Ok(())
    }

    async fn message_is_at_or_after(
        &self,
        session_id: &str,
        expected_message_id: Option<&str>,
        last_message_id: &str,
    ) -> bool {
        let Some(expected_message_id) = expected_message_id else {
            return false;
        };
        let messages = self.messages.read().await;
        let Some(messages) = messages.get(session_id) else {
            return false;
        };
        let Some(expected_message) = messages
            .iter()
            .find(|message| message.id == expected_message_id)
        else {
            return false;
        };
        let Some(last_message) = messages
            .iter()
            .find(|message| message.id == last_message_id)
        else {
            return false;
        };
        last_message.created_at >= expected_message.created_at
    }

    pub async fn update_session_profile(
        &self,
        session_id: &str,
        profile_id: &str,
    ) -> Result<(), String> {
        crate::session_store::codex_profile_config(profile_id)?;
        let mut session = self
            .find_session(session_id)
            .await
            .ok_or_else(|| format!("unknown session: {session_id}"))?;
        if session.agent != AgentKind::Codex {
            return Err("Profiles are only supported for Codex".to_string());
        }
        session.provider_id = None;
        session.profile_id = Some(profile_id.to_string());
        session.profile_name = Some(profile_id.to_string());
        session.updated_at = Utc::now();
        self.sessions
            .write()
            .await
            .insert(session.id.clone(), session.clone());
        self.persist_canonical_session(&session).await?;
        self.invalidate_list_cache().await;
        self.resolve_session_summary_title(&mut session).await;
        self.session_domain.sync_session_metadata(&session)?;
        Ok(())
    }

    pub async fn update_session_settings(
        &self,
        session_id: &str,
        provider_id: Option<Option<String>>,
        reasoning_effort: Option<Option<crate::models::ReasoningEffort>>,
        model: Option<Option<String>>,
    ) -> Result<SessionSummary, String> {
        if let Some(next) = provider_id.as_ref()
            && let Some(current) = self.find_session(session_id).await
            && current.agent == AgentKind::Acp
            && current.provider_id != *next
            && [current.provider_id.as_deref(), next.as_deref()]
                .into_iter()
                .flatten()
                .any(crate::agent_runtime_plugins::is_plugin_provider)
            && self.provider_session_ref(session_id).await.is_some()
        {
            return Err("Start a new session to change its Agent runtime plugin".into());
        }
        let mut sessions = self.sessions.write().await;
        let mut session = sessions.remove(session_id);
        drop(sessions);
        if session.is_none() {
            session = self.find_session(session_id).await;
        }
        let mut current = session.ok_or_else(|| format!("unknown session: {session_id}"))?;
        if let Some(provider_id) = provider_id {
            current.provider_id = provider_id;
        }
        if let Some(reasoning_effort) = reasoning_effort {
            current.reasoning_effort = reasoning_effort;
        }
        if let Some(model) = model {
            current.model = model;
        }
        current.updated_at = Utc::now();
        let project_id = current.project_id.clone();
        let mut summary = current.clone();
        self.sessions
            .write()
            .await
            .insert(current.id.clone(), current);
        self.invalidate_list_cache().await;
        self.refresh_project_summary(&project_id).await;
        let _ = self.persist_canonical_session(&summary).await;
        self.resolve_session_summary_title(&mut summary).await;
        self.session_domain.sync_session_metadata(&summary)?;
        Ok(summary)
    }

    pub async fn remember_approval_mode(
        &self,
        mode: crate::models::ApprovalMode,
    ) -> Result<(), String> {
        self.settings
            .update(|settings| settings.default_approval_mode = mode)
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub async fn update_session_approval_mode(
        &self,
        session_id: &str,
        mode: crate::models::ApprovalMode,
    ) -> Result<SessionSummary, String> {
        let mut session = self
            .find_session(session_id)
            .await
            .ok_or_else(|| format!("unknown session: {session_id}"))?;
        let previous_mode = session.approval_mode;
        {
            let mut sessions = self.sessions.write().await;
            let current = sessions.entry(session.id.clone()).or_insert(session);
            current.approval_mode = mode;
            current.updated_at = Utc::now();
            session = current.clone();
        }
        let saved = async {
            self.persist_canonical_session(&session).await?;
            self.resolve_session_summary_title(&mut session).await;
            self.session_domain.sync_session_metadata(&session)?;
            self.remember_approval_mode(mode).await
        }
        .await;
        if let Err(error) = saved {
            let restored = {
                let mut sessions = self.sessions.write().await;
                sessions.get_mut(session_id).map(|current| {
                    current.approval_mode = previous_mode;
                    current.clone()
                })
            };
            if let Some(mut restored) = restored {
                let _ = self.persist_canonical_session(&restored).await;
                self.resolve_session_summary_title(&mut restored).await;
                let _ = self.session_domain.sync_session_metadata(&restored);
                self.publish_event(SessionEvent::SessionSnapshot(restored));
            }
            self.invalidate_list_cache().await;
            return Err(error);
        }
        self.invalidate_list_cache().await;
        self.publish_event(SessionEvent::SessionSnapshot(session.clone()));
        if mode == crate::models::ApprovalMode::Auto {
            if let Some(request) = self
                .pending_session_approval(session_id)
                .await
                .filter(|r| r.resolvable)
            {
                // The provider acknowledges resolution through the normal event path.
                let _ = self
                    .submit_approval(
                        session_id,
                        &request.request_id,
                        crate::models::ApprovalChoice::Accept,
                    )
                    .await;
            }
        }
        Ok(session)
    }

    pub async fn update_session_title(
        &self,
        session_id: &str,
        title: String,
    ) -> Result<SessionSummary, String> {
        let title = title.trim().to_string();
        if title.is_empty() {
            return Err("session title cannot be empty".to_string());
        }

        let mut sessions = self.sessions.write().await;
        let mut session = sessions.remove(session_id);
        drop(sessions);
        if session.is_none() {
            session = self.find_session(session_id).await;
        }
        let mut current = session.ok_or_else(|| format!("unknown session: {session_id}"))?;
        current.title = title;
        current.updated_at = Utc::now();
        let project_id = current.project_id.clone();
        let summary = current.clone();
        self.sessions
            .write()
            .await
            .insert(current.id.clone(), current);
        self.persist_session_title_override(session_id, &summary.title)
            .await?;
        self.invalidate_list_cache().await;
        self.refresh_project_summary(&project_id).await;
        self.publish_event(SessionEvent::SessionSnapshot(summary.clone()));
        self.session_domain.sync_session_metadata(&summary)?;
        Ok(summary)
    }

    async fn persist_session_title_override(
        &self,
        session_id: &str,
        title: &str,
    ) -> Result<(), String> {
        self.session_title_overrides
            .write()
            .await
            .insert(session_id.to_string(), title.to_string());
        self.write_session_metadata().await
    }

    async fn persist_canonical_session(&self, session: &SessionSummary) -> Result<(), String> {
        debug_assert!(self.sessions.read().await.contains_key(&session.id));
        self.write_session_metadata().await
    }

    pub(crate) fn start_metadata_writer(self: &Arc<Self>) {
        self.start_metadata_writer_with_interval(Self::METADATA_FLUSH_INTERVAL);
    }

    fn start_metadata_writer_with_interval(self: &Arc<Self>, interval: Duration) {
        if self
            .metadata_writes
            .worker_started
            .swap(true, Ordering::AcqRel)
        {
            return;
        }
        let state = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut timer =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                // Fixed ticks bound the delay even during continuous updates.
                timer.tick().await;
                let Some(state) = state.upgrade() else {
                    break;
                };
                if let Err(error) = state.flush_pending_session_metadata().await {
                    eprintln!("failed to persist queued session metadata: {error}");
                }
            }
        });
    }

    fn mark_session_metadata_dirty(&self) {
        self.metadata_writes
            .generation
            .fetch_add(1, Ordering::AcqRel);
    }

    async fn schedule_session_metadata_write(&self) -> Result<(), String> {
        self.mark_session_metadata_dirty();
        if self.metadata_writes.worker_started.load(Ordering::Acquire) {
            Ok(())
        } else {
            // Standalone AppState users retain synchronous persistence until
            // the server starts its background writer.
            self.flush_pending_session_metadata().await
        }
    }

    async fn write_session_metadata(&self) -> Result<(), String> {
        self.mark_session_metadata_dirty();
        self.flush_pending_session_metadata().await
    }

    pub(crate) async fn flush_pending_session_metadata(&self) -> Result<(), String> {
        let writes = Arc::clone(&self.metadata_writes);
        let guard = Arc::clone(&writes.lock).lock_owned().await;
        let generation = writes.generation.load(Ordering::Acquire);
        if generation == writes.persisted_generation.load(Ordering::Acquire) {
            return Ok(());
        }
        let metadata = self.session_metadata_snapshot().await;
        let path = self.session_metadata_store_path.clone();
        tokio::task::spawn_blocking(move || {
            // Keep serialization ordered even when the async caller is
            // cancelled: spawn_blocking itself cannot be cancelled mid-write.
            let _guard = guard;
            crate::metadata_persistence::write_atomic_json(&path, &metadata).map_err(|error| {
                format!(
                    "failed to persist session metadata at {}: {error}",
                    path.display()
                )
            })?;
            writes
                .persisted_generation
                .fetch_max(generation, Ordering::AcqRel);
            Ok::<(), String>(())
        })
        .await
        .map_err(|error| format!("session metadata writer failed: {error}"))?
    }

    async fn session_metadata_snapshot(&self) -> PersistedSessionMetadata {
        let sessions = self
            .sessions
            .read()
            .await
            .iter()
            .map(|(id, session)| {
                (
                    id.clone(),
                    PersistedSessionMetadataEntry {
                        session: Some(session.clone()),
                        ..Default::default()
                    },
                )
            })
            .collect();
        let mut metadata = PersistedSessionMetadata {
            sessions,
            projects: self.projects.read().await.clone(),
        };
        {
            let unread = self.unread_message_ids.read().await;
            for (id, entry) in &mut metadata.sessions {
                entry.last_unread_message_id = unread.get(id).cloned();
            }
        }
        {
            let diffs = self.session_diffs.read().await;
            for (id, entry) in &mut metadata.sessions {
                entry.diffs = diffs.get(id).cloned().unwrap_or_default();
            }
        }
        {
            let messages = self.messages.read().await;
            for (id, entry) in &mut metadata.sessions {
                for message in messages.get(id).into_iter().flat_map(|items| items.iter()) {
                    // Assistant histories belong to provider archives. Never
                    // clone them just to discard them before serialization.
                    match message.role {
                        MessageRole::User => entry.user_messages.push(message.clone()),
                        MessageRole::System => entry.system_messages.push(message.clone()),
                        MessageRole::Assistant => {}
                    }
                }
            }
        }
        {
            let titles = self.session_title_overrides.read().await;
            for (id, title) in titles.iter() {
                metadata.sessions.entry(id.clone()).or_default().title = Some(title.clone());
            }
        }
        metadata
    }

    async fn refresh_project_summary(&self, project_id: &str) {
        let cache = self.ensure_list_cache().await;
        let mut sessions = cache
            .project_sessions
            .get(project_id)
            .cloned()
            .unwrap_or_default();
        sessions.retain(|session| self.accepted_requirement_session(&session.id));
        let base_project = cache.projects_by_id.get(project_id).cloned();
        let mut projects = self.projects.write().await;
        let project = if let Some(project) = projects.get_mut(project_id) {
            project
        } else if let Some(project) = base_project {
            projects.entry(project_id.to_string()).or_insert(project)
        } else {
            drop(projects);
            self.invalidate_list_cache().await;
            return;
        };
        project.updated_at = sessions
            .first()
            .map(|session| session.updated_at)
            .unwrap_or_else(Utc::now);
        project.session_count = sessions.len() as u32;
        project.last_session_preview = sessions
            .first()
            .and_then(|session| session.last_message_preview.clone());
        drop(projects);
        self.invalidate_list_cache().await;
    }

    pub(crate) async fn find_project(&self, project_id: &str) -> Option<ProjectSummary> {
        if let Some(project) = self.projects.read().await.get(project_id).cloned() {
            return Some(project);
        }
        self.ensure_list_cache()
            .await
            .projects_by_id
            .get(project_id)
            .cloned()
    }

    pub(crate) async fn find_session(&self, session_id: &str) -> Option<SessionSummary> {
        let local = self.sessions.read().await.get(session_id).cloned();
        let mut session = if let Some(session) = local
            && !Self::has_rollout_filename_title(&session)
        {
            session
        } else {
            self.ensure_list_cache()
                .await
                .sessions_by_id
                .get(session_id)
                .cloned()?
        };
        // Both display and execution must resolve the imported thread's profile,
        // including canonical sessions saved before profile metadata was added.
        if session.agent == AgentKind::Codex
            && session.profile_id.is_none()
            && let Some((id, name)) = crate::session_store::codex_profile_for_session(&session.id)
        {
            session.profile_id = Some(id);
            session.profile_name = Some(name);
        }
        Some(self.with_runtime_approval(session).await)
    }

    fn has_rollout_filename_title(session: &SessionSummary) -> bool {
        session.agent == AgentKind::Codex
            && session
                .title
                .strip_prefix("rollout-")
                .and_then(|suffix| suffix.get(..19))
                .is_some_and(|timestamp| {
                    chrono::NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H-%M-%S").is_ok()
                })
    }

    async fn invalidate_list_cache(&self) {
        *self.list_cache.lock().await = None;
    }

    async fn fresh_list_cache(&self) -> Option<AggregatedListCache> {
        let cache = self
            .list_cache
            .lock()
            .await
            .as_ref()
            .filter(|existing| existing.checked_at.elapsed() < Self::LIST_CACHE_TTL)
            .cloned()?;
        if git_fingerprint_for_projects(&cache.projects) != cache.git_fingerprint
            || self.providers.catalog_revisions().await != cache.provider_revisions
        {
            return None;
        }
        Some(cache)
    }

    async fn ensure_list_cache(&self) -> AggregatedListCache {
        if let Some(cache) = self.fresh_list_cache().await {
            return cache;
        }
        // Concurrent list/detail requests share the same expensive refresh.
        let _refresh = self.list_refresh_lock.lock().await;
        if let Some(cache) = self.fresh_list_cache().await {
            return cache;
        }

        let provider_revisions = self.providers.catalog_revisions().await;
        let mut merged_projects = HashMap::new();
        let mut merged_sessions = HashMap::new();
        let mut provider_titles = HashMap::new();
        for provider in self.providers.all() {
            merged_projects.extend(provider.list_projects().await);
            let (sessions, titles) = provider.list_sessions_with_titles().await;
            provider_titles.extend(titles.into_iter().filter(|(id, title)| {
                title != id && !crate::workspace_agent::is_placeholder_title(title)
            }));
            merged_sessions.extend(sessions);
        }

        {
            let projects = self.projects.read().await;
            for (id, project) in projects.iter() {
                merged_projects.insert(id.clone(), project.clone());
            }
        }
        let mut repaired_titles = false;
        {
            let overrides = self.session_title_overrides.read().await;
            let mut sessions = self.sessions.write().await;
            for (id, session) in sessions.iter_mut() {
                // Imported sessions may have persisted the old filename fallback.
                // Only repair that generated title; explicit renames stay local.
                if Self::has_rollout_filename_title(session)
                    && !overrides.contains_key(id)
                    && let Some(provider_session) = merged_sessions.get(id)
                    && !provider_session.title.trim().is_empty()
                    && provider_session.title != session.title
                {
                    if session.last_message_preview.as_deref() == Some(session.title.as_str()) {
                        session.last_message_preview =
                            provider_session.last_message_preview.clone();
                    }
                    session.title = provider_session.title.clone();
                    repaired_titles = true;
                }
                merged_sessions.insert(id.clone(), session.clone());
            }
        }
        if repaired_titles && let Err(error) = self.write_session_metadata().await {
            debug_log!("[catalog] failed to persist repaired session titles: {error}");
        }

        let project_roots = merged_projects
            .iter()
            .map(|(project_id, project)| (project_id.clone(), project.root_path.clone()))
            .collect::<Vec<_>>();
        let project_git_states = tokio::task::spawn_blocking(move || {
            project_roots
                .into_iter()
                .map(|(id, root)| {
                    let icon = crate::project_icon::discover(&root);
                    (id, (git_project_state(&root), icon))
                })
                .collect::<HashMap<_, _>>()
        })
        .await
        .expect("project Git status task should complete");
        for (project_id, project) in &mut merged_projects {
            if let Some((state, icon)) = project_git_states.get(project_id) {
                project.icon_data_uri = icon.clone();
                project.git_branch = state.branch.clone();
                project.git_status = state.status.clone();
            }
        }

        let runtime_refs = {
            let runtime = self.runtime.lock().await;
            runtime
                .iter()
                .filter_map(|(session_id, state)| {
                    state
                        .provider_session_ref
                        .as_ref()
                        .map(|session_ref| (session_id.clone(), session_ref.clone()))
                })
                .collect::<HashMap<_, _>>()
        };
        let visible_ids = merged_sessions.keys().cloned().collect::<HashSet<_>>();
        let visible_descendants = runtime_refs
            .iter()
            .filter(|(source, target)| {
                visible_ids.contains(*source) && visible_ids.contains(*target)
            })
            .map(|(_, target)| target.clone())
            .collect::<HashSet<_>>();
        let visible_roots = visible_ids
            .iter()
            .filter(|session_id| {
                runtime_refs.contains_key(*session_id) && !visible_descendants.contains(*session_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        for session_id in visible_roots {
            let Some(local_session) = merged_sessions.get(&session_id).cloned() else {
                continue;
            };
            let linked_refs = provider_session_ref_chain_from_refs(&runtime_refs, &session_id);
            let merged = linked_refs
                .into_iter()
                .filter_map(|session_ref| merged_sessions.remove(&session_ref))
                .fold(local_session, Self::merge_linked_sessions);
            merged_sessions.insert(session_id, merged);
        }

        let native_titles = merged_sessions
            .values()
            .filter_map(|session| {
                let refs = provider_session_ref_chain_from_refs(&runtime_refs, &session.id);
                let project_title = merged_projects
                    .get(&session.project_id)
                    .map(|project| format!("{} 会话", project.name));
                refs.iter()
                    .rev()
                    .chain(std::iter::once(&session.id))
                    .find_map(|id| {
                        provider_titles
                            .get(id)
                            .filter(|title| project_title.as_ref() != Some(*title))
                    })
                    .map(|title| (session.id.clone(), title.clone()))
            })
            .collect();
        let mut all_sessions = merged_sessions.into_values().collect::<Vec<_>>();
        all_sessions.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        // Acceptance Agent sessions are retained in the local store so the
        // acceptance pipeline can continue sending prompts and reports can
        // link back to their history. They are internal implementation
        // sessions, though, so exclude them from every user-facing aggregate
        // list (global, per-project, domain sync, and project counts).
        let sessions = all_sessions
            .iter()
            .filter(|session| !is_internal_acceptance_session_id(&session.id))
            .cloned()
            .collect::<Vec<_>>();

        let mut project_sessions = HashMap::<String, Vec<SessionSummary>>::new();
        for session in &sessions {
            project_sessions
                .entry(session.project_id.clone())
                .or_default()
                .push(session.clone());
        }

        for (project_id, project) in &mut merged_projects {
            if let Some(project_items) = project_sessions.get(project_id)
                && let Some(latest_session) = project_items.first()
            {
                project.updated_at = latest_session.updated_at;
                project.session_count = project_items.len() as u32;
                project.last_session_preview = latest_session.last_message_preview.clone();
            }
        }

        let mut projects = merged_projects.into_values().collect::<Vec<_>>();
        projects.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));

        let cache = AggregatedListCache {
            checked_at: Instant::now(),
            provider_revisions,
            git_fingerprint: project_git_states
                .values()
                .map(|(state, _)| state.fingerprint)
                .fold(0, |acc, fingerprint| acc ^ fingerprint),
            projects_by_id: projects
                .iter()
                .cloned()
                .map(|project| (project.id.clone(), project))
                .collect(),
            // Keep the complete index for direct lookup by acceptance detail,
            // message history, and report generation. Only the list-shaped
            // fields above are user-visible.
            sessions_by_id: all_sessions
                .iter()
                .cloned()
                .map(|session| (session.id.clone(), session))
                .collect(),
            projects,
            sessions,
            project_sessions,
            native_titles,
        };

        let mut slot = self.list_cache.lock().await;
        *slot = Some(cache.clone());
        cache
    }

    fn merge_linked_sessions(
        mut local_session: SessionSummary,
        provider_session: SessionSummary,
    ) -> SessionSummary {
        let provider_is_newer = provider_session.updated_at > local_session.updated_at;
        if local_session.runtime_session_ref.is_none() {
            local_session.runtime_session_ref = provider_session.runtime_session_ref.clone();
        }
        local_session.status =
            Self::preferred_session_status(local_session.status, provider_session.status);

        if provider_is_newer {
            local_session.updated_at = provider_session.updated_at;
            local_session.unread_count = provider_session.unread_count;
        } else {
            local_session.unread_count = local_session
                .unread_count
                .max(provider_session.unread_count);
        }

        if (provider_is_newer
            || local_session
                .last_message_preview
                .as_deref()
                .is_none_or(|preview| preview.trim().is_empty()))
            && provider_session
                .last_message_preview
                .as_deref()
                .is_some_and(|preview| !preview.trim().is_empty())
        {
            local_session.last_message_preview = provider_session.last_message_preview;
        }

        local_session.pending_approval = local_session
            .pending_approval
            .or(provider_session.pending_approval);
        local_session
    }

    fn preferred_session_status(
        local_status: SessionStatus,
        provider_status: SessionStatus,
    ) -> SessionStatus {
        let rank = |status: &SessionStatus| match status {
            SessionStatus::AwaitingApproval => 6,
            SessionStatus::Interrupted => 5,
            SessionStatus::Running => 4,
            SessionStatus::Waiting => 3,
            SessionStatus::Failed => 2,
            SessionStatus::Idle => 1,
        };

        if rank(&local_status) >= rank(&provider_status) {
            local_status
        } else {
            provider_status
        }
    }

    fn provider_for_agent(
        &self,
        agent: crate::models::AgentKind,
    ) -> Option<Arc<dyn crate::adapter::AgentProvider>> {
        self.providers.get(agent)
    }
}

// An early import could create a second turn for an archived echo of a native
// input. Require both sides of the exchange to match and a unique native turn.
fn mirrored_imported_turns(
    state: &SessionState,
) -> impl Iterator<Item = &crate::session_domain::Turn> {
    fn final_reply(turn: &crate::session_domain::Turn) -> Option<&str> {
        turn.segments
            .iter()
            .rev()
            .filter_map(|segment| segment.message.as_ref())
            .find(|message| {
                message.purpose == MessagePurpose::Final && !message.content.trim().is_empty()
            })
            .map(|message| message.content.trim())
    }

    state.turns.iter().filter(|imported| {
        if !imported.id.starts_with("imported-turn-")
            || imported.status != TurnStatus::Completed
            || imported.user_message.content.trim().is_empty()
        {
            return false;
        }
        let Some(reply) = final_reply(imported) else {
            return false;
        };
        state
            .turns
            .iter()
            .filter(|native| {
                !native.id.starts_with("imported-turn-")
                    && native.status == TurnStatus::Completed
                    && native.user_message.content == imported.user_message.content
                    && (imported.user_message.created_at - native.user_message.created_at)
                        .num_milliseconds()
                        .abs()
                        <= 30_000
                    && native
                        .completed_at
                        .is_some_and(|end| imported.user_message.created_at <= end)
                    && final_reply(native) == Some(reply)
            })
            .count()
            == 1
    })
}

fn project_session_history(mut state: SessionState, latest_turn_cancelled: bool) -> SessionState {
    if state.session.status == DomainSessionStatus::Idle && latest_turn_cancelled {
        state.session.status = DomainSessionStatus::Interrupted;
    }
    if state.session.agent == AgentKind::Codex {
        let mirrored = mirrored_imported_turns(&state)
            .map(|turn| turn.id.clone())
            .collect::<HashSet<_>>();
        state.turns.retain(|turn| !mirrored.contains(&turn.id));
        for turn in &mut state.turns {
            // Prefer the most recent copy, which retains its actual position
            // after the progress messages leading up to the reply.
            let mut final_texts = HashSet::new();
            let mut duplicate_ids = HashSet::new();
            for segment in turn.segments.iter().rev() {
                let Some(message) = &segment.message else {
                    continue;
                };
                if message.purpose == MessagePurpose::User {
                    final_texts.clear();
                } else if message.purpose == MessagePurpose::Final
                    && message.state == EntityState::Completed
                    && !message.content.trim().is_empty()
                    && !final_texts.insert(message.content.trim())
                {
                    duplicate_ids.insert(segment.id.clone());
                }
            }
            turn.segments
                .retain(|segment| !duplicate_ids.contains(&segment.id));
            if !duplicate_ids.is_empty() {
                turn.final_assistant_message_id = turn
                    .segments
                    .iter()
                    .rev()
                    .filter_map(|segment| segment.message.as_ref())
                    .find(|message| {
                        message.purpose == MessagePurpose::Final
                            && message.state == EntityState::Completed
                    })
                    .map(|message| message.id.clone());
            }
        }
    } else if state.session.agent == AgentKind::ClaudeCode {
        state.turns.retain(|turn| {
            !crate::claude_store::is_local_command_metadata(&turn.user_message.content)
        });
        if state.session.title.contains("<paste") {
            state.session.title = crate::claude_store::claude_title(&state.session.title);
        }
    }
    state
}

fn completed_codex_history_is_ready(state: &SessionState, messages: &[ChatMessage]) -> bool {
    let Some(domain_final) = state
        .turns
        .iter()
        .rev()
        .flat_map(|turn| turn.segments.iter().rev())
        .filter_map(|segment| segment.message.as_ref())
        .find(|message| message.purpose == MessagePurpose::Final)
    else {
        return false;
    };
    messages.iter().rev().find_map(|message| {
        (message.role == MessageRole::Assistant).then_some(message.content.trim())
    }) == Some(domain_final.content.trim())
}

fn classify_activity_kind(content: &str) -> ActivityKind {
    let normalized = content.to_ascii_lowercase();
    if normalized.starts_with("[reasoning]") {
        ActivityKind::Reasoning
    } else if normalized.contains("completed")
        || normalized.contains("finished")
        || normalized.contains(" exited")
        || normalized.contains(":output]")
    {
        ActivityKind::ToolResult
    } else if normalized.starts_with("[exec]")
        || normalized.starts_with("[process]")
        || normalized.starts_with("[command")
        || normalized.starts_with("[acp:")
        || normalized.contains("tool_call")
    {
        ActivityKind::ToolCall
    } else {
        ActivityKind::Progress
    }
}

fn session_diff_key(event: &SessionDiffEvent) -> String {
    format!(
        "{}:{}",
        event.conversation_turn_id.as_deref().unwrap_or_default(),
        event.files.first().cloned().unwrap_or_default()
    )
}

fn dedupe_session_diffs(diffs: Vec<SessionDiffEvent>) -> Vec<SessionDiffEvent> {
    let mut deduped = Vec::new();
    for diff in diffs {
        let key = session_diff_key(&diff);
        deduped.retain(|item| session_diff_key(item) != key);
        deduped.push(diff);
    }
    deduped
}

#[derive(Debug, Clone, Default)]
struct GitProjectState {
    branch: Option<String>,
    status: Option<ProjectGitStatus>,
    fingerprint: u64,
}

#[derive(Debug, Clone)]
struct GitStatusState {
    branch: Option<String>,
    project_status: ProjectGitStatus,
    detail: GitStatusDetail,
}

fn git_fingerprint_for_projects(projects: &[ProjectSummary]) -> u64 {
    projects
        .iter()
        .map(|project| git_project_state_with_status(&project.root_path, false).fingerprint)
        .fold(0, |acc, fingerprint| acc ^ fingerprint)
}

fn git_project_state(root_path: &str) -> GitProjectState {
    git_project_state_with_status(root_path, true)
}

fn git_project_state_with_status(root_path: &str, include_status: bool) -> GitProjectState {
    if root_path.contains("://") {
        return GitProjectState::default();
    }

    let root = Path::new(root_path);
    let Some(git_dir) = resolve_git_dir(root) else {
        return GitProjectState::default();
    };
    let head_path = git_dir.join("HEAD");
    let head = match fs::read_to_string(&head_path) {
        Ok(value) => value.trim().to_string(),
        Err(_) => return GitProjectState::default(),
    };

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    root_path.hash(&mut hasher);
    head.hash(&mut hasher);
    file_fingerprint_for_cache(&head_path).hash(&mut hasher);

    file_fingerprint_for_cache(&git_dir.join("index")).hash(&mut hasher);
    file_fingerprint_for_cache(&git_dir.join("packed-refs")).hash(&mut hasher);
    file_fingerprint_for_cache(&git_dir.join("FETCH_HEAD")).hash(&mut hasher);

    let branch_from_head = head
        .strip_prefix("ref:")
        .map(str::trim)
        .and_then(|reference| {
            file_fingerprint_for_cache(&git_dir.join(reference)).hash(&mut hasher);
            reference
                .strip_prefix("refs/heads/")
                .map(ToString::to_string)
        });
    let status = include_status
        .then(|| git_status_for_project(root_path))
        .flatten();

    GitProjectState {
        branch: status
            .as_ref()
            .and_then(|state| state.branch.clone())
            .or(branch_from_head),
        status: status.map(|state| state.project_status),
        fingerprint: hasher.finish(),
    }
}

fn git_status_for_project(root_path: &str) -> Option<GitStatusState> {
    if root_path.contains("://") {
        return None;
    }

    let output = Command::new("git")
        .args(["status", "--porcelain=v1", "--branch"])
        .current_dir(root_path)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    parse_git_status_output(&String::from_utf8_lossy(&output.stdout))
}

/// Bounded, read-only status lookup for the assistant's current project.
pub(crate) async fn workspace_project_git_status(root_path: &str) -> Option<GitStatusDetail> {
    if root_path.contains("://") {
        return None;
    }
    let mut command = tokio::process::Command::new("git");
    command
        .args([
            "-c",
            "core.fsmonitor=false",
            "status",
            "--porcelain=v1",
            "--branch",
        ])
        .current_dir(root_path)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("LC_ALL", "C")
        .kill_on_drop(true);
    let output = tokio::time::timeout(std::time::Duration::from_secs(2), command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    parse_git_status_output(&String::from_utf8_lossy(&output.stdout)).map(|status| status.detail)
}

fn parse_git_status_output(output: &str) -> Option<GitStatusState> {
    let mut branch = None;
    let mut staged = false;
    let mut unstaged = false;
    let mut untracked = false;
    let mut staged_count = 0u32;
    let mut unstaged_count = 0u32;
    let mut untracked_count = 0u32;
    let mut ahead = None;
    let mut behind = None;

    for line in output.lines() {
        if let Some(header) = line.strip_prefix("## ") {
            parse_git_branch_header(header, &mut branch, &mut ahead, &mut behind);
            continue;
        }

        if line.starts_with("??") {
            untracked = true;
            untracked_count += 1;
            continue;
        }

        let mut chars = line.chars();
        let index_status = chars.next().unwrap_or(' ');
        let worktree_status = chars.next().unwrap_or(' ');
        if index_status != ' ' {
            staged = true;
            staged_count += 1;
        }
        if worktree_status != ' ' {
            unstaged = true;
            unstaged_count += 1;
        }
    }

    let dirty = staged || unstaged || untracked;
    let detail_branch = branch.clone();
    Some(GitStatusState {
        branch,
        project_status: if dirty {
            ProjectGitStatus::Dirty
        } else {
            ProjectGitStatus::Clean
        },
        detail: GitStatusDetail {
            branch: detail_branch,
            dirty,
            staged,
            unstaged,
            untracked,
            changed_count: staged_count + unstaged_count + untracked_count,
            staged_count,
            unstaged_count,
            untracked_count,
            ahead,
            behind,
        },
    })
}

fn parse_git_branch_header(
    header: &str,
    branch: &mut Option<String>,
    ahead: &mut Option<u32>,
    behind: &mut Option<u32>,
) {
    let (name, tracking) = header
        .split_once("...")
        .map_or((header, None), |(name, rest)| (name, Some(rest)));
    let name = name.trim();
    let name = name
        .strip_prefix("No commits yet on ")
        .or_else(|| name.strip_prefix("Initial commit on "))
        .unwrap_or(name);
    if !name.is_empty() && name != "HEAD (no branch)" {
        *branch = Some(name.to_string());
    }

    if let Some(tracking) = tracking
        && let Some(start) = tracking.find('[')
        && let Some(end) = tracking[start + 1..].find(']')
    {
        for item in tracking[start + 1..start + 1 + end].split(',') {
            let item = item.trim();
            if let Some(value) = item.strip_prefix("ahead ") {
                *ahead = value.parse().ok();
            } else if let Some(value) = item.strip_prefix("behind ") {
                *behind = value.parse().ok();
            }
        }
    }
}

pub(crate) fn resolve_git_dir(root: &Path) -> Option<PathBuf> {
    let git_path = root.join(".git");
    if git_path.is_dir() {
        return Some(git_path);
    }

    let content = fs::read_to_string(&git_path).ok()?;
    let path = content.trim().strip_prefix("gitdir:")?.trim();
    let git_dir = PathBuf::from(path);
    Some(if git_dir.is_absolute() {
        git_dir
    } else {
        root.join(git_dir)
    })
}

fn file_fingerprint_for_cache(path: &Path) -> Option<(u64, u128)> {
    let metadata = fs::metadata(path).ok()?;
    let modified = metadata
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis();
    Some((metadata.len(), modified))
}

async fn load_persisted_runtime(path: &PathBuf) -> HashMap<String, PersistedSessionRuntimeState> {
    match tokio::fs::read_to_string(path).await {
        Ok(body) => serde_json::from_str::<HashMap<String, PersistedSessionRuntimeState>>(&body)
            .unwrap_or_default(),
        Err(_) => HashMap::new(),
    }
}

pub(crate) fn rotate_restored_session_log() -> Result<(), String> {
    let path = domain_store_path(&session_metadata_store_path());
    SessionDomainStore::open(&path)?.rotate_log_epoch()
}

fn domain_store_path(metadata_path: &Path) -> PathBuf {
    let file_name = metadata_path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("sessions-metadata.json");
    metadata_path.with_file_name(format!("{file_name}.v2.sqlite3"))
}
fn pi_plugin_store_path(metadata_path: &Path) -> PathBuf {
    metadata_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from(".omni-code"))
        .join("pi-plugins")
}

async fn write_persisted_runtime(
    path: &PathBuf,
    runtime: &HashMap<String, PersistedSessionRuntimeState>,
) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let body = serde_json::to_string_pretty(runtime)
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    tokio::fs::write(path, body).await
}

async fn load_persisted_session_metadata(path: &PathBuf) -> PersistedSessionMetadata {
    match tokio::fs::read_to_string(path).await {
        Ok(body) => serde_json::from_str::<PersistedSessionMetadata>(&body).unwrap_or_default(),
        Err(_) => PersistedSessionMetadata::default(),
    }
}

fn runtime_store_path() -> PathBuf {
    crate::bridge_settings::data_dir().join("session-runtime.json")
}

fn session_metadata_store_path() -> PathBuf {
    crate::bridge_settings::data_dir().join("session-metadata.json")
}

fn approval_choice_preview(choice: &ApprovalChoice) -> &'static str {
    match choice {
        ApprovalChoice::Accept => "审批已允许",
        ApprovalChoice::AcceptForSession => "当前会话已允许后续同类请求",
        ApprovalChoice::AlwaysAllow => "已永久允许此类请求",
        ApprovalChoice::Decline => "审批已拒绝",
        ApprovalChoice::Cancel => "审批已取消",
    }
}

fn always_allow_prompt_rule(command: &str) -> String {
    let quoted_command =
        serde_json::to_string(command).unwrap_or_else(|_| format!("\"{command}\""));
    format!(
        "Always allow commands that perform the same kind of operation as {quoted_command}, unless a hard safety block applies."
    )
}

fn decorate_user_content(input: &SendMessageInput) -> String {
    match input.input_mode {
        InputMode::Text => input.content.clone(),
        InputMode::Voice => format!("[voice] {}", input.content),
    }
}

fn sort_messages(mut messages: Vec<ChatMessage>) -> Vec<ChatMessage> {
    messages.sort_by(|left, right| {
        left.created_at
            .cmp(&right.created_at)
            .then_with(|| left.id.cmp(&right.id))
    });
    messages
}

fn replay_events_from_stream(stream: &EventStreamState, event_id: u64) -> EventReplay {
    let high_watermark = stream.next_event_id.saturating_sub(1);
    if event_id > high_watermark {
        return EventReplay::SyncRequired;
    }
    let Some(oldest) = stream.log.front() else {
        return EventReplay::Events(Vec::new());
    };
    if event_id.saturating_add(1) < oldest.id {
        return EventReplay::SyncRequired;
    }
    EventReplay::Events(
        stream
            .log
            .iter()
            .filter(|event| event.id > event_id)
            .cloned()
            .collect(),
    )
}

fn message_title(content: &str) -> String {
    let title = content
        .lines()
        .find_map(|line| {
            let trimmed = line.trim();
            (!trimmed.is_empty()).then_some(trimmed)
        })
        .unwrap_or("移动端消息");
    title.chars().take(24).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        adapter::AgentProvider,
        bridge_settings::{AiApprovalSettings, BridgeSettingsInput},
        models::{
            AUTO_PROVIDER_ID, AgentKind, ApiFormat, ChatMessage, MessageRole, ModelProviderConfig,
            SessionSummary,
        },
    };
    use anyhow::Result;
    use async_trait::async_trait;
    use chrono::Utc;
    use std::{
        collections::HashMap,
        sync::Arc,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::{Mutex as TokioMutex, mpsc};

    #[test]
    fn always_allow_rule_expands_to_similar_operations_and_keeps_hard_blocks() {
        let rule = always_allow_prompt_rule("docker compose ps");
        assert!(rule.contains("same kind of operation"));
        assert!(rule.contains("docker compose ps"));
        assert!(rule.contains("unless a hard safety block applies"));
    }

    struct TestMessageProvider {
        revision: std::sync::atomic::AtomicU64,
        sessions: TokioMutex<HashMap<String, SessionSummary>>,
        native_titles: TokioMutex<HashMap<String, String>>,
        messages: TokioMutex<HashMap<String, Vec<ChatMessage>>>,
        cancelled: TokioMutex<Vec<(String, Option<String>)>>,
    }

    impl TestMessageProvider {
        fn new(messages: HashMap<String, Vec<ChatMessage>>) -> Self {
            Self {
                revision: std::sync::atomic::AtomicU64::new(0),
                sessions: TokioMutex::new(HashMap::new()),
                native_titles: TokioMutex::new(HashMap::new()),
                messages: TokioMutex::new(messages),
                cancelled: TokioMutex::new(Vec::new()),
            }
        }

        async fn set_session(&self, session: SessionSummary) {
            self.sessions
                .lock()
                .await
                .insert(session.id.clone(), session);
            self.revision
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        async fn set_messages(&self, session_id: impl Into<String>, messages: Vec<ChatMessage>) {
            self.messages
                .lock()
                .await
                .insert(session_id.into(), messages);
        }

        async fn set_native_title(&self, session_id: &str, title: &str) {
            self.native_titles
                .lock()
                .await
                .insert(session_id.to_owned(), title.to_owned());
            self.revision
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        async fn cancelled_sessions(&self) -> Vec<(String, Option<String>)> {
            self.cancelled.lock().await.clone()
        }
    }

    #[async_trait]
    impl AgentProvider for TestMessageProvider {
        async fn catalog_revision(&self) -> Option<u64> {
            Some(self.revision.load(std::sync::atomic::Ordering::SeqCst))
        }

        async fn message_revision(&self, session_id: &str) -> Option<String> {
            self.messages
                .lock()
                .await
                .get(session_id)
                .map(|messages| messages.len().to_string())
        }

        async fn list_sessions(&self) -> HashMap<String, SessionSummary> {
            self.sessions.lock().await.clone()
        }

        async fn list_sessions_with_titles(
            &self,
        ) -> (HashMap<String, SessionSummary>, HashMap<String, String>) {
            (
                self.list_sessions().await,
                self.native_titles.lock().await.clone(),
            )
        }

        async fn list_messages(&self, session_id: &str) -> Option<Vec<ChatMessage>> {
            self.messages.lock().await.get(session_id).cloned()
        }

        async fn cancel_session(
            &self,
            session_id: &str,
            runtime_session_ref: Option<&str>,
        ) -> Result<bool> {
            self.cancelled.lock().await.push((
                session_id.to_string(),
                runtime_session_ref.map(str::to_string),
            ));
            Ok(true)
        }

        async fn run_session(
            &self,
            _state: Arc<AppState>,
            _session: SessionSummary,
            _input: ChatMessage,
            _system_prompt: Option<String>,
            _reply: ChatMessage,
            _provider_config: Option<ResolvedProviderConfig>,
            _reasoning_effort: Option<crate::models::ReasoningEffort>,
        ) -> Result<()> {
            Ok(())
        }
    }

    struct PanickingProvider;

    #[async_trait]
    impl AgentProvider for PanickingProvider {
        async fn run_session(
            &self,
            _state: Arc<AppState>,
            _session: SessionSummary,
            _input: ChatMessage,
            _system_prompt: Option<String>,
            _reply: ChatMessage,
            _provider_config: Option<ResolvedProviderConfig>,
            _reasoning_effort: Option<crate::models::ReasoningEffort>,
        ) -> Result<()> {
            panic!("simulated provider task panic");
        }
    }

    fn test_path(prefix: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("omni-code-bridge-{prefix}-{unique}.json"))
    }

    async fn test_state(prefix: &str) -> AppState {
        let settings_path = test_path(&format!("{prefix}-settings"));
        let runtime_path = test_path(&format!("{prefix}-runtime"));
        let metadata_path = test_path(&format!("{prefix}-metadata"));
        AppState::new_with_paths(settings_path, runtime_path, metadata_path).await
    }

    async fn test_state_with_providers(prefix: &str, providers: ProviderRegistry) -> AppState {
        let settings_path = test_path(&format!("{prefix}-settings"));
        let runtime_path = test_path(&format!("{prefix}-runtime"));
        let metadata_path = test_path(&format!("{prefix}-metadata"));
        AppState::new_with_paths_and_providers(
            settings_path,
            runtime_path,
            metadata_path,
            providers,
        )
        .await
    }

    fn test_message(
        id: &str,
        session_id: &str,
        role: MessageRole,
        content: &str,
        created_at: chrono::DateTime<Utc>,
    ) -> ChatMessage {
        ChatMessage {
            assistant_phase: None,
            id: id.to_string(),
            session_id: session_id.to_string(),
            role,
            content: content.to_string(),
            created_at,
        }
    }

    async fn metadata_test_state(prefix: &str) -> (Arc<AppState>, SessionSummary) {
        let state = Arc::new(
            test_state_with_providers(prefix, ProviderRegistry::from_map(HashMap::new())).await,
        );
        let project = state
            .create_project(CreateProjectInput {
                name: "Metadata fixture".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Persistent metadata".to_string()),
                agent: AgentKind::Custom,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        (state, session)
    }

    #[tokio::test]
    async fn first_input_names_default_session_in_detail_catalog_and_events() {
        let (state, session) = metadata_test_state("first-input-title").await;
        let project = state.find_project(&session.project_id).await.unwrap();
        let mut default = session.clone();
        default.title = format!("{} 会话", project.name);
        state
            .sessions
            .write()
            .await
            .insert(default.id.clone(), default.clone());
        state
            .session_domain
            .sync_session_metadata(&default)
            .unwrap();

        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "name-command".into(),
            turn_id: "name-turn".into(),
            user_message_id: "name-input".into(),
            content: "\nCheck the recent title\nDetails".into(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        state
            .create_domain_turn(&session.id, &command)
            .await
            .unwrap();
        let detail = state.get_session(&session.id).await.unwrap();
        let snapshot = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        let (event_session, _) = state
            .domain_event_snapshot(&session.id, Some("name-turn"))
            .unwrap()
            .unwrap();
        let catalog = state.list_domain_session_summaries(None).await.unwrap();
        let recent = catalog.iter().find(|row| row.id == session.id).unwrap();

        for title in [
            &detail.session.title,
            &snapshot.session.title,
            &event_session.title,
            &recent.title,
        ] {
            assert_eq!(title, "Check the recent title");
        }
        state
            .update_session_title(&session.id, default.title.clone())
            .await
            .unwrap();
        let renamed = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(renamed.session.title, default.title);
    }

    #[tokio::test]
    async fn native_session_title_replaces_temporary_title_across_surfaces() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("native-title", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Title fixture".into(),
                root_path: std::env::temp_dir().to_string_lossy().into_owned(),
            })
            .await;
        let input = CreateSessionInput {
            client_session_id: Uuid::new_v4().to_string(),
            project_id: project.id,
            title: None,
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        let session = state.create_user_session(input.clone()).await.unwrap();
        let mut native = session.clone();
        native.id = "agent-thread".into();
        native.title = "Provider preview rather than a native name".into();
        provider.set_session(native.clone()).await;
        state
            .set_provider_session_ref(&session.id, Some(native.id.clone()))
            .await;
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "title-command".into(),
            turn_id: "title-turn".into(),
            user_message_id: "title-user".into(),
            content: "Inspect the interface then fix the layout".into(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        state
            .create_domain_turn(&session.id, &command)
            .await
            .unwrap();
        state.poll_native_title_catalog().await.unwrap();
        assert_eq!(
            state.get_session(&session.id).await.unwrap().session.title,
            "Inspect the interface th"
        );

        let agent_title = "Improve the interface layout on narrow screens";
        provider.set_native_title(&native.id, agent_title).await;
        state.poll_native_title_catalog().await.unwrap();
        let (event, _) = state
            .domain_event_snapshot(&session.id, None)
            .unwrap()
            .unwrap();
        assert_eq!(event.title, agent_title);
        assert_eq!(
            state.get_session(&session.id).await.unwrap().session.title,
            agent_title
        );
        assert_eq!(
            state
                .domain_session_state(&session.id)
                .await
                .unwrap()
                .unwrap()
                .session
                .title,
            agent_title
        );
        assert_eq!(
            state
                .list_project_sessions(&session.project_id)
                .await
                .unwrap()[0]
                .title,
            agent_title
        );
        assert_eq!(
            state.list_domain_session_summaries(None).await.unwrap()[0].title,
            agent_title
        );

        state
            .update_session_title(&session.id, "My custom title".into())
            .await
            .unwrap();
        provider
            .set_native_title(&native.id, "A later title from the agent")
            .await;
        state.poll_native_title_catalog().await.unwrap();
        assert_eq!(
            state.get_session(&session.id).await.unwrap().session.title,
            "My custom title"
        );
        assert_eq!(
            state.list_domain_session_summaries(None).await.unwrap()[0].title,
            "My custom title"
        );

        let named = state
            .create_user_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                title: Some("Named on creation".into()),
                ..input
            })
            .await
            .unwrap();
        provider.set_native_title(&named.id, agent_title).await;
        assert_eq!(
            state.get_session(&named.id).await.unwrap().session.title,
            "Named on creation"
        );
    }

    #[tokio::test]
    async fn metadata_snapshot_preserves_recovery_fields_without_assistant_history() {
        let (state, session) = metadata_test_state("metadata-filter").await;
        let now = Utc::now();
        state.messages.write().await.insert(
            session.id.clone(),
            Arc::new(vec![
                test_message("user", &session.id, MessageRole::User, "用户输入", now),
                test_message(
                    "assistant",
                    &session.id,
                    MessageRole::Assistant,
                    &"assistant history".repeat(128 * 1024),
                    now,
                ),
                test_message(
                    "progress",
                    &session.id,
                    MessageRole::System,
                    "执行进度",
                    now,
                ),
            ]),
        );
        state.session_diffs.write().await.insert(
            session.id.clone(),
            vec![SessionDiffEvent {
                session_id: session.id.clone(),
                conversation_turn_id: None,
                files: vec!["src/main.rs".to_string()],
                added: Some(1),
                removed: Some(0),
                patch: Some("+saved change".to_string()),
                summary: None,
            }],
        );
        state
            .session_title_overrides
            .write()
            .await
            .insert(session.id.clone(), "自定义标题".to_string());
        state
            .unread_message_ids
            .write()
            .await
            .insert(session.id.clone(), "assistant".to_string());
        state
            .sessions
            .write()
            .await
            .get_mut(&session.id)
            .unwrap()
            .unread_count = 1;
        state.write_session_metadata().await.unwrap();

        let metadata = load_persisted_session_metadata(&state.session_metadata_store_path).await;
        let entry = &metadata.sessions[&session.id];
        assert_eq!(entry.title.as_deref(), Some("自定义标题"));
        assert_eq!(entry.last_unread_message_id.as_deref(), Some("assistant"));
        assert_eq!(entry.user_messages.len(), 1);
        assert_eq!(entry.user_messages[0].content, "用户输入");
        assert_eq!(entry.system_messages.len(), 1);
        assert_eq!(entry.system_messages[0].content, "执行进度");
        assert_eq!(entry.diffs[0].patch.as_deref(), Some("+saved change"));
        assert!(
            fs::metadata(&state.session_metadata_store_path)
                .unwrap()
                .len()
                < 16 * 1024
        );
        assert_eq!(state.messages.read().await[&session.id].len(), 3);

        let restored = AppState::new_with_paths_and_providers(
            test_path("metadata-filter-restored-settings"),
            state.runtime_store_path.clone(),
            state.session_metadata_store_path.clone(),
            ProviderRegistry::from_map(HashMap::new()),
        )
        .await;
        assert_eq!(restored.messages.read().await[&session.id].len(), 2);
        assert_eq!(
            restored.session_diffs.read().await[&session.id][0]
                .patch
                .as_deref(),
            Some("+saved change")
        );
        assert_eq!(
            restored.unread_message_ids.read().await[&session.id],
            "assistant"
        );
    }

    #[tokio::test]
    async fn metadata_progress_coalesces_and_critical_writes_flush_pending_updates() {
        let (state, session) = metadata_test_state("metadata-coalesce").await;
        state.start_metadata_writer_with_interval(Duration::from_secs(60));
        let before = fs::read(&state.session_metadata_store_path).unwrap();
        let saved = state
            .metadata_writes
            .persisted_generation
            .load(Ordering::Acquire);
        for index in 0..100 {
            state
                .emit_progress(&session.id, format!("progress {index}"))
                .await;
        }
        assert_eq!(
            fs::read(&state.session_metadata_store_path).unwrap(),
            before
        );
        assert_eq!(
            state
                .metadata_writes
                .persisted_generation
                .load(Ordering::Acquire),
            saved
        );

        state
            .update_session_title(&session.id, "关键状态立即保存".to_string())
            .await
            .unwrap();
        let metadata = load_persisted_session_metadata(&state.session_metadata_store_path).await;
        let entry = &metadata.sessions[&session.id];
        assert_eq!(entry.title.as_deref(), Some("关键状态立即保存"));
        assert_eq!(entry.system_messages.len(), 100);
        assert_eq!(entry.system_messages.last().unwrap().content, "progress 99");

        state.emit_progress(&session.id, "last progress").await;
        state.finish_turn(&session.id).await;
        let metadata = load_persisted_session_metadata(&state.session_metadata_store_path).await;
        assert_eq!(metadata.sessions[&session.id].system_messages.len(), 101);
        assert_eq!(
            state
                .metadata_writes
                .persisted_generation
                .load(Ordering::Acquire),
            state.metadata_writes.generation.load(Ordering::Acquire)
        );
    }

    #[tokio::test]
    async fn metadata_periodic_writer_flushes_during_continuous_activity() {
        let (state, session) = metadata_test_state("metadata-periodic").await;
        state.start_metadata_writer_with_interval(Duration::from_millis(30));
        let stop = Arc::new(AtomicBool::new(false));
        let producer = {
            let state = Arc::clone(&state);
            let id = session.id.clone();
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                while !stop.load(Ordering::Acquire) {
                    state.emit_progress(&id, "still running").await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let metadata =
                    load_persisted_session_metadata(&state.session_metadata_store_path).await;
                if !metadata.sessions[&session.id].system_messages.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("continuous progress must not postpone the flush indefinitely");
        assert!(!producer.is_finished());
        stop.store(true, Ordering::Release);
        producer.await.unwrap();
        state.flush_pending_session_metadata().await.unwrap();
        let metadata = load_persisted_session_metadata(&state.session_metadata_store_path).await;
        assert_eq!(
            metadata.sessions[&session.id].system_messages.len(),
            state.messages.read().await[&session.id].len()
        );
    }

    #[tokio::test]
    async fn metadata_failed_write_remains_dirty_and_can_be_retried() {
        let (mut state, session) = metadata_test_state("metadata-retry").await;
        let original = state.session_metadata_store_path.clone();
        let before = fs::read(&original).unwrap();
        let blocked_parent = test_path("metadata-blocked-parent");
        fs::write(&blocked_parent, "not a directory").unwrap();
        Arc::get_mut(&mut state)
            .unwrap()
            .session_metadata_store_path = blocked_parent.join("metadata.json");
        state
            .push_message(test_message(
                "retry",
                &session.id,
                MessageRole::System,
                "retry this update",
                Utc::now(),
            ))
            .await;

        assert!(state.write_session_metadata().await.is_err());
        assert!(
            state.metadata_writes.generation.load(Ordering::Acquire)
                > state
                    .metadata_writes
                    .persisted_generation
                    .load(Ordering::Acquire)
        );
        assert_eq!(fs::read(&original).unwrap(), before);
        fs::remove_file(&blocked_parent).unwrap();
        state.flush_pending_session_metadata().await.unwrap();
        let metadata = load_persisted_session_metadata(&state.session_metadata_store_path).await;
        assert_eq!(
            metadata.sessions[&session.id].system_messages[0].content,
            "retry this update"
        );
        assert_eq!(
            state
                .metadata_writes
                .persisted_generation
                .load(Ordering::Acquire),
            state.metadata_writes.generation.load(Ordering::Acquire)
        );
        fs::remove_dir_all(blocked_parent).unwrap();
    }

    #[tokio::test]
    async fn strict_state_load_fails_for_invalid_settings_file() {
        let settings_path = test_path("strict-invalid-settings");
        let runtime_path = test_path("strict-invalid-runtime");
        let metadata_path = test_path("strict-invalid-metadata");

        tokio::fs::write(&settings_path, "{not-json")
            .await
            .expect("invalid settings fixture should be written");

        let error = AppState::new_with_paths_strict(settings_path, runtime_path, metadata_path)
            .await
            .err()
            .expect("strict state load should fail for invalid settings");
        assert!(
            error
                .to_string()
                .contains("failed to parse bridge settings")
        );
    }

    #[tokio::test]
    async fn create_session_is_idempotent_for_client_session_id() {
        let state = test_state("create-session-idempotent").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let input = CreateSessionInput {
            client_session_id: "client-stable-session".to_string(),
            project_id: project.id,
            title: Some("Session".to_string()),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            provider_id: None,
            reasoning_effort: None,
            model: Some("gpt-session-a".to_string()),
        };

        let first = state.create_session(input.clone()).await.unwrap();
        let second = state.create_session(input).await.unwrap();

        assert_eq!(first.id, "client-stable-session");
        assert_eq!(second.id, first.id);
        assert_eq!(first.model.as_deref(), Some("gpt-session-a"));
        assert_eq!(second.model, first.model);
        assert_eq!(state.sessions.read().await.len(), 1);
    }

    #[tokio::test]
    async fn canonical_session_survives_state_reconstruction() {
        let settings_path = test_path("canonical-restart-settings");
        let runtime_path = test_path("canonical-restart-runtime");
        let metadata_path = test_path("canonical-restart-metadata");
        let state = AppState::new_with_paths_and_providers(
            settings_path.clone(),
            runtime_path.clone(),
            metadata_path.clone(),
            ProviderRegistry::from_map(HashMap::new()),
        )
        .await;
        // Leave the JSON checkpoint pending to exercise recovery after an exit
        // immediately following the successful create response.
        state
            .metadata_writes
            .worker_started
            .store(true, Ordering::Release);
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let created = state
            .create_session(CreateSessionInput {
                client_session_id: "client-persisted-session".to_string(),
                project_id: project.id,
                title: Some("Persistent session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        assert!(!metadata_path.exists());
        drop(state);

        let restored = AppState::new_with_paths_and_providers(
            settings_path,
            runtime_path,
            metadata_path,
            ProviderRegistry::from_map(HashMap::new()),
        )
        .await;
        let session = restored.find_session(&created.id).await.unwrap();
        assert_eq!(session.id, "client-persisted-session");
        assert_eq!(session.title, "Persistent session");
        let project_sessions = restored
            .list_project_sessions(&created.project_id)
            .await
            .expect("canonical project should also be restored");
        assert_eq!(project_sessions.len(), 1);
        assert_eq!(project_sessions[0].id, created.id);
    }

    #[tokio::test]
    async fn list_messages_refreshes_provider_messages_even_with_cached_session_messages() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Custom,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("refresh-messages", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Custom,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        provider
            .set_messages(
                session.id.clone(),
                vec![
                    test_message("u1", &session.id, MessageRole::User, "hello", now),
                    test_message(
                        "a1",
                        &session.id,
                        MessageRole::Assistant,
                        "new remote reply",
                        now + chrono::TimeDelta::seconds(1),
                    ),
                ],
            )
            .await;
        state.messages.write().await.insert(
            session.id.clone(),
            Arc::new(vec![test_message(
                "u1",
                &session.id,
                MessageRole::User,
                "hello",
                now,
            )]),
        );

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");

        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1].id, "a1");
        assert_eq!(messages[1].content, "new remote reply");
    }

    #[tokio::test]
    async fn list_messages_returns_empty_page_when_session_has_no_history() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Custom,
            provider as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("empty-message-history", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Custom,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("existing session should return a message page");
        assert!(messages.is_empty());
    }

    #[tokio::test]
    async fn list_messages_uses_provider_session_ref_for_remote_history() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("remote-provider-session-ref", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;

        provider
            .set_messages(
                "codex-thread-1",
                vec![
                    test_message("u1", "codex-thread-1", MessageRole::User, "hello", now),
                    test_message(
                        "a1",
                        "codex-thread-1",
                        MessageRole::Assistant,
                        "latest remote reply",
                        now + chrono::TimeDelta::seconds(1),
                    ),
                ],
            )
            .await;
        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");
        let cached = state
            .messages
            .read()
            .await
            .get(&session.id)
            .cloned()
            .expect("messages should be cached");

        assert_eq!(messages.len(), 2);
        assert!(
            messages
                .iter()
                .all(|message| message.session_id == session.id)
        );
        assert_eq!(messages[1].content, "latest remote reply");
        assert_eq!(cached.len(), messages.len());
        assert!(
            cached
                .iter()
                .all(|message| message.session_id == session.id)
        );
        assert_eq!(cached[1].content, "latest remote reply");
    }

    #[tokio::test]
    async fn list_messages_follows_transitive_provider_session_refs() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("transitive-provider-history", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .set_provider_session_ref(&session.id, Some("old-thread".to_string()))
            .await;
        state
            .set_provider_session_ref("old-thread", Some("goal-thread".to_string()))
            .await;
        provider
            .set_messages(
                "old-thread",
                vec![test_message(
                    "old-user",
                    "old-thread",
                    MessageRole::User,
                    "previous history",
                    now,
                )],
            )
            .await;
        provider
            .set_messages(
                "goal-thread",
                vec![test_message(
                    "goal-user",
                    "goal-thread",
                    MessageRole::User,
                    "/goal finish task",
                    now + chrono::TimeDelta::seconds(1),
                )],
            )
            .await;

        assert_eq!(
            state.provider_session_ref(&session.id).await.as_deref(),
            Some("goal-thread")
        );
        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content, "previous history");
        assert_eq!(messages[1].content, "/goal finish task");
        assert!(
            messages
                .iter()
                .all(|message| message.session_id == session.id)
        );
    }

    #[test]
    fn provider_session_ref_chain_stops_at_cycles() {
        let refs = HashMap::from([
            ("local".to_string(), "old-thread".to_string()),
            ("old-thread".to_string(), "goal-thread".to_string()),
            ("goal-thread".to_string(), "old-thread".to_string()),
        ]);

        assert_eq!(
            provider_session_ref_chain_from_refs(&refs, "local"),
            vec!["old-thread".to_string(), "goal-thread".to_string()]
        );
    }

    #[tokio::test]
    async fn native_poll_imports_a_stable_archive_after_the_active_turn_finishes() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("native-poll-after-turn", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Native poll".into(),
                root_path: std::env::temp_dir().to_string_lossy().into_owned(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: "native-poll-session".into(),
                project_id: project.id,
                title: Some("Native poll".into()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: None,
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        let command = serde_json::from_value(serde_json::json!({
            "command_id": "local-command", "turn_id": "local-turn", "user_message_id": "local-input",
            "content": "Local input", "input_mode": "text",
        })).unwrap();
        state
            .session_domain
            .create_turn(&session.id, &command)
            .unwrap();
        let archived_at = Utc::now() + chrono::TimeDelta::seconds(2);
        provider
            .set_messages(
                &session.id,
                vec![
                    test_message(
                        "archive-input",
                        &session.id,
                        MessageRole::User,
                        "Archived input",
                        archived_at,
                    ),
                    test_message(
                        "archive-reply",
                        &session.id,
                        MessageRole::Assistant,
                        "Archived reply",
                        archived_at + chrono::TimeDelta::seconds(1),
                    ),
                ],
            )
            .await;
        state
            .poll_native_session(&session.id, AgentKind::Codex)
            .await
            .unwrap();
        assert_eq!(
            state
                .session_domain
                .session_state(&session.id)
                .unwrap()
                .unwrap()
                .turns
                .len(),
            1
        );

        state
            .session_domain
            .project_agent_event(
                &session.id,
                "local-turn",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                },
            )
            .unwrap();
        state
            .poll_native_session(&session.id, AgentKind::Codex)
            .await
            .unwrap();
        let snapshot = state
            .session_domain
            .session_state(&session.id)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.turns.len(), 2);
        assert_eq!(snapshot.turns[1].user_message.id, "archive-input");
    }

    #[tokio::test]
    async fn domain_state_imports_provider_only_session_on_demand() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("domain-provider-import", registry).await;
        let provider_session = SessionSummary {
            id: "provider-only-session".to_string(),
            project_id: "provider-project".to_string(),
            title: "Provider history".to_string(),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: SessionStatus::Idle,
            updated_at: Utc::now() - chrono::TimeDelta::days(7),
            unread_count: 0,
            last_message_preview: Some("history".to_string()),
            pending_approval: None,
            runtime_session_ref: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };
        provider.set_session(provider_session.clone()).await;
        let now = Utc::now();
        provider
            .set_messages(
                provider_session.id.clone(),
                vec![
                    test_message(
                        "provider-user",
                        &provider_session.id,
                        MessageRole::User,
                        "old question",
                        now,
                    ),
                    test_message(
                        "provider-assistant",
                        &provider_session.id,
                        MessageRole::Assistant,
                        "old answer",
                        now + chrono::TimeDelta::seconds(1),
                    ),
                ],
            )
            .await;
        state.session_diffs.write().await.insert(
            "provider-only-session".to_string(),
            vec![SessionDiffEvent {
                session_id: "provider-only-session".to_string(),
                conversation_turn_id: Some("provider-user".to_string()),
                files: vec!["src/main.rs".to_string()],
                added: Some(2),
                removed: Some(1),
                patch: Some("@@ -1 +1 @@".to_string()),
                summary: Some("updated main".to_string()),
            }],
        );
        state
            .session_domain
            .ensure_session(&provider_session)
            .expect("simulate an already imported empty domain session");
        assert!(
            state
                .session_domain
                .session_state(&provider_session.id)
                .unwrap()
                .is_some_and(|snapshot| snapshot.turns.is_empty())
        );
        let snapshot = state
            .domain_session_state(&provider_session.id)
            .await
            .unwrap()
            .expect("provider-only session should be imported on demand");

        assert_eq!(snapshot.session.id, provider_session.id);
        assert_eq!(snapshot.session.title, provider_session.title);
        assert_eq!(snapshot.turns.len(), 1);
        assert_eq!(snapshot.turns[0].user_message.content, "old question");
        assert_eq!(
            snapshot.turns[0].segments[0]
                .message
                .as_ref()
                .map(|message| message.content.as_str()),
            Some("old answer")
        );
        assert_eq!(snapshot.turns[0].artifacts.len(), 1);
        assert_eq!(
            snapshot.turns[0].artifacts[0]
                .payload
                .get("conversation_turn_id")
                .and_then(serde_json::Value::as_str),
            Some("provider-user")
        );
        assert_eq!(snapshot.cursor, 3);

        let mut messages = state.list_messages(&provider_session.id).await.unwrap();
        messages.extend([
            test_message(
                "cli-user-2",
                &provider_session.id,
                MessageRole::User,
                "continue in CLI",
                now + chrono::TimeDelta::minutes(1),
            ),
            test_message(
                "cli-assistant-2",
                &provider_session.id,
                MessageRole::Assistant,
                "latest CLI reply",
                now + chrono::TimeDelta::minutes(2),
            ),
        ]);
        provider
            .set_messages(provider_session.id.clone(), messages)
            .await;

        let refreshed = state
            .domain_session_state(&provider_session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refreshed.turns.len(), 2);
        assert_eq!(refreshed.turns[0].id, snapshot.turns[0].id);
        assert_eq!(refreshed.turns[0].artifacts.len(), 1);
        assert_eq!(refreshed.turns[1].user_message.content, "continue in CLI");
        assert_eq!(
            refreshed.turns[1].segments[0]
                .message
                .as_ref()
                .unwrap()
                .content,
            "latest CLI reply"
        );
        assert!(refreshed.cursor > snapshot.cursor);
        assert_eq!(
            state
                .domain_session_state(&provider_session.id)
                .await
                .unwrap()
                .unwrap()
                .cursor,
            refreshed.cursor
        );
    }

    #[tokio::test]
    async fn cancellation_cleanup_does_not_interrupt_a_new_turn() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider as Arc<dyn AgentProvider>,
        )]));
        let state = Arc::new(test_state_with_providers("cancel-next-turn", registry).await);
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Cancel race".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        let mut command = CreateTurnCommand {
            body_parts: None,
            command_id: "old-command".to_string(),
            turn_id: "old-turn".to_string(),
            user_message_id: "old-user".to_string(),
            content: "first".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        state
            .create_domain_turn(&session.id, &command)
            .await
            .unwrap();
        state
            .patch_session(&session.id, SessionStatus::Running, None)
            .await;
        let (cancel_tx, mut cancel_rx) = mpsc::unbounded_channel();
        {
            let mut runtime = state.runtime.lock().await;
            let entry = runtime.entry(session.id.clone()).or_default();
            entry.turn_in_flight = true;
            entry.cancel_tx = Some(cancel_tx);
        }
        let cancelling_state = Arc::clone(&state);
        let session_id = session.id.clone();
        let cancelling =
            tokio::spawn(async move { cancelling_state.cancel_turn(&session_id).await });
        tokio::time::timeout(Duration::from_secs(2), cancel_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .session_domain
                .session_state(&session.id)
                .unwrap()
                .unwrap()
                .turns[0]
                .status,
            TurnStatus::Cancelled
        );

        command.command_id = "new-command".to_string();
        command.turn_id = "new-turn".to_string();
        command.user_message_id = "new-user".to_string();
        state
            .create_domain_turn(&session.id, &command)
            .await
            .unwrap();
        {
            let mut runtime = state.runtime.lock().await;
            let entry = runtime.get_mut(&session.id).unwrap();
            entry.turn_in_flight = true;
            entry.interrupted = false;
        }
        assert!(cancelling.await.unwrap().unwrap());
        let snapshot = state
            .session_domain
            .session_state(&session.id)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.session.active_turn_id.as_deref(), Some("new-turn"));
        assert_eq!(snapshot.turns[0].status, TurnStatus::Cancelled);
        assert!(matches!(
            state.get_session(&session.id).await.unwrap().session.status,
            SessionStatus::Running
        ));
    }

    #[tokio::test]
    async fn domain_session_list_includes_provider_only_sessions() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("domain-provider-list", registry).await;
        let provider_session = SessionSummary {
            id: "provider-only-list-session".to_string(),
            project_id: "provider-project".to_string(),
            title: "Provider history".to_string(),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: SessionStatus::Idle,
            updated_at: Utc::now(),
            unread_count: 0,
            last_message_preview: Some("history".to_string()),
            pending_approval: None,
            runtime_session_ref: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };
        provider.set_session(provider_session.clone()).await;

        let sessions = state
            .list_domain_session_summaries(Some("provider-project"))
            .await
            .expect("domain session list should load");

        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, provider_session.id);
        assert_eq!(sessions[0].title, provider_session.title);
        assert_eq!(sessions[0].updated_at, provider_session.updated_at);

        let mut added = provider_session.clone();
        added.id = "new-provider-session-after-cached-list".to_string();
        provider.set_session(added.clone()).await;
        let refreshed = state
            .list_domain_session_summaries(Some("provider-project"))
            .await
            .unwrap();
        assert_eq!(refreshed.len(), 2);
        assert!(refreshed.iter().any(|session| session.id == added.id));
    }

    #[tokio::test]
    async fn list_sessions_collapses_transitive_provider_threads_into_local_session() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("transitive-session-list", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let local = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Original conversation".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        let mut old_thread = local.clone();
        old_thread.id = "old-thread".to_string();
        old_thread.title = "Old imported thread".to_string();
        let mut goal_thread = local.clone();
        goal_thread.id = "goal-thread".to_string();
        goal_thread.title = "/goal finish task".to_string();
        goal_thread.last_message_preview = Some("/goal finish task".to_string());
        goal_thread.updated_at += chrono::TimeDelta::seconds(2);
        provider.set_session(old_thread).await;
        provider.set_session(goal_thread).await;

        // Prime the aggregated list before the runtime fork links are known.
        // Updating those links must invalidate this cached three-session view.
        assert_eq!(state.list_sessions().await.len(), 3);
        state
            .set_provider_session_ref(&local.id, Some("old-thread".to_string()))
            .await;
        state
            .set_provider_session_ref("old-thread", Some("goal-thread".to_string()))
            .await;

        let sessions = state.list_sessions().await;
        assert_eq!(sessions.len(), 1);
        assert!(sessions.iter().any(|session| session.id == local.id));
        assert!(!sessions.iter().any(|session| session.id == "old-thread"));
        assert!(!sessions.iter().any(|session| session.id == "goal-thread"));
        assert_eq!(
            sessions[0].last_message_preview.as_deref(),
            Some("/goal finish task")
        );
    }

    #[tokio::test]
    async fn list_sessions_collapses_provider_threads_after_local_session_is_gone() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("archived-transitive-session-list", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let template = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Original conversation".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        let mut old_thread = template.clone();
        old_thread.id = "old-thread".to_string();
        old_thread.title = "Previous conversation".to_string();
        let mut goal_thread = template.clone();
        goal_thread.id = "goal-thread".to_string();
        goal_thread.title = "/goal finish task".to_string();
        goal_thread.last_message_preview = Some("/goal finish task".to_string());
        goal_thread.updated_at += chrono::TimeDelta::seconds(2);
        provider.set_session(old_thread).await;
        provider.set_session(goal_thread).await;
        state.sessions.write().await.remove(&template.id);
        state
            .set_provider_session_ref(&template.id, Some("old-thread".to_string()))
            .await;
        state
            .set_provider_session_ref("old-thread", Some("goal-thread".to_string()))
            .await;

        let sessions = state.list_sessions().await;
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, "old-thread");
        assert_eq!(
            sessions[0].last_message_preview.as_deref(),
            Some("/goal finish task")
        );
    }

    #[tokio::test]
    async fn startup_interrupts_only_running_sessions_older_than_seven_days() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("stale-running-startup", registry).await;
        let now = Utc::now();
        let session = |id: &str, status: SessionStatus, updated_at| SessionSummary {
            id: id.to_string(),
            project_id: "project".to_string(),
            title: id.to_string(),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status,
            updated_at,
            unread_count: 0,
            last_message_preview: None,
            pending_approval: None,
            runtime_session_ref: Some(id.to_string()),
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };
        provider
            .set_session(session(
                "stale-running",
                SessionStatus::Running,
                now - chrono::TimeDelta::days(8),
            ))
            .await;
        provider
            .set_session(session(
                "recent-running",
                SessionStatus::Running,
                now - chrono::TimeDelta::days(6),
            ))
            .await;
        provider
            .set_session(session(
                "stale-approval",
                SessionStatus::AwaitingApproval,
                now - chrono::TimeDelta::days(8),
            ))
            .await;
        state.invalidate_list_cache().await;

        assert_eq!(state.interrupt_stale_running_sessions(now).await, 1);
        let sessions = state
            .list_sessions()
            .await
            .into_iter()
            .map(|session| (session.id, session.status))
            .collect::<HashMap<_, _>>();
        assert!(matches!(
            sessions.get("stale-running"),
            Some(SessionStatus::Interrupted)
        ));
        assert!(matches!(
            sessions.get("recent-running"),
            Some(SessionStatus::Running)
        ));
        assert!(matches!(
            sessions.get("stale-approval"),
            Some(SessionStatus::AwaitingApproval)
        ));
        let persisted = load_persisted_runtime(&state.runtime_store_path).await;
        assert!(
            persisted
                .get("stale-running")
                .is_some_and(|entry| entry.interrupted)
        );
    }

    #[tokio::test]
    async fn list_messages_deduplicates_equivalent_remote_and_local_messages() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("merge-equivalent-messages", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;

        provider
            .set_messages(
                "codex-thread-1",
                vec![
                    test_message(
                        "remote-user",
                        "codex-thread-1",
                        MessageRole::User,
                        "Repeat me once",
                        now,
                    ),
                    test_message(
                        "remote-assistant",
                        "codex-thread-1",
                        MessageRole::Assistant,
                        "Only one assistant bubble",
                        now + chrono::TimeDelta::seconds(1),
                    ),
                ],
            )
            .await;

        state.messages.write().await.insert(
            session.id.clone(),
            Arc::new(vec![
                test_message(
                    "local-user",
                    &session.id,
                    MessageRole::User,
                    "Repeat me once",
                    now + chrono::TimeDelta::seconds(2),
                ),
                test_message(
                    "local-assistant",
                    &session.id,
                    MessageRole::Assistant,
                    "Only one assistant bubble",
                    now + chrono::TimeDelta::seconds(3),
                ),
            ]),
        );

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");

        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].id, "local-user");
        assert_eq!(messages[1].id, "local-assistant");
        assert!(
            messages
                .iter()
                .all(|message| message.session_id == session.id)
        );
    }

    #[tokio::test]
    async fn list_messages_keeps_repeated_content_when_messages_are_not_close_in_time() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("merge-repeated-content", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;

        provider
            .set_messages(
                "codex-thread-1",
                vec![test_message(
                    "remote-user",
                    "codex-thread-1",
                    MessageRole::User,
                    "continue",
                    now,
                )],
            )
            .await;

        state.messages.write().await.insert(
            session.id.clone(),
            Arc::new(vec![test_message(
                "local-user",
                &session.id,
                MessageRole::User,
                "continue",
                now + chrono::TimeDelta::minutes(30),
            )]),
        );

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");

        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].id, "remote-user");
        assert_eq!(messages[1].id, "local-user");
    }

    #[tokio::test]
    async fn list_messages_preserves_in_flight_assistant_id_for_finish() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("preserve-in-flight-assistant", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;
        let local_assistant = test_message(
            "local-assistant",
            &session.id,
            MessageRole::Assistant,
            "I will inspect the workspace and then commit.",
            now,
        );
        state.messages.write().await.insert(
            session.id.clone(),
            Arc::new(vec![
                test_message("local-user", &session.id, MessageRole::User, "commit", now),
                local_assistant.clone(),
            ]),
        );
        provider
            .set_messages(
                "codex-thread-1",
                vec![
                    test_message("remote-user", "codex-thread-1", MessageRole::User, "commit", now),
                    ChatMessage {
                        assistant_phase: Some(crate::models::AssistantPhase::FinalAnswer),
                        ..test_message(
                            "remote-assistant",
                            "codex-thread-1",
                            MessageRole::Assistant,
                            "I will inspect the workspace and then commit. Current branch is feat/desktop.",
                            now + chrono::TimeDelta::seconds(3),
                        )
                    },
                ],
            )
            .await;

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");
        let assistant = messages
            .iter()
            .find(|message| message.role == MessageRole::Assistant)
            .expect("assistant should exist");
        assert_eq!(assistant.id, local_assistant.id);
        assert_eq!(
            assistant.content,
            "I will inspect the workspace and then commit. Current branch is feat/desktop."
        );

        state
            .finish_assistant_message(&session.id, &local_assistant.id)
            .await
            .expect("original in-flight assistant id should still finish");
    }

    #[tokio::test]
    async fn send_message_deduplicates_retries_by_client_message_id() {
        let state = Arc::new(test_state("client-message-id").await);
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Custom,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        let input = SendMessageInput {
            content: "hello".to_string(),
            input_mode: InputMode::Text,
            system_prompt: None,
            client_message_id: Some("local-user-123".to_string()),
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        let (user_message, echoed_reply) = state
            .send_message(&session.id, input.clone())
            .await
            .expect("message should send");

        let (retried_user_message, retried_reply) = state
            .send_message(&session.id, input)
            .await
            .expect("retry should reuse result");

        assert_ne!(user_message.id, "local-user-123");
        assert_eq!(echoed_reply.id, user_message.id);
        assert_eq!(retried_user_message.id, user_message.id);
        assert_eq!(retried_reply.id, echoed_reply.id);
        assert_eq!(
            state
                .list_messages(&session.id)
                .await
                .expect("messages should exist")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn event_replay_returns_only_events_after_cursor() {
        let state = test_state("event-replay").await;
        state.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: "session-1".to_string(),
            status: SessionStatus::Running,
            error_message: None,
        }));
        state.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: "session-1".to_string(),
            status: SessionStatus::Idle,
            error_message: None,
        }));

        let EventReplay::Events(events) = state.replay_events_after(1) else {
            panic!("recent event cursor should replay events");
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, 2);
    }

    #[tokio::test]
    async fn event_replay_requires_sync_for_future_cursor() {
        let state = test_state("event-replay-future").await;
        state.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: "session-1".to_string(),
            status: SessionStatus::Running,
            error_message: None,
        }));

        assert!(matches!(
            state.replay_events_after(10),
            EventReplay::SyncRequired
        ));
    }

    #[tokio::test]
    async fn subscription_replay_high_watermark_prevents_duplicate_delivery() {
        let state = test_state("event-subscription-watermark").await;
        state.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: "session-1".to_string(),
            status: SessionStatus::Running,
            error_message: None,
        }));

        let mut subscription = state.subscribe_with_replay(Some(0));
        let EventReplay::Events(replayed) = subscription.replay else {
            panic!("cursor should be replayable");
        };
        assert_eq!(subscription.high_watermark, 1);
        assert_eq!(
            replayed.iter().map(|event| event.id).collect::<Vec<_>>(),
            vec![1]
        );

        state.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
            session_id: "session-1".to_string(),
            status: SessionStatus::Idle,
            error_message: None,
        }));

        let live = subscription
            .receiver
            .recv()
            .await
            .expect("new event should be broadcast");
        assert_eq!(live.id, 2);
        assert!(live.id > subscription.high_watermark);
    }

    #[tokio::test]
    async fn concurrent_event_publication_preserves_event_id_delivery_order() {
        use std::sync::{Arc as StdArc, Barrier};

        let state = Arc::new(test_state("event-order").await);
        let mut events = state.subscribe();
        let worker_count = 16;
        let barrier = StdArc::new(Barrier::new(worker_count));
        let mut workers = Vec::with_capacity(worker_count);

        for index in 0..worker_count {
            let state = Arc::clone(&state);
            let barrier = StdArc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                state.publish_event(SessionEvent::SessionStatus(SessionStatusEvent {
                    session_id: format!("session-{index}"),
                    status: SessionStatus::Running,
                    error_message: None,
                }));
            }));
        }
        for worker in workers {
            worker.join().expect("publisher thread should finish");
        }

        let mut received_ids = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            received_ids.push(events.recv().await.expect("event should be broadcast").id);
        }

        assert_eq!(received_ids, (1..=worker_count as u64).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn ensure_inbox_seeded_uses_provider_session_ref_and_normalizes_messages() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("seed-provider-session-ref", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;

        provider
            .set_messages(
                "codex-thread-1",
                vec![test_message(
                    "u1",
                    "codex-thread-1",
                    MessageRole::User,
                    "hello",
                    now,
                )],
            )
            .await;

        state
            .ensure_inbox_seeded(&session.id, AgentKind::Codex)
            .await;

        let cached = state
            .messages
            .read()
            .await
            .get(&session.id)
            .cloned()
            .expect("messages should be seeded");
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].session_id, session.id);
    }

    #[test]
    fn git_project_state_tracks_branch_changes() {
        let root =
            std::env::temp_dir().join(format!("omni-code-bridge-git-state-{}", std::process::id()));
        let git_dir = root.join(".git");
        std::fs::create_dir_all(git_dir.join("refs/heads")).expect("create git refs");
        std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/main\n").expect("write head");
        std::fs::write(git_dir.join("refs/heads/main"), "main-sha\n").expect("write main");

        let main = git_project_state(root.to_str().expect("utf8 temp path"));
        std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/feature\n").expect("switch head");
        std::fs::write(git_dir.join("refs/heads/feature"), "feature-sha\n").expect("write feature");
        let feature = git_project_state(root.to_str().expect("utf8 temp path"));

        assert_eq!(main.branch.as_deref(), Some("main"));
        assert_eq!(feature.branch.as_deref(), Some("feature"));
        assert_ne!(main.fingerprint, feature.fingerprint);
    }

    #[test]
    fn parse_git_status_output_detects_dirty_detail() {
        let status = parse_git_status_output(
            "## feature...origin/feature [ahead 2, behind 1]\nM  staged.txt\n M unstaged.txt\n?? new.txt\n",
        )
        .expect("git status should parse");

        assert_eq!(status.branch.as_deref(), Some("feature"));
        assert_eq!(status.project_status, ProjectGitStatus::Dirty);
        assert_eq!(status.detail.branch.as_deref(), Some("feature"));
        assert!(status.detail.dirty);
        assert!(status.detail.staged);
        assert!(status.detail.unstaged);
        assert!(status.detail.untracked);
        assert_eq!(status.detail.changed_count, 3);
        assert_eq!(status.detail.staged_count, 1);
        assert_eq!(status.detail.unstaged_count, 1);
        assert_eq!(status.detail.untracked_count, 1);
        assert_eq!(status.detail.ahead, Some(2));
        assert_eq!(status.detail.behind, Some(1));
    }

    #[test]
    fn parse_git_status_output_detects_clean_project() {
        let status =
            parse_git_status_output("## main...origin/main\n").expect("git status should parse");

        assert_eq!(status.branch.as_deref(), Some("main"));
        assert_eq!(status.project_status, ProjectGitStatus::Clean);
        assert_eq!(status.detail.branch.as_deref(), Some("main"));
        assert!(!status.detail.dirty);
        assert!(!status.detail.staged);
        assert!(!status.detail.unstaged);
        assert!(!status.detail.untracked);
        assert_eq!(status.detail.changed_count, 0);
        assert_eq!(status.detail.staged_count, 0);
        assert_eq!(status.detail.unstaged_count, 0);
        assert_eq!(status.detail.untracked_count, 0);
        assert_eq!(status.detail.ahead, None);
        assert_eq!(status.detail.behind, None);
    }

    #[test]
    fn linked_session_merge_requires_live_local_session() {
        let live_session_id = "live-local".to_string();
        let archived_session_id = "archived-local".to_string();
        let provider_session_id = "provider-session".to_string();
        let now = Utc::now();

        let local_session_ids = std::collections::HashSet::from([live_session_id.clone()]);
        let runtime_refs = std::collections::HashMap::from([
            (live_session_id.clone(), provider_session_id.clone()),
            (archived_session_id.clone(), provider_session_id.clone()),
        ]);
        let mut merged_sessions = std::collections::HashMap::from([
            (
                live_session_id.clone(),
                SessionSummary {
                    id: live_session_id.clone(),
                    project_id: "project".to_string(),
                    title: "local".to_string(),
                    agent: AgentKind::Codex,
                    brief_reply_mode: false,
                    approval_mode: Default::default(),
                    status: SessionStatus::Idle,
                    updated_at: now,
                    unread_count: 0,
                    last_message_preview: Some("local".to_string()),
                    pending_approval: None,
                    runtime_session_ref: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                    profile_id: None,
                    profile_name: None,
                },
            ),
            (
                archived_session_id.clone(),
                SessionSummary {
                    id: archived_session_id.clone(),
                    project_id: "project".to_string(),
                    title: "archived".to_string(),
                    agent: AgentKind::Codex,
                    brief_reply_mode: false,
                    approval_mode: Default::default(),
                    status: SessionStatus::Idle,
                    updated_at: now,
                    unread_count: 0,
                    last_message_preview: Some("archived".to_string()),
                    pending_approval: None,
                    runtime_session_ref: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                    profile_id: None,
                    profile_name: None,
                },
            ),
            (
                provider_session_id.clone(),
                SessionSummary {
                    id: provider_session_id.clone(),
                    project_id: "project".to_string(),
                    title: "provider".to_string(),
                    agent: AgentKind::Codex,
                    brief_reply_mode: false,
                    approval_mode: Default::default(),
                    status: SessionStatus::Running,
                    updated_at: now,
                    unread_count: 1,
                    last_message_preview: Some("provider".to_string()),
                    pending_approval: None,
                    runtime_session_ref: Some(provider_session_id.clone()),
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                    profile_id: None,
                    profile_name: None,
                },
            ),
        ]);

        for (session_id, session_ref) in runtime_refs {
            if session_id == session_ref {
                continue;
            }
            if !local_session_ids.contains(&session_id) {
                continue;
            }
            let Some(local_session) = merged_sessions.get(&session_id).cloned() else {
                continue;
            };
            let Some(provider_session) = merged_sessions.remove(&session_ref) else {
                continue;
            };
            merged_sessions.insert(
                session_id,
                AppState::merge_linked_sessions(local_session, provider_session),
            );
        }

        assert!(merged_sessions.contains_key(&live_session_id));
        assert!(merged_sessions.contains_key(&archived_session_id));
        assert!(!merged_sessions.contains_key(&provider_session_id));
    }

    #[tokio::test]
    async fn resolve_provider_config_skips_when_provider_id_missing() {
        let state = test_state("provider-config-missing").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: Some(vec![ModelProviderConfig {
                    id: "codex-primary".to_string(),
                    name: "Codex Primary".to_string(),
                    base_url: "https://example.test/v1".to_string(),
                    api_key: "key".to_string(),
                    model: Some("gpt-4.1".to_string()),
                    format: ApiFormat::Codex,
                    enabled: true,
                    priority: 0,
                }]),
                acp_servers: None,
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let session = SessionSummary {
            id: "session-1".to_string(),
            project_id: "project-1".to_string(),
            title: "Session".to_string(),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: SessionStatus::Idle,
            updated_at: Utc::now(),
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

        let resolved = state.resolve_provider_config(&session, &None).await;
        assert!(resolved.is_none());
    }

    #[tokio::test]
    async fn get_session_applies_detached_running_overlay() {
        let state = test_state("detached-running-detail").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .patch_session(
                &session.id,
                SessionStatus::Running,
                Some("running".to_string()),
            )
            .await;
        state
            .set_provider_session_ref(&session.id, Some("codex-thread".to_string()))
            .await;

        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");

        assert!(matches!(detail.session.status, SessionStatus::Interrupted));
        assert_eq!(
            detail.session.runtime_session_ref.as_deref(),
            Some("codex-thread")
        );
    }

    #[tokio::test]
    async fn finish_assistant_message_broadcasts_complete_message_snapshot() {
        let state = test_state("finish-assistant-snapshot").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        let assistant_message = ChatMessage {
            assistant_phase: None,
            id: "assistant-message".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: String::new(),
            created_at: Utc::now(),
        };
        state.push_message(assistant_message.clone()).await;
        let mut events = state.subscribe();

        state
            .emit_assistant_message_snapshot(&session.id, &assistant_message.id, "hello ")
            .await;
        state
            .emit_assistant_message_snapshot(&session.id, &assistant_message.id, "hello world")
            .await;
        state
            .finish_assistant_message(&session.id, &assistant_message.id)
            .await
            .expect("assistant message should finish");

        let mut saw_complete_message = false;
        let mut saw_idle_status_after_complete_message = false;
        for _ in 0..16 {
            match events
                .recv()
                .await
                .expect("event should be broadcast")
                .event
            {
                SessionEvent::MessageCreated(message) if message.id == assistant_message.id => {
                    assert_eq!(message.content, "hello world");
                    saw_complete_message = true;
                }
                SessionEvent::SessionStatus(event)
                    if event.session_id == session.id
                        && matches!(event.status, SessionStatus::Idle)
                        && saw_complete_message =>
                {
                    saw_idle_status_after_complete_message = true;
                    break;
                }
                _ => {}
            }
        }

        assert!(saw_complete_message);
        assert!(saw_idle_status_after_complete_message);
    }

    fn drain_stream_snapshots(
        events: &mut broadcast::Receiver<SequencedSessionEvent>,
        session_id: &str,
        message_id: &str,
    ) -> Vec<String> {
        let mut contents = Vec::new();
        while let Ok(event) = events.try_recv() {
            if let SessionEvent::MessageSnapshot(snapshot) = event.event
                && snapshot.session_id == session_id
                && snapshot.message_id == message_id
            {
                contents.push(snapshot.content);
            }
        }
        contents
    }

    async fn seed_stream_session(state: &AppState, prefix: &str) -> (SessionSummary, ChatMessage) {
        let project = state
            .create_project(CreateProjectInput {
                name: format!("Streaming {prefix}"),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Streaming".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        let assistant = ChatMessage {
            assistant_phase: None,
            id: format!("{prefix}-assistant"),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: String::new(),
            created_at: Utc::now(),
        };
        state.push_message(assistant.clone()).await;
        (session, assistant)
    }

    #[tokio::test]
    async fn streamed_assistant_snapshots_coalesce_and_keep_final_text() {
        let state = test_state("stream-coalesce").await;
        let (session, assistant) = seed_stream_session(&state, "coalesce").await;
        let mut events = state.subscribe();

        state
            .emit_assistant_message_snapshot(&session.id, &assistant.id, "first")
            .await;
        for chunk in [
            "first second",
            "first second third",
            "first second third fourth",
        ] {
            state
                .emit_assistant_message_snapshot(&session.id, &assistant.id, chunk)
                .await;
        }

        assert_eq!(
            drain_stream_snapshots(&mut events, &session.id, &assistant.id),
            vec!["first".to_string()],
            "the leading chunk stays immediate and the burst coalesces behind it"
        );

        state.flush_stream_snapshot(&session.id);
        assert_eq!(
            drain_stream_snapshots(&mut events, &session.id, &assistant.id),
            vec!["first second third fourth".to_string()],
            "one flush carries the newest text exactly"
        );

        let message = state
            .list_messages(&session.id)
            .await
            .expect("messages load")
            .into_iter()
            .find(|message| message.id == assistant.id)
            .expect("assistant message exists");
        assert_eq!(message.content, "first second third fourth");
    }

    #[tokio::test]
    async fn repeated_identical_snapshots_are_not_reemitted() {
        let state = test_state("stream-dedupe").await;
        let (session, assistant) = seed_stream_session(&state, "dedupe").await;
        let mut events = state.subscribe();

        state
            .emit_assistant_message_snapshot(&session.id, &assistant.id, "stable text")
            .await;
        state
            .emit_assistant_message_snapshot(&session.id, &assistant.id, "stable text")
            .await;
        state.flush_stream_snapshot(&session.id);

        assert_eq!(
            drain_stream_snapshots(&mut events, &session.id, &assistant.id),
            vec!["stable text".to_string()]
        );
    }

    #[tokio::test]
    async fn structural_events_flush_pending_streamed_text_first() {
        let state = test_state("stream-ordering").await;
        let (session, assistant) = seed_stream_session(&state, "ordering").await;
        let mut events = state.subscribe();

        state
            .emit_assistant_message_snapshot(&session.id, &assistant.id, "partial")
            .await;
        state
            .emit_assistant_message_snapshot(&session.id, &assistant.id, "partial answer")
            .await;
        state.emit_system_message(&session.id, "tool started").await;

        let mut snapshots = Vec::new();
        let mut created_at = None;
        let mut index = 0;
        while let Ok(event) = events.try_recv() {
            match event.event {
                SessionEvent::MessageSnapshot(snapshot)
                    if snapshot.session_id == session.id && snapshot.message_id == assistant.id =>
                {
                    snapshots.push((index, snapshot.content));
                }
                SessionEvent::MessageCreated(message) if message.session_id == session.id => {
                    created_at.get_or_insert(index);
                }
                _ => {}
            }
            index += 1;
        }
        assert_eq!(
            snapshots
                .iter()
                .map(|(_, content)| content.as_str())
                .collect::<Vec<_>>(),
            vec!["partial", "partial answer"],
            "the structural boundary flushes exactly the newest pending text"
        );
        let (snapshot_index, content) = snapshots.last().expect("streamed snapshots are emitted");
        assert_eq!(content, "partial answer");
        assert!(
            *snapshot_index < created_at.expect("activity message is published"),
            "streamed text must stay ahead of structural messages"
        );
    }

    #[tokio::test]
    async fn turn_completion_flushes_pending_text_into_domain_turn() {
        let state = test_state("stream-domain").await;
        let (session, assistant) = seed_stream_session(&state, "domain").await;
        let turn_id = Uuid::new_v4().to_string();
        state
            .create_domain_turn(
                &session.id,
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: Uuid::new_v4().to_string(),
                    turn_id: turn_id.clone(),
                    user_message_id: Uuid::new_v4().to_string(),
                    content: "question".to_string(),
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
            .expect("turn should be created");

        DOMAIN_TURN_ID
            .scope(turn_id, async {
                state
                    .emit_assistant_message_snapshot(&session.id, &assistant.id, "draft")
                    .await;
                state
                    .emit_assistant_message_snapshot(&session.id, &assistant.id, "draft answer")
                    .await;
                state
                    .finish_assistant_message(&session.id, &assistant.id)
                    .await
                    .expect("assistant message should finish");
            })
            .await;

        let snapshot = state
            .domain_session_state(&session.id)
            .await
            .expect("domain state loads")
            .expect("session exists");
        let message = snapshot.turns[0]
            .segments
            .iter()
            .filter_map(|segment| segment.message.as_ref())
            .find(|message| message.id == assistant.id)
            .expect("streamed message is projected");
        assert_eq!(message.content, "draft answer");
        assert_eq!(message.state, EntityState::Completed);
        assert_eq!(snapshot.turns[0].status, TurnStatus::Completed);
    }

    #[tokio::test]
    async fn background_flusher_emits_coalesced_text_after_interval() {
        let state = Arc::new(test_state("stream-flusher").await);
        state.start_stream_snapshot_flusher();
        let (session, assistant) = seed_stream_session(&state, "flusher").await;
        let mut events = state.subscribe();

        state
            .emit_assistant_message_snapshot(&session.id, &assistant.id, "alpha")
            .await;
        state
            .emit_assistant_message_snapshot(&session.id, &assistant.id, "alpha beta")
            .await;
        assert_eq!(
            drain_stream_snapshots(&mut events, &session.id, &assistant.id),
            vec!["alpha".to_string()]
        );

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            drain_stream_snapshots(&mut events, &session.id, &assistant.id),
            vec!["alpha beta".to_string()],
            "the timed flusher drains text even when no provider event follows"
        );
    }

    #[tokio::test]
    async fn completed_assistant_unread_state_stays_in_sync_with_domain_read_state() {
        let state = test_state("unread-domain-sync").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        let assistant = ChatMessage {
            assistant_phase: None,
            id: "assistant-unread".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: "completed reply".to_string(),
            created_at: Utc::now(),
        };
        let turn_id = Uuid::new_v4().to_string();
        state
            .create_domain_turn(
                &session.id,
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: Uuid::new_v4().to_string(),
                    turn_id: turn_id.clone(),
                    user_message_id: Uuid::new_v4().to_string(),
                    content: "question".to_string(),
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
            .unwrap();
        state.push_message(assistant.clone()).await;
        DOMAIN_TURN_ID
            .scope(
                turn_id,
                state.finish_assistant_message(&session.id, &assistant.id),
            )
            .await
            .unwrap();

        let legacy = state.get_session(&session.id).await.unwrap();
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(legacy.session.unread_count, 1);
        assert_eq!(domain.session.unread_count, 1);

        state
            .mark_session_read(&session.id, &assistant.id)
            .await
            .unwrap();
        let legacy = state.get_session(&session.id).await.unwrap();
        let domain = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(legacy.session.unread_count, 0);
        assert_eq!(domain.session.unread_count, 0);
    }

    #[tokio::test]
    async fn push_registration_deduplicates_tokens_across_client_ids() {
        let state = test_state("push-device-dedup").await;
        let registration = |token: Option<&str>| RegisterPushDeviceInput {
            platform: "android".to_string(),
            manufacturer: None,
            model: None,
            app_version: None,
            fcm_token: token.map(str::to_string),
            mi_push_reg_id: None,
            disabled_notifications: Vec::new(),
            notification_sound_mode: None,
            bridge_target: None,
        };
        state
            .register_push_device("old-client", registration(Some("token-a")))
            .await;
        state
            .register_push_device("other-device", registration(Some("token-b")))
            .await;
        let mut updated = registration(Some("token-a"));
        updated.disabled_notifications = vec!["approval".to_string(), "unknown".to_string()];
        updated.notification_sound_mode = Some("muted".to_string());
        let bridge_target = "ab".repeat(32);
        updated.bridge_target = Some(bridge_target.clone());
        state.register_push_device("new-client", updated).await;
        let devices = state.devices.read().await;
        assert!(!devices.contains_key("old-client"));
        assert_eq!(devices["new-client"].disabled_notifications, ["approval"]);
        assert_eq!(
            devices["new-client"].notification_sound_mode.as_deref(),
            Some("muted")
        );
        assert_eq!(devices["new-client"].bridge_target, Some(bridge_target));
        assert!(devices["other-device"].bridge_target.is_none());
        assert!(devices["other-device"].disabled_notifications.is_empty());
    }

    #[tokio::test]
    async fn approval_submission_rejects_wrong_or_unresolvable_request_without_forwarding() {
        let state = test_state("approval-validation").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
        state.set_approval_sender(&session.id, approval_tx).await;
        let mut request = ApprovalRequest {
            request_id: "approval-1".to_string(),
            cwd: None,
            kind: crate::models::ApprovalKind::CommandExecution,
            command: Some("cargo test".to_string()),
            reason: None,
            auto_approval_reason: None,
            auto_approval_reason_kind: None,
            allow_accept_for_session: false,
            allow_cancel: true,
            resolvable: false,
        };
        state.raise_approval(&session.id, request.clone()).await;

        let wrong = state
            .submit_approval(&session.id, "approval-other", ApprovalChoice::Accept)
            .await
            .unwrap_err();
        assert!(wrong.contains("unknown approval request"));
        assert!(approval_rx.try_recv().is_err());

        let unresolvable = state
            .submit_approval(&session.id, &request.request_id, ApprovalChoice::Accept)
            .await
            .unwrap_err();
        assert!(unresolvable.contains("cannot be resolved"));
        assert!(approval_rx.try_recv().is_err());

        request.resolvable = true;
        state.raise_approval(&session.id, request.clone()).await;
        let (accepted, declined) = tokio::join!(
            state.submit_approval(&session.id, &request.request_id, ApprovalChoice::Accept),
            state.submit_approval(&session.id, &request.request_id, ApprovalChoice::Decline),
        );
        assert_ne!(accepted.is_ok(), declined.is_ok());
        let applied = approval_rx.try_recv().unwrap();
        assert_eq!(
            applied,
            if accepted.is_ok() {
                ApprovalChoice::Accept
            } else {
                ApprovalChoice::Decline
            }
        );
        state
            .submit_approval(&session.id, &request.request_id, applied)
            .await
            .unwrap();
        assert!(approval_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn stale_read_acknowledgement_does_not_clear_newer_unread_message() {
        let state = test_state("stale-read-ack").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        let now = Utc::now();
        let first = test_message(
            "assistant-first",
            &session.id,
            MessageRole::Assistant,
            "first reply",
            now,
        );
        let second = test_message(
            "assistant-second",
            &session.id,
            MessageRole::Assistant,
            "second reply",
            now + chrono::TimeDelta::seconds(1),
        );
        state.push_message(first.clone()).await;
        state.push_message(second.clone()).await;
        state
            .mark_session_unread(&session.id, &first.id)
            .await
            .unwrap();
        state
            .mark_session_unread(&session.id, &second.id)
            .await
            .unwrap();

        let stale = state
            .mark_session_read(&session.id, &first.id)
            .await
            .unwrap();
        assert_eq!(stale.unread_count, 1);
        assert_eq!(
            state
                .unread_message_ids
                .read()
                .await
                .get(&session.id)
                .map(String::as_str),
            Some(second.id.as_str())
        );

        let current = state
            .mark_session_read(&session.id, &second.id)
            .await
            .unwrap();
        assert_eq!(current.unread_count, 0);
        assert!(
            !state
                .unread_message_ids
                .read()
                .await
                .contains_key(&session.id)
        );
    }

    #[tokio::test]
    async fn finish_assistant_message_refreshes_provider_final_snapshot() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("finish-provider-final-snapshot", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;
        let assistant_message = ChatMessage {
            assistant_phase: None,
            id: "local-assistant".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: "partial answer".to_string(),
            created_at: now,
        };
        state.push_message(assistant_message.clone()).await;
        provider
            .set_messages(
                "codex-thread-1",
                vec![test_message(
                    "provider-assistant",
                    "codex-thread-1",
                    MessageRole::Assistant,
                    "partial answer with final tail",
                    now + chrono::TimeDelta::seconds(2),
                )],
            )
            .await;
        let mut events = state.subscribe();

        state
            .finish_assistant_message(&session.id, &assistant_message.id)
            .await
            .expect("assistant message should finish");

        let mut saw_final_message = false;
        for _ in 0..3 {
            if let SessionEvent::MessageCreated(message) = events
                .recv()
                .await
                .expect("event should be broadcast")
                .event
            {
                if message.role == MessageRole::Assistant {
                    assert_eq!(message.content, "partial answer with final tail");
                    assert_eq!(message.created_at, now + chrono::TimeDelta::seconds(2));
                    saw_final_message = true;
                    break;
                }
            }
        }

        assert!(saw_final_message);
        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].content, "partial answer with final tail");
        assert_eq!(messages[0].created_at, now + chrono::TimeDelta::seconds(2));
    }

    #[tokio::test]
    async fn finish_assistant_message_discards_aggregate_when_provider_has_individual_messages() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("finish-provider-message-aggregate", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;
        let assistant_message = ChatMessage {
            assistant_phase: None,
            id: "local-assistant".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: "first update\n\n---\n\nfinal answer".to_string(),
            created_at: now,
        };
        state.push_message(assistant_message.clone()).await;
        provider
            .set_messages(
                "codex-thread-1",
                vec![
                    test_message(
                        "provider-assistant-1",
                        "codex-thread-1",
                        MessageRole::Assistant,
                        "first update",
                        now + chrono::TimeDelta::seconds(1),
                    ),
                    test_message(
                        "provider-assistant-2",
                        "codex-thread-1",
                        MessageRole::Assistant,
                        "final answer",
                        now + chrono::TimeDelta::seconds(2),
                    ),
                ],
            )
            .await;
        let mut events = state.subscribe();

        state
            .finish_assistant_message(&session.id, &assistant_message.id)
            .await
            .expect("assistant message should finish");

        let final_message = loop {
            if let SessionEvent::MessageCreated(message) = events
                .recv()
                .await
                .expect("event should be broadcast")
                .event
            {
                if message.role == MessageRole::Assistant {
                    break message;
                }
            }
        };
        assert_eq!(final_message.content, "final answer");

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("messages should exist");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content, "first update");
        assert_eq!(messages[1].content, "final answer");
    }

    #[test]
    fn assistant_aggregate_only_accepts_its_final_block() {
        let now = Utc::now();
        let message = |id: &str, content: &str| ChatMessage {
            assistant_phase: None,
            id: id.to_string(),
            session_id: "session-1".to_string(),
            role: MessageRole::Assistant,
            content: content.to_string(),
            created_at: now,
        };
        let aggregate = message("local", "progress update\n\n---\n\nfinal answer");
        let progress = message("progress", "progress update");
        let final_block = message("final", "final answer");
        assert!(!AppState::is_final_assistant_candidate(
            &aggregate, &progress
        ));
        assert!(AppState::is_final_assistant_candidate(
            &aggregate,
            &final_block
        ));
        assert!(!AppState::is_assistant_message_final_block(
            &aggregate, &progress
        ));
        assert!(AppState::is_assistant_message_final_block(
            &aggregate,
            &final_block
        ));
    }

    #[tokio::test]
    async fn finish_assistant_message_keeps_aggregate_when_provider_snapshot_ends_mid_progress() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("finish-provider-stale-snapshot", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        state
            .set_provider_session_ref(&session.id, Some("codex-thread-1".to_string()))
            .await;
        let aggregate = "first update\n\n---\n\nsecond update\n\n---\n\nfinal answer";
        let assistant_message = ChatMessage {
            assistant_phase: None,
            id: "local-assistant".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: aggregate.to_string(),
            created_at: now,
        };
        state.push_message(assistant_message.clone()).await;
        // The provider snapshot lags behind the live stream and stops at a
        // progress message that already appears inside the aggregate.
        provider
            .set_messages(
                "codex-thread-1",
                vec![
                    test_message(
                        "provider-assistant-1",
                        "codex-thread-1",
                        MessageRole::Assistant,
                        "first update",
                        now + chrono::TimeDelta::seconds(1),
                    ),
                    test_message(
                        "provider-assistant-2",
                        "codex-thread-1",
                        MessageRole::Assistant,
                        "second update",
                        now + chrono::TimeDelta::seconds(2),
                    ),
                ],
            )
            .await;
        let mut events = state.subscribe();

        state
            .finish_assistant_message(&session.id, &assistant_message.id)
            .await
            .expect("assistant message should finish");

        let final_message = loop {
            if let SessionEvent::MessageCreated(message) = events
                .recv()
                .await
                .expect("event should be broadcast")
                .event
            {
                if message.role == MessageRole::Assistant {
                    break message;
                }
            }
        };
        assert_eq!(final_message.content, aggregate);
    }

    #[tokio::test]
    async fn list_and_detail_expose_runtime_session_ref() {
        let state = test_state("runtime-session-ref").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::OpenCode,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .set_provider_session_ref(&session.id, Some("opencode-session-1".to_string()))
            .await;

        let listed = state.list_sessions().await;
        let listed_session = listed
            .into_iter()
            .find(|item| item.id == session.id)
            .expect("session should appear in list");
        assert_eq!(
            listed_session.runtime_session_ref.as_deref(),
            Some("opencode-session-1")
        );

        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");
        assert_eq!(
            detail.session.runtime_session_ref.as_deref(),
            Some("opencode-session-1")
        );
    }

    #[tokio::test]
    async fn update_session_settings_clears_reasoning_effort_for_list_and_detail() {
        let state = test_state("clear-reasoning-effort").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: Some(crate::models::ReasoningEffort::Medium),
                model: None,
            })
            .await
            .expect("session should be created");

        let updated = state
            .update_session_settings(&session.id, None, Some(None), None)
            .await
            .expect("session should update");
        assert_eq!(updated.reasoning_effort, None);

        let listed = state.list_sessions().await;
        let listed_session = listed
            .into_iter()
            .find(|item| item.id == session.id)
            .expect("session should appear in list");
        assert_eq!(listed_session.reasoning_effort, None);

        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");
        assert_eq!(detail.session.reasoning_effort, None);
    }

    #[tokio::test]
    async fn persisted_rollout_titles_are_repaired_without_changing_explicit_names() {
        for explicit_name in [false, true] {
            let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
            let registry = ProviderRegistry::from_map(HashMap::from([(
                AgentKind::Codex,
                provider.clone() as Arc<dyn AgentProvider>,
            )]));
            let state = test_state_with_providers("repair-rollout-title", registry).await;
            let project = state
                .create_project(CreateProjectInput {
                    name: "Project".to_string(),
                    root_path: std::env::temp_dir().to_string_lossy().to_string(),
                })
                .await;
            let filename_title = "rollout-2026-10-23T18-50-13-01a1";
            let mut local = state
                .create_session(CreateSessionInput {
                    client_session_id: Uuid::new_v4().to_string(),
                    project_id: project.id,
                    title: Some(filename_title.to_string()),
                    agent: AgentKind::Codex,
                    brief_reply_mode: false,
                    approval_mode: Default::default(),
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                })
                .await
                .unwrap();
            local.status = SessionStatus::Interrupted;
            local.unread_count = 7;
            state
                .sessions
                .write()
                .await
                .insert(local.id.clone(), local.clone());
            if explicit_name {
                state
                    .persist_session_title_override(&local.id, filename_title)
                    .await
                    .unwrap();
            } else {
                state.write_session_metadata().await.unwrap();
            }
            let mut native = local.clone();
            native.title = "支持暗色模式".to_string();
            native.status = SessionStatus::Idle;
            native.unread_count = 0;
            provider.set_session(native).await;
            state.invalidate_list_cache().await;
            let expected = if explicit_name {
                filename_title
            } else {
                "支持暗色模式"
            };
            // A detail read before a list read must repair the restored local copy.
            let found = state.find_session(&local.id).await.unwrap();
            assert_eq!(found.title, expected);
            assert!(matches!(found.status, SessionStatus::Interrupted));
            assert_eq!(found.unread_count, 7);
            assert_eq!(found.updated_at, local.updated_at);
            assert_eq!(
                state
                    .list_sessions()
                    .await
                    .into_iter()
                    .find(|s| s.id == local.id)
                    .unwrap()
                    .title,
                expected
            );
            assert_eq!(
                state
                    .list_domain_session_summaries(None)
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|s| s.id == local.id)
                    .unwrap()
                    .title,
                expected
            );
            let persisted =
                load_persisted_session_metadata(&state.session_metadata_store_path).await;
            let entry = &persisted.sessions[&local.id];
            assert_eq!(entry.session.as_ref().unwrap().title, expected);
            assert_eq!(entry.title.is_some(), explicit_name);
        }
    }

    #[tokio::test]
    async fn update_session_title_persists_override_metadata() {
        let settings_path = test_path("persist-title-settings");
        let runtime_path = test_path("persist-title-runtime");
        let metadata_path = test_path("persist-title-metadata");
        let state =
            AppState::new_with_paths(settings_path, runtime_path, metadata_path.clone()).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Old".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .update_session_title(&session.id, "Renamed".to_string())
            .await
            .expect("rename should persist");

        let body = tokio::fs::read_to_string(metadata_path)
            .await
            .expect("metadata should be written");
        let metadata: PersistedSessionMetadata =
            serde_json::from_str(&body).expect("metadata should parse");
        assert_eq!(
            metadata
                .sessions
                .get(&session.id)
                .and_then(|entry| entry.title.as_deref()),
            Some("Renamed")
        );
    }

    #[tokio::test]
    async fn persisted_title_override_survives_restart() {
        let settings_path = test_path("restore-title-settings");
        let runtime_path = test_path("restore-title-runtime");
        let metadata_path = test_path("restore-title-metadata");
        let state = AppState::new_with_paths(
            settings_path.clone(),
            runtime_path.clone(),
            metadata_path.clone(),
        )
        .await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Original".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        state
            .update_session_title(&session.id, "Restarted Title".to_string())
            .await
            .expect("rename should persist");

        let restarted = AppState::new_with_paths(settings_path, runtime_path, metadata_path).await;
        let detail = restarted
            .with_runtime_approval(SessionSummary {
                id: session.id.clone(),
                project_id: session.project_id.clone(),
                title: "Derived Again".to_string(),
                agent: session.agent,
                brief_reply_mode: session.brief_reply_mode,
                approval_mode: Default::default(),
                status: SessionStatus::Idle,
                updated_at: Utc::now(),
                unread_count: 0,
                last_message_preview: None,
                pending_approval: None,
                runtime_session_ref: None,
                provider_id: None,
                reasoning_effort: None,
                model: None,
                profile_id: None,
                profile_name: None,
            })
            .await;

        assert_eq!(detail.title, "Restarted Title");
    }

    #[tokio::test]
    async fn restart_reconciles_stale_legacy_approval_with_terminal_domain_state() {
        let settings_path = test_path("reconcile-approval-settings");
        let runtime_path = test_path("reconcile-approval-runtime");
        let metadata_path = test_path("reconcile-approval-metadata");
        let state = AppState::new_with_paths(
            settings_path.clone(),
            runtime_path.clone(),
            metadata_path.clone(),
        )
        .await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        {
            let mut sessions = state.sessions.write().await;
            sessions.get_mut(&session.id).unwrap().status = SessionStatus::AwaitingApproval;
        }
        state.write_session_metadata().await.unwrap();
        state.recover_domain_active_turns().await.unwrap();
        let recovered = state.find_session(&session.id).await.unwrap();
        assert!(matches!(recovered.status, SessionStatus::Idle));
        assert!(recovered.pending_approval.is_none());
        let body = tokio::fs::read_to_string(metadata_path)
            .await
            .expect("metadata should be written");
        let metadata: PersistedSessionMetadata =
            serde_json::from_str(&body).expect("metadata should parse");
        let persisted = metadata.sessions[&session.id].session.as_ref().unwrap();
        assert!(matches!(persisted.status, SessionStatus::Idle));
        assert!(persisted.pending_approval.is_none());
    }

    #[tokio::test]
    async fn cancel_turn_interrupts_detached_running_session() {
        let state = test_state("cancel-detached-running").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .patch_session(
                &session.id,
                SessionStatus::Running,
                Some("running".to_string()),
            )
            .await;
        state
            .set_provider_session_ref(&session.id, Some("codex-thread".to_string()))
            .await;

        let cancelled = state
            .cancel_turn(&session.id)
            .await
            .expect("cancel should succeed");
        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");

        assert!(cancelled);
        assert!(matches!(detail.session.status, SessionStatus::Interrupted));
    }

    #[tokio::test]
    async fn cancel_turn_interrupts_running_session_missing_runtime_entry() {
        let state = test_state("cancel-missing-runtime").await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .patch_session(
                &session.id,
                SessionStatus::Running,
                Some("running".to_string()),
            )
            .await;
        state.runtime.lock().await.remove(&session.id);

        let cancelled = state
            .cancel_turn(&session.id)
            .await
            .expect("cancel should succeed for persisted sessions");
        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");

        assert!(cancelled);
        assert!(matches!(detail.session.status, SessionStatus::Interrupted));
    }

    #[tokio::test]
    async fn cancel_turn_resolves_provider_session_ref_to_local_session() {
        let now = Utc::now();
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("cancel-provider-ref", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .patch_session(
                &session.id,
                SessionStatus::Running,
                Some("running".to_string()),
            )
            .await;
        state
            .set_provider_session_ref(&session.id, Some("codex-thread".to_string()))
            .await;
        provider
            .set_session(SessionSummary {
                id: "codex-thread".to_string(),
                project_id: session.project_id.clone(),
                title: "Provider thread".to_string(),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                status: SessionStatus::Running,
                updated_at: Utc::now(),
                unread_count: 0,
                last_message_preview: Some("provider running".to_string()),
                pending_approval: None,
                runtime_session_ref: None,
                provider_id: None,
                reasoning_effort: None,
                model: None,
                profile_id: None,
                profile_name: None,
            })
            .await;
        state.messages.write().await.insert(
            session.id.clone(),
            Arc::new(vec![test_message(
                "a1",
                &session.id,
                MessageRole::Assistant,
                "latest",
                now,
            )]),
        );

        let cancelled = state
            .cancel_turn("codex-thread")
            .await
            .expect("cancel should resolve provider session ref");
        let detail = state
            .get_session(&session.id)
            .await
            .expect("session detail should exist");

        assert!(cancelled);
        assert!(matches!(detail.session.status, SessionStatus::Interrupted));
    }

    #[tokio::test]
    async fn cancel_turn_falls_back_to_provider_cancel_when_runtime_missing() {
        let provider = Arc::new(TestMessageProvider::new(HashMap::new()));
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            provider.clone() as Arc<dyn AgentProvider>,
        )]));
        let state = test_state_with_providers("cancel-provider-fallback", registry).await;
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");

        state
            .patch_session(&session.id, SessionStatus::Idle, Some("idle".to_string()))
            .await;
        state
            .set_provider_session_ref(&session.id, Some("codex-thread".to_string()))
            .await;
        state.finish_turn(&session.id).await;

        let cancelled = state
            .cancel_turn(&session.id)
            .await
            .expect("provider fallback cancel should succeed");

        assert!(cancelled);
        assert_eq!(
            provider.cancelled_sessions().await,
            vec![(session.id.clone(), Some("codex-thread".to_string()))]
        );
    }

    #[tokio::test]
    async fn resolve_provider_config_auto_uses_priority_provider() {
        let state = test_state("provider-config-auto").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: Some(vec![
                    ModelProviderConfig {
                        id: "codex-secondary".to_string(),
                        name: "Codex Secondary".to_string(),
                        base_url: "https://secondary.test/v1".to_string(),
                        api_key: "key-2".to_string(),
                        model: Some("gpt-4.1-mini".to_string()),
                        format: ApiFormat::Codex,
                        enabled: true,
                        priority: 10,
                    },
                    ModelProviderConfig {
                        id: "codex-primary".to_string(),
                        name: "Codex Primary".to_string(),
                        base_url: "https://primary.test/v1".to_string(),
                        api_key: "key-1".to_string(),
                        model: Some("gpt-4.1".to_string()),
                        format: ApiFormat::Codex,
                        enabled: true,
                        priority: 0,
                    },
                ]),
                acp_servers: None,
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let session = SessionSummary {
            id: "session-2".to_string(),
            project_id: "project-1".to_string(),
            title: "Session".to_string(),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: SessionStatus::Idle,
            updated_at: Utc::now(),
            unread_count: 0,
            last_message_preview: None,
            pending_approval: None,
            runtime_session_ref: None,
            provider_id: Some(AUTO_PROVIDER_ID.to_string()),
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };

        let resolved = state.resolve_provider_config(&session, &None).await;
        let resolved = resolved.expect("AUTO should resolve provider");
        assert_eq!(resolved.base_url, "https://primary.test/v1");
        assert_eq!(resolved.provider_id.as_deref(), Some("codex-primary"));
    }

    #[tokio::test]
    async fn resolve_provider_config_explicit_message_provider_overrides_auto() {
        let state = test_state("provider-config-explicit").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: Some(vec![
                    ModelProviderConfig {
                        id: "codex-primary".to_string(),
                        name: "Codex Primary".to_string(),
                        base_url: "https://primary.test/v1".to_string(),
                        api_key: "key-1".to_string(),
                        model: Some("gpt-4.1".to_string()),
                        format: ApiFormat::Codex,
                        enabled: true,
                        priority: 0,
                    },
                    ModelProviderConfig {
                        id: "codex-explicit".to_string(),
                        name: "Codex Explicit".to_string(),
                        base_url: "https://explicit.test/v1".to_string(),
                        api_key: "key-explicit".to_string(),
                        model: Some("gpt-4.1-explicit".to_string()),
                        format: ApiFormat::Codex,
                        enabled: true,
                        priority: 20,
                    },
                ]),
                acp_servers: None,
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let session = SessionSummary {
            id: "session-3".to_string(),
            project_id: "project-1".to_string(),
            title: "Session".to_string(),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: SessionStatus::Idle,
            updated_at: Utc::now(),
            unread_count: 0,
            last_message_preview: None,
            pending_approval: None,
            runtime_session_ref: None,
            provider_id: Some(AUTO_PROVIDER_ID.to_string()),
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        };

        let resolved = state
            .resolve_provider_config(&session, &Some("codex-explicit".to_string()))
            .await;
        let resolved = resolved.expect("explicit provider should resolve");
        assert_eq!(resolved.base_url, "https://explicit.test/v1");
        assert_eq!(resolved.provider_id.as_deref(), Some("codex-explicit"));
    }

    #[tokio::test]
    async fn stale_turn_cannot_replace_or_clear_current_runtime_channels() {
        let state = test_state("stale-runtime-channels").await;
        let session_id = "session-runtime";
        state.runtime.lock().await.insert(
            session_id.to_string(),
            SessionRuntimeState {
                current_turn_id: Some("turn-new".to_string()),
                turn_in_flight: true,
                ..SessionRuntimeState::default()
            },
        );
        let (new_approval_tx, _new_approval_rx) = mpsc::unbounded_channel();
        let (new_cancel_tx, _new_cancel_rx) = mpsc::unbounded_channel();
        DOMAIN_TURN_ID
            .scope("turn-new".to_string(), async {
                state.set_approval_sender(session_id, new_approval_tx).await;
                state.set_cancel_sender(session_id, new_cancel_tx).await;
            })
            .await;
        DOMAIN_TURN_ID
            .scope("turn-old".to_string(), async {
                let (old_approval_tx, _old_approval_rx) = mpsc::unbounded_channel();
                let (old_cancel_tx, _old_cancel_rx) = mpsc::unbounded_channel();
                state.set_approval_sender(session_id, old_approval_tx).await;
                state.set_cancel_sender(session_id, old_cancel_tx).await;
                state.clear_approval_sender(session_id).await;
                state.finish_turn(session_id).await;
            })
            .await;
        let runtime = state.runtime.lock().await;
        let runtime = runtime.get(session_id).expect("runtime should remain");
        assert_eq!(runtime.current_turn_id.as_deref(), Some("turn-new"));
        assert!(runtime.turn_in_flight);
        assert!(runtime.approval_tx.is_some());
        assert!(runtime.cancel_tx.is_some());
    }

    #[tokio::test]
    async fn provider_task_panic_fails_domain_turn_and_clears_runtime() {
        let registry = ProviderRegistry::from_map(HashMap::from([(
            AgentKind::Codex,
            Arc::new(PanickingProvider) as Arc<dyn AgentProvider>,
        )]));
        let state = Arc::new(test_state_with_providers("provider-panic", registry).await);
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        let turn_id = Uuid::new_v4().to_string();
        state
            .create_domain_turn(
                &session.id,
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: Uuid::new_v4().to_string(),
                    turn_id: turn_id.clone(),
                    user_message_id: Uuid::new_v4().to_string(),
                    content: "trigger panic".to_string(),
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
            .expect("turn should be created");

        state
            .send_domain_message(
                &session.id,
                &turn_id,
                SendMessageInput {
                    content: "trigger panic".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect("message should be accepted");

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let state_snapshot = state
                    .domain_session_state(&session.id)
                    .await
                    .unwrap()
                    .unwrap();
                if state_snapshot.turns[0].status == TurnStatus::Failed
                    && !state.turn_in_flight_for_test(&session.id).await
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("panic supervisor should settle the turn");

        let state_snapshot = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state_snapshot.session.status, DomainSessionStatus::Failed);
        assert_eq!(state_snapshot.session.active_turn_id, None);
        assert_eq!(state_snapshot.turns[0].status, TurnStatus::Failed);
    }

    #[tokio::test]
    async fn missing_provider_fails_domain_turn_and_releases_session_runtime() {
        let state = Arc::new(
            test_state_with_providers(
                "missing-provider-runtime",
                ProviderRegistry::from_map(HashMap::new()),
            )
            .await,
        );
        let project = state
            .create_project(CreateProjectInput {
                name: "Project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: Uuid::new_v4().to_string(),
                project_id: project.id,
                title: Some("Session".to_string()),
                agent: AgentKind::Codex,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: Uuid::new_v4().to_string(),
            turn_id: Uuid::new_v4().to_string(),
            user_message_id: Uuid::new_v4().to_string(),
            content: "first attempt".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        state
            .create_domain_turn(&session.id, &command)
            .await
            .expect("turn should be created");

        let error = state
            .send_domain_message(
                &session.id,
                &command.turn_id,
                SendMessageInput {
                    content: command.content.clone(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: Some(command.user_message_id.clone()),
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect_err("missing provider should fail");
        assert!(error.contains("unsupported agent"));
        assert!(!state.turn_in_flight_for_test(&session.id).await);

        let snapshot = state
            .domain_session_state(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.session.status, DomainSessionStatus::Failed);
        assert_eq!(snapshot.session.active_turn_id, None);
        assert_eq!(snapshot.turns[0].status, TurnStatus::Failed);

        let messages = state
            .list_messages(&session.id)
            .await
            .expect("failed session messages should load");
        assert!(
            messages
                .iter()
                .all(|message| message.id != command.user_message_id)
        );

        let retry_error = state
            .send_message(
                &session.id,
                SendMessageInput {
                    content: "second attempt".to_string(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    client_message_id: Some(Uuid::new_v4().to_string()),
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .await
            .expect_err("retry should reach provider resolution");
        assert!(retry_error.contains("unsupported agent"));
        assert!(!retry_error.contains("already processing"));
        assert!(!state.turn_in_flight_for_test(&session.id).await);
    }
}

#[cfg(all(test, unix))]
#[path = "session_recovery_tests.rs"]
mod session_recovery_tests;
