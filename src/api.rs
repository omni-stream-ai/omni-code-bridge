use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    io,
    path::{Path as StdPath, PathBuf},
    sync::Arc,
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::DefaultBodyLimit,
    extract::Multipart,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post, put},
};

const MIN_CLIENT_PROTOCOL: u32 = 1;
const MAX_CLIENT_PROTOCOL: u32 = 1;
const CLIENT_PROTOCOL_HEADER: &str = "x-omni-client-protocol";

pub(crate) async fn enforce_client_protocol(
    request: Request,
    next: Next,
) -> axum::response::Response {
    let read_only = matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    );
    if !read_only
        && let Some(header) = request.headers().get(CLIENT_PROTOCOL_HEADER)
        && !header
            .to_str()
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .is_some_and(|version| (MIN_CLIENT_PROTOCOL..=MAX_CLIENT_PROTOCOL).contains(&version))
    {
        return (
            StatusCode::UPGRADE_REQUIRED,
            Json(serde_json::json!({
                "error": "incompatible_client_protocol",
                "version": env!("CARGO_PKG_VERSION"),
                "min_client_protocol": MIN_CLIENT_PROTOCOL,
                "max_client_protocol": MAX_CLIENT_PROTOCOL,
            })),
        )
            .into_response();
    }
    next.run(request).await
}
use futures_util::stream::{self, Stream, StreamExt};
use serde::Deserialize;
use serde_json::Value;
use tokio_stream::wrappers::BroadcastStream;

use crate::{
    adapter,
    app_state::{AppState, EventReplay, MarkSessionReadError, SequencedSessionEvent},
    bridge_settings::{AiApprovalPromptInput, BridgeSettingsInput, ProjectAiApprovalInput},
    models::{
        AcpAgentDiagnosticResponse, AcpHandshakeProbe, AgentCommandForwarding, AgentCommandSummary,
        AgentCommandsQuery, AgentCommandsSummary, AgentInstallInput, AgentKind, AgentReadiness,
        AgentSummary, ApiError, ApiFormat, ApiResponse, AppUpdateManifest, ApprovalDecisionInput,
        CancelSessionReplyResult, ClientAuthRequestInput, CreateProjectInput, CreateSessionInput,
        FileCompletionItem, FileCompletionQuery, MarkSessionReadInput, MessageListPage,
        MessageListQuery, PiExtensionCommand, PiExtensionUiResponseInput, ProfileSummary,
        RegisterPushDeviceInput, ReplySummary, SendMessageInput, SessionEvent, SummarizeReplyInput,
        TriggerClientMessageInput, UpdateSessionInput, UploadedFileResponse,
    },
    pi_plugin_store::{InstallPiPluginInput, PiPlugin, UpdatePiPluginInput},
    session_domain::{CreateTurnCommand, SteerTurnCommand},
    session_domain_store::DomainStoreError,
    session_uploads::{self, UploadClaims},
};

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .merge(crate::mcp_api::router())
        .merge(crate::agent_resources::router())
        .merge(crate::agent_plugins::router())
        .merge(crate::agent_runtime_plugins::router())
        .merge(crate::built_in_plugins::router())
        .merge(crate::workspace_agent::router())
        .merge(crate::acceptance_api::router())
        .merge(crate::project_runtime::api::router())
        .merge(crate::desktop_gateway::router())
        .merge(crate::mobile_adb::router())
        .route("/health", get(health))
        .route("/v2/connection", get(connection_info))
        .route("/files", get(get_file_by_path).put(put_file_by_path))
        .route("/files/info", get(get_file_info))
        .route("/files/completions", get(list_file_completions))
        .route("/uploads", post(upload_file))
        .route("/uploads/{id}", get(download_uploaded_file))
        .route("/app-update/manifest", get(app_update_manifest))
        .route("/app-update/apk", get(download_app_update_apk))
        .route("/client-auth/requests", post(request_client_auth))
        .route(
            "/client-auth/requests/{request_id}",
            get(get_client_auth_request).delete(withdraw_client_auth_request),
        )
        .route("/settings", get(get_settings).put(update_settings))
        .route("/settings/provider-models", post(list_provider_models))
        .route(
            "/settings/ai-approval-prompt",
            get(get_ai_approval_prompt).put(update_ai_approval_prompt),
        )
        .route("/projects", get(list_projects).post(create_project))
        .route(
            "/projects/{id}/ai-approval",
            get(get_project_ai_approval).put(update_project_ai_approval),
        )
        .route("/devices/register", post(register_push_device))
        .route("/client/messages", post(trigger_client_message))
        .route("/projects/{id}/sessions", get(list_project_sessions))
        .route("/sessions", get(list_sessions).post(create_session))
        .route("/sessions/events", get(all_session_events))
        .route("/sessions/{id}/cancel", post(cancel_session_reply))
        .route(
            "/sessions/{id}/messages",
            get(list_messages).post(send_message),
        )
        .route("/sessions/{id}", get(get_session).patch(update_session))
        .route("/sessions/{id}/read-state", put(mark_session_read))
        .route("/sessions/{id}/summary", post(summarize_reply))
        .route("/agents", get(list_agents))
        .route("/agents/acp/diagnostic", get(get_acp_agent_diagnostic))
        .route("/agents/commands", get(list_agent_commands))
        .route("/agents/install", post(install_agent_handler))
        .route(
            "/sessions/{id}/approvals/{request_id}",
            post(resolve_approval),
        )
        .route(
            "/sessions/{id}/pi-ui/{request_id}",
            post(resolve_pi_extension_ui),
        )
        .route("/sessions/{id}/pi-ui", get(list_pending_pi_extension_ui))
        .route("/sessions/{id}/events", get(session_events))
        .route(
            "/v2/sessions",
            get(list_domain_sessions).post(create_session),
        )
        .route("/v2/codex/profiles", get(list_codex_profiles))
        .route("/v2/session-status", get(crate::session_status::get))
        .route("/v2/scheduled-tasks", get(crate::scheduled_tasks::get))
        .route("/v2/usage", get(get_usage))
        .route(
            "/v2/sessions/{id}/information",
            get(get_session_information),
        )
        .route(
            "/v2/sessions/{id}/activity-status",
            get(crate::session_status::get_session),
        )
        .route(
            "/v2/sessions/{id}/goal",
            post(crate::session_status::update_goal),
        )
        .route(
            "/v2/sessions/{id}/background-tasks/stop",
            post(crate::session_status::stop_process),
        )
        .route("/v2/sessions/events", get(all_domain_session_events))
        .route("/v2/sessions/{id}", get(get_session).patch(update_session))
        .route("/v2/sessions/{id}/cancel", post(cancel_session_reply))
        .route("/v2/sessions/{id}/fork", post(fork_codex_session))
        .route(
            "/v2/sessions/{id}/turns/{turn_id}/check",
            post(check_session_execution),
        )
        .route(
            "/v2/sessions/{id}/turns/{turn_id}/cancel",
            post(cancel_domain_turn),
        )
        .route(
            "/v2/sessions/{id}/turns/{turn_id}/recover",
            post(recover_domain_turn),
        )
        .route("/v2/sessions/{id}/messages", get(list_messages))
        .route("/v2/sessions/{id}/summary", post(summarize_reply))
        .route(
            "/v2/sessions/{id}/approvals/{request_id}",
            post(resolve_approval),
        )
        .route(
            "/v2/sessions/{id}/pi-ui/{request_id}",
            post(resolve_pi_extension_ui),
        )
        .route("/v2/sessions/{id}/pi-ui", get(list_pending_pi_extension_ui))
        .route(
            "/v2/sessions/{id}/pi-commands",
            get(list_pi_extension_commands),
        )
        .route("/v2/sessions/{id}/state", get(domain_session_state))
        .route(
            "/v2/sessions/{id}/read-state",
            put(mark_domain_session_read),
        )
        .route("/v2/sessions/{id}/commands", post(submit_session_command))
        .route(
            "/v2/sessions/{id}/commands/{command_id}",
            get(domain_command_result),
        )
        .route("/v2/sessions/{id}/turns", post(create_domain_turn))
        .route(
            "/v2/sessions/{id}/turns/{turn_id}/steer",
            post(steer_domain_turn),
        )
        .route("/v2/sessions/{id}/events", get(domain_session_events))
        .route(
            "/v2/pi/plugins",
            get(list_pi_plugins).post(install_pi_plugin),
        )
        .route(
            "/v2/pi/plugins/{id}",
            axum::routing::patch(update_pi_plugin).delete(remove_pi_plugin),
        )
        .route("/v2/pi/plugins/{id}/validate", post(validate_pi_plugin))
        .layer(DefaultBodyLimit::max(36 * 1024 * 1024))
}

#[derive(Debug, Deserialize, Default)]
struct PiPluginListQuery {
    project_id: Option<String>,
}

async fn list_pi_plugins(
    State(state): State<Arc<AppState>>,
    Query(query): Query<PiPluginListQuery>,
) -> Result<Json<ApiResponse<Vec<PiPlugin>>>, ApiError> {
    let mut plugins = state.pi_plugins.list().map_err(pi_plugin_error)?;
    if let Some(project_id) = query.project_id {
        plugins.retain(|plugin| {
            plugin.project_ids.is_empty() || plugin.project_ids.iter().any(|id| id == &project_id)
        });
    }
    Ok(Json(ApiResponse { data: plugins }))
}

async fn install_pi_plugin(
    State(state): State<Arc<AppState>>,
    Json(input): Json<InstallPiPluginInput>,
) -> Result<(StatusCode, Json<ApiResponse<PiPlugin>>), ApiError> {
    let plugin = state
        .pi_plugins
        .install(input)
        .await
        .map_err(pi_plugin_error)?;
    Ok((StatusCode::CREATED, Json(ApiResponse { data: plugin })))
}

async fn update_pi_plugin(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(input): Json<UpdatePiPluginInput>,
) -> Result<Json<ApiResponse<PiPlugin>>, ApiError> {
    Ok(Json(ApiResponse {
        data: state
            .pi_plugins
            .update(&id, input)
            .map_err(pi_plugin_error)?,
    }))
}

async fn validate_pi_plugin(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<PiPlugin>>, ApiError> {
    Ok(Json(ApiResponse {
        data: state.pi_plugins.validate(&id).map_err(pi_plugin_error)?,
    }))
}

async fn remove_pi_plugin(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    state.pi_plugins.remove(&id).map_err(pi_plugin_error)?;
    Ok(StatusCode::NO_CONTENT)
}

fn pi_plugin_error(error: anyhow::Error) -> ApiError {
    let message = error.to_string();
    let status = if message.contains("not found") {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::BAD_REQUEST
    };
    ApiError { status, message }
}

#[derive(Debug, Deserialize, Default)]
struct DomainEventQuery {
    after: Option<String>,
    format: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct DomainSessionListQuery {
    project_id: Option<String>,
    profile_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct DomainStateQuery {
    #[serde(default = "default_domain_turn_limit")]
    limit: usize,
    before_sequence: Option<i64>,
    format: Option<String>,
}

fn default_domain_turn_limit() -> usize {
    50
}

#[derive(Debug, Deserialize)]
struct FileQuery {
    path: String,
    #[serde(default)]
    project_id: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct AcpDiagnosticQuery {
    #[serde(default)]
    refresh: bool,
    #[serde(default)]
    provider_id: Option<String>,
    #[serde(default)]
    all: bool,
    #[serde(default)]
    probe: bool,
}

async fn app_update_manifest() -> Result<Json<AppUpdateManifest>, ApiError> {
    let Some(apk_path) = find_mobile_apk() else {
        return Err(StatusCode::NOT_FOUND.into());
    };
    let version_name =
        read_mobile_version_name().unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());
    let version_code = apk_modified_version_code(&apk_path);
    let manifest = AppUpdateManifest {
        version_name,
        version_code,
        apk_url: "/app-update/apk".to_string(),
        release_notes: format!("Bridge 自动提供的 APK：{}", apk_path.display()),
        force: false,
    };
    Ok(Json(manifest))
}

async fn download_app_update_apk() -> Result<impl IntoResponse, ApiError> {
    let apk_path = find_mobile_apk().ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        message: "mobile apk has not been built".to_string(),
    })?;
    let file_name = apk_path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("omni-code.apk")
        .to_string();
    let bytes = tokio::fs::read(&apk_path)
        .await
        .map_err(|error| (StatusCode::NOT_FOUND, error.to_string()))?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.android.package-archive"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!("attachment; filename=\"{file_name}\""))
            .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?,
    );

    Ok((StatusCode::OK, headers, Body::from(bytes)))
}

fn find_mobile_apk() -> Option<PathBuf> {
    let client_repo_root = find_client_repo_root()?;
    let candidates = [
        "build/app/outputs/flutter-apk/app-release.apk",
        "build/app/outputs/flutter-apk/app-profile.apk",
        "build/app/outputs/flutter-apk/app-debug.apk",
        "build/app/outputs/apk/release/app-release.apk",
        "build/app/outputs/apk/profile/app-profile.apk",
        "build/app/outputs/apk/debug/app-debug.apk",
    ];

    candidates
        .into_iter()
        .map(|path| client_repo_root.join(path))
        .filter(|path| path.is_file())
        .max_by_key(|path| {
            path.metadata()
                .and_then(|metadata| metadata.modified())
                .ok()
        })
}

fn read_mobile_version_name() -> Option<String> {
    let pubspec = std::fs::read_to_string(find_client_repo_root()?.join("pubspec.yaml")).ok()?;
    let raw = pubspec
        .lines()
        .find_map(|line| line.trim().strip_prefix("version:"))?
        .trim();
    let version_name = raw.split_once('+').map(|(name, _)| name).unwrap_or(raw);
    Some(version_name.trim().to_string())
}

fn apk_modified_version_code(path: &std::path::Path) -> u64 {
    path.metadata()
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs())
        .unwrap_or(1)
}

fn find_client_repo_root() -> Option<PathBuf> {
    let mut current = std::env::current_dir().ok()?;
    loop {
        if current.join("pubspec.yaml").is_file() && current.join("lib/main.dart").is_file() {
            return Some(current);
        }
        if current.join("omni-code/pubspec.yaml").is_file()
            && current.join("omni-code/lib/main.dart").is_file()
        {
            return Some(current.join("omni-code"));
        }
        if current.join("../omni-code/pubspec.yaml").is_file()
            && current.join("../omni-code/lib/main.dart").is_file()
        {
            return current.join("../omni-code").canonicalize().ok();
        }
        if !current.pop() {
            return None;
        }
    }
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({
        "ok": true,
        "service": "omni-code-bridge",
        "version": env!("CARGO_PKG_VERSION"),
        "min_client_protocol": MIN_CLIENT_PROTOCOL,
        "max_client_protocol": MAX_CLIENT_PROTOCOL,
    }))
}

async fn connection_info(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    static COMPUTER_NAME: tokio::sync::OnceCell<Option<String>> =
        tokio::sync::OnceCell::const_new();
    let name = COMPUTER_NAME
        .get_or_init(|| async {
            let output = tokio::time::timeout(
                Duration::from_secs(1),
                tokio::process::Command::new("hostname")
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .ok()
            .and_then(Result::ok)
            .filter(|output| output.status.success());
            let name = output
                .and_then(|output| String::from_utf8(output.stdout).ok())
                .or_else(|| std::env::var("COMPUTERNAME").ok())
                .or_else(|| std::env::var("HOSTNAME").ok())?;
            let name: String = name
                .trim()
                .chars()
                .filter(|character| !character.is_control())
                .take(128)
                .collect();
            (!name.is_empty()).then_some(name)
        })
        .await;
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({ "computer_name": name })),
    ))
}

async fn get_file_by_path(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<FileQuery>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let file_path = resolve_public_file_path(&state, &query).await?;
    let file = tokio::fs::File::open(&file_path)
        .await
        .map_err(|error| map_file_resolution_error(&query.path, error))?;
    let length = file
        .metadata()
        .await
        .map_err(|error| map_file_resolution_error(&query.path, error))?
        .len();

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(content_type_for_path(&file_path)),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));

    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    let chunks = stream::try_unfold(file, |mut file| async move {
        use tokio::io::AsyncReadExt;
        let mut bytes = vec![0u8; 64 * 1024];
        let count = file.read(&mut bytes).await?;
        if count == 0 {
            return Ok::<_, io::Error>(None);
        }
        bytes.truncate(count);
        Ok(Some((bytes, file)))
    });
    Ok((StatusCode::OK, headers, Body::from_stream(chunks)))
}

async fn put_file_by_path(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<FileQuery>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    authorize_request(&headers, &state).await?;
    let path = resolve_public_file_path(&state, &query).await?;
    tokio::fs::write(&path, &body)
        .await
        .map_err(|error| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("failed to write file: {error}"),
        })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_file_info(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<FileQuery>,
) -> Result<Json<ApiResponse<serde_json::Value>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let path = resolve_public_file_path(&state, &query).await?;
    let metadata = tokio::fs::metadata(&path)
        .await
        .map_err(|error| map_file_resolution_error(&query.path, error))?;
    Ok(Json(ApiResponse {
        data: serde_json::json!({
            "name":path.file_name().and_then(|name|name.to_str()),
            "path":path, "size":metadata.len(), "content_type":content_type_for_path(&path),
            "modified":metadata.modified().ok().map(chrono::DateTime::<chrono::Utc>::from),
        }),
    }))
}

async fn list_file_completions(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<FileCompletionQuery>,
) -> Result<Json<ApiResponse<Vec<FileCompletionItem>>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let root = resolve_completion_root(&state, &query).await?;
    let items = list_completion_items(&root, &query)?;
    Ok(Json(ApiResponse { data: items }))
}

async fn upload_file(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    mut multipart: Multipart,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;

    let mut uploaded = None;
    let mut session_id = None;
    while let Some(field) = multipart.next_field().await.map_err(|error| ApiError {
        status: StatusCode::BAD_REQUEST,
        message: format!("invalid multipart payload: {error}"),
    })? {
        match field.name() {
            Some("session_id") if session_id.is_none() => {
                let value = field
                    .text()
                    .await
                    .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid upload session".into()))?;
                if value.trim().is_empty() {
                    return Err((StatusCode::BAD_REQUEST, "Invalid upload session".into()).into());
                }
                session_id = Some(value);
                continue;
            }
            Some("file") if uploaded.is_none() => {}
            Some("session_id" | "file") => {
                return Err((StatusCode::BAD_REQUEST, "Repeated upload field".into()).into());
            }
            _ => continue,
        }

        let original_file_name = field
            .file_name()
            .map(ToString::to_string)
            .unwrap_or_else(|| "upload.bin".to_string());
        let content_type = field
            .content_type()
            .map(ToString::to_string)
            .unwrap_or_else(|| content_type_for_upload_name(&original_file_name).to_string());
        let bytes = field.bytes().await.map_err(|error| ApiError {
            status: StatusCode::BAD_REQUEST,
            message: format!("failed to read uploaded file: {error}"),
        })?;
        uploaded = Some((original_file_name, content_type, bytes));
    }

    let Some((original_file_name, content_type, bytes)) = uploaded else {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: "missing multipart field 'file'".to_string(),
        });
    };

    let id = uuid::Uuid::new_v4().to_string().replace('-', "");
    let file_name = sanitize_upload_file_name(&original_file_name);
    if let Some(session_id) = session_id {
        ensure_upload_session(&state, &session_id).await?;
        let uploader = read_client_id(&headers)?.to_owned();
        let content_type = if content_type == "application/octet-stream" {
            content_type_for_upload_name(&original_file_name).to_owned()
        } else {
            content_type
        };
        let mut stored_id = format!("{}{id}", session_uploads::ID_PREFIX);
        if let Some(extension) = StdPath::new(&file_name)
            .extension()
            .and_then(|ext| ext.to_str())
            && !extension.is_empty()
            && extension.len() <= 12
            && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
        {
            stored_id.push('.');
            stored_id.push_str(extension);
        }
        let url = format!("/uploads/{stored_id}");
        let absolute_url = absolute_url_from_headers(&headers, &url);
        let upload_claim = uuid::Uuid::new_v4().simple().to_string();
        let size_bytes = bytes.len() as u64;
        let data = tokio::task::spawn_blocking(move || {
            let upload = session_uploads::StagedUpload {
                id: &stored_id,
                session_id: &session_id,
                uploader: &uploader,
                claim: &upload_claim,
                file_name: &file_name,
                content_type: &content_type,
                bytes: &bytes,
            };
            persist_staged_upload(&state, &upload)?;
            Ok::<_, ApiError>(UploadedFileResponse {
                id: stored_id,
                file_name,
                content_type,
                size_bytes,
                url,
                absolute_url,
                local_path: None,
                upload_claim: Some(upload_claim),
            })
        })
        .await
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))??;
        return Ok((StatusCode::CREATED, Json(ApiResponse { data })));
    }

    let stored_name = format!("{id}-{file_name}");
    let upload_dir = uploads_dir();
    tokio::fs::create_dir_all(&upload_dir)
        .await
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let path = upload_dir.join(&stored_name);
    tokio::fs::write(&path, &bytes)
        .await
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    let url = format!("/uploads/{stored_name}");
    let absolute_url = absolute_url_from_headers(&headers, &url);
    Ok((
        StatusCode::CREATED,
        Json(ApiResponse {
            data: UploadedFileResponse {
                id: stored_name,
                file_name,
                content_type,
                size_bytes: bytes.len() as u64,
                url,
                absolute_url,
                local_path: Some(path.display().to_string()),
                upload_claim: None,
            },
        }),
    ))
}

fn persist_staged_upload(
    state: &AppState,
    upload: &session_uploads::StagedUpload<'_>,
) -> Result<(), ApiError> {
    use std::io::Write;

    let root = state.session_upload_root();
    let path = root.join(upload.id);
    let io_error = |error: io::Error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string());
    std::fs::create_dir_all(root).map_err(io_error)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&path).map_err(io_error)?;
    let result = (|| -> Result<(), ApiError> {
        file.write_all(upload.bytes).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        #[cfg(unix)]
        std::fs::File::open(root)
            .and_then(|directory| directory.sync_all())
            .map_err(io_error)?;
        state
            .register_session_upload(upload)
            .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error))?;
        Ok(())
    })();
    if result.is_err() {
        drop(file);
        let _ = std::fs::remove_file(path);
    }
    result
}

fn upload_not_found() -> ApiError {
    (StatusCode::NOT_FOUND, "Uploaded file not found".into()).into()
}

async fn ensure_upload_session(state: &AppState, session_id: &str) -> Result<(), ApiError> {
    if crate::workspace_agent::session_management::is_deleted(state, session_id).await
        || state.find_session(session_id).await.is_none()
    {
        return Err((StatusCode::NOT_FOUND, "Session not found".into()).into());
    }
    Ok(())
}

async fn download_uploaded_file(
    Path(id): Path<String>,
    request_headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    let file_name = sanitize_upload_lookup_id(&id).ok_or(ApiError {
        status: StatusCode::BAD_REQUEST,
        message: "invalid upload id".to_string(),
    })?;
    let scoped = if session_uploads::scoped_id(&id) {
        authorize_request(&request_headers, &state).await?;
        let upload = state
            .session_upload(&id)
            .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error))?
            .ok_or_else(upload_not_found)?;
        let claim = request_headers
            .get(session_uploads::CLAIM_HEADER)
            .and_then(|value| value.to_str().ok());
        if !upload.can_read(read_client_id(&request_headers)?, claim)
            || ensure_upload_session(&state, &upload.session_id)
                .await
                .is_err()
        {
            return Err(upload_not_found());
        }
        Some(upload)
    } else {
        None
    };
    let path = if scoped.is_some() {
        state.session_upload_root().join(&file_name)
    } else {
        uploads_dir().join(&file_name)
    };
    let bytes = tokio::fs::read(&path).await.map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            ApiError {
                status: StatusCode::NOT_FOUND,
                message: "uploaded file not found".to_string(),
            }
        } else {
            ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message: error.to_string(),
            }
        }
    })?;

    let mut headers = HeaderMap::new();
    if let Some(upload) = scoped {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(&upload.content_type)
                .unwrap_or(HeaderValue::from_static("application/octet-stream")),
        );
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
        headers.insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment"),
        );
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static("default-src 'none'; sandbox"),
        );
        headers.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
    } else {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(content_type_for_path(&path)),
        );
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=86400"),
        );
    }
    Ok((StatusCode::OK, headers, Body::from(bytes)))
}

async fn get_settings(headers: HeaderMap, State(state): State<Arc<AppState>>) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    let mut response = Json(ApiResponse {
        data: public_bridge_settings(state.bridge_settings().await),
    })
    .into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn public_bridge_settings(settings: crate::bridge_settings::BridgeSettings) -> serde_json::Value {
    let mut runtime_settings = settings.clone();
    crate::agent_runtime_plugins::merge_acp_servers(&mut runtime_settings);
    let acp_agent_providers = runtime_settings
        .acp_servers
        .into_iter()
        .filter(|server| server.enabled)
        .map(|server| {
            serde_json::json!({
                "id": server.id,
                "name": server.name,
                "format": crate::models::ApiFormat::Acp,
                "model": server.default_model,
                "priority": server.priority,
            })
        })
        .collect::<Vec<_>>();
    let mut data = serde_json::to_value(settings).expect("valid Bridge settings");
    if let Some(fields) = data.as_object_mut() {
        fields.remove("agent_runtime_plugins");
    }
    data["acp_agent_providers"] = serde_json::json!(acp_agent_providers);
    redact_bridge_settings(&mut data);
    data
}

fn redact_bridge_settings(data: &mut Value) {
    if let Some(ai_approval) = data.get_mut("ai_approval").and_then(Value::as_object_mut) {
        redact_api_key(ai_approval);
    }
    if let Some(providers) = data
        .get_mut("model_providers")
        .and_then(Value::as_array_mut)
    {
        for provider in providers {
            if let Some(provider) = provider.as_object_mut() {
                redact_api_key(provider);
            }
        }
    }
    if let Some(servers) = data.get_mut("acp_servers").and_then(Value::as_array_mut) {
        for server in servers {
            let Some(server) = server.as_object_mut() else {
                continue;
            };
            let configured = server
                .get("auth_token")
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty());
            server.insert("auth_token".to_string(), Value::String(String::new()));
            server.insert("auth_token_configured".to_string(), Value::Bool(configured));
            for field in ["headers", "env"] {
                if let Some(items) = server.get_mut(field).and_then(Value::as_array_mut) {
                    for item in items {
                        if let Some(item) = item.as_object_mut() {
                            item.insert("value".to_string(), Value::String(String::new()));
                        }
                    }
                }
            }
        }
    }
}

fn redact_api_key(fields: &mut serde_json::Map<String, Value>) {
    let configured = fields
        .get("api_key")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.is_empty());
    fields.insert("api_key".to_string(), Value::String(String::new()));
    fields.insert("api_key_configured".to_string(), Value::Bool(configured));
}

#[derive(Deserialize)]
struct ProviderModelsInput {
    id: String,
}

async fn list_provider_models(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<ProviderModelsInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.bridge_settings().await;
    let provider = settings
        .model_providers
        .iter()
        .find(|provider| provider.id == input.id)
        .ok_or_else(|| ApiError {
            status: StatusCode::NOT_FOUND,
            message: format!("unknown model provider: {}", input.id),
        })?;
    let models =
        fetch_provider_models(&provider.base_url, provider.format, &provider.api_key).await?;
    Ok(Json(ApiResponse { data: models }))
}

async fn fetch_provider_models(
    base_url: &str,
    format: ApiFormat,
    api_key: &str,
) -> Result<Vec<String>, ApiError> {
    let base = url::Url::parse(base_url.trim()).map_err(|_| ApiError {
        status: StatusCode::BAD_REQUEST,
        message: "provider base_url must be a valid HTTP URL with a host".to_string(),
    })?;
    if !matches!(base.scheme(), "http" | "https")
        || base.host_str().is_none()
        || !base.username().is_empty()
        || base.password().is_some()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: "provider base_url must be a valid HTTP URL with a host".to_string(),
        });
    }

    let anthropic = format == ApiFormat::AnthropicMessages;
    let trimmed = base_url.trim().trim_end_matches('/');
    let models_url = if anthropic
        && base.host_str() == Some("api.anthropic.com")
        && base.path().trim_matches('/').is_empty()
    {
        format!("{trimmed}/v1/models")
    } else {
        format!("{trimmed}/models")
    };

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(12))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("could not create provider request: {error}"),
        })?;
    let mut request = client
        .get(models_url)
        .header(reqwest::header::ACCEPT, "application/json");
    if anthropic {
        request = request.header("anthropic-version", "2023-06-01");
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    } else if !api_key.trim().is_empty() {
        request = request.bearer_auth(api_key.trim());
    }

    let response = request.send().await.map_err(|error| ApiError {
        status: StatusCode::BAD_GATEWAY,
        message: format!("provider model discovery failed: {error}"),
    })?;
    let status = response.status();
    if !status.is_success() {
        return Err(ApiError {
            status: StatusCode::BAD_GATEWAY,
            message: format!("provider model discovery failed: HTTP {status}"),
        });
    }
    let payload = response.json::<Value>().await.map_err(|error| ApiError {
        status: StatusCode::BAD_GATEWAY,
        message: format!("provider returned an invalid model list: {error}"),
    })?;
    let items = payload
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| payload.as_array())
        .ok_or_else(|| ApiError {
            status: StatusCode::BAD_GATEWAY,
            message: "provider returned no model list".to_string(),
        })?;
    let mut models = items
        .iter()
        .filter_map(|item| item.get("id").and_then(Value::as_str))
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    models.sort();
    models.dedup();
    Ok(models)
}

async fn update_settings(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<BridgeSettingsInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state
        .update_bridge_settings(input)
        .await
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?;
    Ok(Json(ApiResponse {
        data: public_bridge_settings(settings),
    }))
}

async fn get_ai_approval_prompt(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let prompt = state.bridge_settings().await.ai_approval.prompt;
    Ok(Json(ApiResponse {
        data: AiApprovalPromptInput { prompt },
    }))
}

async fn update_ai_approval_prompt(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<AiApprovalPromptInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let prompt = state
        .update_ai_approval_prompt(input.prompt)
        .await
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error))?;
    Ok(Json(ApiResponse {
        data: AiApprovalPromptInput { prompt },
    }))
}

async fn get_project_ai_approval(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state
        .project_ai_approval_settings(&id)
        .await
        .map_err(|error| (StatusCode::NOT_FOUND, error))?;
    Ok(Json(ApiResponse { data: settings }))
}

async fn update_project_ai_approval(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<ProjectAiApprovalInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state
        .update_project_ai_approval_settings(&id, input)
        .await
        .map_err(|error| (StatusCode::NOT_FOUND, error))?;
    Ok(Json(ApiResponse { data: settings }))
}

async fn list_sessions(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    Json(ApiResponse {
        data: {
            let hidden = crate::workspace_agent::session_management::hidden_sessions(&state).await;
            state
                .list_sessions()
                .await
                .into_iter()
                .filter(|session| !hidden.contains(&session.id))
                .collect::<Vec<_>>()
        },
    })
    .into_response()
}

async fn list_projects(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    Json(ApiResponse {
        data: state.list_projects().await,
    })
    .into_response()
}

#[derive(Deserialize)]
struct CreateSessionRequest {
    #[serde(flatten)]
    input: CreateSessionInput,
    runtime_plugin_id: Option<String>,
}

async fn create_session(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<CreateSessionRequest>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let session = state
        .create_user_session_with_runtime(input.input, input.runtime_plugin_id.as_deref())
        .await
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?;
    Ok((StatusCode::CREATED, Json(ApiResponse { data: session })))
}

async fn fork_codex_session(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let session = state
        .fork_codex_session(&id)
        .await
        .map_err(domain_store_api_error)?;
    Ok((StatusCode::CREATED, Json(ApiResponse { data: session })))
}

async fn create_project(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<CreateProjectInput>,
) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    let project = state.create_project(input).await;
    (StatusCode::CREATED, Json(ApiResponse { data: project })).into_response()
}

async fn register_push_device(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<RegisterPushDeviceInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let client_id = read_client_id(&headers)?;
    let device = state.register_push_device(client_id, input).await;
    Ok((StatusCode::CREATED, Json(ApiResponse { data: device })))
}

async fn list_project_sessions(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<Vec<crate::models::SessionSummary>>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    let mut sessions = state.list_project_sessions(&id).await.ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        message: "project not found".to_string(),
    })?;
    let hidden = crate::workspace_agent::session_management::hidden_sessions(&state).await;
    sessions.retain(|session| !hidden.contains(&session.id));
    Ok(Json(ApiResponse { data: sessions }))
}

async fn get_session(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<crate::models::SessionDetail>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    if crate::workspace_agent::session_management::is_deleted(&state, &id).await {
        return Err((StatusCode::NOT_FOUND, "Session no longer exists".into()).into());
    }
    let session = state.get_session(&id).await.ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        message: "session not found".to_string(),
    })?;
    Ok(Json(ApiResponse { data: session }))
}

async fn get_session_information(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<crate::session_information::SessionInformation>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    if crate::workspace_agent::session_management::is_deleted(&state, &id).await {
        return Err((StatusCode::NOT_FOUND, "Session no longer exists".into()).into());
    }
    let data = state.session_information(&id).await.ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        message: "session not found".into(),
    })?;
    Ok(Json(ApiResponse { data }))
}

async fn trigger_client_message(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<TriggerClientMessageInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let result = state
        .trigger_client_message(input)
        .await
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?;

    Ok((StatusCode::CREATED, Json(ApiResponse { data: result })))
}

async fn list_messages(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<MessageListQuery>,
) -> Result<Json<ApiResponse<MessageListPage>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    if crate::workspace_agent::session_management::is_deleted(&state, &id).await {
        return Err((StatusCode::NOT_FOUND, "Session no longer exists".into()).into());
    }
    let messages = state.list_messages(&id).await.ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        message: "session not found".to_string(),
    })?;
    let page = paginate_messages(messages, query)?;
    Ok(Json(ApiResponse { data: page }))
}

fn paginate_messages(
    messages: Vec<crate::models::ChatMessage>,
    query: MessageListQuery,
) -> Result<MessageListPage, ApiError> {
    if query.before_id.is_some() && query.after_id.is_some() {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: "before_id and after_id cannot be used together".to_string(),
        });
    }

    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let mut start = 0usize;
    let mut end = messages.len();

    let uses_after_cursor = query.after_id.is_some();

    if let Some(before_id) = query.before_id {
        let cursor_index = messages
            .iter()
            .position(|message| message.id == before_id)
            .ok_or(ApiError {
                status: StatusCode::BAD_REQUEST,
                message: format!("unknown before_id: {before_id}"),
            })?;
        end = message_unit_start(&messages, cursor_index);
    }

    if let Some(after_id) = query.after_id {
        let cursor_index = messages
            .iter()
            .position(|message| message.id == after_id)
            .ok_or(ApiError {
                status: StatusCode::BAD_REQUEST,
                message: format!("unknown after_id: {after_id}"),
            })?;
        start = message_unit_end(&messages, cursor_index, end);
    }

    if start > end {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: "after_id must refer to a message before before_id".to_string(),
        });
    }

    let (skip, take_len, has_more) = if uses_after_cursor {
        let take_end = forward_message_window_end(&messages, start, end, limit);
        (start, take_end.saturating_sub(start), take_end < end)
    } else {
        let (skip, take_end) = trailing_message_window_bounds(&messages, start, end, limit);
        (skip, take_end.saturating_sub(skip), skip > start)
    };

    let page_messages = messages
        .into_iter()
        .skip(skip)
        .take(take_len)
        .collect::<Vec<_>>();
    let next_cursor = if has_more && uses_after_cursor {
        page_messages.last().map(|message| message.id.clone())
    } else if has_more {
        page_messages.first().map(|message| message.id.clone())
    } else {
        None
    };

    Ok(MessageListPage {
        messages: page_messages,
        has_more,
        next_cursor,
    })
}

fn is_user_message(message: &crate::models::ChatMessage) -> bool {
    matches!(message.role, crate::models::MessageRole::User)
}

fn message_unit_start(messages: &[crate::models::ChatMessage], index: usize) -> usize {
    if is_user_message(&messages[index]) {
        return index;
    }

    let mut start = index;
    while start > 0 && !is_user_message(&messages[start - 1]) {
        start -= 1;
    }
    start
}

fn message_unit_end(
    messages: &[crate::models::ChatMessage],
    index: usize,
    max_end: usize,
) -> usize {
    if is_user_message(&messages[index]) {
        return index + 1;
    }

    let mut end = index + 1;
    while end < max_end && !is_user_message(&messages[end]) {
        end += 1;
    }
    end
}

fn previous_message_unit_start(
    messages: &[crate::models::ChatMessage],
    start: usize,
    before: usize,
) -> usize {
    let mut unit_start = before - 1;
    if is_user_message(&messages[unit_start]) {
        return unit_start;
    }
    while unit_start > start && !is_user_message(&messages[unit_start - 1]) {
        unit_start -= 1;
    }
    unit_start
}

fn trailing_message_window_bounds(
    messages: &[crate::models::ChatMessage],
    start: usize,
    end: usize,
    limit: usize,
) -> (usize, usize) {
    let mut counted = 0usize;
    let mut window_start = end;
    while window_start > start && counted < limit {
        window_start = previous_message_unit_start(messages, start, window_start);
        counted += 1;
    }
    (window_start, end)
}

fn forward_message_window_end(
    messages: &[crate::models::ChatMessage],
    start: usize,
    end: usize,
    limit: usize,
) -> usize {
    let mut counted = 0usize;
    let mut window_end = start;
    while window_end < end && counted < limit {
        if is_user_message(&messages[window_end]) {
            window_end += 1;
        } else {
            while window_end < end && !is_user_message(&messages[window_end]) {
                window_end += 1;
            }
        }
        counted += 1;
    }
    window_end
}

async fn send_message(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<SendMessageInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let approval_language = preferred_language(&headers);
    let (user_message, pending_reply) = state
        .send_message_with_approval_language(&id, input, approval_language)
        .await
        .map_err(|err| ApiError {
            status: StatusCode::NOT_FOUND,
            message: err,
        })?;

    Ok((
        StatusCode::CREATED,
        Json(ApiResponse {
            data: serde_json::json!({
                "user_message": user_message,
                "reply": pending_reply,
            }),
        }),
    ))
}

async fn summarize_reply(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<SummarizeReplyInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let text = state
        .summarize_reply(&id, input.content)
        .await
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?;

    Ok((
        StatusCode::OK,
        Json(ApiResponse {
            data: ReplySummary { text },
        }),
    ))
}

async fn update_session(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<UpdateSessionInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    if let Some(profile_id) = input.profile_id {
        state
            .update_session_profile(&id, &profile_id)
            .await
            .map_err(|message| ApiError {
                status: StatusCode::BAD_REQUEST,
                message,
            })?;
    }
    let mut session = state
        .update_session_settings(&id, input.provider_id, input.reasoning_effort, input.model)
        .await
        .map_err(|err| ApiError {
            status: StatusCode::NOT_FOUND,
            message: err,
        })?;
    if let Some(mode) = input.approval_mode {
        session = state
            .update_session_approval_mode(&id, mode)
            .await
            .map_err(|message| ApiError {
                status: StatusCode::BAD_REQUEST,
                message,
            })?;
    }
    Ok(Json(ApiResponse { data: session }))
}

async fn mark_session_read(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<MarkSessionReadInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let session = state
        .mark_session_read(&id, &input.last_message_id)
        .await
        .map_err(|error| match error {
            MarkSessionReadError::NotFound(message) => ApiError {
                status: StatusCode::NOT_FOUND,
                message,
            },
            MarkSessionReadError::Persistence(message) => ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message,
            },
        })?;
    Ok(Json(ApiResponse { data: session }))
}

// Once accepted, cancellation must release the provider writer even when the
// HTTP client disconnects during the provider's interruption grace period.
async fn cancel_requested_turn(
    state: Arc<AppState>,
    session_id: String,
    turn_id: Option<String>,
) -> Result<bool, String> {
    tokio::spawn(async move {
        state
            .cancel_turn_if_current(&session_id, turn_id.as_deref())
            .await
    })
    .await
    .map_err(|error| error.to_string())?
}

async fn cancel_session_reply(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let cancelled = cancel_requested_turn(state, id, None)
        .await
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?;
    Ok(Json(ApiResponse {
        data: CancelSessionReplyResult { cancelled },
    }))
}

async fn check_session_execution(
    Path((id, turn_id)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let requested = state
        .request_execution_check(&id, &turn_id)
        .await
        .map_err(|error| (StatusCode::CONFLICT, error))?;
    Ok((
        StatusCode::ACCEPTED,
        Json(ApiResponse {
            data: serde_json::json!({ "requested": requested }),
        }),
    ))
}

async fn recover_domain_turn(
    Path((id, turn_id)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(command): Json<CreateTurnCommand>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    // A retry of an accepted command must not interrupt its replacement turn.
    let snapshot = state
        .domain_session_state(&id)
        .await
        .map_err(|error| (StatusCode::CONFLICT, error))?;
    let already_created = snapshot
        .as_ref()
        .is_some_and(|snapshot| snapshot.turns.iter().any(|turn| turn.id == command.turn_id));
    if !already_created {
        cancel_requested_turn(Arc::clone(&state), id.clone(), Some(turn_id))
            .await
            .map_err(|error| (StatusCode::CONFLICT, error))?;
    }
    create_domain_turn(Path(id), headers, State(state), Json(command)).await
}

async fn cancel_domain_turn(
    Path((id, turn_id)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let cancelled = cancel_requested_turn(state, id, Some(turn_id))
        .await
        .map_err(|error| (StatusCode::CONFLICT, error))?;
    Ok(Json(ApiResponse {
        data: CancelSessionReplyResult { cancelled },
    }))
}

async fn list_agents(headers: HeaderMap, State(state): State<Arc<AppState>>) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    let mut agents = vec![
        agent_summary(&state, AgentKind::Codex).await,
        agent_summary(&state, AgentKind::ClaudeCode).await,
        agent_summary(&state, AgentKind::OpenCode).await,
        agent_summary(&state, AgentKind::Acp).await,
        agent_summary(&state, AgentKind::Pi).await,
    ];
    agents.extend(crate::agent_runtime_plugins::additional_agents(
        &state.bridge_settings().await,
    ));
    Json(ApiResponse { data: agents }).into_response()
}

async fn list_agent_commands(
    headers: HeaderMap,
    Query(query): Query<AgentCommandsQuery>,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<Vec<AgentCommandsSummary>>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let session = match query.session_id.as_deref() {
        Some(id) => state.find_session(id).await,
        None => None,
    };
    let (project_id, agent) = match session.as_ref() {
        Some(session) => (Some(session.project_id.as_str()), Some(session.agent)),
        None if query.session_id.is_none() => (query.project_id.as_deref(), query.agent),
        None => (None, None),
    };
    let project = match project_id {
        Some(id) => state.find_project(id).await,
        None => None,
    };
    let kinds = [
        AgentKind::Codex,
        AgentKind::ClaudeCode,
        AgentKind::OpenCode,
        AgentKind::Acp,
        AgentKind::Pi,
    ];
    let commands = futures_util::future::try_join_all(kinds.into_iter().map(|kind| {
        let project = project.as_ref();
        let session = session.as_ref();
        let resources = &state.agent_resources;
        let state = &state;
        let requested_runtime = query.runtime_plugin_id.as_deref();
        async move {
            let mut summary = agent_commands_summary(kind);
            let Some(project) = project.filter(|_| agent.is_none_or(|agent| agent == kind)) else {
                return Ok(summary);
            };
            let policy = match session {
                Some(session) => resources.for_session(session).await,
                None => resources.for_project(kind, &project.id).await,
            }
            .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
            if policy.skills == crate::agent_resources::Selection::Off {
                return Ok(summary);
            }
            let profile_id = session.and_then(|session| session.profile_id.as_deref());
            let runtime = if session.is_none()
                && let Some(id) = requested_runtime
            {
                crate::agent_runtime_plugins::launch_for_plugin(
                    &state.bridge_settings().await,
                    id,
                    kind,
                )
                .map(Some)
            } else {
                state
                    .native_agent_launch_for_session(
                        kind,
                        session.map(|session| session.id.as_str()),
                    )
                    .await
            };
            let runtime = match runtime {
                Ok(runtime) => runtime,
                Err(_) => return Ok(summary),
            };
            if let Ok(skills) = adapter::list_agent_skills(
                StdPath::new(&project.root_path),
                kind,
                profile_id,
                runtime.as_ref(),
            )
            .await
            {
                let mut names = std::collections::HashSet::new();
                let allowed = skills
                    .into_iter()
                    .filter(|skill| policy.skills.allows(&skill.name));
                summary.commands.extend(allowed.filter_map(|skill| {
                    let name = format!("${}", skill.name);
                    names.insert(name.clone()).then_some(AgentCommandSummary {
                        name,
                        args_hint: None,
                        description: skill.description,
                        forwarding: if kind == AgentKind::Codex {
                            AgentCommandForwarding::Native
                        } else {
                            AgentCommandForwarding::Bridge
                        },
                    })
                }));
            }
            Ok::<_, ApiError>(summary)
        }
    }))
    .await?;
    Ok(Json(ApiResponse { data: commands }))
}

async fn get_acp_agent_diagnostic(
    headers: HeaderMap,
    Query(query): Query<AcpDiagnosticQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    let _refresh = query.refresh;
    let settings = state.agent_runtime_settings().await;
    if query.all && query.provider_id.is_some() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse {
                data: serde_json::json!({
                    "error": "query parameters `all=true` and `provider_id` cannot be used together"
                }),
            }),
        )
            .into_response();
    }
    let default_selected_provider_id = settings
        .acp_servers
        .iter()
        .filter(|server| server.enabled)
        .min_by_key(|server| server.priority)
        .map(|server| server.id.clone());
    if let Some(provider_id) = query
        .provider_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        && !settings
            .acp_servers
            .iter()
            .any(|server| server.id == provider_id)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse {
                data: serde_json::json!({
                    "error": format!(
                        "configured ACP server `{provider_id}` was not found in settings"
                    )
                }),
            }),
        )
            .into_response();
    }
    let probed_at = chrono::Utc::now().to_rfc3339();
    if query.all && query.provider_id.is_none() {
        let provider_ids = settings
            .acp_servers
            .iter()
            .map(|server| server.id.clone())
            .collect::<Vec<_>>();
        let mut items = Vec::with_capacity(provider_ids.len());
        for provider_id in provider_ids {
            let is_default_selected = default_selected_provider_id
                .as_deref()
                .map(|selected| selected == provider_id)
                .unwrap_or(false);
            let summary =
                adapter::summarize_acp_agent_for_provider(&settings, Some(provider_id.as_str()))
                    .await;
            let probe = if query.probe {
                adapter::probe_acp_handshake_for_provider(&settings, Some(provider_id.as_str()))
                    .await
            } else {
                None
            };
            items.push(acp_diagnostic_response_from_summary(
                summary,
                Some(provider_id),
                is_default_selected,
                probed_at.clone(),
                probe,
            ));
        }
        return Json(ApiResponse { data: items }).into_response();
    }

    let summary =
        adapter::summarize_acp_agent_for_provider(&settings, query.provider_id.as_deref()).await;
    Json(ApiResponse {
        data: acp_diagnostic_response_from_summary(
            summary,
            query.provider_id.clone(),
            query
                .provider_id
                .as_deref()
                .map(|provider_id| {
                    default_selected_provider_id
                        .as_deref()
                        .map(|selected| selected == provider_id)
                        .unwrap_or(false)
                })
                .unwrap_or(true),
            probed_at,
            if query.probe {
                adapter::probe_acp_handshake_for_provider(&settings, query.provider_id.as_deref())
                    .await
            } else {
                None
            },
        ),
    })
    .into_response()
}

fn acp_diagnostic_response_from_summary(
    summary: adapter::AcpAgentStatus,
    provider_id: Option<String>,
    is_default_selected: bool,
    probed_at: String,
    handshake_probe: Option<AcpHandshakeProbe>,
) -> AcpAgentDiagnosticResponse {
    let resolved_provider_id = provider_id.or_else(|| {
        summary
            .diagnostic
            .as_ref()
            .map(|diagnostic| diagnostic.configured_server_id.clone())
    });
    let readiness = if !summary.installed {
        AgentReadiness::NotInstalled
    } else if summary.readiness_message.is_some() {
        AgentReadiness::AttentionRequired
    } else {
        AgentReadiness::Ready
    };
    AcpAgentDiagnosticResponse {
        provider_id: resolved_provider_id,
        is_default_selected,
        installed: summary.installed,
        installed_path: summary.installed_path,
        readiness,
        readiness_message: summary.readiness_message,
        source: "live_probe".to_string(),
        probed_at,
        handshake_probe,
        diagnostic: summary.diagnostic,
    }
}

async fn install_agent_handler(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<AgentInstallInput>,
) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    let result =
        crate::agent_runtime_plugins::install_from_agent_catalog(&state, input.agent).await;
    Json(ApiResponse { data: result }).into_response()
}

async fn agent_summary(state: &Arc<AppState>, kind: AgentKind) -> AgentSummary {
    let settings = state.agent_runtime_settings().await;
    let (id, label, aliases, selectable, default_selected, compatible_formats, binary_name) =
        agent_descriptor(kind);
    let selectable = selectable
        && (crate::agent_runtime_plugins::native_enabled(&settings, kind)
            || kind == AgentKind::Acp && settings.acp_servers.iter().any(|server| server.enabled));
    if matches!(kind, AgentKind::Custom) {
        return AgentSummary {
            kind,
            id: id.to_string(),
            label: label.to_string(),
            aliases: aliases.into_iter().map(ToString::to_string).collect(),
            selectable,
            default_selected,
            compatible_formats,
            installed: false,
            installed_path: None,
            readiness: AgentReadiness::NotInstalled,
            readiness_message: None,
            acp_diagnostic: None,
            install_hint: "Custom agent does not support auto-install".to_string(),
        };
    }
    let (installed, installed_path, readiness_message, acp_diagnostic) =
        if matches!(kind, AgentKind::Acp) {
            let summary = adapter::summarize_acp_agent(&settings).await;
            (
                summary.installed,
                summary.installed_path,
                summary.readiness_message,
                summary.diagnostic,
            )
        } else if matches!(kind, AgentKind::Pi) {
            let status = crate::agent_runtime_plugins::native_runtime_status(&settings, kind);
            (
                status.installed,
                status
                    .installed_path
                    .map(|path| path.to_string_lossy().into_owned()),
                adapter::agent_readiness_message(kind).await,
                None,
            )
        } else {
            let installed_path = if matches!(
                kind,
                AgentKind::Codex | AgentKind::ClaudeCode | AgentKind::OpenCode
            ) {
                let status = crate::agent_runtime_plugins::native_runtime_status(&settings, kind);
                (status.installed, status.installed_path)
            } else {
                let installed_path = adapter::find_executable_in_path(binary_name);
                (installed_path.is_some(), installed_path)
            };
            let readiness_message = adapter::agent_readiness_message(kind).await;
            (
                installed_path.0,
                installed_path.1.map(|p| p.display().to_string()),
                readiness_message,
                None,
            )
        };
    let readiness = if !installed {
        AgentReadiness::NotInstalled
    } else if readiness_message.is_some() {
        AgentReadiness::AttentionRequired
    } else {
        AgentReadiness::Ready
    };
    AgentSummary {
        kind,
        id: id.to_string(),
        label: label.to_string(),
        aliases: aliases.into_iter().map(ToString::to_string).collect(),
        selectable,
        default_selected,
        compatible_formats,
        installed,
        installed_path,
        readiness,
        readiness_message,
        acp_diagnostic,
        install_hint: adapter::manual_install_hint(kind),
    }
}

fn agent_descriptor(
    kind: AgentKind,
) -> (
    &'static str,
    &'static str,
    Vec<&'static str>,
    bool,
    bool,
    Vec<crate::models::ApiFormat>,
    &'static str,
) {
    match kind {
        AgentKind::Codex => (
            "codex",
            "Codex",
            vec!["codex"],
            true,
            true,
            vec![crate::models::ApiFormat::Codex],
            "codex",
        ),
        AgentKind::ClaudeCode => (
            "claude_code",
            "Claude Code",
            vec!["claude_code", "claudecode"],
            true,
            false,
            vec![crate::models::ApiFormat::AnthropicMessages],
            "claude",
        ),
        AgentKind::OpenCode => (
            "open_code",
            "OpenCode",
            vec!["open_code"],
            true,
            false,
            vec![
                crate::models::ApiFormat::OpenAiCompatible,
                crate::models::ApiFormat::AnthropicMessages,
                crate::models::ApiFormat::Codex,
            ],
            "opencode",
        ),
        AgentKind::Acp => (
            "acp",
            "ACP",
            vec!["acp"],
            true,
            false,
            vec![crate::models::ApiFormat::Acp],
            "",
        ),
        AgentKind::Pi => (
            "pi",
            "Pi Agent（内置）",
            vec!["pi", "pi_agent_rust"],
            true,
            false,
            vec![
                crate::models::ApiFormat::OpenAiCompatible,
                crate::models::ApiFormat::AnthropicMessages,
                crate::models::ApiFormat::Codex,
            ],
            "pi",
        ),
        AgentKind::Custom => (
            "custom",
            "Agent",
            Vec::new(),
            false,
            false,
            vec![crate::models::ApiFormat::OpenAiCompatible],
            "",
        ),
    }
}

fn agent_commands_summary(kind: AgentKind) -> AgentCommandsSummary {
    let commands = match kind {
        AgentKind::Codex => vec![
            AgentCommandSummary {
                name: "/compact".to_string(),
                args_hint: None,
                description: "Compact current thread context".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/review".to_string(),
                args_hint: Some("[instructions]".to_string()),
                description: "Review uncommitted changes or run a custom review".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/rename".to_string(),
                args_hint: Some("<title>".to_string()),
                description: "Rename current session".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/goal".to_string(),
                args_hint: Some("<objective>".to_string()),
                description: "Set and run a goal with automatic continuation".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/clear-goal".to_string(),
                args_hint: None,
                description: "Clear the current thread goal".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/model".to_string(),
                args_hint: Some("<model-id>".to_string()),
                description: "Switch the active model for this thread".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
        ],
        AgentKind::ClaudeCode => vec![
            AgentCommandSummary {
                name: "/clear".to_string(),
                args_hint: None,
                description: "Clear the current Claude session context".to_string(),
                forwarding: AgentCommandForwarding::Wrapped,
            },
            AgentCommandSummary {
                name: "/skill-creator".to_string(),
                args_hint: Some("<task>".to_string()),
                description: "Invoke the Claude skill creator slash command".to_string(),
                forwarding: AgentCommandForwarding::Wrapped,
            },
        ],
        AgentKind::OpenCode => vec![
            AgentCommandSummary {
                name: "/clear".to_string(),
                args_hint: None,
                description: "Clear the current OpenCode session context".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/compact".to_string(),
                args_hint: None,
                description: "Compact the current OpenCode session context".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/undo".to_string(),
                args_hint: None,
                description: "Undo the last OpenCode edit".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/redo".to_string(),
                args_hint: None,
                description: "Redo the last undone OpenCode edit".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/init".to_string(),
                args_hint: None,
                description: "Initialize an AGENTS.md file for the current project".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/share".to_string(),
                args_hint: None,
                description: "Share the current OpenCode session".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/unshare".to_string(),
                args_hint: None,
                description: "Stop sharing the current OpenCode session".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/model".to_string(),
                args_hint: Some("<provider/model>".to_string()),
                description: "Switch the active model for this session".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/rename".to_string(),
                args_hint: Some("<title>".to_string()),
                description: "Rename current session".to_string(),
                forwarding: AgentCommandForwarding::Bridge,
            },
        ],
        AgentKind::Pi => vec![
            AgentCommandSummary {
                name: "/compact".to_string(),
                args_hint: None,
                description: "Compact the Pi Agent session context".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/model".to_string(),
                args_hint: Some("<provider> <model-id>".to_string()),
                description: "Switch the active Pi Agent model".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
            AgentCommandSummary {
                name: "/name".to_string(),
                args_hint: Some("<session-name>".to_string()),
                description: "Set the Pi Agent session name".to_string(),
                forwarding: AgentCommandForwarding::Native,
            },
        ],
        AgentKind::Acp | AgentKind::Custom => Vec::new(),
    };
    AgentCommandsSummary { kind, commands }
}

async fn resolve_approval(
    Path((id, request_id)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<ApprovalDecisionInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    state
        .submit_approval(&id, &request_id, input.choice)
        .await
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?;

    Ok(StatusCode::NO_CONTENT)
}

async fn resolve_pi_extension_ui(
    Path((id, request_id)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(input): Json<PiExtensionUiResponseInput>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    state
        .resolve_pi_extension_ui(&id, &request_id, input)
        .await
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_pending_pi_extension_ui(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    if state.get_session(&id).await.is_none() {
        return Err(ApiError {
            status: StatusCode::NOT_FOUND,
            message: "session not found".to_string(),
        });
    }
    Ok(Json(ApiResponse {
        data: state.pending_pi_extension_ui(&id).await,
    }))
}

async fn list_pi_extension_commands(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let detail = state.get_session(&id).await.ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        message: "session not found".to_string(),
    })?;
    if detail.session.agent != AgentKind::Pi {
        return Ok(Json(ApiResponse { data: Vec::new() }));
    }
    let mut commands = state.pi_extension_commands(&id);
    if commands.is_empty() {
        commands = state
            .pi_plugins
            .declared_commands(&detail.session.project_id)
            .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?
            .into_iter()
            .map(|command| PiExtensionCommand {
                name: command.name,
                description: None,
                source: Some(command.source),
            })
            .collect();
        state.publish_pi_extension_commands(&id, commands.clone());
    }
    Ok(Json(ApiResponse { data: commands }))
}

fn guard_session_stream<T>(
    events: impl Stream<Item = T>,
    headers: HeaderMap,
    state: Arc<AppState>,
) -> impl Stream<Item = T> {
    let auth = Arc::new((headers, state));
    let idle_auth = Arc::clone(&auth);
    events
        .take_while(move |_| {
            let auth = Arc::clone(&auth);
            async move { authorize_request(&auth.0, &auth.1).await.is_ok() }
        })
        .take_until(async move {
            tokio::select! {
                _ = idle_auth.1.session_streams_closing() => {}
                _ = async {
                    loop {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        if authorize_request(&idle_auth.0, &idle_auth.1).await.is_err() {
                            break;
                        }
                    }
                } => {}
            }
        })
}

async fn session_events(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok());
    let subscription = state.subscribe_with_replay(last_event_id);
    let detail = state.get_session(&id).await.ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        message: "session not found".to_string(),
    })?;

    let replay_session_id = id.clone();
    let initial_stream = match last_event_id {
        Some(_) => match subscription.replay {
            EventReplay::Events(events) => stream::iter(
                events
                    .into_iter()
                    .filter(move |event| event_belongs_to_session(&event.event, &replay_session_id))
                    .filter_map(|event| sse_event_for_session_event(&event)),
            )
            .boxed(),
            EventReplay::SyncRequired => stream::once(async { sync_required_event() }).boxed(),
        },
        None => {
            let initial_event = SessionEvent::SessionSnapshot(detail.session);
            let high_watermark = subscription.high_watermark;
            stream::once(
                async move { sse_event_for_initial_snapshot(&initial_event, high_watermark) },
            )
            .boxed()
        }
    };

    let high_watermark = subscription.high_watermark;
    let broadcast_stream = BroadcastStream::new(subscription.receiver).filter_map(move |item| {
        let session_id = id.clone();
        async move {
            match item {
                Ok(event)
                    if event.id > high_watermark
                        && event_belongs_to_session(&event.event, &session_id) =>
                {
                    sse_event_for_session_event(&event)
                }
                Err(_) => Some(sync_required_event()),
                _ => None,
            }
        }
    });
    let stream = initial_stream.chain(broadcast_stream);

    Ok(
        Sse::new(guard_session_stream(stream, headers, state)).keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keep-alive"),
        ),
    )
}

async fn all_session_events(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok());
    let subscription = state.subscribe_with_replay(last_event_id);
    let initial_stream = match last_event_id {
        Some(_) => match subscription.replay {
            EventReplay::Events(events) => stream::iter(events.into_iter().filter_map(|event| {
                global_session_event(&event.event)
                    .then(|| sse_event_for_session_event(&event))
                    .flatten()
            }))
            .boxed(),
            EventReplay::SyncRequired => stream::once(async { sync_required_event() }).boxed(),
        },
        None => stream::once(async { sync_required_event() }).boxed(),
    };
    let high_watermark = subscription.high_watermark;
    let broadcast_stream =
        BroadcastStream::new(subscription.receiver).filter_map(move |item| async move {
            match item {
                Ok(event) if event.id > high_watermark && global_session_event(&event.event) => {
                    sse_event_for_session_event(&event)
                }
                Err(_) => Some(sync_required_event()),
                _ => None,
            }
        });
    Ok(Sse::new(guard_session_stream(
        initial_stream.chain(broadcast_stream),
        headers,
        state,
    ))
    .keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    ))
}

async fn domain_session_state(
    Path(id): Path<String>,
    Query(query): Query<DomainStateQuery>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request_status(&headers, &state).await?;
    let ag_ui = uses_ag_ui(query.format.as_deref())?;
    if crate::workspace_agent::session_management::is_deleted(&state, &id).await {
        return Err((StatusCode::NOT_FOUND, "Session no longer exists".into()).into());
    }
    let limit = query.limit.clamp(1, 200);
    let mut snapshot = state
        .domain_session_state_page(&id, Some((query.before_sequence, limit + 1)))
        .await
        .map_err(|message| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message,
        })?
        .ok_or(ApiError {
            status: StatusCode::NOT_FOUND,
            message: "session not found".to_string(),
        })?;
    if let Some(before) = query.before_sequence {
        snapshot.turns.retain(|turn| turn.sequence < before);
    }
    let has_more = snapshot.turns.len() > limit;
    if has_more {
        let keep_from = snapshot.turns.len() - limit;
        snapshot.turns.drain(0..keep_from);
    }
    let next_before_sequence = has_more.then(|| snapshot.turns[0].sequence);
    let ag_ui_cursor = snapshot
        .ag_ui_cursor
        .as_ref()
        .expect("persisted cursor")
        .to_string();
    let cursor = if ag_ui {
        serde_json::json!(ag_ui_cursor)
    } else {
        serde_json::json!(snapshot.cursor)
    };
    let mut data = serde_json::json!({
        "session": snapshot.session,
        "turns": snapshot.turns,
        "cursor": cursor,
        "ag_ui_cursor": ag_ui_cursor,
        "queued": snapshot.queued,
        "has_more_turns": has_more,
        "next_before_sequence": next_before_sequence,
        "capabilities": {
            "durable_commands": true,
            "ag_ui_events_v1": true,
            "durable_steer": snapshot.session.agent == AgentKind::Codex,
            "durable_cancel": snapshot.session.agent == AgentKind::Codex,
            "durable_approval": snapshot.session.agent == AgentKind::Codex,
            "durable_answer": snapshot.session.agent == AgentKind::Codex,
            "codex_fork": snapshot.session.agent == AgentKind::Codex,
        },
    });
    if ag_ui {
        data["format"] = serde_json::json!(crate::session_ag_ui::FORMAT);
    }
    Ok(Json(ApiResponse { data }))
}

fn uses_ag_ui(format: Option<&str>) -> Result<bool, ApiError> {
    match format {
        None => Ok(false),
        Some(crate::session_ag_ui::FORMAT) => Ok(true),
        Some(_) => Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: "unknown session event format".into(),
        }),
    }
}

async fn list_domain_sessions(
    Query(query): Query<DomainSessionListQuery>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request_status(&headers, &state).await?;
    let project_id = query
        .project_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let profile_id = query
        .profile_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut sessions = state
        .list_codex_session_summaries(project_id)
        .await
        .map_err(|message| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message,
        })?;
    if let Some(profile_id) = profile_id {
        sessions.retain(|session| session.profile_id.as_deref() == Some(profile_id));
    }
    let hidden = crate::workspace_agent::session_management::hidden_sessions(&state).await;
    sessions.retain(|session| !hidden.contains(&session.id));
    #[derive(serde::Serialize)]
    struct ListedSession {
        #[serde(flatten)]
        session: crate::models::SessionSummary,
        app_created: bool,
    }
    let created = state.app_created_sessions().map_err(|message| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message,
    })?;
    let data: Vec<_> = sessions
        .into_iter()
        .map(|session| {
            let app_created = created.contains(&session.id)
                || session
                    .runtime_session_ref
                    .as_ref()
                    .is_some_and(|reference| reference != &session.id);
            ListedSession {
                session,
                app_created,
            }
        })
        .collect();
    Ok(Json(
        serde_json::json!({"data":data,"hidden_session_ids":hidden}),
    ))
}

async fn list_codex_profiles(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<Vec<ProfileSummary>>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    Ok(Json(ApiResponse {
        data: state.codex_profile_summaries(),
    }))
}

async fn all_domain_session_events(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    authorize_request_status(&headers, &state).await?;
    let receiver = state.subscribe_domain_events();
    let legacy_receiver = state.subscribe_with_replay(None).receiver;
    let initial = stream::once(async {
        domain_sse_event(crate::session_domain::SessionDomainEvent {
            event_id: 0,
            session_id: String::new(),
            session_version: 0,
            turn_id: None,
            event_type: "stream.reset_required".to_string(),
            entity_id: None,
            entity_revision: None,
            payload: serde_json::json!({}),
            created_at: chrono::Utc::now(),
        })
        .expect("reset event serializes")
    });
    let live = BroadcastStream::new(receiver).filter_map(|item| async move {
        let event = match item {
            Ok(event) => event,
            Err(_) => crate::session_domain::SessionDomainEvent {
                event_id: 0,
                session_id: String::new(),
                session_version: 0,
                turn_id: None,
                event_type: "stream.reset_required".to_string(),
                entity_id: None,
                entity_revision: None,
                payload: serde_json::json!({}),
                created_at: chrono::Utc::now(),
            },
        };
        domain_sse_event(event)
    });
    let input_requests = BroadcastStream::new(legacy_receiver).filter_map(|item| async move {
        let SessionEvent::PiExtensionUiRequested(event) = item.ok()?.event else {
            return None;
        };
        if !event.request.needs_user_input() {
            return None;
        }
        let payload = serde_json::json!({
            "event_type": "session.input_requested",
            "session_id": event.session_id,
            "request_id": event.request.request_id,
        });
        Some(Ok(Event::default()
            .event("session.input_requested")
            .data(payload.to_string())))
    });
    let live = stream::select(live, input_requests);
    let native_titles = stream::unfold(Arc::clone(&state), |state| async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        if let Err(error) = state.poll_native_title_catalog().await {
            eprintln!("native session titles sync failed: {error}");
        }
        Some((None::<Result<Event, Infallible>>, state))
    })
    .filter_map(|event| async move { event });
    let events = stream::select(initial.chain(live), native_titles);
    Ok(
        Sse::new(guard_session_stream(events, headers, state)).keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keep-alive"),
        ),
    )
}

async fn mark_domain_session_read(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    state
        .mark_domain_session_read(&id)
        .await
        .map_err(|message| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message,
        })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn steer_domain_turn(
    Path((id, turn_id)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(request): Json<SteerTurnRequest>,
) -> Result<impl IntoResponse, SessionCommandError> {
    authorize_request(&headers, &state).await?;
    let legacy_root = uploads_dir();
    let claims = UploadClaims {
        uploader: read_client_id(&headers)?,
        tokens: &request.upload_claims,
        require_verified: !request.upload_claims.is_empty(),
        legacy_root: &legacy_root,
    };
    let result = state
        .steer_domain_turn_with_uploads(&id, &turn_id, &request.command, Some(&claims))
        .await
        .map_err(SessionCommandError::from)?
        .ok_or_else(|| ApiError {
            status: StatusCode::NOT_IMPLEMENTED,
            message: "This runtime cannot accept input during an active turn".into(),
        })?;
    Ok((StatusCode::ACCEPTED, Json(ApiResponse { data: result })))
}

#[derive(Deserialize)]
struct SteerTurnRequest {
    #[serde(default)]
    upload_claims: HashMap<String, String>,
    #[serde(flatten)]
    command: SteerTurnCommand,
}

#[derive(serde::Deserialize)]
#[serde(tag = "type", content = "payload", rename_all = "snake_case")]
enum SessionCommandPayload {
    Start(SessionCommandTurn),
    Enqueue(SessionCommandTurn),
    Steer(SessionCommandSteer),
    Cancel {
        turn_id: String,
    },
    Decide {
        turn_id: String,
        request_id: String,
        choice: crate::models::ApprovalChoice,
    },
    Answer {
        turn_id: String,
        request_id: String,
        response: PiExtensionUiResponseInput,
    },
    Withdraw {
        queue_id: String,
    },
    RetryReply {
        failed_turn_id: String,
    },
}

#[derive(Deserialize)]
struct SessionCommandSteer {
    turn_id: String,
    #[serde(alias = "user_message_id")]
    message_id: String,
    content: String,
    body_parts: Option<Vec<crate::session_domain::BodyPart>>,
    #[serde(default)]
    attachments: Vec<crate::session_domain::Attachment>,
    system_prompt: Option<String>,
}

#[derive(serde::Deserialize)]
struct SessionCommandTurn {
    turn_id: Option<String>,
    #[serde(alias = "message_id")]
    user_message_id: String,
    content: String,
    #[serde(default)]
    body_parts: Option<Vec<crate::session_domain::BodyPart>>,
    #[serde(default)]
    attachments: Vec<crate::session_domain::Attachment>,
    #[serde(default = "plain_session_input")]
    input_mode: crate::models::InputMode,
    system_prompt: Option<String>,
    expected_session_version: Option<i64>,
    provider_id: Option<String>,
    reasoning_effort: Option<crate::models::ReasoningEffort>,
    model: Option<String>,
}

fn plain_session_input() -> crate::models::InputMode {
    crate::models::InputMode::Text
}

impl SessionCommandTurn {
    fn into_command(self, command_id: String) -> CreateTurnCommand {
        CreateTurnCommand {
            turn_id: self.turn_id.unwrap_or_else(|| command_id.clone()),
            command_id,
            user_message_id: self.user_message_id,
            content: self.content,
            body_parts: self.body_parts,
            attachments: self.attachments,
            input_mode: self.input_mode,
            system_prompt: self.system_prompt,
            expected_session_version: self.expected_session_version,
            provider_id: self.provider_id,
            reasoning_effort: self.reasoning_effort,
            model: self.model,
        }
    }
}

#[derive(serde::Deserialize)]
struct SessionCommandRequest {
    command_id: String,
    log_epoch: Option<String>,
    #[serde(default)]
    upload_claims: HashMap<String, String>,
    #[serde(flatten)]
    payload: SessionCommandPayload,
}

async fn submit_session_command(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(request): Json<SessionCommandRequest>,
) -> Result<impl IntoResponse, SessionCommandError> {
    authorize_request(&headers, &state).await?;
    if let Some(epoch) = &request.log_epoch
        && !state
            .accepts_session_command_epoch(&id, &request.command_id, epoch)
            .map_err(|message| ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message,
            })?
    {
        return Ok((StatusCode::PRECONDITION_FAILED, Json(serde_json::json!({
            "code": "stale_log_epoch",
            "message": "The project device restored its session database. Check the original task before sending again.",
        }))).into_response());
    }
    let legacy_root = uploads_dir();
    let claims = UploadClaims {
        uploader: read_client_id(&headers)?,
        tokens: &request.upload_claims,
        require_verified: request.log_epoch.is_some() || !request.upload_claims.is_empty(),
        legacy_root: &legacy_root,
    };
    let result = match request.payload {
        SessionCommandPayload::Start(turn) => {
            let command = turn.into_command(request.command_id);
            let receipt = state
                .accept_start_command(&id, &command, preferred_language(&headers), &claims)
                .await?;
            if let crate::session_domain::StartTurnResult::Turn(result) = &receipt
                && result.created
            {
                state.dispatch_accepted_turn(Some(&result.turn.id)).await;
            }
            serde_json::to_value(receipt)
        }
        SessionCommandPayload::Enqueue(turn) => {
            let command = turn.into_command(request.command_id);
            let receipt = state
                .enqueue_domain_turn(&id, &command, preferred_language(&headers), Some(&claims))
                .await?;
            serde_json::to_value(receipt)
        }
        SessionCommandPayload::Steer(input) => {
            let command = SteerTurnCommand {
                command_id: request.command_id,
                user_message_id: input.message_id,
                content: input.content,
                body_parts: input.body_parts,
                attachments: input.attachments,
                system_prompt: input.system_prompt,
            };
            let receipt = state
                .steer_domain_turn_with_uploads(&id, &input.turn_id, &command, Some(&claims))
                .await?
                .ok_or_else(|| ApiError {
                    status: StatusCode::NOT_IMPLEMENTED,
                    message: "This runtime cannot accept input during an active turn".into(),
                })?;
            let status = if receipt.created {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            return Ok((status, Json(ApiResponse { data: receipt })).into_response());
        }
        SessionCommandPayload::Cancel { turn_id } => {
            let receipt = state
                .request_domain_cancel(&id, &turn_id, &request.command_id)
                .await?;
            let status = if receipt.status == crate::session_domain::CancelStatus::Pending {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            return Ok((status, Json(ApiResponse { data: receipt })).into_response());
        }
        SessionCommandPayload::Decide {
            turn_id,
            request_id,
            choice,
        } => {
            let (receipt, created) = state
                .request_domain_approval(&id, &turn_id, &request_id, &request.command_id, choice)
                .await?;
            let status = if created {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            return Ok((status, Json(ApiResponse { data: receipt })).into_response());
        }
        SessionCommandPayload::Answer {
            turn_id,
            request_id,
            response,
        } => {
            let (receipt, created) = state
                .request_domain_answer(&id, &turn_id, &request_id, &request.command_id, response)
                .await?;
            let status = if created {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            return Ok((status, Json(ApiResponse { data: receipt })).into_response());
        }
        SessionCommandPayload::RetryReply { failed_turn_id } => {
            let result = state
                .retry_domain_reply(
                    &id,
                    &request.command_id,
                    &failed_turn_id,
                    preferred_language(&headers),
                )
                .await
                .map_err(domain_store_api_error)?;
            serde_json::to_value(result)
        }
        SessionCommandPayload::Withdraw { queue_id } => {
            let receipt = state
                .withdraw_domain_queue_item(&id, &request.command_id, &queue_id)
                .map_err(domain_store_api_error)?;
            if receipt.status == crate::session_domain::QueueCommandStatus::Claimed {
                return Ok((
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({
                        "code": "queue_item_claimed",
                        "error": "The task was already taken from the queue",
                        "data": receipt,
                    })),
                )
                    .into_response());
            }
            serde_json::to_value(receipt)
        }
    }
    .map_err(|error| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: error.to_string(),
    })?;
    Ok((StatusCode::ACCEPTED, Json(ApiResponse { data: result })).into_response())
}

async fn domain_command_result(
    Path((id, command_id)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let data = state
        .domain_command_result(&id, &command_id)
        .map_err(|message| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message,
        })?
        .ok_or_else(|| ApiError {
            status: StatusCode::NOT_FOUND,
            message: "No recorded result for this command".into(),
        })?;
    Ok(Json(ApiResponse { data }))
}

async fn create_domain_turn(
    Path(id): Path<String>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Json(command): Json<CreateTurnCommand>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let result = submit_domain_turn(state, id, command, &headers).await?;
    let status = if result.created {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(ApiResponse { data: result })))
}

pub(crate) async fn submit_domain_turn(
    state: Arc<AppState>,
    id: String,
    command: CreateTurnCommand,
    headers: &HeaderMap,
) -> Result<crate::session_domain::CreateTurnResult, ApiError> {
    accept_and_dispatch_turn(&state, &id, &command, headers, None)
        .await
        .map_err(domain_store_api_error)
}

async fn accept_and_dispatch_turn(
    state: &Arc<AppState>,
    id: &str,
    command: &CreateTurnCommand,
    headers: &HeaderMap,
    claims: Option<&UploadClaims<'_>>,
) -> Result<crate::session_domain::CreateTurnResult, DomainStoreError> {
    let approval_language = preferred_language(headers);
    let result = state
        .accept_domain_turn(id, command, approval_language, claims)
        .await?;
    if result.created {
        state.dispatch_accepted_turn(Some(&result.turn.id)).await;
    }
    Ok(result)
}

fn preferred_language(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::ACCEPT_LANGUAGE)?.to_str().ok()?;
    let language = value.split(',').next()?.split(';').next()?.trim();
    let normalized = language.replace('_', "-");
    let primary = normalized.split('-').next()?.to_ascii_lowercase();
    match primary.as_str() {
        "zh" => Some("zh-CN".to_string()),
        "en" => Some("en".to_string()),
        _ => None,
    }
}

async fn domain_session_events(
    Path(id): Path<String>,
    Query(query): Query<DomainEventQuery>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request_status(&headers, &state).await?;
    let ag_ui = uses_ag_ui(query.format.as_deref())?;
    let after = query.after.as_deref().or_else(|| {
        headers
            .get("last-event-id")
            .and_then(|value| value.to_str().ok())
    });
    let receiver = state.subscribe_domain_events();
    let storage_error = |message| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message,
    };
    let (agent, high_watermark, ag_ui_cursor) =
        if let Some(position) = state.domain_event_position(&id).map_err(storage_error)? {
            position
        } else {
            let snapshot = state
                .domain_session_state(&id)
                .await
                .map_err(storage_error)?
                .ok_or_else(|| ApiError {
                    status: StatusCode::NOT_FOUND,
                    message: "session not found".to_string(),
                })?;
            (
                snapshot.session.agent,
                snapshot.cursor,
                snapshot.ag_ui_cursor.expect("persisted cursor"),
            )
        };

    if ag_ui {
        let cursor = match after {
            Some(value) => value.parse().map_err(|_| invalid_event_cursor())?,
            None => ag_ui_cursor,
        };
        return ag_ui_session_events(id, cursor, receiver, agent, headers, state);
    }
    let after = after
        .map(str::parse::<i64>)
        .transpose()
        .map_err(|_| invalid_event_cursor())?
        .unwrap_or_default();

    // Subscribe before reading the durable backlog. Events emitted in between are
    // present in both streams and are removed by the high-watermark filter.
    if after > high_watermark {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            message: "event cursor is ahead of the session; reload session state".to_string(),
        });
    }
    let mut backlog = Vec::new();
    let mut cursor = after.max(0);
    while cursor < high_watermark {
        let page = state
            .domain_events_after(&id, cursor, 10_000)
            .map_err(|message| ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message,
            })?;
        if page.is_empty() {
            return Err(ApiError {
                status: StatusCode::CONFLICT,
                message: "event history is incomplete; reload session state".to_string(),
            });
        }
        cursor = page.last().map(|event| event.event_id).unwrap_or(cursor);
        backlog.extend(
            page.into_iter()
                .filter(|event| event.event_id <= high_watermark),
        );
    }
    let initial_state = Arc::clone(&state);
    let initial = stream::iter(backlog).filter_map(move |event| {
        let state = Arc::clone(&initial_state);
        async move { Some(hydrate_domain_sse_event_or_reset(&state, event, true)) }
    });
    let live_session_id = id.clone();
    let live = BroadcastStream::new(receiver).filter_map(move |item| {
        let session_id = live_session_id.clone();
        async move {
            match item {
                Ok(event) if event.session_id == session_id && event.event_id > high_watermark => {
                    Some(event)
                }
                Err(_) => Some(crate::session_domain::SessionDomainEvent {
                    event_id: high_watermark + 1,
                    session_id: session_id.clone(),
                    session_version: 0,
                    turn_id: None,
                    event_type: "stream.reset_required".to_string(),
                    entity_id: None,
                    entity_revision: None,
                    payload: serde_json::json!({}),
                    created_at: chrono::Utc::now(),
                }),
                _ => None,
            }
        }
    });
    let live_state = Arc::clone(&state);
    let live = live.filter_map(move |event| {
        let state = Arc::clone(&live_state);
        async move {
            if event.event_type == "stream.reset_required" {
                domain_sse_event(event)
            } else {
                Some(hydrate_domain_sse_event_or_reset(&state, event, false))
            }
        }
    });

    // An independent CLI/SDK appends to the native transcript without emitting
    // bridge events. Check it while this session is open; dropping the stream
    // also drops the timer, so no detached watcher survives a client disconnect.
    let native_updates = stream::unfold((Arc::clone(&state), id), move |(state, id)| async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        if let Err(error) = state.poll_native_session(&id, agent).await {
            eprintln!("native session sync failed for {id}: {error}");
        }
        Some((None::<Result<Event, Infallible>>, (state, id)))
    })
    .filter_map(|event| async move { event });

    Ok(Sse::new(guard_session_stream(
        stream::select(initial.chain(live), native_updates),
        headers,
        state,
    ))
    .keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
    .into_response())
}

fn invalid_event_cursor() -> ApiError {
    ApiError {
        status: StatusCode::BAD_REQUEST,
        message: "invalid event cursor".into(),
    }
}

fn ag_ui_session_events(
    session_id: String,
    cursor: crate::session_ag_ui::Cursor,
    receiver: tokio::sync::broadcast::Receiver<crate::session_domain::SessionDomainEvent>,
    agent: AgentKind,
    headers: HeaderMap,
    state: Arc<AppState>,
) -> Result<axum::response::Response, ApiError> {
    use crate::session_ag_ui::ReplayError;
    let initial = state
        .ag_ui_frames_after(&session_id, &cursor)
        .map_err(|error| {
            let (status, message) = match error {
                ReplayError::Expired => (
                    StatusCode::GONE,
                    "event history expired; reload session state".into(),
                ),
                ReplayError::Ahead => (
                    StatusCode::CONFLICT,
                    "event cursor is ahead of the session; reload session state".into(),
                ),
                ReplayError::Storage(error) => (StatusCode::INTERNAL_SERVER_ERROR, error),
            };
            ApiError { status, message }
        })?;
    let stream_state = Arc::clone(&state);
    let mut native_poll = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(2),
        Duration::from_secs(2),
    );
    native_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let events = stream::unfold(
        (cursor, VecDeque::from(initial), receiver, native_poll),
        move |(mut cursor, mut frames, mut receiver, mut native_poll)| {
            let state = Arc::clone(&stream_state);
            let session_id = session_id.clone();
            async move {
                loop {
                    if let Some(frame) = frames.pop_front() {
                        cursor.sequence = frame.sequence;
                        let event = Event::default().id(cursor.to_string()).data(frame.json);
                        return Some((
                            Ok::<_, Infallible>(event),
                            (cursor, frames, receiver, native_poll),
                        ));
                    }
                    match state.ag_ui_frames_after(&session_id, &cursor) {
                        Ok(page) if !page.is_empty() => {
                            frames = page.into();
                            continue;
                        }
                        Ok(_) => {}
                        Err(_) => return None,
                    }
                    tokio::select! {
                        notice = receiver.recv() => {
                            match notice {
                                Ok(event) if event.session_id != session_id => continue,
                                Ok(_) => {},
                                Err(_) => return None,
                            }
                        }
                        _ = native_poll.tick() => {
                            if let Err(error) = state.poll_native_session(&session_id, agent).await {
                                eprintln!("native session sync failed for {session_id}: {error}");
                            }
                        }
                    }
                }
            }
        },
    );
    Ok(Sse::new(guard_session_stream(events, headers, state))
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keep-alive"),
        )
        .into_response())
}

fn hydrate_domain_sse_event(
    state: &AppState,
    mut event: crate::session_domain::SessionDomainEvent,
    coalesced: bool,
) -> Option<Result<Event, Infallible>> {
    if event.payload.get("session").is_some() {
        return domain_sse_event(event);
    }
    let (session, explicit_turn) = state
        .domain_event_snapshot(&event.session_id, event.turn_id.as_deref())
        .ok()??;
    let turn = if explicit_turn.is_some() || session.active_turn_id.is_none() {
        explicit_turn
    } else {
        state
            .domain_event_snapshot(&event.session_id, session.active_turn_id.as_deref())
            .ok()??
            .1
    };
    event.payload = serde_json::json!({
        "session": session,
        "turn": turn,
        "coalesced": coalesced,
    });
    domain_sse_event(event)
}

fn hydrate_domain_sse_event_or_reset(
    state: &AppState,
    event: crate::session_domain::SessionDomainEvent,
    coalesced: bool,
) -> Result<Event, Infallible> {
    let reset_event = crate::session_domain::SessionDomainEvent {
        event_id: event.event_id,
        session_id: event.session_id.clone(),
        session_version: event.session_version,
        turn_id: event.turn_id.clone(),
        event_type: "stream.reset_required".to_string(),
        entity_id: None,
        entity_revision: None,
        payload: serde_json::json!({}),
        created_at: chrono::Utc::now(),
    };
    hydrate_domain_sse_event(state, event, coalesced)
        .unwrap_or_else(|| domain_sse_event(reset_event).expect("reset event serializes"))
}

fn domain_sse_event(
    event: crate::session_domain::SessionDomainEvent,
) -> Option<Result<Event, Infallible>> {
    let event_id = event.event_id;
    let event_name = event.event_type.clone();
    let body = serde_json::to_string(&event).ok()?;
    Some(Ok(Event::default()
        .id(event_id.to_string())
        .event(event_name)
        .data(body)))
}

fn domain_store_api_error(error: DomainStoreError) -> ApiError {
    match error {
        DomainStoreError::NotFound(message) => ApiError {
            status: StatusCode::NOT_FOUND,
            message,
        },
        DomainStoreError::Invalid(message) => ApiError {
            status: StatusCode::BAD_REQUEST,
            message,
        },
        DomainStoreError::Conflict(message) => ApiError {
            status: StatusCode::CONFLICT,
            message,
        },
        DomainStoreError::TerminalBusy => ApiError {
            status: StatusCode::CONFLICT,
            message: TERMINAL_BUSY_MESSAGE.into(),
        },
        DomainStoreError::AttachmentsUnavailable(_) => ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            message: ATTACHMENTS_UNAVAILABLE.into(),
        },
        DomainStoreError::Storage(message) => ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message,
        },
    }
}

const TERMINAL_BUSY_MESSAGE: &str =
    "This session is open in the terminal. Wait for it to close or fork the session.";
const ATTACHMENTS_UNAVAILABLE: &str = "Some attachments are no longer available";

#[derive(Debug)]
enum SessionCommandError {
    Api(ApiError),
    TerminalBusy,
    AttachmentsUnavailable(Vec<String>),
}

impl From<ApiError> for SessionCommandError {
    fn from(error: ApiError) -> Self {
        Self::Api(error)
    }
}

impl From<DomainStoreError> for SessionCommandError {
    fn from(error: DomainStoreError) -> Self {
        match error {
            DomainStoreError::AttachmentsUnavailable(ids) => Self::AttachmentsUnavailable(ids),
            DomainStoreError::TerminalBusy => Self::TerminalBusy,
            error => Self::Api(domain_store_api_error(error)),
        }
    }
}

impl IntoResponse for SessionCommandError {
    fn into_response(self) -> axum::response::Response {
        match self {
            Self::Api(error) => error.into_response(),
            Self::TerminalBusy => (
                StatusCode::CONFLICT,
                Json(serde_json::json!({
                    "code": "terminal_busy",
                    "error": TERMINAL_BUSY_MESSAGE,
                })),
            )
                .into_response(),
            Self::AttachmentsUnavailable(ids) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(serde_json::json!({
                    "code": "attachments_unavailable",
                    "error": ATTACHMENTS_UNAVAILABLE,
                    "attachment_ids": ids,
                })),
            )
                .into_response(),
        }
    }
}

fn sse_event_for_initial_snapshot(
    event: &SessionEvent,
    event_id: u64,
) -> Result<Event, Infallible> {
    let (name, json) = encode_session_event(event).expect("session snapshot serializes");
    Ok(Event::default()
        .id(event_id.to_string())
        .event(name)
        .data(json))
}

fn sse_event_for_session_event(event: &SequencedSessionEvent) -> Option<Result<Event, Infallible>> {
    let (name, json) = encode_session_event(&event.event)?;
    Some(Ok(Event::default()
        .id(event.id.to_string())
        .event(name)
        .data(json)))
}

fn sync_required_event() -> Result<Event, Infallible> {
    Ok(Event::default()
        .event("sync.required")
        .data(r#"{"type":"sync_required","payload":{}}"#))
}

fn encode_session_event(event: &SessionEvent) -> Option<(&'static str, String)> {
    let json = serde_json::to_string(event).ok()?;
    Some((event_name(event), json))
}

async fn request_client_auth(
    State(state): State<Arc<AppState>>,
    Json(input): Json<ClientAuthRequestInput>,
) -> Result<impl IntoResponse, ApiError> {
    let record = state
        .request_client_auth(input)
        .await
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?;
    Ok((
        StatusCode::CREATED,
        Json(ApiResponse {
            data: record.with_deadline(),
        }),
    ))
}

async fn get_client_auth_request(
    Path(request_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    let record = state
        .get_client_auth_request(&request_id)
        .await
        .ok_or(ApiError {
            status: StatusCode::NOT_FOUND,
            message: "auth request not found".to_string(),
        })?;
    Ok(Json(ApiResponse {
        data: record.with_deadline(),
    }))
}

async fn withdraw_client_auth_request(
    Path(request_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    let record = state
        .withdraw_client_auth_request(&request_id)
        .await
        .map_err(|_| ApiError {
            status: StatusCode::CONFLICT,
            message: "Could not withdraw the request. Refresh to check its status.".into(),
        })?;
    Ok(Json(ApiResponse {
        data: record.with_deadline(),
    }))
}

pub(crate) async fn authorize_request(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<(), ApiError> {
    let client_id = read_client_id(headers)?;
    if headers.contains_key("x-omni-local-verified")
        && bearer_token(headers).is_some_and(|key| {
            state.desktop_access_hash.as_deref()
                == Some(omni_relay_connector::util::hash(key).as_str())
        })
    {
        return Ok(());
    }
    let runtime_allowed = state.is_runtime_client_id_allowed(client_id).await;
    if !runtime_allowed {
        return Err(ApiError {
            status: StatusCode::FORBIDDEN,
            message: "client id is not allowed".to_string(),
        });
    }

    let actual = bearer_token(headers);
    let actual = actual.ok_or(ApiError {
        status: StatusCode::UNAUTHORIZED,
        message: "missing bearer token".to_string(),
    })?;
    if state.client_token_matches(client_id, actual).await {
        return Ok(());
    }

    Err(ApiError {
        status: StatusCode::FORBIDDEN,
        message: "invalid bearer token".to_string(),
    })
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn read_client_id(headers: &HeaderMap) -> Result<&str, ApiError> {
    headers
        .get("x-omni-code-client-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or(ApiError {
            status: StatusCode::UNAUTHORIZED,
            message: "missing client id".to_string(),
        })
}

async fn authorize_request_status(headers: &HeaderMap, state: &AppState) -> Result<(), ApiError> {
    authorize_request(headers, state).await
}

fn event_belongs_to_session(event: &SessionEvent, session_id: &str) -> bool {
    match event {
        SessionEvent::SessionSnapshot(session) => session.id == session_id,
        SessionEvent::SessionStatus(status) => status.session_id == session_id,
        SessionEvent::MessageCreated(message) => message.session_id == session_id,
        SessionEvent::MessageDelta(delta) => delta.session_id == session_id,
        SessionEvent::MessageSnapshot(snapshot) => snapshot.session_id == session_id,
        SessionEvent::SessionDiff(diff) => diff.session_id == session_id,
        SessionEvent::AgentError(error) => error.session_id == session_id,
        SessionEvent::ApprovalRequested(event) => event.session_id == session_id,
        SessionEvent::ApprovalResolved(event) => event.session_id == session_id,
        SessionEvent::PiExtensionUiRequested(event) => event.session_id == session_id,
        SessionEvent::PiExtensionUiResolved(event) => event.session_id == session_id,
        SessionEvent::PiExtensionCommandsUpdated(event) => event.session_id == session_id,
    }
}

fn global_session_event(event: &SessionEvent) -> bool {
    matches!(
        event,
        SessionEvent::SessionSnapshot(_)
            | SessionEvent::SessionStatus(_)
            | SessionEvent::AgentError(_)
            | SessionEvent::ApprovalRequested(_)
            | SessionEvent::ApprovalResolved(_)
            | SessionEvent::PiExtensionUiRequested(_)
            | SessionEvent::PiExtensionUiResolved(_)
            | SessionEvent::PiExtensionCommandsUpdated(_)
    )
}

fn event_name(event: &SessionEvent) -> &'static str {
    match event {
        SessionEvent::SessionSnapshot(_) => "session.snapshot",
        SessionEvent::SessionStatus(_) => "session.status",
        SessionEvent::MessageCreated(_) => "message.created",
        SessionEvent::MessageDelta(_) => "message.delta",
        SessionEvent::MessageSnapshot(_) => "message.snapshot",
        SessionEvent::SessionDiff(_) => "session.diff",
        SessionEvent::AgentError(_) => "agent.error",
        SessionEvent::ApprovalRequested(_) => "approval.requested",
        SessionEvent::ApprovalResolved(_) => "approval.resolved",
        SessionEvent::PiExtensionUiRequested(_) => "pi_ui.requested",
        SessionEvent::PiExtensionUiResolved(_) => "pi_ui.resolved",
        SessionEvent::PiExtensionCommandsUpdated(_) => "pi_commands.updated",
    }
}

async fn resolve_authorized_file_path(
    state: &AppState,
    query: &FileQuery,
) -> Result<PathBuf, ApiError> {
    let requested_path = query.path.trim();
    if requested_path.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "path is required".to_string()).into());
    }

    let project_id = query
        .project_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let session_id = query
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());

    if project_id.is_some() && session_id.is_some() {
        return Err((
            StatusCode::BAD_REQUEST,
            "project_id and session_id cannot be used together".to_string(),
        )
            .into());
    }

    let requested_path_buf = PathBuf::from(requested_path);
    if let Some(session_id) = session_id {
        let project_root = state
            .project_root_path_for_session(session_id)
            .await
            .map_err(|error| (StatusCode::NOT_FOUND, error))?;
        let project_root = canonicalize_local_directory(&project_root).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("session {session_id} is not backed by a local project directory"),
            )
        })?;
        return resolve_path_within_root(&project_root, &requested_path_buf)
            .map_err(|error| map_file_resolution_error(requested_path, error));
    }

    if let Some(project_id) = project_id {
        let project_root = state
            .list_projects()
            .await
            .into_iter()
            .find(|project| project.id == project_id)
            .ok_or((
                StatusCode::NOT_FOUND,
                format!("unknown project: {project_id}"),
            ))?
            .root_path;
        let project_root = canonicalize_local_directory(&project_root).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("project {project_id} is not backed by a local directory"),
            )
        })?;
        return resolve_path_within_root(&project_root, &requested_path_buf)
            .map_err(|error| map_file_resolution_error(requested_path, error));
    }

    if requested_path_buf.is_absolute() {
        return canonicalize_existing_file(&requested_path_buf)
            .map_err(|error| map_file_resolution_error(requested_path, error));
    }

    Err((
        StatusCode::BAD_REQUEST,
        "relative path requires project_id or session_id".to_string(),
    )
        .into())
}

async fn resolve_public_file_path(
    state: &AppState,
    query: &FileQuery,
) -> Result<PathBuf, ApiError> {
    let path = resolve_authorized_file_path(state, query).await?;
    if session_uploads::contains_path(state.session_upload_root(), &path) {
        return Err((StatusCode::NOT_FOUND, "File not found".into()).into());
    }
    Ok(path)
}

async fn resolve_completion_root(
    state: &AppState,
    query: &FileCompletionQuery,
) -> Result<PathBuf, ApiError> {
    let project_id = query
        .project_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let session_id = query
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());

    if project_id.is_some() && session_id.is_some() {
        return Err((
            StatusCode::BAD_REQUEST,
            "project_id and session_id cannot be used together".to_string(),
        )
            .into());
    }

    if let Some(session_id) = session_id {
        let project_root = state
            .project_root_path_for_session(session_id)
            .await
            .map_err(|error| (StatusCode::NOT_FOUND, error))?;
        return canonicalize_local_directory(&project_root).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("session {session_id} is not backed by a local project directory"),
            )
                .into()
        });
    }

    if let Some(project_id) = project_id {
        let project = state
            .list_projects()
            .await
            .into_iter()
            .find(|project| project.id == project_id)
            .ok_or(ApiError {
                status: StatusCode::NOT_FOUND,
                message: format!("unknown project: {project_id}"),
            })?;
        return canonicalize_local_directory(&project.root_path).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("project {project_id} is not backed by a local directory"),
            )
                .into()
        });
    }

    Err((
        StatusCode::BAD_REQUEST,
        "file completion requires project_id or session_id".to_string(),
    )
        .into())
}

fn list_completion_items(
    root: &StdPath,
    query: &FileCompletionQuery,
) -> Result<Vec<FileCompletionItem>, ApiError> {
    let prefix = query.prefix.trim();
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let normalized_prefix = normalize_completion_prefix(prefix)?;
    let (search_dir, file_prefix) = completion_search_scope(root, &normalized_prefix)?;

    let entries = std::fs::read_dir(&search_dir).map_err(map_completion_dir_error)?;
    let mut items = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let file_name = entry.file_name();
            let file_name = file_name.to_str()?;
            if !file_name.starts_with(file_prefix) {
                return None;
            }
            let path = entry.path();
            let is_dir = path.is_dir();
            let relative = path
                .strip_prefix(root)
                .ok()?
                .to_string_lossy()
                .replace('\\', "/");
            let path = if is_dir {
                format!("{relative}/")
            } else {
                relative
            };
            Some(FileCompletionItem { path, is_dir })
        })
        .collect::<Vec<_>>();

    items.sort_by(|a, b| a.path.cmp(&b.path));
    items.truncate(limit);
    Ok(items)
}

fn normalize_completion_prefix(prefix: &str) -> Result<String, ApiError> {
    let prefix = prefix.trim();
    if prefix.is_empty() {
        return Ok(String::new());
    }
    if prefix.starts_with('/') {
        return Err((
            StatusCode::BAD_REQUEST,
            "absolute prefix is not supported for file completion".to_string(),
        )
            .into());
    }

    let mut normalized = String::new();
    for component in StdPath::new(prefix).components() {
        match component {
            std::path::Component::Normal(segment) => {
                if !normalized.is_empty() {
                    normalized.push('/');
                }
                normalized.push_str(&segment.to_string_lossy());
            }
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "prefix cannot traverse outside the project root".to_string(),
                )
                    .into());
            }
            _ => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "invalid prefix for file completion".to_string(),
                )
                    .into());
            }
        }
    }

    if prefix.ends_with('/') && !normalized.is_empty() {
        normalized.push('/');
    }
    Ok(normalized)
}

fn completion_search_scope<'a>(
    root: &'a StdPath,
    prefix: &'a str,
) -> Result<(PathBuf, &'a str), ApiError> {
    let (dir_part, file_prefix) = match prefix.rsplit_once('/') {
        Some((dir, tail)) => (dir, tail),
        None => ("", prefix),
    };
    let search_dir = if dir_part.is_empty() {
        root.to_path_buf()
    } else {
        resolve_directory_within_root(root, StdPath::new(dir_part))
            .map_err(map_completion_dir_error)?
    };
    Ok((search_dir, file_prefix))
}

fn resolve_directory_within_root(root: &StdPath, requested_path: &StdPath) -> io::Result<PathBuf> {
    let candidate = root.join(requested_path);
    let candidate = std::fs::canonicalize(candidate)?;
    if !candidate.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path is not a directory",
        ));
    }
    if candidate.starts_with(root) {
        return Ok(candidate);
    }
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "path is outside allowed project roots",
    ))
}

fn map_completion_dir_error(error: io::Error) -> ApiError {
    let (status, message) = match error.kind() {
        io::ErrorKind::NotFound => (
            StatusCode::NOT_FOUND,
            "completion directory not found".to_string(),
        ),
        io::ErrorKind::PermissionDenied => (
            StatusCode::FORBIDDEN,
            "completion path is outside allowed project roots".to_string(),
        ),
        io::ErrorKind::InvalidInput => (
            StatusCode::BAD_REQUEST,
            "completion path does not point to a directory".to_string(),
        ),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to enumerate files: {error}"),
        ),
    };
    ApiError { status, message }
}

fn canonicalize_local_directory(path: impl AsRef<StdPath>) -> io::Result<PathBuf> {
    let path = std::fs::canonicalize(path)?;
    if !path.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path is not a directory",
        ));
    }
    Ok(path)
}

fn canonicalize_existing_file(path: impl AsRef<StdPath>) -> io::Result<PathBuf> {
    let path = std::fs::canonicalize(path)?;
    if !path.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path is not a file",
        ));
    }
    Ok(path)
}

fn resolve_path_within_root(root: &StdPath, requested_path: &StdPath) -> io::Result<PathBuf> {
    let candidate = if requested_path.is_absolute() {
        requested_path.to_path_buf()
    } else {
        root.join(requested_path)
    };
    let candidate = canonicalize_existing_file(candidate)?;
    if candidate.starts_with(root) {
        return Ok(candidate);
    }
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "path is outside allowed project roots",
    ))
}

fn map_file_resolution_error(requested_path: &str, error: io::Error) -> ApiError {
    let (status, message) = match error.kind() {
        io::ErrorKind::NotFound => (
            StatusCode::NOT_FOUND,
            format!("file not found: {requested_path}"),
        ),
        io::ErrorKind::PermissionDenied => (
            StatusCode::FORBIDDEN,
            format!("path is outside allowed project roots: {requested_path}"),
        ),
        io::ErrorKind::InvalidInput => (
            StatusCode::BAD_REQUEST,
            format!("path does not point to a file: {requested_path}"),
        ),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
    };
    ApiError { status, message }
}

fn content_type_for_path(path: &StdPath) -> &'static str {
    let extension = path
        .extension()
        .and_then(|value| value.to_str())
        .map(|value| value.to_ascii_lowercase());

    match extension.as_deref() {
        Some("png") => "image/png",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("bmp") => "image/bmp",
        Some("svg") => "image/svg+xml",
        Some("ico") => "image/x-icon",
        Some("avif") => "image/avif",
        Some("mp3") => "audio/mpeg",
        Some("wav") => "audio/wav",
        Some("ogg") => "audio/ogg",
        Some("m4a") => "audio/mp4",
        Some("flac") => "audio/flac",
        Some("mp4") => "video/mp4",
        Some("webm") => "video/webm",
        Some("mov") => "video/quicktime",
        Some("pdf") => "application/pdf",
        Some("json") => "application/json; charset=utf-8",
        Some("toml") => "application/toml; charset=utf-8",
        Some("xml") => "application/xml; charset=utf-8",
        Some("js") | Some("mjs") | Some("cjs") => "application/javascript; charset=utf-8",
        Some("apk") => "application/vnd.android.package-archive",
        Some("zip") => "application/zip",
        Some("gz") => "application/gzip",
        Some("tar") => "application/x-tar",
        Some("md") => "text/markdown; charset=utf-8",
        Some("html") | Some("htm") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("csv") => "text/csv; charset=utf-8",
        Some("yaml") | Some("yml") => "text/yaml; charset=utf-8",
        Some("txt") | Some("rs") | Some("ts") | Some("tsx") | Some("jsx") | Some("py")
        | Some("java") | Some("kt") | Some("swift") | Some("go") | Some("c") | Some("cc")
        | Some("cpp") | Some("h") | Some("hpp") | Some("sh") | Some("bash") | Some("zsh")
        | Some("fish") | Some("sql") | Some("log") | Some("dart") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn content_type_for_upload_name(file_name: &str) -> &'static str {
    content_type_for_path(StdPath::new(file_name))
}

fn uploads_dir() -> PathBuf {
    crate::bridge_settings::settings_path()
        .parent()
        .map(StdPath::to_path_buf)
        .unwrap_or_else(|| PathBuf::from(".omni-code"))
        .join("uploads")
}

fn absolute_url_from_headers(headers: &HeaderMap, path: &str) -> String {
    let forwarded = headers
        .get("forwarded")
        .and_then(|value| value.to_str().ok());
    let forwarded_proto = forwarded
        .and_then(|value| forwarded_param(value, "proto"))
        .or_else(|| {
            headers
                .get("x-forwarded-proto")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split(',').next())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToString::to_string)
        })
        .unwrap_or_else(|| "http".to_string());
    let forwarded_host = forwarded
        .and_then(|value| forwarded_param(value, "host"))
        .or_else(|| {
            headers
                .get("x-forwarded-host")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split(',').next())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToString::to_string)
        })
        .or_else(|| {
            headers
                .get(header::HOST)
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToString::to_string)
        })
        .unwrap_or_else(|| "127.0.0.1:8787".to_string());

    format!("{forwarded_proto}://{forwarded_host}{path}")
}

fn forwarded_param(header_value: &str, key: &str) -> Option<String> {
    header_value
        .split(',')
        .next()?
        .split(';')
        .filter_map(|part| part.trim().split_once('='))
        .find_map(|(name, value)| {
            if name.trim().eq_ignore_ascii_case(key) {
                let value = value.trim().trim_matches('"');
                (!value.is_empty()).then(|| value.to_string())
            } else {
                None
            }
        })
}

fn sanitize_upload_file_name(file_name: &str) -> String {
    let base = StdPath::new(file_name)
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("upload.bin");
    let sanitized = base
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_') {
                ch
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('.')
        .trim_matches('_')
        .to_string();
    if sanitized.is_empty() {
        "upload.bin".to_string()
    } else {
        sanitized
    }
}

fn sanitize_upload_lookup_id(id: &str) -> Option<String> {
    if id.is_empty()
        || id.contains('/')
        || id.contains('\\')
        || id.contains("..")
        || !id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_'))
    {
        return None;
    }
    Some(id.to_string())
}

#[cfg(test)]
mod tests {
    use super::{
        AcpDiagnosticQuery, FileQuery, absolute_url_from_headers, agent_commands_summary,
        agent_summary, all_session_events, cancel_session_reply, completion_search_scope,
        content_type_for_path, content_type_for_upload_name, create_domain_turn,
        domain_session_events, domain_session_state, encode_session_event,
        get_acp_agent_diagnostic, get_file_by_path, get_file_info, global_session_event,
        hydrate_domain_sse_event_or_reset, list_completion_items, list_domain_sessions,
        mark_domain_session_read, normalize_completion_prefix, paginate_messages,
        preferred_language, public_bridge_settings, resolve_approval, resolve_path_within_root,
        resolve_pi_extension_ui, sanitize_upload_file_name, sanitize_upload_lookup_id,
        session_events, uploads_dir,
    };
    use crate::{
        app_state::AppState,
        bridge_settings::{AiApprovalSettings, BridgeSettings, BridgeSettingsInput},
        models::{
            AcpProfile, AcpServerConfig, AgentKind, AgentReadiness, ApiFormat, ApprovalChoice,
            ApprovalDecisionInput, ApprovalKind, ApprovalRequest, ChatMessage,
            ClientAuthRequestInput, CreateProjectInput, CreateSessionInput, FileCompletionQuery,
            HeaderKeyValue, InputMode, MessageListQuery, MessageRole, ModelProviderConfig,
            PiExtensionUiRequest, PiExtensionUiResponseInput, SessionEvent,
            TriggerClientMessageInput,
        },
        session_domain::{Attachment, CreateTurnCommand},
    };
    use axum::{
        Json,
        body::to_bytes,
        extract::{Query, State},
        http::{HeaderMap, StatusCode, header},
        response::IntoResponse,
        routing::{get, post},
    };
    use serde_json::Value;
    use std::{
        fs,
        path::{Path, PathBuf},
        sync::Arc,
        time::{SystemTime, UNIX_EPOCH},
    };

    fn test_path(prefix: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("omni-code-bridge-api-{prefix}-{unique}.json"))
    }

    async fn test_state(prefix: &str) -> Arc<AppState> {
        let settings_path = test_path(&format!("{prefix}-settings"));
        let runtime_path = test_path(&format!("{prefix}-runtime"));
        let metadata_path = test_path(&format!("{prefix}-metadata"));
        Arc::new(AppState::new_with_paths(settings_path, runtime_path, metadata_path).await)
    }

    async fn authorized_headers(state: &Arc<AppState>) -> HeaderMap {
        authorized_device(state, "test-client").await.0
    }

    async fn authorized_device(state: &Arc<AppState>, client_id: &str) -> (HeaderMap, String) {
        let record = state
            .request_client_auth(ClientAuthRequestInput {
                device_kind: None,
                client_id: client_id.to_owned(),
                device_name: Some("API tests".to_string()),
            })
            .await
            .expect("client auth request should succeed");
        let token = if let Some(token) = record.token.clone() {
            token
        } else {
            state
                .approve_client_auth_for_test(&record.request_id)
                .await
                .expect("client auth approval should succeed")
                .token
                .unwrap_or_default()
        };
        let mut headers = HeaderMap::new();
        headers.insert("x-omni-code-client-id", client_id.parse().unwrap());
        headers.insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        (headers, record.request_id)
    }

    #[test]
    fn public_settings_redact_saved_secrets() {
        let mut settings = BridgeSettings::default();
        settings.ai_approval.base_url = "https://approval.example/v1".to_string();
        settings.ai_approval.api_key = "approval-secret".to_string();
        settings.model_providers.push(ModelProviderConfig {
            id: "provider".to_string(),
            name: "Provider".to_string(),
            base_url: "https://models.example/v1".to_string(),
            api_key: "provider-secret".to_string(),
            model: Some("model".to_string()),
            format: ApiFormat::OpenAiCompatible,
            enabled: true,
            priority: 0,
        });
        settings.acp_servers.push(AcpServerConfig {
            id: "acp".to_string(),
            name: "ACP".to_string(),
            profile: AcpProfile::GenericHttp,
            endpoint: Some("https://acp.example.test".to_string()),
            command: None,
            args: Vec::new(),
            auth_token: "acp-secret".to_string(),
            default_model: Some("acp-model".to_string()),
            enabled: true,
            priority: 0,
            headers: vec![HeaderKeyValue {
                key: "Authorization".to_string(),
                value: "Bearer header-secret".to_string(),
            }],
            env: vec![HeaderKeyValue {
                key: "ACP_TOKEN".to_string(),
                value: "env-secret".to_string(),
            }],
        });

        let public = public_bridge_settings(settings);
        let rendered = public.to_string();
        for secret in [
            "approval-secret",
            "provider-secret",
            "acp-secret",
            "header-secret",
            "env-secret",
        ] {
            assert!(!rendered.contains(secret), "response leaked {secret}");
        }
        assert_eq!(public["ai_approval"]["api_key"], "");
        assert_eq!(public["ai_approval"]["api_key_configured"], true);
        assert_eq!(public["model_providers"][0]["api_key"], "");
        assert_eq!(public["model_providers"][0]["api_key_configured"], true);
        assert_eq!(public["model_providers"][0]["name"], "Provider");
        assert_eq!(public["acp_servers"][0]["auth_token"], "");
        assert_eq!(public["acp_servers"][0]["auth_token_configured"], true);
        assert_eq!(public["acp_servers"][0]["headers"][0]["value"], "");
        assert_eq!(public["acp_servers"][0]["env"][0]["value"], "");
    }

    #[tokio::test]
    async fn provider_model_discovery_uses_the_stored_key_server_side() {
        use std::sync::Mutex;

        let seen_authorization = Arc::new(Mutex::new(String::new()));
        let app = axum::Router::new().route(
            "/v1/models",
            axum::routing::get({
                let seen_authorization = Arc::clone(&seen_authorization);
                move |headers: HeaderMap| {
                    let seen_authorization = Arc::clone(&seen_authorization);
                    async move {
                        *seen_authorization.lock().unwrap() = headers
                            .get(header::AUTHORIZATION)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        Json(serde_json::json!({
                            "data": [{"id": "z-model"}, {"id": "a-model"}, {"id": "a-model"}]
                        }))
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let state = test_state("provider-model-discovery").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: None,
                model_providers: Some(vec![ModelProviderConfig {
                    id: "provider".to_string(),
                    name: "Provider".to_string(),
                    base_url: format!("{origin}/v1"),
                    api_key: "stored-secret".to_string(),
                    model: Some("a-model".to_string()),
                    format: ApiFormat::OpenAiCompatible,
                    enabled: true,
                    priority: 0,
                }]),
                acp_servers: None,
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = super::list_provider_models(
            headers,
            State(Arc::clone(&state)),
            Json(super::ProviderModelsInput {
                id: "provider".to_string(),
            }),
        )
        .await
        .unwrap()
        .into_response();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(*seen_authorization.lock().unwrap(), "Bearer stored-secret");
        let body = response_json(response).await;
        assert_eq!(body["data"], serde_json::json!(["a-model", "z-model"]));
        assert!(!body.to_string().contains("stored-secret"));
        server.abort();
    }

    #[tokio::test]
    async fn scoped_upload_requires_a_claim_until_its_session_accepts_the_message() {
        use reqwest::multipart::{Form, Part};
        use serde_json::json;

        let settings = test_path("scoped-upload-settings");
        let runtime = test_path("scoped-upload-runtime");
        let metadata = test_path("scoped-upload-metadata");
        let auth_path = test_path("scoped-upload-auth");
        let mut state = AppState::new_with_paths(settings, runtime, metadata.clone()).await;
        state.set_client_auth_path_for_test(auth_path.clone()).await;
        let state = Arc::new(state);
        let (owner, _) = authorized_device(&state, "upload-owner").await;
        let (reader, reader_request) = authorized_device(&state, "upload-reader").await;
        let first = create_api_test_session(&state, "upload-first").await;
        let second = create_api_test_session(&state, "upload-second").await;
        let app = super::router().with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        let upload = |session: String| {
            client
                .post(format!("{url}/uploads"))
                .headers(owner.clone())
                .multipart(
                    Form::new()
                        .part(
                            "file",
                            Part::bytes(b"hello".to_vec()).file_name("notes.txt"),
                        )
                        .text("session_id", session),
                )
                .send()
        };
        assert_eq!(
            upload("missing".into()).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        let uploaded = upload(first.clone()).await.unwrap();
        assert_eq!(uploaded.status(), StatusCode::CREATED);
        let upload_json = uploaded.json::<Value>().await.unwrap()["data"].clone();
        assert!(upload_json.get("local_path").is_none());
        let id = upload_json["id"].as_str().unwrap();
        let claim = upload_json["upload_claim"].as_str().unwrap();
        let resource = format!("{url}/uploads/{id}");
        let download = |headers: HeaderMap| client.get(&resource).headers(headers);
        assert_eq!(
            download(HeaderMap::new()).send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            download(owner.clone()).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            download(reader.clone())
                .header(crate::session_uploads::CLAIM_HEADER, claim)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            download(owner.clone())
                .header(crate::session_uploads::CLAIM_HEADER, claim)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"hello"
        );
        for route in ["files", "files/info"] {
            assert_eq!(
                client
                    .get(format!("{url}/{route}"))
                    .headers(reader.clone())
                    .query(&[("path", state.session_upload_root().join(id))])
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::NOT_FOUND
            );
        }
        let command = json!({
            "command_id": "upload-command", "type": "enqueue",
            "upload_claims": { (id): claim },
            "payload": {
                "message_id": "upload-message", "content": "[File1]",
                "body_parts": [{"type":"attachment","attachment_id":"local-file"}],
                "attachments": [{
                    "id": id, "attachment_id":"local-file", "label":"File1",
                    "kind": "file", "file_name": "override.txt", "content_type": "text/plain",
                    "size_bytes": 100, "url": "/tmp/untrusted"
                }]
            }
        });
        let submit = |session: &str, headers: HeaderMap, body: Value| {
            client
                .post(format!("{url}/v2/sessions/{session}/commands"))
                .headers(headers)
                .json(&body)
                .send()
        };
        for (session, headers) in [(&second, owner.clone()), (&first, reader.clone())] {
            let response = submit(session, headers, command.clone()).await.unwrap();
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let error = response.json::<Value>().await.unwrap();
            assert_eq!(error["code"], "attachments_unavailable");
            assert_eq!(error["attachment_ids"], json!(["local-file"]));
        }
        let mut stale = command.clone();
        stale["payload"]["expected_session_version"] = json!(-1);
        assert_eq!(
            submit(&first, owner.clone(), stale).await.unwrap().status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            download(reader.clone()).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        let accepted = submit(&first, owner, command.clone()).await.unwrap();
        assert_eq!(accepted.status(), StatusCode::ACCEPTED);
        let receipt = accepted.json::<Value>().await.unwrap()["data"].clone();
        assert_eq!(
            receipt["queued_turn"]["attachments"][0]["file_name"],
            "notes.txt"
        );
        assert_eq!(receipt["queued_turn"]["attachments"][0]["size_bytes"], 5);
        assert_eq!(
            receipt["queued_turn"]["attachments"][0]["url"],
            format!("/uploads/{id}")
        );
        assert!(!receipt.to_string().contains(claim));
        let bound = download(reader.clone()).send().await.unwrap();
        assert_eq!(bound.headers()[header::CACHE_CONTROL], "private, no-store");
        assert_eq!(bound.bytes().await.unwrap().as_ref(), b"hello");
        fs::remove_file(state.session_upload_root().join(id)).unwrap();
        let mut replay = command;
        replay.as_object_mut().unwrap().remove("upload_claims");
        let replay = submit(&first, reader.clone(), replay).await.unwrap();
        assert!(replay.status().is_success());
        assert_eq!(
            replay.json::<Value>().await.unwrap()["data"]["queued_turn"],
            receipt["queued_turn"]
        );
        crate::client_auth_store::ClientAuthStore::load_from_path(auth_path)
            .await
            .change_grant(
                &reader_request,
                crate::client_auth_store::GrantAction::Disable,
            )
            .await
            .unwrap();
        assert_eq!(
            download(reader).send().await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        server.abort();
        fs::remove_dir_all(state.session_upload_root()).unwrap();
    }

    async fn response_json(response: axum::response::Response) -> Value {
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body should load");
        serde_json::from_slice(&body).expect("response should be JSON")
    }

    #[tokio::test]
    async fn local_desktop_access_requires_private_key_and_socket_peer() {
        use axum::http::StatusCode;
        use omni_relay_connector::util;
        let key = format!("local-v1.{}", util::secret());
        let mut state = test_state("local-desktop").await;
        Arc::get_mut(&mut state).unwrap().desktop_access_hash = Some(util::hash(&key));
        let app = crate::router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/workspace-agent", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await
            .unwrap()
        });
        let client = reqwest::Client::new();
        let request = || {
            client
                .get(&url)
                .header("x-omni-code-client-id", "desktop-fixture")
        };
        assert_eq!(
            request().bearer_auth(&key).send().await.unwrap().status(),
            StatusCode::OK
        );
        assert!(
            !request()
                .header("x-omni-local-verified", "1")
                .send()
                .await
                .unwrap()
                .status()
                .is_success()
        );
        assert_eq!(
            request()
                .bearer_auth("local-v1.invalid")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        server.abort();
    }

    #[tokio::test]
    async fn health_exposes_version_without_requiring_authorization() {
        let response = response_json(super::health().await.into_response()).await;
        assert_eq!(response["service"], "omni-code-bridge");
        assert_eq!(response["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(response["ok"], true);
        assert_eq!(response["min_client_protocol"], super::MIN_CLIENT_PROTOCOL);
        assert_eq!(response["max_client_protocol"], super::MAX_CLIENT_PROTOCOL);
    }

    #[tokio::test]
    async fn computer_name_requires_bridge_authorization() {
        let mut state = test_state("connection-info").await;
        Arc::get_mut(&mut state)
            .unwrap()
            .set_client_auth_path_for_test(test_path("connection-info-auth"))
            .await;
        let rejected = super::connection_info(HeaderMap::new(), State(state.clone()))
            .await
            .err()
            .expect("unauthenticated requests must fail")
            .into_response();
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);

        let headers = authorized_headers(&state).await;
        let response = super::connection_info(headers, State(state))
            .await
            .unwrap()
            .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let body = response_json(response).await;
        assert!(body.get("computer_name").is_some());
    }

    #[tokio::test]
    async fn incompatible_protocol_allows_reads_and_stops_writes_before_handlers() {
        use axum::{Router, http::StatusCode, middleware, routing::get};
        let app = Router::new()
            .route(
                "/settings",
                get(|| async { StatusCode::OK }).post(|| async { StatusCode::CREATED }),
            )
            .layer(middleware::from_fn(super::enforce_client_protocol));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/settings", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        let header = super::CLIENT_PROTOCOL_HEADER;
        let unsupported = super::MAX_CLIENT_PROTOCOL.saturating_add(1).to_string();

        let read = client
            .get(&url)
            .header(header, &unsupported)
            .send()
            .await
            .unwrap();
        assert_eq!(read.status(), StatusCode::OK);
        let write = client
            .post(&url)
            .header(header, &unsupported)
            .send()
            .await
            .unwrap();
        assert_eq!(write.status(), StatusCode::UPGRADE_REQUIRED);
        let body: Value = write.json().await.unwrap();
        assert_eq!(body["error"], "incompatible_client_protocol");
        let compatible = client
            .post(&url)
            .header(header, super::MIN_CLIENT_PROTOCOL.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(compatible.status(), StatusCode::CREATED);
        assert_eq!(
            client.post(&url).send().await.unwrap().status(),
            StatusCode::CREATED
        );
        server.abort();
    }

    #[tokio::test]
    async fn file_metadata_and_binary_download_require_auth_and_keep_bytes() {
        let state = test_state("file-info").await;
        let session_id = create_api_test_session(&state, "file-info").await;
        let path = std::env::temp_dir().join(format!("omni-{}.apk", uuid::Uuid::new_v4()));
        let bytes = vec![0, 255, 1, 128, 42];
        tokio::fs::write(&path, &bytes).await.unwrap();
        let query = || FileQuery {
            path: path.to_string_lossy().to_string(),
            project_id: None,
            session_id: Some(session_id.clone()),
        };
        assert!(
            get_file_info(HeaderMap::new(), State(state.clone()), Query(query()))
                .await
                .is_err()
        );
        let headers = authorized_headers(&state).await;
        let Json(metadata) = get_file_info(headers.clone(), State(state.clone()), Query(query()))
            .await
            .unwrap();
        assert_eq!(metadata.data["size"], bytes.len());
        assert_eq!(
            metadata.data["content_type"],
            "application/vnd.android.package-archive"
        );
        assert_eq!(
            metadata.data["name"],
            path.file_name().unwrap().to_str().unwrap()
        );
        let response = get_file_by_path(headers, State(state), Query(query()))
            .await
            .unwrap()
            .into_response();
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            bytes.len().to_string()
        );
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .as_ref(),
            bytes.as_slice()
        );
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[test]
    fn preferred_language_uses_supported_primary_locale() {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_LANGUAGE, "zh-TW, en;q=0.8".parse().unwrap());
        assert_eq!(preferred_language(&headers).as_deref(), Some("zh-CN"));

        headers.insert(header::ACCEPT_LANGUAGE, "en_US".parse().unwrap());
        assert_eq!(preferred_language(&headers).as_deref(), Some("en"));

        headers.insert(header::ACCEPT_LANGUAGE, "fr-FR".parse().unwrap());
        assert_eq!(preferred_language(&headers), None);
    }

    async fn create_api_test_session(state: &Arc<AppState>, suffix: &str) -> String {
        let project = state
            .create_project(CreateProjectInput {
                name: format!("API project {suffix}"),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session_id = format!("api-session-{suffix}-{}", uuid::Uuid::new_v4());
        state
            .create_session(CreateSessionInput {
                client_session_id: session_id.clone(),
                project_id: project.id,
                title: Some(format!("API session {suffix}")),
                agent: AgentKind::Custom,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should be created");
        session_id
    }

    #[tokio::test]
    async fn approval_modes_are_isolated_persisted_and_used_as_new_session_defaults() {
        use crate::models::ApprovalMode;
        let root =
            std::env::temp_dir().join(format!("omni-approval-modes-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let state = Arc::new(
            AppState::new_with_paths(
                root.join("settings.json"),
                root.join("runtime.json"),
                root.join("metadata.json"),
            )
            .await,
        );
        let a = create_api_test_session(&state, "mode-a").await;
        let b = create_api_test_session(&state, "mode-b").await;
        let headers = authorized_headers(&state).await;
        let patch: crate::models::UpdateSessionInput =
            serde_json::from_value(serde_json::json!({"approval_mode":"auto"})).unwrap();
        let response = super::update_session(
            axum::extract::Path(a.clone()),
            headers,
            State(state.clone()),
            Json(patch),
        )
        .await
        .unwrap()
        .into_response();
        assert_eq!(
            response_json(response).await["data"]["approval_mode"],
            "auto"
        );
        assert_eq!(
            state.find_session(&b).await.unwrap().approval_mode,
            ApprovalMode::Smart
        );
        let c = create_api_test_session(&state, "mode-c").await;
        assert_eq!(
            state.find_session(&c).await.unwrap().approval_mode,
            ApprovalMode::Auto
        );
        state
            .update_session_approval_mode(&b, ApprovalMode::Manual)
            .await
            .unwrap();
        assert_eq!(
            state.find_session(&a).await.unwrap().approval_mode,
            ApprovalMode::Auto
        );
        assert_eq!(
            state.find_session(&c).await.unwrap().approval_mode,
            ApprovalMode::Auto
        );
        assert_eq!(
            state
                .domain_session_state(&b)
                .await
                .unwrap()
                .unwrap()
                .session
                .config
                .approval_mode,
            ApprovalMode::Manual
        );
        drop(state);
        let restored = Arc::new(
            AppState::new_with_paths(
                root.join("settings.json"),
                root.join("runtime.json"),
                root.join("metadata.json"),
            )
            .await,
        );
        assert_eq!(
            restored.find_session(&a).await.unwrap().approval_mode,
            ApprovalMode::Auto
        );
        assert_eq!(
            restored.find_session(&b).await.unwrap().approval_mode,
            ApprovalMode::Manual
        );
        assert_eq!(
            restored.find_session(&c).await.unwrap().approval_mode,
            ApprovalMode::Auto
        );
        let d = create_api_test_session(&restored, "mode-d").await;
        assert_eq!(
            restored.find_session(&d).await.unwrap().approval_mode,
            ApprovalMode::Manual
        );
        assert!(
            serde_json::from_value::<crate::models::UpdateSessionInput>(
                serde_json::json!({"approval_mode":"invalid"})
            )
            .is_err()
        );
        drop(restored);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn domain_session_handlers_cover_list_turn_execution_and_idempotency() {
        let state = test_state("domain-session-lifecycle").await;
        let session_id = create_api_test_session(&state, "lifecycle").await;
        let headers = authorized_headers(&state).await;

        let list_response = list_domain_sessions(
            Query(super::DomainSessionListQuery {
                project_id: None,
                profile_id: None,
            }),
            headers.clone(),
            State(Arc::clone(&state)),
        )
        .await
        .expect("list request should succeed")
        .into_response();
        assert_eq!(list_response.status(), StatusCode::OK);
        let list_json = response_json(list_response).await;
        assert!(
            list_json["data"]
                .as_array()
                .unwrap()
                .iter()
                .any(|session| session["id"] == session_id)
        );

        let command = CreateTurnCommand {
            body_parts: None,
            command_id: uuid::Uuid::new_v4().to_string(),
            turn_id: uuid::Uuid::new_v4().to_string(),
            user_message_id: uuid::Uuid::new_v4().to_string(),
            content: "execute through v2 handler".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        let create_response = create_domain_turn(
            axum::extract::Path(session_id.clone()),
            headers.clone(),
            State(Arc::clone(&state)),
            Json(command.clone()),
        )
        .await
        .expect("turn request should succeed")
        .into_response();
        assert_eq!(create_response.status(), StatusCode::ACCEPTED);

        let state_response = domain_session_state(
            axum::extract::Path(session_id.clone()),
            Query(super::DomainStateQuery {
                limit: 50,
                before_sequence: None,
                format: None,
            }),
            headers.clone(),
            State(Arc::clone(&state)),
        )
        .await
        .expect("state request should succeed")
        .into_response();
        let state_json = response_json(state_response).await;
        assert!(state_json["data"]["session"]["active_turn_id"].is_string());
        assert_eq!(state_json["data"]["turns"].as_array().unwrap().len(), 1);
        assert_eq!(
            state_json["data"]["turns"][0]["user_message"]["content"],
            command.content
        );

        let duplicate_response = create_domain_turn(
            axum::extract::Path(session_id.clone()),
            headers.clone(),
            State(Arc::clone(&state)),
            Json(command.clone()),
        )
        .await
        .expect("duplicate request should succeed")
        .into_response();
        assert_eq!(duplicate_response.status(), StatusCode::OK);
        let duplicate_json = response_json(duplicate_response).await;
        assert_eq!(duplicate_json["data"]["created"], false);
        assert_eq!(duplicate_json["data"]["turn"]["id"], command.turn_id);

        // Retrying an already accepted recovery must return its turn rather
        // than cancelling the replacement or creating another continuation.
        let retried = super::recover_domain_turn(
            axum::extract::Path((session_id.clone(), "old-turn".to_string())),
            headers,
            State(Arc::clone(&state)),
            Json(command.clone()),
        )
        .await
        .expect("accepted recovery retry must be idempotent")
        .into_response();
        assert_eq!(retried.status(), StatusCode::OK);
        let retried_json = response_json(retried).await;
        assert_eq!(retried_json["data"]["created"], false);
        assert_eq!(retried_json["data"]["turn"]["id"], command.turn_id);
    }

    #[tokio::test]
    async fn recovery_handler_replaces_only_the_expected_turn() {
        let state = test_state("recovery-handler").await;
        let session_id = create_api_test_session(&state, "recovery").await;
        let headers = authorized_headers(&state).await;
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: uuid::Uuid::new_v4().to_string(),
            turn_id: uuid::Uuid::new_v4().to_string(),
            user_message_id: uuid::Uuid::new_v4().to_string(),
            content: "build".to_string(),
            attachments: vec![],
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        state
            .create_domain_turn(&session_id, &command)
            .await
            .unwrap();
        let continuation = CreateTurnCommand {
            body_parts: None,
            command_id: uuid::Uuid::new_v4().to_string(),
            turn_id: uuid::Uuid::new_v4().to_string(),
            user_message_id: uuid::Uuid::new_v4().to_string(),
            content: "Check artifacts before continuing remaining work".to_string(),
            ..command.clone()
        };
        assert!(
            super::recover_domain_turn(
                axum::extract::Path((session_id.clone(), "stale-turn".into())),
                headers.clone(),
                State(Arc::clone(&state)),
                Json(continuation.clone()),
            )
            .await
            .is_err()
        );
        let response = super::recover_domain_turn(
            axum::extract::Path((session_id.clone(), command.turn_id.clone())),
            headers,
            State(Arc::clone(&state)),
            Json(continuation.clone()),
        )
        .await
        .unwrap()
        .into_response();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let snapshot = state
            .domain_session_state(&session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.turns.len(), 2);
        assert_eq!(
            snapshot.turns[0].status,
            crate::session_domain::TurnStatus::Cancelled
        );
        assert_eq!(snapshot.turns[1].id, continuation.turn_id);
    }

    #[tokio::test]
    async fn queued_command_can_be_read_and_withdrawn_through_session_api() {
        use axum::extract::Path;
        use serde_json::json;

        let metadata = test_path("queue-api-metadata");
        let state = Arc::new(
            AppState::new_with_paths(
                test_path("queue-api-settings"),
                test_path("queue-api-runtime"),
                metadata.clone(),
            )
            .await,
        );
        let session_id = create_api_test_session(&state, "queue-api").await;
        let headers = authorized_headers(&state).await;
        let submit = |command: Value| {
            super::submit_session_command(
                Path(session_id.clone()),
                headers.clone(),
                State(Arc::clone(&state)),
                Json(serde_json::from_value(command).unwrap()),
            )
        };
        let request = json!({
            "type": "enqueue",
            "command_id": "queued-command",
            "payload": {"message_id":"message-next", "content":"Check snapshots"}
        });
        let queued = response_json(submit(request.clone()).await.unwrap().into_response()).await;
        let repeated = response_json(submit(request).await.unwrap().into_response()).await;
        assert_eq!(queued, repeated);
        assert_eq!(queued["data"]["queued_turn"]["message_id"], "message-next");
        let snapshot = state
            .domain_session_state(&session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.queued.len(), 1);
        assert!(snapshot.turns.is_empty());

        let request = json!({
            "type":"withdraw",
            "command_id":"withdraw-command",
            "payload":{"queue_id":"queued-command"}
        });
        let response = response_json(submit(request).await.unwrap().into_response()).await;
        assert_eq!(response["data"]["status"], "withdrawn");
        let saved = super::domain_command_result(
            Path((session_id.clone(), "withdraw-command".into())),
            headers.clone(),
            State(Arc::clone(&state)),
        )
        .await
        .unwrap()
        .into_response();
        assert_eq!(response_json(saved).await, response);
        assert!(
            state
                .domain_session_state(&session_id)
                .await
                .unwrap()
                .unwrap()
                .queued
                .is_empty()
        );

        let queue_request = json!({
            "type": "enqueue", "command_id": "second-queue",
            "payload": {"message_id":"second-message", "content":"Handle another task"},
        });
        assert_eq!(
            submit(queue_request)
                .await
                .unwrap()
                .into_response()
                .status(),
            StatusCode::ACCEPTED
        );
        // A dispatcher connection wins the race before the client can withdraw.
        let dispatcher = crate::session_domain_store::SessionDomainStore::open(
            &metadata.with_extension("json.v2.sqlite3"),
        )
        .unwrap();
        assert!(dispatcher.promote_next_queued_turn().unwrap());
        let late = json!({
            "type": "withdraw", "command_id": "late-withdraw",
            "payload": {"queue_id":"second-queue"},
        });
        let rejected = submit(late.clone()).await.unwrap().into_response();
        assert_eq!(rejected.status(), StatusCode::CONFLICT);
        let rejected = response_json(rejected).await;
        assert_eq!(rejected["code"], "queue_item_claimed");
        assert_eq!(rejected["data"]["current_turn"]["id"], "second-queue");
        let replay = submit(late).await.unwrap().into_response();
        assert_eq!(replay.status(), StatusCode::CONFLICT);
        assert_eq!(response_json(replay).await, rejected);
        let receipt = super::domain_command_result(
            Path((session_id.clone(), "late-withdraw".into())),
            headers,
            State(Arc::clone(&state)),
        )
        .await
        .unwrap()
        .into_response();
        assert_eq!(response_json(receipt).await["data"], rejected["data"]);
    }

    #[tokio::test]
    async fn domain_turn_handler_rejects_second_active_turn() {
        let state = test_state("domain-active-turn-conflict").await;
        let session_id = create_api_test_session(&state, "active-conflict").await;
        let headers = authorized_headers(&state).await;
        let command = |suffix: &str| CreateTurnCommand {
            body_parts: None,
            command_id: format!("command-{suffix}"),
            turn_id: format!("turn-{suffix}"),
            user_message_id: format!("user-{suffix}"),
            content: format!("message {suffix}"),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        state
            .create_domain_turn(&session_id, &command("first"))
            .await
            .expect("first turn should become active");

        let result = create_domain_turn(
            axum::extract::Path(session_id.clone()),
            headers,
            State(Arc::clone(&state)),
            Json(command("second")),
        )
        .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("second active turn should conflict"),
        };
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert!(error.message.contains("active turn"));
        let snapshot = state
            .domain_session_state(&session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.turns.len(), 1);
        assert_eq!(
            snapshot.session.active_turn_id.as_deref(),
            Some("turn-first")
        );
    }

    #[tokio::test]
    async fn domain_session_list_handler_filters_by_project() {
        let state = test_state("domain-list-project-filter").await;
        let first_project = state
            .create_project(CreateProjectInput {
                name: "First project".to_string(),
                root_path: std::env::temp_dir()
                    .join("first")
                    .to_string_lossy()
                    .to_string(),
            })
            .await;
        let second_project = state
            .create_project(CreateProjectInput {
                name: "Second project".to_string(),
                root_path: std::env::temp_dir()
                    .join("second")
                    .to_string_lossy()
                    .to_string(),
            })
            .await;
        let first_session = format!("first-session-{}", uuid::Uuid::new_v4());
        let second_session = format!("second-session-{}", uuid::Uuid::new_v4());
        for (session_id, project_id) in [
            (first_session.clone(), first_project.id.clone()),
            (second_session.clone(), second_project.id.clone()),
        ] {
            state
                .create_session(CreateSessionInput {
                    client_session_id: session_id,
                    project_id,
                    title: Some("Session".to_string()),
                    agent: AgentKind::Custom,
                    brief_reply_mode: false,
                    approval_mode: Default::default(),
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                })
                .await
                .unwrap();
        }
        let headers = authorized_headers(&state).await;
        let response = list_domain_sessions(
            Query(super::DomainSessionListQuery {
                project_id: Some(first_project.id),
                profile_id: None,
            }),
            headers,
            State(state),
        )
        .await
        .expect("filtered list should load")
        .into_response();
        let json = response_json(response).await;
        let sessions = json["data"].as_array().unwrap();
        assert!(
            sessions
                .iter()
                .any(|session| session["id"] == first_session && session["app_created"] == true)
        );
        assert!(
            !sessions
                .iter()
                .any(|session| session["id"] == second_session)
        );
    }

    #[tokio::test]
    async fn domain_read_state_handler_clears_legacy_and_domain_unread() {
        let state = test_state("domain-read-state").await;
        let triggered = state
            .trigger_client_message(TriggerClientMessageInput {
                content: "unread reply".to_string(),
                project_name: Some("Inbox".to_string()),
                project_id: Some("read-state-project".to_string()),
                title: Some("Unread session".to_string()),
            })
            .await
            .unwrap();
        let session_id = triggered.session.id;
        assert_eq!(
            state
                .get_session(&session_id)
                .await
                .unwrap()
                .session
                .unread_count,
            1
        );
        assert_eq!(
            state
                .domain_session_state(&session_id)
                .await
                .unwrap()
                .unwrap()
                .session
                .unread_count,
            1
        );
        let headers = authorized_headers(&state).await;
        let response = mark_domain_session_read(
            axum::extract::Path(session_id.clone()),
            headers,
            State(Arc::clone(&state)),
        )
        .await
        .expect("read state should update")
        .into_response();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            state
                .get_session(&session_id)
                .await
                .unwrap()
                .session
                .unread_count,
            0
        );
        assert_eq!(
            state
                .domain_session_state(&session_id)
                .await
                .unwrap()
                .unwrap()
                .session
                .unread_count,
            0
        );
    }

    #[tokio::test]
    async fn domain_turn_handler_preserves_attachments_and_builds_provider_markdown() {
        let state = test_state("domain-turn-attachments").await;
        let session_id = create_api_test_session(&state, "attachments").await;
        let headers = authorized_headers(&state).await;
        let attachments = vec![
            Attachment {
                attachment_id: None,
                label: None,
                id: "image-1".to_string(),
                kind: "image".to_string(),
                file_name: "screen.png".to_string(),
                content_type: "image/png".to_string(),
                size_bytes: 10,
                url: "http://localhost/uploads/screen.png".to_string(),
                provider_reference: None,
            },
            Attachment {
                attachment_id: None,
                label: None,
                id: "file-1".to_string(),
                kind: "file".to_string(),
                file_name: "notes.txt".to_string(),
                content_type: "text/plain".to_string(),
                size_bytes: 20,
                url: "http://localhost/uploads/notes.txt".to_string(),
                provider_reference: None,
            },
        ];
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: uuid::Uuid::new_v4().to_string(),
            turn_id: uuid::Uuid::new_v4().to_string(),
            user_message_id: uuid::Uuid::new_v4().to_string(),
            content: "inspect files".to_string(),
            attachments: attachments.clone(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        let response = create_domain_turn(
            axum::extract::Path(session_id.clone()),
            headers,
            State(Arc::clone(&state)),
            Json(command),
        )
        .await
        .unwrap()
        .into_response();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let messages = state.list_messages(&session_id).await.unwrap_or_default();
                if messages.iter().any(|message| {
                    message
                        .content
                        .contains("![screen.png](http://localhost/uploads/screen.png)")
                        && message
                            .content
                            .contains("[notes.txt](http://localhost/uploads/notes.txt)")
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("provider input should include attachment markdown");
        let snapshot = state
            .domain_session_state(&session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.turns[0].user_message.attachments.len(), 2);
        assert_eq!(
            snapshot.turns[0].user_message.attachments[0].id,
            attachments[0].id
        );
        assert_eq!(
            snapshot.turns[0].user_message.attachments[1].id,
            attachments[1].id
        );
    }

    #[tokio::test]
    async fn session_event_handler_rejects_unknown_session() {
        let state = test_state("session-events-missing").await;
        let headers = authorized_headers(&state).await;
        let error = session_events(
            axum::extract::Path("missing-session".to_string()),
            headers,
            State(state),
        )
        .await
        .expect_err("unknown session should be rejected");
        assert_eq!(error.status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn global_session_event_handler_starts_with_sync_required() {
        let state = test_state("global-session-events").await;
        let headers = authorized_headers(&state).await;
        let response = all_session_events(headers, State(state))
            .await
            .expect("global event stream should start")
            .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let mut stream = response.into_body().into_data_stream();
        let first = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .expect("initial SSE event should arrive")
        .expect("SSE stream should not end")
        .expect("SSE chunk should be readable");
        let text = String::from_utf8_lossy(&first);
        assert!(text.contains("sync.required"));
        assert!(text.contains("sync_required"));
    }

    #[tokio::test]
    async fn disabled_direct_grant_ends_idle_and_buffered_session_streams() {
        use crate::client_auth_store::{ClientAuthStore, GrantAction};
        use futures_util::StreamExt;
        let path = test_path("stream-revocation");
        let mut state = test_state("stream-revocation").await;
        Arc::get_mut(&mut state)
            .unwrap()
            .set_client_auth_path_for_test(path.clone())
            .await;
        let headers = authorized_headers(&state).await;
        let owner = ClientAuthStore::load_from_path(path.clone()).await;
        let request = owner.list().await.unwrap().pop().unwrap();
        let mut idle = all_session_events(headers.clone(), State(state.clone()))
            .await
            .unwrap()
            .into_response()
            .into_body()
            .into_data_stream();
        assert!(idle.next().await.unwrap().is_ok());
        let mut buffered = all_session_events(headers, State(state))
            .await
            .unwrap()
            .into_response()
            .into_body()
            .into_data_stream();
        owner
            .change_grant(&request.request_id, GrantAction::Disable)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), buffered.next())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(4), idle.next())
                .await
                .unwrap()
                .is_none()
        );
        tokio::fs::remove_file(path.with_extension("lock"))
            .await
            .unwrap();
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn cancel_handler_rejects_unknown_session() {
        let state = test_state("cancel-missing-session").await;
        let headers = authorized_headers(&state).await;
        let result = cancel_session_reply(
            axum::extract::Path("missing-session".to_string()),
            headers,
            State(state),
        )
        .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("unknown session cancellation should fail"),
        };
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("unknown session"));
    }

    #[tokio::test]
    async fn global_session_event_handler_streams_live_session_updates() {
        let state = test_state("global-session-live-events").await;
        let headers = authorized_headers(&state).await;
        let response = all_session_events(headers, State(Arc::clone(&state)))
            .await
            .expect("global event stream should start")
            .into_response();
        let mut stream = response.into_body().into_data_stream();
        let initial = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .expect("initial SSE event should arrive")
        .expect("SSE stream should not end")
        .expect("SSE chunk should be readable");
        assert!(String::from_utf8_lossy(&initial).contains("sync.required"));

        let session_id = create_api_test_session(&state, "live-event").await;
        let update = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .expect("live SSE event should arrive")
        .expect("SSE stream should remain open")
        .expect("SSE chunk should be readable");
        let text = String::from_utf8_lossy(&update);
        assert!(text.contains("session.snapshot"));
        assert!(text.contains(&session_id));
    }

    #[tokio::test]
    async fn cancel_handler_finishes_cleanup_after_client_disconnects() {
        let state = test_state("cancel-disconnect").await;
        let id = create_api_test_session(&state, "disconnect").await;
        let headers = authorized_headers(&state).await;
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let provider = tokio::spawn(std::future::pending::<()>());
        state.set_cancel_sender(&id, sender).await;
        state
            .set_turn_abort(&id, Some(provider.abort_handle()))
            .await;

        let request = tokio::spawn(cancel_session_reply(
            axum::extract::Path(id),
            headers,
            State(state),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .expect("cancel was not delivered")
            .expect("cancel sender closed");
        request.abort();
        let _ = request.await;

        let result = tokio::time::timeout(std::time::Duration::from_secs(15), provider)
            .await
            .expect("provider remained alive after the grace period");
        assert!(result.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn cancel_handler_interrupts_active_v2_turn() {
        let state = test_state("cancel-active-domain-turn").await;
        let session_id = create_api_test_session(&state, "cancel-active").await;
        let headers = authorized_headers(&state).await;
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: uuid::Uuid::new_v4().to_string(),
            turn_id: uuid::Uuid::new_v4().to_string(),
            user_message_id: uuid::Uuid::new_v4().to_string(),
            content: "cancel active turn".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        let created = create_domain_turn(
            axum::extract::Path(session_id.clone()),
            headers.clone(),
            State(Arc::clone(&state)),
            Json(command.clone()),
        )
        .await
        .expect("turn should be accepted")
        .into_response();
        assert_eq!(created.status(), StatusCode::ACCEPTED);

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !state.turn_in_flight_for_test(&session_id).await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("turn should enter runtime");
        let cancelled = cancel_session_reply(
            axum::extract::Path(session_id.clone()),
            headers,
            State(Arc::clone(&state)),
        )
        .await
        .expect("cancel should succeed")
        .into_response();
        assert_eq!(cancelled.status(), StatusCode::OK);
        let json = response_json(cancelled).await;
        assert_eq!(json["data"]["cancelled"], true);

        let snapshot = state
            .domain_session_state(&session_id)
            .await
            .unwrap()
            .unwrap();
        assert!(snapshot.session.active_turn_id.is_none());
        assert!(matches!(
            snapshot.turns[0].status,
            crate::session_domain::TurnStatus::Cancelled
                | crate::session_domain::TurnStatus::Completed
        ));
        assert!(!state.turn_in_flight_for_test(&session_id).await);
    }

    #[tokio::test]
    async fn approval_handler_forwards_choice_and_restores_running_state() {
        let state = test_state("approval-handler").await;
        let session_id = create_api_test_session(&state, "approval").await;
        let headers = authorized_headers(&state).await;
        let request = ApprovalRequest {
            request_id: uuid::Uuid::new_v4().to_string(),
            cwd: None,
            kind: ApprovalKind::CommandExecution,
            command: Some("cargo test".to_string()),
            reason: Some("run project tests".to_string()),
            auto_approval_reason: None,
            auto_approval_reason_kind: None,
            allow_accept_for_session: true,
            allow_cancel: true,
            resolvable: true,
        };
        let (approval_tx, mut approval_rx) = tokio::sync::mpsc::unbounded_channel();
        state.set_approval_sender(&session_id, approval_tx).await;
        state.raise_approval(&session_id, request.clone()).await;
        let awaiting = state.get_session(&session_id).await.unwrap();
        assert!(matches!(
            awaiting.session.status,
            crate::models::SessionStatus::AwaitingApproval
        ));
        assert_eq!(
            awaiting
                .session
                .pending_approval
                .as_ref()
                .map(|pending| pending.request_id.as_str()),
            Some(request.request_id.as_str())
        );

        let response = resolve_approval(
            axum::extract::Path((session_id.clone(), request.request_id.clone())),
            headers,
            State(Arc::clone(&state)),
            Json(ApprovalDecisionInput {
                choice: ApprovalChoice::Accept,
            }),
        )
        .await
        .expect("approval should be forwarded")
        .into_response();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(matches!(
            approval_rx.recv().await,
            Some(ApprovalChoice::Accept)
        ));

        state
            .resolve_approval(&session_id, &request.request_id, ApprovalChoice::Accept)
            .await;
        let resolved = state.get_session(&session_id).await.unwrap();
        assert!(matches!(
            resolved.session.status,
            crate::models::SessionStatus::Running
        ));
        assert!(resolved.session.pending_approval.is_none());

        // A late provider acknowledgement must not clear the next request.
        let mut next_request = request.clone();
        next_request.request_id = uuid::Uuid::new_v4().to_string();
        state
            .raise_approval(&session_id, next_request.clone())
            .await;
        state
            .resolve_approval(&session_id, &request.request_id, ApprovalChoice::Accept)
            .await;
        let awaiting_next = state.get_session(&session_id).await.unwrap();
        assert_eq!(
            awaiting_next.session.pending_approval.unwrap().request_id,
            next_request.request_id
        );
    }

    #[tokio::test]
    async fn pi_extension_ui_handler_routes_response_by_session_and_request_id() {
        let state = test_state("pi-ui-handler").await;
        let session_id = create_api_test_session(&state, "pi-ui").await;
        let request_id = uuid::Uuid::new_v4().to_string();
        let receiver = state
            .request_pi_extension_ui(
                &session_id,
                PiExtensionUiRequest {
                    request_id: request_id.clone(),
                    method: "confirm".to_string(),
                    payload: serde_json::json!({"title": "Allow access?"}),
                    extension_id: Some("test-extension".to_string()),
                    timeout_ms: Some(30_000),
                },
            )
            .await
            .expect("request should be registered");
        let duplicate = state
            .request_pi_extension_ui(
                &session_id,
                PiExtensionUiRequest {
                    request_id: request_id.clone(),
                    method: "confirm".to_string(),
                    payload: serde_json::json!({}),
                    extension_id: None,
                    timeout_ms: Some(30_000),
                },
            )
            .await;
        assert_eq!(
            duplicate.expect_err("duplicate request should fail"),
            "duplicate Pi extension UI request id"
        );

        let response = resolve_pi_extension_ui(
            axum::extract::Path((session_id, request_id)),
            authorized_headers(&state).await,
            State(Arc::clone(&state)),
            Json(PiExtensionUiResponseInput {
                value: Some(serde_json::json!({"allow": true, "persist": false})),
                cancelled: false,
            }),
        )
        .await
        .expect("response should be routed")
        .into_response();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        let resolved = receiver.await.expect("handler should receive response");
        assert_eq!(
            resolved.value,
            Some(serde_json::json!({"allow": true, "persist": false}))
        );
        assert!(!resolved.cancelled);
    }

    #[tokio::test]
    async fn domain_session_handlers_restore_persisted_session_after_restart() {
        let settings_path = test_path("restart-handler-settings");
        let runtime_path = test_path("restart-handler-runtime");
        let metadata_path = test_path("restart-handler-metadata");
        let initial = Arc::new(
            AppState::new_with_paths(
                settings_path.clone(),
                runtime_path.clone(),
                metadata_path.clone(),
            )
            .await,
        );
        let project = initial
            .create_project(CreateProjectInput {
                name: "Restart project".to_string(),
                root_path: std::env::temp_dir().to_string_lossy().to_string(),
            })
            .await;
        let session_id = format!("restart-session-{}", uuid::Uuid::new_v4());
        initial
            .create_session(CreateSessionInput {
                client_session_id: session_id.clone(),
                project_id: project.id,
                title: Some("Persistent API session".to_string()),
                agent: AgentKind::Custom,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .expect("session should persist");
        drop(initial);

        let restored =
            Arc::new(AppState::new_with_paths(settings_path, runtime_path, metadata_path).await);
        let headers = authorized_headers(&restored).await;
        let detail = domain_session_state(
            axum::extract::Path(session_id.clone()),
            Query(super::DomainStateQuery {
                limit: 50,
                before_sequence: None,
                format: None,
            }),
            headers.clone(),
            State(Arc::clone(&restored)),
        )
        .await
        .expect("restored detail should load")
        .into_response();
        assert_eq!(detail.status(), StatusCode::OK);
        let detail_json = response_json(detail).await;
        assert_eq!(detail_json["data"]["session"]["id"], session_id);
        assert_eq!(
            detail_json["data"]["session"]["title"],
            "Persistent API session"
        );

        let list = list_domain_sessions(
            Query(super::DomainSessionListQuery {
                project_id: None,
                profile_id: None,
            }),
            headers,
            State(restored),
        )
        .await
        .expect("restored list should load")
        .into_response();
        let list_json = response_json(list).await;
        assert!(
            list_json["data"]
                .as_array()
                .unwrap()
                .iter()
                .any(|session| session["id"] == session_id)
        );
    }

    #[tokio::test]
    async fn ag_ui_sse_negotiates_replays_and_reports_invalid_positions() {
        use futures_util::StreamExt;
        use std::time::Duration;

        let state = test_state("ag-ui-sse").await;
        let id = create_api_test_session(&state, "ag-ui-sse").await;
        let headers = authorized_headers(&state).await;
        let snapshot = super::domain_session_state(
            axum::extract::Path(id.clone()),
            Query(super::DomainStateQuery {
                limit: 50,
                before_sequence: None,
                format: Some("ag-ui-v1".into()),
            }),
            headers.clone(),
            State(Arc::clone(&state)),
        )
        .await
        .unwrap()
        .into_response();
        let snapshot = response_json(snapshot).await;
        let cursor: crate::session_ag_ui::Cursor = snapshot["data"]["cursor"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(snapshot["data"]["format"], "ag-ui-v1");
        assert_eq!(snapshot["data"]["capabilities"]["durable_commands"], true);
        assert_eq!(snapshot["data"]["capabilities"]["ag_ui_events_v1"], true);

        let open = |after: Option<String>, headers| {
            super::domain_session_events(
                axum::extract::Path(id.clone()),
                Query(super::DomainEventQuery {
                    after,
                    format: Some("ag-ui-v1".into()),
                }),
                headers,
                State(Arc::clone(&state)),
            )
        };
        let ahead = open(
            Some(format!("{}.{}", cursor.epoch, cursor.sequence + 10)),
            headers.clone(),
        )
        .await;
        assert_eq!(ahead.err().unwrap().status, StatusCode::CONFLICT);
        let expired = open(
            Some("ffffffffffffffffffffffffffffffff.0".into()),
            headers.clone(),
        )
        .await;
        assert_eq!(expired.err().unwrap().status, StatusCode::GONE);
        let malformed = open(Some("17".into()), headers.clone()).await;
        assert_eq!(malformed.err().unwrap().status, StatusCode::BAD_REQUEST);

        let mut stream_headers = headers.clone();
        stream_headers.insert("last-event-id", cursor.to_string().parse().unwrap());
        let response = open(None, stream_headers).await.unwrap().into_response();
        let mut stream = response.into_body().into_data_stream();
        let command = serde_json::from_value(serde_json::json!({
            "command_id":"ag-command", "turn_id":"ag-turn", "user_message_id":"ag-user",
            "content":"请检查登录", "input_mode":"text",
        }))
        .unwrap();
        state.create_domain_turn(&id, &command).await.unwrap();
        let stale = super::submit_session_command(
            axum::extract::Path(id.clone()),
            headers.clone(),
            State(Arc::clone(&state)),
            Json(serde_json::from_value(serde_json::json!({
                "command_id": "old-unknown", "type": "enqueue", "log_epoch": "ffffffffffffffffffffffffffffffff",
                "payload": {"message_id":"uncertain-message", "content":"do not dispatch twice"},
            })).unwrap()),
        ).await.unwrap().into_response();
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(response_json(stale).await["code"], "stale_log_epoch");
        assert!(
            state
                .domain_command_result(&id, "old-unknown")
                .unwrap()
                .is_none()
        );
        assert!(
            state
                .domain_session_state(&id)
                .await
                .unwrap()
                .unwrap()
                .queued
                .is_empty()
        );
        let read = |chunk: axum::body::Bytes| {
            let text = String::from_utf8(chunk.to_vec()).unwrap();
            let id = text
                .lines()
                .find_map(|line| line.strip_prefix("id: "))
                .unwrap()
                .to_owned();
            let data = text
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap();
            (id, serde_json::from_str::<Value>(data).unwrap())
        };
        let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let first = read(first);
        assert_eq!(first.0, format!("{}.{}", cursor.epoch, cursor.sequence + 1));
        assert_eq!(
            first.1["value"]["turn"]["user_message"]["content"],
            "请检查登录"
        );
        assert_eq!(first.1["value"]["commandId"], "ag-command");
        assert_eq!(first.1["type"], "CUSTOM");

        let mut replay_headers = headers;
        replay_headers.insert(
            "last-event-id",
            "ffffffffffffffffffffffffffffffff.0".parse().unwrap(),
        );
        let replay = open(Some(cursor.to_string()), replay_headers)
            .await
            .unwrap()
            .into_response();
        let second = tokio::time::timeout(
            Duration::from_secs(2),
            replay.into_body().into_data_stream().next(),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(read(second), first);
    }

    #[tokio::test]
    async fn domain_session_event_handler_rejects_future_cursor() {
        let state = test_state("domain-events-future-cursor").await;
        let session_id = create_api_test_session(&state, "future-cursor").await;
        let headers = authorized_headers(&state).await;
        let result = domain_session_events(
            axum::extract::Path(session_id),
            Query(super::DomainEventQuery {
                after: Some(i64::MAX.to_string()),
                format: None,
            }),
            headers,
            State(state),
        )
        .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("future cursor should require a state reload"),
        };
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert!(error.message.contains("cursor is ahead"));
    }

    #[tokio::test]
    async fn domain_session_events_replay_every_backlog_event_in_cursor_order() {
        let state = test_state("domain-events-ordered-replay").await;
        let session_id = create_api_test_session(&state, "ordered-replay").await;
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "ordered-command".to_string(),
            turn_id: "ordered-turn".to_string(),
            user_message_id: "ordered-user".to_string(),
            content: "ordered replay".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        state
            .create_domain_turn(&session_id, &command)
            .await
            .expect("turn should create a second durable event");
        let headers = authorized_headers(&state).await;
        let response = domain_session_events(
            axum::extract::Path(session_id),
            Query(super::DomainEventQuery {
                after: Some("0".into()),
                format: None,
            }),
            headers,
            State(state),
        )
        .await
        .expect("SSE stream should open")
        .into_response();
        let mut stream = response.into_body().into_data_stream();
        let mut ids = Vec::new();
        for _ in 0..2 {
            let chunk = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                futures_util::StreamExt::next(&mut stream),
            )
            .await
            .expect("backlog SSE event should arrive")
            .expect("stream should remain open")
            .expect("SSE chunk should be readable");
            let text = String::from_utf8_lossy(&chunk);
            let id = text
                .lines()
                .find_map(|line| line.strip_prefix("id: "))
                .expect("SSE event should have an id")
                .parse::<i64>()
                .expect("SSE id should be numeric");
            ids.push(id);
        }
        assert_eq!(ids, vec![1, 2]);
    }

    #[tokio::test]
    async fn domain_session_events_deliver_the_first_live_event_after_the_cursor() {
        let state = test_state("domain-events-live-boundary").await;
        let session_id = create_api_test_session(&state, "live-boundary").await;
        let cursor = state
            .domain_session_state(&session_id)
            .await
            .expect("domain state should load")
            .expect("session should exist")
            .cursor;
        let headers = authorized_headers(&state).await;
        let response = domain_session_events(
            axum::extract::Path(session_id.clone()),
            Query(super::DomainEventQuery {
                after: Some(cursor.to_string()),
                format: None,
            }),
            headers,
            State(Arc::clone(&state)),
        )
        .await
        .expect("SSE stream should open")
        .into_response();
        let mut stream = response.into_body().into_data_stream();
        state
            .create_domain_turn(
                &session_id,
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "live-boundary-command".to_string(),
                    turn_id: "live-boundary-turn".to_string(),
                    user_message_id: "live-boundary-user".to_string(),
                    content: "live event".to_string(),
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
            .expect("turn should create a live event");
        let chunk = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .expect("live SSE event should arrive")
        .expect("stream should remain open")
        .expect("SSE chunk should be readable");
        let text = String::from_utf8_lossy(&chunk);
        assert!(text.contains(&format!("id: {}", cursor + 1)));
        assert!(text.contains("turn.accepted"));
        assert!(text.contains("\"coalesced\":false"));
        assert!(text.contains("live-boundary-turn"));
    }

    #[tokio::test]
    async fn failed_domain_event_hydration_emits_reset_event() {
        let state = test_state("domain-event-hydration-reset").await;
        let event = crate::session_domain::SessionDomainEvent {
            event_id: 42,
            session_id: "missing-session".to_string(),
            session_version: 7,
            turn_id: Some("missing-turn".to_string()),
            event_type: "turn.status_changed".to_string(),
            entity_id: None,
            entity_revision: None,
            payload: serde_json::json!({}),
            created_at: chrono::Utc::now(),
        };
        let response = axum::response::Sse::new(tokio_stream::once(
            hydrate_domain_sse_event_or_reset(&state, event, true),
        ))
        .into_response();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("SSE body should load");
        let body = String::from_utf8(body.to_vec()).expect("SSE body should be UTF-8");

        assert!(body.contains("stream.reset_required"));
        assert!(body.contains("id: 42"));
    }

    #[tokio::test]
    async fn idle_event_streams_end_when_the_bridge_drains() {
        use futures_util::StreamExt;

        let state = test_state("event-stream-shutdown").await;
        let headers = authorized_headers(&state).await;
        let mut events = Box::pin(super::guard_session_stream(
            futures_util::stream::iter([1]).chain(futures_util::stream::pending()),
            headers.clone(),
            state.clone(),
        ));
        assert_eq!(events.next().await, Some(1));
        let waiting = events.next();
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());

        state.close_session_streams();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
                .await
                .unwrap()
                .is_none()
        );

        let mut late_events = Box::pin(super::guard_session_stream(
            futures_util::stream::iter([1]),
            headers,
            state,
        ));
        assert_eq!(late_events.next().await, None);
    }

    #[tokio::test]
    async fn session_event_replay_is_isolated_to_requested_session() {
        let state = test_state("session-event-replay-isolation").await;
        let first_session = create_api_test_session(&state, "replay-first").await;
        let second_session = create_api_test_session(&state, "replay-second").await;
        let mut headers = authorized_headers(&state).await;
        headers.insert("last-event-id", "0".parse().unwrap());

        let response = session_events(
            axum::extract::Path(second_session.clone()),
            headers,
            State(state),
        )
        .await
        .expect("session replay should start")
        .into_response();
        let mut stream = response.into_body().into_data_stream();
        let replay = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .expect("replayed event should arrive")
        .expect("SSE stream should remain open")
        .expect("SSE replay chunk should be readable");
        let text = String::from_utf8_lossy(&replay);
        assert!(text.contains("session.snapshot"));
        assert!(text.contains(&second_session));
        assert!(!text.contains(&first_session));
    }

    #[tokio::test]
    async fn session_event_replay_preserves_event_id_order() {
        let state = test_state("session-event-replay-order").await;
        let session_id = create_api_test_session(&state, "replay-order").await;
        state.publish_event(SessionEvent::MessageCreated(ChatMessage {
            assistant_phase: None,
            id: "replay-message".to_string(),
            session_id: session_id.clone(),
            role: MessageRole::Assistant,
            content: "ordered event".to_string(),
            created_at: chrono::Utc::now(),
        }));
        let mut headers = authorized_headers(&state).await;
        headers.insert("last-event-id", "0".parse().unwrap());
        let response = session_events(axum::extract::Path(session_id), headers, State(state))
            .await
            .expect("legacy SSE replay should open")
            .into_response();
        let mut stream = response.into_body().into_data_stream();
        let mut ids = Vec::new();
        for _ in 0..2 {
            let chunk = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                futures_util::StreamExt::next(&mut stream),
            )
            .await
            .expect("replayed SSE event should arrive")
            .expect("SSE stream should remain open")
            .expect("SSE chunk should be readable");
            let text = String::from_utf8_lossy(&chunk);
            ids.push(
                text.lines()
                    .find_map(|line| line.strip_prefix("id: "))
                    .expect("SSE event should have an id")
                    .parse::<u64>()
                    .expect("SSE id should be numeric"),
            );
        }
        assert_eq!(ids, vec![1, 2]);
    }

    fn mock_kiro_acp_script_path() -> PathBuf {
        let path = std::env::temp_dir().join("omni-code-bridge-api-mock-kiro-acp.py");
        std::fs::write(
            &path,
            r#"#!/usr/bin/env python3
import json
import sys

scenario = sys.argv[1] if len(sys.argv) > 1 else "probe-success"

def write(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    value = json.loads(line)
    request_id = value.get("id")
    method = value.get("method", "")

    if method == "initialize":
        write({"jsonrpc": "2.0", "id": request_id, "result": {"protocolVersion": 1, "serverInfo": {"name": "mock-kiro-acp", "version": "test"}}})
    elif method == "session/new":
        write({"jsonrpc": "2.0", "id": request_id, "result": {"sessionId": "kiro-probe-session"}})
    elif method == "session/prompt" and scenario == "probe-success":
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "AgentMessageChunk", "chunk": {"text": "probe ok"}}})
        write({"jsonrpc": "2.0", "method": "session/notification", "params": {"type": "TurnEnd", "status": "completed"}})
        write({"jsonrpc": "2.0", "id": request_id, "result": {}})
        sys.exit(0)
    else:
        write({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32601, "message": f"unsupported mock method: {method}"}})
"#,
        )
        .expect("mock Kiro ACP script should be written");
        path
    }

    #[test]
    fn resolves_file_inside_root() {
        let root = test_dir("file-api-inside");
        let nested = root.join("nested");
        fs::create_dir_all(&nested).unwrap();
        let file_path = nested.join("note.txt");
        fs::write(&file_path, "hello").unwrap();

        let canonical_root = fs::canonicalize(&root).unwrap();
        let resolved =
            resolve_path_within_root(&canonical_root, Path::new("nested/note.txt")).unwrap();

        assert_eq!(resolved, fs::canonicalize(file_path).unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn blocks_parent_path_escape() {
        let base = test_dir("file-api-scope");
        let root = base.join("project");
        fs::create_dir_all(&root).unwrap();
        let outside = base.join("secret.txt");
        fs::write(&outside, "secret").unwrap();

        let canonical_root = fs::canonicalize(&root).unwrap();
        let error =
            resolve_path_within_root(&canonical_root, Path::new("../secret.txt")).unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn file_completion_normalizes_relative_prefix() {
        assert_eq!(normalize_completion_prefix(" src/api").unwrap(), "src/api");
        assert_eq!(
            normalize_completion_prefix("./src/api.rs").unwrap(),
            "src/api.rs"
        );
        assert_eq!(normalize_completion_prefix("src/").unwrap(), "src/");
    }

    #[test]
    fn file_completion_rejects_absolute_and_parent_prefixes() {
        let absolute = normalize_completion_prefix("/tmp").unwrap_err();
        assert_eq!(absolute.status, StatusCode::BAD_REQUEST);

        let parent = normalize_completion_prefix("../secret").unwrap_err();
        assert_eq!(parent.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn file_completion_search_scope_uses_prefix_parent_directory() {
        let root = test_dir("file-api-completion-scope");
        let src = root.join("src");
        fs::create_dir_all(&src).unwrap();

        let canonical_root = fs::canonicalize(&root).unwrap();
        let (search_dir, file_prefix) = completion_search_scope(&canonical_root, "src/ap").unwrap();

        assert_eq!(search_dir, fs::canonicalize(src).unwrap());
        assert_eq!(file_prefix, "ap");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_completion_lists_matching_files_and_directories() {
        let root = test_dir("file-api-completion-list");
        let src = root.join("src");
        let docs = root.join("docs");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&docs).unwrap();
        fs::write(src.join("api.rs"), "").unwrap();
        fs::write(src.join("app.rs"), "").unwrap();
        fs::write(src.join("main.rs"), "").unwrap();

        let canonical_root = fs::canonicalize(&root).unwrap();
        let items = list_completion_items(
            &canonical_root,
            &FileCompletionQuery {
                prefix: "src/ap".to_string(),
                project_id: None,
                session_id: None,
                limit: Some(10),
            },
        )
        .unwrap();

        let paths = items
            .iter()
            .map(|item| item.path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(paths, vec!["src/api.rs", "src/app.rs"]);
        assert!(items.iter().all(|item| !item.is_dir));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_completion_appends_slash_for_directories() {
        let root = test_dir("file-api-completion-dir");
        let src = root.join("src");
        fs::create_dir_all(src.join("api")).unwrap();
        fs::write(src.join("app.rs"), "").unwrap();

        let canonical_root = fs::canonicalize(&root).unwrap();
        let items = list_completion_items(
            &canonical_root,
            &FileCompletionQuery {
                prefix: "src/ap".to_string(),
                project_id: None,
                session_id: None,
                limit: Some(10),
            },
        )
        .unwrap();

        let paths = items
            .iter()
            .map(|item| item.path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(paths, vec!["src/api/", "src/app.rs"]);
        assert!(
            items
                .iter()
                .any(|item| item.is_dir && item.path == "src/api/")
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn detects_text_and_image_content_types() {
        assert_eq!(
            content_type_for_path(Path::new("/tmp/readme.md")),
            "text/markdown; charset=utf-8"
        );
        assert_eq!(
            content_type_for_path(Path::new("/tmp/image.png")),
            "image/png"
        );
        assert_eq!(
            content_type_for_path(Path::new("/tmp/archive.bin")),
            "application/octet-stream"
        );
        assert_eq!(content_type_for_upload_name("photo.webp"), "image/webp");
    }

    #[test]
    fn upload_file_names_are_sanitized() {
        assert_eq!(
            sanitize_upload_file_name("../unsafe photo.png"),
            "unsafe_photo.png"
        );
        assert_eq!(sanitize_upload_file_name("..."), "upload.bin");
        assert_eq!(
            sanitize_upload_lookup_id("abc-123_file.png").as_deref(),
            Some("abc-123_file.png")
        );
        assert!(sanitize_upload_lookup_id("../secret").is_none());
        assert!(sanitize_upload_lookup_id("nested/file.png").is_none());
    }

    #[test]
    fn upload_urls_and_directory_are_stable() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "127.0.0.1:8787".parse().unwrap());
        assert_eq!(
            absolute_url_from_headers(&headers, "/uploads/file.png"),
            "http://127.0.0.1:8787/uploads/file.png"
        );
        headers.insert("x-forwarded-proto", "https".parse().unwrap());
        headers.insert("x-forwarded-host", "bridge.example.com".parse().unwrap());
        assert_eq!(
            absolute_url_from_headers(&headers, "/uploads/file.png"),
            "https://bridge.example.com/uploads/file.png"
        );
        assert_eq!(
            uploads_dir().file_name().and_then(|value| value.to_str()),
            Some("uploads")
        );
        let stored_path = uploads_dir().join("file.png");
        assert!(stored_path.ends_with("uploads/file.png"));
    }

    #[test]
    fn session_snapshot_can_be_encoded_as_sse_initial_event() {
        let event = SessionEvent::SessionSnapshot(crate::models::SessionSummary {
            id: "session-1".to_string(),
            project_id: "project-1".to_string(),
            title: "Existing session".to_string(),
            agent: AgentKind::Codex,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            status: crate::models::SessionStatus::Interrupted,
            updated_at: chrono::Utc::now(),
            unread_count: 0,
            last_message_preview: Some("hello".to_string()),
            pending_approval: None,
            runtime_session_ref: Some("thread-1".to_string()),
            provider_id: None,
            reasoning_effort: None,
            model: None,
            profile_id: None,
            profile_name: None,
        });

        let (name, body) = encode_session_event(&event).expect("snapshot should encode");

        assert_eq!(name, "session.snapshot");
        assert!(body.contains("\"type\":\"session_snapshot\""));
        assert!(body.contains("\"id\":\"session-1\""));
    }

    #[test]
    fn global_session_stream_filters_high_frequency_detail_events() {
        let session_id = "session-global".to_string();
        assert!(global_session_event(&SessionEvent::SessionStatus(
            crate::models::SessionStatusEvent {
                session_id: session_id.clone(),
                status: crate::models::SessionStatus::Failed,
                error_message: Some("failed".to_string()),
            }
        )));
        assert!(!global_session_event(&SessionEvent::MessageDelta(
            crate::models::MessageDeltaEvent {
                session_id,
                message_id: "message-1".to_string(),
                delta: "partial".to_string(),
            }
        )));
    }

    #[test]
    fn agent_commands_summary_exposes_supported_slash_commands() {
        let codex = agent_commands_summary(AgentKind::Codex);
        assert!(
            codex
                .commands
                .iter()
                .any(|command| command.name == "/compact")
        );
        assert!(codex.commands.iter().any(|command| command.name == "/goal"));
        assert!(
            codex
                .commands
                .iter()
                .any(|command| command.name == "/model")
        );

        let claude = agent_commands_summary(AgentKind::ClaudeCode);
        assert!(
            claude
                .commands
                .iter()
                .any(|command| command.name == "/clear")
        );

        let opencode = agent_commands_summary(AgentKind::OpenCode);
        assert!(
            opencode
                .commands
                .iter()
                .any(|command| command.name == "/clear")
        );
        assert!(
            opencode
                .commands
                .iter()
                .any(|command| command.name == "/compact")
        );
        assert!(
            opencode
                .commands
                .iter()
                .any(|command| command.name == "/rename")
        );
    }

    #[tokio::test]
    async fn agent_commands_list_skills_for_the_session_or_selected_agent() {
        let root = test_path("agent-skills");
        for (folder, name) in [(".agents", "shared-fixture"), (".pi", "pi-fixture")] {
            let skill_dir = root.join(folder).join("skills").join(name);
            fs::create_dir_all(&skill_dir).unwrap();
            fs::write(
                skill_dir.join("SKILL.md"),
                format!("---\nname: {name}\ndescription: A test skill\n---\nTest instructions"),
            )
            .unwrap();
        }
        let mut state = AppState::new_with_paths(
            root.join("settings.json"),
            root.join("runtime.json"),
            root.join("metadata.json"),
        )
        .await;
        state
            .set_client_auth_path_for_test(root.join("client-auth.json"))
            .await;
        let state = Arc::new(state);
        let project = state
            .create_project(CreateProjectInput {
                name: "Agent skills".into(),
                root_path: root.to_string_lossy().into_owned(),
            })
            .await;
        let session = state
            .create_session(CreateSessionInput {
                client_session_id: uuid::Uuid::new_v4().to_string(),
                project_id: project.id.clone(),
                title: Some("Pi skills".into()),
                agent: AgentKind::Pi,
                brief_reply_mode: false,
                approval_mode: Default::default(),
                provider_id: None,
                reasoning_effort: None,
                model: None,
            })
            .await
            .unwrap();
        let headers = authorized_headers(&state).await;
        fs::write(
            root.join("metadata.agent-resources.json"),
            serde_json::json!({
                "global": {"pi": {"skills": {"mode": "off"}}},
                "sessions": {
                    (session.id.as_str()): {"skills": {"mode": "only", "names": ["pi-fixture"]}}
                },
            })
            .to_string(),
        )
        .unwrap();
        for (query, kind, includes_shared_skill, includes_pi_skill) in [
            (
                serde_json::json!({"session_id": session.id, "agent": "acp"}),
                "pi",
                false,
                true,
            ),
            (
                serde_json::json!({"project_id": project.id, "agent": "acp"}),
                "acp",
                true,
                false,
            ),
            (
                serde_json::json!({"project_id": project.id, "agent": "pi"}),
                "pi",
                false,
                false,
            ),
        ] {
            let response = super::list_agent_commands(
                headers.clone(),
                Query(serde_json::from_value(query).unwrap()),
                State(state.clone()),
            )
            .await
            .into_response();
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let result: Value = serde_json::from_slice(&body).unwrap();
            let groups = result["data"].as_array().unwrap();
            for group in groups {
                let commands = group["commands"].as_array().unwrap();
                assert_eq!(
                    commands
                        .iter()
                        .any(|command| command["name"] == "$shared-fixture"),
                    group["kind"] == kind && includes_shared_skill
                );
                assert_eq!(
                    commands
                        .iter()
                        .any(|command| command["name"] == "$pi-fixture"),
                    group["kind"] == kind && includes_pi_skill
                );
            }
        }
        fs::remove_dir_all(root).unwrap();
    }

    fn test_message(id: &str, role: MessageRole, content: &str) -> ChatMessage {
        ChatMessage {
            assistant_phase: None,
            id: id.to_string(),
            session_id: "session".to_string(),
            role,
            content: content.to_string(),
            created_at: chrono::Utc::now(),
        }
    }

    #[test]
    fn list_messages_supports_limit_and_cursors() {
        let messages = vec![
            test_message("first", MessageRole::User, "first"),
            test_message("second", MessageRole::Assistant, "second"),
            test_message("third", MessageRole::User, "third"),
        ];

        let page = paginate_messages(
            messages.clone(),
            MessageListQuery {
                limit: Some(2),
                before_id: None,
                after_id: None,
            },
        )
        .expect("request should succeed");
        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["second", "third"]
        );
        assert!(page.has_more);
        assert_eq!(page.next_cursor.as_deref(), Some("second"));

        let page = paginate_messages(
            messages.clone(),
            MessageListQuery {
                limit: Some(2),
                before_id: Some("third".to_string()),
                after_id: None,
            },
        )
        .expect("before_id request should succeed");
        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
        assert!(!page.has_more);
        assert_eq!(page.next_cursor, None);

        let page = paginate_messages(
            messages,
            MessageListQuery {
                limit: Some(1),
                before_id: None,
                after_id: Some("first".to_string()),
            },
        )
        .expect("after_id request should succeed");
        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["second"]
        );
        assert!(page.has_more);
        assert_eq!(page.next_cursor.as_deref(), Some("second"));
    }

    #[test]
    fn list_messages_default_page_includes_active_reply() {
        let messages = vec![
            test_message("old-user", MessageRole::User, "old"),
            test_message("new-user", MessageRole::User, "new"),
            test_message("active-reply", MessageRole::Assistant, "partial reply"),
        ];

        let page = paginate_messages(
            messages,
            MessageListQuery {
                limit: Some(2),
                before_id: None,
                after_id: None,
            },
        )
        .expect("request should succeed");

        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["new-user", "active-reply"]
        );
        assert!(page.has_more);
        assert_eq!(page.next_cursor.as_deref(), Some("new-user"));
        assert_eq!(page.messages[1].content, "partial reply");
    }

    #[test]
    fn list_messages_before_id_returns_adjacent_previous_page() {
        let messages = vec![
            test_message("first", MessageRole::User, "first"),
            test_message("second", MessageRole::Assistant, "second"),
            test_message("third", MessageRole::User, "third"),
            test_message("fourth", MessageRole::Assistant, "fourth"),
            test_message("fifth", MessageRole::User, "fifth"),
        ];

        let page = paginate_messages(
            messages,
            MessageListQuery {
                limit: Some(2),
                before_id: Some("fifth".to_string()),
                after_id: None,
            },
        )
        .expect("before_id request should succeed");

        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["third", "fourth"]
        );
        assert!(page.has_more);
        assert_eq!(page.next_cursor.as_deref(), Some("third"));
    }

    #[test]
    fn list_messages_rejects_invalid_cursor_combinations() {
        let messages = vec![test_message("only", MessageRole::User, "only")];

        let error = paginate_messages(
            messages.clone(),
            MessageListQuery {
                limit: Some(10),
                before_id: Some("a".to_string()),
                after_id: Some("b".to_string()),
            },
        )
        .expect_err("conflicting cursors should fail");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("cannot be used together"));

        let error = paginate_messages(
            messages,
            MessageListQuery {
                limit: Some(10),
                before_id: Some("missing".to_string()),
                after_id: None,
            },
        )
        .expect_err("unknown before_id should fail");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("unknown before_id"));
    }

    #[test]
    fn list_messages_limit_counts_agent_reply_segment_as_one_message() {
        let messages = vec![
            test_message("user-1", MessageRole::User, "u1"),
            test_message("assistant-1", MessageRole::Assistant, "a1"),
            test_message("system-1", MessageRole::System, "s1"),
            test_message("system-2", MessageRole::System, "s2"),
            test_message("user-2", MessageRole::User, "u2"),
            test_message("assistant-2", MessageRole::Assistant, "a2"),
        ];

        let page = paginate_messages(
            messages,
            MessageListQuery {
                limit: Some(2),
                before_id: None,
                after_id: None,
            },
        )
        .expect("request should succeed");

        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["user-2", "assistant-2"]
        );
        assert!(page.has_more);
        assert_eq!(page.next_cursor.as_deref(), Some("user-2"));
    }

    #[test]
    fn list_messages_limit_keeps_system_messages_in_agent_reply_segment() {
        let messages = vec![
            test_message("user-1", MessageRole::User, "u1"),
            test_message("assistant-1", MessageRole::Assistant, "a1"),
            test_message("user-2", MessageRole::User, "u2"),
            test_message("assistant-2", MessageRole::Assistant, "a2"),
            test_message("system-1", MessageRole::System, "s1"),
            test_message("system-2", MessageRole::System, "s2"),
        ];

        let page = paginate_messages(
            messages,
            MessageListQuery {
                limit: Some(2),
                before_id: None,
                after_id: None,
            },
        )
        .expect("request should keep trailing system messages");

        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["user-2", "assistant-2", "system-1", "system-2"]
        );
        assert!(page.has_more);
        assert_eq!(page.next_cursor.as_deref(), Some("user-2"));
    }

    #[test]
    fn list_messages_before_id_inside_agent_reply_does_not_split_segment() {
        let messages = vec![
            test_message("user-1", MessageRole::User, "u1"),
            test_message("assistant-1", MessageRole::Assistant, "a1"),
            test_message("system-1", MessageRole::System, "s1"),
            test_message("system-2", MessageRole::System, "s2"),
            test_message("user-2", MessageRole::User, "u2"),
            test_message("assistant-2", MessageRole::Assistant, "a2"),
            test_message("system-3", MessageRole::System, "s3"),
            test_message("system-4", MessageRole::System, "s4"),
            test_message("assistant-3", MessageRole::Assistant, "a3"),
            test_message("system-5", MessageRole::System, "s5"),
        ];

        let page = paginate_messages(
            messages,
            MessageListQuery {
                limit: Some(2),
                before_id: Some("system-5".to_string()),
                after_id: None,
            },
        )
        .expect("before_id should not split agent reply segments");

        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec!["assistant-1", "system-1", "system-2", "user-2"]
        );
        assert!(page.has_more);
        assert_eq!(page.next_cursor.as_deref(), Some("assistant-1"));
    }

    #[tokio::test]
    async fn agent_summary_exposes_descriptor_metadata() {
        let state = test_state("agent-summary-metadata").await;
        let codex = agent_summary(&state, AgentKind::Codex).await;
        assert_eq!(codex.id, "codex");
        assert_eq!(codex.label, "Codex");
        assert!(codex.default_selected);
        assert_eq!(codex.compatible_formats.len(), 1);
        assert!(matches!(
            codex.readiness,
            AgentReadiness::Ready
                | AgentReadiness::AttentionRequired
                | AgentReadiness::NotInstalled
        ));

        let claude = agent_summary(&state, AgentKind::ClaudeCode).await;
        assert!(claude.aliases.contains(&"claudecode".to_string()));
        assert!(!claude.default_selected);

        let acp = agent_summary(&state, AgentKind::Acp).await;
        assert_eq!(acp.id, "acp");
        assert_eq!(acp.compatible_formats.len(), 1);
        assert!(matches!(
            acp.readiness,
            AgentReadiness::Ready
                | AgentReadiness::AttentionRequired
                | AgentReadiness::NotInstalled
        ));
        assert!(acp.acp_diagnostic.is_none());

        let custom = agent_summary(&state, AgentKind::Custom).await;
        assert!(!custom.selectable);
        assert!(matches!(custom.readiness, AgentReadiness::NotInstalled));
        assert!(custom.acp_diagnostic.is_none());
    }

    #[tokio::test]
    async fn acp_agent_summary_reports_unconfigured_when_no_enabled_servers_exist() {
        let state = test_state("acp-summary-unconfigured").await;

        let acp = agent_summary(&state, AgentKind::Acp).await;

        assert!(matches!(acp.readiness, AgentReadiness::NotInstalled));
        assert!(!acp.installed);
        assert!(acp.installed_path.is_none());
        assert!(
            acp.readiness_message
                .as_deref()
                .unwrap_or_default()
                .contains("no enabled ACP servers")
        );
    }

    #[tokio::test]
    async fn acp_agent_summary_uses_enabled_generic_http_server() {
        let state = test_state("acp-summary-generic-http").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "generic-acp".to_string(),
                    name: "Generic ACP".to_string(),
                    profile: AcpProfile::GenericHttp,
                    endpoint: Some("https://acp.example.test".to_string()),
                    command: None,
                    args: Vec::new(),
                    auth_token: String::new(),
                    default_model: None,
                    enabled: true,
                    priority: 0,
                    headers: Vec::new(),
                    env: Vec::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let acp = agent_summary(&state, AgentKind::Acp).await;

        assert!(matches!(acp.readiness, AgentReadiness::Ready));
        assert!(acp.installed);
        assert!(acp.installed_path.is_none());
        assert!(acp.readiness_message.is_none());
        let diagnostic = acp.acp_diagnostic.expect("diagnostic should exist");
        assert_eq!(diagnostic.configured_server_id, "generic-acp");
        assert_eq!(diagnostic.configured_server_name, "Generic ACP");
        assert!(matches!(diagnostic.profile, AcpProfile::GenericHttp));
        assert_eq!(
            diagnostic.endpoint.as_deref(),
            Some("https://acp.example.test")
        );
        assert!(!diagnostic.auth_configured);
        assert_eq!(diagnostic.default_model, None);
        assert_eq!(diagnostic.header_count, 0);
        assert_eq!(diagnostic.env_count, 0);
        assert_eq!(
            diagnostic.turn_url_candidates,
            vec![
                "https://acp.example.test/turns".to_string(),
                "https://acp.example.test/turn".to_string(),
                "https://acp.example.test/sessions/{session_id}/turns".to_string(),
                "https://acp.example.test".to_string(),
            ]
        );
        assert_eq!(diagnostic.approval_reply_url_templates.len(), 6);
        assert_eq!(diagnostic.cancel_url_templates.len(), 5);
        assert_eq!(diagnostic.enabled_server_count, 1);
    }

    #[tokio::test]
    async fn acp_agent_summary_prefers_highest_priority_enabled_server() {
        let state = test_state("acp-summary-priority").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![
                    AcpServerConfig {
                        id: "kiro-primary".to_string(),
                        name: "Kiro Primary".to_string(),
                        profile: AcpProfile::Stdio,
                        endpoint: None,
                        command: Some("/definitely/missing/kiro-cli".to_string()),
                        args: vec!["acp".to_string()],
                        auth_token: String::new(),
                        default_model: None,
                        enabled: true,
                        priority: 0,
                        headers: Vec::new(),
                        env: Vec::new(),
                    },
                    AcpServerConfig {
                        id: "generic-fallback".to_string(),
                        name: "Generic Fallback".to_string(),
                        profile: AcpProfile::GenericHttp,
                        endpoint: Some("https://acp.example.test".to_string()),
                        command: None,
                        args: Vec::new(),
                        auth_token: String::new(),
                        default_model: None,
                        enabled: true,
                        priority: 10,
                        headers: vec![HeaderKeyValue {
                            key: "Authorization".to_string(),
                            value: "Bearer token".to_string(),
                        }],
                        env: Vec::new(),
                    },
                ]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let acp = agent_summary(&state, AgentKind::Acp).await;

        assert!(matches!(acp.readiness, AgentReadiness::NotInstalled));
        assert!(!acp.installed);
        assert!(acp.installed_path.is_none());
        assert!(
            acp.readiness_message
                .as_deref()
                .unwrap_or_default()
                .contains("kiro-primary")
        );
        let diagnostic = acp.acp_diagnostic.expect("diagnostic should exist");
        assert_eq!(diagnostic.configured_server_id, "kiro-primary");
        assert_eq!(diagnostic.configured_server_name, "Kiro Primary");
        assert!(matches!(diagnostic.profile, AcpProfile::Stdio));
        assert_eq!(
            diagnostic.command.as_deref(),
            Some("/definitely/missing/kiro-cli")
        );
        assert_eq!(diagnostic.args, vec!["acp".to_string()]);
        assert!(!diagnostic.auth_configured);
        assert_eq!(diagnostic.default_model, None);
        assert_eq!(diagnostic.header_count, 0);
        assert_eq!(diagnostic.env_count, 0);
        assert_eq!(diagnostic.enabled_server_count, 2);
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_returns_selected_server_details() {
        let state = test_state("acp-diagnostic-endpoint").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "generic-acp".to_string(),
                    name: "Generic ACP".to_string(),
                    profile: AcpProfile::GenericHttp,
                    endpoint: Some("https://acp.example.test".to_string()),
                    command: None,
                    args: Vec::new(),
                    auth_token: String::new(),
                    default_model: None,
                    enabled: true,
                    priority: 0,
                    headers: Vec::new(),
                    env: Vec::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response =
            get_acp_agent_diagnostic(headers, Query(AcpDiagnosticQuery::default()), State(state))
                .await
                .into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["data"]["provider_id"],
            Value::String("generic-acp".to_string())
        );
        assert_eq!(json["data"]["is_default_selected"], Value::Bool(true));
        assert_eq!(json["data"]["installed"], Value::Bool(true));
        assert_eq!(
            json["data"]["readiness"],
            Value::String("ready".to_string())
        );
        assert!(json["data"]["readiness_message"].is_null());
        assert_eq!(
            json["data"]["source"],
            Value::String("live_probe".to_string())
        );
        assert!(json["data"]["probed_at"].as_str().is_some());
        assert_eq!(
            json["data"]["diagnostic"]["configured_server_id"],
            Value::String("generic-acp".to_string())
        );
        assert_eq!(json["data"]["diagnostic"]["enabled"], Value::Bool(true));
        assert_eq!(
            json["data"]["diagnostic"]["endpoint"],
            Value::String("https://acp.example.test".to_string())
        );
        assert_eq!(
            json["data"]["diagnostic"]["auth_configured"],
            Value::Bool(false)
        );
        assert_eq!(json["data"]["diagnostic"]["default_model"], Value::Null);
        assert_eq!(
            json["data"]["diagnostic"]["header_count"],
            Value::Number(0.into())
        );
        assert_eq!(
            json["data"]["diagnostic"]["env_count"],
            Value::Number(0.into())
        );
        assert_eq!(
            json["data"]["diagnostic"]["turn_url_candidates"][0],
            Value::String("https://acp.example.test/turns".to_string())
        );
        assert_eq!(
            json["data"]["diagnostic"]["approval_reply_url_templates"][0],
            Value::String("https://acp.example.test/approvals/{request_id}/reply".to_string())
        );
        assert_eq!(
            json["data"]["diagnostic"]["cancel_url_templates"][0],
            Value::String("https://acp.example.test/sessions/{session_ref}/cancel".to_string())
        );
        assert_eq!(
            json["data"]["diagnostic"]["enabled_server_count"],
            Value::Number(1.into())
        );
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_can_target_disabled_server_by_provider_id() {
        let state = test_state("acp-diagnostic-provider-id").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![
                    AcpServerConfig {
                        id: "generic-primary".to_string(),
                        name: "Generic Primary".to_string(),
                        profile: AcpProfile::GenericHttp,
                        endpoint: Some("https://acp-primary.example.test".to_string()),
                        command: None,
                        args: Vec::new(),
                        auth_token: "secret-token".to_string(),
                        default_model: None,
                        enabled: true,
                        priority: 0,
                        headers: vec![HeaderKeyValue {
                            key: "X-ACP-Client".to_string(),
                            value: "omni-code-bridge".to_string(),
                        }],
                        env: Vec::new(),
                    },
                    AcpServerConfig {
                        id: "generic-disabled".to_string(),
                        name: "Generic Disabled".to_string(),
                        profile: AcpProfile::GenericHttp,
                        endpoint: Some("https://acp-disabled.example.test".to_string()),
                        command: None,
                        args: Vec::new(),
                        auth_token: String::new(),
                        default_model: None,
                        enabled: false,
                        priority: 100,
                        headers: Vec::new(),
                        env: Vec::new(),
                    },
                ]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = get_acp_agent_diagnostic(
            headers,
            Query(AcpDiagnosticQuery {
                refresh: true,
                provider_id: Some("generic-disabled".to_string()),
                all: false,
                probe: false,
            }),
            State(state),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["data"]["provider_id"],
            Value::String("generic-disabled".to_string())
        );
        assert_eq!(json["data"]["is_default_selected"], Value::Bool(false));
        assert_eq!(
            json["data"]["diagnostic"]["configured_server_id"],
            Value::String("generic-disabled".to_string())
        );
        assert_eq!(json["data"]["diagnostic"]["enabled"], Value::Bool(false));
        assert_eq!(
            json["data"]["diagnostic"]["endpoint"],
            Value::String("https://acp-disabled.example.test".to_string())
        );
        assert_eq!(
            json["data"]["diagnostic"]["auth_configured"],
            Value::Bool(false)
        );
        assert_eq!(
            json["data"]["diagnostic"]["header_count"],
            Value::Number(0.into())
        );
        assert_eq!(
            json["data"]["readiness"],
            Value::String("attention_required".to_string())
        );
        assert!(
            json["data"]["readiness_message"]
                .as_str()
                .unwrap_or_default()
                .contains("disabled in settings")
        );
        assert_eq!(
            json["data"]["diagnostic"]["enabled_server_count"],
            Value::Number(1.into())
        );
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_rejects_unknown_provider_id() {
        let state = test_state("acp-diagnostic-missing-provider").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "generic-primary".to_string(),
                    name: "Generic Primary".to_string(),
                    profile: AcpProfile::GenericHttp,
                    endpoint: Some("https://acp-primary.example.test".to_string()),
                    command: None,
                    args: Vec::new(),
                    auth_token: String::new(),
                    default_model: None,
                    enabled: true,
                    priority: 0,
                    headers: Vec::new(),
                    env: Vec::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = get_acp_agent_diagnostic(
            headers,
            Query(AcpDiagnosticQuery {
                refresh: true,
                provider_id: Some("missing-provider".to_string()),
                all: false,
                probe: false,
            }),
            State(state),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert!(
            json["data"]["error"]
                .as_str()
                .unwrap_or_default()
                .contains("missing-provider")
        );
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_can_return_all_servers() {
        let state = test_state("acp-diagnostic-all").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![
                    AcpServerConfig {
                        id: "generic-primary".to_string(),
                        name: "Generic Primary".to_string(),
                        profile: AcpProfile::GenericHttp,
                        endpoint: Some("https://acp-primary.example.test".to_string()),
                        command: None,
                        args: Vec::new(),
                        auth_token: String::new(),
                        default_model: None,
                        enabled: true,
                        priority: 0,
                        headers: Vec::new(),
                        env: Vec::new(),
                    },
                    AcpServerConfig {
                        id: "generic-disabled".to_string(),
                        name: "Generic Disabled".to_string(),
                        profile: AcpProfile::GenericHttp,
                        endpoint: Some("https://acp-disabled.example.test".to_string()),
                        command: None,
                        args: Vec::new(),
                        auth_token: String::new(),
                        default_model: None,
                        enabled: false,
                        priority: 10,
                        headers: Vec::new(),
                        env: Vec::new(),
                    },
                ]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = get_acp_agent_diagnostic(
            headers,
            Query(AcpDiagnosticQuery {
                refresh: true,
                provider_id: None,
                all: true,
                probe: false,
            }),
            State(state),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        let items = json["data"].as_array().expect("data should be an array");
        assert_eq!(items.len(), 2);
        assert_eq!(
            items[0]["provider_id"],
            Value::String("generic-primary".to_string())
        );
        assert_eq!(items[0]["is_default_selected"], Value::Bool(true));
        assert_eq!(items[0]["diagnostic"]["enabled"], Value::Bool(true));
        assert_eq!(
            items[1]["provider_id"],
            Value::String("generic-disabled".to_string())
        );
        assert_eq!(items[1]["is_default_selected"], Value::Bool(false));
        assert_eq!(items[1]["diagnostic"]["enabled"], Value::Bool(false));
        assert_eq!(
            items[1]["readiness"],
            Value::String("attention_required".to_string())
        );
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_rejects_conflicting_all_and_provider_id() {
        let state = test_state("acp-diagnostic-conflict").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "generic-primary".to_string(),
                    name: "Generic Primary".to_string(),
                    profile: AcpProfile::GenericHttp,
                    endpoint: Some("https://acp-primary.example.test".to_string()),
                    command: None,
                    args: Vec::new(),
                    auth_token: String::new(),
                    default_model: None,
                    enabled: true,
                    priority: 0,
                    headers: Vec::new(),
                    env: Vec::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = get_acp_agent_diagnostic(
            headers,
            Query(AcpDiagnosticQuery {
                refresh: true,
                provider_id: Some("generic-primary".to_string()),
                all: true,
                probe: false,
            }),
            State(state),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert!(
            json["data"]["error"]
                .as_str()
                .unwrap_or_default()
                .contains("cannot be used together")
        );
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_reports_turn_probe_for_generic_http() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener should expose addr");
        let app = axum::Router::new()
            .route(
                "/turns",
                post(|| async {
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        Json(serde_json::json!({
                            "session_id": "acp-probe-session",
                            "output_text": "probe ok"
                        })),
                    )
                }),
            )
            .route(
                "/",
                get(|| async {
                    (
                        StatusCode::METHOD_NOT_ALLOWED,
                        [(header::CONTENT_TYPE, "application/json")],
                        Json(serde_json::json!({
                            "error": "POST required for ACP turn creation"
                        })),
                    )
                }),
            )
            .route(
                "/",
                post(|| async {
                    (
                        StatusCode::METHOD_NOT_ALLOWED,
                        [(header::CONTENT_TYPE, "application/json")],
                        Json(serde_json::json!({
                            "error": "Use /turns for ACP turn creation"
                        })),
                    )
                }),
            );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let state = test_state("acp-diagnostic-generic-probe").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "generic-acp".to_string(),
                    name: "Generic ACP".to_string(),
                    profile: AcpProfile::GenericHttp,
                    endpoint: Some(format!("http://{}", address)),
                    command: None,
                    args: Vec::new(),
                    auth_token: "secret-token".to_string(),
                    default_model: Some("acp-probe-model".to_string()),
                    enabled: true,
                    priority: 0,
                    headers: vec![HeaderKeyValue {
                        key: "X-ACP-Client".to_string(),
                        value: "omni-code-bridge".to_string(),
                    }],
                    env: Vec::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = get_acp_agent_diagnostic(
            headers,
            Query(AcpDiagnosticQuery {
                refresh: true,
                provider_id: None,
                all: false,
                probe: true,
            }),
            State(state),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["data"]["handshake_probe"]["attempted"],
            Value::Bool(true)
        );
        assert_eq!(
            json["data"]["handshake_probe"]["success"],
            Value::Bool(true)
        );
        assert_eq!(
            json["data"]["handshake_probe"]["mode"],
            Value::String("generic_http_turn_create".to_string())
        );
        assert_eq!(
            json["data"]["handshake_probe"]["stage"],
            Value::String("turn_post".to_string())
        );
        assert_eq!(
            json["data"]["diagnostic"]["auth_configured"],
            Value::Bool(true)
        );
        assert_eq!(
            json["data"]["diagnostic"]["default_model"],
            Value::String("acp-probe-model".to_string())
        );
        assert_eq!(
            json["data"]["diagnostic"]["header_count"],
            Value::Number(1.into())
        );
        assert_eq!(
            json["data"]["diagnostic"]["env_count"],
            Value::Number(0.into())
        );
        assert!(
            json["data"]["handshake_probe"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("accepted a probe request")
        );

        server.abort();
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_reports_sse_turn_probe_for_generic_http() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("listener should expose addr");
        let app = axum::Router::new().route(
            "/turns",
            post(|| async {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    "data: {\"session_id\":\"acp-probe-session\",\"delta\":{\"text\":\"stream \"}}\n\n\
data: {\"delta\":{\"text\":\"ok\"}}\n\n\
data: {\"type\":\"done\"}\n\n",
                )
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let state = test_state("acp-diagnostic-generic-sse-probe").await;
        state
            .update_bridge_settings(BridgeSettingsInput {
                ai_approval: Some(AiApprovalSettings::default()),
                model_providers: None,
                acp_servers: Some(vec![AcpServerConfig {
                    id: "generic-acp-sse".to_string(),
                    name: "Generic ACP SSE".to_string(),
                    profile: AcpProfile::GenericHttp,
                    endpoint: Some(format!("http://{}", address)),
                    command: None,
                    args: Vec::new(),
                    auth_token: String::new(),
                    default_model: None,
                    enabled: true,
                    priority: 0,
                    headers: Vec::new(),
                    env: Vec::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = get_acp_agent_diagnostic(
            headers,
            Query(AcpDiagnosticQuery {
                refresh: true,
                provider_id: None,
                all: false,
                probe: true,
            }),
            State(state),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["data"]["handshake_probe"]["attempted"],
            Value::Bool(true)
        );
        assert_eq!(
            json["data"]["handshake_probe"]["success"],
            Value::Bool(true)
        );
        assert_eq!(
            json["data"]["handshake_probe"]["mode"],
            Value::String("generic_http_turn_create".to_string())
        );
        assert_eq!(
            json["data"]["handshake_probe"]["stage"],
            Value::String("turn_post".to_string())
        );
        assert!(
            json["data"]["handshake_probe"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("SSE stream completed normally")
        );
        assert!(
            json["data"]["handshake_probe"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("stream ok")
        );

        server.abort();
    }

    #[tokio::test]
    async fn acp_agent_diagnostic_endpoint_reports_successful_kiro_probe() {
        let state = test_state("acp-diagnostic-kiro-probe").await;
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
                    args: vec![
                        script.to_string_lossy().to_string(),
                        "probe-success".to_string(),
                    ],
                    auth_token: String::new(),
                    default_model: None,
                    enabled: true,
                    priority: 0,
                    headers: Vec::new(),
                    env: Vec::new(),
                }]),
                agent_runtime_policy: None,
                agent_runtime_policy_overrides: None,
            })
            .await
            .expect("settings update should succeed");

        let headers = authorized_headers(&state).await;
        let response = get_acp_agent_diagnostic(
            headers,
            Query(AcpDiagnosticQuery {
                refresh: true,
                provider_id: None,
                all: false,
                probe: true,
            }),
            State(state),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["data"]["handshake_probe"]["attempted"],
            Value::Bool(true)
        );
        assert_eq!(
            json["data"]["handshake_probe"]["success"],
            Value::Bool(true)
        );
        assert_eq!(
            json["data"]["handshake_probe"]["mode"],
            Value::String("stdio_json_rpc_handshake".to_string())
        );
        assert_eq!(
            json["data"]["handshake_probe"]["stage"],
            Value::String("session/prompt".to_string())
        );
        assert!(
            json["data"]["handshake_probe"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("kiro-probe-session")
        );
        assert!(
            json["data"]["handshake_probe"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("probe turn")
        );
    }

    fn test_dir(prefix: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("omni-code-bridge-{prefix}-{unique}"))
    }
}

#[derive(Debug, Deserialize, Default)]
struct UsageQueryParams {
    since: Option<String>,
    until: Option<String>,
    project_id: Option<String>,
    session_id: Option<String>,
    agent: Option<String>,
    model: Option<String>,
}

async fn get_usage(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(params): Query<UsageQueryParams>,
) -> impl IntoResponse {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    let query = crate::usage::UsageQuery {
        since: params
            .since
            .as_deref()
            .and_then(|value| crate::usage::parse_bound(value, false)),
        until: params
            .until
            .as_deref()
            .and_then(|value| crate::usage::parse_bound(value, true)),
        project_id: params.project_id.filter(|value| !value.is_empty()),
        session_id: params.session_id.filter(|value| !value.is_empty()),
        agent: params
            .agent
            .as_deref()
            .and_then(crate::usage::agent_from_query),
        model: params.model.filter(|value| !value.is_empty()),
    };
    match tokio::task::spawn_blocking(move || crate::usage::compute_usage_cached(query)).await {
        Ok(summary) => Json(ApiResponse { data: summary }).into_response(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "usage aggregation failed",
        )
            .into_response(),
    }
}
