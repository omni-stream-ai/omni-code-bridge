mod catalog;

use anyhow::{Context, Result, bail};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, io::ErrorKind, path::PathBuf, sync::Arc};
use tokio::sync::Mutex;

use crate::{
    adapter,
    api::authorize_request,
    app_state::AppState,
    models::{AgentKind, ApiError, ApiResponse, ProjectSummary, SessionSummary},
};

pub(crate) use catalog::{claude_mcp_override, codex_mcp_profile, codex_skill_flags_for_project};

const AGENTS: [AgentKind; 5] = [
    AgentKind::Codex,
    AgentKind::ClaudeCode,
    AgentKind::OpenCode,
    AgentKind::Acp,
    AgentKind::Pi,
];

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Selection {
    #[default]
    Inherit,
    Only {
        names: Vec<String>,
    },
    Off,
}

impl Selection {
    pub(crate) fn allows(&self, name: &str) -> bool {
        match self {
            Self::Inherit => true,
            Self::Only { names } => names.iter().any(|selected| selected == name),
            Self::Off => false,
        }
    }

    pub(crate) fn restricted(&self) -> bool {
        !matches!(self, Self::Inherit)
    }

    fn normalize(&mut self) -> Result<()> {
        if let Self::Only { names } = self {
            if names.is_empty()
                || names.len() > 256
                || names.iter().any(|name| {
                    name.trim().is_empty() || name.len() > 512 || name.chars().any(char::is_control)
                })
            {
                bail!("Choose between 1 and 256 valid resource names, or turn the resources off");
            }
            names.sort();
            names.dedup();
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Policy {
    pub(crate) skills: Selection,
    pub(crate) mcp: Selection,
}

impl Policy {
    fn merged(&self, parent: &Self) -> Self {
        Self {
            skills: if self.skills.restricted() {
                &self.skills
            } else {
                &parent.skills
            }
            .clone(),
            mcp: if self.mcp.restricted() {
                &self.mcp
            } else {
                &parent.mcp
            }
            .clone(),
        }
    }

    fn normalize(&mut self, agent: AgentKind) -> Result<()> {
        self.skills.normalize()?;
        self.mcp.normalize()?;
        if self.mcp.restricted() && !controls_mcp(agent) {
            bail!("This Agent manages its own MCP servers");
        }
        Ok(())
    }
}

fn controls_mcp(agent: AgentKind) -> bool {
    matches!(agent, AgentKind::Codex | AgentKind::ClaudeCode)
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Policies {
    global: HashMap<AgentKind, Policy>,
    projects: HashMap<String, HashMap<AgentKind, Policy>>,
    sessions: HashMap<String, Policy>,
}

pub(crate) struct Store {
    path: PathBuf,
    lock: Mutex<()>,
}

impl Store {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path,
            lock: Mutex::new(()),
        }
    }

    async fn read(&self) -> Result<Policies> {
        match tokio::fs::read(&self.path).await {
            Ok(data) => serde_json::from_slice(&data).context("Decode resource settings"),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(Policies::default()),
            Err(error) => Err(error).context("Read resource settings"),
        }
    }

    async fn save(&self, scope: &Scope, policy: Policy) -> Result<()> {
        let _guard = self.lock.lock().await;
        let mut data = self.read().await?;
        if let Some(id) = &scope.session_id {
            data.sessions.insert(id.clone(), policy);
        } else if let Some(project) = &scope.project {
            data.projects
                .entry(project.id.clone())
                .or_default()
                .insert(scope.agent, policy);
        } else {
            data.global.insert(scope.agent, policy);
        }
        // The lock covers the atomic replacement so concurrent scope edits cannot lose each other.
        crate::metadata_persistence::write_atomic_json(&self.path, &data)
            .context("Save resource settings")
    }

    pub(crate) async fn for_session(&self, session: &SessionSummary) -> Result<Policy> {
        let data = self.read().await?;
        Ok(data
            .sessions
            .get(&session.id)
            .cloned()
            .unwrap_or_default()
            .merged(&data.project_policy(session.agent, Some(&session.project_id))))
    }

    pub(crate) async fn for_project(&self, agent: AgentKind, project_id: &str) -> Result<Policy> {
        Ok(self.read().await?.project_policy(agent, Some(project_id)))
    }
}

impl Policies {
    fn project_policy(&self, agent: AgentKind, project_id: Option<&str>) -> Policy {
        let global = self.global.get(&agent).cloned().unwrap_or_default();
        project_id
            .and_then(|id| self.projects.get(id)?.get(&agent))
            .map(|policy| policy.merged(&global))
            .unwrap_or(global)
    }
}

tokio::task_local! {
    pub(crate) static TURN_POLICY: Policy;
}

pub(crate) fn turn_policy() -> Policy {
    TURN_POLICY.try_with(Clone::clone).unwrap_or_default()
}

#[derive(Deserialize)]
struct ScopeQuery {
    agent: AgentKind,
    project_id: Option<String>,
}

#[derive(Clone)]
struct Scope {
    agent: AgentKind,
    project: Option<ProjectSummary>,
    session_id: Option<String>,
    profile_id: Option<String>,
}

async fn project(state: &AppState, id: &str) -> Result<ProjectSummary, ApiError> {
    state
        .find_project(id)
        .await
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Unknown project".into()).into())
}

async fn defaults_scope(state: &AppState, query: ScopeQuery) -> Result<Scope, ApiError> {
    if !AGENTS.contains(&query.agent) {
        return Err((StatusCode::BAD_REQUEST, "Unsupported resource Agent".into()).into());
    }
    let project = match query.project_id {
        Some(id) => Some(project(state, &id).await?),
        None => None,
    };
    Ok(Scope {
        agent: query.agent,
        project,
        session_id: None,
        profile_id: None,
    })
}

async fn session_scope(state: &AppState, id: &str) -> Result<Scope, ApiError> {
    let session = state
        .find_session(id)
        .await
        .ok_or_else(|| ApiError::from((StatusCode::NOT_FOUND, "Unknown session".into())))?;
    let project = project(state, &session.project_id).await?;
    Ok(Scope {
        agent: session.agent,
        project: Some(project),
        session_id: Some(session.id),
        profile_id: session.profile_id,
    })
}

#[derive(Serialize)]
struct PolicyView {
    policy: Policy,
    inherited: Policy,
    inherited_from_project: PolicySources,
    choices: catalog::Choices,
    mcp_editable: bool,
    skill_scope: &'static str,
}

#[derive(Serialize, Default)]
struct PolicySources {
    skills: bool,
    mcp: bool,
}

fn internal(error: anyhow::Error) -> ApiError {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into()
}

async fn view(state: &AppState, scope: Scope) -> Result<Json<ApiResponse<PolicyView>>, ApiError> {
    let data = state.agent_resources.read().await.map_err(internal)?;
    let project_id = scope.project.as_ref().map(|project| project.id.as_str());
    let project_policy = project_id.and_then(|id| data.projects.get(id)?.get(&scope.agent));
    let global_policy = data.global.get(&scope.agent).cloned().unwrap_or_default();
    let (policy, inherited, sources) = if let Some(session_id) = &scope.session_id {
        (
            data.sessions.get(session_id).cloned().unwrap_or_default(),
            data.project_policy(scope.agent, project_id),
            PolicySources {
                skills: project_policy.is_some_and(|policy| policy.skills.restricted()),
                mcp: project_policy.is_some_and(|policy| policy.mcp.restricted()),
            },
        )
    } else if project_id.is_some() {
        (
            project_policy.cloned().unwrap_or_default(),
            global_policy,
            PolicySources::default(),
        )
    } else {
        (global_policy, Policy::default(), PolicySources::default())
    };
    let agent = scope.agent;
    let runtime = state
        .native_agent_launch_for_session(agent, scope.session_id.as_deref())
        .await;
    let discovered = match (&scope.session_id, &scope.project, runtime) {
        (Some(_), Some(project), Ok(runtime)) => adapter::list_agent_skills(
            std::path::Path::new(&project.root_path),
            agent,
            scope.profile_id.as_deref(),
            runtime.as_ref(),
        )
        .await
        .ok(),
        _ => None,
    };
    let choices =
        tokio::task::spawn_blocking(move || catalog::choices(&scope, discovered.as_deref()))
            .await
            .map_err(|error| internal(error.into()))?;
    Ok(Json(ApiResponse {
        data: PolicyView {
            policy,
            inherited,
            inherited_from_project: sources,
            choices,
            mcp_editable: controls_mcp(agent),
            skill_scope: if matches!(agent, AgentKind::Codex | AgentKind::ClaudeCode) {
                "runtime"
            } else {
                "bridge"
            },
        },
    }))
}

async fn catalog(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<catalog::Catalog>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let projects = state.list_projects().await;
    let catalog = tokio::task::spawn_blocking(move || catalog::inventory(projects))
        .await
        .map_err(|error| internal(error.into()))?;
    Ok(Json(ApiResponse { data: catalog }))
}

async fn get_defaults(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<ScopeQuery>,
) -> Result<Json<ApiResponse<PolicyView>>, ApiError> {
    authorize_request(&headers, &state).await?;
    view(&state, defaults_scope(&state, query).await?).await
}

async fn put_defaults(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<ScopeQuery>,
    Json(policy): Json<Policy>,
) -> Result<Json<ApiResponse<PolicyView>>, ApiError> {
    authorize_request(&headers, &state).await?;
    save(&state, defaults_scope(&state, query).await?, policy).await
}

async fn get_session(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<PolicyView>>, ApiError> {
    authorize_request(&headers, &state).await?;
    view(&state, session_scope(&state, &id).await?).await
}

async fn put_session(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(policy): Json<Policy>,
) -> Result<Json<ApiResponse<PolicyView>>, ApiError> {
    authorize_request(&headers, &state).await?;
    save(&state, session_scope(&state, &id).await?, policy).await
}

async fn save(
    state: &AppState,
    scope: Scope,
    mut policy: Policy,
) -> Result<Json<ApiResponse<PolicyView>>, ApiError> {
    policy
        .normalize(scope.agent)
        .map_err(|error| ApiError::from((StatusCode::BAD_REQUEST, error.to_string())))?;
    state
        .agent_resources
        .save(&scope, policy)
        .await
        .map_err(internal)?;
    view(state, scope).await
}

pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v2/agent-resources", get(catalog))
        .route(
            "/v2/agent-resources/defaults",
            get(get_defaults).put(put_defaults),
        )
        .route(
            "/v2/sessions/{id}/agent-resources",
            get(get_session).put(put_session),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resource_policy_overrides_each_category_and_merges_concurrent_saves() {
        let root = tempfile::tempdir().unwrap();
        let store = Store::new(root.path().join("resources.json"));
        let global = Scope {
            agent: AgentKind::Codex,
            project: None,
            session_id: None,
            profile_id: None,
        };
        let mut project = ProjectSummary {
            id: "project".into(),
            name: "Project".into(),
            root_path: root.path().to_string_lossy().into(),
            updated_at: chrono::Utc::now(),
            session_count: 0,
            last_session_preview: None,
            icon_data_uri: None,
            git_branch: None,
            git_status: None,
        };
        let project_scope = Scope {
            project: Some(project.clone()),
            ..global.clone()
        };
        let session = Scope {
            session_id: Some("session".into()),
            project: Some(project.clone()),
            ..global.clone()
        };
        let (a, b, c) = tokio::join!(
            store.save(
                &global,
                Policy {
                    skills: Selection::Off,
                    mcp: Selection::Only {
                        names: vec!["github".into()]
                    }
                }
            ),
            store.save(
                &project_scope,
                Policy {
                    skills: Selection::Only {
                        names: vec!["review".into()]
                    },
                    mcp: Selection::Inherit
                }
            ),
            store.save(
                &session,
                Policy {
                    skills: Selection::Inherit,
                    mcp: Selection::Off
                }
            ),
        );
        a.unwrap();
        b.unwrap();
        c.unwrap();
        let data = store.read().await.unwrap();
        let inherited = data.project_policy(AgentKind::Codex, Some(&project.id));
        let effective = data.sessions["session"].merged(&inherited);
        assert!(effective.skills.allows("review"));
        assert!(!effective.skills.allows("refactor"));
        assert!(!effective.mcp.allows("github"));
        project.id = "another".into();
        let elsewhere = data.project_policy(AgentKind::Codex, Some(&project.id));
        assert!(!elsewhere.skills.allows("review"));
        assert!(elsewhere.mcp.allows("github"));
    }
}
