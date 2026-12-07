use super::*;
use crate::models::{AssistantPhase, MessageRole, SessionStatus};
use crate::session_domain::MessagePurpose;
use tokio::time::Instant;

#[derive(PartialEq, Eq)]
pub(super) struct Source {
    updated_at: DateTime<Utc>,
    completed_turn: Option<String>,
    revision: Option<String>,
    git_commit: Option<GitCommit>,
    model_selection: Option<ModelSelection>,
    prompt_hash: String,
}

pub(super) fn is_ready(state: &AppState, session: &SessionSummary) -> bool {
    !matches!(
        session.status,
        SessionStatus::Running | SessionStatus::AwaitingApproval
    ) && matches!(state.analysis_turn_active(&session.id), Ok(false))
}

pub(super) fn has_reply(
    state: &AppState,
    session_id: &str,
    completed_turn: Option<&str>,
    messages: &[ChatMessage],
) -> Result<bool, String> {
    let Some(input_index) = messages
        .iter()
        .rposition(|message| message.role == MessageRole::User)
    else {
        return Ok(false);
    };
    if !messages[input_index + 1..].iter().any(|message| {
        message.role == MessageRole::Assistant
            && message.assistant_phase != Some(AssistantPhase::Commentary)
            && !message.content.trim().is_empty()
    }) {
        return Ok(false);
    }
    let Some(turn_id) = completed_turn else {
        return Ok(true);
    };
    let Some((_, Some(turn))) = state.domain_event_snapshot(session_id, Some(turn_id))? else {
        return Ok(false);
    };
    // A native transcript can lag behind the completed turn. Match the input
    // before marking this turn as analyzed, including providers that assign their own IDs.
    let input = &messages[input_index];
    Ok(std::iter::once(&turn.user_message)
        .chain(
            turn.segments
                .iter()
                .filter_map(|segment| segment.message.as_ref()),
        )
        .any(|stored| {
            stored.purpose == MessagePurpose::User
                && (stored.id == input.id
                    || ((stored.created_at - input.created_at).num_seconds().abs() <= 30
                        && stored.provider_content().trim() == input.content.trim()))
        }))
}

fn select(
    mut sessions: Vec<SessionSummary>,
    participated: &HashSet<String>,
    query: &ScopeQuery,
    scopes: &HashMap<String, AnalysisScope>,
) -> (AnalysisScope, Vec<SessionSummary>) {
    if query.project_id.is_none() {
        sessions.retain(|session| !scopes.contains_key(&session.project_id));
    }
    let scope = scopes
        .get(&scope_key(query))
        .or_else(|| scopes.get(""))
        .cloned()
        .unwrap_or_default();
    let sessions = select_sessions(sessions, participated, query, &scope, Utc::now());
    (scope, sessions)
}

pub(super) async fn selected(
    state: &AppState,
    query: &ScopeQuery,
) -> (AnalysisScope, Vec<SessionSummary>) {
    let scopes = state.workspace_agent.memory.lock().await.scopes.clone();
    select(
        state.list_sessions().await,
        &state.workspace_agent_participated_sessions().await,
        query,
        &scopes,
    )
}

pub(super) async fn schedule(
    state: &Arc<AppState>,
    attempted: &mut HashMap<String, (Source, Instant)>,
) {
    let (scopes, model_selection, prompt_hash) = {
        let memory = state.workspace_agent.memory.lock().await;
        if memory.automatic_analysis_enabled != Some(true) {
            attempted.clear();
            return;
        }
        (
            memory.scopes.clone(),
            memory.model_selection.clone(),
            analysis_settings::prompt_hash(analysis_settings::prompt(&memory)),
        )
    };
    if state.workspace_agent.running.load(Ordering::Acquire) {
        return;
    }
    let sessions = state.list_sessions().await;
    let live_ids: HashSet<_> = sessions.iter().map(|session| &session.id).collect();
    attempted.retain(|id, _| live_ids.contains(id));
    let projects: HashMap<_, _> = state
        .list_projects()
        .await
        .into_iter()
        .map(|project| (project.id, project.root_path))
        .collect();
    let mut commits = HashMap::new();
    let participated = state.workspace_agent_participated_sessions().await;
    for project_id in
        std::iter::once(None).chain(scopes.keys().filter(|id| !id.is_empty()).cloned().map(Some))
    {
        let scope = ScopeQuery {
            project_id,
            ..Default::default()
        };
        for session in select(sessions.clone(), &participated, &scope, &scopes).1 {
            if !is_ready(state, &session) {
                continue;
            }
            let Ok(completed_turn) = state.latest_completed_analysis_turn(&session.id) else {
                continue;
            };
            if !commits.contains_key(&session.project_id) {
                let commit = match projects.get(&session.project_id) {
                    Some(root) => project_git_commit(root).await,
                    None => None,
                };
                commits.insert(session.project_id.clone(), commit);
            }
            let source = Source {
                updated_at: session.updated_at,
                completed_turn,
                revision: state.workspace_agent_message_revision(&session).await,
                git_commit: commits[&session.project_id].clone(),
                model_selection: model_selection.clone(),
                prompt_hash: prompt_hash.clone(),
            };
            if attempted.get(&session.id).is_some_and(|(last, at)| {
                last == &source && at.elapsed() < Duration::from_secs(300)
            }) {
                continue;
            }
            let cached = {
                let memory = state.workspace_agent.memory.lock().await;
                memory.analyses.get(&session.id).is_some_and(|analysis| {
                    analysis.checkpoint.is_some()
                        && analysis.updated_at == source.updated_at
                        && analysis.completed_turn == source.completed_turn
                        && analysis.source_revision == source.revision
                        && source
                            .git_commit
                            .as_ref()
                            .is_none_or(|commit| analysis.git_commit.as_ref() == Some(commit))
                        && analysis.model_selection == source.model_selection
                        && analysis.analysis_prompt_hash == source.prompt_hash
                        && analysis.presentation_version >= TASK_PRESENTATION_VERSION
                        && !analysis.needs_presentation_refresh()
                })
            };
            if cached {
                attempted.remove(&session.id);
                continue;
            }
            attempted.insert(session.id.clone(), (source, Instant::now()));
            enqueue_analysis(
                state,
                AnalysisRequest {
                    scope: ScopeQuery {
                        session_id: Some(session.id),
                        ..scope.clone()
                    },
                    background: true,
                    ..Default::default()
                },
            )
            .await;
        }
    }
}
