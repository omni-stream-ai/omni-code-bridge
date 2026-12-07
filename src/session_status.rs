use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs,
    path::Path,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use axum::{
    Json,
    extract::{Path as RoutePath, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use crate::{
    app_state::AppState,
    models::{
        AgentKind, ApiError, ApiResponse, SessionStatus, SessionSummary,
        is_internal_acceptance_session_id,
    },
};

const OUTPUT_BYTES: usize = 16 * 1024;
const RECENT_COMMANDS: usize = 32;

#[derive(Default)]
struct OutputTail {
    bytes: VecDeque<u8>,
    truncated: bool,
}

impl OutputTail {
    fn push(&mut self, bytes: &[u8], source_truncated: bool) {
        let start = bytes.len().saturating_sub(OUTPUT_BYTES);
        let suffix = &bytes[start..];
        let discard = (self.bytes.len() + suffix.len()).saturating_sub(OUTPUT_BYTES);
        self.truncated |= source_truncated || start > 0 || discard > 0;
        self.bytes.drain(..discard);
        self.bytes.extend(suffix);
    }
}

#[derive(Default)]
pub(crate) struct BackgroundProcesses {
    scope: OnceLock<uuid::Uuid>,
    streamed: BTreeMap<String, OutputTail>,
    terminals: BTreeMap<String, Terminal>,
    command_output: VecDeque<(String, OutputTail)>,
    terminal_list_unavailable: bool,
    pub(crate) controls: Option<mpsc::Sender<ActivityControl>>,
    pub(crate) stop_unsupported: bool,
}

pub(crate) enum ActivityCommand {
    Goal { method: &'static str, params: Value },
    Stop { task_id: String },
}

pub(crate) struct ActivityControl {
    pub(crate) command: ActivityCommand,
    pub(crate) reply: oneshot::Sender<Result<Value, String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Terminal {
    process_id: String,
    item_id: String,
    command: String,
}

#[derive(Serialize)]
struct Process {
    id: String,
    command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<String>,
    output_truncated: bool,
    can_stop: bool,
}

impl BackgroundProcesses {
    pub(crate) fn has_streamed_processes(&self) -> bool {
        !self.streamed.is_empty()
    }

    pub(crate) fn count(&self) -> usize {
        self.terminals.len()
            + self
                .streamed
                .keys()
                .filter(|id| !self.terminals.contains_key(*id))
                .count()
    }

    pub(crate) fn update_terminals(&mut self, items: Vec<Value>) -> bool {
        let Ok(terminals) = serde_json::from_value::<Vec<Terminal>>(Value::Array(items)) else {
            return false;
        };
        self.terminals = terminals
            .into_iter()
            .map(|terminal| (terminal.process_id.clone(), terminal))
            .collect();
        self.terminal_list_unavailable = false;
        true
    }

    pub(crate) fn terminal_list_unavailable(&mut self) {
        self.terminal_list_unavailable = true;
    }

    pub(crate) fn process_output(&mut self, id: String, bytes: &[u8], truncated: bool) {
        self.streamed.entry(id).or_default().push(bytes, truncated);
    }

    pub(crate) fn exited(&mut self, id: &str) {
        self.streamed.remove(id);
        self.terminals.remove(id);
    }

    pub(crate) fn terminal_for_stop(&self, task_id: &str) -> Option<String> {
        if self.terminal_list_unavailable || self.stop_unsupported {
            return None;
        }
        let scope = self.scope.get()?;
        self.terminals.values().find_map(|terminal| {
            (format!("{scope}:{}:{}", terminal.item_id, terminal.process_id) == task_id)
                .then(|| terminal.process_id.clone())
        })
    }

    pub(crate) fn command_output(&mut self, id: &str, bytes: &[u8], replace: bool) {
        let entry = self
            .command_output
            .iter()
            .position(|(item_id, _)| item_id == id)
            .and_then(|index| self.command_output.remove(index));
        let mut entry = entry.unwrap_or_else(|| (id.to_owned(), OutputTail::default()));
        if replace {
            entry.1 = OutputTail::default();
        }
        entry.1.push(bytes, false);
        self.command_output.push_back(entry);
        if self.command_output.len() > RECENT_COMMANDS {
            self.command_output.pop_front();
        }
    }

    fn snapshot(&self, output_for: Option<&str>) -> Vec<Process> {
        let scope = self.scope.get_or_init(uuid::Uuid::new_v4);
        let terminal_tasks = self.terminals.iter().map(|(id, terminal)| {
            let tail = self
                .command_output
                .iter()
                .find(|(item_id, _)| item_id == &terminal.item_id)
                .map(|(_, output)| output)
                .or_else(|| self.streamed.get(id));
            let mut process = process_snapshot(
                format!("{scope}:{}:{id}", terminal.item_id),
                Some(&terminal.command),
                tail,
                output_for,
            );
            process.can_stop = !self.terminal_list_unavailable
                && !self.stop_unsupported
                && self.controls.as_ref().is_some_and(|tx| !tx.is_closed());
            process
        });
        terminal_tasks
            .chain(
                self.streamed
                    .iter()
                    .filter(|(id, _)| !self.terminals.contains_key(*id))
                    .map(|(id, tail)| {
                        process_snapshot(format!("{scope}:{id}"), None, Some(tail), output_for)
                    }),
            )
            .collect()
    }
}

fn process_snapshot(
    id: String,
    command: Option<&String>,
    tail: Option<&OutputTail>,
    output_for: Option<&str>,
) -> Process {
    let mut process = Process {
        id,
        command: command.cloned(),
        output: None,
        output_truncated: false,
        can_stop: false,
    };
    if output_for == Some(process.id.as_str())
        && let Some(tail) = tail
    {
        process.output = Some(
            String::from_utf8_lossy(&tail.bytes.iter().copied().collect::<Vec<_>>()).into_owned(),
        );
        process.output_truncated = tail.truncated;
    }
    process
}

#[derive(Serialize)]
pub(crate) struct Overview {
    background_tasks: Vec<BackgroundTask>,
    goals: Option<Vec<Goal>>,
}

#[derive(Serialize)]
struct BackgroundTask {
    session_id: String,
    project_id: String,
    session_title: String,
    process_count: usize,
    needs_approval: bool,
}

#[derive(Serialize)]
struct Goal {
    session_id: String,
    project_id: String,
    session_title: String,
    objective: String,
    status: String,
}

#[derive(Serialize)]
struct GoalStatus {
    objective: String,
    status: String,
}

#[derive(Serialize)]
pub(crate) struct SessionActivity {
    background_tasks: Vec<Process>,
    background_tasks_available: bool,
    subagents: Vec<crate::session_store::CodexSubagent>,
    goal: Option<GoalStatus>,
    goal_available: bool,
    goal_actions: bool,
    live_goal_actions: bool,
}

#[derive(Deserialize)]
pub(crate) struct ActivityQuery {
    output_for: Option<String>,
}

pub(crate) async fn get_session(
    RoutePath(id): RoutePath<String>,
    Query(query): Query<ActivityQuery>,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    let session = activity_session(&state, &headers, &id).await?;
    let (goals, subagents) = if session.agent == AgentKind::Codex {
        let thread = codex_thread_id(&session).to_owned();
        let mut parent_threads = state.provider_session_ref_chain(&id).await;
        parent_threads.push(id.clone());
        parent_threads.push(thread.clone());
        tokio::task::spawn_blocking(move || {
            let root = crate::session_store::sessions_root();
            (
                root.parent()
                    .and_then(|home| read_goals(home, Some(&thread))),
                crate::session_store::codex_subagents(&root, &parent_threads),
            )
        })
        .await
        .unwrap_or_default()
    } else {
        (Some(Vec::new()), Vec::new())
    };
    let goal_available = goals.is_some();
    let goal = goals
        .and_then(|rows| rows.into_iter().next())
        .map(|row| GoalStatus {
            objective: row.objective,
            status: row.status,
        });
    let (background_tasks, background_tasks_available, live_goal_actions) = state
        .background_processes_for(&id)
        .await
        .map(|processes| {
            let processes = processes.lock().unwrap_or_else(|error| error.into_inner());
            (
                processes.snapshot(query.output_for.as_deref()),
                !processes.terminal_list_unavailable,
                processes
                    .controls
                    .as_ref()
                    .is_some_and(|tx| !tx.is_closed()),
            )
        })
        .unwrap_or_else(|| (Vec::new(), true, false));
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(ApiResponse {
            data: SessionActivity {
                background_tasks,
                background_tasks_available,
                subagents,
                goal,
                goal_available,
                goal_actions: session.agent == AgentKind::Codex,
                live_goal_actions,
            },
        }),
    ))
}

async fn activity_session(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
) -> Result<SessionSummary, ApiError> {
    crate::api::authorize_request(headers, state).await?;
    let not_found = || ApiError {
        status: StatusCode::NOT_FOUND,
        message: "session not found".into(),
    };
    if is_internal_acceptance_session_id(id)
        || crate::workspace_agent::session_management::is_deleted(state, id).await
    {
        return Err(not_found());
    }
    state.find_session(id).await.ok_or_else(not_found)
}

async fn live_controls(state: &AppState, id: &str) -> Option<mpsc::Sender<ActivityControl>> {
    let processes = state.background_processes_for(id).await?;
    let processes = processes.lock().unwrap_or_else(|error| error.into_inner());
    processes.controls.clone().filter(|tx| !tx.is_closed())
}

fn activity_conflict(message: impl Into<String>) -> ApiError {
    ApiError {
        status: StatusCode::CONFLICT,
        message: message.into(),
    }
}

async fn run_control(
    tx: mpsc::Sender<ActivityControl>,
    command: ActivityCommand,
) -> Result<Value, ApiError> {
    let (reply, result) = oneshot::channel();
    tx.try_send(ActivityControl { command, reply })
        .map_err(|_| {
            activity_conflict("Codex is busy or its connection has closed. Refresh and try again.")
        })?;
    tokio::time::timeout(Duration::from_secs(15), result)
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| {
            activity_conflict("Codex did not confirm the operation. Refresh to check its status.")
        })?
        .map_err(activity_conflict)
}

#[derive(Deserialize)]
pub(crate) struct StopInput {
    task_id: String,
}

pub(crate) async fn stop_process(
    RoutePath(id): RoutePath<String>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(input): Json<StopInput>,
) -> Result<StatusCode, ApiError> {
    activity_session(&state, &headers, &id).await?;
    let tx = live_controls(&state, &id).await.ok_or_else(|| {
        activity_conflict("The background task is no longer running on this connection")
    })?;
    run_control(
        tx,
        ActivityCommand::Stop {
            task_id: input.task_id,
        },
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
pub(crate) struct GoalInput {
    expected_objective: String,
    expected_status: String,
    #[serde(flatten)]
    action: GoalAction,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum GoalAction {
    Edit { objective: String },
    Pause,
    Resume,
    Complete,
    Clear,
}

static MUTATING_GOALS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

struct GoalMutation(String);

impl GoalMutation {
    fn claim(thread: &str) -> Result<Self, ApiError> {
        let mut busy = MUTATING_GOALS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !busy.insert(thread.to_owned()) {
            return Err(activity_conflict(
                "Another change to this goal is still in progress",
            ));
        }
        Ok(Self(thread.to_owned()))
    }
}

impl Drop for GoalMutation {
    fn drop(&mut self) {
        MUTATING_GOALS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.0);
    }
}

pub(crate) async fn update_goal(
    RoutePath(id): RoutePath<String>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(input): Json<GoalInput>,
) -> Result<StatusCode, ApiError> {
    let session = activity_session(&state, &headers, &id).await?;
    if session.agent != AgentKind::Codex {
        return Err(activity_conflict("Goal controls require a Codex session"));
    }
    let thread = codex_thread_id(&session).to_owned();
    let _mutation = GoalMutation::claim(&thread)?;
    let mut params = serde_json::json!({"threadId": thread, "origin": "user"});
    let resumes = matches!(&input.action, GoalAction::Resume);
    let method = match input.action {
        GoalAction::Edit { objective } => {
            let objective = objective.trim();
            if objective.is_empty() {
                return Err(ApiError {
                    status: StatusCode::BAD_REQUEST,
                    message: "Enter a goal objective".into(),
                });
            }
            params["objective"] = Value::String(objective.into());
            "thread/goal/set"
        }
        GoalAction::Pause | GoalAction::Resume | GoalAction::Complete => {
            params["status"] = Value::String(
                match input.action {
                    GoalAction::Pause => "paused",
                    GoalAction::Resume => "active",
                    _ => "complete",
                }
                .into(),
            );
            "thread/goal/set"
        }
        GoalAction::Clear => "thread/goal/clear",
    };
    let observed_thread = thread.clone();
    let current = tokio::task::spawn_blocking(move || {
        read_goals(
            crate::session_store::sessions_root().parent()?,
            Some(&observed_thread),
        )?
        .into_iter()
        .next()
    })
    .await
    .ok()
    .flatten();
    if !current.is_some_and(|goal| {
        goal.objective == input.expected_objective && goal.status == input.expected_status
    }) {
        return Err(activity_conflict(
            "The goal changed. Refresh it and try again.",
        ));
    }
    let result = if let Some(tx) = live_controls(&state, &id).await {
        run_control(tx, ActivityCommand::Goal { method, params }).await?
    } else {
        if resumes {
            return Err(activity_conflict(
                "Start the goal continuation in its session",
            ));
        }
        let cwd = state
            .project_root_path_for_session(&id)
            .await
            .map_err(activity_conflict)?;
        let runtime = state
            .native_agent_launch_for_session(AgentKind::Codex, Some(&id))
            .await
            .map_err(|error| activity_conflict(error.to_string()))?;
        crate::adapter::mutate_idle_codex_goal(
            Path::new(&cwd),
            &thread,
            method,
            params,
            runtime.as_ref(),
        )
        .await
        .map_err(|error| activity_conflict(error.to_string()))?
    };
    if method == "thread/goal/clear" && result["cleared"] != true {
        return Err(activity_conflict("Codex did not clear this goal"));
    }
    Ok(StatusCode::NO_CONTENT)
}

fn codex_thread_id(session: &SessionSummary) -> &str {
    session
        .runtime_session_ref
        .as_deref()
        .unwrap_or(&session.id)
}

pub(crate) async fn get(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<Overview>>, ApiError> {
    crate::api::authorize_request(&headers, &state).await?;
    let goal_rows = tokio::task::spawn_blocking(|| {
        let root = crate::session_store::sessions_root();
        read_goals(root.parent()?, None)
    });
    let hidden = crate::workspace_agent::session_management::hidden_sessions(&state).await;
    let sessions = state.list_sessions().await;
    let counts = state.background_process_counts().await;
    let mut background_tasks = Vec::new();
    let mut codex_threads = HashMap::new();
    for session in &sessions {
        if hidden.contains(&session.id) || is_internal_acceptance_session_id(&session.id) {
            continue;
        }
        if let Some(&process_count) = counts.get(&session.id) {
            background_tasks.push(BackgroundTask {
                session_id: session.id.clone(),
                project_id: session.project_id.clone(),
                session_title: session.title.clone(),
                process_count,
                needs_approval: session.pending_approval.is_some()
                    || matches!(session.status, SessionStatus::AwaitingApproval),
            });
        }
        if session.agent == AgentKind::Codex {
            codex_threads
                .entry(codex_thread_id(session))
                .or_insert(session);
        }
    }
    background_tasks.sort_by_key(|task| !task.needs_approval);
    let goals = goal_rows.await.ok().flatten().map(|goals| {
        goals
            .into_iter()
            .filter_map(|row| {
                let session = codex_threads.get(row.thread_id.as_str())?;
                Some(Goal {
                    session_id: session.id.clone(),
                    project_id: session.project_id.clone(),
                    session_title: session.title.clone(),
                    objective: row.objective,
                    status: row.status,
                })
            })
            .collect()
    });
    Ok(Json(ApiResponse {
        data: Overview {
            background_tasks,
            goals,
        },
    }))
}

struct GoalRow {
    thread_id: String,
    objective: String,
    status: String,
}

fn read_goals(home: &Path, thread_id: Option<&str>) -> Option<Vec<GoalRow>> {
    // Use the current native database without creating or migrating provider files.
    let entries = match fs::read_dir(home) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Some(Vec::new()),
        Err(_) => return None,
    };
    let mut latest = None;
    for entry in entries {
        let entry = entry.ok()?;
        let name = entry.file_name();
        let Some(version) = name.to_str().and_then(|name| {
            name.strip_prefix("goals_")?
                .strip_suffix(".sqlite")?
                .parse::<u32>()
                .ok()
        }) else {
            continue;
        };
        if latest
            .as_ref()
            .is_none_or(|(current, _)| version >= *current)
        {
            latest = Some((version, entry.path()));
        }
    }
    let Some((_, path)) = latest else {
        return Some(Vec::new());
    };
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).ok()?;
    db.busy_timeout(std::time::Duration::from_millis(300))
        .ok()?;
    let mut query = db
        .prepare(
            "SELECT thread_id, objective, status FROM thread_goals
         WHERE status != 'complete' AND (?1 IS NULL OR thread_id = ?1)
         ORDER BY updated_at_ms DESC, thread_id",
        )
        .ok()?;
    query
        .query_map([thread_id], |row| {
            Ok(GoalRow {
                thread_id: row.get(0)?,
                objective: row.get(1)?,
                status: row.get(2)?,
            })
        })
        .ok()?
        .collect::<rusqlite::Result<Vec<_>>>()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn background_process_output_is_scoped_and_bounded() {
        let mut processes = BackgroundProcesses::default();
        processes.command_output("item-1", &vec![b'x'; OUTPUT_BYTES], false);
        processes.command_output("item-1", b"last line", false);
        assert!(processes.update_terminals(vec![serde_json::json!({
            "processId": "term-1", "itemId": "item-1", "command": "flutter test",
        })]));
        processes.process_output("proc-2".into(), b"second process", false);
        assert_eq!(processes.count(), 2);
        assert!(
            processes
                .snapshot(None)
                .iter()
                .all(|task| task.output.is_none())
        );

        let tasks = processes.snapshot(None);
        let tasks = processes.snapshot(Some(&tasks[0].id));
        let first = &tasks[0];
        let output = first.output.as_deref().unwrap();
        assert_eq!(first.command.as_deref(), Some("flutter test"));
        assert_eq!(output.len(), OUTPUT_BYTES);
        assert!(output.ends_with("last line"));
        assert!(first.output_truncated);
        assert!(tasks[1].output.is_none());

        assert!(processes.update_terminals(Vec::new()));
        processes.exited("proc-2");
        assert_eq!(processes.count(), 0);
    }

    #[test]
    fn reads_current_native_goals_without_creating_a_database() {
        let home = std::env::temp_dir().join(format!("omni-goals-{}", uuid::Uuid::new_v4()));
        assert!(read_goals(&home, None).unwrap().is_empty());
        fs::create_dir(&home).unwrap();
        assert!(read_goals(&home, None).unwrap().is_empty());
        assert_eq!(fs::read_dir(&home).unwrap().count(), 0);

        let db = Connection::open(home.join("goals_1.sqlite")).unwrap();
        db.execute_batch(
            "CREATE TABLE thread_goals (
                thread_id TEXT PRIMARY KEY, objective TEXT, status TEXT, updated_at_ms INTEGER
             );
             INSERT INTO thread_goals VALUES
                ('first', 'Index the workspace', 'active', 1),
                ('second', 'Verify recovery', 'paused', 2),
                ('third', 'Release', 'complete', 3);",
        )
        .unwrap();
        let goals = read_goals(&home, None).unwrap();
        assert_eq!(goals.len(), 2);
        assert_eq!(goals[0].thread_id, "second");
        assert_eq!(goals[0].status, "paused");
        let scoped = read_goals(&home, Some("first")).unwrap();
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].thread_id, "first");
        db.execute("DELETE FROM thread_goals WHERE thread_id = ?1", ["second"])
            .unwrap();
        assert_eq!(read_goals(&home, None).unwrap().len(), 1);
        drop(db);

        fs::write(home.join("goals_2.sqlite"), b"invalid database").unwrap();
        assert!(read_goals(&home, None).is_none());
        fs::remove_dir_all(home).unwrap();
    }
}
