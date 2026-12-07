use super::*;
use std::os::unix::{fs::PermissionsExt, process::ExitStatusExt};

use crate::{
    execution_health::ExecutionPhase,
    models::PiExtensionUiResponseInput,
    session_domain::{CancelStatus, DecisionStatus, Turn},
};
use serde_json::{Value, json};
use tokio::process::Command;

const SESSION: &str = "recovery-session";
const FIRST: &str = "first-turn";
const QUEUED: &str = "queued-turn";
const CONTROL: &str = "original-control";
const CASE: &str = "OMNI_TEST_RECOVERY_CASE";
const ROOT: &str = "OMNI_TEST_RECOVERY_ROOT";
const PHASE: &str = "OMNI_TEST_RECOVERY_PHASE";

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("bridge-recovery-{}", Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        for (name, script) in [
            (
                "codex",
                include_str!("../tests/fixtures/codex_recovery_fault.py"),
            ),
            (
                "opencode",
                include_str!("../tests/fixtures/opencode_handoff.py"),
            ),
        ] {
            let path = root.join(name);
            fs::write(&path, script).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let database = rusqlite::Connection::open(root.join("opencode.db")).unwrap();
        database.execute_batch(
            "CREATE TABLE session(id TEXT PRIMARY KEY, directory TEXT, title TEXT, time_updated INTEGER, time_archived INTEGER);
             CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT);
             CREATE TABLE part(id TEXT PRIMARY KEY, session_id TEXT, message_id TEXT, time_created INTEGER, data TEXT);
             INSERT INTO message VALUES('old', 'ses_test', 10, '{\"role\":\"assistant\",\"parentID\":\"old-user\",\"finish\":\"stop\",\"time\":{\"completed\":11}}');
             INSERT INTO part VALUES('old-part', 'ses_test', 'old', 11, '{\"type\":\"text\",\"text\":\"old reply\"}');",
        ).unwrap();
        Self(root)
    }

    fn bridge(&self, test: &str, case: &str, phase: &str) -> Command {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                &format!("app_state::session_recovery_tests::{test}"),
                "--nocapture",
            ])
            .env(ROOT, &self.0)
            .env(CASE, case)
            .env(PHASE, phase)
            .env("XDG_CONFIG_HOME", self.0.join("config"))
            .env("XDG_DATA_HOME", self.0.join("data"))
            .env("PI_CODING_AGENT_DIR", self.0.join("pi"))
            .env("CODEX_HOME", self.0.join("codex-home"))
            .env(
                "OMNI_CODE_CODEX_SESSIONS_DIR",
                self.0.join("codex-home/sessions"),
            )
            .env("OMNI_CODE_CODEX_BIN", self.0.join("codex"))
            .env("OMNI_CODE_OPENCODE_BIN", self.0.join("opencode"))
            .env("OMNI_CODE_OPENCODE_DB", self.0.join("opencode.db"))
            .env("OMNI_TEST_OPENCODE_HANDOFF", case)
            .kill_on_drop(true);
        command
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn wait_until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("fixture did not reach the requested fault boundary");
}

async fn open_bridge(root: &Path) -> Arc<AppState> {
    let state = Arc::new(
        AppState::new_with_paths(
            root.join("settings.json"),
            root.join("runtime.json"),
            root.join("metadata.json"),
        )
        .await,
    );
    state.clear_push_devices_for_test().await;
    state
}

fn command(turn: &str, user: &str, text: &str) -> CreateTurnCommand {
    serde_json::from_value(json!({
        "command_id": format!("command-{turn}"),
        "turn_id": turn, "user_message_id": user, "content": text, "input_mode": "text",
    }))
    .unwrap()
}

fn saved(state: &AppState) -> SessionState {
    state
        .session_domain
        .session_state(SESSION)
        .unwrap()
        .unwrap()
}

fn get_turn<'a>(snapshot: &'a SessionState, id: &str) -> &'a Turn {
    snapshot.turns.iter().find(|turn| turn.id == id).unwrap()
}

fn final_text(turn: &Turn) -> Option<&str> {
    let id = turn.final_assistant_message_id.as_deref()?;
    turn.segments
        .iter()
        .filter_map(|segment| segment.message.as_ref())
        .find(|message| message.id == id)
        .map(|message| message.content.as_str())
}

async fn start_with_queue(root: &Path, agent: AgentKind) -> Arc<AppState> {
    let state = open_bridge(root).await;
    let project = state
        .create_project(CreateProjectInput {
            name: "Recovery project".into(),
            root_path: root.to_str().unwrap().into(),
        })
        .await;
    let session = state
        .create_session(CreateSessionInput {
            client_session_id: SESSION.into(),
            project_id: project.id,
            title: Some("Recovery test".into()),
            agent,
            brief_reply_mode: false,
            approval_mode: Default::default(),
            provider_id: None,
            reasoning_effort: None,
            model: None,
        })
        .await
        .unwrap();
    assert_eq!(session.id, SESSION);
    if agent == AgentKind::OpenCode {
        state
            .set_provider_session_ref(SESSION, Some("ses_test".into()))
            .await;
    }
    state
        .accept_domain_turn(
            SESSION,
            &command(FIRST, "first-user", "first prompt"),
            None,
            None,
        )
        .await
        .unwrap();
    state
        .enqueue_domain_turn(
            SESSION,
            &command(QUEUED, "queued-user", "queued prompt"),
            None,
            None,
        )
        .await
        .unwrap();
    assert!(state.dispatch_accepted_turn(Some(FIRST)).await);
    state
}

fn assert_queue_is_held(state: &AppState) {
    let snapshot = saved(state);
    assert_eq!(snapshot.session.active_turn_id.as_deref(), Some(FIRST));
    assert_eq!(snapshot.queued.len(), 1);
    assert_eq!(snapshot.queued[0].queue_id, QUEUED);
    assert!(!state.session_domain.promote_next_queued_turn().unwrap());
}

async fn finish_queued_turn(state: &Arc<AppState>) {
    wait_until(|| state.session_domain.promote_next_queued_turn().unwrap()).await;
    wait_until(|| saved(state).session.active_turn_id.as_deref() == Some(QUEUED)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while state.turn_in_flight_for_test(SESSION).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(state.dispatch_accepted_turn(Some(QUEUED)).await);
    wait_until(|| get_turn(&saved(state), QUEUED).status.is_terminal()).await;
    let snapshot = saved(state);
    assert_eq!(
        snapshot
            .turns
            .iter()
            .filter(|turn| !turn.id.starts_with("imported-turn-"))
            .count(),
        2
    );
    assert_eq!(get_turn(&snapshot, QUEUED).status, TurnStatus::Completed);
    assert_eq!(
        final_text(get_turn(&snapshot, QUEUED)),
        Some("queued reply")
    );
    assert!(snapshot.queued.is_empty());
    assert!(!state.dispatch_accepted_turn(Some(QUEUED)).await);
}

async fn stop_at_boundary(test: &str, case: &str, fixture: &Fixture) {
    let log_path = fixture.0.join("bridge-before.log");
    let mut child = fixture
        .bridge(test, case, "before")
        .stdout(fs::File::create(&log_path).unwrap())
        .stderr(fs::OpenOptions::new().append(true).open(&log_path).unwrap())
        .spawn()
        .unwrap();
    let reached = tokio::time::timeout(Duration::from_secs(20), async {
        while !fixture.0.join("bridge-ready").exists() {
            if child.try_wait().unwrap().is_some() {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        true
    })
    .await
    .unwrap_or(false);
    assert!(reached, "{case}: {}", fs::read_to_string(log_path).unwrap());
    child.start_kill().unwrap();
    let killed = child.wait().await.unwrap();
    assert_eq!(killed.signal(), Some(9));
}

async fn run_child(fixture: &Fixture, test: &str, case: &str, phase: &str) -> String {
    let output = tokio::time::timeout(
        Duration::from_secs(25),
        fixture.bridge(test, case, phase).output(),
    )
    .await
    .unwrap()
    .unwrap();
    let logs = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "{case}: {logs}");
    logs
}

fn receipt_status(state: &AppState) -> Value {
    state
        .domain_command_result(SESSION, CONTROL)
        .unwrap()
        .unwrap()["status"]
        .clone()
}

async fn submit_control(state: &Arc<AppState>, case: &str, expected: &str, first: bool) {
    match case {
        "cancel" => {
            let receipt = state
                .request_domain_cancel(SESSION, FIRST, CONTROL)
                .await
                .unwrap();
            let expected = match expected {
                "cancelled" => CancelStatus::Cancelled,
                "pending" => CancelStatus::Pending,
                _ => unreachable!(),
            };
            assert_eq!(receipt.status, expected);
        }
        "approval" => {
            let (receipt, sent) = state
                .request_domain_approval(SESSION, FIRST, "77", CONTROL, ApprovalChoice::Accept)
                .await
                .unwrap();
            assert_eq!(
                receipt.status,
                if expected == "pending" {
                    DecisionStatus::Pending
                } else {
                    DecisionStatus::Expired
                }
            );
            assert_eq!(sent, first);
        }
        "answer" => {
            let (receipt, sent) = state
                .request_domain_answer(
                    SESSION,
                    FIRST,
                    "78",
                    CONTROL,
                    PiExtensionUiResponseInput {
                        cancelled: false,
                        value: Some(json!({"focus": "recovery"})),
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                receipt.status,
                if expected == "pending" {
                    DecisionStatus::Pending
                } else {
                    DecisionStatus::Expired
                }
            );
            assert_eq!(sent, first);
        }
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn codex_control_ack_lost_in_bridge_crash() {
    const TEST: &str = "codex_control_ack_lost_in_bridge_crash";
    let Ok(case) = std::env::var(CASE) else {
        for case in ["cancel", "approval", "answer"] {
            let fixture = Fixture::new();
            stop_at_boundary(TEST, case, &fixture).await;
            run_child(&fixture, TEST, case, "after").await;
        }
        return;
    };
    let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
    if std::env::var(PHASE).unwrap() == "before" {
        let state = start_with_queue(&root, AgentKind::Codex).await;
        wait_until(|| {
            let snapshot = saved(&state);
            let turn = get_turn(&snapshot, FIRST);
            match case.as_str() {
                "approval" => snapshot.session.pending_approval_id.as_deref() == Some("77"),
                "answer" => turn
                    .segments
                    .iter()
                    .flat_map(|segment| &segment.activities)
                    .any(|activity| activity.kind == ActivityKind::Question),
                _ => turn.status == TurnStatus::Running,
            }
        })
        .await;
        if case == "cancel" {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !state.has_cancel_sender_for_test(SESSION).await {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
        submit_control(&state, &case, "pending", true).await;
        wait_until(|| root.join("agent-ready").exists()).await;
        assert_eq!(receipt_status(&state), "pending");
        assert_queue_is_held(&state);
        fs::write(root.join("bridge-ready"), []).unwrap();
        std::future::pending::<()>().await;
        unreachable!();
    }
    let state = open_bridge(&root).await;
    assert_queue_is_held(&state);
    assert_eq!(
        get_turn(&saved(&state), FIRST)
            .execution
            .as_ref()
            .unwrap()
            .phase,
        ExecutionPhase::Unconfirmed
    );
    submit_control(&state, &case, "pending", false).await;
    assert_eq!(receipt_status(&state), "pending");
    assert!(!state.dispatch_accepted_turn(Some(FIRST)).await);

    fs::write(root.join("release"), []).unwrap();
    wait_until(|| root.join("archive-ready").exists()).await;
    let recovered = state.domain_session_state(SESSION).await.unwrap().unwrap();
    let first = get_turn(&recovered, FIRST);
    let expected_receipt = if case == "cancel" {
        assert_eq!(first.status, TurnStatus::Cancelled);
        assert_eq!(final_text(first), None);
        "cancelled"
    } else {
        assert_eq!(first.status, TurnStatus::Completed);
        assert_eq!(final_text(first), Some(format!("{case} reply").as_str()));
        "expired"
    };
    assert!(recovered.session.active_turn_id.is_none());
    assert_eq!(recovered.session.pending_approval_id, None);
    assert_eq!(receipt_status(&state), expected_receipt);
    submit_control(&state, &case, expected_receipt, false).await;
    finish_queued_turn(&state).await;
    assert_eq!(
        fs::read_to_string(root.join("starts")).unwrap(),
        "first-user\nqueued-user\n"
    );
    assert_eq!(
        fs::read_to_string(root.join("controls")).unwrap(),
        format!("{case}\n")
    );
    assert_eq!(
        fs::read_to_string(root.join("effects")).unwrap(),
        "control applied\n"
    );
}

#[tokio::test]
async fn opencode_resolves_exact_turn_after_bridge_is_killed() {
    const TEST: &str = "opencode_resolves_exact_turn_after_bridge_is_killed";
    let Ok(case) = std::env::var(CASE) else {
        for case in ["restart-text", "restart-tool-only", "restart-failed"] {
            let fixture = Fixture::new();
            stop_at_boundary(TEST, case, &fixture).await;
            run_child(&fixture, TEST, case, "after").await;
        }
        return;
    };
    let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
    if std::env::var(PHASE).unwrap() == "before" {
        let state = start_with_queue(&root, AgentKind::OpenCode).await;
        wait_until(|| {
            let snapshot = saved(&state);
            let turn = get_turn(&snapshot, FIRST);
            let saw_tool = turn
                .segments
                .iter()
                .flat_map(|segment| &segment.activities)
                .any(|activity| {
                    activity.payload.pointer("/properties/part/id") == Some(&json!("first-tool"))
                });
            let saw_text = turn
                .segments
                .iter()
                .filter_map(|segment| segment.message.as_ref())
                .any(|message| message.content == "recovered ");
            root.join("agent-ready").exists() && saw_tool && (case != "restart-text" || saw_text)
        })
        .await;
        assert_queue_is_held(&state);
        fs::write(root.join("bridge-ready"), []).unwrap();
        std::future::pending::<()>().await;
        unreachable!();
    }
    let state = open_bridge(&root).await;
    assert_queue_is_held(&state);
    let pending = saved(&state);
    let first = get_turn(&pending, FIRST);
    assert_eq!(
        first.execution.as_ref().unwrap().phase,
        ExecutionPhase::Unconfirmed
    );
    let streamed_tool = first
        .segments
        .iter()
        .flat_map(|segment| &segment.activities)
        .find(|activity| {
            activity.payload.pointer("/properties/part/id") == Some(&json!("first-tool"))
        })
        .unwrap();
    let streamed_reply = first
        .segments
        .iter()
        .filter_map(|segment| segment.message.as_ref())
        .find(|message| message.content == "recovered ");
    assert!(!state.dispatch_accepted_turn(Some(FIRST)).await);

    fs::write(root.join("release"), []).unwrap();
    wait_until(|| root.join("archive-ready").exists()).await;
    let recovered = state.domain_session_state(SESSION).await.unwrap().unwrap();
    let first = get_turn(&recovered, FIRST);
    let failed = case == "restart-failed";
    let tool_output = if failed { "tool failed" } else { "tool output" };
    if failed {
        assert_eq!(first.status, TurnStatus::Failed);
        assert_eq!(
            first.terminal_error.as_deref(),
            Some("OpenCode execution failed")
        );
        assert_eq!(final_text(first), None);
    } else {
        assert_eq!(first.status, TurnStatus::Completed);
        assert_eq!(
            final_text(first),
            (case == "restart-text").then_some("recovered OpenCode reply")
        );
        assert_eq!(
            first.final_assistant_message_id.as_deref(),
            streamed_reply.map(|message| message.id.as_str())
        );
    }
    let matches = first
        .segments
        .iter()
        .flat_map(|segment| &segment.activities)
        .filter(|activity| {
            activity.payload.pointer("/properties/part/id") == Some(&json!("first-tool"))
        })
        .collect::<Vec<_>>();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].id, streamed_tool.id);
    assert_eq!(matches[0].kind, ActivityKind::ToolResult);
    assert_eq!(
        matches[0].state,
        if failed {
            EntityState::Failed
        } else {
            EntityState::Completed
        }
    );
    assert_eq!(matches[0].payload["result"], tool_output);
    assert!(recovered.session.active_turn_id.is_none());
    let frames = state
        .ag_ui_frames_after(SESSION, pending.ag_ui_cursor.as_ref().unwrap())
        .unwrap();
    let frames: Vec<_> = frames
        .iter()
        .map(|frame| serde_json::from_str::<Value>(&frame.json).unwrap())
        .collect();
    assert!(frames.iter().any(|frame| frame["type"]
        == if case == "restart-failed" {
            "RUN_ERROR"
        } else {
            "RUN_FINISHED"
        }));
    assert!(frames.iter().any(|frame| {
        frame["type"] == "TOOL_CALL_RESULT"
            && frame["toolCallId"] == streamed_tool.id
            && frame["content"]
                .as_str()
                .is_some_and(|content| content.contains(tool_output))
    }));
    finish_queued_turn(&state).await;
    assert_eq!(
        fs::read_to_string(root.join("starts")).unwrap(),
        "first\nqueued\n"
    );
}

#[tokio::test]
async fn codex_sqlite_full_after_file_change_recovers_without_replay() {
    const TEST: &str = "codex_sqlite_full_after_file_change_recovers_without_replay";
    let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) else {
        let fixture = Fixture::new();
        let logs = run_child(&fixture, TEST, "sqlite-full", "disk-full").await;
        assert!(logs.contains("could not commit native outcome"), "{logs}");
        assert!(logs.contains("database or disk is full"), "{logs}");
        return;
    };
    let state = start_with_queue(&root, AgentKind::Codex).await;
    wait_until(|| {
        root.join("agent-ready").exists()
            && get_turn(&saved(&state), FIRST).status == TurnStatus::Running
    })
    .await;
    let before = saved(&state);
    let original_limit = {
        let connection = state.session_domain.connection_for_test();
        let read = |pragma: &str| {
            connection
                .query_row(pragma, [], |row| row.get::<_, u32>(0))
                .unwrap()
        };
        let limit = read("PRAGMA max_page_count");
        let page_count = read("PRAGMA page_count");
        assert_eq!(
            read(&format!("PRAGMA max_page_count = {page_count}")),
            page_count
        );
        // Verify the quota on the exact connection used by the production worker.
        let error = connection.execute(
            "UPDATE domain_turns SET state_json = state_json || hex(zeroblob(1000000)) WHERE id = ?1",
            [FIRST],
        ).unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DiskFull)
        );
        limit
    };
    fs::write(root.join("release"), []).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while state.turn_in_flight_for_test(SESSION).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let after = saved(&state);
    assert_eq!(after.cursor, before.cursor);
    assert_eq!(after.ag_ui_cursor, before.ag_ui_cursor);
    assert_eq!(get_turn(&after, FIRST).status, TurnStatus::Running);
    assert_eq!(final_text(get_turn(&after, FIRST)), None);
    assert_queue_is_held(&state);
    assert!(!state.dispatch_accepted_turn(Some(FIRST)).await);
    assert_eq!(
        fs::read_to_string(root.join("effects")).unwrap(),
        "file written\n"
    );

    {
        let connection = state.session_domain.connection_for_test();
        let limit = connection
            .query_row(
                &format!("PRAGMA max_page_count = {original_limit}"),
                [],
                |row| row.get::<_, u32>(0),
            )
            .unwrap();
        assert_eq!(limit, original_limit);
    }
    let recovered = state.domain_session_state(SESSION).await.unwrap().unwrap();
    let first = get_turn(&recovered, FIRST);
    assert_eq!(first.status, TurnStatus::Completed);
    let expected = "disk output ".repeat(16384) + "complete";
    assert!(
        final_text(first) == Some(expected.as_str()),
        "Recovered output did not match the native archive"
    );
    assert!(recovered.cursor > before.cursor);
    assert!(recovered.session.active_turn_id.is_none());
    finish_queued_turn(&state).await;
    assert_eq!(
        fs::read_to_string(root.join("starts")).unwrap(),
        "first-user\nqueued-user\n"
    );
    assert_eq!(
        fs::read_to_string(root.join("effects")).unwrap(),
        "file written\n"
    );
}
