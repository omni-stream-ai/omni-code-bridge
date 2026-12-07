use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Mutex,
};

use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::broadcast;

use crate::{
    execution_health::{ExecutionHealth, ExecutionPhase},
    models::{ChatMessage, MessageRole, ProjectSummary, SessionDiffEvent, SessionSummary},
    session_ag_ui,
    session_domain::{
        ActivityUpdate, AgentProjection, AnswerDecisionResult, ApprovalDecisionResult, Attachment,
        CancelStatus, CancelTurnResult, ClaimedQueueTurn, CreateTurnCommand, CreateTurnResult,
        DecisionStatus, DomainMessage, DomainSession, DomainSessionStatus, EntityState, ForkOrigin,
        MessagePurpose, QueueCommandResult, QueueCommandStatus, QueuedTurn, Segment, SegmentKind,
        SessionConfig, SessionDomainEvent, SessionState, StartTurnResult, SteerTurnCommand,
        SteerTurnResult, Turn, TurnStatus,
    },
    session_uploads,
};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
pub(crate) struct DispatchTurn {
    pub command: CreateTurnCommand,
    pub approval_language: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct UnconfirmedNativeTurn {
    pub session_id: String,
    pub turn_id: String,
    pub thread_id: String,
    pub native_turn_id: Option<String>,
    pub client_message_id: Option<String>,
}

pub(crate) struct OpenCodeHandoff {
    pub session_id: String,
    pub turn_id: String,
    pub runtime_session_id: String,
    pub input_id: String,
    pub reply_id: String,
    pub database_path: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct StoredAnswer {
    #[serde(flatten)]
    receipt: AnswerDecisionResult,
    fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response: Option<crate::models::PiExtensionUiResponseInput>,
}

pub struct SessionDomainStore {
    connection: Mutex<Connection>,
    event_tx: broadcast::Sender<SessionDomainEvent>,
    upload_root: PathBuf,
}

impl SessionDomainStore {
    pub fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let mut connection = Connection::open(path).map_err(|error| error.to_string())?;
        // Creation receipts and inline compression were introduced together.
        // An older database without receipts has no compressed rows to migrate.
        let may_have_inline_compressed_frames = connection.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'domain_session_creations')",
            [], |row| row.get::<_, bool>(0),
        ).map_err(|error| error.to_string())?;
        connection
            .execute_batch(
                r#"
                PRAGMA journal_mode = WAL;
                PRAGMA foreign_keys = ON;
                PRAGMA synchronous = NORMAL;

                CREATE TABLE IF NOT EXISTS domain_sessions (
                    id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    state_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS domain_sessions_project_updated
                    ON domain_sessions(project_id, updated_at DESC);

                CREATE TABLE IF NOT EXISTS app_created_sessions (id TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS domain_session_creations (
                    session_id TEXT PRIMARY KEY REFERENCES domain_sessions(id) ON DELETE CASCADE,
                    session_json TEXT NOT NULL,
                    project_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS domain_turns (
                    id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL REFERENCES domain_sessions(id) ON DELETE CASCADE,
                    sequence INTEGER NOT NULL,
                    version INTEGER NOT NULL,
                    state_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(session_id, sequence)
                );
                CREATE INDEX IF NOT EXISTS domain_turns_session_sequence
                    ON domain_turns(session_id, sequence);

                CREATE TABLE IF NOT EXISTS domain_submitted_message_ids (
                    session_id TEXT NOT NULL REFERENCES domain_sessions(id) ON DELETE CASCADE,
                    message_id TEXT NOT NULL,
                    PRIMARY KEY(session_id, message_id)
                );
                INSERT OR IGNORE INTO domain_submitted_message_ids(session_id, message_id)
                SELECT session_id, json_extract(state_json, '$.user_message.id') FROM domain_turns
                WHERE json_extract(state_json, '$.user_message.id') IS NOT NULL;

                CREATE TABLE IF NOT EXISTS domain_turn_dispatch (
                    turn_id TEXT PRIMARY KEY REFERENCES domain_turns(id) ON DELETE CASCADE,
                    job_json TEXT NOT NULL,
                    claimed INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS domain_turn_dispatch_ready
                    ON domain_turn_dispatch(claimed) WHERE claimed = 0;

                CREATE TABLE IF NOT EXISTS domain_turn_retries (
                    source_turn_id TEXT PRIMARY KEY REFERENCES domain_turns(id) ON DELETE CASCADE,
                    retry_turn_id TEXT NOT NULL REFERENCES domain_turns(id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS domain_session_queue (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    queue_id TEXT NOT NULL UNIQUE,
                    session_id TEXT NOT NULL REFERENCES domain_sessions(id) ON DELETE CASCADE,
                    view_json TEXT NOT NULL,
                    job_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS domain_session_queue_order
                    ON domain_session_queue(session_id, sequence);
                INSERT OR IGNORE INTO domain_submitted_message_ids(session_id, message_id)
                SELECT session_id, json_extract(view_json, '$.message_id') FROM domain_session_queue;

                CREATE TABLE IF NOT EXISTS domain_session_queue_pauses (
                    session_id TEXT PRIMARY KEY REFERENCES domain_sessions(id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS domain_events (
                    event_id INTEGER NOT NULL,
                    session_id TEXT NOT NULL REFERENCES domain_sessions(id) ON DELETE CASCADE,
                    session_version INTEGER NOT NULL,
                    turn_id TEXT,
                    event_type TEXT NOT NULL,
                    entity_id TEXT,
                    entity_revision INTEGER,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(session_id, event_id)
                );
                CREATE INDEX IF NOT EXISTS domain_events_session_event
                    ON domain_events(session_id, event_id);

                CREATE TABLE IF NOT EXISTS domain_ag_ui_epoch (
                    id INTEGER PRIMARY KEY CHECK(id = 1),
                    epoch TEXT NOT NULL
                );
                INSERT OR IGNORE INTO domain_ag_ui_epoch(id, epoch)
                    VALUES(1, lower(hex(randomblob(16))));

                CREATE TABLE IF NOT EXISTS domain_ag_ui_frames (
                    session_id TEXT NOT NULL REFERENCES domain_sessions(id) ON DELETE CASCADE,
                    sequence INTEGER NOT NULL,
                    frame_json TEXT NOT NULL,
                    compressed_frame BLOB,
                    PRIMARY KEY(session_id, sequence)
                );

                CREATE TABLE IF NOT EXISTS domain_command_results (
                    command_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    command_type TEXT NOT NULL,
                    result_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS provider_bindings (
                    provider TEXT NOT NULL,
                    provider_entity_type TEXT NOT NULL,
                    provider_entity_id TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    turn_id TEXT,
                    entity_id TEXT,
                    PRIMARY KEY(provider, provider_entity_type, provider_entity_id)
                );

                CREATE TABLE IF NOT EXISTS domain_native_turns (
                    turn_id TEXT PRIMARY KEY REFERENCES domain_turns(id) ON DELETE CASCADE,
                    thread_id TEXT NOT NULL,
                    native_turn_id TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS domain_codex_handoffs (
                    turn_id TEXT PRIMARY KEY REFERENCES domain_turns(id) ON DELETE CASCADE,
                    thread_id TEXT,
                    client_message_id TEXT
                );
                CREATE TABLE IF NOT EXISTS domain_opencode_handoffs (
                    turn_id TEXT PRIMARY KEY REFERENCES domain_turns(id) ON DELETE CASCADE,
                    runtime_session_id TEXT,
                    input_id TEXT,
                    reply_id TEXT,
                    database_path TEXT
                );
                "#,
            )
            .map_err(|error| error.to_string())?;
        let has_compressed_frame = connection.query_row(
            "SELECT EXISTS (SELECT 1 FROM pragma_table_info('domain_ag_ui_frames') WHERE name = 'compressed_frame')",
            [], |row| row.get::<_, bool>(0),
        ).map_err(|error| error.to_string())?;
        if !has_compressed_frame {
            let transaction = connection
                .transaction()
                .map_err(|error| error.to_string())?;
            transaction
                .execute(
                    "ALTER TABLE domain_ag_ui_frames ADD COLUMN compressed_frame BLOB",
                    [],
                )
                .map_err(|error| error.to_string())?;
            if may_have_inline_compressed_frames {
                transaction
                    .execute(
                        "UPDATE domain_ag_ui_frames
                     SET compressed_frame = frame_json,
                         frame_json = json_object('type', 'CUSTOM', 'name', 'omni.history.changed',
                             'value', json_object('sessionId', session_id))
                     WHERE typeof(frame_json) = 'blob'",
                        [],
                    )
                    .map_err(|error| error.to_string())?;
            }
            transaction.commit().map_err(|error| error.to_string())?;
        }
        connection
            .execute_batch(session_uploads::SCHEMA)
            .map_err(|error| error.to_string())?;
        let (event_tx, _) = broadcast::channel(1024);
        Ok(Self {
            connection: Mutex::new(connection),
            event_tx,
            upload_root: path.with_extension("uploads"),
        })
    }

    #[cfg(all(test, unix))]
    pub(crate) fn connection_for_test(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.connection.lock().unwrap()
    }

    pub(crate) fn upload_root(&self) -> &Path {
        &self.upload_root
    }

    pub(crate) fn register_upload(
        &self,
        upload: &session_uploads::StagedUpload<'_>,
    ) -> Result<(), String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        session_uploads::register(&connection, upload).map_err(|error| error.to_string())
    }

    pub(crate) fn session_upload(
        &self,
        id: &str,
    ) -> Result<Option<session_uploads::UploadRecord>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        session_uploads::lookup(&connection, id).map_err(|error| error.to_string())
    }

    pub(crate) fn expire_uploads(&self) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        session_uploads::remove_expired(&mut connection, &self.upload_root)
    }

    fn bind_attachments(
        &self,
        transaction: &Connection,
        session_id: &str,
        attachments: &[Attachment],
        body_parts: Option<&[crate::session_domain::BodyPart]>,
        claims: Option<&session_uploads::UploadClaims<'_>>,
    ) -> Result<Vec<Attachment>, DomainStoreError> {
        let attachments = session_uploads::bind(
            transaction,
            &self.upload_root,
            session_id,
            attachments,
            claims,
        )?;
        crate::session_domain::validate_body_parts(body_parts, &attachments)
            .map_err(|reason| DomainStoreError::Invalid(reason.into()))?;
        Ok(attachments)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<SessionDomainEvent> {
        self.event_tx.subscribe()
    }

    pub fn app_created_sessions(&self) -> Result<HashSet<String>, String> {
        let connection = self.connection.lock().map_err(|err| err.to_string())?;
        let mut query = connection
            .prepare("SELECT id FROM app_created_sessions")
            .map_err(|err| err.to_string())?;
        query
            .query_map([], |row| row.get(0))
            .and_then(|rows| rows.collect())
            .map_err(|err| err.to_string())
    }

    pub(crate) fn has_turns(&self, session_id: &str) -> Result<bool, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM domain_turns WHERE session_id = ?1)",
                [session_id],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
    }

    pub(crate) fn first_session_input(&self, session_id: &str) -> Result<Option<String>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection
            .query_row(
                "SELECT json_extract(state_json, '$.user_message.content')
             FROM domain_turns
             WHERE session_id = ?1
               AND json_extract(state_json, '$.status') != 'failed'
               AND trim(json_extract(state_json, '$.user_message.content')) != ''
             ORDER BY sequence LIMIT 1",
                [session_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())
    }

    pub(crate) fn latest_completed_analysis_turn(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection.query_row(
            "SELECT id FROM domain_turns WHERE session_id = ?1 AND json_extract(state_json, '$.status') = 'completed' ORDER BY sequence DESC LIMIT 1",
            [session_id], |row| row.get(0),
        ).optional().map_err(|error| error.to_string())
    }

    pub fn ensure_session(&self, legacy: &SessionSummary) -> Result<DomainSession, String> {
        self.ensure_session_with_origin(legacy, false, None, None, None)
    }

    #[cfg(test)]
    pub fn ensure_app_session(&self, legacy: &SessionSummary) -> Result<DomainSession, String> {
        self.ensure_session_with_origin(legacy, true, None, None, None)
    }

    pub(crate) fn persist_session_creation(
        &self,
        session: &SessionSummary,
        project: &ProjectSummary,
        runtime_plugin_id: Option<&str>,
    ) -> Result<(), String> {
        self.ensure_session_with_origin(session, true, None, Some(project), runtime_plugin_id)
            .map(|_| ())
    }

    pub(crate) fn runtime_plugin_id(&self, session_id: &str) -> Result<Option<String>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        Ok(read_session(&connection, session_id)?
            .and_then(|session| session.config.runtime_plugin_id))
    }

    pub(crate) fn session_creations(
        &self,
    ) -> Result<Vec<(SessionSummary, ProjectSummary)>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let mut query = connection
            .prepare("SELECT session_json, project_json FROM domain_session_creations")
            .map_err(|error| error.to_string())?;
        query
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|error| error.to_string())?
            .map(|row| {
                let (session, project) = row.map_err(|error| error.to_string())?;
                Ok((decode(&session)?, decode(&project)?))
            })
            .collect()
    }

    pub(crate) fn ensure_forked_session(
        &self,
        legacy: &SessionSummary,
        origin: ForkOrigin,
        runtime_plugin_id: Option<&str>,
    ) -> Result<(), String> {
        self.ensure_session_with_origin(legacy, true, Some(origin), None, runtime_plugin_id)
            .map(|_| ())
    }

    fn ensure_session_with_origin(
        &self,
        legacy: &SessionSummary,
        app_created: bool,
        origin: Option<ForkOrigin>,
        project: Option<&ProjectSummary>,
        runtime_plugin_id: Option<&str>,
    ) -> Result<DomainSession, String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        if project.is_some() {
            // The creation receipt is the durable record until the JSON checkpoint.
            connection
                .pragma_update(None, "synchronous", "FULL")
                .map_err(|error| error.to_string())?;
        }
        let result = self.write_session_creation(
            &mut connection,
            legacy,
            app_created,
            origin,
            project,
            runtime_plugin_id,
        );
        if project.is_some() {
            connection
                .pragma_update(None, "synchronous", "NORMAL")
                .map_err(|error| error.to_string())?;
        }
        result
    }

    fn write_session_creation(
        &self,
        connection: &mut Connection,
        legacy: &SessionSummary,
        app_created: bool,
        origin: Option<ForkOrigin>,
        project: Option<&ProjectSummary>,
        runtime_plugin_id: Option<&str>,
    ) -> Result<DomainSession, String> {
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        if app_created {
            transaction
                .execute(
                    "INSERT OR IGNORE INTO app_created_sessions(id) VALUES (?)",
                    [&legacy.id],
                )
                .map_err(|err| err.to_string())?;
        }
        let previous = read_session(&transaction, &legacy.id)?;
        let needs_event = previous
            .as_ref()
            .is_none_or(|session| origin.is_some() && session.forked_from.is_none());
        let mut session = previous.unwrap_or_else(|| domain_session_from_summary(legacy));
        let event = if needs_event {
            session.forked_from = origin;
            session.config.runtime_plugin_id = runtime_plugin_id.map(str::to_owned);
            write_session(&transaction, &session)?;
            Some(insert_event(
                &transaction,
                &session,
                None,
                "session.created",
                Some(&session.id),
                Some(session.version),
                json!({ "session": session }),
            )?)
        } else {
            None
        };
        if let Some(project) = project {
            if session.project_id != legacy.project_id
                || session.agent != legacy.agent
                || session.config.runtime_plugin_id.as_deref() != runtime_plugin_id
            {
                return Err("client_session_id is already used by another session".into());
            }
            transaction.execute(
                "INSERT INTO domain_session_creations VALUES (?1, ?2, ?3) ON CONFLICT(session_id) DO NOTHING",
                params![legacy.id, encode(legacy)?, encode(project)?],
            ).map_err(|error| error.to_string())?;
        }
        transaction.commit().map_err(|error| error.to_string())?;
        if let Some(event) = event {
            let _ = self.event_tx.send(event);
        }
        Ok(session)
    }

    pub(crate) fn active_turn_id(&self, session_id: &str) -> Result<Option<String>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        Ok(read_session(&connection, session_id)?.and_then(|session| session.active_turn_id))
    }

    pub(crate) fn session_event_position(
        &self,
        session_id: &str,
    ) -> Result<Option<(crate::models::AgentKind, i64, session_ag_ui::Cursor)>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let Some(session) = read_session(&connection, session_id)? else {
            return Ok(None);
        };
        let cursor = latest_cursor(&connection, session_id)?;
        let (_, ag_ui_cursor) =
            session_ag_ui::bounds(&connection, session_id).map_err(|error| error.to_string())?;
        Ok(Some((session.agent, cursor, ag_ui_cursor)))
    }

    pub fn session_state(&self, session_id: &str) -> Result<Option<SessionState>, String> {
        Ok(self
            .session_state_page(session_id, None)?
            .map(|(snapshot, _)| snapshot))
    }

    pub(crate) fn session_state_page(
        &self,
        session_id: &str,
        page: Option<(Option<i64>, usize)>,
    ) -> Result<Option<(SessionState, bool)>, String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(session) = read_session(&transaction, session_id)? else {
            return Ok(None);
        };
        use crate::models::AgentKind;
        // Historical imports can match native turns on another page. Project
        // these sessions against their full history before applying a limit.
        let page = match (page, session.agent) {
            (Some(_), AgentKind::ClaudeCode) => None,
            (Some(_), AgentKind::Codex) if transaction.query_row(
                "SELECT EXISTS (SELECT 1 FROM domain_turns WHERE session_id = ?1 AND id GLOB 'imported-turn-*')",
                [session_id], |row| row.get::<_, bool>(0),
            ).map_err(|error| error.to_string())? => None,
            _ => page,
        };
        let (turns, latest_turn_cancelled) =
            if let Some((before, limit)) = page {
                let mut statement = transaction.prepare(
                "SELECT state_json FROM domain_turns WHERE session_id = ?1 AND sequence < ?2
                 ORDER BY sequence DESC LIMIT ?3",
            ).map_err(|error| error.to_string())?;
                let mut turns = statement
                    .query_map(
                        params![session_id, before.unwrap_or(i64::MAX), limit],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|error| error.to_string())?
                    .map(|row| decode::<Turn>(&row.map_err(|error| error.to_string())?))
                    .collect::<Result<Vec<_>, _>>()?;
                let latest_turn_cancelled = if before.is_some() {
                    transaction
                        .query_row(
                            "SELECT json_extract(state_json, '$.status') = 'cancelled'
                     FROM domain_turns WHERE session_id = ?1 ORDER BY sequence DESC LIMIT 1",
                            [session_id],
                            |row| row.get::<_, bool>(0),
                        )
                        .optional()
                        .map_err(|error| error.to_string())?
                        .unwrap_or(false)
                } else {
                    turns
                        .first()
                        .is_some_and(|turn| turn.status == TurnStatus::Cancelled)
                };
                turns.reverse();
                (turns, latest_turn_cancelled)
            } else {
                let turns = read_turns(&transaction, session_id)?;
                let latest_turn_cancelled = turns
                    .last()
                    .is_some_and(|turn| turn.status == TurnStatus::Cancelled);
                (turns, latest_turn_cancelled)
            };
        let cursor = latest_cursor(&transaction, session_id)?;
        let (_, ag_ui_cursor) =
            session_ag_ui::bounds(&transaction, session_id).map_err(|error| error.to_string())?;
        let queued = read_queued_turns(&transaction, session_id)?;
        transaction.commit().map_err(|error| error.to_string())?;
        Ok(Some((
            SessionState {
                session,
                turns,
                cursor,
                ag_ui_cursor: Some(ag_ui_cursor),
                queued,
            },
            latest_turn_cancelled,
        )))
    }

    pub(crate) fn ag_ui_frames_after(
        &self,
        session_id: &str,
        after: &session_ag_ui::Cursor,
    ) -> Result<Vec<session_ag_ui::Frame>, session_ag_ui::ReplayError> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|error| session_ag_ui::ReplayError::Storage(error.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(session_ag_ui::ReplayError::from)?;
        session_ag_ui::read_page(&transaction, session_id, after)
    }

    pub(crate) fn rotate_log_epoch(&self) -> Result<(), String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection
            .execute(
                "UPDATE domain_ag_ui_epoch SET epoch = lower(hex(randomblob(16))) WHERE id = 1",
                [],
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub(crate) fn accepts_command_epoch(
        &self,
        session_id: &str,
        command_id: &str,
        epoch: &str,
    ) -> Result<bool, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection
            .query_row(
                "SELECT epoch = ?3 OR EXISTS (
                 SELECT 1 FROM domain_command_results WHERE session_id = ?1 AND command_id = ?2
             ) FROM domain_ag_ui_epoch WHERE id = 1",
                params![session_id, command_id, epoch],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
    }

    pub fn list_sessions(&self, project_id: Option<&str>) -> Result<Vec<DomainSession>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let project_filter = if project_id.is_some() {
            "AND project_id = ?1"
        } else {
            ""
        };
        let sql = format!(
            "SELECT state_json FROM domain_sessions AS session
            WHERE (session.id NOT GLOB 'first-work-*' OR EXISTS (
                SELECT 1 FROM domain_turns WHERE session_id = session.id))
            {project_filter} ORDER BY updated_at DESC"
        );
        let mut statement = connection
            .prepare(&sql)
            .map_err(|error| error.to_string())?;
        fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<String> {
            row.get(0)
        }
        if let Some(project_id) = project_id {
            statement
                .query_map([project_id], read_row)
                .map_err(|error| error.to_string())?
                .map(|row| decode(&row.map_err(|error| error.to_string())?))
                .collect()
        } else {
            statement
                .query_map([], read_row)
                .map_err(|error| error.to_string())?
                .map(|row| decode(&row.map_err(|error| error.to_string())?))
                .collect()
        }
    }

    pub fn import_message_history(
        &self,
        session_id: &str,
        messages: &[ChatMessage],
    ) -> Result<(), String> {
        if messages.is_empty() {
            return Ok(());
        }
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| "session not found".to_string())?;
        let existing_turns = {
            let mut statement = transaction
                .prepare(
                    "SELECT state_json FROM domain_turns WHERE session_id = ?1 ORDER BY sequence",
                )
                .map_err(|error| error.to_string())?;
            statement
                .query_map([session_id], |row| row.get::<_, String>(0))
                .map_err(|error| error.to_string())?
                .map(|row| decode(&row.map_err(|error| error.to_string())?))
                .collect::<Result<Vec<Turn>, String>>()?
        };
        let append_only = existing_turns
            .iter()
            .any(|turn| !turn.id.starts_with("imported-turn-"));
        // Once bridge turns exist, preserve their IDs, activities and artifacts.
        // Only append completed native turns newer than our latest user input.
        let suffix;
        let messages = if append_only {
            let latest = existing_turns
                .iter()
                .map(|turn| turn.user_message.created_at)
                .max();
            let archive = assistant_messages_by_turn(messages);
            let mut matched = HashSet::new();
            for turn in &existing_turns {
                let candidate = archive
                    .iter()
                    .find(|(user, _)| user.id == turn.user_message.id)
                    .or_else(|| {
                        archive
                            .iter()
                            .filter(|(user, _)| {
                                !matched.contains(&user.id) && archive_turn_matches(turn, user)
                            })
                            .min_by_key(|(user, _)| {
                                (user.created_at - turn.user_message.created_at)
                                    .num_milliseconds()
                                    .abs()
                            })
                    });
                if let Some((user, _)) = candidate {
                    matched.insert(user.id.clone());
                }
                for input in turn
                    .segments
                    .iter()
                    .filter_map(|segment| segment.message.as_ref())
                    .filter(|message| {
                        message.purpose == MessagePurpose::User
                            && message.state == EntityState::Completed
                    })
                {
                    let content = input.provider_content();
                    if let Some((user, _)) = archive
                        .iter()
                        .find(|(user, _)| user.id == input.id)
                        .or_else(|| {
                            archive
                                .iter()
                                .filter(|(user, _)| {
                                    !matched.contains(&user.id)
                                        && user.content.trim() == content.trim()
                                        && user.created_at
                                            >= turn.created_at - chrono::TimeDelta::seconds(5)
                                        && turn.completed_at.is_none_or(|completed| {
                                            user.created_at
                                                <= completed + chrono::TimeDelta::seconds(5)
                                        })
                                })
                                .min_by_key(|(user, _)| {
                                    (user.created_at - input.created_at)
                                        .num_milliseconds()
                                        .abs()
                                })
                        })
                    {
                        matched.insert(user.id.clone());
                    }
                }
            }
            let start = archive.iter().find_map(|(user, assistants)| {
                (!assistants.is_empty()
                    && latest.is_none_or(|latest| user.created_at > latest)
                    && !matched.contains(&user.id))
                .then(|| {
                    messages
                        .iter()
                        .position(|message| message.id == user.id)
                        .unwrap()
                })
            });
            let Some(start) = start else {
                return Ok(());
            };
            let last_completed = archive
                .iter()
                .rfind(|(_, assistants)| !assistants.is_empty())
                .unwrap()
                .0;
            let last_user = messages
                .iter()
                .position(|message| message.id == last_completed.id)
                .unwrap();
            let end = messages[last_user + 1..]
                .iter()
                .position(|message| message.role == MessageRole::User)
                .map_or(messages.len(), |offset| last_user + 1 + offset);
            suffix = messages[start..end].to_vec();
            suffix.as_slice()
        } else {
            messages
        };
        if !existing_turns.is_empty() {
            // Imported snapshots must keep following the CLI archive. Native
            // turns belong to the bridge runtime and must not be rebuilt here.
            if session.active_turn_id.is_some()
                || imported_history_matches(&existing_turns, messages)
            {
                return Ok(());
            }
            if !append_only {
                transaction
                    .execute(
                        "DELETE FROM domain_turns WHERE session_id = ?1",
                        [session_id],
                    )
                    .map_err(|error| error.to_string())?;
            }
        }

        let mut turns = if append_only {
            existing_turns.clone()
        } else {
            Vec::<Turn>::new()
        };
        for message in messages {
            if message.role == MessageRole::User || turns.is_empty() {
                let sequence = turns.len() as i64 + 1;
                let is_user = message.role == MessageRole::User;
                let previous = existing_turns.iter().find(|turn| {
                    turn.user_message.created_at == message.created_at
                        && if is_user {
                            turn.user_message.id == message.id
                                && turn.user_message.content == message.content
                        } else {
                            turn.user_message.content.is_empty()
                        }
                });
                turns.push(Turn {
                    id: previous
                        .map(|turn| turn.id.clone())
                        .unwrap_or_else(|| format!("imported-turn-{}", Uuid::new_v4())),
                    session_id: session_id.to_string(),
                    sequence,
                    version: previous.map_or(1, |turn| turn.version + 1),
                    status: TurnStatus::Completed,
                    execution: None,
                    output_incomplete: false,
                    input_mode: crate::models::InputMode::Text,
                    retry_of: None,
                    reply_to_message_id: None,
                    terminal_error: None,
                    user_message: DomainMessage {
                        body_parts: None,
                        id: if is_user {
                            message.id.clone()
                        } else {
                            previous
                                .map(|turn| turn.user_message.id.clone())
                                .unwrap_or_else(|| format!("imported-user-{}", Uuid::new_v4()))
                        },
                        turn_id: String::new(),
                        sequence: 1,
                        revision: 1,
                        purpose: MessagePurpose::User,
                        state: EntityState::Completed,
                        content: if is_user {
                            message.content.clone()
                        } else {
                            String::new()
                        },
                        attachments: Vec::new(),
                        created_at: message.created_at,
                        updated_at: message.created_at,
                    },
                    segments: Vec::new(),
                    artifacts: previous
                        .map(|turn| turn.artifacts.clone())
                        .unwrap_or_default(),
                    final_assistant_message_id: None,
                    created_at: message.created_at,
                    started_at: Some(message.created_at),
                    completed_at: Some(message.created_at),
                });
                let turn = turns.last_mut().expect("imported turn");
                turn.user_message.turn_id = turn.id.clone();
                if is_user {
                    continue;
                }
            }

            let turn = turns.last_mut().expect("imported turn");
            let segment_id = format!("imported-segment-{}", Uuid::new_v4());
            let segment_sequence = turn.segments.len() as i64 + 1;
            if message.role == MessageRole::Assistant {
                if archive_message_purpose(message) == MessagePurpose::Final {
                    turn.final_assistant_message_id = Some(message.id.clone());
                }
                turn.segments.push(Segment {
                    id: segment_id,
                    turn_id: turn.id.clone(),
                    sequence: segment_sequence,
                    revision: 1,
                    kind: SegmentKind::AssistantMessage,
                    state: EntityState::Completed,
                    message: Some(DomainMessage {
                        body_parts: None,
                        id: message.id.clone(),
                        turn_id: turn.id.clone(),
                        sequence: 1,
                        revision: 1,
                        purpose: archive_message_purpose(message),
                        state: EntityState::Completed,
                        content: message.content.clone(),
                        attachments: Vec::new(),
                        created_at: message.created_at,
                        updated_at: message.created_at,
                    }),
                    activities: Vec::new(),
                    latest_activity_id: None,
                    created_at: message.created_at,
                    updated_at: message.created_at,
                });
            } else {
                let activity_id = message.id.clone();
                turn.segments.push(Segment {
                    id: segment_id.clone(),
                    turn_id: turn.id.clone(),
                    sequence: segment_sequence,
                    revision: 1,
                    kind: SegmentKind::Execution,
                    state: EntityState::Completed,
                    message: None,
                    activities: vec![crate::session_domain::Activity {
                        id: activity_id.clone(),
                        turn_id: turn.id.clone(),
                        segment_id,
                        sequence: 1,
                        revision: 1,
                        kind: crate::session_domain::ActivityKind::Progress,
                        state: EntityState::Completed,
                        title: message.content.clone(),
                        primary: None,
                        secondary: Vec::new(),
                        payload: json!({ "source": "legacy_import" }),
                        created_at: message.created_at,
                        updated_at: message.created_at,
                    }],
                    latest_activity_id: Some(activity_id),
                    created_at: message.created_at,
                    updated_at: message.created_at,
                });
            }
        }
        // A repaired snapshot can split a formerly user-less turn. Retain its
        // artifacts even when that old turn no longer has a matching user.
        for previous in &existing_turns {
            if turns.iter().any(|turn| turn.id == previous.id) {
                continue;
            }
            for artifact in &previous.artifacts {
                let target = artifact
                    .payload
                    .get("conversation_turn_id")
                    .and_then(Value::as_str);
                let index = turns
                    .iter()
                    .position(|turn| Some(turn.user_message.id.as_str()) == target)
                    .unwrap_or(turns.len() - 1);
                let turn = &mut turns[index];
                let mut artifact = artifact.clone();
                artifact.turn_id = turn.id.clone();
                artifact.sequence = turn.artifacts.len() as i64 + 1;
                turn.artifacts.push(artifact);
            }
        }
        for turn in &turns {
            write_turn(&transaction, turn)?;
        }
        session.version += 1;
        session.updated_at = messages
            .iter()
            .map(|message| message.created_at)
            .max()
            .unwrap_or(session.updated_at);
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            if existing_turns.is_empty() {
                "session.history_imported"
            } else {
                "stream.reset_required"
            },
            Some(&session.id),
            Some(session.version),
            json!({ "session": session }),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub fn refresh_completed_assistant_history(
        &self,
        session_id: &str,
        messages: &[ChatMessage],
    ) -> Result<(), String> {
        let archive_turns = assistant_messages_by_turn(messages);
        if archive_turns.is_empty() {
            return Ok(());
        }
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| "session not found".to_string())?;
        let mut turns = read_turns(&transaction, session_id)?;
        let mut changed = false;

        let fallback_match_counts = archive_turns
            .iter()
            .map(|(archive_user, _)| {
                turns
                    .iter()
                    .filter(|turn| archive_turn_matches(turn, archive_user))
                    .count()
            })
            .collect::<Vec<_>>();
        let mut matched_archive_turns = HashSet::new();
        for turn in &mut turns {
            if turn.status != TurnStatus::Completed {
                continue;
            }
            // A steered turn has several user inputs. Its streamed segments are
            // authoritative; the legacy one-user-per-turn archive cannot replace them.
            if turn
                .segments
                .iter()
                .any(|segment| segment.kind == SegmentKind::UserMessage)
            {
                continue;
            }
            let exact_id_candidates = archive_turns
                .iter()
                .enumerate()
                .filter(|(index, (archive_user, _))| {
                    !matched_archive_turns.contains(index)
                        && turn.user_message.id == archive_user.id
                })
                .collect::<Vec<_>>();
            let candidates = if exact_id_candidates.is_empty() {
                archive_turns
                    .iter()
                    .enumerate()
                    .filter(|(index, (archive_user, _))| {
                        !matched_archive_turns.contains(index)
                            && fallback_match_counts[*index] == 1
                            && archive_turn_matches(turn, archive_user)
                    })
                    .collect::<Vec<_>>()
            } else {
                exact_id_candidates
            };
            if candidates.len() != 1 {
                continue;
            }
            let (archive_index, (_, archive_assistants)) = candidates[0];
            matched_archive_turns.insert(archive_index);
            if archive_assistants.is_empty()
                || (assistant_segments_match(turn, archive_assistants)
                    && turn.segments.is_sorted_by_key(|segment| segment.created_at))
            {
                continue;
            }
            if archive_assistants
                .iter()
                .any(|message| message.assistant_phase.is_some())
                && !archive_assistants.iter().any(|message| {
                    message.assistant_phase == Some(crate::models::AssistantPhase::FinalAnswer)
                })
            {
                // The provider may still be flushing the final item to disk.
                continue;
            }

            turn.segments.retain(|segment| segment.message.is_none());
            let replacements = archive_assistants.iter().map(|message| Segment {
                id: format!("archive-assistant-{}", message.id),
                turn_id: turn.id.clone(),
                sequence: 0,
                revision: 1,
                kind: SegmentKind::AssistantMessage,
                state: EntityState::Completed,
                message: Some(DomainMessage {
                    body_parts: None,
                    id: message.id.clone(),
                    turn_id: turn.id.clone(),
                    sequence: 0,
                    revision: 1,
                    purpose: archive_message_purpose(message),
                    state: EntityState::Completed,
                    content: message.content.clone(),
                    attachments: Vec::new(),
                    created_at: message.created_at,
                    updated_at: message.created_at,
                }),
                activities: Vec::new(),
                latest_activity_id: None,
                created_at: message.created_at,
                updated_at: message.created_at,
            });
            turn.segments.extend(replacements);
            // The client renders segments in sequence order. Preserve the
            // placement of retained tool activity around the archived replies.
            turn.segments.sort_by_key(|segment| segment.created_at);
            for (index, segment) in turn.segments.iter_mut().enumerate() {
                segment.sequence = index as i64 + 1;
                if let Some(message) = segment.message.as_mut() {
                    message.sequence = segment.sequence + 1;
                }
            }
            turn.final_assistant_message_id = archive_assistants
                .iter()
                .rev()
                .find(|message| archive_message_purpose(message) == MessagePurpose::Final)
                .map(|message| message.id.clone());
            turn.version += 1;
            changed = true;
        }
        if !changed {
            return Ok(());
        }
        for turn in &turns {
            write_turn(&transaction, turn)?;
        }
        session.version += 1;
        session.updated_at = Utc::now();
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            "stream.reset_required",
            Some(&session.id),
            Some(session.version),
            json!({ "session": session }),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub fn import_diff_history(
        &self,
        session_id: &str,
        diffs: &[SessionDiffEvent],
    ) -> Result<(), String> {
        if diffs.is_empty() {
            return Ok(());
        }
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| "session not found".to_string())?;
        let mut statement = transaction
            .prepare("SELECT state_json FROM domain_turns WHERE session_id = ?1 ORDER BY sequence")
            .map_err(|error| error.to_string())?;
        let mut turns = statement
            .query_map([session_id], |row| row.get::<_, String>(0))
            .map_err(|error| error.to_string())?
            .map(|row| decode(&row.map_err(|error| error.to_string())?))
            .collect::<Result<Vec<Turn>, String>>()?;
        drop(statement);
        if turns.is_empty() {
            return Ok(());
        }

        let mut changed = false;
        for diff in diffs {
            let artifact_id = format!(
                "imported-diff-{:x}",
                Sha256::digest(encode(diff)?.as_bytes())
            );
            if turns.iter().any(|turn| {
                turn.artifacts
                    .iter()
                    .any(|artifact| artifact.id == artifact_id)
            }) {
                continue;
            }
            let target_index = diff
                .conversation_turn_id
                .as_deref()
                .and_then(|id| turns.iter().position(|turn| turn.user_message.id == id))
                .unwrap_or(turns.len() - 1);
            let turn = &mut turns[target_index];
            let now = turn.completed_at.unwrap_or(turn.created_at);
            turn.artifacts.push(crate::session_domain::Artifact {
                id: artifact_id,
                turn_id: turn.id.clone(),
                source_segment_id: None,
                source_activity_id: None,
                sequence: turn.artifacts.len() as i64 + 1,
                revision: 1,
                kind: crate::session_domain::ArtifactKind::TurnCumulativeDiff,
                state: EntityState::Completed,
                payload: serde_json::to_value(diff).map_err(|error| error.to_string())?,
                created_at: now,
                updated_at: now,
            });
            turn.version += 1;
            changed = true;
        }
        if !changed {
            return Ok(());
        }
        for turn in &turns {
            write_turn(&transaction, turn)?;
        }
        session.version += 1;
        session.updated_at = Utc::now();
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            "session.diff_history_imported",
            Some(&session.id),
            Some(session.version),
            json!({ "session": session }),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub(crate) fn update_generated_title(
        &self,
        session_id: &str,
        previous_title: &str,
        title: &str,
    ) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(mut session) = read_session(&transaction, session_id)? else {
            return Ok(());
        };
        if session.title != previous_title || session.title == title {
            return Ok(());
        }
        session.title = title.to_string();
        session.version += 1;
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            "session.metadata_changed",
            Some(&session.id),
            Some(session.version),
            json!({ "session": session }),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub fn sync_session_metadata(&self, legacy: &SessionSummary) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(mut session) = read_session(&transaction, &legacy.id)? else {
            return Ok(());
        };
        if !update_session_metadata(&mut session, legacy) {
            return Ok(());
        }
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            "session.metadata_changed",
            Some(&session.id),
            Some(session.version),
            json!({ "session": session }),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    /// Synchronize a catalog in one transaction instead of opening two
    /// transactions per session on every list request.
    pub fn sync_session_summaries(&self, summaries: &[SessionSummary]) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let mut events = Vec::new();
        for summary in summaries {
            let (session, event_type) =
                if let Some(mut session) = read_session(&transaction, &summary.id)? {
                    if !update_session_metadata(&mut session, summary) {
                        continue;
                    }
                    (session, "session.metadata_changed")
                } else {
                    (domain_session_from_summary(summary), "session.created")
                };
            write_session(&transaction, &session)?;
            events.push(insert_event(
                &transaction,
                &session,
                None,
                event_type,
                Some(&session.id),
                Some(session.version),
                json!({ "session": session }),
            )?);
        }
        transaction.commit().map_err(|error| error.to_string())?;
        for event in events {
            let _ = self.event_tx.send(event);
        }
        Ok(())
    }

    pub fn create_turn(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
    ) -> Result<CreateTurnResult, DomainStoreError> {
        self.create_turn_inner(session_id, command, None, false, None, None)?
            .into_turn()
            .map_err(DomainStoreError::Conflict)
    }

    #[cfg(test)]
    pub(crate) fn create_dispatchable_turn(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        approval_language: Option<String>,
    ) -> Result<CreateTurnResult, DomainStoreError> {
        self.create_dispatchable_turn_with_uploads(session_id, command, approval_language, None)?
            .into_turn()
            .map_err(DomainStoreError::Conflict)
    }

    pub(crate) fn create_dispatchable_turn_with_uploads(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        approval_language: Option<String>,
        claims: Option<&session_uploads::UploadClaims<'_>>,
    ) -> Result<StartTurnResult, DomainStoreError> {
        let job = DispatchTurn {
            command: command.clone(),
            approval_language,
        };
        self.create_turn_inner(session_id, command, Some(job), false, None, claims)
    }

    fn create_turn_inner(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        job: Option<DispatchTurn>,
        from_queue: bool,
        retry_from: Option<&Turn>,
        claims: Option<&session_uploads::UploadClaims<'_>>,
    ) -> Result<StartTurnResult, DomainStoreError> {
        validate_id("command_id", &command.command_id)?;
        validate_id("turn_id", &command.turn_id)?;
        validate_id("user_message_id", &command.user_message_id)?;
        crate::session_domain::validate_body_parts(
            command.body_parts.as_deref(),
            &command.attachments,
        )
        .map_err(|reason| DomainStoreError::Invalid(reason.into()))?;
        let content = command.content.trim();
        if command.body_parts.is_none() && content.is_empty() && command.attachments.is_empty() {
            return Err(DomainStoreError::Invalid(
                "content or attachments are required".to_string(),
            ));
        }
        let (command_type, request_fingerprint) = match retry_from {
            Some(original) => ("retry_reply", command_fingerprint(&original.id)?),
            None => ("create_turn", command_fingerprint(command)?),
        };

        let mut connection = self
            .connection
            .lock()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;

        if !from_queue
            && let Some(result) = read_command_result::<StartTurnResult>(
                &transaction,
                session_id,
                &command.command_id,
                command_type,
            )?
        {
            return match result {
                StartTurnResult::Queued(receipt) => {
                    match_queue_receipt(receipt, &request_fingerprint).map(StartTurnResult::Queued)
                }
                StartTurnResult::Turn(mut receipt) => {
                    if receipt.request_fingerprint != request_fingerprint {
                        return Err(DomainStoreError::Conflict(
                            "command_id was already used with a different request".into(),
                        ));
                    }
                    receipt.created = false;
                    Ok(StartTurnResult::Turn(receipt))
                }
            };
        }

        if let Some(original) = retry_from {
            let retry_id = transaction
                .query_row(
                    "SELECT retry_turn_id FROM domain_turn_retries WHERE source_turn_id = ?1",
                    [&original.id],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            if let Some(retry_id) = retry_id {
                let turn = read_turn(&transaction, &retry_id)?
                    .ok_or_else(|| DomainStoreError::Storage("Missing prior retry".into()))?;
                let result = CreateTurnResult {
                    turn,
                    cursor: latest_cursor(&transaction, session_id)?,
                    created: false,
                    request_fingerprint,
                };
                write_command_result(
                    &transaction,
                    session_id,
                    &command.command_id,
                    command_type,
                    &result,
                )?;
                transaction
                    .commit()
                    .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
                return Ok(StartTurnResult::Turn(result));
            }
        }
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".to_string()))?;
        if let Some(expected) = command.expected_session_version
            && expected != session.version
        {
            return Err(DomainStoreError::Conflict(format!(
                "session version mismatch: expected {expected}, actual {}",
                session.version
            )));
        }
        if session.terminal_busy {
            return Err(DomainStoreError::TerminalBusy);
        }
        if session.active_turn_id.is_some() {
            return Err(DomainStoreError::Conflict(
                "session already has an active turn".to_string(),
            ));
        }
        let first_queue_id = transaction
            .query_row(
                "SELECT queue_id FROM domain_session_queue WHERE session_id = ?1 ORDER BY sequence LIMIT 1",
                [session_id],
                |row| row.get::<_, String>(0),
            )
            .optional().map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let queue_paused = queue_paused(&transaction, session_id)?;
        if from_queue {
            if queue_paused || first_queue_id.as_deref() != Some(&command.turn_id) {
                return Err(DomainStoreError::Conflict(
                    "Queue item is no longer available".into(),
                ));
            }
            transaction
                .execute(
                    "DELETE FROM domain_session_queue WHERE queue_id = ?1",
                    [&command.turn_id],
                )
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        } else {
            if first_queue_id.is_some() && !queue_paused {
                return Err(DomainStoreError::Conflict(
                    "The session has earlier queued work".into(),
                ));
            }
            let queue_owns_turn_id: bool = transaction
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM domain_session_queue WHERE queue_id = ?1)",
                    [&command.turn_id],
                    |row| row.get(0),
                )
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            if queue_owns_turn_id {
                return Err(DomainStoreError::Conflict(
                    "turn_id was already reserved by a queue item".into(),
                ));
            }
            reserve_user_message_id(&transaction, session_id, &command.user_message_id)?;
        }
        if read_turn(&transaction, &command.turn_id)?.is_some() {
            return Err(DomainStoreError::Conflict(
                "turn_id was already used".into(),
            ));
        }
        let turn_sequence: i64 = transaction
            .query_row(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM domain_turns WHERE session_id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let attachments = if from_queue || retry_from.is_some() {
            command.attachments.clone()
        } else {
            self.bind_attachments(
                &transaction,
                session_id,
                &command.attachments,
                command.body_parts.as_deref(),
                claims,
            )?
        };
        let now = Utc::now();
        let user_message = DomainMessage {
            body_parts: command.body_parts.clone(),
            id: command.user_message_id.clone(),
            turn_id: command.turn_id.clone(),
            sequence: 1,
            revision: 1,
            purpose: MessagePurpose::User,
            // Pending here refers to native dispatch. The command receipt
            // separately confirms that the project device accepted the message.
            state: EntityState::Pending,
            content: content.to_string(),
            attachments: attachments.clone(),
            created_at: now,
            updated_at: now,
        };
        let turn = Turn {
            id: command.turn_id.clone(),
            session_id: session_id.to_string(),
            sequence: turn_sequence,
            version: 1,
            status: TurnStatus::Accepted,
            execution: Some(ExecutionHealth::new(now)),
            input_mode: command.input_mode.clone(),
            retry_of: retry_from.map(|original| original.id.clone()),
            reply_to_message_id: retry_from.map(|original| {
                original
                    .reply_to_message_id
                    .as_ref()
                    .unwrap_or(&original.user_message.id)
                    .clone()
            }),
            terminal_error: None,
            user_message,
            segments: Vec::new(),
            artifacts: Vec::new(),
            final_assistant_message_id: None,
            output_incomplete: false,
            created_at: now,
            started_at: None,
            completed_at: None,
        };
        session.version += 1;
        session.status = DomainSessionStatus::Running;
        session.active_turn_id = Some(turn.id.clone());
        session.last_message_preview = Some(content.to_string());
        session.updated_at = now;
        write_session(&transaction, &session)?;
        write_turn(&transaction, &turn)?;
        if let Some(original) = retry_from {
            transaction
                .execute(
                    "INSERT INTO domain_turn_retries(source_turn_id,retry_turn_id) VALUES(?1,?2)",
                    params![original.id, turn.id],
                )
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        }
        if let Some(mut job) = job {
            job.command.attachments = attachments;
            transaction
                .execute(
                    "INSERT INTO domain_turn_dispatch(turn_id, job_json) VALUES (?1, ?2)",
                    params![turn.id, encode(&job)?],
                )
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            if session.agent == crate::models::AgentKind::Codex {
                transaction
                    .execute(
                        "INSERT INTO domain_codex_handoffs(turn_id) VALUES (?1)",
                        [&turn.id],
                    )
                    .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            } else if session.agent == crate::models::AgentKind::OpenCode {
                transaction
                    .execute(
                        "INSERT INTO domain_opencode_handoffs(turn_id) VALUES (?1)",
                        [&turn.id],
                    )
                    .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            }
        }
        let payload = if from_queue {
            json!({"session": session, "turn": turn, "queued": read_queued_turns(&transaction, session_id)?,
                "commandId": command.command_id, "queueId": command.turn_id, "status": "claimed"})
        } else {
            json!({"commandId": command.command_id, "status": "accepted"})
        };
        let event = insert_event(
            &transaction,
            &session,
            Some(&turn.id),
            "turn.accepted",
            Some(&turn.id),
            Some(turn.version),
            payload,
        )?;
        let result = CreateTurnResult {
            turn,
            cursor: event.event_id,
            created: true,
            request_fingerprint,
        };
        if !from_queue {
            write_command_result(
                &transaction,
                session_id,
                &command.command_id,
                command_type,
                &result,
            )?;
        }
        transaction
            .commit()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let _ = self.event_tx.send(event);
        Ok(StartTurnResult::Turn(result))
    }

    pub(crate) fn retry_failed_turn(
        &self,
        session_id: &str,
        command_id: &str,
        failed_turn_id: &str,
        approval_language: Option<String>,
    ) -> Result<CreateTurnResult, DomainStoreError> {
        let (failed, archived) = {
            let connection = self
                .connection
                .lock()
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            let failed = read_turn(&connection, failed_turn_id)?
                .filter(|turn| turn.session_id == session_id)
                .ok_or_else(|| DomainStoreError::NotFound("Turn not found".into()))?;
            if failed.status != TurnStatus::Failed {
                return Err(DomainStoreError::Conflict(
                    "Only failed replies can be retried".into(),
                ));
            }
            let raw = connection
                .query_row(
                    "SELECT job_json FROM domain_turn_dispatch WHERE turn_id = ?1",
                    [failed_turn_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            let archived = raw.as_deref().map(decode::<DispatchTurn>).transpose()?;
            (failed, archived)
        };
        let command = CreateTurnCommand {
            command_id: command_id.into(),
            turn_id: Uuid::new_v4().to_string(),
            user_message_id: Uuid::new_v4().to_string(),
            content: failed.user_message.content.clone(),
            body_parts: failed.user_message.body_parts.clone(),
            attachments: failed.user_message.attachments.clone(),
            input_mode: failed.input_mode.clone(),
            system_prompt: archived
                .as_ref()
                .and_then(|task| task.command.system_prompt.clone()),
            expected_session_version: None,
            provider_id: archived
                .as_ref()
                .and_then(|task| task.command.provider_id.clone()),
            reasoning_effort: archived
                .as_ref()
                .and_then(|task| task.command.reasoning_effort),
            model: archived
                .as_ref()
                .and_then(|task| task.command.model.clone()),
        };
        let job = DispatchTurn {
            command: command.clone(),
            approval_language,
        };
        self.create_turn_inner(session_id, &command, Some(job), false, Some(&failed), None)?
            .into_turn()
            .map_err(DomainStoreError::Conflict)
    }

    #[cfg(test)]
    pub(crate) fn queue_turn(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        approval_language: Option<String>,
    ) -> Result<QueueCommandResult, DomainStoreError> {
        self.queue_turn_with_uploads(session_id, command, approval_language, None)
    }

    pub(crate) fn queue_turn_with_uploads(
        &self,
        session_id: &str,
        command: &CreateTurnCommand,
        approval_language: Option<String>,
        claims: Option<&session_uploads::UploadClaims<'_>>,
    ) -> Result<QueueCommandResult, DomainStoreError> {
        validate_id("command_id", &command.command_id)?;
        validate_id("queue_id", &command.turn_id)?;
        validate_id("user_message_id", &command.user_message_id)?;
        crate::session_domain::validate_body_parts(
            command.body_parts.as_deref(),
            &command.attachments,
        )
        .map_err(|reason| DomainStoreError::Invalid(reason.into()))?;
        if command.body_parts.is_none()
            && command.content.trim().is_empty()
            && command.attachments.is_empty()
        {
            return Err(DomainStoreError::Invalid(
                "content or attachments are required".into(),
            ));
        }
        let fingerprint = command_fingerprint(command)?;
        let mut connection = self
            .connection
            .lock()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        if let Some(result) = read_command_result::<QueueCommandResult>(
            &transaction,
            session_id,
            &command.command_id,
            "enqueue",
        )? {
            return match_queue_receipt(result, &fingerprint);
        }
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        if session.terminal_busy {
            return Err(DomainStoreError::TerminalBusy);
        }
        if read_turn(&transaction, &command.turn_id)?.is_some() {
            return Err(DomainStoreError::Conflict(
                "queue_id already used as a turn".into(),
            ));
        }
        let attachments = self.bind_attachments(
            &transaction,
            &session.id,
            &command.attachments,
            command.body_parts.as_deref(),
            claims,
        )?;
        let queued_turn = QueuedTurn {
            queue_id: command.turn_id.clone(),
            message_id: command.user_message_id.clone(),
            content: command.content.clone(),
            body_parts: command.body_parts.clone(),
            attachments: attachments.clone(),
            input_mode: command.input_mode.clone(),
            created_at: Utc::now(),
        };
        if command
            .expected_session_version
            .is_some_and(|version| version != session.version)
        {
            return Err(DomainStoreError::Conflict(
                "Session version changed before enqueue".into(),
            ));
        }
        reserve_user_message_id(&transaction, &session.id, &command.user_message_id)?;
        let job = DispatchTurn {
            command: CreateTurnCommand {
                expected_session_version: None,
                attachments,
                ..command.clone()
            },
            approval_language,
        };
        let inserted = transaction
            .execute(
                "INSERT INTO domain_session_queue(queue_id, session_id, view_json, job_json)
             VALUES (?1, ?2, ?3, ?4) ON CONFLICT(queue_id) DO NOTHING",
                params![
                    queued_turn.queue_id,
                    session.id,
                    encode(&queued_turn)?,
                    encode(&job)?
                ],
            )
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        if inserted == 0 {
            return Err(DomainStoreError::Conflict(
                "queue_id was already used".into(),
            ));
        }
        let (result, event) = record_queue_change(
            &transaction,
            &mut session,
            &command.command_id,
            "enqueue",
            queued_turn,
            QueueCommandStatus::Queued,
            fingerprint,
        )?;
        transaction
            .commit()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let _ = self.event_tx.send(event);
        Ok(result)
    }

    pub(crate) fn withdraw_queued_turn(
        &self,
        session_id: &str,
        command_id: &str,
        queue_id: &str,
    ) -> Result<QueueCommandResult, DomainStoreError> {
        validate_id("command_id", command_id)?;
        let fingerprint = command_fingerprint(&queue_id)?;
        let mut connection = self
            .connection
            .lock()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        if let Some(result) = read_command_result::<QueueCommandResult>(
            &transaction,
            session_id,
            command_id,
            "withdraw",
        )? {
            return match_queue_receipt(result, &fingerprint);
        }
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        let row = transaction.query_row(
            "DELETE FROM domain_session_queue WHERE session_id = ?1 AND queue_id = ?2 RETURNING view_json",
            params![session_id, queue_id], |row| row.get::<_, String>(0),
        ).optional().map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let Some(queued_turn) = row else {
            let original = transaction
                .query_row(
                    "SELECT json_extract(result_json, '$.queued_turn') FROM domain_command_results
                 WHERE session_id = ?1 AND command_type = 'enqueue'
                   AND json_extract(result_json, '$.queued_turn.queue_id') = ?2",
                    params![session_id, queue_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            let Some((original, turn)) = original
                .zip(read_turn(&transaction, queue_id)?)
                .filter(|(_, turn)| turn.session_id == session_id)
            else {
                return Err(DomainStoreError::Conflict(
                    "The message is no longer queued".into(),
                ));
            };
            let queued_turn: QueuedTurn = decode(&original)?;
            if queued_turn.message_id != turn.user_message.id {
                return Err(DomainStoreError::Conflict(
                    "The message is no longer queued".into(),
                ));
            }
            let result = QueueCommandResult {
                queued_turn,
                status: QueueCommandStatus::Claimed,
                cursor: latest_cursor(&transaction, session_id)?,
                request_fingerprint: fingerprint,
                current_turn: Some(ClaimedQueueTurn {
                    id: turn.id,
                    status: turn.status,
                }),
            };
            write_command_result(&transaction, session_id, command_id, "withdraw", &result)?;
            transaction
                .commit()
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            return Ok(result);
        };
        let queued_turn: QueuedTurn = decode(&queued_turn)?;
        transaction.execute(
            "DELETE FROM domain_submitted_message_ids WHERE session_id = ?1 AND message_id = ?2",
            params![session_id, queued_turn.message_id],
        ).map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let (result, event) = record_queue_change(
            &transaction,
            &mut session,
            command_id,
            "withdraw",
            queued_turn,
            QueueCommandStatus::Withdrawn,
            fingerprint,
        )?;
        transaction
            .commit()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let _ = self.event_tx.send(event);
        Ok(result)
    }

    pub(crate) fn promote_next_queued_turn(&self) -> Result<bool, DomainStoreError> {
        let candidate = {
            let connection = self
                .connection
                .lock()
                .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            connection.query_row(
                "SELECT q.session_id, q.job_json
                 FROM domain_session_queue q JOIN domain_sessions s ON s.id = q.session_id
                 WHERE json_extract(s.state_json, '$.active_turn_id') IS NULL
                 AND COALESCE(json_extract(s.state_json, '$.terminal_busy'), 0) = 0
                 AND NOT EXISTS (SELECT 1 FROM domain_session_queue_pauses p WHERE p.session_id = q.session_id)
                 ORDER BY q.sequence LIMIT 1",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            ).optional().map_err(|error| DomainStoreError::Storage(error.to_string()))?
        };
        let Some((session_id, job)) = candidate else {
            return Ok(false);
        };
        let job: DispatchTurn = decode(&job)?;
        match self.create_turn_inner(
            &session_id,
            &job.command.clone(),
            Some(job),
            true,
            None,
            None,
        ) {
            Ok(_) => Ok(true),
            Err(DomainStoreError::Conflict(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn session_command_result(
        &self,
        session_id: &str,
        command_id: &str,
    ) -> Result<Option<Value>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let row = connection
            .query_row(
                "SELECT command_type, result_json FROM domain_command_results
             WHERE session_id = ?1 AND command_id = ?2",
                params![session_id, command_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        let Some((kind, result)) = row else {
            return Ok(None);
        };
        if kind == "steer_turn" {
            let mut receipt: SteerTurnResult = decode(&result)?;
            refresh_steered_message(&connection, &mut receipt)?;
            return serde_json::to_value(receipt)
                .map(Some)
                .map_err(|error| error.to_string());
        }
        if kind == "cancel" {
            let mut receipt: CancelTurnResult = decode(&result)?;
            refresh_cancel_result(&connection, &mut receipt)?;
            return serde_json::to_value(receipt)
                .map(Some)
                .map_err(|error| error.to_string());
        }
        if kind == "decide" {
            let mut receipt: ApprovalDecisionResult = decode(&result)?;
            refresh_approval_decision(&connection, &mut receipt)?;
            return serde_json::to_value(receipt)
                .map(Some)
                .map_err(|error| error.to_string());
        }
        if kind == "answer" {
            let mut command: StoredAnswer = decode(&result)?;
            refresh_answer_decision(&connection, &mut command.receipt)?;
            return serde_json::to_value(command.receipt)
                .map(Some)
                .map_err(|error| error.to_string());
        }
        decode(&result).map(Some)
    }

    pub(crate) fn bind_native_turn(
        &self,
        session_id: &str,
        turn_id: &str,
        thread_id: &str,
        native_turn_id: &str,
    ) -> Result<(), String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection
            .execute(
                "INSERT OR IGNORE INTO domain_native_turns(turn_id, thread_id, native_turn_id)
             SELECT id, ?3, ?4 FROM domain_turns WHERE session_id = ?1 AND id = ?2",
                params![session_id, turn_id, thread_id, native_turn_id],
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub(crate) fn record_codex_handoff(
        &self,
        turn_id: &str,
        thread_id: &str,
        client_message_id: Option<&str>,
    ) -> Result<(), String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let updated = connection.execute(
            "UPDATE domain_codex_handoffs SET thread_id = ?2, client_message_id = ?3
             WHERE turn_id = ?1 AND thread_id IS NULL
             AND EXISTS (SELECT 1 FROM domain_turn_dispatch j JOIN domain_turns t ON t.id = j.turn_id
                         JOIN domain_sessions s ON s.id = t.session_id
                         WHERE j.turn_id = ?1 AND j.claimed = 1
                         AND json_extract(s.state_json, '$.active_turn_id') = ?1)",
            params![turn_id, thread_id, client_message_id],
        ).map_err(|error| error.to_string())?;
        if updated == 0
            && connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM domain_codex_handoffs WHERE turn_id = ?1)",
                    [turn_id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(|error| error.to_string())?
        {
            return Err(
                "This Codex turn has already crossed the handoff boundary or lost its claim".into(),
            );
        }
        Ok(())
    }

    pub(crate) fn has_codex_handoff(&self, turn_id: &str) -> Result<bool, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM domain_codex_handoffs WHERE turn_id = ?1 AND thread_id IS NOT NULL)",
            [turn_id], |row| row.get(0),
        ).map_err(|error| error.to_string())
    }

    pub(crate) fn record_opencode_handoff(
        &self,
        session_id: &str,
        turn_id: &str,
        runtime_session_id: &str,
        input_id: &str,
        reply_id: &str,
        database_path: &Path,
    ) -> Result<(), String> {
        let database_path = database_path
            .to_str()
            .ok_or("OpenCode database path is not UTF-8")?;
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let updated = connection
            .execute(
                "UPDATE domain_opencode_handoffs
             SET runtime_session_id = ?3, input_id = ?4, reply_id = ?5, database_path = ?6
             WHERE turn_id = ?2 AND runtime_session_id IS NULL
             AND EXISTS (SELECT 1 FROM domain_turn_dispatch j JOIN domain_sessions s ON s.id = ?1
                         WHERE j.turn_id = ?2 AND j.claimed = 1
                         AND json_extract(s.state_json, '$.active_turn_id') = ?2)",
                params![
                    session_id,
                    turn_id,
                    runtime_session_id,
                    input_id,
                    reply_id,
                    database_path
                ],
            )
            .map_err(|error| error.to_string())?;
        if updated == 0
            && connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM domain_turn_dispatch WHERE turn_id = ?1)",
                    [turn_id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(|error| error.to_string())?
        {
            return Err(
                "This OpenCode turn has already crossed the handoff boundary or lost its claim"
                    .into(),
            );
        }
        Ok(())
    }

    pub(crate) fn unconfirmed_opencode_turns(
        &self,
        session_id: Option<&str>,
    ) -> Result<Vec<OpenCodeHandoff>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let mut query = connection.prepare(
            "SELECT s.id, h.turn_id, h.runtime_session_id, h.input_id, h.reply_id, h.database_path
             FROM domain_sessions s JOIN domain_opencode_handoffs h
                 ON h.turn_id = json_extract(s.state_json, '$.active_turn_id')
             JOIN domain_turn_dispatch j ON j.turn_id = h.turn_id AND j.claimed = 1
             WHERE (?1 IS NULL OR s.id = ?1) AND h.runtime_session_id IS NOT NULL",
        ).map_err(|error| error.to_string())?;
        query
            .query_map([session_id], |row| {
                Ok(OpenCodeHandoff {
                    session_id: row.get(0)?,
                    turn_id: row.get(1)?,
                    runtime_session_id: row.get(2)?,
                    input_id: row.get(3)?,
                    reply_id: row.get(4)?,
                    database_path: PathBuf::from(row.get::<_, String>(5)?),
                })
            })
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn can_resume_pre_handoff_dispatch(&self, turn_id: &str) -> Result<bool, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM domain_codex_handoffs h JOIN domain_turn_dispatch j USING(turn_id)
             WHERE h.turn_id = ?1 AND h.thread_id IS NULL AND j.claimed = 1)",
            [turn_id], |row| row.get(0),
        ).map_err(|error| error.to_string())
    }

    pub(crate) fn codex_terminal_checks(
        &self,
        session_id: Option<&str>,
    ) -> Result<Vec<String>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let mut query = connection.prepare(
            "SELECT id FROM domain_sessions s
             WHERE json_extract(s.state_json, '$.agent') = 'codex'
             AND (json_extract(s.state_json, '$.active_turn_id') IS NULL OR EXISTS (
                  SELECT 1 FROM domain_turn_dispatch j
                  WHERE j.turn_id = json_extract(s.state_json, '$.active_turn_id') AND j.claimed = 0))
             AND ((?1 IS NOT NULL AND s.id = ?1) OR
                  (?1 IS NULL AND (COALESCE(json_extract(s.state_json, '$.terminal_busy'), 0) != 0
                    OR EXISTS (SELECT 1 FROM domain_session_queue q WHERE q.session_id = s.id))))",
        ).map_err(|error| error.to_string())?;
        query
            .query_map([session_id], |row| row.get(0))
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn set_terminal_busy(&self, session_id: &str, busy: bool) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(mut session) = read_session(&transaction, session_id)? else {
            return Ok(());
        };
        if session.terminal_busy == busy {
            return Ok(());
        }
        if let Some(turn_id) = &session.active_turn_id {
            let unclaimed = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM domain_turn_dispatch WHERE turn_id = ?1 AND claimed = 0)",
                [turn_id], |row| row.get::<_, bool>(0),
            ).map_err(|error| error.to_string())?;
            if !unclaimed {
                return Ok(());
            }
        }
        session.terminal_busy = busy;
        session.version += 1;
        session.updated_at = Utc::now();
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            "session.terminal_activity",
            None,
            None,
            json!({}),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub(crate) fn defer_codex_dispatch(
        &self,
        session_id: &str,
        turn_id: &str,
    ) -> Result<bool, String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(mut session) = read_session(&transaction, session_id)? else {
            return Ok(false);
        };
        if session.active_turn_id.as_deref() != Some(turn_id) {
            return Ok(false);
        }
        let reset = transaction.execute(
            "UPDATE domain_turn_dispatch SET claimed = 0 WHERE turn_id = ?1 AND claimed = 1
             AND EXISTS (SELECT 1 FROM domain_codex_handoffs WHERE turn_id = ?1 AND thread_id IS NULL)",
            [turn_id],
        ).map_err(|error| error.to_string())? != 0;
        if !reset {
            return Ok(false);
        }
        session.terminal_busy = true;
        session.version += 1;
        session.updated_at = Utc::now();
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            "session.terminal_activity",
            None,
            None,
            json!({}),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(true)
    }

    pub(crate) fn unconfirmed_native_turns(
        &self,
        session_id: Option<&str>,
    ) -> Result<Vec<UnconfirmedNativeTurn>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let mut query = connection.prepare(
            "SELECT s.id, t.id, COALESCE(h.thread_id, n.thread_id), n.native_turn_id, h.client_message_id
             FROM domain_sessions s JOIN domain_turns t ON
                  t.id = json_extract(s.state_json, '$.active_turn_id')
             LEFT JOIN domain_native_turns n ON n.turn_id = t.id
             LEFT JOIN domain_codex_handoffs h ON h.turn_id = t.id
             WHERE (?1 IS NULL OR s.id = ?1)
             AND (h.client_message_id IS NOT NULL OR n.native_turn_id IS NOT NULL)
             AND (json_extract(t.state_json, '$.execution.phase') = 'unconfirmed'
                  OR EXISTS (SELECT 1 FROM domain_turn_dispatch j WHERE j.turn_id = t.id AND j.claimed = 1))
             AND NOT EXISTS (SELECT 1 FROM domain_native_turns old
                 WHERE old.thread_id = n.thread_id AND old.native_turn_id = n.native_turn_id
                 AND old.turn_id != n.turn_id)",
        ).map_err(|error| error.to_string())?;
        query
            .query_map([session_id], |row| {
                Ok(UnconfirmedNativeTurn {
                    session_id: row.get(0)?,
                    turn_id: row.get(1)?,
                    thread_id: row.get(2)?,
                    native_turn_id: row.get(3)?,
                    client_message_id: row.get(4)?,
                })
            })
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn accept_cancel(
        &self,
        session_id: &str,
        turn_id: &str,
        command_id: &str,
        channel_available: bool,
    ) -> Result<(CancelTurnResult, bool, bool), DomainStoreError> {
        validate_id("command_id", command_id)?;
        let mut connection = self
            .connection
            .lock()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        if let Some(mut receipt) =
            read_command_result::<CancelTurnResult>(&transaction, session_id, command_id, "cancel")?
        {
            if receipt.turn_id != turn_id {
                return Err(DomainStoreError::Conflict(
                    "command_id was already used for another turn".into(),
                ));
            }
            refresh_cancel_result(&transaction, &mut receipt)?;
            let finalize_pre_handoff = !channel_available
                && receipt.status == CancelStatus::Pending
                && is_pre_handoff_dispatch(&transaction, turn_id)
                    .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
            return Ok((receipt, false, finalize_pre_handoff));
        }
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        let mut turn = read_turn(&transaction, turn_id)?
            .filter(|turn| turn.session_id == session_id)
            .ok_or_else(|| DomainStoreError::NotFound("turn not found".into()))?;
        let mut receipt = CancelTurnResult {
            command_id: command_id.to_owned(),
            turn_id: turn_id.to_owned(),
            status: terminal_cancel_status(turn.status).unwrap_or(CancelStatus::Pending),
            reason: turn.terminal_error.clone(),
        };
        let mut event = None;
        let mut finalize_pre_handoff = false;
        let mut should_dispatch = false;
        if receipt.status == CancelStatus::Pending {
            if session.active_turn_id.as_deref() != Some(turn_id) {
                return Err(DomainStoreError::Conflict("The active turn changed".into()));
            }
            let previous = turn.clone();
            let health = turn
                .execution
                .get_or_insert_with(|| ExecutionHealth::new(turn.created_at));
            if !health.cancel_pending {
                if channel_available {
                    health.cancel_pending = true;
                    health.cancel_error = None;
                    should_dispatch = true;
                    event = Some(write_cancel_event(
                        &transaction,
                        &mut session,
                        &mut turn,
                        &previous,
                        &receipt,
                        "turn.cancel_requested",
                    )?);
                } else if is_pre_handoff_dispatch(&transaction, turn_id)
                    .map_err(|error| DomainStoreError::Storage(error.to_string()))?
                {
                    // Claimed, but the turn has not been handed to the agent
                    // process yet. There is no execution channel to signal,
                    // so the caller finishes the cancellation directly.
                    health.cancel_pending = true;
                    health.cancel_error = None;
                    event = Some(write_cancel_event(
                        &transaction,
                        &mut session,
                        &mut turn,
                        &previous,
                        &receipt,
                        "turn.cancel_requested",
                    )?);
                    finalize_pre_handoff = true;
                } else {
                    receipt.status = CancelStatus::Rejected;
                    receipt.reason =
                        Some("The execution tool cannot confirm a stop for this turn".into());
                }
            } else if !channel_available
                && is_pre_handoff_dispatch(&transaction, turn_id)
                    .map_err(|error| DomainStoreError::Storage(error.to_string()))?
            {
                finalize_pre_handoff = true;
            }
        }
        write_command_result(&transaction, session_id, command_id, "cancel", &receipt)?;
        transaction
            .commit()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        if let Some(event) = event {
            let _ = self.event_tx.send(event);
        }
        Ok((receipt, should_dispatch, finalize_pre_handoff))
    }

    pub(crate) fn accept_approval_decision(
        &self,
        session_id: &str,
        turn_id: &str,
        request_id: &str,
        command_id: &str,
        choice: crate::models::ApprovalChoice,
    ) -> Result<(ApprovalDecisionResult, bool), DomainStoreError> {
        validate_id("command_id", command_id)?;
        let mut connection = self
            .connection
            .lock()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        if let Some(mut receipt) = read_command_result::<ApprovalDecisionResult>(
            &transaction,
            session_id,
            command_id,
            "decide",
        )? {
            if receipt.turn_id != turn_id
                || receipt.request_id != request_id
                || receipt.choice != choice
            {
                return Err(DomainStoreError::Conflict(
                    "command_id was already used for another decision".into(),
                ));
            }
            refresh_approval_decision(&transaction, &mut receipt)?;
            return Ok((receipt, false));
        }
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        let mut turn = read_turn(&transaction, turn_id)?
            .filter(|turn| turn.session_id == session_id)
            .ok_or_else(|| DomainStoreError::NotFound("turn not found".into()))?;
        let mut receipt = ApprovalDecisionResult {
            command_id: command_id.to_owned(),
            turn_id: turn_id.to_owned(),
            request_id: request_id.to_owned(),
            choice,
            status: DecisionStatus::Pending,
            reason: None,
        };
        let active = session.active_turn_id.as_deref() == Some(turn_id)
            && session.pending_approval_id.as_deref() == Some(request_id);
        let previous = turn.clone();
        let mut event = None;
        if active && let Some(activity) = approval_activity(&mut turn, request_id) {
            if let Some(submitted) = activity.payload.get("submitted_choice") {
                if *submitted != json!(receipt.choice) {
                    return Err(DomainStoreError::Conflict(
                        "Another device already submitted a decision".into(),
                    ));
                }
            } else {
                activity.payload["submitted_choice"] = json!(receipt.choice);
                activity
                    .payload
                    .as_object_mut()
                    .expect("approval request")
                    .remove("submission_error");
                activity.revision += 1;
                event = Some(write_control_event(
                    &transaction,
                    &mut session,
                    &mut turn,
                    &previous,
                    "approval.decision_requested",
                    json!({
                        "commandId": command_id, "status": "pending_confirmation",
                    }),
                )?);
            }
        } else {
            receipt.status = DecisionStatus::Expired;
        }
        write_command_result(&transaction, session_id, command_id, "decide", &receipt)?;
        transaction
            .commit()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let dispatch = event.is_some();
        if let Some(event) = event {
            let _ = self.event_tx.send(event);
        }
        Ok((receipt, dispatch))
    }

    pub(crate) fn reject_approval_decision(
        &self,
        session_id: &str,
        turn_id: &str,
        request_id: &str,
        reason: &str,
    ) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(mut session) = read_session(&transaction, session_id)? else {
            return Ok(());
        };
        if session.active_turn_id.as_deref() != Some(turn_id)
            || session.pending_approval_id.as_deref() != Some(request_id)
        {
            return Ok(());
        }
        let Some(mut turn) = read_turn(&transaction, turn_id)? else {
            return Ok(());
        };
        let previous = turn.clone();
        let Some(activity) = approval_activity(&mut turn, request_id) else {
            return Ok(());
        };
        activity
            .payload
            .as_object_mut()
            .expect("approval request")
            .remove("submitted_choice");
        activity.payload["submission_error"] = json!(reason);
        activity.revision += 1;
        transaction
            .execute(
                "UPDATE domain_command_results
             SET result_json = json_set(result_json, '$.status', 'rejected', '$.reason', ?4)
             WHERE session_id = ?1 AND command_type = 'decide'
             AND json_extract(result_json, '$.turn_id') = ?2
             AND json_extract(result_json, '$.request_id') = ?3
             AND json_extract(result_json, '$.status') = 'pending'",
                params![session_id, turn_id, request_id, reason],
            )
            .map_err(|error| error.to_string())?;
        let event = write_control_event(
            &transaction,
            &mut session,
            &mut turn,
            &previous,
            "approval.decision_rejected",
            json!({}),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub(crate) fn accept_answer(
        &self,
        session_id: &str,
        turn_id: &str,
        request_id: &str,
        command_id: &str,
        response: &crate::models::PiExtensionUiResponseInput,
        channel_available: bool,
    ) -> Result<(AnswerDecisionResult, bool), DomainStoreError> {
        validate_id("command_id", command_id)?;
        let fingerprint = command_fingerprint(&(turn_id, request_id, response))?;
        let mut connection = self
            .connection
            .lock()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        if let Some(mut stored) =
            read_command_result::<StoredAnswer>(&transaction, session_id, command_id, "answer")?
        {
            if stored.fingerprint != fingerprint {
                return Err(DomainStoreError::Conflict(
                    "command_id was already used for another answer".into(),
                ));
            }
            refresh_answer_decision(&transaction, &mut stored.receipt)?;
            return Ok((stored.receipt, false));
        }
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        let mut turn = read_turn(&transaction, turn_id)?
            .filter(|turn| turn.session_id == session_id)
            .ok_or_else(|| DomainStoreError::NotFound("turn not found".into()))?;
        let previous = turn.clone();
        let mut receipt = AnswerDecisionResult {
            command_id: command_id.to_owned(),
            turn_id: turn_id.to_owned(),
            request_id: request_id.to_owned(),
            status: DecisionStatus::Pending,
            reason: None,
        };
        let mut event = None;
        let activity_id = question_activity_id(request_id);
        if session.active_turn_id.as_deref() == Some(turn_id)
            && let Some(question) = turn
                .segments
                .iter_mut()
                .flat_map(|segment| &mut segment.activities)
                .find(|activity| {
                    activity.id == activity_id
                        && activity.kind == crate::session_domain::ActivityKind::Question
                        && activity.state == EntityState::Pending
                })
        {
            match question
                .payload
                .get("answer_pending")
                .and_then(Value::as_str)
            {
                Some(command) => {
                    if !read_command_result::<StoredAnswer>(
                        &transaction,
                        session_id,
                        command,
                        "answer",
                    )?
                    .is_some_and(|stored| stored.fingerprint == fingerprint)
                    {
                        return Err(DomainStoreError::Conflict(
                            "Another device already submitted an answer".into(),
                        ));
                    }
                }
                None if channel_available => {
                    question.payload["answer_pending"] = json!(command_id);
                    question
                        .payload
                        .as_object_mut()
                        .expect("question payload")
                        .remove("submission_error");
                    question.revision += 1;
                    event = Some(write_control_event(
                        &transaction,
                        &mut session,
                        &mut turn,
                        &previous,
                        "question.answer_requested",
                        json!({
                            "commandId": command_id, "status": "pending_confirmation",
                        }),
                    )?);
                }
                None => {
                    receipt.status = DecisionStatus::Rejected;
                    receipt.reason = Some("The execution tool cannot receive this answer".into());
                }
            }
        } else {
            receipt.status = DecisionStatus::Expired;
        }
        write_command_result(
            &transaction,
            session_id,
            command_id,
            "answer",
            &StoredAnswer {
                receipt: receipt.clone(),
                fingerprint,
                response: event.is_some().then(|| response.clone()),
            },
        )?;
        transaction
            .commit()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let dispatch = event.is_some();
        if let Some(event) = event {
            let _ = self.event_tx.send(event);
        }
        Ok((receipt, dispatch))
    }

    pub(crate) fn settle_answer(
        &self,
        session_id: &str,
        turn_id: &str,
        request_id: &str,
        error: Option<&str>,
    ) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(mut session) = read_session(&transaction, session_id)? else {
            return Ok(());
        };
        if session.active_turn_id.as_deref() != Some(turn_id) {
            return Ok(());
        }
        let Some(mut turn) = read_turn(&transaction, turn_id)? else {
            return Ok(());
        };
        let previous = turn.clone();
        let activity_id = question_activity_id(request_id);
        let Some(question) = turn
            .segments
            .iter_mut()
            .flat_map(|segment| &mut segment.activities)
            .find(|activity| {
                activity.id == activity_id
                    && activity.kind == crate::session_domain::ActivityKind::Question
                    && activity.state == EntityState::Pending
            })
        else {
            return Ok(());
        };
        question
            .payload
            .as_object_mut()
            .expect("question payload")
            .remove("answer_pending");
        if let Some(reason) = error {
            question.payload["submission_error"] = json!(reason);
        } else {
            question.state = EntityState::Completed;
        }
        question.revision += 1;
        let status = if error.is_some() {
            "rejected"
        } else {
            "confirmed"
        };
        transaction.execute(
            "UPDATE domain_command_results
             SET result_json = json_set(json_remove(result_json, '$.response'), '$.status', ?4, '$.reason', ?5)
             WHERE session_id = ?1 AND command_type = 'answer'
             AND json_extract(result_json, '$.turn_id') = ?2
             AND json_extract(result_json, '$.request_id') = ?3
             AND json_extract(result_json, '$.status') = 'pending'",
            params![session_id, turn_id, request_id, status, error],
        ).map_err(|error| error.to_string())?;
        let event = write_control_event(
            &transaction,
            &mut session,
            &mut turn,
            &previous,
            "question.answer_settled",
            json!({}),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub(crate) fn reject_cancel(
        &self,
        session_id: &str,
        turn_id: &str,
        reason: &str,
    ) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let Some(mut session) = read_session(&transaction, session_id)? else {
            return Ok(());
        };
        if session.active_turn_id.as_deref() != Some(turn_id) {
            return Ok(());
        }
        let Some(mut turn) = read_turn(&transaction, turn_id)? else {
            return Ok(());
        };
        let previous = turn.clone();
        let Some(health) = turn
            .execution
            .as_mut()
            .filter(|health| health.cancel_pending)
        else {
            return Ok(());
        };
        health.cancel_pending = false;
        health.cancel_error = Some(reason.to_owned());
        // Each concurrent request that joined this attempt receives the same
        // rejection even after a new attempt is submitted.
        let command_ids = {
            let mut query = transaction
                .prepare(
                    "UPDATE domain_command_results
                 SET result_json = json_set(result_json, '$.status', 'rejected', '$.reason', ?3)
                 WHERE session_id = ?1 AND command_type = 'cancel'
                 AND json_extract(result_json, '$.turn_id') = ?2
                 AND json_extract(result_json, '$.status') = 'pending'
                 RETURNING command_id",
                )
                .map_err(|error| error.to_string())?;
            query
                .query_map(params![session_id, turn_id, reason], |row| {
                    row.get::<_, String>(0)
                })
                .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
                .map_err(|error| error.to_string())?
        };
        let receipt = CancelTurnResult {
            command_id: command_ids.into_iter().next().unwrap_or_default(),
            turn_id: turn_id.to_owned(),
            status: CancelStatus::Rejected,
            reason: Some(reason.to_owned()),
        };
        let event = write_cancel_event(
            &transaction,
            &mut session,
            &mut turn,
            &previous,
            &receipt,
            "turn.cancel_rejected",
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn claim_turn_dispatch(
        &self,
        turn_id: Option<&str>,
    ) -> Result<Option<(String, DispatchTurn)>, String> {
        self.claim_ready_turn_dispatch(turn_id, &[])
    }

    pub(crate) fn claim_ready_turn_dispatch(
        &self,
        turn_id: Option<&str>,
        running_sessions: &[&str],
    ) -> Result<Option<(String, DispatchTurn)>, String> {
        let running_sessions = encode(&running_sessions)?;
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let next = transaction
            .query_row(
                "SELECT t.session_id, j.turn_id, j.job_json
                 FROM domain_turn_dispatch j JOIN domain_turns t ON t.id = j.turn_id
                 JOIN domain_sessions s ON s.id = t.session_id
                 WHERE j.claimed = 0 AND (?1 IS NULL OR j.turn_id = ?1)
                 AND COALESCE(json_extract(s.state_json, '$.terminal_busy'), 0) = 0
                 AND NOT EXISTS (SELECT 1 FROM json_each(?2) live WHERE live.value = t.session_id)
                 ORDER BY t.created_at, t.id LIMIT 1",
                params![turn_id, running_sessions],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()
            .map_err(|error| error.to_string())?;
        let Some((session_id, turn_id, raw_job)) = next else {
            return Ok(None);
        };
        let job = serde_json::from_str(&raw_job).map_err(|error| error.to_string())?;
        transaction.execute(
            "INSERT OR IGNORE INTO domain_codex_handoffs(turn_id)
             SELECT ?1 FROM domain_sessions WHERE id = ?2 AND json_extract(state_json, '$.agent') = 'codex'",
            params![turn_id, session_id],
        ).map_err(|error| error.to_string())?;
        transaction.execute(
            "INSERT OR IGNORE INTO domain_opencode_handoffs(turn_id)
             SELECT ?1 FROM domain_sessions WHERE id = ?2 AND json_extract(state_json, '$.agent') = 'opencode'",
            params![turn_id, session_id],
        ).map_err(|error| error.to_string())?;
        transaction
            .execute(
                "UPDATE domain_turn_dispatch SET claimed = 1 WHERE turn_id = ?1",
                [&turn_id],
            )
            .map_err(|error| error.to_string())?;
        transaction.commit().map_err(|error| error.to_string())?;
        Ok(Some((session_id, job)))
    }

    #[cfg(test)]
    pub fn enqueue_turn_input(
        &self,
        session_id: &str,
        turn_id: &str,
        command: &SteerTurnCommand,
    ) -> Result<SteerTurnResult, DomainStoreError> {
        self.enqueue_turn_input_with_uploads(session_id, turn_id, command, None)
    }

    pub(crate) fn enqueue_turn_input_with_uploads(
        &self,
        session_id: &str,
        turn_id: &str,
        command: &SteerTurnCommand,
        claims: Option<&session_uploads::UploadClaims<'_>>,
    ) -> Result<SteerTurnResult, DomainStoreError> {
        validate_id("command_id", &command.command_id)?;
        validate_id("user_message_id", &command.user_message_id)?;
        crate::session_domain::validate_body_parts(
            command.body_parts.as_deref(),
            &command.attachments,
        )
        .map_err(|reason| DomainStoreError::Invalid(reason.into()))?;
        let content = command.content.trim();
        if command.body_parts.is_none() && content.is_empty() && command.attachments.is_empty() {
            return Err(DomainStoreError::Invalid(
                "content or attachments are required".into(),
            ));
        }
        let fingerprint = command_fingerprint(&(turn_id, command))?;
        let mut connection = self
            .connection
            .lock()
            .map_err(|e| DomainStoreError::Storage(e.to_string()))?;
        let transaction = connection
            .transaction()
            .map_err(|e| DomainStoreError::Storage(e.to_string()))?;
        if let Some(result) =
            replay_steered_input(&transaction, session_id, &command.command_id, &fingerprint)?
        {
            return Ok(result);
        }
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| DomainStoreError::NotFound("session not found".into()))?;
        if session.active_turn_id.as_deref() != Some(turn_id) {
            return Err(DomainStoreError::Conflict("the active turn changed".into()));
        }
        let mut turn = read_turn(&transaction, turn_id)?
            .ok_or_else(|| DomainStoreError::NotFound("turn not found".into()))?;
        if turn.user_message.id == command.user_message_id
            || turn.segments.iter().any(|segment| {
                segment
                    .message
                    .as_ref()
                    .is_some_and(|message| message.id == command.user_message_id)
            })
        {
            return Err(DomainStoreError::Conflict(
                "user_message_id was already used".into(),
            ));
        }
        reserve_user_message_id(&transaction, session_id, &command.user_message_id)?;
        let previous = turn.clone();
        let now = Utc::now();
        let sequence = turn.segments.len() as i64 + 1;
        let attachments = self.bind_attachments(
            &transaction,
            session_id,
            &command.attachments,
            command.body_parts.as_deref(),
            claims,
        )?;
        let message = DomainMessage {
            body_parts: command.body_parts.clone(),
            id: command.user_message_id.clone(),
            turn_id: turn_id.to_string(),
            sequence: sequence + 1,
            revision: 1,
            purpose: MessagePurpose::User,
            state: EntityState::Pending,
            content: content.to_string(),
            attachments,
            created_at: now,
            updated_at: now,
        };
        turn.segments.push(Segment {
            id: Uuid::new_v4().to_string(),
            turn_id: turn_id.to_string(),
            sequence,
            revision: 1,
            kind: SegmentKind::UserMessage,
            state: EntityState::Pending,
            message: Some(message.clone()),
            activities: vec![],
            latest_activity_id: None,
            created_at: now,
            updated_at: now,
        });
        turn.version += 1;
        session.version += 1;
        session.updated_at = now;
        write_turn(&transaction, &turn)?;
        write_session(&transaction, &session)?;
        let event = insert_event_with_previous_turn(
            &transaction,
            &session,
            Some(turn_id),
            "message.queued",
            Some(&message.id),
            Some(message.revision),
            json!({
                "commandId": command.command_id,
                "messageId": message.id,
                "status": "pending_confirmation",
            }),
            Some(&previous),
        )?;
        let result = SteerTurnResult {
            message,
            cursor: event.event_id,
            created: true,
            request_fingerprint: fingerprint,
        };
        write_command_result(
            &transaction,
            session_id,
            &command.command_id,
            "steer_turn",
            &result,
        )?;
        transaction
            .commit()
            .map_err(|e| DomainStoreError::Storage(e.to_string()))?;
        let _ = self.event_tx.send(event);
        Ok(result)
    }

    pub(crate) fn existing_steered_input(
        &self,
        session_id: &str,
        turn_id: &str,
        command: &SteerTurnCommand,
    ) -> Result<Option<SteerTurnResult>, DomainStoreError> {
        let fingerprint = command_fingerprint(&(turn_id, command))?;
        let connection = self
            .connection
            .lock()
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        replay_steered_input(&connection, session_id, &command.command_id, &fingerprint)
    }

    pub fn events_after(
        &self,
        session_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<SessionDomainEvent>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let mut statement = connection
            .prepare(
                "SELECT event_id, session_id, session_version, turn_id, event_type, entity_id, \
                 entity_revision, payload_json, created_at FROM domain_events \
                 WHERE session_id = ?1 AND event_id > ?2 ORDER BY event_id LIMIT ?3",
            )
            .map_err(|error| error.to_string())?;
        statement
            .query_map(
                params![session_id, after, limit.clamp(1, 10_000) as i64],
                event_from_row,
            )
            .map_err(|error| error.to_string())?
            .map(|row| row.map_err(|error| error.to_string()))
            .collect()
    }

    pub fn event_snapshot(
        &self,
        session_id: &str,
        turn_id: Option<&str>,
    ) -> Result<Option<(DomainSession, Option<Turn>)>, String> {
        let connection = self.connection.lock().map_err(|error| error.to_string())?;
        let Some(session) = read_session(&connection, session_id)? else {
            return Ok(None);
        };
        let turn = turn_id
            .map(|id| read_turn(&connection, id))
            .transpose()?
            .flatten();
        Ok(Some((session, turn)))
    }

    pub fn project_agent_event(
        &self,
        session_id: &str,
        expected_turn_id: &str,
        projection: AgentProjection,
    ) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| "session not found".to_string())?;
        if matches!(
            projection,
            AgentProjection::RecoveredCodexOutcome { .. }
                | AgentProjection::RecoveredOpenCodeOutcome { .. }
        ) && session.active_turn_id.as_deref() != Some(expected_turn_id)
        {
            return Ok(());
        }
        let turn_id = session
            .active_turn_id
            .clone()
            .ok_or_else(|| "session has no active turn".to_string())?;
        if turn_id != expected_turn_id {
            return Err(format!(
                "turn mismatch: expected {expected_turn_id}, active {turn_id}"
            ));
        }
        let mut turn = read_turn(&transaction, &turn_id)?
            .ok_or_else(|| "active turn not found".to_string())?;
        let previous = turn.clone();
        let now = Utc::now();
        let projection = match projection {
            AgentProjection::FinalReply {
                message_id,
                content,
                activities,
            } => {
                for activity in activities {
                    upsert_activity(&mut turn, activity, now);
                }
                if !content.trim().is_empty() {
                    set_final_reply(&mut turn, Some(&message_id), &content, now);
                    session.last_message_preview = Some(content);
                }
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                }
            }
            AgentProjection::RecoveredCodexOutcome {
                status,
                final_text,
                error,
            } => {
                if !status.is_terminal() {
                    return Ok(());
                }
                turn.output_incomplete = true;
                if status == TurnStatus::Completed
                    && let Some(text) = final_text
                {
                    set_final_reply(&mut turn, None, &text, now);
                    session.last_message_preview = Some(text);
                }
                AgentProjection::TurnStatus { status, error }
            }
            AgentProjection::RecoveredOpenCodeOutcome {
                reply_id,
                activities,
                outcome,
            } => {
                turn.output_incomplete = true;
                for activity in activities {
                    upsert_activity(&mut turn, activity, now);
                }
                match outcome {
                    Ok(text) => {
                        if !text.trim().is_empty() {
                            set_final_reply(&mut turn, Some(&reply_id), &text, now);
                            session.last_message_preview = Some(text);
                        }
                        AgentProjection::TurnStatus {
                            status: TurnStatus::Completed,
                            error: None,
                        }
                    }
                    Err(error) => AgentProjection::TurnStatus {
                        status: TurnStatus::Failed,
                        error: Some(error),
                    },
                }
            }
            other => other,
        };
        turn.execution = Some(ExecutionHealth::observe(&turn, &projection, now));
        let (event_type, entity_id, entity_revision) = match projection {
            AgentProjection::RecoveredCodexOutcome { .. }
            | AgentProjection::RecoveredOpenCodeOutcome { .. }
            | AgentProjection::FinalReply { .. } => unreachable!(),
            AgentProjection::UserInputState { message_id, state } => {
                let Some(index) = turn.segments.iter().position(|segment| {
                    segment.kind == SegmentKind::UserMessage
                        && segment.message.as_ref().is_some_and(|message| {
                            message.id == message_id && message.state == EntityState::Pending
                        })
                }) else {
                    return Ok(());
                };
                let mut segment = turn.segments.remove(index);
                let message = segment.message.as_mut().expect("user message segment");
                message.state = state;
                message.revision += 1;
                message.updated_at = now;
                segment.state = state;
                segment.revision += 1;
                segment.updated_at = now;
                let revision = message.revision;
                // Only actual runtime consumption moves input into the transcript.
                // Until then the client renders pending input after live output.
                if state == EntityState::Completed {
                    turn.segments.push(segment);
                } else {
                    turn.segments.insert(index, segment);
                }
                for (index, segment) in turn.segments.iter_mut().enumerate() {
                    segment.sequence = index as i64 + 1;
                }
                ("message.updated", Some(message_id), Some(revision))
            }
            AgentProjection::ExecutionProgress { phase } => {
                let execution = turn.execution.as_mut().expect("execution initialized");
                execution.last_progress_at = now;
                execution.check_error = None;
                execution.set_phase(phase, now);
                (
                    "turn.execution_changed",
                    Some(turn.id.clone()),
                    Some(turn.version + 1),
                )
            }
            AgentProjection::ExecutionCheck {
                phase,
                checking,
                error,
            } => {
                let execution = turn.execution.as_mut().expect("execution initialized");
                if checking {
                    execution.check_started_at = Some(now);
                    execution.check_error = None;
                } else {
                    let superseded = execution
                        .check_started_at
                        .is_some_and(|started| execution.last_progress_at > started);
                    execution.check_started_at = None;
                    execution.last_checked_at = Some(now);
                    execution.check_error = error;
                    if let Some(phase) = phase.filter(|_| !superseded) {
                        execution.set_phase(phase, now);
                    }
                }
                (
                    "turn.execution_changed",
                    Some(turn.id.clone()),
                    Some(turn.version + 1),
                )
            }
            AgentProjection::AssistantMessage {
                message_id,
                purpose,
                state,
                content,
            } => {
                if purpose == MessagePurpose::Final && state == EntityState::Completed {
                    turn.final_assistant_message_id = Some(message_id.clone());
                    session.last_message_preview = Some(content.clone());
                }
                let existing_index = turn.segments.iter().position(|segment| {
                    segment
                        .message
                        .as_ref()
                        .is_some_and(|message| message.id == message_id)
                });
                let revision = if let Some(index) = existing_index {
                    let mut segment = turn.segments.remove(index);
                    let message = segment.message.as_mut().expect("message segment");
                    message.revision += 1;
                    message.purpose = purpose;
                    message.state = state;
                    message.content = content;
                    message.updated_at = now;
                    segment.revision += 1;
                    segment.state = state;
                    segment.updated_at = now;
                    let revision = message.revision;
                    // Updates may follow execution activity, but must stay before
                    // user input that the runtime consumed after this reply.
                    let boundary = turn.segments[index..]
                        .iter()
                        .position(|next| {
                            next.kind == SegmentKind::UserMessage
                                && next.state == EntityState::Completed
                        })
                        .map_or(turn.segments.len(), |offset| index + offset);
                    turn.segments.insert(boundary, segment);
                    for (index, segment) in turn.segments.iter_mut().enumerate() {
                        segment.sequence = index as i64 + 1;
                    }
                    revision
                } else {
                    let sequence = turn.segments.len() as i64 + 1;
                    turn.segments.push(Segment {
                        id: Uuid::new_v4().to_string(),
                        turn_id: turn.id.clone(),
                        sequence,
                        revision: 1,
                        kind: SegmentKind::AssistantMessage,
                        state,
                        message: Some(DomainMessage {
                            body_parts: None,
                            id: message_id.clone(),
                            turn_id: turn.id.clone(),
                            sequence: sequence + 1,
                            revision: 1,
                            purpose,
                            state,
                            content,
                            attachments: Vec::new(),
                            created_at: now,
                            updated_at: now,
                        }),
                        activities: Vec::new(),
                        latest_activity_id: None,
                        created_at: now,
                        updated_at: now,
                    });
                    1
                };
                ("message.updated", Some(message_id), Some(revision))
            }
            AgentProjection::Activity {
                activity_id,
                kind,
                state,
                title,
                primary,
                secondary,
                payload,
            } => {
                if kind == crate::session_domain::ActivityKind::Approval {
                    session.pending_approval_id = if state == EntityState::AwaitingApproval {
                        Some(activity_id.clone())
                    } else {
                        None
                    };
                }
                let revision = upsert_activity(
                    &mut turn,
                    ActivityUpdate {
                        id: activity_id.clone(),
                        kind,
                        state,
                        title,
                        primary,
                        secondary,
                        payload,
                    },
                    now,
                );
                ("activity.updated", Some(activity_id), Some(revision))
            }
            AgentProjection::Artifact {
                artifact_id,
                kind,
                state,
                source_activity_id,
                payload,
            } => {
                let source_segment_id = source_activity_id.as_ref().and_then(|id| {
                    turn.segments.iter().find_map(|segment| {
                        segment
                            .activities
                            .iter()
                            .any(|activity| &activity.id == id)
                            .then(|| segment.id.clone())
                    })
                });
                let revision = if let Some(artifact) = turn
                    .artifacts
                    .iter_mut()
                    .find(|artifact| artifact.id == artifact_id)
                {
                    artifact.revision += 1;
                    artifact.kind = kind;
                    artifact.state = state;
                    artifact.source_activity_id = source_activity_id;
                    artifact.source_segment_id = source_segment_id;
                    artifact.payload = payload;
                    artifact.updated_at = now;
                    artifact.revision
                } else {
                    turn.artifacts.push(crate::session_domain::Artifact {
                        id: artifact_id.clone(),
                        turn_id: turn.id.clone(),
                        source_segment_id,
                        source_activity_id,
                        sequence: turn.artifacts.len() as i64 + 1,
                        revision: 1,
                        kind,
                        state,
                        payload,
                        created_at: now,
                        updated_at: now,
                    });
                    1
                };
                ("artifact.updated", Some(artifact_id), Some(revision))
            }
            AgentProjection::TurnStatus { status, error } => {
                let user_message_state = match status {
                    TurnStatus::Accepted => EntityState::Pending,
                    TurnStatus::Running => EntityState::Running,
                    TurnStatus::AwaitingApproval => EntityState::AwaitingApproval,
                    TurnStatus::Completed => EntityState::Completed,
                    TurnStatus::Cancelled => EntityState::Cancelled,
                    TurnStatus::Failed => EntityState::Failed,
                };
                if turn.user_message.state != user_message_state {
                    turn.user_message.state = user_message_state;
                    turn.user_message.revision += 1;
                    turn.user_message.updated_at = now;
                }
                if turn.status.is_terminal() {
                    return Ok(());
                }
                turn.status = status;
                if status == TurnStatus::Running && turn.started_at.is_none() {
                    turn.started_at = Some(now);
                }
                if status.is_terminal() {
                    transaction.execute(
                        "UPDATE domain_command_results
                         SET result_json = json_set(json_remove(result_json, '$.response'), '$.status', 'expired')
                         WHERE session_id = ?1 AND command_type = 'answer'
                         AND json_extract(result_json, '$.turn_id') = ?2
                         AND json_extract(result_json, '$.status') = 'pending'",
                        params![session_id, turn.id],
                    ).map_err(|error| error.to_string())?;
                    transaction
                        .execute(
                            "UPDATE domain_turn_dispatch SET claimed = 1 WHERE turn_id = ?1",
                            [&turn.id],
                        )
                        .map_err(|error| error.to_string())?;
                    turn.execution = None;
                    turn.terminal_error = error.clone();
                    turn.completed_at = Some(now);
                    session.active_turn_id = None;
                    session.pending_approval_id = None;
                    let terminal_state = match status {
                        TurnStatus::Completed => EntityState::Completed,
                        TurnStatus::Cancelled => EntityState::Cancelled,
                        TurnStatus::Failed => EntityState::Failed,
                        _ => unreachable!("terminal status matched above"),
                    };
                    for segment in &mut turn.segments {
                        if segment.kind == SegmentKind::UserMessage
                            && let Some(message) = segment.message.as_mut()
                            && message.state == EntityState::Pending
                        {
                            // Finishing a turn does not imply queued input was consumed.
                            message.state = EntityState::Failed;
                            message.revision += 1;
                            message.updated_at = now;
                            segment.state = EntityState::Failed;
                            segment.revision += 1;
                            segment.updated_at = now;
                        }
                        if !matches!(
                            segment.state,
                            EntityState::Completed | EntityState::Cancelled | EntityState::Failed
                        ) {
                            segment.state = terminal_state;
                            segment.revision += 1;
                            segment.updated_at = now;
                        }
                        for activity in &mut segment.activities {
                            if !matches!(
                                activity.state,
                                EntityState::Completed
                                    | EntityState::Cancelled
                                    | EntityState::Failed
                            ) {
                                activity.state = terminal_state;
                                activity.revision += 1;
                                activity.updated_at = now;
                            }
                        }
                    }
                    for artifact in &mut turn.artifacts {
                        if !matches!(
                            artifact.state,
                            EntityState::Completed | EntityState::Cancelled | EntityState::Failed
                        ) {
                            artifact.state = terminal_state;
                            artifact.revision += 1;
                            artifact.updated_at = now;
                        }
                    }
                }
                if status == TurnStatus::Completed {
                    session.unread_count = 1;
                }
                session.status = match status {
                    TurnStatus::AwaitingApproval => DomainSessionStatus::AwaitingApproval,
                    TurnStatus::Failed => DomainSessionStatus::Failed,
                    TurnStatus::Cancelled => DomainSessionStatus::Interrupted,
                    status if status.is_terminal() => DomainSessionStatus::Idle,
                    _ => DomainSessionStatus::Running,
                };
                if let Some(error) = error {
                    session.last_message_preview = Some(error);
                }
                (
                    "turn.status_changed",
                    Some(turn.id.clone()),
                    Some(turn.version + 1),
                )
            }
        };
        turn.version += 1;
        session.version += 1;
        session.updated_at = now;
        write_turn(&transaction, &turn)?;
        write_session(&transaction, &session)?;
        let event = insert_event_with_previous_turn(
            &transaction,
            &session,
            Some(&turn.id),
            event_type,
            entity_id.as_deref(),
            entity_revision,
            json!({}),
            Some(&previous),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub fn mark_read(&self, session_id: &str) -> Result<(), String> {
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let mut session = read_session(&transaction, session_id)?
            .ok_or_else(|| "session not found".to_string())?;
        if session.unread_count == 0 {
            return Ok(());
        }
        session.unread_count = 0;
        session.version += 1;
        session.updated_at = Utc::now();
        write_session(&transaction, &session)?;
        let event = insert_event(
            &transaction,
            &session,
            None,
            "session.read_state_changed",
            Some(&session.id),
            Some(session.version),
            json!({ "session": session }),
        )?;
        transaction.commit().map_err(|error| error.to_string())?;
        let _ = self.event_tx.send(event);
        Ok(())
    }

    pub fn interrupt_active_turns(&self) -> Result<Vec<String>, String> {
        let session_ids = {
            let connection = self.connection.lock().map_err(|error| error.to_string())?;
            let mut statement = connection
                .prepare("SELECT id FROM domain_sessions")
                .map_err(|error| error.to_string())?;
            statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|error| error.to_string())?
                .map(|row| row.map_err(|error| error.to_string()))
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut interrupted = Vec::new();
        for session_id in session_ids {
            let Some(snapshot) = self.session_state(&session_id)? else {
                continue;
            };
            if let Some(turn_id) = snapshot.session.active_turn_id {
                // A saved but unclaimed command has not crossed the agent boundary.
                // A claimed command may already have produced side effects.
                let claimed: Option<bool> = self
                    .connection
                    .lock()
                    .map_err(|error| error.to_string())?
                    .query_row(
                        "SELECT claimed FROM domain_turn_dispatch WHERE turn_id = ?1",
                        [&turn_id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|error| error.to_string())?;
                if claimed == Some(false) {
                    continue;
                }
                if claimed == Some(true) {
                    let before_handoff = self.connection.lock().map_err(|error| error.to_string())?.execute(
                        "UPDATE domain_turn_dispatch SET claimed = 0 WHERE turn_id = ?1
                         AND (EXISTS (SELECT 1 FROM domain_codex_handoffs WHERE turn_id = ?1 AND thread_id IS NULL)
                              OR EXISTS (SELECT 1 FROM domain_opencode_handoffs WHERE turn_id = ?1 AND runtime_session_id IS NULL))
                         AND NOT EXISTS (SELECT 1 FROM domain_native_turns WHERE turn_id = ?1)",
                        [&turn_id],
                    ).map_err(|error| error.to_string())? != 0;
                    if before_handoff {
                        continue;
                    }
                    let already_unconfirmed = snapshot
                        .turns
                        .iter()
                        .find(|turn| turn.id == turn_id)
                        .and_then(|turn| turn.execution.as_ref())
                        .is_some_and(|execution| execution.phase == ExecutionPhase::Unconfirmed);
                    if !already_unconfirmed {
                        self.project_agent_event(&session_id, &turn_id, AgentProjection::ExecutionCheck {
                            phase: Some(ExecutionPhase::Unconfirmed),
                            checking: false,
                            error: Some("Bridge restarted before the execution result could be verified".into()),
                        })?;
                    }
                    // Keep the original execution slot occupied until its outcome is known.
                    continue;
                }

                self.connection
                    .lock()
                    .map_err(|error| error.to_string())?
                    .execute(
                        "INSERT OR IGNORE INTO domain_session_queue_pauses(session_id) VALUES(?1)",
                        [&session_id],
                    )
                    .map_err(|error| error.to_string())?;
                self.project_agent_event(
                    &session_id,
                    &turn_id,
                    AgentProjection::TurnStatus {
                        status: TurnStatus::Cancelled,
                        error: Some("Bridge restarted before the turn completed".to_string()),
                    },
                )?;
                interrupted.push(session_id);
            }
        }
        Ok(interrupted)
    }
}

fn reserve_user_message_id(
    connection: &Connection,
    session_id: &str,
    message_id: &str,
) -> Result<(), DomainStoreError> {
    let inserted = connection.execute(
        "INSERT OR IGNORE INTO domain_submitted_message_ids(session_id, message_id) VALUES (?1, ?2)",
        params![session_id, message_id],
    ).map_err(|error| DomainStoreError::Storage(error.to_string()))?;
    if inserted == 0 {
        return Err(DomainStoreError::Conflict(
            "user_message_id was already used".into(),
        ));
    }
    Ok(())
}

fn terminal_cancel_status(status: TurnStatus) -> Option<CancelStatus> {
    match status {
        TurnStatus::Cancelled => Some(CancelStatus::Cancelled),
        TurnStatus::Completed => Some(CancelStatus::Completed),
        TurnStatus::Failed => Some(CancelStatus::Failed),
        _ => None,
    }
}

/// A dispatched turn is still cancellable from the bridge side when it has been
/// claimed but no agent process has recorded a native turn for it yet.
fn is_pre_handoff_dispatch(connection: &Connection, turn_id: &str) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM domain_turn_dispatch j
                       WHERE j.turn_id = ?1 AND j.claimed = 1)
         AND NOT EXISTS(SELECT 1 FROM domain_native_turns n WHERE n.turn_id = ?1)
         AND (EXISTS(SELECT 1 FROM domain_codex_handoffs h
                     WHERE h.turn_id = ?1 AND h.thread_id IS NULL)
              OR EXISTS(SELECT 1 FROM domain_opencode_handoffs o
                        WHERE o.turn_id = ?1 AND o.runtime_session_id IS NULL))",
        [turn_id],
        |row| row.get(0),
    )
}

fn upsert_activity(turn: &mut Turn, activity: ActivityUpdate, now: chrono::DateTime<Utc>) -> i64 {
    let ActivityUpdate {
        id: activity_id,
        kind,
        state,
        title,
        primary,
        secondary,
        payload,
    } = activity;
    let existing_segment = turn.segments.iter().rposition(|segment| {
        segment
            .activities
            .iter()
            .any(|activity| activity.id == activity_id)
    });
    let segment_index = if let Some(index) = existing_segment {
        index
    } else if turn
        .segments
        .last()
        .is_some_and(|segment| segment.kind == SegmentKind::Execution)
    {
        turn.segments.len() - 1
    } else {
        let sequence = turn.segments.len() as i64 + 1;
        turn.segments.push(Segment {
            id: Uuid::new_v4().to_string(),
            turn_id: turn.id.clone(),
            sequence,
            revision: 1,
            kind: SegmentKind::Execution,
            state: EntityState::Running,
            message: None,
            activities: Vec::new(),
            latest_activity_id: None,
            created_at: now,
            updated_at: now,
        });
        turn.segments.len() - 1
    };
    let segment = &mut turn.segments[segment_index];
    let revision = if let Some(activity) = segment
        .activities
        .iter_mut()
        .find(|activity| activity.id == activity_id)
    {
        activity.revision += 1;
        activity.kind = kind;
        activity.state = state;
        activity.title = title;
        activity.primary = primary;
        activity.secondary = secondary;
        merge_json_object(&mut activity.payload, payload);
        activity.updated_at = now;
        activity.revision
    } else {
        segment.activities.push(crate::session_domain::Activity {
            id: activity_id.clone(),
            turn_id: turn.id.clone(),
            segment_id: segment.id.clone(),
            sequence: segment.activities.len() as i64 + 1,
            revision: 1,
            kind,
            state,
            title,
            primary,
            secondary,
            payload,
            created_at: now,
            updated_at: now,
        });
        1
    };
    segment.latest_activity_id = Some(activity_id.clone());
    segment.revision += 1;
    segment.state = aggregate_segment_state(&segment.activities);
    segment.updated_at = now;
    revision
}

fn set_final_reply(
    turn: &mut Turn,
    message_id: Option<&str>,
    text: &str,
    now: chrono::DateTime<Utc>,
) {
    if let Some(segment) = turn.segments.iter_mut().rev().find(|segment| {
        segment.message.as_ref().is_some_and(|message| {
            if let Some(id) = message_id {
                message.id == id
            } else {
                message.purpose == MessagePurpose::Final
                    && (message.content.is_empty() || text.starts_with(&message.content))
            }
        })
    }) {
        let stored = segment.message.as_mut().expect("selected message");
        turn.final_assistant_message_id = Some(stored.id.clone());
        stored.content = text.to_owned();
        stored.purpose = MessagePurpose::Final;
        stored.state = EntityState::Completed;
        stored.revision += 1;
        stored.updated_at = now;
        segment.state = EntityState::Completed;
        segment.revision += 1;
        segment.updated_at = now;
        return;
    }
    let message_id = message_id
        .map(str::to_owned)
        .unwrap_or_else(|| format!("archive-final:{}", turn.id));
    let sequence = turn.segments.len() as i64 + 1;
    turn.segments.push(Segment {
        id: Uuid::new_v4().to_string(),
        turn_id: turn.id.clone(),
        sequence,
        revision: 1,
        kind: SegmentKind::AssistantMessage,
        state: EntityState::Completed,
        message: Some(DomainMessage {
            id: message_id.clone(),
            turn_id: turn.id.clone(),
            sequence: sequence + 1,
            revision: 1,
            purpose: MessagePurpose::Final,
            state: EntityState::Completed,
            content: text.to_owned(),
            body_parts: None,
            attachments: vec![],
            created_at: now,
            updated_at: now,
        }),
        activities: vec![],
        latest_activity_id: None,
        created_at: now,
        updated_at: now,
    });
    turn.final_assistant_message_id = Some(message_id);
}

fn refresh_cancel_result(
    connection: &Connection,
    receipt: &mut CancelTurnResult,
) -> Result<(), String> {
    if receipt.status == CancelStatus::Pending
        && let Some(turn) = read_turn(connection, &receipt.turn_id)?
        && let Some(status) = terminal_cancel_status(turn.status)
    {
        receipt.status = status;
        receipt.reason = turn.terminal_error;
    }
    Ok(())
}

fn approval_activity<'a>(
    turn: &'a mut Turn,
    request_id: &str,
) -> Option<&'a mut crate::session_domain::Activity> {
    turn.segments
        .iter_mut()
        .flat_map(|segment| &mut segment.activities)
        .find(|activity| {
            activity.kind == crate::session_domain::ActivityKind::Approval
                && activity.id == request_id
                && activity.state == EntityState::AwaitingApproval
                && activity.payload.is_object()
        })
}

fn refresh_approval_decision(
    connection: &Connection,
    receipt: &mut ApprovalDecisionResult,
) -> Result<(), String> {
    if receipt.status != DecisionStatus::Pending {
        return Ok(());
    }
    let Some(turn) = read_turn(connection, &receipt.turn_id)? else {
        receipt.status = DecisionStatus::Expired;
        return Ok(());
    };
    let activity = turn
        .segments
        .iter()
        .flat_map(|segment| &segment.activities)
        .find(|item| {
            item.id == receipt.request_id
                && item.kind == crate::session_domain::ActivityKind::Approval
        });
    receipt.status = match activity {
        Some(item)
            if item.state == EntityState::Completed
                && item.payload.get("choice") == Some(&json!(receipt.choice)) =>
        {
            DecisionStatus::Confirmed
        }
        Some(item) if item.state == EntityState::AwaitingApproval && !turn.status.is_terminal() => {
            DecisionStatus::Pending
        }
        _ => DecisionStatus::Expired,
    };
    Ok(())
}

pub(crate) fn question_activity_id(request_id: &str) -> String {
    format!("native-question:{request_id}")
}

fn refresh_answer_decision(
    connection: &Connection,
    receipt: &mut AnswerDecisionResult,
) -> Result<(), String> {
    if receipt.status == DecisionStatus::Pending
        && read_turn(connection, &receipt.turn_id)?.is_none_or(|turn| turn.status.is_terminal())
    {
        receipt.status = DecisionStatus::Expired;
    }
    Ok(())
}

fn write_cancel_event(
    transaction: &Connection,
    session: &mut DomainSession,
    turn: &mut Turn,
    previous: &Turn,
    receipt: &CancelTurnResult,
    source: &str,
) -> Result<SessionDomainEvent, String> {
    write_control_event(
        transaction,
        session,
        turn,
        previous,
        source,
        json!({
            "commandId": receipt.command_id, "status": receipt.status, "reason": receipt.reason,
        }),
    )
}

fn write_control_event(
    transaction: &Connection,
    session: &mut DomainSession,
    turn: &mut Turn,
    previous: &Turn,
    source: &str,
    detail: Value,
) -> Result<SessionDomainEvent, String> {
    turn.version += 1;
    session.version += 1;
    session.updated_at = Utc::now();
    write_turn(transaction, turn)?;
    write_session(transaction, session)?;
    insert_event_with_previous_turn(
        transaction,
        session,
        Some(&turn.id),
        source,
        Some(&turn.id),
        Some(turn.version),
        detail,
        Some(previous),
    )
}

fn replay_steered_input(
    connection: &Connection,
    session_id: &str,
    command_id: &str,
    fingerprint: &str,
) -> Result<Option<SteerTurnResult>, DomainStoreError> {
    let Some(mut receipt) =
        read_command_result::<SteerTurnResult>(connection, session_id, command_id, "steer_turn")?
    else {
        return Ok(None);
    };
    if receipt.request_fingerprint != fingerprint {
        return Err(DomainStoreError::Conflict(
            "command_id was already used with a different request".into(),
        ));
    }
    receipt.created = false;
    refresh_steered_message(connection, &mut receipt)?;
    Ok(Some(receipt))
}

fn refresh_steered_message(
    connection: &Connection,
    receipt: &mut SteerTurnResult,
) -> Result<(), String> {
    if let Some(message) = read_turn(connection, &receipt.message.turn_id)?
        .into_iter()
        .flat_map(|turn| turn.segments)
        .filter_map(|segment| segment.message)
        .find(|message| message.id == receipt.message.id)
    {
        receipt.message = message;
    }
    Ok(())
}

fn queue_paused(connection: &Connection, session_id: &str) -> Result<bool, String> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM domain_session_queue_pauses WHERE session_id = ?1)",
            [session_id],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())
}

fn read_queued_turns(connection: &Connection, session_id: &str) -> Result<Vec<QueuedTurn>, String> {
    let mut statement = connection
        .prepare(
            "SELECT view_json FROM domain_session_queue WHERE session_id = ?1 ORDER BY sequence",
        )
        .map_err(|error| error.to_string())?;
    statement
        .query_map([session_id], |row| row.get::<_, String>(0))
        .map_err(|error| error.to_string())?
        .map(|row| decode(&row.map_err(|error| error.to_string())?))
        .collect()
}

fn match_queue_receipt(
    result: QueueCommandResult,
    fingerprint: &str,
) -> Result<QueueCommandResult, DomainStoreError> {
    if result.request_fingerprint != fingerprint {
        return Err(DomainStoreError::Conflict(
            "command_id was already used with a different request".into(),
        ));
    }
    Ok(result)
}

fn record_queue_change(
    transaction: &Connection,
    session: &mut DomainSession,
    command_id: &str,
    command_type: &str,
    queued_turn: QueuedTurn,
    status: QueueCommandStatus,
    request_fingerprint: String,
) -> Result<(QueueCommandResult, SessionDomainEvent), DomainStoreError> {
    session.version += 1;
    session.updated_at = Utc::now();
    write_session(transaction, session)?;
    let queued = read_queued_turns(transaction, &session.id)?;
    let event = insert_event(
        transaction,
        session,
        None,
        "session.queue_updated",
        Some(&queued_turn.queue_id),
        None,
        json!({"session": session, "queued": queued, "commandId": command_id,
            "queueId": queued_turn.queue_id, "messageId": queued_turn.message_id, "status": status}),
    )?;
    let result = QueueCommandResult {
        queued_turn,
        status,
        cursor: event.event_id,
        request_fingerprint,
        current_turn: None,
    };
    write_command_result(transaction, &session.id, command_id, command_type, &result)?;
    Ok((result, event))
}

fn domain_session_from_summary(legacy: &SessionSummary) -> DomainSession {
    DomainSession {
        id: legacy.id.clone(),
        project_id: legacy.project_id.clone(),
        title: legacy.title.clone(),
        agent: legacy.agent,
        status: DomainSessionStatus::Idle,
        terminal_busy: false,
        version: 1,
        config: SessionConfig {
            runtime_plugin_id: None,
            provider_id: legacy.provider_id.clone(),
            reasoning_effort: legacy.reasoning_effort,
            model: legacy.model.clone(),
            brief_reply_mode: legacy.brief_reply_mode,
            approval_mode: legacy.approval_mode,
        },
        active_turn_id: None,
        pending_approval_id: None,
        forked_from: None,
        unread_count: legacy.unread_count,
        last_message_preview: legacy.last_message_preview.clone(),
        created_at: legacy.updated_at,
        updated_at: legacy.updated_at,
    }
}

fn update_session_metadata(session: &mut DomainSession, legacy: &SessionSummary) -> bool {
    let changed = session.title != legacy.title
        || session.config.provider_id != legacy.provider_id
        || session.config.reasoning_effort != legacy.reasoning_effort
        || session.config.model != legacy.model
        || session.config.brief_reply_mode != legacy.brief_reply_mode
        || session.config.approval_mode != legacy.approval_mode;
    if changed {
        session.title = legacy.title.clone();
        session.config.provider_id = legacy.provider_id.clone();
        session.config.reasoning_effort = legacy.reasoning_effort;
        session.config.model = legacy.model.clone();
        session.config.brief_reply_mode = legacy.brief_reply_mode;
        session.config.approval_mode = legacy.approval_mode;
        session.version += 1;
        session.updated_at = Utc::now();
    }
    changed
}

fn aggregate_segment_state(activities: &[crate::session_domain::Activity]) -> EntityState {
    if activities
        .iter()
        .any(|activity| matches!(activity.state, EntityState::AwaitingApproval))
    {
        return EntityState::AwaitingApproval;
    }
    if activities
        .iter()
        .any(|activity| matches!(activity.state, EntityState::Running | EntityState::Pending))
    {
        return EntityState::Running;
    }
    if activities
        .iter()
        .any(|activity| matches!(activity.state, EntityState::Failed))
    {
        return EntityState::Failed;
    }
    if activities
        .iter()
        .any(|activity| matches!(activity.state, EntityState::Cancelled))
    {
        return EntityState::Cancelled;
    }
    EntityState::Completed
}

fn imported_history_matches(turns: &[Turn], messages: &[ChatMessage]) -> bool {
    let mut projected = Vec::new();
    for turn in turns {
        let user = &turn.user_message;
        if !user.id.starts_with("imported-user-") || !user.content.is_empty() {
            projected.push((
                user.id.as_str(),
                MessageRole::User,
                user.content.as_str(),
                user.created_at,
            ));
        }
        for segment in &turn.segments {
            if let Some(message) = &segment.message {
                projected.push((
                    message.id.as_str(),
                    MessageRole::Assistant,
                    message.content.as_str(),
                    message.created_at,
                ));
            } else {
                for activity in &segment.activities {
                    projected.push((
                        activity.id.as_str(),
                        MessageRole::System,
                        activity.title.as_str(),
                        activity.created_at,
                    ));
                }
            }
        }
    }
    projected.into_iter().eq(messages.iter().map(|message| {
        (
            message.id.as_str(),
            message.role.clone(),
            message.content.as_str(),
            message.created_at,
        )
    }))
}

pub(crate) fn legacy_turns_need_reimport(turns: &[Turn]) -> bool {
    !turns.is_empty()
        && turns
            .iter()
            .all(|turn| turn.id.starts_with("imported-turn-"))
        && turns.windows(2).any(|pair| {
            pair[0].user_message.content.trim() == pair[1].user_message.content.trim()
                && !pair[0].user_message.content.trim().is_empty()
                && pair[1]
                    .created_at
                    .signed_duration_since(pair[0].created_at)
                    .num_seconds()
                    .abs()
                    <= 10
        })
}

fn assistant_messages_by_turn(messages: &[ChatMessage]) -> Vec<(&ChatMessage, Vec<&ChatMessage>)> {
    let mut turns = Vec::new();
    let mut current_user = None;
    let mut assistants = Vec::new();
    for message in messages {
        if message.role == MessageRole::User {
            if let Some(user) = current_user.replace(message) {
                turns.push((user, std::mem::take(&mut assistants)));
            }
        } else if message.role == MessageRole::Assistant && current_user.is_some() {
            assistants.push(message);
        }
    }
    if let Some(user) = current_user {
        turns.push((user, assistants));
    }
    turns
}

fn archive_message_purpose(message: &ChatMessage) -> MessagePurpose {
    match message.assistant_phase {
        Some(crate::models::AssistantPhase::Commentary) => MessagePurpose::Commentary,
        _ => MessagePurpose::Final,
    }
}

fn assistant_segments_match(turn: &Turn, archive_assistants: &[&ChatMessage]) -> bool {
    turn.segments
        .iter()
        .filter_map(|segment| segment.message.as_ref())
        .map(|message| {
            (
                &message.id,
                &message.content,
                message.purpose,
                message.created_at,
            )
        })
        .eq(archive_assistants.iter().map(|message| {
            (
                &message.id,
                &message.content,
                archive_message_purpose(message),
                message.created_at,
            )
        }))
}

fn archive_turn_matches(turn: &Turn, archive_user: &ChatMessage) -> bool {
    if turn.user_message.id == archive_user.id {
        return true;
    }
    if turn.user_message.content.trim() != archive_user.content.trim() {
        return false;
    }
    (turn.user_message.created_at - archive_user.created_at)
        .num_seconds()
        .abs()
        <= 300
}

#[derive(Debug)]
pub enum DomainStoreError {
    NotFound(String),
    Invalid(String),
    Conflict(String),
    TerminalBusy,
    AttachmentsUnavailable(Vec<String>),
    Storage(String),
}

impl From<String> for DomainStoreError {
    fn from(value: String) -> Self {
        Self::Storage(value)
    }
}

fn validate_id(name: &str, value: &str) -> Result<(), DomainStoreError> {
    if value.trim().is_empty() {
        return Err(DomainStoreError::Invalid(format!("{name} cannot be empty")));
    }
    Ok(())
}

fn merge_json_object(existing: &mut Value, incoming: Value) {
    match (existing.as_object_mut(), incoming) {
        (Some(existing), Value::Object(incoming)) => existing.extend(incoming),
        (_, incoming) => *existing = incoming,
    }
}

fn command_fingerprint<T: Serialize>(command: &T) -> Result<String, DomainStoreError> {
    let encoded = encode(command).map_err(DomainStoreError::Storage)?;
    Ok(format!(
        "sha256:v1:{:x}",
        Sha256::digest(encoded.as_bytes())
    ))
}

fn encode<T: Serialize>(value: &T) -> Result<String, String> {
    serde_json::to_string(value).map_err(|error| error.to_string())
}

fn decode<T: DeserializeOwned>(value: &str) -> Result<T, String> {
    serde_json::from_str(value).map_err(|error| error.to_string())
}

fn read_session(
    connection: &Connection,
    session_id: &str,
) -> Result<Option<DomainSession>, String> {
    connection
        .query_row(
            "SELECT state_json FROM domain_sessions WHERE id = ?1",
            [session_id],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|error| error.to_string())?
        .map(|value| decode(&value))
        .transpose()
}

fn write_session(connection: &Connection, session: &DomainSession) -> Result<(), String> {
    connection
        .execute(
            "INSERT INTO domain_sessions(id, project_id, version, state_json, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT(id) DO UPDATE SET project_id = excluded.project_id, \
             version = excluded.version, state_json = excluded.state_json, \
             updated_at = excluded.updated_at",
            params![
                session.id,
                session.project_id,
                session.version,
                encode(session)?,
                session.updated_at.to_rfc3339(),
            ],
        )
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn write_turn(connection: &Connection, turn: &Turn) -> Result<(), String> {
    connection
        .execute(
            "INSERT INTO domain_turns(id, session_id, sequence, version, state_json, created_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT(id) DO UPDATE SET version = excluded.version, state_json = excluded.state_json",
            params![
                turn.id,
                turn.session_id,
                turn.sequence,
                turn.version,
                encode(turn)?,
                turn.created_at.to_rfc3339(),
            ],
        )
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn read_turn(connection: &Connection, turn_id: &str) -> Result<Option<Turn>, String> {
    connection
        .query_row(
            "SELECT state_json FROM domain_turns WHERE id = ?1",
            [turn_id],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|error| error.to_string())?
        .map(|value| decode(&value))
        .transpose()
}

fn read_turns(connection: &Connection, session_id: &str) -> Result<Vec<Turn>, String> {
    let mut statement = connection
        .prepare("SELECT state_json FROM domain_turns WHERE session_id = ?1 ORDER BY sequence")
        .map_err(|error| error.to_string())?;
    statement
        .query_map([session_id], |row| row.get::<_, String>(0))
        .map_err(|error| error.to_string())?
        .map(|row| decode(&row.map_err(|error| error.to_string())?))
        .collect()
}

fn latest_cursor(connection: &Connection, session_id: &str) -> Result<i64, String> {
    connection
        .query_row(
            "SELECT COALESCE(MAX(event_id), 0) FROM domain_events WHERE session_id = ?1",
            [session_id],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())
}

fn insert_event(
    connection: &Connection,
    session: &DomainSession,
    turn_id: Option<&str>,
    event_type: &str,
    entity_id: Option<&str>,
    entity_revision: Option<i64>,
    payload: Value,
) -> Result<SessionDomainEvent, String> {
    insert_event_with_previous_turn(
        connection,
        session,
        turn_id,
        event_type,
        entity_id,
        entity_revision,
        payload,
        None,
    )
}

fn insert_event_with_previous_turn(
    connection: &Connection,
    session: &DomainSession,
    turn_id: Option<&str>,
    event_type: &str,
    entity_id: Option<&str>,
    entity_revision: Option<i64>,
    payload: Value,
    previous_turn: Option<&Turn>,
) -> Result<SessionDomainEvent, String> {
    let created_at = Utc::now();
    let persisted_payload = payload.to_string();
    let event_id: i64 = connection
        .query_row(
            "SELECT COALESCE(MAX(event_id), 0) + 1 FROM domain_events WHERE session_id = ?1",
            [&session.id],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())?;
    connection
        .execute(
            "INSERT INTO domain_events(event_id, session_id, session_version, turn_id, event_type, \
             entity_id, entity_revision, payload_json, created_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                event_id,
                session.id,
                session.version,
                turn_id,
                event_type,
                entity_id,
                entity_revision,
                persisted_payload,
                created_at.to_rfc3339(),
            ],
        )
        .map_err(|error| error.to_string())?;
    if event_id % 256 == 0 {
        connection
            .execute(
                "DELETE FROM domain_events WHERE session_id = ?1 AND event_id <= ?2",
                params![session.id, event_id - 2_048],
            )
            .map_err(|error| error.to_string())?;
    }
    // The durable log intentionally stores only lightweight metadata. The
    // broadcast event, however, is consumed immediately by SSE clients and
    // must carry the exact state produced at this cursor.
    let turn = turn_id
        .map(|id| read_turn(connection, id))
        .transpose()?
        .flatten();
    let frames =
        session_ag_ui::project(session, turn.as_ref(), previous_turn, event_type, &payload);
    session_ag_ui::append(connection, &session.id, &frames).map_err(|error| error.to_string())?;
    let broadcast_payload = json!({
        "session": session,
        "turn": turn,
        "coalesced": false,
        "detail": payload,
    });
    Ok(SessionDomainEvent {
        event_id,
        session_id: session.id.clone(),
        session_version: session.version,
        turn_id: turn_id.map(ToOwned::to_owned),
        event_type: event_type.to_string(),
        entity_id: entity_id.map(ToOwned::to_owned),
        entity_revision,
        payload: broadcast_payload,
        created_at,
    })
}

fn event_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionDomainEvent> {
    let payload: String = row.get(7)?;
    let created_at: String = row.get(8)?;
    Ok(SessionDomainEvent {
        event_id: row.get(0)?,
        session_id: row.get(1)?,
        session_version: row.get(2)?,
        turn_id: row.get(3)?,
        event_type: row.get(4)?,
        entity_id: row.get(5)?,
        entity_revision: row.get(6)?,
        payload: serde_json::from_str(&payload).unwrap_or(Value::Null),
        created_at: DateTime::parse_from_rfc3339(&created_at)
            .map(|value| value.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
    })
}

fn read_command_result<T: DeserializeOwned>(
    connection: &Connection,
    session_id: &str,
    command_id: &str,
    command_type: &str,
) -> Result<Option<T>, DomainStoreError> {
    let row = connection
        .query_row(
            "SELECT session_id, command_type, result_json FROM domain_command_results WHERE command_id = ?1",
            [command_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?)),
        )
        .optional()
        .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
    let Some((stored_session_id, stored_type, result)) = row else {
        return Ok(None);
    };
    if stored_session_id != session_id || stored_type != command_type {
        return Err(DomainStoreError::Conflict(
            "command_id was already used for another command".to_string(),
        ));
    }
    decode(&result).map(Some).map_err(DomainStoreError::Storage)
}

fn write_command_result<T: Serialize>(
    connection: &Connection,
    session_id: &str,
    command_id: &str,
    command_type: &str,
    result: &T,
) -> Result<(), DomainStoreError> {
    connection
        .execute(
            "INSERT INTO domain_command_results(command_id, session_id, command_type, result_json, created_at) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                command_id,
                session_id,
                command_type,
                encode(result).map_err(DomainStoreError::Storage)?,
                Utc::now().to_rfc3339(),
            ],
        )
        .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    use super::SessionDomainStore;
    use crate::{
        models::{AgentKind, ChatMessage, InputMode, MessageRole, SessionStatus, SessionSummary},
        session_ag_ui,
        session_domain::{
            AgentProjection, Attachment, CancelStatus, CreateTurnCommand, EntityState,
            MessagePurpose, SegmentKind, SteerTurnCommand, TurnStatus,
        },
    };

    fn test_store() -> SessionDomainStore {
        let path = std::env::temp_dir().join(format!("omni-domain-{}.sqlite3", Uuid::new_v4()));
        SessionDomainStore::open(&path).expect("domain store should open")
    }

    #[test]
    fn ag_ui_replays_plain_and_compressed_frames_at_the_same_positions() {
        let store = test_store();
        let session_id = "session-ag-ui-compressed";
        store.ensure_session(&session(session_id)).unwrap();
        let connection = store.connection.lock().unwrap();
        let (_, before) = session_ag_ui::bounds(&connection, session_id).unwrap();
        let frame = json!({ "type": "TEXT_MESSAGE_CONTENT", "messageId": "reply", "delta": "更新".repeat(1500) });
        session_ag_ui::append(&connection, session_id, std::slice::from_ref(&frame)).unwrap();
        let (legacy_frame, compressed_frame): (String, Vec<u8>) = connection.query_row(
            "SELECT frame_json, compressed_frame FROM domain_ag_ui_frames WHERE session_id = ? AND sequence = ?",
            rusqlite::params![session_id, before.sequence + 1], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&legacy_frame).unwrap(),
            json!({
                "type": "CUSTOM", "name": "omni.history.changed", "value": { "sessionId": session_id },
            })
        );
        assert!(compressed_frame.len() < frame.to_string().len());

        // Also read a row written by the original compressed storage format.
        connection.execute(
            "INSERT INTO domain_ag_ui_frames (session_id, sequence, frame_json) VALUES (?, ?, ?)",
            rusqlite::params![session_id, before.sequence + 2, compressed_frame],
        ).unwrap();

        let replay = session_ag_ui::read_page(&connection, session_id, &before).unwrap();
        assert_eq!(replay.len(), 2);
        assert_eq!(replay[0].sequence, before.sequence + 1);
        assert_eq!(replay[0].json, frame.to_string());
        assert_eq!(replay[1].sequence, before.sequence + 2);
        assert_eq!(replay[1].json, frame.to_string());
    }

    #[test]
    fn ag_ui_migrates_inline_compression_for_legacy_readers() {
        let path =
            std::env::temp_dir().join(format!("omni-ag-ui-migration-{}.sqlite3", Uuid::new_v4()));
        let session_id = "session-ag-ui-migration";
        let store = SessionDomainStore::open(&path).unwrap();
        store.ensure_session(&session(session_id)).unwrap();
        let frame = json!({ "type": "TEXT_MESSAGE_CONTENT", "messageId": "reply", "delta": "text".repeat(1500) });
        let cursor = {
            let connection = store.connection.lock().unwrap();
            let (_, cursor) = session_ag_ui::bounds(&connection, session_id).unwrap();
            session_ag_ui::append(&connection, session_id, std::slice::from_ref(&frame)).unwrap();
            connection.execute_batch(
                "UPDATE domain_ag_ui_frames SET frame_json = compressed_frame WHERE compressed_frame IS NOT NULL;
                 ALTER TABLE domain_ag_ui_frames DROP COLUMN compressed_frame;",
            ).unwrap();
            cursor
        };
        drop(store);

        let restored = SessionDomainStore::open(&path).unwrap();
        let replay = restored.ag_ui_frames_after(session_id, &cursor).unwrap();
        assert_eq!(replay[0].sequence, cursor.sequence + 1);
        assert_eq!(replay[0].json, frame.to_string());
        let legacy_frame: String = restored
            .connection
            .lock()
            .unwrap()
            .query_row(
                "SELECT frame_json FROM domain_ag_ui_frames WHERE session_id = ? AND sequence = ?",
                rusqlite::params![session_id, cursor.sequence + 1],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&legacy_frame).unwrap()["name"],
            "omni.history.changed"
        );
        drop(restored);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn older_history_page_preserves_the_latest_turn_status_and_cursors() {
        let store = test_store();
        let session_id = "paged-history";
        store.ensure_session(&session(session_id)).unwrap();
        for (id, status) in [
            ("first", TurnStatus::Cancelled),
            ("second", TurnStatus::Completed),
        ] {
            let command = serde_json::from_value(json!({
                "command_id": id, "turn_id": id, "user_message_id": id,
                "content": id, "input_mode": "text",
            }))
            .unwrap();
            store.create_turn(session_id, &command).unwrap();
            store
                .project_agent_event(
                    session_id,
                    id,
                    AgentProjection::TurnStatus {
                        status,
                        error: None,
                    },
                )
                .unwrap();
        }

        let (latest, _) = store
            .session_state_page(session_id, Some((None, 1)))
            .unwrap()
            .unwrap();
        assert_eq!(latest.turns.len(), 1);
        assert_eq!(latest.turns[0].id, "second");
        let (older, latest_cancelled) = store
            .session_state_page(session_id, Some((Some(latest.turns[0].sequence), 1)))
            .unwrap()
            .unwrap();
        assert_eq!(older.turns.len(), 1);
        assert_eq!(older.turns[0].status, TurnStatus::Cancelled);
        assert!(!latest_cancelled);
        assert_eq!(older.cursor, latest.cursor);
        assert_eq!(older.ag_ui_cursor, latest.ag_ui_cursor);
    }

    #[test]
    fn ag_ui_replays_text_and_tools_after_reopen() {
        use serde_json::Value;

        let path = std::env::temp_dir().join(format!("omni-ag-ui-{}.sqlite3", Uuid::new_v4()));
        let store = SessionDomainStore::open(&path).unwrap();
        let session_id = "session-ag-ui-replay";
        store.ensure_session(&session(session_id)).unwrap();
        let command = serde_json::from_value(json!({
            "command_id": "command", "turn_id": "turn", "user_message_id": "user", "content": "request",
            "input_mode": "text"
        })).unwrap();
        store.create_turn(session_id, &command).unwrap();
        let accepted = store.session_state(session_id).unwrap().unwrap();
        let mut cursor = accepted.ag_ui_cursor.unwrap();
        cursor.sequence = 0;
        let events = store.ag_ui_frames_after(session_id, &cursor).unwrap();
        let command: Value = serde_json::from_str(&events.last().unwrap().json).unwrap();
        assert_eq!(command["name"], "omni.command.updated");
        assert_eq!(command["value"]["commandId"], "command");
        assert!(
            events
                .iter()
                .all(|frame| !frame.json.contains("RUN_STARTED"))
        );

        let project = |projection| {
            store
                .project_agent_event(session_id, "turn", projection)
                .unwrap()
        };
        project(AgentProjection::TurnStatus {
            status: TurnStatus::Running,
            error: None,
        });
        let text = |content: &str, state| AgentProjection::AssistantMessage {
            message_id: "reply".into(),
            purpose: MessagePurpose::Final,
            state,
            content: content.into(),
        };
        project(text("中", EntityState::Running));
        let first = store.session_state(session_id).unwrap().unwrap();
        let first_cursor = first.ag_ui_cursor.unwrap();
        assert_eq!(
            first.turns[0].segments[0].message.as_ref().unwrap().content,
            "中"
        );
        project(text("中中", EntityState::Running));
        let tool = |kind, state, payload| AgentProjection::Activity {
            activity_id: "call".into(),
            kind,
            state,
            title: "shell".into(),
            primary: None,
            secondary: vec![],
            payload,
        };
        use crate::session_domain::ActivityKind;
        project(tool(
            ActivityKind::ToolCall,
            EntityState::Running,
            json!({"args": {"command":"true"}, "tool_name":"shell"}),
        ));
        let before_result = store
            .session_state(session_id)
            .unwrap()
            .unwrap()
            .ag_ui_cursor
            .unwrap();
        project(AgentProjection::AssistantMessage {
            message_id: "comment".into(),
            purpose: MessagePurpose::Commentary,
            state: EntityState::Completed,
            content: "Checking the result".into(),
        });
        project(tool(
            ActivityKind::ToolResult,
            EntityState::Completed,
            json!({"result":"tool result"}),
        ));
        project(text("中中文", EntityState::Completed));
        project(AgentProjection::TurnStatus {
            status: TurnStatus::Completed,
            error: None,
        });
        let completed = store.session_state(session_id).unwrap().unwrap();
        drop(store);

        let reopened = SessionDomainStore::open(&path).unwrap();
        let saved = reopened.session_state(session_id).unwrap().unwrap();
        assert_eq!(completed.ag_ui_cursor, saved.ag_ui_cursor);
        let replay = reopened
            .ag_ui_frames_after(session_id, &first_cursor)
            .unwrap();
        assert_eq!(replay.first().unwrap().sequence, first_cursor.sequence + 1);
        assert_eq!(
            replay.last().unwrap().sequence,
            saved.ag_ui_cursor.unwrap().sequence
        );
        let events = replay
            .iter()
            .map(|frame| serde_json::from_str::<Value>(&frame.json).unwrap())
            .collect::<Vec<_>>();
        let types = events
            .iter()
            .filter_map(|event| {
                let name = event["type"].as_str().unwrap();
                (name != "CUSTOM").then_some(name)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            types,
            [
                "TEXT_MESSAGE_CONTENT",
                "TOOL_CALL_START",
                "TOOL_CALL_ARGS",
                "TOOL_CALL_END",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "TOOL_CALL_RESULT",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "RUN_FINISHED"
            ]
        );
        assert_eq!(events[0]["delta"], "中");
        assert!(
            events
                .iter()
                .filter(|event| event["type"] == "CUSTOM")
                .all(|frame| !frame.to_string().contains("tool result")
                    && !frame.to_string().contains("中中文"))
        );
        let after_tool = reopened
            .ag_ui_frames_after(session_id, &before_result)
            .unwrap();
        let result = after_tool
            .iter()
            .map(|frame| serde_json::from_str::<Value>(&frame.json).unwrap())
            .find(|frame| frame["type"] == "TOOL_CALL_RESULT")
            .unwrap();
        assert_eq!(result["toolCallId"], "call");
        assert_eq!(
            saved.turns[0]
                .segments
                .iter()
                .flat_map(|segment| &segment.activities)
                .filter(|activity| activity.id == "call")
                .count(),
            1
        );
    }

    #[test]
    fn ag_ui_event_write_failure_rolls_back_turn_and_legacy_cursor() {
        let store = test_store();
        let session_id = "session-ag-ui-atomic";
        store.ensure_session(&session(session_id)).unwrap();
        let before = store.session_state(session_id).unwrap().unwrap();
        store
            .connection
            .lock()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_frame BEFORE INSERT ON domain_ag_ui_frames
             BEGIN SELECT RAISE(ABORT, 'simulated event failure'); END;",
            )
            .unwrap();
        let command = serde_json::from_value(json!({
            "command_id": "command", "turn_id": "turn", "user_message_id": "user", "content": "request",
            "input_mode": "text"
        })).unwrap();
        assert!(store.create_turn(session_id, &command).is_err());
        let after = store.session_state(session_id).unwrap().unwrap();
        assert!(after.turns.is_empty());
        assert_eq!(before.cursor, after.cursor);
        assert_eq!(before.ag_ui_cursor, after.ag_ui_cursor);
        assert!(
            store
                .session_command_result(session_id, "command")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn ag_ui_restore_rejects_old_cursor_and_unproven_commands_at_the_same_sequence() {
        let store = test_store();
        let session_id = "session-ag-ui-restore";
        store.ensure_session(&session(session_id)).unwrap();
        let accepted = serde_json::from_value(json!({
            "command_id":"saved", "turn_id":"turn", "user_message_id":"user", "content":"original",
            "input_mode":"text"
        }))
        .unwrap();
        store.create_turn(session_id, &accepted).unwrap();
        let before = store
            .session_state(session_id)
            .unwrap()
            .unwrap()
            .ag_ui_cursor
            .unwrap();
        assert!(
            store
                .accepts_command_epoch(session_id, "next", &before.epoch)
                .unwrap()
        );
        store.rotate_log_epoch().unwrap();
        let after = store
            .session_state(session_id)
            .unwrap()
            .unwrap()
            .ag_ui_cursor
            .unwrap();
        assert_eq!(before.sequence, after.sequence);
        assert_ne!(before.epoch, after.epoch);
        assert!(matches!(
            store.ag_ui_frames_after(session_id, &before),
            Err(crate::session_ag_ui::ReplayError::Expired)
        ));
        assert!(
            store
                .accepts_command_epoch(session_id, "saved", &before.epoch)
                .unwrap()
        );
        assert!(
            !store
                .accepts_command_epoch(session_id, "missing", &before.epoch)
                .unwrap()
        );
        assert!(
            store
                .accepts_command_epoch(session_id, "next", &after.epoch)
                .unwrap()
        );
    }

    #[test]
    fn queued_turn_input_is_durable_idempotent_and_only_consumed_by_the_runtime() {
        let path = std::env::temp_dir().join(format!("omni-input-{}.sqlite3", Uuid::new_v4()));
        let store = SessionDomainStore::open(&path).unwrap();
        store.ensure_session(&session("queued-input")).unwrap();
        let command = serde_json::from_value(json!({
            "command_id":"start", "turn_id":"active", "user_message_id":"original",
            "content":"original request", "input_mode":"text"
        }))
        .unwrap();
        store.create_turn("queued-input", &command).unwrap();
        let input = SteerTurnCommand {
            body_parts: None,
            system_prompt: None,
            command_id: "append-1".into(),
            user_message_id: "follow-up-1".into(),
            content: "additional instructions".into(),
            attachments: vec![],
        };
        assert!(
            store
                .enqueue_turn_input("queued-input", "active", &input)
                .unwrap()
                .created
        );
        assert!(
            !store
                .enqueue_turn_input("queued-input", "active", &input)
                .unwrap()
                .created
        );
        let mut conflict = input.clone();
        conflict.content = "different instructions".into();
        assert!(matches!(
            store.enqueue_turn_input("queued-input", "active", &conflict),
            Err(super::DomainStoreError::Conflict(_))
        ));
        let other = SteerTurnCommand {
            body_parts: None,
            command_id: "append-2".into(),
            user_message_id: "follow-up-2".into(),
            ..input.clone()
        };
        assert!(matches!(
            store.enqueue_turn_input("queued-input", "stale", &other),
            Err(super::DomainStoreError::Conflict(_))
        ));
        store
            .enqueue_turn_input("queued-input", "active", &other)
            .unwrap();
        drop(store);
        let store = SessionDomainStore::open(&path).unwrap();
        let pending = store.session_state("queued-input").unwrap().unwrap();
        assert_eq!(pending.turns.len(), 1);
        assert!(
            pending.turns[0]
                .segments
                .iter()
                .all(|segment| segment.message.as_ref().unwrap().state == EntityState::Pending)
        );
        store
            .project_agent_event(
                "queued-input",
                "active",
                AgentProjection::UserInputState {
                    message_id: input.user_message_id.clone(),
                    state: EntityState::Completed,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "queued-input",
                "active",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                },
            )
            .unwrap();
        let completed = store.session_state("queued-input").unwrap().unwrap();
        let states = completed.turns[0]
            .segments
            .iter()
            .filter_map(|segment| segment.message.as_ref())
            .map(|message| (message.id.as_str(), message.state))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(states["follow-up-1"], EntityState::Completed);
        assert_eq!(states["follow-up-2"], EntityState::Failed);
        for (command, expected) in [("append-1", "completed"), ("append-2", "failed")] {
            let receipt = store
                .session_command_result("queued-input", command)
                .unwrap()
                .unwrap();
            assert_eq!(receipt["message"]["state"], expected);
        }
        assert!(
            !store
                .enqueue_turn_input("queued-input", "active", &input)
                .unwrap()
                .created
        );
        let at = completed.turns[0].created_at;
        let history = [
            ("original", MessageRole::User, "original request"),
            ("before", MessageRole::Assistant, "original reply"),
            (
                "native-follow-up",
                MessageRole::User,
                "additional instructions",
            ),
            ("after", MessageRole::Assistant, "follow-up reply"),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (id, role, content))| ChatMessage {
            assistant_phase: None,
            id: id.into(),
            session_id: "queued-input".into(),
            role,
            content: content.into(),
            created_at: at + chrono::TimeDelta::milliseconds(index as i64),
        })
        .collect::<Vec<_>>();
        store
            .import_message_history("queued-input", &history)
            .unwrap();
        store
            .refresh_completed_assistant_history("queued-input", &history)
            .unwrap();
        let refreshed = store.session_state("queued-input").unwrap().unwrap();
        assert_eq!(refreshed.turns.len(), 1);
        assert_eq!(refreshed.turns[0].segments.len(), 2);
        assert_eq!(
            refreshed.turns[0]
                .segments
                .iter()
                .filter_map(|segment| segment.message.as_ref())
                .find(|message| message.id == "follow-up-2")
                .unwrap()
                .state,
            EntityState::Failed
        );
    }

    #[test]
    fn native_history_appends_after_bridge_turns_without_rebuilding_them() {
        let store = test_store();
        let session = session("handoff-history");
        store.ensure_session(&session).unwrap();
        let command: CreateTurnCommand = serde_json::from_value(json!({
            "command_id":"bridge-command", "turn_id":"bridge-turn", "user_message_id":"bridge-user",
            "content":"repeat this", "attachments":[], "input_mode":"text"
        }))
        .unwrap();
        store.create_turn(&session.id, &command).unwrap();
        store
            .project_agent_event(
                &session.id,
                "bridge-turn",
                AgentProjection::AssistantMessage {
                    message_id: "bridge-answer".into(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Completed,
                    content: "bridge reply".into(),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                &session.id,
                "bridge-turn",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                },
            )
            .unwrap();
        let before = store.session_state(&session.id).unwrap().unwrap();
        let now = before.turns[0].user_message.created_at;
        let message = |id: &str, role, content: &str, seconds| ChatMessage {
            assistant_phase: None,
            id: id.into(),
            session_id: session.id.clone(),
            role,
            content: content.into(),
            created_at: now + chrono::TimeDelta::seconds(seconds),
        };
        let mut history = vec![
            message("archive-bridge-user", MessageRole::User, "repeat this", 1),
            message(
                "archive-bridge-answer",
                MessageRole::Assistant,
                "bridge reply",
                2,
            ),
            message("native-user", MessageRole::User, "repeat this", 3),
            message("native-answer", MessageRole::Assistant, "native reply", 4),
            message("pending-native-user", MessageRole::User, "not finished", 5),
        ];
        store.import_message_history(&session.id, &history).unwrap();
        let after = store.session_state(&session.id).unwrap().unwrap();
        assert_eq!(
            after.turns.len(),
            2,
            "completed repeat must be imported, pending turn must wait"
        );
        assert_eq!(
            serde_json::to_value(&after.turns[0]).unwrap(),
            serde_json::to_value(&before.turns[0]).unwrap()
        );
        assert_eq!(after.turns[1].user_message.id, "native-user");
        store.import_message_history(&session.id, &history).unwrap();
        assert_eq!(
            store.session_state(&session.id).unwrap().unwrap().cursor,
            after.cursor
        );
        history.push(message(
            "pending-native-answer",
            MessageRole::Assistant,
            "now complete",
            6,
        ));
        store.import_message_history(&session.id, &history).unwrap();
        let final_state = store.session_state(&session.id).unwrap().unwrap();
        assert_eq!(final_state.turns.len(), 3);
        assert_eq!(final_state.turns[1].id, after.turns[1].id);
    }

    #[test]
    fn execution_health_persists_without_counting_checks_as_progress() {
        use crate::execution_health::ExecutionPhase;
        let store = test_store();
        store.ensure_session(&session("health-session")).unwrap();
        store
            .create_turn(
                "health-session",
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "health-command".to_string(),
                    turn_id: "health-turn".to_string(),
                    user_message_id: "health-user".to_string(),
                    content: "Build APK".to_string(),
                    attachments: vec![],
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .unwrap();
        let activity = || AgentProjection::Activity {
            activity_id: "health-tool".to_string(),
            kind: crate::session_domain::ActivityKind::ToolCall,
            state: EntityState::Running,
            title: "[command:running] curl".to_string(),
            primary: None,
            secondary: vec![],
            payload: json!({}),
        };
        store
            .project_agent_event("health-session", "health-turn", activity())
            .unwrap();
        let before = store
            .session_state("health-session")
            .unwrap()
            .unwrap()
            .turns[0]
            .execution
            .clone()
            .unwrap();
        assert_eq!(before.phase, ExecutionPhase::WaitingForTool);
        for checking in [true, false] {
            store
                .project_agent_event(
                    "health-session",
                    "health-turn",
                    AgentProjection::ExecutionCheck {
                        checking,
                        phase: Some(ExecutionPhase::Unconfirmed),
                        error: None,
                    },
                )
                .unwrap();
        }
        store
            .project_agent_event("health-session", "health-turn", activity())
            .unwrap();
        let state = store.session_state("health-session").unwrap().unwrap();
        let health = state.turns[0].execution.as_ref().unwrap();
        assert_eq!(health.last_progress_at, before.last_progress_at);
        assert!(health.last_checked_at.is_some());
        assert!(health.check_started_at.is_none());
        assert_eq!(
            state.turns[0]
                .segments
                .iter()
                .flat_map(|segment| &segment.activities)
                .count(),
            1
        );
        store
            .project_agent_event(
                "health-session",
                "health-turn",
                AgentProjection::ExecutionCheck {
                    checking: true,
                    phase: None,
                    error: None,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "health-session",
                "health-turn",
                AgentProjection::AssistantMessage {
                    message_id: "health-reply".to_string(),
                    purpose: MessagePurpose::Commentary,
                    state: EntityState::Running,
                    content: "Download finished".to_string(),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "health-session",
                "health-turn",
                AgentProjection::ExecutionProgress {
                    phase: ExecutionPhase::RunningCommand,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "health-session",
                "health-turn",
                AgentProjection::ExecutionCheck {
                    checking: false,
                    phase: Some(ExecutionPhase::Unconfirmed),
                    error: None,
                },
            )
            .unwrap();
        let latest = store.session_state("health-session").unwrap().unwrap();
        assert_eq!(
            latest.turns[0].execution.as_ref().unwrap().phase,
            ExecutionPhase::RunningCommand
        );
        assert!(
            latest.turns[0].execution.as_ref().unwrap().last_progress_at > before.last_progress_at
        );
        store
            .project_agent_event(
                "health-session",
                "health-turn",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Cancelled,
                    error: None,
                },
            )
            .unwrap();
        let state = store.session_state("health-session").unwrap().unwrap();
        assert!(state.turns[0].execution.is_none());
        assert!(state.session.active_turn_id.is_none());
        assert_eq!(state.turns[0].segments[0].activities.len(), 1);
    }

    #[test]
    fn catalog_reads_never_promote_external_sessions_to_app_created() {
        let store = test_store();
        let external = session("external");
        let native = session("native");
        store
            .sync_session_summaries(&[external.clone(), native.clone()])
            .unwrap();
        store.ensure_session(&external).unwrap();
        store.ensure_app_session(&native).unwrap();
        store.ensure_session(&native).unwrap();
        assert_eq!(
            store.app_created_sessions().unwrap(),
            std::collections::HashSet::from([native.id])
        );
    }

    #[test]
    fn cancel_finalizes_a_claimed_turn_before_handoff() {
        let store = test_store();
        let session_id = "session-pre-handoff-cancel";
        store.ensure_session(&session(session_id)).unwrap();
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "cancel-command".into(),
            turn_id: "cancel-turn".into(),
            user_message_id: "cancel-message".into(),
            content: "wait for a slot".into(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        store
            .create_dispatchable_turn_with_uploads(session_id, &command, None, None)
            .unwrap();
        assert!(
            store
                .claim_turn_dispatch(Some("cancel-turn"))
                .unwrap()
                .is_some()
        );

        let (receipt, dispatched, finalize) = store
            .accept_cancel(session_id, "cancel-turn", "cancel-1", false)
            .unwrap();
        assert!(!dispatched);
        assert!(finalize);
        assert_eq!(receipt.status, CancelStatus::Pending);

        // AppState finishes the turn through the normal projection path.
        store
            .project_agent_event(
                session_id,
                "cancel-turn",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Cancelled,
                    error: None,
                },
            )
            .unwrap();
        let snapshot = store.session_state(session_id).unwrap().unwrap();
        assert!(snapshot.session.active_turn_id.is_none());
        assert_eq!(snapshot.turns[0].status, TurnStatus::Cancelled);
        assert!(store.claim_turn_dispatch(None).unwrap().is_none());
    }

    #[test]
    fn cancel_stays_rejected_after_the_turn_reached_codex() {
        let store = test_store();
        let session_id = "session-post-handoff-cancel";
        store.ensure_session(&session(session_id)).unwrap();
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "cancel-command".into(),
            turn_id: "cancel-turn".into(),
            user_message_id: "cancel-message".into(),
            content: "running".into(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        store
            .create_dispatchable_turn_with_uploads(session_id, &command, None, None)
            .unwrap();
        assert!(
            store
                .claim_turn_dispatch(Some("cancel-turn"))
                .unwrap()
                .is_some()
        );
        store
            .record_codex_handoff("cancel-turn", "thread", Some("cancel-message"))
            .unwrap();

        let (receipt, dispatched, finalize) = store
            .accept_cancel(session_id, "cancel-turn", "cancel-2", false)
            .unwrap();
        assert_eq!(receipt.status, CancelStatus::Rejected);
        assert!(!dispatched);
        assert!(!finalize);
    }

    fn session(id: &str) -> SessionSummary {
        SessionSummary {
            id: id.to_string(),
            project_id: "project".to_string(),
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
        }
    }

    #[test]
    fn first_work_enters_global_and_project_history_only_after_acceptance() {
        let store = test_store();
        let id = "first-work-test";
        store.ensure_session(&session(id)).unwrap();
        store.ensure_session(&session("legacy")).unwrap();
        let assert_count = |expected| {
            for project in [None, Some("project")] {
                let sessions = store.list_sessions(project).unwrap();
                assert!(sessions.iter().any(|item| item.id == "legacy"));
                assert_eq!(
                    sessions.iter().filter(|item| item.id == id).count(),
                    expected
                );
            }
        };
        assert_count(0);
        let mut command = CreateTurnCommand {
            body_parts: None,
            command_id: "first-command".into(),
            turn_id: "first-turn".into(),
            user_message_id: "first-message".into(),
            content: String::new(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        assert!(store.create_turn(id, &command).is_err());
        assert_count(0);
        command.content = "inspect the project".into();
        assert!(store.create_turn(id, &command).unwrap().created);
        assert!(!store.create_turn(id, &command).unwrap().created);
        assert_count(1);
    }

    #[test]
    fn create_turn_is_durable_and_idempotent() {
        let store = test_store();
        store.ensure_session(&session("session-1")).unwrap();
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "command-1".to_string(),
            turn_id: "turn-1".to_string(),
            user_message_id: "user-1".to_string(),
            content: "hello".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        let first = store.create_turn("session-1", &command).unwrap();
        let duplicate = store.create_turn("session-1", &command).unwrap();
        assert!(first.created);
        assert!(!duplicate.created);
        assert_eq!(first.turn.id, duplicate.turn.id);
        assert_eq!(first.cursor, duplicate.cursor);
        let state = store.session_state("session-1").unwrap().unwrap();
        assert_eq!(state.turns.len(), 1);
        assert_eq!(state.turns[0].user_message.state, EntityState::Pending);
        assert_eq!(state.cursor, 2);

        store
            .project_agent_event(
                "session-1",
                "turn-1",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Failed,
                    error: Some("provider unavailable".to_string()),
                },
            )
            .unwrap();
        let failed = store.session_state("session-1").unwrap().unwrap();
        assert_eq!(failed.turns[0].user_message.state, EntityState::Failed);

        let mut conflicting = command.clone();
        conflicting.content = "different".to_string();
        assert!(matches!(
            store.create_turn("session-1", &conflicting),
            Err(super::DomainStoreError::Conflict(_))
        ));
    }

    #[test]
    fn active_turn_lookup_is_independent_of_archived_transcripts() {
        let store = test_store();
        let mut summary = store.ensure_session(&session("long-session")).unwrap();
        assert_eq!(store.active_turn_id(&summary.id).unwrap(), None);
        summary.active_turn_id = Some("current-turn".into());
        {
            let connection = store.connection.lock().unwrap();
            super::write_session(&connection, &summary).unwrap();
            // A sentinel makes accidental deserialization of history fail deterministically.
            connection
                .execute(
                    "INSERT INTO domain_turns VALUES ('archived', ?1, 1, 1, 'unreadable', 'past')",
                    [&summary.id],
                )
                .unwrap();
        }
        assert_eq!(
            store.active_turn_id(&summary.id).unwrap(),
            summary.active_turn_id
        );
        assert_eq!(store.active_turn_id("unknown").unwrap(), None);
    }

    #[test]
    fn concurrent_turn_creation_accepts_exactly_one_active_turn() {
        let store = Arc::new(test_store());
        store
            .ensure_session(&session("session-concurrent"))
            .unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let handles = (0..2)
            .map(|index| {
                let store = Arc::clone(&store);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let command = CreateTurnCommand {
                        body_parts: None,
                        command_id: format!("command-{index}"),
                        turn_id: format!("turn-{index}"),
                        user_message_id: format!("user-{index}"),
                        content: format!("message {index}"),
                        attachments: Vec::new(),
                        input_mode: InputMode::Text,
                        system_prompt: None,
                        expected_session_version: None,
                        provider_id: None,
                        reasoning_effort: None,
                        model: None,
                    };
                    barrier.wait();
                    store.create_turn("session-concurrent", &command)
                })
            })
            .collect::<Vec<_>>();
        barrier.wait();
        let results = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();

        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(super::DomainStoreError::Conflict(_))))
                .count(),
            1
        );
        let state = store.session_state("session-concurrent").unwrap().unwrap();
        assert_eq!(state.turns.len(), 1);
        assert!(state.session.active_turn_id.is_some());
    }

    #[test]
    fn attachment_only_turn_is_persisted_and_idempotent() {
        let store = test_store();
        store
            .ensure_session(&session("session-attachment"))
            .unwrap();
        let attachment = Attachment {
            attachment_id: None,
            label: None,
            id: "attachment-1".to_string(),
            kind: "image".to_string(),
            file_name: "screen.png".to_string(),
            content_type: "image/png".to_string(),
            size_bytes: 42,
            url: "http://127.0.0.1/uploads/screen.png".to_string(),
            provider_reference: Some("provider-image-1".to_string()),
        };
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "attachment-command".to_string(),
            turn_id: "attachment-turn".to_string(),
            user_message_id: "attachment-user".to_string(),
            content: String::new(),
            attachments: vec![attachment.clone()],
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };

        let first = store.create_turn("session-attachment", &command).unwrap();
        let duplicate = store.create_turn("session-attachment", &command).unwrap();
        assert!(first.created);
        assert!(!duplicate.created);
        let state = store.session_state("session-attachment").unwrap().unwrap();
        assert_eq!(state.turns.len(), 1);
        assert_eq!(state.turns[0].user_message.content, "");
        assert_eq!(state.turns[0].user_message.attachments.len(), 1);
        let stored = &state.turns[0].user_message.attachments[0];
        assert_eq!(stored.id, attachment.id);
        assert_eq!(stored.url, attachment.url);
        assert_eq!(stored.provider_reference, attachment.provider_reference);
    }

    #[test]
    fn retry_reuses_original_input_and_creates_one_successor_per_failure() {
        let store = test_store();
        store.ensure_session(&session("retry")).unwrap();
        let original: CreateTurnCommand = serde_json::from_value(json!({
            "command_id": "send-original",
            "turn_id": "failed-turn",
            "user_message_id": "original-user",
            "content": "run verification",
            "system_prompt": "original instructions",
            "input_mode": "text"
        }))
        .unwrap();
        store
            .create_dispatchable_turn("retry", &original, None)
            .unwrap();
        assert!(store.claim_turn_dispatch(None).unwrap().is_some());
        assert!(
            store
                .retry_failed_turn("retry", "too-early", "failed-turn", None)
                .is_err()
        );
        store
            .project_agent_event(
                "retry",
                "failed-turn",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Failed,
                    error: Some("runner unavailable".into()),
                },
            )
            .unwrap();

        let first = store
            .retry_failed_turn("retry", "retry-one", "failed-turn", None)
            .unwrap();
        let second = store
            .retry_failed_turn("retry", "retry-two", "failed-turn", None)
            .unwrap();
        assert!(first.created);
        assert!(!second.created);
        assert_eq!(first.turn.id, second.turn.id);
        assert_eq!(first.turn.retry_of.as_deref(), Some("failed-turn"));
        assert_eq!(
            first.turn.reply_to_message_id.as_deref(),
            Some("original-user")
        );
        let snapshot = store.session_state("retry").unwrap().unwrap();
        assert_eq!(snapshot.turns.len(), 2);
        assert_eq!(
            snapshot.turns[0].terminal_error.as_deref(),
            Some("runner unavailable")
        );
        let (_, dispatch) = store.claim_turn_dispatch(None).unwrap().unwrap();
        assert_eq!(dispatch.command.content, "run verification");
        assert_eq!(
            dispatch.command.system_prompt.as_deref(),
            Some("original instructions")
        );
        assert!(store.claim_turn_dispatch(None).unwrap().is_none());
    }

    #[test]
    fn queue_and_withdraw_are_durable_and_promotion_is_fifo() {
        let store = test_store();
        store.ensure_session(&session("fifo")).unwrap();
        let command = |id: &str| -> CreateTurnCommand {
            serde_json::from_value(json!({
                "command_id": id,
                "turn_id": format!("turn-{id}"),
                "user_message_id": format!("message-{id}"),
                "content": id,
                "input_mode": "text"
            }))
            .unwrap()
        };
        let active = command("active");
        store.create_turn("fifo", &active).unwrap();
        let first = command("first");
        let second = command("second");
        let first_receipt = store.queue_turn("fifo", &first, None).unwrap();
        store.queue_turn("fifo", &second, None).unwrap();
        let duplicate = store.queue_turn("fifo", &first, None).unwrap();
        assert_eq!(duplicate.cursor, first_receipt.cursor);
        assert!(!store.promote_next_queued_turn().unwrap());
        assert_eq!(
            store.session_state("fifo").unwrap().unwrap().queued.len(),
            2
        );

        let withdrawn = store
            .withdraw_queued_turn("fifo", "withdraw-first", &first.turn_id)
            .unwrap();
        assert_eq!(withdrawn.queued_turn.content, "first");
        assert_eq!(
            store
                .withdraw_queued_turn("fifo", "withdraw-first", &first.turn_id)
                .unwrap()
                .cursor,
            withdrawn.cursor
        );
        store
            .project_agent_event(
                "fifo",
                &active.turn_id,
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                },
            )
            .unwrap();
        assert!(store.promote_next_queued_turn().unwrap());
        assert!(!store.promote_next_queued_turn().unwrap());
        let claimed = store
            .withdraw_queued_turn("fifo", "too-late", &second.turn_id)
            .unwrap();
        assert_eq!(claimed.status, super::QueueCommandStatus::Claimed);
        let current = claimed.current_turn.unwrap();
        assert_eq!(current.id, second.turn_id);
        assert_eq!(current.status, TurnStatus::Accepted);
        assert_eq!(
            store
                .session_command_result("fifo", "too-late")
                .unwrap()
                .unwrap()["status"],
            "claimed"
        );
        let replay = store
            .withdraw_queued_turn("fifo", "too-late", &second.turn_id)
            .unwrap();
        assert_eq!(replay.cursor, claimed.cursor);
        assert_eq!(replay.current_turn.unwrap().id, second.turn_id);
        let state = store.session_state("fifo").unwrap().unwrap();
        assert!(state.queued.is_empty());
        assert_eq!(state.turns[1].user_message.id, second.user_message_id);
        assert_eq!(
            store
                .claim_turn_dispatch(None)
                .unwrap()
                .unwrap()
                .1
                .command
                .turn_id,
            second.turn_id
        );
        assert!(store.claim_turn_dispatch(None).unwrap().is_none());
    }

    #[test]
    fn restart_preserves_unclaimed_dispatch_but_does_not_replay_a_claimed_job() {
        use crate::execution_health::ExecutionPhase;

        let path = std::env::temp_dir().join(format!("omni-dispatch-{}.sqlite3", Uuid::new_v4()));
        let command: CreateTurnCommand = serde_json::from_value(json!({
            "command_id": "accepted-command",
            "turn_id": "accepted-turn",
            "user_message_id": "accepted-input",
            "content": "check output",
            "system_prompt": "instructions",
            "input_mode": "text"
        }))
        .unwrap();
        {
            let store = SessionDomainStore::open(&path).unwrap();
            store.ensure_session(&session("dispatch")).unwrap();
            let result = store
                .create_dispatchable_turn("dispatch", &command, Some("zh-CN".into()))
                .unwrap();
            assert!(result.created);
        }
        {
            let store = SessionDomainStore::open(&path).unwrap();
            assert!(store.interrupt_active_turns().unwrap().is_empty());
            let (session_id, job) = store.claim_turn_dispatch(None).unwrap().unwrap();
            assert_eq!(session_id, "dispatch");
            assert_eq!(job.approval_language.as_deref(), Some("zh-CN"));
            assert_eq!(job.command.system_prompt.as_deref(), Some("instructions"));
            assert!(
                !store
                    .create_dispatchable_turn("dispatch", &command, None)
                    .unwrap()
                    .created
            );
            let receipt = store
                .session_command_result("dispatch", &command.command_id)
                .unwrap()
                .unwrap();
            assert_eq!(receipt["turn"]["id"], command.turn_id);
            assert!(
                store
                    .session_command_result("another-session", &command.command_id)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim_turn_dispatch(Some(&command.turn_id))
                    .unwrap()
                    .is_none()
            );
            store
                .record_codex_handoff(&command.turn_id, "native-thread", Some("accepted-input"))
                .unwrap();
        }
        let store = SessionDomainStore::open(&path).unwrap();
        let next = serde_json::from_value(json!({
            "command_id":"later", "turn_id":"next", "user_message_id":"next-user",
            "content":"next task", "input_mode":"text"
        }))
        .unwrap();
        store.queue_turn("dispatch", &next, None).unwrap();
        assert!(store.interrupt_active_turns().unwrap().is_empty());
        let snapshot = store.session_state("dispatch").unwrap().unwrap();
        assert_eq!(
            snapshot.session.active_turn_id.as_deref(),
            Some("accepted-turn")
        );
        assert_eq!(snapshot.turns[0].status, TurnStatus::Accepted);
        assert_eq!(
            snapshot.turns[0].execution.as_ref().unwrap().phase,
            ExecutionPhase::Unconfirmed
        );
        assert!(!store.promote_next_queued_turn().unwrap());
        assert_eq!(snapshot.queued.len(), 1);
        assert!(store.claim_turn_dispatch(None).unwrap().is_none());
        drop(store);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn archived_codex_outcome_completes_the_matching_turn_and_unblocks_its_queue() {
        let path = std::env::temp_dir().join(format!("omni-reconcile-{}.sqlite3", Uuid::new_v4()));
        let store = SessionDomainStore::open(&path).unwrap();
        store.ensure_session(&session("restore")).unwrap();
        let start = |id: &str| {
            serde_json::from_value::<CreateTurnCommand>(json!({
            "command_id": id, "turn_id": format!("turn-{id}"), "user_message_id": format!("message-{id}"),
            "content":"inspect", "input_mode":"text",
        })).unwrap()
        };
        store
            .create_dispatchable_turn("restore", &start("first"), None)
            .unwrap();
        store
            .claim_turn_dispatch(Some("turn-first"))
            .unwrap()
            .unwrap();
        store.queue_turn("restore", &start("next"), None).unwrap();
        store
            .bind_native_turn("restore", "turn-first", "native-thread", "native-first")
            .unwrap();
        store
            .project_agent_event(
                "restore",
                "turn-first",
                AgentProjection::AssistantMessage {
                    message_id: "partial".into(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Running,
                    content: "partial".into(),
                },
            )
            .unwrap();
        drop(store);
        let store = SessionDomainStore::open(&path).unwrap();
        store.interrupt_active_turns().unwrap();
        assert!(!store.promote_next_queued_turn().unwrap());
        let pending = store.unconfirmed_native_turns(None).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].session_id, "restore");
        assert_eq!(pending[0].native_turn_id.as_deref(), Some("native-first"));
        store
            .project_agent_event(
                "restore",
                "turn-first",
                AgentProjection::RecoveredCodexOutcome {
                    status: TurnStatus::Completed,
                    final_text: Some("partial reply with the complete tail".into()),
                    error: None,
                },
            )
            .unwrap();
        let snapshot = store.session_state("restore").unwrap().unwrap();
        assert_eq!(snapshot.turns[0].status, TurnStatus::Completed);
        assert!(snapshot.turns[0].output_incomplete);
        assert_eq!(
            snapshot.turns[0].final_assistant_message_id.as_deref(),
            Some("partial")
        );
        assert_eq!(snapshot.turns[0].segments.len(), 1);
        assert_eq!(
            snapshot.turns[0].segments[0]
                .message
                .as_ref()
                .unwrap()
                .content,
            "partial reply with the complete tail"
        );
        assert!(store.promote_next_queued_turn().unwrap());
        assert_eq!(
            store.active_turn_id("restore").unwrap().as_deref(),
            Some("turn-next")
        );
    }

    #[test]
    fn codex_restart_reclaims_before_handoff_and_waits_after_it() {
        let store = test_store();
        store.ensure_session(&session("handoff")).unwrap();
        let command = serde_json::from_value::<CreateTurnCommand>(json!({
            "command_id":"send", "turn_id":"turn", "user_message_id":"user-message",
            "content":"inspect", "input_mode":"text",
        }))
        .unwrap();
        store
            .create_dispatchable_turn("handoff", &command, None)
            .unwrap();
        // Older databases have no handoff row for work saved before upgrade.
        store
            .connection
            .lock()
            .unwrap()
            .execute(
                "DELETE FROM domain_codex_handoffs WHERE turn_id = 'turn'",
                [],
            )
            .unwrap();
        assert!(store.claim_turn_dispatch(Some("turn")).unwrap().is_some());
        store.interrupt_active_turns().unwrap();
        assert!(store.claim_turn_dispatch(Some("turn")).unwrap().is_some());
        assert!(store.unconfirmed_native_turns(None).unwrap().is_empty());

        store
            .record_codex_handoff("turn", "native-thread", Some("user-message"))
            .unwrap();
        assert!(
            store
                .record_codex_handoff("turn", "other-thread", Some("replacement"))
                .is_err()
        );
        store.interrupt_active_turns().unwrap();
        assert!(store.claim_turn_dispatch(Some("turn")).unwrap().is_none());
        let handoffs = store.unconfirmed_native_turns(Some("handoff")).unwrap();
        assert_eq!(handoffs.len(), 1);
        assert_eq!(handoffs[0].thread_id, "native-thread");
        assert_eq!(handoffs[0].native_turn_id, None);
        assert_eq!(
            handoffs[0].client_message_id.as_deref(),
            Some("user-message")
        );
        assert!(!store.defer_codex_dispatch("handoff", "turn").unwrap());
    }

    #[test]
    fn opencode_restart_reclaims_only_the_job_proven_unsent() {
        let store = test_store();
        let mut summary = session("opencode");
        summary.agent = crate::models::AgentKind::OpenCode;
        store.ensure_session(&summary).unwrap();
        let command: CreateTurnCommand = serde_json::from_value(json!({
            "command_id": "send", "turn_id": "turn", "user_message_id": "user",
            "content": "inspect", "input_mode": "text",
        }))
        .unwrap();
        store
            .create_dispatchable_turn("opencode", &command, None)
            .unwrap();
        store.claim_turn_dispatch(Some("turn")).unwrap().unwrap();
        store.interrupt_active_turns().unwrap();
        store.claim_turn_dispatch(Some("turn")).unwrap().unwrap();
        assert!(store.unconfirmed_opencode_turns(None).unwrap().is_empty());

        let database = std::path::Path::new("/native/opencode.db");
        store
            .record_opencode_handoff("opencode", "turn", "native", "input", "reply", database)
            .unwrap();
        assert!(
            store
                .record_opencode_handoff("opencode", "turn", "other", "other", "reply", database)
                .is_err()
        );
        store.interrupt_active_turns().unwrap();
        assert!(store.claim_turn_dispatch(Some("turn")).unwrap().is_none());
        let candidates = store.unconfirmed_opencode_turns(Some("opencode")).unwrap();
        assert_eq!(candidates.len(), 1);
        let candidate = &candidates[0];
        assert_eq!(candidate.input_id, "input");
        assert_eq!(candidate.database_path, database);

        // An already-claimed record from before the OpenCode handoff migration
        // has no evidence that the prompt was unsent.
        store
            .connection
            .lock()
            .unwrap()
            .execute("DELETE FROM domain_opencode_handoffs", [])
            .unwrap();
        store.interrupt_active_turns().unwrap();
        assert!(store.claim_turn_dispatch(Some("turn")).unwrap().is_none());
        assert_eq!(
            store.active_turn_id("opencode").unwrap().as_deref(),
            Some("turn")
        );
    }

    #[test]
    fn native_writer_conflict_holds_the_original_dispatch_until_release() {
        let store = test_store();
        store.ensure_session(&session("race")).unwrap();
        let command = serde_json::from_value::<CreateTurnCommand>(json!({
            "command_id":"send", "turn_id":"turn", "user_message_id":"user-message",
            "content":"inspect", "input_mode":"text",
        }))
        .unwrap();
        store
            .create_dispatchable_turn("race", &command, None)
            .unwrap();
        assert!(store.claim_turn_dispatch(None).unwrap().is_some());
        assert!(store.defer_codex_dispatch("race", "turn").unwrap());
        assert!(store.claim_turn_dispatch(None).unwrap().is_none());
        assert_eq!(store.codex_terminal_checks(None).unwrap(), ["race"]);
        assert_eq!(
            store.active_turn_id("race").unwrap().as_deref(),
            Some("turn")
        );
        store.interrupt_active_turns().unwrap();
        assert!(store.claim_turn_dispatch(None).unwrap().is_none());

        store.set_terminal_busy("race", false).unwrap();
        let (_, dispatch) = store.claim_turn_dispatch(None).unwrap().unwrap();
        assert_eq!(dispatch.command.command_id, "send");
        assert_eq!(dispatch.command.user_message_id, "user-message");
        assert!(store.claim_turn_dispatch(None).unwrap().is_none());
    }

    #[test]
    fn terminal_work_holds_the_queue_until_the_archive_records_its_end() {
        let store = test_store();
        store.ensure_session(&session("native")).unwrap();
        let command: CreateTurnCommand = serde_json::from_value(json!({
            "command_id":"next", "turn_id":"next", "user_message_id":"next-message",
            "input_mode":"text", "content":"check",
        }))
        .unwrap();
        let queued = store.queue_turn("native", &command, None).unwrap();
        store.set_terminal_busy("native", true).unwrap();
        assert_eq!(
            store.queue_turn("native", &command, None).unwrap().cursor,
            queued.cursor
        );
        let pending = CreateTurnCommand {
            command_id: "new".into(),
            turn_id: "new".into(),
            user_message_id: "new-message".into(),
            ..command.clone()
        };
        assert!(matches!(
            store.create_turn("native", &pending),
            Err(super::DomainStoreError::TerminalBusy)
        ));
        assert!(matches!(
            store.queue_turn("native", &pending, None),
            Err(super::DomainStoreError::TerminalBusy)
        ));
        assert!(!store.promote_next_queued_turn().unwrap());
        store.set_terminal_busy("native", false).unwrap();
        assert!(store.promote_next_queued_turn().unwrap());
        assert_eq!(
            store.active_turn_id("native").unwrap().as_deref(),
            Some("next")
        );
    }

    #[test]
    fn finishing_text_and_releasing_the_slot_share_one_commit() {
        let store = test_store();
        store.ensure_session(&session("terminal-commit")).unwrap();
        let command = |id: &str| {
            serde_json::from_value::<CreateTurnCommand>(json!({
                "command_id": id, "turn_id": id, "user_message_id": format!("user-{id}"),
                "input_mode": "text", "content": "inspect",
            }))
            .unwrap()
        };
        store
            .create_dispatchable_turn("terminal-commit", &command("first"), None)
            .unwrap();
        store.claim_turn_dispatch(Some("first")).unwrap().unwrap();
        store
            .queue_turn("terminal-commit", &command("second"), None)
            .unwrap();
        let before = store.session_state("terminal-commit").unwrap().unwrap();
        store
            .connection
            .lock()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_terminal_commit BEFORE UPDATE ON domain_turns
            WHEN NEW.id = 'first' AND json_extract(NEW.state_json, '$.status') = 'completed'
            BEGIN SELECT RAISE(ABORT, 'simulated disk write failure'); END;",
            )
            .unwrap();
        let completion = || AgentProjection::FinalReply {
            message_id: "final".into(),
            content: "complete output".into(),
            activities: Vec::new(),
        };
        assert!(
            store
                .project_agent_event("terminal-commit", "first", completion())
                .is_err()
        );
        let after = store.session_state("terminal-commit").unwrap().unwrap();
        assert_eq!(after.cursor, before.cursor);
        assert_eq!(after.ag_ui_cursor, before.ag_ui_cursor);
        assert!(after.turns[0].segments.is_empty());
        assert_eq!(after.session.active_turn_id.as_deref(), Some("first"));
        assert!(!store.promote_next_queued_turn().unwrap());

        store
            .connection
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_terminal_commit")
            .unwrap();
        store
            .project_agent_event("terminal-commit", "first", completion())
            .unwrap();
        let completed = store.session_state("terminal-commit").unwrap().unwrap();
        assert_eq!(completed.turns[0].status, TurnStatus::Completed);
        assert_eq!(
            completed.turns[0].final_assistant_message_id.as_deref(),
            Some("final")
        );
        assert_eq!(
            completed.turns[0].segments[0]
                .message
                .as_ref()
                .unwrap()
                .content,
            "complete output"
        );
        assert!(store.promote_next_queued_turn().unwrap());
        assert!(
            store
                .claim_ready_turn_dispatch(Some("second"), &["terminal-commit"])
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .claim_ready_turn_dispatch(Some("second"), &[])
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn structured_attachment_round_trips_and_preserves_prompt_order() {
        let store = test_store();
        store.ensure_session(&session("structured")).unwrap();
        let mut command: CreateTurnCommand = serde_json::from_value(json!({
            "command_id": "command",
            "turn_id": "turn",
            "user_message_id": "message",
            "content": "对照 [Image1] 检查 [File1]",
            "input_mode": "text",
            "attachments": [
                {"id":"upload-file","attachment_id":"file","label":"File1","kind":"file",
                 "file_name":"spec.pdf","content_type":"application/pdf","size_bytes":12,"url":"/tmp/spec.pdf"},
                {"id":"upload-image","attachment_id":"screen","label":"Image1","kind":"image",
                 "file_name":"sample.png","content_type":"image/png","size_bytes":42,"url":"/tmp/sample.png"}
            ],
            "body_parts": [
                {"type":"text","text":"对照 "},
                {"type":"attachment","attachment_id":"screen"},
                {"type":"text","text":" 检查 "},
                {"type":"attachment","attachment_id":"file"}
            ]
        })).unwrap();

        let parts = command.body_parts.clone().unwrap();
        command.body_parts.as_mut().unwrap().pop();
        assert!(matches!(
            store.create_turn("structured", &command),
            Err(super::DomainStoreError::Invalid(_))
        ));
        assert!(
            store
                .session_state("structured")
                .unwrap()
                .unwrap()
                .turns
                .is_empty()
        );

        command.body_parts = Some(parts.clone());
        let created = store.create_turn("structured", &command).unwrap();
        assert!(created.created);
        assert!(!store.create_turn("structured", &command).unwrap().created);
        let snapshot = store.session_state("structured").unwrap().unwrap();
        let message = &snapshot.turns[0].user_message;
        assert_eq!(message.body_parts.as_ref(), Some(&parts));
        assert_eq!(
            message.provider_content(),
            "对照 ![Image1](/tmp/sample.png) 检查 [File1](/tmp/spec.pdf)"
        );

        command.body_parts.as_mut().unwrap().swap(1, 3);
        assert!(matches!(
            store.create_turn("structured", &command),
            Err(super::DomainStoreError::Conflict(_))
        ));
    }

    #[test]
    fn create_turn_rejects_empty_input_and_stale_session_version() {
        let store = test_store();
        store
            .ensure_session(&session("session-validation"))
            .unwrap();
        let mut command = CreateTurnCommand {
            body_parts: None,
            command_id: "validation-command".to_string(),
            turn_id: "validation-turn".to_string(),
            user_message_id: "validation-user".to_string(),
            content: "   ".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        assert!(matches!(
            store.create_turn("session-validation", &command),
            Err(super::DomainStoreError::Invalid(message))
                if message.contains("content or attachments")
        ));

        command.content = "valid".to_string();
        command.expected_session_version = Some(999);
        assert!(matches!(
            store.create_turn("session-validation", &command),
            Err(super::DomainStoreError::Conflict(message))
                if message.contains("version mismatch")
        ));
        let state = store.session_state("session-validation").unwrap().unwrap();
        assert!(state.turns.is_empty());
        assert!(state.session.active_turn_id.is_none());
    }

    #[test]
    fn batch_summary_sync_preserves_turns_and_only_emits_changed_sessions() {
        let store = test_store();
        let existing = session("batch-existing");
        let unchanged = session("batch-unchanged");
        store.ensure_session(&existing).unwrap();
        store.ensure_session(&unchanged).unwrap();
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "batch-command".to_string(),
            turn_id: "batch-turn".to_string(),
            user_message_id: "batch-user".to_string(),
            content: "keep running".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        store.create_turn(&existing.id, &command).unwrap();
        let before = store.session_state(&existing.id).unwrap().unwrap();
        let unchanged_cursor = store.session_state(&unchanged.id).unwrap().unwrap().cursor;
        let mut updated = existing.clone();
        updated.title = "Updated title".to_string();
        updated.brief_reply_mode = true;
        let added = session("batch-added");
        let summaries = [updated, unchanged.clone(), added.clone()];
        let mut receiver = store.subscribe();
        store.sync_session_summaries(&summaries).unwrap();

        let after = store.session_state(&existing.id).unwrap().unwrap();
        assert_eq!(after.session.title, "Updated title");
        assert!(after.session.config.brief_reply_mode);
        assert_eq!(after.session.active_turn_id, before.session.active_turn_id);
        assert_eq!(after.turns[0].id, before.turns[0].id);
        assert_eq!(after.turns[0].status, before.turns[0].status);
        assert_eq!(
            store.session_state(&unchanged.id).unwrap().unwrap().cursor,
            unchanged_cursor
        );
        assert!(store.session_state(&added.id).unwrap().is_some());
        assert_eq!(
            receiver.try_recv().unwrap().event_type,
            "session.metadata_changed"
        );
        assert_eq!(receiver.try_recv().unwrap().event_type, "session.created");
        assert!(receiver.try_recv().is_err());

        store.sync_session_summaries(&summaries).unwrap();
        assert!(receiver.try_recv().is_err());
        assert_eq!(
            store.session_state(&existing.id).unwrap().unwrap().cursor,
            after.cursor
        );
    }

    #[test]
    fn lists_domain_sessions_by_project_in_updated_order() {
        let store = test_store();
        let mut first = session("session-list-1");
        first.project_id = "project-a".to_string();
        first.updated_at = Utc::now() - chrono::TimeDelta::seconds(1);
        let mut second = session("session-list-2");
        second.project_id = "project-a".to_string();
        second.updated_at = Utc::now();
        let mut other = session("session-list-3");
        other.project_id = "project-b".to_string();
        store.ensure_session(&first).unwrap();
        store.ensure_session(&second).unwrap();
        store.ensure_session(&other).unwrap();

        let project_sessions = store.list_sessions(Some("project-a")).unwrap();
        assert_eq!(project_sessions.len(), 2);
        assert_eq!(project_sessions[0].id, "session-list-2");
        assert_eq!(project_sessions[1].id, "session-list-1");
        assert_eq!(store.list_sessions(None).unwrap().len(), 3);
    }

    #[test]
    fn importing_history_keeps_the_latest_message_timestamp() {
        let store = test_store();
        let mut session = session("session-history-time");
        let first_message_at = Utc::now() - chrono::TimeDelta::days(2);
        let latest_message_at = first_message_at + chrono::TimeDelta::minutes(5);
        session.updated_at = first_message_at;
        store.ensure_session(&session).unwrap();
        store
            .import_message_history(
                &session.id,
                &[
                    ChatMessage {
                        assistant_phase: None,
                        id: "user".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "question".to_string(),
                        created_at: first_message_at,
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "assistant".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "answer".to_string(),
                        created_at: latest_message_at,
                    },
                ],
            )
            .unwrap();

        let state = store.session_state(&session.id).unwrap().unwrap();
        assert_eq!(state.session.updated_at, latest_message_at);
    }

    #[test]
    fn reimports_legacy_history_when_adjacent_duplicate_user_turns_exist() {
        let store = test_store();
        let session = session("session-reimport");
        let now = Utc::now();
        store.ensure_session(&session).unwrap();
        store
            .import_message_history(
                &session.id,
                &[
                    ChatMessage {
                        assistant_phase: None,
                        id: "local-user".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "继续".to_string(),
                        created_at: now,
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "remote-user".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "继续".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(2),
                    },
                ],
            )
            .unwrap();
        assert_eq!(
            store
                .session_state(&session.id)
                .unwrap()
                .unwrap()
                .turns
                .len(),
            2
        );

        store
            .import_message_history(
                &session.id,
                &[
                    ChatMessage {
                        assistant_phase: None,
                        id: "local-user".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "继续".to_string(),
                        created_at: now,
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "assistant".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "已继续".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(3),
                    },
                ],
            )
            .unwrap();

        let state = store.session_state(&session.id).unwrap().unwrap();
        assert_eq!(state.turns.len(), 1);
        assert_eq!(state.turns[0].user_message.id, "local-user");
        assert_eq!(state.turns[0].segments.len(), 1);
        assert_eq!(
            state.turns[0].segments[0].message.as_ref().unwrap().content,
            "已继续"
        );
    }

    #[test]
    fn refreshes_stale_imported_history_with_missing_users() {
        let store = test_store();
        let session = session("session-stale-import");
        let now = Utc::now();
        store.ensure_session(&session).unwrap();
        let old_reply = ChatMessage {
            assistant_phase: None,
            id: "old-assistant".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: "old reply".to_string(),
            created_at: now,
        };
        store
            .import_message_history(&session.id, &[old_reply.clone()])
            .unwrap();
        let old_cursor = store.session_state(&session.id).unwrap().unwrap().cursor;
        let messages = vec![
            ChatMessage {
                assistant_phase: None,
                id: "user-1".to_string(),
                session_id: session.id.clone(),
                role: MessageRole::User,
                content: "first question".to_string(),
                created_at: now - chrono::TimeDelta::seconds(1),
            },
            old_reply,
            ChatMessage {
                assistant_phase: None,
                id: "user-2".to_string(),
                session_id: session.id.clone(),
                role: MessageRole::User,
                content: "follow-up from CLI".to_string(),
                created_at: now + chrono::TimeDelta::minutes(1),
            },
        ];
        store
            .import_message_history(&session.id, &messages)
            .unwrap();

        let refreshed = store.session_state(&session.id).unwrap().unwrap();
        assert_eq!(refreshed.turns.len(), 2);
        assert_eq!(refreshed.turns[0].user_message.content, "first question");
        assert_eq!(
            refreshed.turns[1].user_message.content,
            "follow-up from CLI"
        );
        assert!(refreshed.cursor > old_cursor);
        let events = store.events_after(&session.id, old_cursor, 10).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "stream.reset_required");

        store
            .import_message_history(&session.id, &messages)
            .unwrap();
        let unchanged = store.session_state(&session.id).unwrap().unwrap();
        assert_eq!(unchanged.cursor, refreshed.cursor);
        assert_eq!(unchanged.turns[0].id, refreshed.turns[0].id);
    }

    #[test]
    fn refreshes_completed_assistant_history_without_replacing_turn_metadata() {
        let store = test_store();
        let session = session("session-completed-history");
        let now = Utc::now();
        store.ensure_session(&session).unwrap();
        let user = ChatMessage {
            assistant_phase: None,
            id: "user".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::User,
            content: "inspect it".to_string(),
            created_at: now,
        };
        let final_reply = ChatMessage {
            assistant_phase: None,
            id: "final".to_string(),
            session_id: session.id.clone(),
            role: MessageRole::Assistant,
            content: "Inspection complete.".to_string(),
            created_at: now + chrono::TimeDelta::seconds(3),
        };
        store
            .import_message_history(&session.id, &[user.clone(), final_reply.clone()])
            .unwrap();

        let cursor_before_refresh = store.session_state(&session.id).unwrap().unwrap().cursor;
        store
            .refresh_completed_assistant_history(
                &session.id,
                &[
                    user,
                    ChatMessage {
                        assistant_phase: None,
                        id: "commentary-1".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "I will inspect it.".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(1),
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "commentary-2".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "I found the relevant files.".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(2),
                    },
                    final_reply,
                ],
            )
            .unwrap();

        let state = store.session_state(&session.id).unwrap().unwrap();
        let assistant_contents = state.turns[0]
            .segments
            .iter()
            .filter_map(|segment| segment.message.as_ref())
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            assistant_contents,
            [
                "I will inspect it.",
                "I found the relevant files.",
                "Inspection complete."
            ]
        );
        assert!(state.cursor > cursor_before_refresh);
        let refresh_events = store
            .events_after(&session.id, cursor_before_refresh, 10)
            .unwrap();
        assert_eq!(refresh_events.len(), 1);
        assert_eq!(refresh_events[0].event_type, "stream.reset_required");
    }

    #[test]
    fn refreshing_assistant_history_skips_ambiguous_fallback_turn_matches() {
        let store = test_store();
        let session = session("session-history-ambiguous-match");
        let now = Utc::now();
        store.ensure_session(&session).unwrap();
        store
            .import_message_history(
                &session.id,
                &[
                    ChatMessage {
                        assistant_phase: None,
                        id: "live-user-1".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "continue".to_string(),
                        created_at: now,
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "live-assistant-1".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "first reply".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(1),
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "live-user-2".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "continue".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(2),
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "live-assistant-2".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "second reply".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(3),
                    },
                ],
            )
            .unwrap();

        store
            .refresh_completed_assistant_history(
                &session.id,
                &[
                    ChatMessage {
                        assistant_phase: None,
                        id: "archive-user".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "continue".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(1),
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "archive-assistant".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "replacement that must not be applied".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(4),
                    },
                ],
            )
            .unwrap();

        let state = store.session_state(&session.id).unwrap().unwrap();
        let replies = state
            .turns
            .iter()
            .map(|turn| {
                turn.segments
                    .iter()
                    .filter_map(|segment| segment.message.as_ref())
                    .map(|message| message.content.as_str())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(replies, vec![vec!["first reply"], vec!["second reply"]]);
    }

    #[test]
    fn refreshing_assistant_history_preserves_attachments_activities_and_artifacts() {
        let store = test_store();
        let session = session("session-history-metadata");
        let now = Utc::now();
        store.ensure_session(&session).unwrap();
        store
            .create_turn(
                &session.id,
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "command".to_string(),
                    turn_id: "turn".to_string(),
                    user_message_id: "user".to_string(),
                    content: "inspect it".to_string(),
                    attachments: vec![Attachment {
                        attachment_id: None,
                        label: None,
                        id: "attachment".to_string(),
                        kind: "image".to_string(),
                        file_name: "screen.png".to_string(),
                        content_type: "image/png".to_string(),
                        size_bytes: 1,
                        url: "http://localhost/screen.png".to_string(),
                        provider_reference: None,
                    }],
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                &session.id,
                "turn",
                AgentProjection::Activity {
                    activity_id: "tool".to_string(),
                    kind: crate::session_domain::ActivityKind::ToolCall,
                    state: EntityState::Completed,
                    title: "Read screen.png".to_string(),
                    primary: None,
                    secondary: Vec::new(),
                    payload: json!({"tool": "read"}),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                &session.id,
                "turn",
                AgentProjection::Artifact {
                    artifact_id: "diff".to_string(),
                    kind: crate::session_domain::ArtifactKind::TurnCumulativeDiff,
                    state: EntityState::Completed,
                    source_activity_id: Some("tool".to_string()),
                    payload: json!({"files": ["screen.png"]}),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                &session.id,
                "turn",
                AgentProjection::AssistantMessage {
                    message_id: "live-final".to_string(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Completed,
                    content: "Inspection complete.".to_string(),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                &session.id,
                "turn",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                },
            )
            .unwrap();
        let cursor_before_refresh = store.session_state(&session.id).unwrap().unwrap().cursor;

        store
            .refresh_completed_assistant_history(
                &session.id,
                &[
                    ChatMessage {
                        assistant_phase: None,
                        id: "user".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::User,
                        content: "inspect it".to_string(),
                        created_at: now,
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "commentary".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "I will inspect it.".to_string(),
                        created_at: now,
                    },
                    ChatMessage {
                        assistant_phase: None,
                        id: "final".to_string(),
                        session_id: session.id.clone(),
                        role: MessageRole::Assistant,
                        content: "Inspection complete.".to_string(),
                        created_at: now + chrono::TimeDelta::seconds(1),
                    },
                ],
            )
            .unwrap();

        let state = store.session_state(&session.id).unwrap().unwrap();
        let turn = &state.turns[0];
        assert_eq!(turn.user_message.attachments.len(), 1);
        let order = turn
            .segments
            .iter()
            .map(|segment| segment.kind)
            .collect::<Vec<_>>();
        assert_eq!(
            order,
            [
                SegmentKind::AssistantMessage,
                SegmentKind::Execution,
                SegmentKind::AssistantMessage,
            ]
        );
        assert!(turn.segments.iter().any(|segment| {
            segment
                .activities
                .iter()
                .any(|activity| activity.id == "tool")
        }));
        assert_eq!(turn.artifacts.len(), 1);
        assert!(state.cursor > cursor_before_refresh);
    }

    #[test]
    fn projection_updates_one_assistant_entity_and_completes_turn() {
        let store = test_store();
        store.ensure_session(&session("session-2")).unwrap();
        store
            .create_turn(
                "session-2",
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "command-2".to_string(),
                    turn_id: "turn-2".to_string(),
                    user_message_id: "user-2".to_string(),
                    content: "hello".to_string(),
                    attachments: Vec::new(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .unwrap();
        for content in ["hel", "hello"] {
            store
                .project_agent_event(
                    "session-2",
                    "turn-2",
                    AgentProjection::AssistantMessage {
                        message_id: "assistant-2".to_string(),
                        purpose: MessagePurpose::Final,
                        state: EntityState::Running,
                        content: content.to_string(),
                    },
                )
                .unwrap();
        }
        store
            .project_agent_event(
                "session-2",
                "turn-2",
                AgentProjection::AssistantMessage {
                    message_id: "assistant-2".to_string(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Completed,
                    content: "hello".to_string(),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-2",
                "turn-2",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Completed,
                    error: None,
                },
            )
            .unwrap();
        let state = store.session_state("session-2").unwrap().unwrap();
        assert_eq!(state.turns[0].segments.len(), 1);
        let message = state.turns[0].segments[0].message.as_ref().unwrap();
        assert_eq!(message.content, "hello");
        assert_eq!(message.revision, 3);
        assert_eq!(state.session.active_turn_id, None);
        assert_eq!(state.session.unread_count, 1);
        assert_eq!(state.cursor, 6);
        assert_eq!(
            store.events_after("session-2", 4, 10).unwrap()[0].event_id,
            5
        );
        let events = store.events_after("session-2", 0, 10).unwrap();
        assert_eq!(
            events
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5, 6]
        );
        assert!(events.iter().all(|event| event.payload.is_object()));
    }

    #[test]
    fn restart_interrupts_active_turn_and_allows_another_turn() {
        let store = test_store();
        store.ensure_session(&session("session-restart")).unwrap();
        let mut command = CreateTurnCommand {
            body_parts: None,
            command_id: "command-before-restart".to_string(),
            turn_id: "turn-before-restart".to_string(),
            user_message_id: "user-before-restart".to_string(),
            content: "before restart".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        store.create_turn("session-restart", &command).unwrap();

        assert_eq!(
            store.interrupt_active_turns().unwrap(),
            vec!["session-restart".to_string()]
        );
        let state = store.session_state("session-restart").unwrap().unwrap();
        assert_eq!(state.turns[0].status, TurnStatus::Cancelled);
        assert_eq!(
            state.session.status,
            crate::session_domain::DomainSessionStatus::Interrupted
        );
        assert_eq!(state.session.active_turn_id, None);

        command.command_id = "command-after-restart".to_string();
        command.turn_id = "turn-after-restart".to_string();
        command.user_message_id = "user-after-restart".to_string();
        assert!(store.create_turn("session-restart", &command).is_ok());
    }

    #[test]
    fn late_projection_cannot_mutate_the_next_turn() {
        let store = test_store();
        store.ensure_session(&session("session-late")).unwrap();
        let command = |command_id: &str, turn_id: &str, user_id: &str| CreateTurnCommand {
            body_parts: None,
            command_id: command_id.to_string(),
            turn_id: turn_id.to_string(),
            user_message_id: user_id.to_string(),
            content: "hello".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        store
            .create_turn("session-late", &command("command-1", "turn-1", "user-1"))
            .unwrap();
        store
            .project_agent_event(
                "session-late",
                "turn-1",
                AgentProjection::TurnStatus {
                    status: TurnStatus::Cancelled,
                    error: None,
                },
            )
            .unwrap();
        store
            .create_turn("session-late", &command("command-2", "turn-2", "user-2"))
            .unwrap();

        let error = store
            .project_agent_event(
                "session-late",
                "turn-1",
                AgentProjection::AssistantMessage {
                    message_id: "late-message".to_string(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Completed,
                    content: "late".to_string(),
                },
            )
            .unwrap_err();
        assert!(error.contains("turn mismatch"));
        let state = store.session_state("session-late").unwrap().unwrap();
        assert!(state.turns[1].segments.is_empty());
    }

    #[test]
    fn assistant_updates_never_cross_consumed_user_input() {
        let store = test_store();
        store.ensure_session(&session("input-order")).unwrap();
        let command = serde_json::from_value(json!({
            "command_id":"start", "turn_id":"active", "user_message_id":"original",
            "content":"original request", "input_mode":"text"
        }))
        .unwrap();
        store.create_turn("input-order", &command).unwrap();
        let project_reply = |id: &str, state, content: &str| {
            store
                .project_agent_event(
                    "input-order",
                    "active",
                    AgentProjection::AssistantMessage {
                        message_id: id.into(),
                        purpose: MessagePurpose::Commentary,
                        state,
                        content: content.into(),
                    },
                )
                .unwrap();
        };
        project_reply("original-reply", EntityState::Running, "Working");
        store
            .enqueue_turn_input(
                "input-order",
                "active",
                &SteerTurnCommand {
                    body_parts: None,
                    system_prompt: None,
                    command_id: "append".into(),
                    user_message_id: "follow-up".into(),
                    content: "additional instructions".into(),
                    attachments: vec![],
                },
            )
            .unwrap();
        project_reply("original-reply", EntityState::Running, "Still working");
        store
            .project_agent_event(
                "input-order",
                "active",
                AgentProjection::UserInputState {
                    message_id: "follow-up".into(),
                    state: EntityState::Completed,
                },
            )
            .unwrap();
        project_reply("follow-up-reply", EntityState::Running, "Following up");
        // Completion of the earlier stream can arrive after runtime consumption.
        project_reply(
            "original-reply",
            EntityState::Completed,
            "Original complete",
        );
        let state = store.session_state("input-order").unwrap().unwrap();
        let segments = &state.turns[0].segments;
        assert_eq!(
            segments
                .iter()
                .map(|segment| segment.message.as_ref().unwrap().id.as_str())
                .collect::<Vec<_>>(),
            ["original-reply", "follow-up", "follow-up-reply"]
        );
        assert_eq!(
            segments
                .iter()
                .map(|segment| segment.sequence)
                .collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(
            segments[0].message.as_ref().unwrap().content,
            "Original complete"
        );
    }

    #[test]
    fn execution_between_updates_keeps_one_stable_assistant_entity() {
        use crate::session_domain::ActivityKind;

        let store = test_store();
        store.ensure_session(&session("session-segments")).unwrap();
        store
            .create_turn(
                "session-segments",
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "command-segments".to_string(),
                    turn_id: "turn-segments".to_string(),
                    user_message_id: "user-segments".to_string(),
                    content: "inspect".to_string(),
                    attachments: Vec::new(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-segments",
                "turn-segments",
                AgentProjection::AssistantMessage {
                    message_id: "provider-message".to_string(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Running,
                    content: "I will inspect it.".to_string(),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-segments",
                "turn-segments",
                AgentProjection::Activity {
                    activity_id: "activity".to_string(),
                    kind: ActivityKind::ToolCall,
                    state: EntityState::Running,
                    title: "Inspecting".to_string(),
                    primary: None,
                    secondary: Vec::new(),
                    payload: json!({}),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-segments",
                "turn-segments",
                AgentProjection::Activity {
                    activity_id: "activity-2".to_string(),
                    kind: ActivityKind::ToolResult,
                    state: EntityState::Completed,
                    title: "Inspected".to_string(),
                    primary: None,
                    secondary: Vec::new(),
                    payload: json!({}),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-segments",
                "turn-segments",
                AgentProjection::AssistantMessage {
                    message_id: "provider-message".to_string(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Completed,
                    content: "Inspection complete.".to_string(),
                },
            )
            .unwrap();

        let state = store.session_state("session-segments").unwrap().unwrap();
        assert_eq!(state.turns[0].segments.len(), 2);
        assert_eq!(state.turns[0].segments[0].kind, SegmentKind::Execution);
        assert_eq!(state.turns[0].segments[0].activities.len(), 2);
        assert_eq!(
            state.turns[0].segments[0].latest_activity_id.as_deref(),
            Some("activity-2")
        );
        assert_eq!(
            state.turns[0].segments[1].message.as_ref().unwrap().purpose,
            MessagePurpose::Final
        );
        assert_eq!(
            state.turns[0].segments[1].message.as_ref().unwrap().content,
            "Inspection complete."
        );
    }

    #[test]
    fn projection_events_persist_only_lightweight_metadata() {
        let store = test_store();
        store
            .ensure_session(&session("session-light-events"))
            .unwrap();
        store
            .create_turn(
                "session-light-events",
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "command-light".to_string(),
                    turn_id: "turn-light".to_string(),
                    user_message_id: "user-light".to_string(),
                    content: "inspect".to_string(),
                    attachments: Vec::new(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-light-events",
                "turn-light",
                AgentProjection::AssistantMessage {
                    message_id: "message-light".to_string(),
                    purpose: MessagePurpose::Commentary,
                    state: EntityState::Running,
                    content: "x".repeat(100_000),
                },
            )
            .unwrap();

        let events = store.events_after("session-light-events", 0, 10).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events.last().unwrap().payload, json!({}));
        assert!(serde_json::to_string(events.last().unwrap()).unwrap().len() < 512);
    }

    #[test]
    fn live_events_include_the_state_snapshot_at_their_own_cursor() {
        let store = test_store();
        store
            .ensure_session(&session("session-live-snapshot"))
            .unwrap();
        let mut receiver = store.subscribe();
        store
            .create_turn(
                "session-live-snapshot",
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "live-command".to_string(),
                    turn_id: "live-turn".to_string(),
                    user_message_id: "live-user".to_string(),
                    content: "first state".to_string(),
                    attachments: Vec::new(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-live-snapshot",
                "live-turn",
                AgentProjection::AssistantMessage {
                    message_id: "live-assistant".to_string(),
                    purpose: MessagePurpose::Commentary,
                    state: EntityState::Running,
                    content: "second state".to_string(),
                },
            )
            .unwrap();
        let accepted = receiver
            .try_recv()
            .expect("accepted event should be broadcast");
        let updated = receiver
            .try_recv()
            .expect("update event should be broadcast");
        assert_eq!(accepted.event_type, "turn.accepted");
        assert_eq!(accepted.payload["coalesced"], false);
        assert_eq!(
            accepted.payload["session"]["version"],
            accepted.session_version
        );
        assert_eq!(accepted.payload["turn"]["id"], "live-turn");
        assert_eq!(
            accepted.payload["turn"]["user_message"]["content"],
            "first state"
        );
        assert!(
            accepted.payload["turn"]["segments"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert_eq!(updated.event_type, "message.updated");
        assert_eq!(
            updated.payload["turn"]["segments"][0]["message"]["content"],
            "second state"
        );
    }

    #[test]
    fn cumulative_assistant_snapshot_after_activity_replaces_same_entity() {
        let store = test_store();
        store
            .ensure_session(&session("session-cumulative"))
            .unwrap();
        store
            .create_turn(
                "session-cumulative",
                &CreateTurnCommand {
                    body_parts: None,
                    command_id: "command-cumulative".to_string(),
                    turn_id: "turn-cumulative".to_string(),
                    user_message_id: "user-cumulative".to_string(),
                    content: "inspect".to_string(),
                    attachments: Vec::new(),
                    input_mode: InputMode::Text,
                    system_prompt: None,
                    expected_session_version: None,
                    provider_id: None,
                    reasoning_effort: None,
                    model: None,
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-cumulative",
                "turn-cumulative",
                AgentProjection::AssistantMessage {
                    message_id: "assistant".to_string(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Running,
                    content: "first update".to_string(),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-cumulative",
                "turn-cumulative",
                AgentProjection::Activity {
                    activity_id: "tool".to_string(),
                    kind: crate::session_domain::ActivityKind::ToolCall,
                    state: EntityState::Completed,
                    title: "tool".to_string(),
                    primary: None,
                    secondary: Vec::new(),
                    payload: json!({}),
                },
            )
            .unwrap();
        store
            .project_agent_event(
                "session-cumulative",
                "turn-cumulative",
                AgentProjection::AssistantMessage {
                    message_id: "assistant".to_string(),
                    purpose: MessagePurpose::Final,
                    state: EntityState::Running,
                    content: "first update\n\nsecond update".to_string(),
                },
            )
            .unwrap();

        let state = store.session_state("session-cumulative").unwrap().unwrap();
        assert_eq!(state.turns[0].segments.len(), 2);
        let assistant = state.turns[0]
            .segments
            .last()
            .and_then(|segment| segment.message.as_ref())
            .expect("second assistant segment");
        assert_eq!(assistant.content, "first update\n\nsecond update");
    }

    #[test]
    fn execution_segment_remains_running_until_all_activities_finish() {
        use crate::session_domain::ActivityKind;

        let store = test_store();
        store
            .ensure_session(&session("session-parallel-tools"))
            .unwrap();
        let command = CreateTurnCommand {
            body_parts: None,
            command_id: "command-parallel".to_string(),
            turn_id: "turn-parallel".to_string(),
            user_message_id: "user-parallel".to_string(),
            content: "run both".to_string(),
            attachments: Vec::new(),
            input_mode: InputMode::Text,
            system_prompt: None,
            expected_session_version: None,
            provider_id: None,
            reasoning_effort: None,
            model: None,
        };
        store
            .create_turn("session-parallel-tools", &command)
            .unwrap();
        for (id, state) in [
            ("tool-a", EntityState::Running),
            ("tool-b", EntityState::Running),
            ("tool-a", EntityState::Completed),
        ] {
            store
                .project_agent_event(
                    "session-parallel-tools",
                    "turn-parallel",
                    AgentProjection::Activity {
                        activity_id: id.to_string(),
                        kind: ActivityKind::ToolCall,
                        state,
                        title: id.to_string(),
                        primary: None,
                        secondary: Vec::new(),
                        payload: json!({}),
                    },
                )
                .unwrap();
        }
        let state = store
            .session_state("session-parallel-tools")
            .unwrap()
            .unwrap();
        assert_eq!(state.turns[0].segments[0].state, EntityState::Running);
    }
}

use chrono::DateTime;
