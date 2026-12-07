use std::{
    fmt,
    io::{Read, Write},
    str::FromStr,
};

use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use rusqlite::{Connection, params, types::ValueRef};
use serde_json::{Value, json};

use crate::session_domain::{
    Activity, ActivityKind, DomainSession, EntityState, Segment, SegmentKind, Turn, TurnStatus,
};

pub(crate) const FORMAT: &str = "ag-ui-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cursor {
    pub(crate) epoch: String,
    pub(crate) sequence: i64,
}

impl FromStr for Cursor {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (epoch, sequence) = value.split_once('.').ok_or(())?;
        if epoch.len() != 32
            || !epoch.bytes().all(|byte| byte.is_ascii_hexdigit())
            || sequence.is_empty()
            || !sequence.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(());
        }
        Ok(Self {
            epoch: epoch.to_owned(),
            sequence: sequence.parse().map_err(|_| ())?,
        })
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.epoch, self.sequence)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReplayError {
    Expired,
    Ahead,
    Storage(String),
}

impl From<rusqlite::Error> for ReplayError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage(error.to_string())
    }
}

#[derive(Debug)]
pub(crate) struct Frame {
    pub(crate) sequence: i64,
    pub(crate) json: String,
}

pub(crate) fn bounds(connection: &Connection, session_id: &str) -> rusqlite::Result<(i64, Cursor)> {
    connection.query_row(
        "SELECT epoch,
                COALESCE((SELECT MIN(sequence) FROM domain_ag_ui_frames WHERE session_id = ?1), 1),
                COALESCE((SELECT MAX(sequence) FROM domain_ag_ui_frames WHERE session_id = ?1), 0)
         FROM domain_ag_ui_epoch WHERE id = 1",
        [session_id],
        |row| {
            Ok((
                row.get(1)?,
                Cursor {
                    epoch: row.get(0)?,
                    sequence: row.get(2)?,
                },
            ))
        },
    )
}

pub(crate) fn read_page(
    connection: &Connection,
    session_id: &str,
    after: &Cursor,
) -> Result<Vec<Frame>, ReplayError> {
    let (first, latest) = bounds(connection, session_id)?;
    if after.epoch != latest.epoch || after.sequence < first - 1 {
        return Err(ReplayError::Expired);
    }
    if after.sequence > latest.sequence {
        return Err(ReplayError::Ahead);
    }
    let mut query = connection.prepare(
        "SELECT sequence, COALESCE(compressed_frame, frame_json) FROM domain_ag_ui_frames
         WHERE session_id = ?1 AND sequence > ?2 ORDER BY sequence LIMIT 32",
    )?;
    let mut rows = query.query(params![session_id, after.sequence])?;
    let mut bytes = 0;
    let mut frames = Vec::new();
    while let Some(row) = rows.next()? {
        let json = match row.get_ref(1)? {
            ValueRef::Blob(compressed) => {
                let mut json = String::new();
                ZlibDecoder::new(compressed)
                    .read_to_string(&mut json)
                    .map_err(|error| ReplayError::Storage(error.to_string()))?;
                json
            }
            _ => row.get(1)?,
        };
        let frame = Frame {
            sequence: row.get(0)?,
            json,
        };
        if frame.sequence != after.sequence + frames.len() as i64 + 1 {
            return Err(ReplayError::Expired);
        }
        bytes += frame.json.len();
        if !frames.is_empty() && bytes > 256 * 1024 {
            break;
        }
        frames.push(frame);
    }
    if frames.is_empty() && after.sequence < latest.sequence {
        return Err(ReplayError::Expired);
    }
    Ok(frames)
}

/// Called in the same transaction that stores the projected session change.
pub(crate) fn append(
    connection: &Connection,
    session_id: &str,
    events: &[Value],
) -> rusqlite::Result<()> {
    let mut sequence: i64 = connection.query_row(
        "SELECT COALESCE(MAX(sequence), 0) FROM domain_ag_ui_frames WHERE session_id = ?1",
        [session_id],
        |row| row.get(0),
    )?;
    let previous = sequence;
    let mut insert = connection.prepare_cached(
        "INSERT INTO domain_ag_ui_frames(session_id, sequence, frame_json, compressed_frame)
         VALUES(?1, ?2, ?3, ?4)",
    )?;
    for event in events {
        sequence += 1;
        let json = event.to_string();
        if json.len() >= 4096 {
            let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
            if encoder.write_all(json.as_bytes()).is_ok()
                && let Ok(compressed) = encoder.finish()
                && compressed.len() < json.len()
            {
                // A Bridge rolled back to a version that reads only frame_json
                // can still tell the client to reload the authoritative snapshot.
                let fallback = custom("omni.history.changed", json!({ "sessionId": session_id }));
                insert.execute(params![
                    session_id,
                    sequence,
                    fallback.to_string(),
                    compressed
                ])?;
                continue;
            }
        }
        insert.execute(params![session_id, sequence, json, Option::<Vec<u8>>::None])?;
    }
    if previous / 256 != sequence / 256 {
        connection.execute(
            "DELETE FROM domain_ag_ui_frames WHERE session_id = ?1 AND sequence <= ?2",
            params![session_id, sequence - 8192],
        )?;
    }
    Ok(())
}

pub(crate) fn project(
    session: &DomainSession,
    turn: Option<&Turn>,
    previous: Option<&Turn>,
    source: &str,
    detail: &Value,
) -> Vec<Value> {
    if matches!(
        source,
        "session.history_imported" | "session.diff_history_imported" | "stream.reset_required"
    ) {
        return vec![custom(
            "omni.history.changed",
            json!({ "sessionId": session.id }),
        )];
    }
    let mut frames = Vec::new();
    if let Some(turn) = turn {
        if turn.started_at.is_some()
            && previous.is_some_and(|previous| previous.started_at.is_none())
        {
            frames.push(json!({
                "type": "RUN_STARTED", "threadId": session.id, "runId": turn.id,
            }));
        }
        for segment in &turn.segments {
            if segment.kind == SegmentKind::AssistantMessage
                && !text_frames(&mut frames, session, turn, previous, segment)
            {
                return vec![custom(
                    "omni.history.changed",
                    json!({ "sessionId": session.id }),
                )];
            }
            for activity in &segment.activities {
                if !tool_frames(&mut frames, turn, previous, activity) {
                    return vec![custom(
                        "omni.history.changed",
                        json!({ "sessionId": session.id }),
                    )];
                }
            }
        }
        if turn.started_at.is_some()
            && turn.status.is_terminal()
            && previous.is_some_and(|previous| !previous.status.is_terminal())
        {
            match turn.status {
                TurnStatus::Failed => frames.push(json!({
                    "type": "RUN_ERROR", "threadId": session.id, "runId": turn.id,
                    "message": turn.terminal_error.as_deref().unwrap_or("Execution failed"),
                })),
                TurnStatus::Completed | TurnStatus::Cancelled => frames.push(json!({
                    "type": "RUN_FINISHED", "threadId": session.id, "runId": turn.id,
                    "result": { "status": turn.status },
                })),
                _ => unreachable!("Expected terminal status"),
            }
        }
    }

    let mut update = json!({
        "sessionId": session.id,
        "source": source,
        "session": session,
        "status": turn.map(|turn| turn.status),
    });
    update["session"]
        .as_object_mut()
        .expect("session serializes as an object")
        .remove("last_message_preview");
    if let Some(turn) = turn {
        update["turnId"] = json!(turn.id);
        update["messageId"] = json!(turn.user_message.id);
        update["turn"] = turn_metadata(turn);
        if let Some(id) = &turn.final_assistant_message_id {
            let final_message = turn
                .segments
                .iter()
                .filter_map(|segment| segment.message.as_ref())
                .find(|message| &message.id == id);
            if final_message.is_some_and(|message| {
                session.last_message_preview.as_ref() == Some(&message.content)
            }) {
                update["previewMessageId"] = json!(id);
            }
        }
        if source == "turn.accepted"
            || turn
                .terminal_error
                .as_ref()
                .is_some_and(|error| session.last_message_preview.as_ref() == Some(error))
        {
            update["session"]["last_message_preview"] = json!(session.last_message_preview);
        }
        if let Some(request_id) = &session.pending_approval_id {
            update["requestId"] = json!(request_id);
        }
    }
    if let Some(queued) = detail.get("queued") {
        update["queued"] = queued.clone();
    }
    let name = if let Some(command_id) = detail.get("commandId") {
        update["commandId"] = command_id.clone();
        for field in ["queueId", "messageId", "status"] {
            if let Some(value) = detail.get(field) {
                update[field] = value.clone();
            }
        }
        "omni.command.updated"
    } else {
        "omni.turn.updated"
    };
    frames.push(custom(name, update));
    frames
}

fn custom(name: &str, value: Value) -> Value {
    json!({ "type": "CUSTOM", "name": name, "value": value })
}

fn is_open(state: EntityState) -> bool {
    matches!(
        state,
        EntityState::Pending | EntityState::Running | EntityState::AwaitingApproval
    )
}

/// The legacy projection accepts cumulative text. Emit only its new suffix.
fn text_frames(
    frames: &mut Vec<Value>,
    session: &DomainSession,
    turn: &Turn,
    previous: Option<&Turn>,
    segment: &Segment,
) -> bool {
    let Some(message) = &segment.message else {
        return true;
    };
    let old = previous
        .and_then(|turn| turn.segments.iter().find(|old| old.id == segment.id))
        .and_then(|segment| segment.message.as_ref().map(|message| (segment, message)));
    let old_text = old.map_or("", |(_, message)| message.content.as_str());
    let Some(delta) = message.content.strip_prefix(old_text) else {
        return false;
    };
    let was_open =
        old.is_some_and(|(segment, message)| is_open(segment.state) && is_open(message.state));
    let is_open = is_open(segment.state) && is_open(message.state) && !turn.status.is_terminal();
    if old.is_none() {
        frames.push(custom(
            "omni.message.bound",
            json!({
                "sessionId": session.id, "turnId": turn.id,
                "messageId": message.id, "purpose": message.purpose,
            }),
        ));
        frames.push(
            json!({ "type": "TEXT_MESSAGE_START", "messageId": message.id, "role": "assistant" }),
        );
    } else if !was_open && (!delta.is_empty() || is_open) {
        // An amended final message requires a new baseline.
        return false;
    }
    if !delta.is_empty() {
        frames.push(
            json!({ "type": "TEXT_MESSAGE_CONTENT", "messageId": message.id, "delta": delta }),
        );
    }
    if !is_open && (was_open || old.is_none()) {
        frames.push(json!({ "type": "TEXT_MESSAGE_END", "messageId": message.id }));
    }
    true
}

fn tool_frames(
    frames: &mut Vec<Value>,
    turn: &Turn,
    previous: Option<&Turn>,
    activity: &Activity,
) -> bool {
    if !matches!(
        activity.kind,
        ActivityKind::ToolCall | ActivityKind::ToolResult
    ) {
        return true;
    }
    let old = previous.and_then(|turn| {
        turn.segments
            .iter()
            .flat_map(|segment| &segment.activities)
            .find(|old| old.id == activity.id)
    });
    if old.is_some_and(|old| old.revision == activity.revision) {
        return true;
    }
    let id = &activity.id;
    if old.is_none() {
        let name = activity.payload["tool_name"]
            .as_str()
            .unwrap_or(&activity.title);
        frames.push(json!({ "type": "TOOL_CALL_START", "toolCallId": id, "toolCallName": name }));
    }
    let args = activity
        .payload
        .get("args")
        .filter(|value| !value.is_null());
    let old_args = old
        .and_then(|old| old.payload.get("args"))
        .filter(|value| !value.is_null());
    let arguments_finished = |activity: &Activity| {
        activity
            .payload
            .get("args")
            .is_some_and(|args| !args.is_null())
            || activity.kind == ActivityKind::ToolResult
            || !is_open(activity.state)
    };
    let were_finished = old.is_some_and(arguments_finished);
    if were_finished && old_args != args {
        return false;
    }
    if let (Some(args), None) = (args, old_args) {
        frames
            .push(json!({ "type": "TOOL_CALL_ARGS", "toolCallId": id, "delta": args.to_string() }));
    }
    if arguments_finished(activity) && !were_finished {
        frames.push(json!({ "type": "TOOL_CALL_END", "toolCallId": id }));
    }
    if activity.kind == ActivityKind::ToolResult || !is_open(activity.state) {
        let content = json!({
            "result": activity.payload.get("result"),
            "partial_result": activity.payload.get("partial_result"),
            "primary": activity.primary,
            "secondary": activity.secondary,
        });
        frames.push(json!({
            "type": "TOOL_CALL_RESULT", "toolCallId": id, "messageId": format!("{}:{}:{}", turn.id, id, activity.revision),
            "role": "tool", "content": content.to_string(),
        }));
    }
    true
}

fn turn_metadata(turn: &Turn) -> Value {
    let mut metadata = turn.clone();
    for segment in &mut metadata.segments {
        if segment.kind == SegmentKind::AssistantMessage
            && let Some(message) = &mut segment.message
        {
            message.content.clear();
        }
        for activity in &mut segment.activities {
            if matches!(
                activity.kind,
                ActivityKind::ToolCall | ActivityKind::ToolResult
            ) {
                if let Some(payload) = activity.payload.as_object_mut() {
                    for field in ["args", "result", "partial_result"] {
                        payload.remove(field);
                    }
                }
                if activity.kind == ActivityKind::ToolResult || !is_open(activity.state) {
                    activity.primary = None;
                    activity.secondary.clear();
                }
            }
        }
    }
    json!(metadata)
}
