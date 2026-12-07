use crate::execution_health::{ExecutionHealth, ExecutionPhase};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::{AgentKind, InputMode, ReasoningEffort};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DomainSessionStatus {
    Idle,
    Running,
    AwaitingApproval,
    Interrupted,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Accepted,
    Running,
    AwaitingApproval,
    Completed,
    Cancelled,
    Failed,
}

impl TurnStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentKind {
    UserMessage,
    AssistantMessage,
    Execution,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessagePurpose {
    User,
    Commentary,
    Final,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityState {
    Pending,
    Running,
    AwaitingApproval,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityKind {
    Reasoning,
    Progress,
    ToolCall,
    ToolResult,
    Approval,
    Question,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    TurnCumulativeDiff,
    GeneratedFile,
    OtherResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attachment {
    #[serde(alias = "upload_id")]
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachment_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub kind: String,
    pub file_name: String,
    pub content_type: String,
    pub size_bytes: u64,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_reference: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BodyPart {
    Text { text: String },
    Attachment { attachment_id: String },
}

pub fn validate_body_parts(
    parts: Option<&[BodyPart]>,
    attachments: &[Attachment],
) -> Result<(), &'static str> {
    let Some(parts) = parts else { return Ok(()) };
    let mut remaining = std::collections::HashSet::new();
    let mut labels = std::collections::HashSet::new();
    for attachment in attachments {
        let id = attachment
            .attachment_id
            .as_deref()
            .ok_or("missing attachment_id")?;
        let label = attachment
            .label
            .as_deref()
            .ok_or("missing attachment label")?;
        let prefix = if attachment.is_image() {
            "Image"
        } else {
            "File"
        };
        let valid_label = label
            .strip_prefix(prefix)
            .and_then(|index| index.parse::<u32>().ok())
            .is_some_and(|index| index > 0 && label == format!("{prefix}{index}"));
        if id.trim().is_empty() || !remaining.insert(id) || !valid_label || !labels.insert(label) {
            return Err("invalid or duplicate attachment id or label");
        }
    }
    let mut has_text = false;
    for part in parts {
        match part {
            BodyPart::Text { text } => has_text |= !text.trim().is_empty(),
            BodyPart::Attachment { attachment_id } => {
                if !remaining.remove(attachment_id.as_str()) {
                    return Err("missing or repeated attachment reference");
                }
            }
        }
    }
    if !remaining.is_empty() {
        return Err("every attachment must have a body reference");
    }
    if !has_text && attachments.is_empty() {
        return Err("content or attachments are required");
    }
    Ok(())
}

impl Attachment {
    fn is_image(&self) -> bool {
        self.kind == "image" || self.content_type.starts_with("image/")
    }

    fn provider_markdown(&self, label: &str) -> String {
        let image = if self.is_image() { "!" } else { "" };
        format!("{image}[{label}]({})", self.url)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DomainMessage {
    pub id: String,
    pub turn_id: String,
    pub sequence: i64,
    pub revision: i64,
    pub purpose: MessagePurpose,
    pub state: EntityState,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_parts: Option<Vec<BodyPart>>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl DomainMessage {
    pub fn provider_content(&self) -> String {
        if let Some(parts) = &self.body_parts {
            let attachments: std::collections::HashMap<_, _> = self
                .attachments
                .iter()
                .filter_map(|attachment| Some((attachment.attachment_id.as_deref()?, attachment)))
                .collect();
            let mut content = String::new();
            for part in parts {
                match part {
                    BodyPart::Text { text } => content.push_str(text),
                    BodyPart::Attachment { attachment_id } => {
                        if let Some(attachment) = attachments.get(attachment_id.as_str()) {
                            let label = attachment.label.as_deref().unwrap_or("attachment");
                            content.push_str(&attachment.provider_markdown(label));
                        }
                    }
                }
            }
            return content;
        }
        legacy_provider_content(&self.content, &self.attachments)
    }
}

pub(crate) fn legacy_provider_content(text: &str, attachments: &[Attachment]) -> String {
    let mut content = text.to_owned();
    for attachment in attachments {
        let label = attachment.file_name.trim();
        let label = if label.is_empty() {
            "attachment"
        } else {
            label
        };
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str(&attachment.provider_markdown(label));
    }
    content
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Activity {
    pub id: String,
    pub turn_id: String,
    pub segment_id: String,
    pub sequence: i64,
    pub revision: i64,
    pub kind: ActivityKind,
    pub state: EntityState,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary: Option<String>,
    #[serde(default)]
    pub secondary: Vec<String>,
    #[serde(default)]
    pub payload: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Segment {
    pub id: String,
    pub turn_id: String,
    pub sequence: i64,
    pub revision: i64,
    pub kind: SegmentKind,
    pub state: EntityState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<DomainMessage>,
    #[serde(default)]
    pub activities: Vec<Activity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_activity_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Artifact {
    pub id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_segment_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_activity_id: Option<String>,
    pub sequence: i64,
    pub revision: i64,
    pub kind: ArtifactKind,
    pub state: EntityState,
    #[serde(default)]
    pub payload: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Turn {
    pub id: String,
    pub session_id: String,
    pub sequence: i64,
    pub version: i64,
    pub status: TurnStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<ExecutionHealth>,
    pub input_mode: InputMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_error: Option<String>,
    pub user_message: DomainMessage,
    #[serde(default)]
    pub segments: Vec<Segment>,
    #[serde(default)]
    pub artifacts: Vec<Artifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_assistant_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub output_incomplete: bool,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_plugin_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default)]
    pub brief_reply_mode: bool,
    #[serde(default)]
    pub approval_mode: crate::models::ApprovalMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForkOrigin {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_sequence: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DomainSession {
    pub id: String,
    pub project_id: String,
    pub title: String,
    pub agent: AgentKind,
    pub status: DomainSessionStatus,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub terminal_busy: bool,
    pub version: i64,
    pub config: SessionConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_approval_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<ForkOrigin>,
    pub unread_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_message_preview: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionState {
    pub session: DomainSession,
    pub turns: Vec<Turn>,
    pub cursor: i64,
    #[serde(skip)]
    pub ag_ui_cursor: Option<crate::session_ag_ui::Cursor>,
    #[serde(default)]
    pub queued: Vec<QueuedTurn>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedTurn {
    pub queue_id: String,
    pub message_id: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_parts: Option<Vec<BodyPart>>,
    pub attachments: Vec<Attachment>,
    pub input_mode: InputMode,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueCommandResult {
    pub queued_turn: QueuedTurn,
    pub status: QueueCommandStatus,
    pub cursor: i64,
    pub request_fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_turn: Option<ClaimedQueueTurn>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedQueueTurn {
    pub id: String,
    pub status: TurnStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueCommandStatus {
    Queued,
    Withdrawn,
    Claimed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionDomainEvent {
    pub event_id: i64,
    pub session_id: String,
    pub session_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub event_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity_revision: Option<i64>,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTurnCommand {
    pub command_id: String,
    pub turn_id: String,
    pub user_message_id: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_parts: Option<Vec<BodyPart>>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    pub input_mode: InputMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_session_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTurnResult {
    pub turn: Turn,
    pub cursor: i64,
    pub created: bool,
    pub request_fingerprint: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum StartTurnResult {
    Turn(CreateTurnResult),
    Queued(QueueCommandResult),
}

impl StartTurnResult {
    pub(crate) fn into_turn(self) -> Result<CreateTurnResult, String> {
        match self {
            Self::Turn(result) => Ok(result),
            Self::Queued(_) => Err("This start command was already accepted as queued".into()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SteerTurnCommand {
    pub command_id: String,
    pub user_message_id: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_parts: Option<Vec<BodyPart>>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SteerTurnResult {
    pub message: DomainMessage,
    pub cursor: i64,
    pub created: bool,
    pub request_fingerprint: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelStatus {
    Pending,
    Cancelled,
    Completed,
    Failed,
    Rejected,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelTurnResult {
    pub command_id: String,
    pub turn_id: String,
    pub status: CancelStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionStatus {
    Pending,
    Confirmed,
    Rejected,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalDecisionResult {
    pub command_id: String,
    pub turn_id: String,
    pub request_id: String,
    pub choice: crate::models::ApprovalChoice,
    pub status: DecisionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnswerDecisionResult {
    pub command_id: String,
    pub turn_id: String,
    pub request_id: String,
    pub status: DecisionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ActivityUpdate {
    pub id: String,
    pub kind: ActivityKind,
    pub state: EntityState,
    pub title: String,
    pub primary: Option<String>,
    pub secondary: Vec<String>,
    pub payload: Value,
}

#[derive(Debug, Clone)]
pub enum AgentProjection {
    FinalReply {
        message_id: String,
        content: String,
        activities: Vec<ActivityUpdate>,
    },
    RecoveredCodexOutcome {
        status: TurnStatus,
        final_text: Option<String>,
        error: Option<String>,
    },
    RecoveredOpenCodeOutcome {
        reply_id: String,
        activities: Vec<ActivityUpdate>,
        outcome: Result<String, String>,
    },
    UserInputState {
        message_id: String,
        state: EntityState,
    },
    ExecutionProgress {
        phase: ExecutionPhase,
    },
    ExecutionCheck {
        phase: Option<ExecutionPhase>,
        checking: bool,
        error: Option<String>,
    },
    AssistantMessage {
        message_id: String,
        purpose: MessagePurpose,
        state: EntityState,
        content: String,
    },
    Activity {
        activity_id: String,
        kind: ActivityKind,
        state: EntityState,
        title: String,
        primary: Option<String>,
        secondary: Vec<String>,
        payload: Value,
    },
    Artifact {
        artifact_id: String,
        kind: ArtifactKind,
        state: EntityState,
        source_activity_id: Option<String>,
        payload: Value,
    },
    TurnStatus {
        status: TurnStatus,
        error: Option<String>,
    },
}
