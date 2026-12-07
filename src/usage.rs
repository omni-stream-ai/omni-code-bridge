use std::{
    collections::{BTreeMap, HashMap},
    fs,
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant, UNIX_EPOCH},
};

use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    claude_store,
    models::{AgentKind, SessionSummary},
    session_store,
};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TokenCounts {
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub total_tokens: u64,
}

impl TokenCounts {
    fn add(&mut self, other: &TokenCounts) {
        self.input_tokens += other.input_tokens;
        self.cached_input_tokens += other.cached_input_tokens;
        self.cache_write_tokens += other.cache_write_tokens;
        self.output_tokens += other.output_tokens;
        self.reasoning_tokens += other.reasoning_tokens;
        self.total_tokens += other.total_tokens;
    }

    fn is_empty(&self) -> bool {
        self.total_tokens == 0 && self.input_tokens == 0 && self.output_tokens == 0
    }

    fn scaled(&self, factor: f64) -> TokenCounts {
        let scale = |value: u64| (value as f64 * factor).round() as u64;
        TokenCounts {
            input_tokens: scale(self.input_tokens),
            cached_input_tokens: scale(self.cached_input_tokens),
            cache_write_tokens: scale(self.cache_write_tokens),
            output_tokens: scale(self.output_tokens),
            reasoning_tokens: scale(self.reasoning_tokens),
            total_tokens: scale(self.total_tokens),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Operation {
    Read,
    Search,
    Write,
    Command,
    Web,
    Mcp,
    Subagent,
    Other,
}

impl Operation {
    const ORDER: [Operation; 8] = [
        Operation::Read,
        Operation::Search,
        Operation::Write,
        Operation::Command,
        Operation::Web,
        Operation::Mcp,
        Operation::Subagent,
        Operation::Other,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Operation::Read => "read",
            Operation::Search => "search",
            Operation::Write => "write",
            Operation::Command => "command",
            Operation::Web => "web",
            Operation::Mcp => "mcp",
            Operation::Subagent => "subagent",
            Operation::Other => "other",
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ModelPrice {
    input: f64,
    cached_input: f64,
    cache_write: f64,
    output: f64,
}

impl ModelPrice {
    const fn new(input: f64, cached_input: f64, cache_write: f64, output: f64) -> Self {
        Self {
            input,
            cached_input,
            cache_write,
            output,
        }
    }
}

// USD per 1M tokens. Codex does not persist a billed amount, so its cost is
// estimated from this table. Claude reports cost directly and ignores it.
fn price_for(model: &str) -> ModelPrice {
    let model = model.to_ascii_lowercase();
    if model.contains("claude") {
        if model.contains("haiku") {
            return ModelPrice::new(0.8, 0.08, 1.0, 4.0);
        }
        if model.contains("sonnet") {
            return ModelPrice::new(3.0, 0.3, 3.75, 15.0);
        }
        return ModelPrice::new(15.0, 1.5, 18.75, 75.0);
    }
    if model.contains("deepseek") {
        return ModelPrice::new(0.14, 0.014, 0.14, 0.28);
    }
    if model.contains("astra") {
        return ModelPrice::new(2.5, 0.25, 3.0, 15.0);
    }
    if model.contains("gpt-6.2") || model.contains("gpt-6.1") {
        return ModelPrice::new(1.25, 0.125, 1.5, 10.0);
    }
    ModelPrice::new(1.0, 0.1, 1.25, 5.0)
}

fn estimate_cost(model: &str, tokens: &TokenCounts, input_includes_cached: bool) -> f64 {
    let price = price_for(model);
    let non_cached_input = if input_includes_cached {
        tokens
            .input_tokens
            .saturating_sub(tokens.cached_input_tokens)
    } else {
        tokens.input_tokens
    };
    (non_cached_input as f64 * price.input
        + tokens.cached_input_tokens as f64 * price.cached_input
        + tokens.cache_write_tokens as f64 * price.cache_write
        + tokens.output_tokens as f64 * price.output)
        / 1_000_000.0
}

#[derive(Debug, Clone, Default)]
struct ModelPart {
    tokens: TokenCounts,
    cost_usd: f64,
    cost_reported: bool,
}

#[derive(Debug, Clone, Default)]
struct ParsedUsage {
    tokens: TokenCounts,
    cost_usd: f64,
    cost_reported: bool,
    steps: u64,
    turns: u64,
    operations: BTreeMap<Operation, u64>,
    models: BTreeMap<String, ModelPart>,
    updated_at: Option<DateTime<Utc>>,
}

impl ParsedUsage {
    fn bump(&mut self, operation: Operation) {
        *self.operations.entry(operation).or_insert(0) += 1;
    }

    fn tool_calls(&self) -> u64 {
        self.operations.values().sum()
    }
}

#[derive(Debug, Clone, Default)]
pub struct UsageQuery {
    pub since: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
    pub project_id: Option<String>,
    pub session_id: Option<String>,
    pub agent: Option<AgentKind>,
    pub model: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct UsageTotals {
    pub tokens: TokenCounts,
    pub cost_usd: f64,
    pub sessions: u64,
    pub turns: u64,
    pub steps: u64,
    pub tool_calls: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ModelUsageBucket {
    pub model: String,
    pub agent: String,
    pub tokens: TokenCounts,
    pub cost_usd: f64,
    pub cost_reported: bool,
    pub sessions: u64,
    pub turns: u64,
    pub steps: u64,
    pub tool_calls: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProjectUsageBucket {
    pub project_id: String,
    pub name: String,
    pub tokens: TokenCounts,
    pub cost_usd: f64,
    pub sessions: u64,
    pub turns: u64,
    pub steps: u64,
    pub tool_calls: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionUsageBucket {
    pub session_id: String,
    pub project_id: String,
    pub project_name: String,
    pub title: String,
    pub agent: String,
    pub model: String,
    pub tokens: TokenCounts,
    pub cost_usd: f64,
    pub cost_reported: bool,
    pub turns: u64,
    pub steps: u64,
    pub tool_calls: u64,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperationUsageBucket {
    pub kind: String,
    pub calls: u64,
    pub estimated_tokens: TokenCounts,
    pub estimated_cost_usd: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct UsageSummary {
    pub generated_at: DateTime<Utc>,
    pub totals: UsageTotals,
    pub models: Vec<ModelUsageBucket>,
    pub projects: Vec<ProjectUsageBucket>,
    pub sessions: Vec<SessionUsageBucket>,
    pub operations: Vec<OperationUsageBucket>,
    pub cost_estimated: bool,
}

struct CollectedSession {
    session_id: String,
    project_id: String,
    project_name: String,
    title: String,
    agent: AgentKind,
    model: String,
    tokens: TokenCounts,
    cost_usd: f64,
    cost_reported: bool,
    steps: u64,
    turns: u64,
    operations: BTreeMap<Operation, u64>,
    models: BTreeMap<String, ModelPart>,
    updated_at: DateTime<Utc>,
}

impl CollectedSession {
    fn tool_calls(&self) -> u64 {
        self.operations.values().sum()
    }
}

pub fn parse_bound(raw: &str, end_of_day: bool) -> Option<DateTime<Utc>> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(value) = DateTime::parse_from_rfc3339(raw) {
        return Some(value.with_timezone(&Utc));
    }
    let date = NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok()?;
    let time = if end_of_day {
        NaiveTime::from_hms_opt(23, 59, 59)?
    } else {
        NaiveTime::from_hms_opt(0, 0, 0)?
    };
    Some(DateTime::<Utc>::from_naive_utc_and_offset(
        date.and_time(time),
        Utc,
    ))
}

pub fn agent_from_query(raw: &str) -> Option<AgentKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "codex" => Some(AgentKind::Codex),
        "claude" | "claude_code" | "claude-code" => Some(AgentKind::ClaudeCode),
        "opencode" | "open_code" => Some(AgentKind::OpenCode),
        _ => None,
    }
}

pub fn compute_usage(query: UsageQuery) -> UsageSummary {
    let codex_archive = session_store::load_session_catalog_summary();
    let claude_archive = claude_store::load_claude_archive_summary();

    let mut project_names: HashMap<String, String> = HashMap::new();
    for project in codex_archive
        .projects
        .values()
        .chain(claude_archive.projects.values())
    {
        project_names
            .entry(project.id.clone())
            .or_insert_with(|| project.name.clone());
    }

    let mut jobs: Vec<(&SessionSummary, &Path, ParseKind)> = Vec::new();
    for session in codex_archive.sessions.values() {
        if session.agent != AgentKind::Codex {
            continue;
        }
        if let Some(path) = codex_archive.session_files.get(&session.id) {
            jobs.push((session, path.as_path(), ParseKind::Codex));
        }
    }
    for session in claude_archive.sessions.values() {
        if let Some(path) = claude_archive.session_files.get(&session.id) {
            jobs.push((session, path.as_path(), ParseKind::Claude));
        }
    }

    let mut collected: Vec<CollectedSession> = Vec::new();
    for ((session, _, _), parsed) in jobs.iter().zip(parse_jobs(&jobs)) {
        if let Some(parsed) = parsed
            && let Some(entry) = collect_session(session, &parsed, &project_names, &query)
        {
            collected.push(entry);
        }
    }

    aggregate(collected)
}

fn parse_jobs(jobs: &[(&SessionSummary, &Path, ParseKind)]) -> Vec<Option<ParsedUsage>> {
    let workers = std::thread::available_parallelism()
        .map(|value| value.get())
        .unwrap_or(1)
        .clamp(1, 8)
        .min(jobs.len().max(1));
    if jobs.len() < 2 || workers == 1 {
        return jobs
            .iter()
            .map(|(_, path, kind)| cached_parse(path, *kind))
            .collect();
    }
    let chunk_size = jobs.len().div_ceil(workers);
    let chunks: Vec<&[(&SessionSummary, &Path, ParseKind)]> = jobs.chunks(chunk_size).collect();
    let mut results = Vec::with_capacity(jobs.len());
    std::thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .iter()
            .map(|chunk| {
                scope.spawn(move || {
                    chunk
                        .iter()
                        .map(|(_, path, kind)| cached_parse(path, *kind))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        for (handle, chunk) in handles.into_iter().zip(chunks.iter()) {
            results.extend(handle.join().unwrap_or_else(|_| vec![None; chunk.len()]));
        }
    });
    results
}

fn collect_session(
    session: &SessionSummary,
    parsed: &ParsedUsage,
    project_names: &HashMap<String, String>,
    query: &UsageQuery,
) -> Option<CollectedSession> {
    if let Some(project_id) = &query.project_id
        && project_id != &session.project_id
    {
        return None;
    }
    if let Some(session_id) = &query.session_id
        && session_id != &session.id
    {
        return None;
    }
    if let Some(agent) = query.agent
        && agent != session.agent
    {
        return None;
    }
    let updated_at = parsed.updated_at.unwrap_or(session.updated_at);
    if let Some(since) = query.since
        && updated_at < since
    {
        return None;
    }
    if let Some(until) = query.until
        && updated_at > until
    {
        return None;
    }
    if parsed.tokens.is_empty() && parsed.tool_calls() == 0 && parsed.cost_usd == 0.0 {
        return None;
    }

    let primary_model = parsed
        .models
        .iter()
        .max_by_key(|(_, part)| part.tokens.total_tokens)
        .map(|(model, _)| model.clone())
        .or_else(|| session.model.clone())
        .unwrap_or_else(|| "unknown".to_string());
    if let Some(model) = &query.model
        && !parsed.models.contains_key(model)
        && &primary_model != model
    {
        return None;
    }

    let project_name = project_names
        .get(&session.project_id)
        .cloned()
        .unwrap_or_else(|| session.project_id.clone());

    Some(CollectedSession {
        session_id: session.id.clone(),
        project_id: session.project_id.clone(),
        project_name,
        title: session.title.clone(),
        agent: session.agent,
        model: primary_model,
        tokens: parsed.tokens,
        cost_usd: parsed.cost_usd,
        cost_reported: parsed.cost_reported,
        steps: parsed.steps,
        turns: parsed.turns,
        operations: parsed.operations.clone(),
        models: parsed.models.clone(),
        updated_at,
    })
}

#[derive(Default)]
struct ModelAgg {
    tokens: TokenCounts,
    cost_usd: f64,
    cost_reported: bool,
    sessions: u64,
    turns: u64,
    steps: u64,
    tool_calls: u64,
    agent: Option<&'static str>,
    mixed_agents: bool,
}

#[derive(Default)]
struct ProjectAgg {
    name: String,
    tokens: TokenCounts,
    cost_usd: f64,
    sessions: u64,
    turns: u64,
    steps: u64,
    tool_calls: u64,
}

#[derive(Default)]
struct OperationAgg {
    calls: u64,
    tokens: TokenCounts,
    cost_usd: f64,
}

fn agent_label(agent: AgentKind) -> &'static str {
    match agent {
        AgentKind::Codex => "codex",
        AgentKind::ClaudeCode => "claude_code",
        AgentKind::OpenCode => "opencode",
        AgentKind::Acp => "acp",
        AgentKind::Pi => "pi",
        AgentKind::Custom => "custom",
    }
}

fn aggregate(entries: Vec<CollectedSession>) -> UsageSummary {
    let mut totals = UsageTotals::default();
    let mut models: BTreeMap<String, ModelAgg> = BTreeMap::new();
    let mut projects: BTreeMap<String, ProjectAgg> = BTreeMap::new();
    let mut operations: BTreeMap<Operation, OperationAgg> = BTreeMap::new();
    let mut session_buckets: Vec<SessionUsageBucket> = Vec::with_capacity(entries.len());
    let mut cost_estimated = false;

    for entry in &entries {
        if !entry.cost_reported && entry.cost_usd > 0.0 {
            cost_estimated = true;
        }
        totals.tokens.add(&entry.tokens);
        totals.cost_usd += entry.cost_usd;
        totals.sessions += 1;
        totals.turns += entry.turns;
        totals.steps += entry.steps;
        totals.tool_calls += entry.tool_calls();

        let total_calls = entry.tool_calls();
        for (operation, count) in &entry.operations {
            let agg = operations.entry(*operation).or_default();
            agg.calls += *count;
            if total_calls > 0 {
                let share = *count as f64 / total_calls as f64;
                agg.tokens.add(&entry.tokens.scaled(share));
                agg.cost_usd += entry.cost_usd * share;
            }
        }

        let mut primary_counted = false;
        for (model, part) in &entry.models {
            let agg = models.entry(model.clone()).or_default();
            agg.tokens.add(&part.tokens);
            agg.cost_usd += part.cost_usd;
            agg.cost_reported |= part.cost_reported;
            agg.sessions += 1;
            let label = agent_label(entry.agent);
            match agg.agent {
                None => agg.agent = Some(label),
                Some(existing) if existing != label => agg.mixed_agents = true,
                _ => {}
            }
            if !primary_counted {
                agg.turns += entry.turns;
                agg.steps += entry.steps;
                agg.tool_calls += entry.tool_calls();
                primary_counted = true;
            }
        }
        if entry.models.is_empty() {
            let agg = models.entry(entry.model.clone()).or_default();
            agg.tokens.add(&entry.tokens);
            agg.cost_usd += entry.cost_usd;
            agg.cost_reported |= entry.cost_reported;
            agg.sessions += 1;
            agg.turns += entry.turns;
            agg.steps += entry.steps;
            agg.tool_calls += entry.tool_calls();
            let label = agent_label(entry.agent);
            match agg.agent {
                None => agg.agent = Some(label),
                Some(existing) if existing != label => agg.mixed_agents = true,
                _ => {}
            }
        }

        let project = projects
            .entry(entry.project_id.clone())
            .or_insert_with(|| ProjectAgg {
                name: entry.project_name.clone(),
                ..Default::default()
            });
        project.tokens.add(&entry.tokens);
        project.cost_usd += entry.cost_usd;
        project.sessions += 1;
        project.turns += entry.turns;
        project.steps += entry.steps;
        project.tool_calls += entry.tool_calls();

        session_buckets.push(SessionUsageBucket {
            session_id: entry.session_id.clone(),
            project_id: entry.project_id.clone(),
            project_name: entry.project_name.clone(),
            title: entry.title.clone(),
            agent: agent_label(entry.agent).to_string(),
            model: entry.model.clone(),
            tokens: entry.tokens,
            cost_usd: entry.cost_usd,
            cost_reported: entry.cost_reported,
            turns: entry.turns,
            steps: entry.steps,
            tool_calls: entry.tool_calls(),
            updated_at: entry.updated_at,
        });
    }

    let mut model_buckets: Vec<ModelUsageBucket> = models
        .into_iter()
        .map(|(model, agg)| ModelUsageBucket {
            model,
            agent: if agg.mixed_agents {
                "mixed".to_string()
            } else {
                agg.agent.unwrap_or("unknown").to_string()
            },
            tokens: agg.tokens,
            cost_usd: agg.cost_usd,
            cost_reported: agg.cost_reported,
            sessions: agg.sessions,
            turns: agg.turns,
            steps: agg.steps,
            tool_calls: agg.tool_calls,
        })
        .collect();
    model_buckets.sort_by(|left, right| {
        right
            .tokens
            .total_tokens
            .cmp(&left.tokens.total_tokens)
            .then_with(|| right.cost_usd.total_cmp(&left.cost_usd))
    });

    let mut project_buckets: Vec<ProjectUsageBucket> = projects
        .into_iter()
        .map(|(project_id, agg)| ProjectUsageBucket {
            project_id,
            name: agg.name,
            tokens: agg.tokens,
            cost_usd: agg.cost_usd,
            sessions: agg.sessions,
            turns: agg.turns,
            steps: agg.steps,
            tool_calls: agg.tool_calls,
        })
        .collect();
    project_buckets.sort_by(|left, right| {
        right
            .tokens
            .total_tokens
            .cmp(&left.tokens.total_tokens)
            .then_with(|| right.cost_usd.total_cmp(&left.cost_usd))
    });

    session_buckets.sort_by(|left, right| {
        right
            .tokens
            .total_tokens
            .cmp(&left.tokens.total_tokens)
            .then_with(|| right.updated_at.cmp(&left.updated_at))
    });
    session_buckets.truncate(300);

    let operation_buckets: Vec<OperationUsageBucket> = Operation::ORDER
        .iter()
        .filter_map(|operation| {
            operations.get(operation).map(|agg| OperationUsageBucket {
                kind: operation.as_str().to_string(),
                calls: agg.calls,
                estimated_tokens: agg.tokens,
                estimated_cost_usd: agg.cost_usd,
            })
        })
        .collect();

    UsageSummary {
        generated_at: Utc::now(),
        totals,
        models: model_buckets,
        projects: project_buckets,
        sessions: session_buckets,
        operations: operation_buckets,
        cost_estimated,
    }
}

#[derive(Clone, Copy)]
enum ParseKind {
    Codex,
    Claude,
}

static PARSE_CACHE: OnceLock<Mutex<HashMap<PathBuf, (u64, ParsedUsage)>>> = OnceLock::new();

fn file_fingerprint(path: &Path) -> Option<u64> {
    let metadata = fs::metadata(path).ok()?;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    metadata.len().hash(&mut hasher);
    metadata
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_nanos()
        .hash(&mut hasher);
    Some(hasher.finish())
}

fn cached_parse(path: &Path, kind: ParseKind) -> Option<ParsedUsage> {
    let fingerprint = file_fingerprint(path)?;
    let cache = PARSE_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = cache.lock()
        && let Some((cached_fingerprint, parsed)) = guard.get(path)
        && *cached_fingerprint == fingerprint
    {
        return Some(parsed.clone());
    }
    let parsed = match kind {
        ParseKind::Codex => parse_codex_rollout(path)?,
        ParseKind::Claude => parse_claude_transcript(path)?,
    };
    if let Ok(mut guard) = cache.lock() {
        if guard.len() >= 512 {
            guard.clear();
        }
        guard.insert(path.to_path_buf(), (fingerprint, parsed.clone()));
    }
    Some(parsed)
}

fn parse_timestamp(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

fn value_u64(value: Option<&Value>) -> u64 {
    value.and_then(Value::as_u64).unwrap_or(0)
}

fn codex_token_counts(value: &Value) -> TokenCounts {
    TokenCounts {
        input_tokens: value_u64(value.get("input_tokens")),
        cached_input_tokens: value_u64(value.get("cached_input_tokens")),
        cache_write_tokens: value_u64(value.get("cache_write_input_tokens")),
        output_tokens: value_u64(value.get("output_tokens")),
        reasoning_tokens: value_u64(value.get("reasoning_output_tokens")),
        total_tokens: value_u64(value.get("total_tokens")),
    }
}

fn claude_token_counts(value: &Value) -> TokenCounts {
    let input = value_u64(value.get("input_tokens"));
    let cached = value_u64(value.get("cache_read_input_tokens"));
    let cache_write = value_u64(value.get("cache_creation_input_tokens"));
    let output = value_u64(value.get("output_tokens"));
    TokenCounts {
        input_tokens: input,
        cached_input_tokens: cached,
        cache_write_tokens: cache_write,
        output_tokens: output,
        reasoning_tokens: value_u64(value.pointer("/output_tokens_details/thinking_tokens")),
        total_tokens: input
            .saturating_add(cached)
            .saturating_add(cache_write)
            .saturating_add(output),
    }
}

fn claude_model_usage_counts(value: &Value) -> TokenCounts {
    let input = value_u64(value.get("inputTokens"));
    let cached = value_u64(value.get("cacheReadInputTokens"));
    let cache_write = value_u64(value.get("cacheCreationInputTokens"));
    let output = value_u64(value.get("outputTokens"));
    TokenCounts {
        input_tokens: input,
        cached_input_tokens: cached,
        cache_write_tokens: cache_write,
        output_tokens: output,
        reasoning_tokens: value_u64(value.get("thinkingTokens")),
        total_tokens: input
            .saturating_add(cached)
            .saturating_add(cache_write)
            .saturating_add(output),
    }
}

fn command_text(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| item.as_str().unwrap_or_default())
            .collect::<Vec<_>>()
            .join(" "),
        _ => String::new(),
    }
}

fn classify_command(text: &str) -> Operation {
    let command = text.to_ascii_lowercase();
    if command.is_empty() {
        return Operation::Command;
    }
    if command.contains("apply_patch")
        || command.contains("write_file")
        || command.contains("edit_file")
        || command.contains("sed -i")
        || command.contains("tee ")
        || command.contains("truncate ")
        || command.contains("git apply")
        || command.contains("patch -p")
    {
        return Operation::Write;
    }
    if command.contains("web_search") || command.contains("websearch") {
        return Operation::Web;
    }
    if command.contains("curl ") || command.contains("wget ") {
        return Operation::Web;
    }
    if [
        "rg ", "ripgrep", "grep ", "find ", " fd ", "fd -", "ag ", "ack ", "git grep", "--files",
        "locate ",
    ]
    .iter()
    .any(|needle| command.contains(needle))
    {
        return Operation::Search;
    }
    if [
        "cat ",
        "sed -n",
        "sed -e",
        "head ",
        "tail ",
        "less ",
        "more ",
        "bat ",
        "nl ",
        "xxd ",
        "od ",
        "view_image",
        "read_file",
    ]
    .iter()
    .any(|needle| command.contains(needle))
    {
        return Operation::Read;
    }
    Operation::Command
}

fn classify_codex_item(item: &Value, out: &mut ParsedUsage) -> bool {
    let item_type = item.get("type").and_then(Value::as_str).unwrap_or_default();
    let operation = match item_type {
        "CommandExecution" => Some(classify_command(&command_text(item.get("command")))),
        "FileChange" => Some(Operation::Write),
        "WebSearch" => Some(Operation::Web),
        "McpToolCall" => Some(Operation::Mcp),
        "ImageView" => Some(Operation::Read),
        "SubAgentActivity" | "CollabAgentToolCall" => Some(Operation::Subagent),
        "Extension" => Some(Operation::Other),
        _ => None,
    };
    match operation {
        Some(operation) => {
            out.bump(operation);
            true
        }
        None => false,
    }
}

fn exec_tool_names(input: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut rest = input;
    while let Some(index) = rest.find("tools.") {
        let after = &rest[index + "tools.".len()..];
        let end = after
            .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
            .unwrap_or(after.len());
        if end > 0 {
            names.push(after[..end].to_string());
        }
        rest = &after[end..];
    }
    names
}

fn classify_exec_input(input: &str, out: &mut ParsedUsage) {
    let mut found = false;
    for tool in exec_tool_names(input) {
        found = true;
        let operation = match tool.as_str() {
            "apply_patch" | "write_file" | "edit_file" => Operation::Write,
            "view_image" | "read_file" => Operation::Read,
            "exec_command" | "write_stdin" | "shell" => classify_command(input),
            "update_goal" | "get_goal" | "update_plan" => Operation::Other,
            name if name.starts_with("mcp__") => Operation::Mcp,
            _ => Operation::Command,
        };
        out.bump(operation);
    }
    if !found && !input.trim().is_empty() {
        out.bump(Operation::Command);
    }
}

fn classify_function_call(name: &str, args: &str) -> Option<Operation> {
    let name = name.to_ascii_lowercase();
    Some(match name.as_str() {
        "exec" | "js" => return None,
        "exec_command" | "shell" | "local_shell" | "bash" => classify_command(args),
        "write_stdin" | "wait" | "sleep" => Operation::Command,
        "apply_patch" | "write_file" | "edit_file" => Operation::Write,
        "read_file" | "view_image" | "open_file" => Operation::Read,
        "grep" | "search" | "find" | "glob" => Operation::Search,
        "web_search" | "websearch" | "web_fetch" => Operation::Web,
        "spawn_agent"
        | "wait_agent"
        | "send_message"
        | "followup_task"
        | "interrupt_agent"
        | "send_message_to_user_async" => Operation::Subagent,
        "request_user_input_async"
        | "update_goal"
        | "get_goal"
        | "get_task_brief"
        | "list_agents"
        | "whoami"
        | "list_work_cards" => Operation::Other,
        name if name.starts_with("mcp__") => Operation::Mcp,
        _ => Operation::Other,
    })
}

fn classify_extra_function(name: &str, _args: &str) -> Option<Operation> {
    let name = name.to_ascii_lowercase();
    Some(match name.as_str() {
        "wait" | "write_stdin" | "sleep" => Operation::Command,
        "spawn_agent"
        | "wait_agent"
        | "send_message"
        | "followup_task"
        | "interrupt_agent"
        | "send_message_to_user_async" => Operation::Subagent,
        "request_user_input_async"
        | "update_goal"
        | "get_goal"
        | "get_task_brief"
        | "list_agents"
        | "whoami"
        | "list_work_cards" => Operation::Other,
        _ => return None,
    })
}

fn classify_claude_tool(name: &str, input: &Value) -> Operation {
    match name {
        "Read" | "NotebookRead" => Operation::Read,
        "Grep" | "Glob" | "LS" => Operation::Search,
        "Edit" | "Write" | "MultiEdit" | "NotebookEdit" => Operation::Write,
        "Bash" | "BashOutput" => classify_command(
            input
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        ),
        "WebSearch" | "WebFetch" => Operation::Web,
        "Task" | "Agent" => Operation::Subagent,
        name if name.starts_with("mcp__") => Operation::Mcp,
        _ => Operation::Other,
    }
}

fn claude_counts_as_prompt(value: &Value) -> bool {
    if value.get("isMeta").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    if value.get("isCompactSummary").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    let Some(content) = value.pointer("/message/content") else {
        return false;
    };
    let text = match content {
        Value::String(text) => text.clone(),
        Value::Array(items) => {
            if !items
                .iter()
                .any(|block| block.get("type").and_then(Value::as_str) == Some("text"))
            {
                return false;
            }
            items
                .iter()
                .filter_map(|block| block.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n")
        }
        _ => return false,
    };
    if text.trim().is_empty() {
        return false;
    }
    if text.contains("<local-command-caveat>") || text.contains("<command-name>") {
        return false;
    }
    true
}

fn parse_codex_rollout(path: &Path) -> Option<ParsedUsage> {
    let content = fs::read_to_string(path).ok()?;
    let mut out = ParsedUsage::default();
    let mut model: Option<String> = None;
    let mut item_ops_seen = false;
    let mut exec_inputs: Vec<String> = Vec::new();
    let mut deferred_calls: Vec<(String, String)> = Vec::new();

    for line in content.lines() {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if let Some(timestamp) = value
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(parse_timestamp)
        {
            out.updated_at = Some(
                out.updated_at
                    .map_or(timestamp, |current| current.max(timestamp)),
            );
        }
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let payload = value.get("payload").unwrap_or(&Value::Null);
        match kind {
            "session_meta" => {
                if model.is_none() {
                    model = payload
                        .get("model")
                        .and_then(Value::as_str)
                        .map(|value| value.to_string())
                        .or_else(|| {
                            payload
                                .pointer("/thread_settings/model")
                                .and_then(Value::as_str)
                                .map(|value| value.to_string())
                        });
                }
            }
            "event_msg" => match payload
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
            {
                "thread_settings_applied" => {
                    if let Some(value) = payload
                        .pointer("/thread_settings/model")
                        .and_then(Value::as_str)
                        && !value.is_empty()
                    {
                        model = Some(value.to_string());
                    }
                }
                "task_started" => out.turns += 1,
                "token_count" => {
                    if let Some(last) = payload.pointer("/info/last_token_usage") {
                        out.tokens.add(&codex_token_counts(last));
                        out.steps += 1;
                    }
                }
                "item_completed" => {
                    if let Some(item) = payload.get("item")
                        && classify_codex_item(item, &mut out)
                    {
                        item_ops_seen = true;
                    }
                }
                _ => {}
            },
            "response_item" => {
                match payload
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                {
                    "function_call" => {
                        let name = payload
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        let args = payload
                            .get("arguments")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        if !name.is_empty() {
                            deferred_calls.push((name, args));
                        }
                    }
                    "custom_tool_call" => {
                        let name = payload
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        if name == "exec" {
                            if let Some(input) = payload.get("input").and_then(Value::as_str) {
                                exec_inputs.push(input.to_string());
                            }
                        } else if !name.is_empty() {
                            deferred_calls.push((
                                name,
                                payload
                                    .get("input")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string(),
                            ));
                        }
                    }
                    "local_shell_call" => {
                        let command = payload
                            .pointer("/action/command")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        deferred_calls.push(("shell".to_string(), command));
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    if item_ops_seen {
        for (name, args) in &deferred_calls {
            if let Some(operation) = classify_extra_function(name, args) {
                out.bump(operation);
            }
        }
    } else {
        for input in &exec_inputs {
            classify_exec_input(input, &mut out);
        }
        for (name, args) in &deferred_calls {
            if let Some(operation) = classify_function_call(name, args) {
                out.bump(operation);
            }
        }
    }

    if out.tokens.total_tokens == 0 {
        out.tokens.total_tokens = out
            .tokens
            .input_tokens
            .saturating_add(out.tokens.output_tokens);
    }
    if out.steps == 0 && out.tokens.total_tokens > 0 {
        out.steps = 1;
    }

    let model = model
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "unknown".to_string());
    let cost = estimate_cost(&model, &out.tokens, true);
    out.cost_usd = cost;
    out.cost_reported = false;
    out.models.insert(
        model,
        ModelPart {
            tokens: out.tokens,
            cost_usd: cost,
            cost_reported: false,
        },
    );
    Some(out)
}

fn parse_claude_transcript(path: &Path) -> Option<ParsedUsage> {
    let content = fs::read_to_string(path).ok()?;
    let mut out = ParsedUsage::default();
    let mut assistant_tokens = TokenCounts::default();
    let mut reported: Option<(f64, BTreeMap<String, ModelPart>)> = None;
    let mut last_model: Option<String> = None;

    for line in content.lines() {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if let Some(timestamp) = value
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(parse_timestamp)
        {
            out.updated_at = Some(
                out.updated_at
                    .map_or(timestamp, |current| current.max(timestamp)),
            );
        }
        match value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            "assistant" => {
                let message = value.get("message").unwrap_or(&Value::Null);
                if let Some(model) = message.get("model").and_then(Value::as_str)
                    && !model.is_empty()
                    && model != "<synthetic>"
                {
                    last_model = Some(model.to_string());
                }
                if let Some(usage) = message.get("usage") {
                    let counts = claude_token_counts(usage);
                    if !counts.is_empty() {
                        assistant_tokens.add(&counts);
                        out.steps += 1;
                    }
                }
                if let Some(blocks) = message.get("content").and_then(Value::as_array) {
                    for block in blocks {
                        if block.get("type").and_then(Value::as_str) == Some("tool_use") {
                            let name = block
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or_default();
                            let input = block.get("input").unwrap_or(&Value::Null);
                            out.bump(classify_claude_tool(name, input));
                        }
                    }
                }
            }
            "user" => {
                if claude_counts_as_prompt(&value) {
                    out.turns += 1;
                }
            }
            "cost-state" => {
                let total_cost = value
                    .get("totalCostUSD")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                let mut parts = BTreeMap::new();
                if let Some(map) = value.get("modelUsage").and_then(Value::as_object) {
                    for (model, usage) in map {
                        parts.insert(
                            model.clone(),
                            ModelPart {
                                tokens: claude_model_usage_counts(usage),
                                cost_usd: usage
                                    .get("costUSD")
                                    .and_then(Value::as_f64)
                                    .unwrap_or(0.0),
                                cost_reported: true,
                            },
                        );
                    }
                }
                reported = Some((total_cost, parts));
            }
            _ => {}
        }
    }

    if let Some((total_cost, parts)) = reported {
        let mut tokens = TokenCounts::default();
        for part in parts.values() {
            tokens.add(&part.tokens);
        }
        out.tokens = tokens;
        out.cost_usd = total_cost;
        out.cost_reported = true;
        out.models = parts;
    } else {
        out.tokens = assistant_tokens;
        let model = last_model
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "unknown".to_string());
        let cost = estimate_cost(&model, &out.tokens, false);
        out.cost_usd = cost;
        out.cost_reported = false;
        out.models.insert(
            model,
            ModelPart {
                tokens: out.tokens,
                cost_usd: cost,
                cost_reported: false,
            },
        );
    }

    if out.tokens.total_tokens == 0 {
        out.tokens.total_tokens = out
            .tokens
            .input_tokens
            .saturating_add(out.tokens.output_tokens);
    }
    if out.steps == 0 && out.tokens.total_tokens > 0 {
        out.steps = 1;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn temp_file(name: &str, lines: &[&str]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("omni-usage-{}-{name}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("session.jsonl");
        let mut file = std::fs::File::create(&path).unwrap();
        for line in lines {
            writeln!(file, "{line}").unwrap();
        }
        path
    }

    #[test]
    fn parses_codex_tokens_and_operations() {
        let path = temp_file(
            "codex",
            &[
                r#"{"timestamp":"2026-12-01T00:00:00Z","type":"session_meta","payload":{"id":"s1","cwd":"/tmp/proj"}}"#,
                r#"{"timestamp":"2026-12-01T00:00:01Z","type":"event_msg","payload":{"type":"thread_settings_applied","thread_settings":{"model":"gpt-6.2-sol"}}}"#,
                r#"{"timestamp":"2026-12-01T00:00:02Z","type":"event_msg","payload":{"type":"task_started"}}"#,
                r#"{"timestamp":"2026-12-01T00:00:03Z","type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":1000,"cached_input_tokens":400,"cache_write_input_tokens":0,"output_tokens":100,"reasoning_output_tokens":20,"total_tokens":1100}}}}"#,
                r#"{"timestamp":"2026-12-01T00:00:04Z","type":"event_msg","payload":{"type":"item_completed","item":{"type":"CommandExecution","id":"c1","command":["bash","-lc","rg needle src"]}}}"#,
                r#"{"timestamp":"2026-12-01T00:00:05Z","type":"event_msg","payload":{"type":"item_completed","item":{"type":"CommandExecution","id":"c2","command":["bash","-lc","cat src/main.rs"]}}}"#,
                r#"{"timestamp":"2026-12-01T00:00:06Z","type":"event_msg","payload":{"type":"item_completed","item":{"type":"FileChange","id":"f1"}}}"#,
                r#"{"timestamp":"2026-12-01T00:00:07Z","type":"event_msg","payload":{"type":"item_completed","item":{"type":"WebSearch","id":"w1"}}}"#,
                r#"{"timestamp":"2026-12-01T00:00:08Z","type":"event_msg","payload":{"type":"item_completed","item":{"type":"McpToolCall","id":"m1"}}}"#,
            ],
        );
        let parsed = parse_codex_rollout(&path).expect("parse");
        assert_eq!(parsed.tokens.input_tokens, 1000);
        assert_eq!(parsed.tokens.cached_input_tokens, 400);
        assert_eq!(parsed.tokens.output_tokens, 100);
        assert_eq!(parsed.tokens.total_tokens, 1100);
        assert_eq!(parsed.turns, 1);
        assert_eq!(parsed.operations.get(&Operation::Search), Some(&1));
        assert_eq!(parsed.operations.get(&Operation::Read), Some(&1));
        assert_eq!(parsed.operations.get(&Operation::Write), Some(&1));
        assert_eq!(parsed.operations.get(&Operation::Web), Some(&1));
        assert_eq!(parsed.operations.get(&Operation::Mcp), Some(&1));
        assert!(parsed.models.contains_key("gpt-6.2-sol"));
        assert!(!parsed.cost_reported);
        assert!(parsed.cost_usd > 0.0);
    }

    #[test]
    fn parses_claude_reported_cost_and_operations() {
        let path = temp_file(
            "claude",
            &[
                r#"{"timestamp":"2026-12-02T00:00:00Z","type":"user","sessionId":"c1","cwd":"/tmp/app","message":{"content":"fix the bug"}}"#,
                r#"{"timestamp":"2026-12-02T00:00:01Z","type":"assistant","sessionId":"c1","cwd":"/tmp/app","message":{"model":"claude-opus-5-5","usage":{"input_tokens":200,"cache_read_input_tokens":3000,"cache_creation_input_tokens":500,"output_tokens":400},"content":[{"type":"tool_use","name":"Read","input":{"file_path":"a.rs"}},{"type":"tool_use","name":"Edit","input":{"file_path":"a.rs"}},{"type":"tool_use","name":"Bash","input":{"command":"rg foo src"}}]}}"#,
                r#"{"timestamp":"2026-12-02T00:00:02Z","type":"cost-state","totalCostUSD":1.25,"modelUsage":{"claude-opus-5-5":{"inputTokens":200,"outputTokens":400,"cacheReadInputTokens":3000,"cacheCreationInputTokens":500,"thinkingTokens":50,"costUSD":1.25}}}"#,
            ],
        );
        let parsed = parse_claude_transcript(&path).expect("parse");
        assert!(parsed.cost_reported);
        assert!((parsed.cost_usd - 1.25).abs() < f64::EPSILON);
        assert_eq!(parsed.turns, 1);
        assert_eq!(parsed.operations.get(&Operation::Read), Some(&1));
        assert_eq!(parsed.operations.get(&Operation::Write), Some(&1));
        assert_eq!(parsed.operations.get(&Operation::Search), Some(&1));
        let model = parsed.models.get("claude-opus-5-5").expect("model");
        assert_eq!(model.tokens.total_tokens, 4100);
        assert!(model.cost_reported);
    }

    #[test]
    fn classifies_common_shell_commands() {
        assert_eq!(classify_command("rg TODO src"), Operation::Search);
        assert_eq!(classify_command("grep -rn foo ."), Operation::Search);
        assert_eq!(classify_command("cat README.md"), Operation::Read);
        assert_eq!(classify_command("sed -n '1,20p' a.rs"), Operation::Read);
        assert_eq!(classify_command("sed -i 's/a/b/' a.rs"), Operation::Write);
        assert_eq!(classify_command("cargo test"), Operation::Command);
        assert_eq!(classify_command("curl https://example.com"), Operation::Web);
    }
}

#[cfg(test)]
mod real_data_smoke {
    use super::*;

    #[test]
    #[ignore]
    fn summarize_real_home() {
        let summary = compute_usage(UsageQuery::default());
        eprintln!(
            "sessions={} tokens={} cost={:.4} models={:?} ops={:?}",
            summary.totals.sessions,
            summary.totals.tokens.total_tokens,
            summary.totals.cost_usd,
            summary
                .models
                .iter()
                .map(|m| (m.model.clone(), m.tokens.total_tokens, m.cost_usd))
                .collect::<Vec<_>>(),
            summary
                .operations
                .iter()
                .map(|o| (o.kind.clone(), o.calls))
                .collect::<Vec<_>>(),
        );
        assert!(summary.totals.sessions > 0);
    }
}

impl UsageQuery {
    fn cache_key(&self) -> String {
        format!(
            "{}|{}|{}|{}|{:?}|{}",
            self.since
                .map(|value| value.to_rfc3339())
                .unwrap_or_default(),
            self.until
                .map(|value| value.to_rfc3339())
                .unwrap_or_default(),
            self.project_id.clone().unwrap_or_default(),
            self.session_id.clone().unwrap_or_default(),
            self.agent,
            self.model.clone().unwrap_or_default(),
        )
    }
}

static SUMMARY_CACHE: OnceLock<Mutex<HashMap<String, (Instant, UsageSummary)>>> = OnceLock::new();

pub fn compute_usage_cached(query: UsageQuery) -> UsageSummary {
    let key = query.cache_key();
    let cache = SUMMARY_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = cache.lock()
        && let Some((cached_at, summary)) = guard.get(&key)
        && cached_at.elapsed() < Duration::from_secs(20)
    {
        return summary.clone();
    }
    let summary = compute_usage(query);
    if let Ok(mut guard) = cache.lock() {
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key, (Instant::now(), summary.clone()));
    }
    summary
}
