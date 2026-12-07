use super::*;

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Proposal {
    pub client_id: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
    pub changes: Vec<Change>,
    pub cancelled: bool,
    #[serde(default)]
    pub execution_id: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Change {
    pub key: String,
    pub label: String,
    pub scope: String,
    pub before: Value,
    pub value: Value,
    pub status: String,
    pub error: Option<String>,
    #[serde(default)]
    pub sensitive: bool,
    #[serde(default)]
    pub clear_secret: bool,
    #[serde(default)]
    pub before_revision: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Update {
    key: String,
    #[serde(default)]
    value: Value,
    #[serde(default)]
    reset: bool,
}

pub(super) const PROMPT: &str = r#"settings_catalog is the authoritative list of settings, current values, scopes and defaults. It includes this device's app preferences, current Bridge configuration and selected-project settings. Answer queries from it, including read-only/secret configuration status. For an explicit latest-user edit propose settings_updates:[{"key":"exact catalog key","value":the typed new value,"reset":false}]. Use reset:true for restoring a listed default. Propose only editable keys explicitly requested by the latest user. Every update, including toggles, batch edits and reset, requires a user-operated confirmation; never claim it has been written. Preserve unrelated settings. Do not put proposals in change; use change:null with settings_updates. Do not include secrets in replies or proposals. For sensitive fields, return value:null and ask the user to enter the new credential in the masked confirmation field; use reset:true only when explicitly asked to clear it. Never repeat credentials supplied in user text. A settings proposal keeps session_action=null, task_action=null and dispatch=[]. For queries use settings_updates:[]."#;

fn sensitive(key: &str) -> bool {
    let key = key.to_lowercase();
    [
        "api_key",
        "secret",
        "token",
        "password",
        "authorization",
        "client_key",
        "private_key",
        "apikey",
    ]
    .iter()
    .any(|part| key.contains(part))
}

fn secret_revision(key: &str, value: &Value) -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("{key}\0{}", value.as_str().unwrap_or_default()).as_bytes())
    )
}

fn label(key: &str) -> String {
    let field = key.rsplit('/').next().unwrap_or(key);
    match field {
        "enabled" => "启用",
        "base_url" => "服务地址",
        "api_key" => "访问密钥",
        "model" => "模型",
        "max_risk" => "自动审批风险上限",
        "prompt" | "approval_prompt" => "审批说明",
        "recent_days" => "未参与会话的最近天数",
        "max_sessions" => "未参与会话的数量上限",
        "include_other_sessions" => "包含未参与的会话",
        "name" => "名称",
        "priority" => "优先级",
        "format" => "接口格式",
        "command" => "启动命令",
        "args" => "启动参数",
        "model_providers" => "模型服务列表",
        "acp_servers" => "ACP 服务列表",
        _ => field,
    }
    .into()
}

fn leaves(prefix: &str, value: &Value, defaults: &Value, result: &mut Vec<Value>) {
    if let Some(object) = value.as_object() {
        for (key, value) in object {
            leaves(
                &format!("{prefix}/{}", key.replace('~', "~0").replace('/', "~1")),
                value,
                &defaults[key],
                result,
            );
        }
    } else if let Some(array) = value.as_array().filter(|array| !array.is_empty()) {
        for (index, value) in array.iter().enumerate() {
            leaves(
                &format!("{prefix}/{index}"),
                value,
                &defaults[index],
                result,
            );
        }
    } else {
        let secret = sensitive(prefix);
        result.push(json!({"key":prefix,"label":label(prefix),"scope":if prefix.starts_with("bridge/"){"当前 Bridge"}else{"当前项目"},
            "value":if secret {json!(if value.as_str().is_some_and(|value|!value.is_empty()){"已配置"}else{"未配置"})}else{value.clone()},
            "editable":!prefix.ends_with("/id"),"sensitive":secret,"revision":if secret{Some(secret_revision(prefix,value))}else{None},
            "default_value":if secret{Value::Null}else{defaults.clone()}}));
    }
}

pub(super) async fn catalog(
    state: &AppState,
    query: &ScopeQuery,
    client: &Value,
) -> Result<Vec<Value>, String> {
    let settings = bridge_document(&state.bridge_settings().await)?;
    let defaults = bridge_document(&crate::bridge_settings::BridgeSettings::default())?;
    let mut result = Vec::new();
    result.push(json!({"key":"bridge/version","label":"Bridge 版本","scope":"当前 Bridge","value":env!("CARGO_PKG_VERSION"),"editable":false}));
    for key in ["ai_approval", "model_providers", "acp_servers"] {
        leaves(
            &format!("bridge/{key}"),
            &settings[key],
            &defaults[key],
            &mut result,
        );
    }
    if let Some(id) = &query.project_id {
        let current = state.project_ai_approval_settings(id).await?;
        leaves(
            "project",
            &json!({"approval_prompt":current.prompt}),
            &json!({"approval_prompt":""}),
            &mut result,
        );
    }
    let memory = state.workspace_agent.memory.lock().await;
    result.push(json!({"key":"assistant/task_analysis_prompt","label":"任务分析提示词","scope":"当前 Bridge",
        "value":analysis_settings::prompt(&memory),"default_value":analysis_settings::DEFAULT_PROMPT,"editable":true}));
    let scope = memory
        .scopes
        .get(&scope_key(query))
        .cloned()
        .unwrap_or_default();
    leaves(
        "assistant/analysis_scope",
        &json!(scope),
        &json!(AnalysisScope::default()),
        &mut result,
    );
    for item in &mut result {
        if item["key"]
            .as_str()
            .is_some_and(|key| key.starts_with("assistant/analysis_scope/"))
        {
            item["scope"] = json!(if query.project_id.is_some() {
                "当前项目"
            } else {
                "当前工作区"
            });
        }
    }
    if let Some(items) = client.as_array() {
        for item in items {
            if item["key"].as_str().is_some_and(|key| {
                key.starts_with("app/")
                    || key.starts_with("external/speech/")
                    || key.starts_with("external/mcp/")
            }) {
                result.push(item.clone());
            }
        }
    }
    Ok(result)
}

fn bridge_document(settings: &crate::bridge_settings::BridgeSettings) -> Result<Value, String> {
    let mut value = serde_json::to_value(settings).map_err(|error| error.to_string())?;
    value["ai_approval"]["api_key"] = json!(settings.ai_approval.api_key);
    for (index, provider) in settings.model_providers.iter().enumerate() {
        value["model_providers"][index]["api_key"] = json!(provider.api_key);
    }
    Ok(value)
}

pub(super) fn prepare(
    updates: Vec<Update>,
    catalog: &[Value],
    client_id: Option<String>,
) -> Result<Option<Proposal>, String> {
    if updates.is_empty() {
        return Ok(None);
    }
    if updates.len() > 32 {
        return Err("At most 32 setting changes per confirmation".into());
    }
    if updates.len() > 1 && updates.iter().any(|update| connection_setting(&update.key)) {
        return Err("Connection settings must be reviewed and changed separately".into());
    }
    let mut used = HashSet::new();
    let mut changes = Vec::new();
    for update in updates {
        let item = catalog
            .iter()
            .find(|item| item["key"] == update.key)
            .ok_or("Unknown setting")?;
        if item["editable"] != true || !used.insert(update.key.clone()) {
            return Err("Setting is read-only or repeated".into());
        }
        let secret = sensitive(&update.key);
        let value = if secret {
            json!(if update.reset {
                "清除密钥"
            } else {
                "通过遮蔽输入设置新密钥"
            })
        } else if update.reset {
            item["default_value"].clone()
        } else {
            update.value
        };
        let before = &item["value"];
        if !secret && contains_credential(&value) {
            return Err("Use the masked credential fields for credentials".into());
        }
        if !same_type(before, &value) {
            return Err(format!("Invalid value type for {}", update.key));
        }
        if !value.is_null()
            && ((item["value_type"] == "number_or_null" && !value.is_number())
                || (item["value_type"] == "string_or_null" && !value.is_string()))
        {
            return Err(format!("Invalid value type for {}", update.key));
        }
        if item["allowed_values"]
            .as_array()
            .is_some_and(|values| !values.contains(&value))
        {
            return Err(format!("Unsupported value for {}", update.key));
        }
        changes.push(Change {
            key: update.key,
            label: item["label"].as_str().unwrap_or_default().into(),
            scope: item["scope"].as_str().unwrap_or_default().into(),
            before: before.clone(),
            value,
            status: "pending".into(),
            error: None,
            sensitive: secret,
            clear_secret: secret && update.reset,
            before_revision: item["revision"].as_str().map(str::to_owned),
        });
    }
    Ok(Some(Proposal {
        client_id,
        project_id: None,
        changes,
        cancelled: false,
        execution_id: None,
    }))
}

pub(super) fn legacy_updates(change: SettingsChange) -> Vec<Update> {
    let mut updates = Vec::new();
    if let Some(scope) = change.analysis_scope {
        for (key, value) in [
            (
                "include_other_sessions",
                json!(scope.include_other_sessions),
            ),
            ("recent_days", json!(scope.recent_days)),
            ("max_sessions", json!(scope.max_sessions)),
        ] {
            updates.push(Update {
                key: format!("assistant/analysis_scope/{key}"),
                value,
                reset: false,
            });
        }
    }
    if let Some(prompt) = change.project_approval_prompt {
        updates.push(Update {
            key: "project/approval_prompt".into(),
            value: json!(prompt),
            reset: false,
        });
    }
    updates
}

pub(super) fn redact_reply(reply: &mut String, updates: &[Update]) {
    for update in updates.iter().filter(|update| sensitive(&update.key)) {
        if let Some(value) = update.value.as_str().filter(|value| !value.is_empty()) {
            *reply = reply.replace(value, "[credential hidden]");
        }
    }
}

fn same_type(before: &Value, after: &Value) -> bool {
    (before.is_null() || after.is_null())
        || (before.is_boolean() && after.is_boolean())
        || (before.is_string() && after.is_string())
        || (before.is_number() && after.is_number())
        || (before.is_array() && after.is_array())
        || (before.is_object() && after.is_object())
}

fn same_value(before: &Value, after: &Value) -> bool {
    if before.is_number() && after.is_number() {
        before.as_f64() == after.as_f64()
    } else {
        before == after
    }
}

fn contains_credential(value: &Value) -> bool {
    match value {
        Value::Object(object) => object.iter().any(|(key, value)| {
            (sensitive(key) && value.as_str().is_some_and(|value| !value.is_empty()))
                || contains_credential(value)
        }),
        Value::Array(array) => array.iter().any(contains_credential),
        _ => false,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Decision {
    pub confirm: bool,
    #[serde(default)]
    pub local_results: HashMap<String, String>,
    #[serde(default)]
    pub client_settings: Value,
    #[serde(default)]
    pub secret_values: HashMap<String, String>,
    #[serde(default)]
    pub prepare: bool,
    #[serde(default)]
    pub execution_id: Option<String>,
}

fn connection_setting(key: &str) -> bool {
    key == "app/bridge_url" || key.starts_with("app/relay/") || key == "app/bridge_token"
}

pub(super) fn routes() -> Router<Arc<AppState>> {
    Router::new().route("/workspace-agent/chat/{id}/settings", post(apply))
}

async fn write(state: &AppState, query: &ScopeQuery, change: &Change) -> Result<(), String> {
    if let Some(path) = change.key.strip_prefix("bridge/") {
        state
            .settings_store()
            .try_update(|settings| {
                let mut document = bridge_document(settings).map_err(anyhow::Error::msg)?;
                let target = document
                    .pointer_mut(&format!("/{path}"))
                    .ok_or_else(|| anyhow::anyhow!("Setting no longer exists"))?;
                let unchanged = if change.sensitive {
                    change.before_revision.as_deref()
                        == Some(secret_revision(&change.key, target).as_str())
                } else {
                    target == &change.before
                };
                if !unchanged {
                    return Err(anyhow::anyhow!("Setting changed before write"));
                }
                *target = change.value.clone();
                let next: crate::bridge_settings::BridgeSettings =
                    serde_json::from_value(document)?;
                crate::bridge_settings::validate_model_provider_update(
                    &next.model_providers,
                    &settings.model_providers,
                )
                .map_err(anyhow::Error::msg)?;
                crate::bridge_settings::validate_acp_servers(&next.acp_servers)
                    .map_err(anyhow::Error::msg)?;
                *settings = next;
                Ok(())
            })
            .await
            .map_err(|error| error.to_string())?;
    } else if change.key == "project/approval_prompt" {
        let project = state
            .list_projects()
            .await
            .into_iter()
            .find(|project| Some(&project.id) == query.project_id.as_ref())
            .ok_or("Select a project")?;
        let prompt = change.value.as_str().ok_or("Invalid prompt")?;
        if prompt.chars().count() > 16000 {
            return Err("Prompt is too long".into());
        }
        state
            .settings_store()
            .try_update(|settings| {
                let current = settings
                    .project_ai_approval
                    .entry(project.root_path)
                    .or_default();
                if json!(current.prompt) != change.before {
                    return Err(anyhow::anyhow!("Setting changed before write"));
                }
                current.prompt = prompt.into();
                Ok(())
            })
            .await
            .map_err(|error| error.to_string())?;
    } else {
        let mut memory = state.workspace_agent.memory.lock().await;
        let mut next = memory.clone();
        if change.key == "assistant/task_analysis_prompt" {
            if json!(analysis_settings::prompt(&next)) != change.before {
                return Err("Setting changed before write".into());
            }
            let prompt = change.value.as_str().ok_or("Invalid prompt")?.trim();
            if prompt.chars().count() > 12000 {
                return Err("Prompt is too long".into());
            }
            next.task_analysis_prompt = (!prompt.is_empty()
                && prompt != analysis_settings::DEFAULT_PROMPT)
                .then(|| prompt.into());
        } else if let Some(key) = change.key.strip_prefix("assistant/analysis_scope/") {
            let mut scope = json!(
                next.scopes
                    .get(&scope_key(query))
                    .cloned()
                    .unwrap_or_default()
            );
            if scope[key] != change.before {
                return Err("Setting changed before write".into());
            }
            *scope.get_mut(key).ok_or("Unknown analysis setting")? = change.value.clone();
            let scope: AnalysisScope =
                serde_json::from_value(scope).map_err(|error| error.to_string())?;
            scope.validate()?;
            next.scopes.insert(scope_key(query), scope);
        } else {
            return Err("Unknown setting".into());
        }
        state.workspace_agent.save(&next).await?;
        *memory = next;
    }
    Ok(())
}

pub(super) async fn apply(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    Query(query): Query<ScopeQuery>,
    Path(id): Path<String>,
    Json(decision): Json<Decision>,
) -> Result<Json<ApiResponse<Value>>, ApiError> {
    crate::api::authorize_request(&headers, &state).await?;
    let query = client_scope(&headers, &state, query).await?;
    let _guard = state.workspace_agent.chat_lock.lock().await;
    let scoped_lock = client_scope::chat_lock(&state, &query).await;
    let _scoped_guard = match &scoped_lock {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };
    let mut proposal = {
        let memory = state.workspace_agent.memory.lock().await;
        memory
            .chats
            .get(&chat_scope_key(&query))
            .and_then(|entries| entries.iter().find(|entry| entry.id == id))
            .and_then(|entry| entry.managed_settings.clone())
            .ok_or_else(|| failure("Settings proposal not found".into()))?
    };
    let client_id = headers
        .get("x-omni-code-client-id")
        .and_then(|value| value.to_str().ok());
    if proposal.changes.iter().any(|change| {
        change.key.starts_with("project/") || change.key.starts_with("assistant/analysis_scope/")
    }) && proposal.project_id != query.project_id
    {
        return Err(failure("Select the proposal's original project".into()));
    }
    if proposal
        .changes
        .iter()
        .any(|change| change.key.starts_with("app/") || change.key.starts_with("external/"))
        && proposal.client_id.as_deref() != client_id
    {
        return Err(failure(
            "Confirm device settings on their original device".into(),
        ));
    }
    let device_changes = proposal
        .changes
        .iter()
        .any(|change| change.key.starts_with("app/") || change.key.starts_with("external/"));
    if !decision.confirm && proposal.execution_id.is_some() {
        return Err(failure(
            "This confirmed operation has started; retrieve its results before changing the plan"
                .into(),
        ));
    }
    if decision.prepare && decision.confirm && !proposal.cancelled {
        let operation = decision
            .execution_id
            .as_ref()
            .filter(|value| !value.is_empty() && value.len() <= 100)
            .ok_or_else(|| failure("Missing confirmation operation ID".into()))?;
        if let Some(existing) = &proposal.execution_id {
            if existing != operation {
                return Err(failure("This operation is already being processed".into()));
            }
        } else {
            let current = catalog(&state, &query, &decision.client_settings)
                .await
                .map_err(failure)?;
            let mut conflict = false;
            for change in proposal
                .changes
                .iter_mut()
                .filter(|change| change.status != "applied")
            {
                let item = current.iter().find(|item| item["key"] == change.key);
                let changed = item.is_none_or(|item| {
                    item["editable"] != true
                        || if change.sensitive {
                            item["revision"].as_str() != change.before_revision.as_deref()
                        } else {
                            !same_value(&item["value"], &change.before)
                        }
                });
                if changed {
                    conflict = true;
                    if let Some(item) = item {
                        change.before = item["value"].clone();
                        change.before_revision = item["revision"].as_str().map(str::to_owned);
                    }
                    change.status = "conflict".into();
                    change.error = Some("Current value changed; review and confirm again".into());
                }
            }
            if !conflict {
                proposal.execution_id = Some(operation.clone());
            }
        }
    } else if !decision.confirm {
        proposal.cancelled = true;
        for change in &mut proposal.changes {
            if change.status != "applied" {
                change.status = "cancelled".into();
            }
        }
    } else if !proposal.cancelled {
        if device_changes
            && !proposal
                .changes
                .iter()
                .all(|change| change.status == "applied")
            && (proposal.execution_id.is_none() || decision.execution_id != proposal.execution_id)
        {
            return Err(failure(
                "Validate the confirmation before applying device settings".into(),
            ));
        }
        for change in &mut proposal.changes {
            if change.status == "applied" {
                continue;
            }
            let current = catalog(&state, &query, &decision.client_settings)
                .await
                .map_err(failure)?;
            let item = current.iter().find(|item| item["key"] == change.key);
            let actual = item.map(|item| item["value"].clone());
            let revision = item
                .and_then(|item| item["revision"].as_str())
                .map(str::to_owned);
            if change.key.starts_with("app/") || change.key.starts_with("external/") {
                match decision.local_results.get(&change.key).map(String::as_str) {
                    Some("applied")
                        if change.sensitive
                            || actual
                                .as_ref()
                                .is_some_and(|actual| same_value(actual, &change.value)) =>
                    {
                        change.status = "applied".into();
                        change.error = None;
                    }
                    Some("conflict") => {
                        if let Some(value) = actual {
                            change.before = value;
                        }
                        change.before_revision = revision;
                        change.status = "conflict".into();
                        change.error =
                            Some("Current value changed; review and confirm again".into());
                    }
                    _ => {
                        change.status = "failed".into();
                        change.error = Some("Device settings were not saved".into());
                    }
                }
            } else if !actual
                .as_ref()
                .is_some_and(|actual| same_value(actual, &change.before))
                || (change.sensitive && revision != change.before_revision)
            {
                if let Some(value) = actual {
                    change.before = value;
                }
                change.before_revision = revision;
                change.status = "conflict".into();
                change.error = Some("Current value changed; review and confirm again".into());
            } else {
                let mut requested = change.clone();
                if change.sensitive {
                    let secret = if change.clear_secret {
                        Some(String::new())
                    } else {
                        decision
                            .secret_values
                            .get(&change.key)
                            .filter(|value| !value.is_empty())
                            .cloned()
                    };
                    let Some(secret) = secret else {
                        change.status = "failed".into();
                        change.error = Some("Enter the new credential in the masked field".into());
                        continue;
                    };
                    if secret.len() > 16000 {
                        change.status = "failed".into();
                        change.error = Some("Credential is too long".into());
                        continue;
                    }
                    requested.value = json!(secret);
                }
                match write(&state, &query, &requested).await {
                    Ok(()) => {
                        change.status = "applied".into();
                        change.error = None;
                    }
                    Err(error) if error == "Setting changed before write" => {
                        let current = catalog(&state, &query, &decision.client_settings)
                            .await
                            .map_err(failure)?;
                        if let Some(item) = current.iter().find(|item| item["key"] == change.key) {
                            change.before = item["value"].clone();
                            change.before_revision = item["revision"].as_str().map(str::to_owned);
                        }
                        change.status = "conflict".into();
                        change.error =
                            Some("Current value changed; review and confirm again".into());
                    }
                    Err(error) => {
                        change.status = "failed".into();
                        change.error = Some(error);
                    }
                }
            }
        }
        proposal.execution_id = None;
    }
    let mut memory = state.workspace_agent.memory.lock().await;
    let mut next = memory.clone();
    let entry = next
        .chats
        .get_mut(&chat_scope_key(&query))
        .and_then(|entries| entries.iter_mut().find(|entry| entry.id == id))
        .ok_or_else(|| failure("Proposal no longer exists".into()))?;
    entry.managed_settings = Some(proposal.clone());
    state.workspace_agent.save(&next).await.map_err(failure)?;
    *memory = next;
    Ok(Json(ApiResponse {
        data: json!(proposal),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn updates(value: Value) -> Vec<Update> {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn proposals_use_authoritative_before_values_and_defaults() {
        assert!(same_value(&json!(1), &json!(1.0)));
        assert!(!same_value(&json!(1), &json!(1.1)));
        let catalog = vec![
            json!({"key":"app/theme_mode","value":"dark","default_value":"system","editable":true,"label":"主题","scope":"本机"}),
        ];
        let result = prepare(
            updates(json!([{"key":"app/theme_mode","reset":true}])),
            &catalog,
            Some("device".into()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(result.changes[0].before, "dark");
        assert_eq!(result.changes[0].value, "system");
        assert_eq!(result.changes[0].status, "pending");
    }

    #[test]
    fn proposals_reject_read_only_keys_unknown_keys_duplicates_and_wrong_types() {
        let catalog = vec![
            json!({"key":"app/theme_mode","value":"dark","editable":true}),
            json!({"key":"bridge/api_key","value":"已配置","editable":false}),
        ];
        for requests in [
            json!([{"key":"unknown","value":true}]),
            json!([{"key":"bridge/api_key","value":"secret"}]),
            json!([{"key":"app/theme_mode","value":true}]),
            json!([{"key":"app/theme_mode","value":"light"},{"key":"app/theme_mode","value":"dark"}]),
        ] {
            assert!(prepare(updates(requests), &catalog, None).is_err());
        }
    }

    #[test]
    fn nested_configuration_catalog_does_not_expose_credentials() {
        let mut result = vec![];
        leaves(
            "bridge/ai_approval",
            &json!({"api_key":"private-token","enabled":true}),
            &json!({"api_key":"","enabled":false}),
            &mut result,
        );
        let secret = result
            .iter()
            .find(|item| item["key"] == "bridge/ai_approval/api_key")
            .unwrap();
        assert_eq!(secret["value"], "已配置");
        assert_eq!(secret["sensitive"], true);
        assert!(!json!(result).to_string().contains("private-token"));
    }

    #[tokio::test]
    async fn confirmed_updates_report_partial_results_and_refresh_conflicts_before_retry() {
        let root =
            std::env::temp_dir().join(format!("assistant-settings-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let mut state = AppState::new_with_paths_and_providers(
            root.join("settings.json"),
            root.join("runtime.json"),
            root.join("metadata.json"),
            crate::adapter::ProviderRegistry::from_map(HashMap::new()),
        )
        .await;
        state
            .set_client_auth_path_for_test(root.join("auth.json"))
            .await;
        let state = Arc::new(state);
        let auth = state
            .request_client_auth(crate::models::ClientAuthRequestInput {
                client_id: "device".into(),
                device_name: None,
                device_kind: None,
            })
            .await
            .unwrap();
        let token = state
            .approve_client_auth_for_test(&auth.request_id)
            .await
            .unwrap()
            .token
            .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        headers.insert("x-omni-code-client-id", "device".parse().unwrap());
        let query = ScopeQuery::default();
        for (index, requested, confirm) in [
            (
                0,
                json!([{"key":"assistant/task_analysis_prompt","value":"Only recognize bug fixes"},{"key":"assistant/analysis_scope/recent_days","value":0}]),
                true,
            ),
            (
                1,
                json!([{"key":"assistant/task_analysis_prompt","value":"Cancelled value"}]),
                false,
            ),
            (
                2,
                json!([{"key":"assistant/task_analysis_prompt","value":"Requested value"}]),
                true,
            ),
        ] {
            let catalog = catalog(&state, &query, &Value::Null).await.unwrap();
            let proposal = prepare(updates(requested), &catalog, Some("device".into())).unwrap();
            let id = format!("settings-{index}");
            {
                let mut memory = state.workspace_agent.memory.lock().await;
                memory
                    .chats
                    .entry(chat_scope_key(&query))
                    .or_default()
                    .push(ChatEntry {
                        id: id.clone(),
                        role: "assistant".into(),
                        content: "Review settings".into(),
                        presentation: Value::Null,
                        discussion: None,
                        session_operation: None,
                        managed_settings: proposal,
                        attachments: vec![],
                        proposal: None,
                        proposal_project_id: None,
                        applied: false,
                        task_action: None,
                        dispatch_request_id: None,
                    });
                if index == 2 {
                    memory.task_analysis_prompt = Some("Changed elsewhere".into());
                }
            }
            let decision = || {
                Json(Decision {
                    prepare: false,
                    execution_id: None,
                    confirm,
                    local_results: HashMap::new(),
                    client_settings: Value::Null,
                    secret_values: HashMap::new(),
                })
            };
            let result = apply(
                headers.clone(),
                State(state.clone()),
                Query(query.clone()),
                Path(id.clone()),
                decision(),
            )
            .await
            .unwrap()
            .0
            .data;
            match index {
                0 => {
                    assert_eq!(result["changes"][0]["status"], "applied");
                    assert_eq!(result["changes"][1]["status"], "failed");
                }
                1 => {
                    assert_eq!(result["cancelled"], true);
                    assert_eq!(
                        analysis_settings::prompt(&*state.workspace_agent.memory.lock().await),
                        "Only recognize bug fixes"
                    );
                }
                _ => {
                    assert_eq!(result["changes"][0]["status"], "conflict");
                    assert_eq!(result["changes"][0]["before"], "Changed elsewhere");
                    assert_eq!(
                        analysis_settings::prompt(&*state.workspace_agent.memory.lock().await),
                        "Changed elsewhere"
                    );
                    let retried = apply(
                        headers.clone(),
                        State(state.clone()),
                        Query(query.clone()),
                        Path(id),
                        decision(),
                    )
                    .await
                    .unwrap()
                    .0
                    .data;
                    assert_eq!(retried["changes"][0]["status"], "applied");
                }
            }
        }
        // Device writes require a persisted, exclusive confirmation first.
        let client = json!([
            {"key":"app/theme_mode","label":"Theme","scope":"本机","value":"system","editable":true,"default_value":"system"},
            {"key":"external/speech/filter/threshold","label":"Threshold","scope":"Bridge","value":0.5,"editable":true},
            {"key":"external/mcp/default/test/%2Fenabled","label":"MCP enabled","scope":"Bridge","value":true,"editable":true}
        ]);
        let device_catalog = catalog(&state, &query, &client).await.unwrap();
        assert!(
            device_catalog
                .iter()
                .any(|item| item["key"] == "external/mcp/default/test/%2Fenabled")
        );
        assert!(
            prepare(
                updates(json!([
                    {"key":"app/bridge_url","value":"http://other"},
                    {"key":"app/theme_mode","value":"dark"}
                ])),
                &device_catalog,
                Some("device".into())
            )
            .is_err()
        );
        for id in ["device-live", "device-cancelled"] {
            let proposal = prepare(
                updates(json!([{"key":"app/theme_mode","value":"dark"},{"key":"external/speech/filter/threshold","value":1}])),
                &device_catalog,
                Some("device".into()),
            )
            .unwrap();
            state.workspace_agent.memory.lock().await.chats.entry(chat_scope_key(&query)).or_default()
                .push(serde_json::from_value(json!({"id":id,"role":"assistant","content":"Review","managed_settings":proposal,"attachments":[],"applied":false})).unwrap());
        }
        let run = |id: &'static str, decision: Value| {
            apply(
                headers.clone(),
                State(state.clone()),
                Query(query.clone()),
                Path(id.into()),
                Json(serde_json::from_value(decision).unwrap()),
            )
        };
        let _ = run("device-cancelled", json!({"confirm":false}))
            .await
            .unwrap();
        let cancelled = run(
            "device-cancelled",
            json!({"confirm":true,"prepare":true,"execution_id":"old","client_settings":client}),
        )
        .await
        .unwrap()
        .0
        .data;
        assert_eq!(cancelled["cancelled"], true);
        assert!(cancelled["execution_id"].is_null());
        assert!(run("device-live",json!({"confirm":true,"local_results":{"app/theme_mode":"applied"},"client_settings":client})).await.is_err());
        let reserved = run(
            "device-live",
            json!({"confirm":true,"prepare":true,"execution_id":"one","client_settings":client}),
        )
        .await
        .unwrap()
        .0
        .data;
        assert_eq!(reserved["execution_id"], "one");
        assert!(run("device-live", json!({"confirm":false})).await.is_err());
        assert!(
            run(
                "device-live",
                json!({"confirm":true,"prepare":true,"execution_id":"two","client_settings":client})
            )
            .await
            .is_err()
        );
        let mut updated = client.clone();
        updated[0]["value"] = json!("dark");
        updated[1]["value"] = json!(1.0);
        let result=run("device-live",json!({"confirm":true,"execution_id":"one","local_results":{"app/theme_mode":"applied","external/speech/filter/threshold":"applied"},"client_settings":updated})).await.unwrap().0.data;
        assert_eq!(result["changes"][0]["status"], "applied");
        assert_eq!(result["changes"][1]["status"], "applied");
        assert!(result["execution_id"].is_null());
        let replay = run(
            "device-live",
            json!({"confirm":true,"execution_id":"one","client_settings":updated}),
        )
        .await
        .unwrap()
        .0
        .data;
        assert_eq!(replay["changes"][0]["status"], "applied");
        let restored = WorkspaceAgent::open(root.join("metadata.workspace-agent.json")).unwrap();
        assert_eq!(
            analysis_settings::prompt(&*restored.memory.lock().await),
            "Requested value"
        );
        let catalog = catalog(&state, &query, &Value::Null).await.unwrap();
        let proposal = prepare(
            updates(
                json!([{"key":"bridge/ai_approval/api_key","value":"model-supplied-credential"}]),
            ),
            &catalog,
            None,
        )
        .unwrap();
        assert!(
            !json!(proposal)
                .to_string()
                .contains("model-supplied-credential")
        );
        {
            let mut memory = state.workspace_agent.memory.lock().await;
            memory
                .chats
                .entry(chat_scope_key(&query))
                .or_default()
                .push(ChatEntry {
                    id: "credential".into(),
                    role: "assistant".into(),
                    content: "Use masked input".into(),
                    presentation: Value::Null,
                    discussion: None,
                    session_operation: None,
                    managed_settings: proposal,
                    attachments: vec![],
                    proposal: None,
                    proposal_project_id: None,
                    applied: false,
                    task_action: None,
                    dispatch_request_id: None,
                });
        }
        let confirmed = apply(
            headers,
            State(state.clone()),
            Query(query),
            Path("credential".into()),
            Json(Decision {
                prepare: false,
                execution_id: None,
                confirm: true,
                local_results: HashMap::new(),
                client_settings: Value::Null,
                secret_values: HashMap::from([(
                    "bridge/ai_approval/api_key".into(),
                    "masked-input-credential".into(),
                )]),
            }),
        )
        .await
        .unwrap()
        .0
        .data;
        assert_eq!(confirmed["changes"][0]["status"], "applied");
        assert!(!confirmed.to_string().contains("masked-input-credential"));
        assert_eq!(
            state.bridge_settings().await.ai_approval.api_key,
            "masked-input-credential"
        );
        assert!(
            !serde_json::to_string(&*state.workspace_agent.memory.lock().await)
                .unwrap()
                .contains("masked-input-credential")
        );
    }
}
