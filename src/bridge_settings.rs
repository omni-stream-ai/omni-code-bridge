use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, anyhow, bail};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD as BASE64, STANDARD_NO_PAD as BASE64_NO_PAD},
};
use chacha20poly1305::{
    Key, KeyInit, XChaCha20Poly1305, XNonce,
    aead::{Aead, Generate, Payload},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::sync::RwLock;
use zeroize::Zeroizing;

use crate::models::{AcpServerConfig, HeaderKeyValue, ModelProviderConfig};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiApprovalSettings {
    pub enabled: bool,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub api_key: String,
    pub model: String,
    pub max_risk: String,
    #[serde(default)]
    pub prompt: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProjectAiApprovalSettings {
    #[serde(default)]
    pub prompt: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProjectAiApprovalInput {
    #[serde(default)]
    pub prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiApprovalPromptInput {
    #[serde(default)]
    pub prompt: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentRuntimeLifecycle {
    Turn,
    Session,
}

impl Default for AgentRuntimeLifecycle {
    fn default() -> Self {
        Self::Session
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AgentRuntimePolicy {
    #[serde(default)]
    pub lifecycle: AgentRuntimeLifecycle,
    #[serde(default = "default_agent_runtime_idle_timeout")]
    pub idle_timeout_seconds: u64,
    #[serde(default = "default_agent_runtime_shutdown_grace")]
    pub shutdown_grace_seconds: u64,
    #[serde(default = "default_agent_runtime_max_processes")]
    pub max_processes_per_plugin: u32,
}

const fn default_agent_runtime_idle_timeout() -> u64 {
    600
}
const fn default_agent_runtime_shutdown_grace() -> u64 {
    5
}
const fn default_agent_runtime_max_processes() -> u32 {
    2
}

impl Default for AgentRuntimePolicy {
    fn default() -> Self {
        Self {
            lifecycle: AgentRuntimeLifecycle::default(),
            idle_timeout_seconds: default_agent_runtime_idle_timeout(),
            shutdown_grace_seconds: default_agent_runtime_shutdown_grace(),
            max_processes_per_plugin: default_agent_runtime_max_processes(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BridgeSettings {
    /// Last explicitly selected mode, copied only when creating a conversation.
    #[serde(default)]
    pub default_approval_mode: crate::models::ApprovalMode,
    pub ai_approval: AiApprovalSettings,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub project_ai_approval: BTreeMap<String, ProjectAiApprovalSettings>,
    /// Global model provider configurations (sorted by priority)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_providers: Vec<ModelProviderConfig>,
    /// Experimental ACP agent server configurations (sorted by priority)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acp_servers: Vec<AcpServerConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) built_in_plugins: BTreeMap<String, crate::built_in_plugins::PluginSettings>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) agent_runtime_plugins: BTreeMap<String, crate::agent_runtime_plugins::Installation>,
    #[serde(default)]
    pub agent_runtime_policy: AgentRuntimePolicy,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub agent_runtime_policy_overrides: BTreeMap<String, AgentRuntimePolicy>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BridgeSettingsInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ai_approval: Option<AiApprovalSettings>,
    /// Global model provider configurations (replaces existing list when set)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_providers: Option<Vec<ModelProviderConfig>>,
    /// ACP agent server configurations (replaces existing list when set)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_servers: Option<Vec<AcpServerConfig>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_runtime_policy: Option<AgentRuntimePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_runtime_policy_overrides: Option<BTreeMap<String, AgentRuntimePolicy>>,
}

pub struct BridgeSettingsStore {
    path: PathBuf,
    settings: RwLock<BridgeSettings>,
    load_error: Option<String>,
}

impl Default for AiApprovalSettings {
    fn default() -> Self {
        Self {
            enabled: env_bool("OMNI_CODE_AI_APPROVAL"),
            base_url: std::env::var("OMNI_CODE_AI_APPROVAL_BASE_URL")
                .unwrap_or_else(|_| "https://api.openai.com/v1".to_string()),
            api_key: std::env::var("OMNI_CODE_AI_APPROVAL_API_KEY")
                .or_else(|_| std::env::var("OPENAI_API_KEY"))
                .unwrap_or_default(),
            model: std::env::var("OMNI_CODE_AI_APPROVAL_MODEL")
                .unwrap_or_else(|_| "gpt-4.1-mini".to_string()),
            max_risk: std::env::var("OMNI_CODE_AI_APPROVAL_MAX_RISK")
                .unwrap_or_else(|_| "low".to_string()),
            prompt: String::new(),
        }
    }
}

impl Default for BridgeSettings {
    fn default() -> Self {
        Self {
            ai_approval: AiApprovalSettings::default(),
            project_ai_approval: BTreeMap::new(),
            default_approval_mode: Default::default(),
            model_providers: Vec::new(),
            acp_servers: Vec::new(),
            built_in_plugins: BTreeMap::new(),
            agent_runtime_plugins: BTreeMap::new(),
            agent_runtime_policy: AgentRuntimePolicy::default(),
            agent_runtime_policy_overrides: BTreeMap::new(),
        }
    }
}

impl BridgeSettingsStore {
    #[allow(dead_code)]
    pub async fn load_from_path(path: PathBuf) -> Self {
        let (settings, needs_migration, load_error) =
            match load_settings_with_migration_state(&path).await {
                Ok(Some((settings, needs_migration))) => (settings, needs_migration, None),
                Ok(None) => (BridgeSettings::default(), false, None),
                Err(error) => {
                    eprintln!(
                        "failed to load bridge settings at {}: {error}",
                        path.display()
                    );
                    (BridgeSettings::default(), false, Some(error.to_string()))
                }
            };
        if needs_migration {
            if let Err(error) = write_settings(&path, &settings).await {
                eprintln!(
                    "failed to encrypt bridge settings at {}: {error}",
                    path.display()
                );
            }
        }
        Self {
            path,
            settings: RwLock::new(settings),
            load_error,
        }
    }

    pub async fn load_from_path_strict(path: PathBuf) -> Result<Self> {
        let (settings, needs_migration) = load_settings_with_migration_state(&path)
            .await?
            .unwrap_or_default();
        if needs_migration {
            write_settings(&path, &settings).await.with_context(|| {
                format!(
                    "failed to encrypt plaintext bridge settings at {}",
                    path.display()
                )
            })?;
        }
        validate_bridge_settings(&settings).map_err(anyhow::Error::msg)?;
        Ok(Self {
            path,
            settings: RwLock::new(settings),
            load_error: None,
        })
    }

    pub async fn get(&self) -> BridgeSettings {
        self.settings.read().await.clone()
    }

    pub(crate) fn agent_plugin_root(&self) -> PathBuf {
        self.path.with_file_name("agent-runtime-plugins")
    }

    pub async fn update<F>(&self, update: F) -> Result<BridgeSettings>
    where
        F: FnOnce(&mut BridgeSettings),
    {
        self.ensure_writable()?;
        let mut settings = self.settings.write().await;
        let mut next = settings.clone();
        update(&mut next);
        write_settings(&self.path, &next).await?;
        *settings = next;
        Ok(settings.clone())
    }

    pub async fn try_update<F>(&self, update: F) -> Result<BridgeSettings>
    where
        F: FnOnce(&mut BridgeSettings) -> Result<()>,
    {
        self.ensure_writable()?;
        let mut settings = self.settings.write().await;
        let mut next = settings.clone();
        update(&mut next)?;
        write_settings(&self.path, &next).await?;
        *settings = next;
        Ok(settings.clone())
    }

    fn ensure_writable(&self) -> Result<()> {
        if let Some(error) = &self.load_error {
            return Err(anyhow!(
                "refusing to overwrite bridge settings that failed to load: {error}"
            ));
        }
        Ok(())
    }
}

const SECRET_PREFIX: &str = "enc:v1:";
const SECRET_KEY_ENV: &str = "OMNI_CODE_SECRET_KEY";

/// The master key lives next to the settings file so custom settings paths and
/// isolated test homes keep their own key. `settings.json` therefore uses
/// `settings.secrets.key`.
fn secret_key_path(settings_path: &Path) -> PathBuf {
    settings_path.with_extension("secrets.key")
}

struct SecretCipher {
    cipher: XChaCha20Poly1305,
}

impl SecretCipher {
    fn new(key_bytes: &[u8]) -> Result<Self> {
        let key = Key::try_from(key_bytes)
            .map_err(|_| anyhow!("Bridge secret key must be exactly 32 bytes"))?;
        Ok(Self {
            cipher: XChaCha20Poly1305::new(&key),
        })
    }

    fn encrypt(&self, aad: &str, value: &str) -> Result<String> {
        if value.is_empty() || value.starts_with(SECRET_PREFIX) {
            return Ok(value.to_string());
        }
        let nonce = XNonce::generate();
        let ciphertext = self
            .cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: value.as_bytes(),
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| anyhow!("failed to encrypt Bridge secret at {aad}"))?;
        Ok(format!(
            "{SECRET_PREFIX}{}:{}",
            BASE64.encode(nonce.as_slice()),
            BASE64.encode(ciphertext)
        ))
    }

    fn decrypt(&self, aad: &str, value: &str) -> Result<String> {
        if value.is_empty() {
            return Ok(String::new());
        }
        let Some(encoded) = value.strip_prefix(SECRET_PREFIX) else {
            return Ok(value.to_string());
        };
        let malformed = || anyhow!("malformed encrypted Bridge secret at {aad}");
        let (nonce, ciphertext) = encoded.split_once(':').ok_or_else(malformed)?;
        let nonce = BASE64.decode(nonce).map_err(|_| malformed())?;
        let nonce = XNonce::try_from(nonce.as_slice()).map_err(|_| malformed())?;
        let ciphertext = BASE64.decode(ciphertext).map_err(|_| malformed())?;
        let plaintext = self
            .cipher
            .decrypt(
                &nonce,
                Payload {
                    msg: ciphertext.as_slice(),
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| {
                anyhow!(
                    "failed to decrypt Bridge secret at {aad}; the master key does not match or the settings file was modified"
                )
            })?;
        String::from_utf8(plaintext).context("decrypted Bridge secret was not valid UTF-8")
    }
}

fn secret_key_from_text(text: &str, source: &str) -> Result<Zeroizing<Vec<u8>>> {
    let text = text.trim();
    if text.is_empty() {
        bail!("{source} is empty");
    }
    let bytes = BASE64
        .decode(text)
        .or_else(|_| BASE64_NO_PAD.decode(text))
        .map_err(|_| anyhow!("{source} must be a base64 encoded 32-byte key"))?;
    if bytes.len() != 32 {
        bail!("{source} must decode to 32 bytes, found {}", bytes.len());
    }
    Ok(Zeroizing::new(bytes))
}

fn secret_key_from_file_bytes(raw: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    if raw.len() == 32 {
        return Ok(Zeroizing::new(raw.to_vec()));
    }
    let text = std::str::from_utf8(raw).context("Bridge secret key file is not valid UTF-8")?;
    secret_key_from_text(text, "Bridge secret key")
}

fn secret_key_from_env() -> Result<Option<Zeroizing<Vec<u8>>>> {
    match std::env::var(SECRET_KEY_ENV) {
        Ok(value) => Ok(Some(secret_key_from_text(&value, SECRET_KEY_ENV)?)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            bail!("{SECRET_KEY_ENV} is not valid Unicode")
        }
    }
}

#[cfg(unix)]
async fn tighten_secret_key_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let Ok(metadata) = tokio::fs::metadata(path).await else {
        return;
    };
    if metadata.permissions().mode() & 0o077 == 0 {
        return;
    }
    let mut permissions = metadata.permissions();
    permissions.set_mode(0o600);
    let _ = tokio::fs::set_permissions(path, permissions).await;
}

async fn read_secret_key_file(path: &Path) -> Result<Option<Zeroizing<Vec<u8>>>> {
    match tokio::fs::read(path).await {
        Ok(raw) => {
            #[cfg(unix)]
            tighten_secret_key_permissions(path).await;
            Ok(Some(secret_key_from_file_bytes(&raw)?))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error)
            .with_context(|| format!("failed to read Bridge secret key: {}", path.display())),
    }
}

async fn load_secret_key(settings_path: &Path) -> Result<Option<Zeroizing<Vec<u8>>>> {
    if let Some(key) = secret_key_from_env()? {
        return Ok(Some(key));
    }
    read_secret_key_file(&secret_key_path(settings_path)).await
}

async fn create_secret_key_file(path: &Path, key: &[u8]) -> Result<bool> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await.with_context(|| {
            format!(
                "failed to create secret key directory: {}",
                parent.display()
            )
        })?;
    }
    let body = BASE64.encode(key);
    let result = async {
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(path).await?;
        file.write_all(body.as_bytes()).await?;
        file.sync_all().await?;
        Ok::<(), std::io::Error>(())
    }
    .await;
    match result {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(error)
            .with_context(|| format!("failed to write Bridge secret key: {}", path.display())),
    }
}

async fn load_or_create_secret_key(settings_path: &Path) -> Result<Zeroizing<Vec<u8>>> {
    if let Some(key) = load_secret_key(settings_path).await? {
        return Ok(key);
    }
    let key = Key::generate();
    let path = secret_key_path(settings_path);
    if create_secret_key_file(&path, key.as_slice()).await? {
        return Ok(Zeroizing::new(key.as_slice().to_vec()));
    }
    // Another process won the race to create the key; use the key that landed
    // on disk instead of overwriting it.
    load_secret_key(settings_path)
        .await?
        .ok_or_else(|| anyhow!("failed to create Bridge secret key: {}", path.display()))
}

fn apply_secret_fields(
    data: &mut Value,
    transform: &mut dyn FnMut(&mut String, &str) -> Result<()>,
) -> Result<()> {
    if let Some(fields) = data.get_mut("ai_approval").and_then(Value::as_object_mut) {
        if let Some(Value::String(value)) = fields.get_mut("api_key") {
            transform(value, "ai_approval.api_key")?;
        }
    }
    if let Some(providers) = data
        .get_mut("model_providers")
        .and_then(Value::as_array_mut)
    {
        for provider in providers {
            let Some(fields) = provider.as_object_mut() else {
                continue;
            };
            let id = fields
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if let Some(Value::String(value)) = fields.get_mut("api_key") {
                transform(value, &format!("model_providers.{id}.api_key"))?;
            }
        }
    }
    if let Some(servers) = data.get_mut("acp_servers").and_then(Value::as_array_mut) {
        for server in servers {
            let Some(fields) = server.as_object_mut() else {
                continue;
            };
            let id = fields
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if let Some(Value::String(value)) = fields.get_mut("auth_token") {
                transform(value, &format!("acp_servers.{id}.auth_token"))?;
            }
            for field in ["headers", "env"] {
                let Some(items) = fields.get_mut(field).and_then(Value::as_array_mut) else {
                    continue;
                };
                for item in items {
                    let Some(item) = item.as_object_mut() else {
                        continue;
                    };
                    let key = item
                        .get("key")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    if let Some(Value::String(value)) = item.get_mut("value") {
                        transform(value, &format!("acp_servers.{id}.{field}.{key}.value"))?;
                    }
                }
            }
        }
    }
    if let Some(plugins) = data
        .get_mut("agent_runtime_plugins")
        .and_then(Value::as_object_mut)
    {
        for (id, plugin) in plugins.iter_mut() {
            let Some(fields) = plugin.get_mut("acp").and_then(Value::as_object_mut) else {
                continue;
            };
            if let Some(Value::String(value)) = fields.get_mut("auth_token") {
                transform(value, &format!("agent_runtime_plugins.{id}.acp.auth_token"))?;
            }
        }
    }
    Ok(())
}

fn scan_secret_fields(data: &mut Value) -> (bool, bool) {
    let mut has_plaintext = false;
    let mut has_encrypted = false;
    let _ = apply_secret_fields(data, &mut |value, _aad| {
        if value.is_empty() {
            return Ok(());
        }
        if value.starts_with(SECRET_PREFIX) {
            has_encrypted = true;
        } else {
            has_plaintext = true;
        }
        Ok(())
    });
    (has_plaintext, has_encrypted)
}

async fn write_settings(path: &Path, settings: &BridgeSettings) -> Result<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await.with_context(|| {
            format!("failed to create settings directory: {}", parent.display())
        })?;
    }
    let mut data = serde_json::to_value(settings).context("failed to encode bridge settings")?;
    let (has_plaintext, _) = scan_secret_fields(&mut data);
    if has_plaintext {
        let key = load_or_create_secret_key(path).await?;
        let cipher = SecretCipher::new(&key)?;
        apply_secret_fields(&mut data, &mut |value, aad| {
            *value = cipher.encrypt(aad, value)?;
            Ok(())
        })?;
    }
    let body = serde_json::to_string_pretty(&data).context("failed to encode bridge settings")?;
    // Readers in another process must see either the previous document or the
    // complete replacement. A failed save must leave the old file intact.
    let temporary = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    let result = async {
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(&temporary).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions = file.metadata().await?.permissions();
            permissions.set_mode(0o600);
            file.set_permissions(permissions).await?;
        }
        #[cfg(not(unix))]
        if let Ok(metadata) = tokio::fs::metadata(path).await {
            file.set_permissions(metadata.permissions()).await?;
        }
        file.write_all(body.as_bytes()).await?;
        file.sync_all().await?;
        drop(file);
        tokio::fs::rename(&temporary, path).await
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&temporary).await;
    }
    result.with_context(|| format!("failed to write bridge settings: {}", path.display()))
}

pub async fn load_settings_from_path(path: &Path) -> Result<Option<BridgeSettings>> {
    Ok(load_settings_with_migration_state(path)
        .await?
        .map(|(settings, _needs_migration)| settings))
}

/// Load settings without rewriting plaintext fixtures. `BridgeSettingsStore`
/// calls this and rewrites the file when `needs_migration` is set, so checked-in
/// example files and CLI validation never create key material as a side effect.
async fn load_settings_with_migration_state(path: &Path) -> Result<Option<(BridgeSettings, bool)>> {
    let body = match tokio::fs::read_to_string(path).await {
        Ok(body) => body,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to read bridge settings: {}", path.display()));
        }
    };
    let mut data: Value = serde_json::from_str(&body)
        .with_context(|| format!("failed to parse bridge settings at {}", path.display()))?;
    let (has_plaintext, has_encrypted) = scan_secret_fields(&mut data);
    if has_encrypted {
        let key = load_secret_key(path).await?.ok_or_else(|| {
            anyhow!(
                "Bridge settings at {} contain encrypted secrets but the master key is missing; restore {} or set {}",
                path.display(),
                secret_key_path(path).display(),
                SECRET_KEY_ENV
            )
        })?;
        let cipher = SecretCipher::new(&key)?;
        apply_secret_fields(&mut data, &mut |value, aad| {
            *value = cipher.decrypt(aad, value)?;
            Ok(())
        })
        .with_context(|| format!("failed to decrypt bridge settings at {}", path.display()))?;
    }
    let settings = serde_json::from_value::<BridgeSettings>(data)
        .with_context(|| format!("failed to parse bridge settings at {}", path.display()))?;
    Ok(Some((settings, has_plaintext)))
}

pub fn validate_bridge_settings(settings: &BridgeSettings) -> Result<(), String> {
    validate_model_providers(&settings.model_providers)?;
    validate_acp_servers(&settings.acp_servers)?;
    validate_agent_runtime_policy(&settings.agent_runtime_policy)?;
    for (id, policy) in &settings.agent_runtime_policy_overrides {
        if id.trim().is_empty() {
            return Err("agent runtime policy override id must not be empty".into());
        }
        validate_agent_runtime_policy(policy)?;
    }
    Ok(())
}

pub fn validate_agent_runtime_policy(policy: &AgentRuntimePolicy) -> Result<(), String> {
    if policy.idle_timeout_seconds == 0 || policy.idle_timeout_seconds > 86_400 {
        return Err("agent runtime idle timeout must be between 1 and 86400 seconds".into());
    }
    if policy.shutdown_grace_seconds > 300 {
        return Err("agent runtime shutdown grace must be at most 300 seconds".into());
    }
    if policy.max_processes_per_plugin == 0 || policy.max_processes_per_plugin > 64 {
        return Err("agent runtime max processes must be between 1 and 64".into());
    }
    Ok(())
}

pub fn settings_path() -> PathBuf {
    std::env::var("OMNI_CODE_SETTINGS_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| data_dir().join("settings.json"))
}

/// Isolate Bridge state without changing the system home or agent credentials.
pub fn data_dir() -> PathBuf {
    std::env::var_os("OMNI_CODE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            default_home_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join(".omni-code")
        })
}

/// Project-scoped temporary directory (~/.omni-code/tmp/<subdir>).
/// Cross-platform: uses the same base directory as settings.
pub fn project_tmp_dir(subdir: &str) -> PathBuf {
    data_dir().join("tmp").join(subdir)
}

/// Validate a list of model provider configurations
pub fn validate_model_providers(providers: &[ModelProviderConfig]) -> Result<(), String> {
    let mut seen_ids = std::collections::HashSet::new();

    for provider in providers {
        // Validate ID is not empty
        if provider.id.trim().is_empty() {
            return Err("provider id must not be empty".to_string());
        }

        // Validate ID is unique
        if !seen_ids.insert(&provider.id) {
            return Err(format!("duplicate provider id: {}", provider.id));
        }

        // Validate base_url is not empty
        if provider.base_url.trim().is_empty() {
            return Err(format!(
                "provider {} base_url must not be empty",
                provider.id
            ));
        }

        // Validate base_url starts with http:// or https://
        let base_url = provider.base_url.trim();
        if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
            return Err(format!(
                "provider {} base_url must start with http:// or https://",
                provider.id
            ));
        }
        let parsed = url::Url::parse(base_url).map_err(|_| {
            format!(
                "provider {} base_url must be a valid HTTP URL with a host",
                provider.id
            )
        })?;
        if parsed.host_str().is_none() {
            return Err(format!(
                "provider {} base_url must have a host",
                provider.id
            ));
        }

        // Validate name is not empty
        if provider.name.trim().is_empty() {
            return Err(format!("provider {} name must not be empty", provider.id));
        }
    }

    Ok(())
}

pub fn validate_model_provider_update(
    providers: &[ModelProviderConfig],
    previous: &[ModelProviderConfig],
) -> Result<(), String> {
    validate_model_providers(providers)?;
    let missing_model = |provider: &ModelProviderConfig| {
        provider
            .model
            .as_deref()
            .is_none_or(|model| model.trim().is_empty())
    };
    for provider in providers.iter().filter(|provider| missing_model(provider)) {
        let already_missing = previous
            .iter()
            .any(|saved| saved.id == provider.id && missing_model(saved));
        if !already_missing {
            return Err(format!("provider {} model must not be empty", provider.id));
        }
    }
    Ok(())
}

pub(crate) fn merge_redacted_ai_approval_key(
    incoming: &mut AiApprovalSettings,
    previous: &AiApprovalSettings,
    providers: &[ModelProviderConfig],
) {
    if !incoming.api_key.trim().is_empty() {
        return;
    }
    let incoming_url = normalized_url(&incoming.base_url);
    if incoming_url.is_empty() {
        return;
    }
    if let Some(provider) = providers
        .iter()
        .find(|provider| {
            normalized_url(&provider.base_url) == incoming_url && !provider.api_key.is_empty()
        })
        .or_else(|| {
            providers
                .iter()
                .find(|provider| normalized_url(&provider.base_url) == incoming_url)
        })
    {
        incoming.api_key = provider.api_key.clone();
        return;
    }
    if incoming_url == normalized_url(&previous.base_url) && !previous.api_key.is_empty() {
        incoming.api_key = previous.api_key.clone();
    }
}

pub(crate) fn merge_redacted_model_provider_keys(
    incoming: &mut [ModelProviderConfig],
    previous: &[ModelProviderConfig],
) {
    for provider in incoming {
        if !provider.api_key.trim().is_empty() {
            continue;
        }
        let Some(saved) = previous.iter().find(|saved| saved.id == provider.id) else {
            continue;
        };
        if normalized_url(&saved.base_url) == normalized_url(&provider.base_url) {
            provider.api_key = saved.api_key.clone();
        }
    }
}

pub(crate) fn merge_redacted_acp_server_secrets(
    incoming: &mut [AcpServerConfig],
    previous: &[AcpServerConfig],
) {
    for server in incoming {
        let Some(saved) = previous.iter().find(|saved| saved.id == server.id) else {
            continue;
        };
        if !same_acp_server_identity(saved, server) {
            continue;
        }
        if server.auth_token.trim().is_empty() {
            server.auth_token = saved.auth_token.clone();
        }
        merge_header_values(&mut server.headers, &saved.headers);
        merge_header_values(&mut server.env, &saved.env);
    }
}

fn merge_header_values(incoming: &mut [HeaderKeyValue], previous: &[HeaderKeyValue]) {
    for item in incoming {
        if !item.value.trim().is_empty() {
            continue;
        }
        if let Some(saved) = previous.iter().find(|saved| saved.key == item.key) {
            item.value = saved.value.clone();
        }
    }
}

fn same_acp_server_identity(left: &AcpServerConfig, right: &AcpServerConfig) -> bool {
    left.profile == right.profile
        && normalized_endpoint(left.endpoint.as_deref())
            == normalized_endpoint(right.endpoint.as_deref())
        && normalized_endpoint(left.command.as_deref())
            == normalized_endpoint(right.command.as_deref())
        && left.args == right.args
}

fn normalized_url(value: &str) -> &str {
    value.trim().trim_end_matches('/')
}

fn normalized_endpoint(value: Option<&str>) -> Option<&str> {
    value.map(normalized_url)
}

pub fn validate_acp_servers(servers: &[AcpServerConfig]) -> Result<(), String> {
    let mut seen_ids = std::collections::HashSet::new();
    for server in servers {
        if server.id.trim().is_empty() {
            return Err("ACP server id must not be empty".to_string());
        }
        if crate::agent_runtime_plugins::is_plugin_provider(&server.id) {
            return Err(format!(
                "ACP server ID {} is reserved for Agent runtime plugins",
                server.id
            ));
        }
        if !seen_ids.insert(&server.id) {
            return Err(format!("duplicate ACP server id: {}", server.id));
        }
        if server.name.trim().is_empty() {
            return Err(format!("ACP server {} name must not be empty", server.id));
        }
        let has_endpoint = server
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|endpoint| !endpoint.is_empty())
            .is_some();
        let has_command = server
            .command
            .as_deref()
            .map(str::trim)
            .filter(|command| !command.is_empty())
            .is_some();
        match server.profile {
            crate::models::AcpProfile::Stdio => {
                if !has_command {
                    return Err(format!(
                        "ACP server {} with profile `{}` must configure command",
                        server.id,
                        acp_profile_name(server.profile)
                    ));
                }
                if has_endpoint {
                    return Err(format!(
                        "ACP server {} with profile `{}` must not configure endpoint",
                        server.id,
                        acp_profile_name(server.profile)
                    ));
                }
            }
            crate::models::AcpProfile::GenericHttp => {
                if !has_endpoint {
                    return Err(format!(
                        "ACP server {} with profile `generic_http` must configure endpoint",
                        server.id
                    ));
                }
                if has_command {
                    return Err(format!(
                        "ACP server {} with profile `generic_http` must not configure command",
                        server.id
                    ));
                }
                if !server.args.is_empty() {
                    return Err(format!(
                        "ACP server {} with profile `generic_http` must not configure args",
                        server.id
                    ));
                }
                if !server.env.is_empty() {
                    return Err(format!(
                        "ACP server {} with profile `generic_http` must not configure env",
                        server.id
                    ));
                }
            }
        }
        if let Some(endpoint) = server.endpoint.as_deref().map(str::trim)
            && !endpoint.is_empty()
            && !endpoint.starts_with("http://")
            && !endpoint.starts_with("https://")
        {
            return Err(format!(
                "ACP server {} endpoint must start with http:// or https://",
                server.id
            ));
        }
        for header in &server.headers {
            if header.key.trim().is_empty() {
                return Err(format!(
                    "ACP server {} has a header with an empty key",
                    server.id
                ));
            }
        }
        for env in &server.env {
            if env.key.trim().is_empty() {
                return Err(format!(
                    "ACP server {} has an env entry with an empty key",
                    server.id
                ));
            }
        }
    }
    Ok(())
}

fn acp_profile_name(profile: crate::models::AcpProfile) -> &'static str {
    match profile {
        crate::models::AcpProfile::Stdio => "stdio",
        crate::models::AcpProfile::GenericHttp => "generic_http",
    }
}

fn default_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .or_else(|| {
            let drive = std::env::var_os("HOMEDRIVE")?;
            let path = std::env::var_os("HOMEPATH")?;
            let mut combined = PathBuf::from(drive);
            combined.push(path);
            Some(combined)
        })
}

fn env_bool(name: &str) -> bool {
    std::env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::{
        AiApprovalSettings, BridgeSettings, BridgeSettingsStore, ModelProviderConfig, SecretCipher,
        default_home_dir, load_settings_with_migration_state, merge_redacted_acp_server_secrets,
        merge_redacted_ai_approval_key, merge_redacted_model_provider_keys, secret_key_path,
        validate_acp_servers, validate_bridge_settings, validate_model_providers,
    };
    use crate::models::{AcpProfile, AcpServerConfig, HeaderKeyValue};
    use std::{
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn default_home_dir_reads_standard_home_env() {
        let expected = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(PathBuf::from)
            .or_else(|| {
                let drive = std::env::var_os("HOMEDRIVE")?;
                let path = std::env::var_os("HOMEPATH")?;
                let mut combined = PathBuf::from(drive);
                combined.push(path);
                Some(combined)
            });

        assert_eq!(default_home_dir(), expected);
    }

    #[tokio::test]
    async fn update_persists_mutated_settings() {
        let store = BridgeSettingsStore {
            path: test_path("bridge-settings-update"),
            settings: tokio::sync::RwLock::new(BridgeSettings {
                ai_approval: AiApprovalSettings::default(),
                project_ai_approval: Default::default(),
                default_approval_mode: Default::default(),
                model_providers: Vec::new(),
                acp_servers: Vec::new(),
                built_in_plugins: Default::default(),
                agent_runtime_plugins: Default::default(),
                agent_runtime_policy: Default::default(),
                agent_runtime_policy_overrides: Default::default(),
            }),
            load_error: None,
        };

        let updated = store
            .update(|settings| settings.ai_approval.enabled = true)
            .await
            .unwrap();

        assert!(updated.ai_approval.enabled);

        let body = tokio::fs::read_to_string(&store.path).await.unwrap();
        assert!(body.contains("\"enabled\": true"));
        let _ = tokio::fs::remove_file(&store.path).await;
    }

    fn settings_with_secrets() -> BridgeSettings {
        let mut settings = BridgeSettings::default();
        settings.ai_approval.api_key = "approval-secret".to_string();
        settings.model_providers.push(ModelProviderConfig {
            id: "primary".to_string(),
            name: "Primary".to_string(),
            base_url: "https://models.example/v1".to_string(),
            api_key: "provider-secret".to_string(),
            model: Some("model".to_string()),
            format: crate::models::ApiFormat::OpenAiCompatible,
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
            default_model: None,
            enabled: true,
            priority: 0,
            headers: vec![HeaderKeyValue {
                key: "Authorization".to_string(),
                value: "header-secret".to_string(),
            }],
            env: Vec::new(),
        });
        settings.acp_servers.push(AcpServerConfig {
            id: "acp-stdio".to_string(),
            name: "ACP stdio".to_string(),
            profile: AcpProfile::Stdio,
            endpoint: None,
            command: Some("acp-agent".to_string()),
            args: Vec::new(),
            auth_token: String::new(),
            default_model: None,
            enabled: true,
            priority: 0,
            headers: Vec::new(),
            env: vec![HeaderKeyValue {
                key: "ACP_TOKEN".to_string(),
                value: "env-secret".to_string(),
            }],
        });
        settings
    }

    fn assert_no_plaintext_secrets(body: &str) {
        for secret in [
            "approval-secret",
            "provider-secret",
            "acp-secret",
            "header-secret",
            "env-secret",
        ] {
            assert!(!body.contains(secret), "settings leaked {secret}: {body}");
        }
    }

    async fn remove_settings(path: &PathBuf) {
        tokio::fs::remove_file(path).await.ok();
        tokio::fs::remove_file(secret_key_path(path)).await.ok();
    }

    #[tokio::test]
    async fn settings_secrets_are_encrypted_at_rest_and_round_trip() {
        let path = test_path("settings-secret-roundtrip");
        super::write_settings(&path, &settings_with_secrets())
            .await
            .unwrap();

        let body = tokio::fs::read_to_string(&path).await.unwrap();
        assert_no_plaintext_secrets(&body);
        assert!(body.contains(super::SECRET_PREFIX));
        assert!(secret_key_path(&path).exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(secret_key_path(&path))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let loaded = super::load_settings_from_path(&path)
            .await
            .unwrap()
            .expect("encrypted settings should load");
        assert_eq!(loaded.ai_approval.api_key, "approval-secret");
        assert_eq!(loaded.model_providers[0].api_key, "provider-secret");
        assert_eq!(loaded.acp_servers[0].auth_token, "acp-secret");
        assert_eq!(loaded.acp_servers[0].headers[0].value, "header-secret");
        assert_eq!(loaded.acp_servers[1].env[0].value, "env-secret");

        remove_settings(&path).await;
    }

    #[tokio::test]
    async fn plaintext_settings_are_encrypted_when_the_store_loads_them() {
        let path = test_path("settings-plaintext-migration");
        let plaintext = serde_json::to_string_pretty(&settings_with_secrets()).unwrap();
        tokio::fs::write(&path, plaintext).await.unwrap();

        let store = BridgeSettingsStore::load_from_path_strict(path.clone())
            .await
            .unwrap();
        assert_eq!(
            store.get().await.model_providers[0].api_key,
            "provider-secret"
        );

        let body = tokio::fs::read_to_string(&path).await.unwrap();
        assert_no_plaintext_secrets(&body);
        assert!(body.contains(super::SECRET_PREFIX));
        assert!(secret_key_path(&path).exists());

        remove_settings(&path).await;
    }

    #[tokio::test]
    async fn encrypted_settings_fail_to_load_when_the_master_key_is_missing() {
        let path = test_path("settings-missing-master-key");
        super::write_settings(&path, &settings_with_secrets())
            .await
            .unwrap();
        tokio::fs::remove_file(secret_key_path(&path))
            .await
            .unwrap();

        let error = load_settings_with_migration_state(&path)
            .await
            .err()
            .expect("missing key should fail");
        assert!(
            error.to_string().contains("master key is missing"),
            "{error}"
        );

        remove_settings(&path).await;
    }

    #[tokio::test]
    async fn unreadable_settings_are_never_overwritten_by_default() {
        let path = test_path("settings-unreadable-no-overwrite");
        super::write_settings(&path, &settings_with_secrets())
            .await
            .unwrap();
        let before = tokio::fs::read_to_string(&path).await.unwrap();
        tokio::fs::remove_file(secret_key_path(&path))
            .await
            .unwrap();

        let store = BridgeSettingsStore::load_from_path(path.clone()).await;
        let error = store
            .update(|settings| settings.ai_approval.enabled = true)
            .await
            .err()
            .expect("unreadable settings must not be overwritten");
        assert!(error.to_string().contains("failed to load"), "{error}");
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), before);

        remove_settings(&path).await;
    }

    #[test]
    fn encrypted_secrets_are_bound_to_their_field_path() {
        let cipher = SecretCipher::new(&[9u8; 32]).unwrap();
        let encrypted = cipher
            .encrypt("model_providers.primary.api_key", "secret")
            .unwrap();
        assert!(encrypted.starts_with(super::SECRET_PREFIX));
        assert_eq!(
            cipher
                .decrypt("model_providers.primary.api_key", &encrypted)
                .unwrap(),
            "secret"
        );
        assert!(
            cipher
                .decrypt("model_providers.other.api_key", &encrypted)
                .is_err()
        );
    }

    #[test]
    fn runtime_plugin_tokens_are_encrypted_too() {
        let cipher = SecretCipher::new(&[3u8; 32]).unwrap();
        let mut data = serde_json::json!({
            "agent_runtime_plugins": {
                "plugin:example": {"acp": {"auth_token": "plugin-secret"}}
            }
        });
        super::apply_secret_fields(&mut data, &mut |value, aad| {
            *value = cipher.encrypt(aad, value)?;
            Ok(())
        })
        .unwrap();

        let encrypted =
            data["agent_runtime_plugins"]["plugin:example"]["acp"]["auth_token"].as_str();
        assert!(encrypted.unwrap().starts_with(super::SECRET_PREFIX));
        assert!(!data.to_string().contains("plugin-secret"));
    }

    fn test_path(prefix: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("omni-code-bridge-{prefix}-{unique}.json"))
    }

    #[tokio::test]
    async fn load_from_path_strict_saves_defaults_only_on_update() {
        let path = test_path("strict-missing-settings");
        tokio::fs::remove_file(&path).await.ok();

        let store = super::BridgeSettingsStore::load_from_path_strict(path.clone())
            .await
            .expect("missing settings should fall back to defaults");
        let settings = store.get().await;
        assert!(settings.model_providers.is_empty());
        assert!(settings.acp_servers.is_empty());

        assert!(!path.exists());
        store
            .update(|settings| settings.ai_approval.enabled = true)
            .await
            .unwrap();
        let saved = super::load_settings_from_path(&path)
            .await
            .unwrap()
            .unwrap();
        assert!(saved.ai_approval.enabled);
        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn load_from_path_strict_rejects_invalid_json() {
        let path = test_path("strict-invalid-settings-json");
        tokio::fs::write(&path, "{not-json")
            .await
            .expect("invalid settings fixture should be written");

        let error = super::BridgeSettingsStore::load_from_path_strict(path.clone())
            .await
            .err()
            .expect("invalid settings should be rejected");
        assert!(
            error
                .to_string()
                .contains("failed to parse bridge settings")
        );
        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn load_settings_from_path_rejects_invalid_json() {
        let path = test_path("invalid-settings-json");
        tokio::fs::write(&path, "{not-json")
            .await
            .expect("invalid settings fixture should be written");

        let error = super::load_settings_from_path(&path)
            .await
            .err()
            .expect("invalid settings should fail to load");
        assert!(
            error
                .to_string()
                .contains("failed to parse bridge settings")
        );

        let _ = tokio::fs::remove_file(path).await;
    }

    #[test]
    fn validate_model_providers_accepts_valid_config() {
        let providers = vec![
            ModelProviderConfig {
                id: "openai".to_string(),
                name: "OpenAI".to_string(),
                base_url: "https://api.openai.com/v1".to_string(),
                api_key: "sk-test".to_string(),
                model: Some("gpt-4o".to_string()),
                format: crate::models::ApiFormat::OpenAiCompatible,
                enabled: true,
                priority: 1,
            },
            ModelProviderConfig {
                id: "anthropic".to_string(),
                name: "Anthropic".to_string(),
                base_url: "https://api.anthropic.com".to_string(),
                api_key: "sk-ant-test".to_string(),
                model: None,
                format: crate::models::ApiFormat::AnthropicMessages,
                enabled: true,
                priority: 2,
            },
        ];
        assert!(validate_model_providers(&providers).is_ok());
    }

    #[test]
    fn redacted_secrets_are_restored_only_for_the_same_destination() {
        let previous_provider = ModelProviderConfig {
            id: "provider".into(),
            name: "Provider".into(),
            base_url: "https://models.example/v1/".into(),
            api_key: "provider-secret".into(),
            model: Some("model".into()),
            format: crate::models::ApiFormat::OpenAiCompatible,
            enabled: true,
            priority: 0,
        };
        let mut unchanged_provider = previous_provider.clone();
        unchanged_provider.api_key.clear();
        merge_redacted_model_provider_keys(
            std::slice::from_mut(&mut unchanged_provider),
            std::slice::from_ref(&previous_provider),
        );
        assert_eq!(unchanged_provider.api_key, "provider-secret");

        let mut moved_provider = unchanged_provider.clone();
        moved_provider.base_url = "https://other.example/v1".into();
        moved_provider.api_key.clear();
        merge_redacted_model_provider_keys(
            std::slice::from_mut(&mut moved_provider),
            std::slice::from_ref(&previous_provider),
        );
        assert!(moved_provider.api_key.is_empty());

        let previous_ai = AiApprovalSettings {
            api_key: "approval-secret".into(),
            ..AiApprovalSettings::default()
        };
        let mut unchanged_ai = previous_ai.clone();
        unchanged_ai.api_key.clear();
        merge_redacted_ai_approval_key(&mut unchanged_ai, &previous_ai, &[]);
        assert_eq!(unchanged_ai.api_key, "approval-secret");

        let mut switched_ai = previous_ai.clone();
        switched_ai.base_url = "https://other-approval.example/v1".into();
        switched_ai.api_key.clear();
        let other_provider = ModelProviderConfig {
            base_url: switched_ai.base_url.clone(),
            api_key: "other-provider-secret".into(),
            ..previous_provider.clone()
        };
        merge_redacted_ai_approval_key(
            &mut switched_ai,
            &previous_ai,
            std::slice::from_ref(&other_provider),
        );
        assert_eq!(switched_ai.api_key, "other-provider-secret");
    }

    #[test]
    fn redacted_acp_values_are_restored_only_for_the_same_runtime() {
        let previous = AcpServerConfig {
            id: "acp".into(),
            name: "ACP".into(),
            profile: AcpProfile::Stdio,
            endpoint: None,
            command: Some("/usr/bin/acp".into()),
            args: vec!["serve".into()],
            auth_token: "acp-secret".into(),
            default_model: None,
            enabled: true,
            priority: 0,
            headers: vec![HeaderKeyValue {
                key: "Authorization".into(),
                value: "Bearer header-secret".into(),
            }],
            env: vec![HeaderKeyValue {
                key: "ACP_TOKEN".into(),
                value: "env-secret".into(),
            }],
        };
        let mut unchanged = previous.clone();
        unchanged.auth_token.clear();
        unchanged.headers[0].value.clear();
        unchanged.env[0].value.clear();
        merge_redacted_acp_server_secrets(
            std::slice::from_mut(&mut unchanged),
            std::slice::from_ref(&previous),
        );
        assert_eq!(unchanged.auth_token, "acp-secret");
        assert_eq!(unchanged.headers[0].value, "Bearer header-secret");
        assert_eq!(unchanged.env[0].value, "env-secret");

        let mut changed = unchanged.clone();
        changed.command = Some("/usr/bin/other-acp".into());
        changed.auth_token.clear();
        changed.headers[0].value.clear();
        changed.env[0].value.clear();
        merge_redacted_acp_server_secrets(
            std::slice::from_mut(&mut changed),
            std::slice::from_ref(&previous),
        );
        assert!(changed.auth_token.is_empty());
        assert!(changed.headers[0].value.is_empty());
        assert!(changed.env[0].value.is_empty());
    }

    #[test]
    fn provider_updates_require_models_and_accept_existing_incomplete_settings() {
        let mut legacy = ModelProviderConfig {
            id: "legacy".into(),
            name: "Legacy provider".into(),
            base_url: "https://models.example/v1".into(),
            api_key: String::new(),
            model: None,
            format: crate::models::ApiFormat::OpenAiCompatible,
            enabled: true,
            priority: 0,
        };
        assert!(super::validate_model_provider_update(&[legacy.clone()], &[]).is_err());

        let mut new = legacy.clone();
        new.id = "new".into();
        new.model = Some("  ".into());
        let previous = [legacy.clone()];
        assert!(
            super::validate_model_provider_update(&[legacy.clone(), new.clone()], &previous)
                .is_err()
        );
        new.model = Some("new-model".into());
        assert!(super::validate_model_provider_update(&[legacy.clone(), new], &previous).is_ok());

        legacy.model = Some("legacy-model".into());
        assert!(super::validate_model_provider_update(&[legacy.clone()], &previous).is_ok());
        assert!(super::validate_model_provider_update(&previous, &[legacy]).is_err());
    }

    #[test]
    fn validate_model_providers_rejects_empty_id() {
        let providers = vec![ModelProviderConfig {
            id: "".to_string(),
            name: "Test".to_string(),
            base_url: "https://api.example.com".to_string(),
            api_key: String::new(),
            model: None,
            format: crate::models::ApiFormat::OpenAiCompatible,
            enabled: true,
            priority: 1,
        }];
        assert!(validate_model_providers(&providers).is_err());
    }

    #[test]
    fn validate_model_providers_rejects_duplicate_id() {
        let providers = vec![
            ModelProviderConfig {
                id: "same-id".to_string(),
                name: "First".to_string(),
                base_url: "https://api.example.com".to_string(),
                api_key: String::new(),
                model: None,
                format: crate::models::ApiFormat::OpenAiCompatible,
                enabled: true,
                priority: 1,
            },
            ModelProviderConfig {
                id: "same-id".to_string(),
                name: "Second".to_string(),
                base_url: "https://api.other.com".to_string(),
                api_key: String::new(),
                model: None,
                format: crate::models::ApiFormat::OpenAiCompatible,
                enabled: true,
                priority: 2,
            },
        ];
        assert!(validate_model_providers(&providers).is_err());
    }

    #[test]
    fn validate_model_providers_rejects_empty_base_url() {
        let providers = vec![ModelProviderConfig {
            id: "test".to_string(),
            name: "Test".to_string(),
            base_url: "".to_string(),
            api_key: String::new(),
            model: None,
            format: crate::models::ApiFormat::OpenAiCompatible,
            enabled: true,
            priority: 1,
        }];
        assert!(validate_model_providers(&providers).is_err());
    }

    #[test]
    fn validate_model_providers_rejects_invalid_base_url() {
        let providers = vec![ModelProviderConfig {
            id: "test".to_string(),
            name: "Test".to_string(),
            base_url: "ftp://invalid.com".to_string(),
            api_key: String::new(),
            model: None,
            format: crate::models::ApiFormat::OpenAiCompatible,
            enabled: true,
            priority: 1,
        }];
        assert!(validate_model_providers(&providers).is_err());
    }

    #[test]
    fn validate_acp_servers_accepts_kiro_command_profile() {
        let servers = vec![crate::models::AcpServerConfig {
            id: "kiro-local".to_string(),
            name: "Kiro Local".to_string(),
            profile: crate::models::AcpProfile::Stdio,
            endpoint: None,
            command: Some("kiro-cli".to_string()),
            args: vec!["acp".to_string()],
            auth_token: String::new(),
            default_model: Some("claude-sonnet-4".to_string()),
            enabled: true,
            priority: 0,
            headers: Vec::new(),
            env: Vec::new(),
        }];

        assert!(validate_acp_servers(&servers).is_ok());
    }

    #[test]
    fn acp_profile_deserializes_legacy_kiro_alias_as_stdio() {
        let server: crate::models::AcpServerConfig = serde_json::from_str(
            r#"{
                "id": "kiro-local",
                "name": "Kiro Local ACP",
                "profile": "kiro",
                "command": "kiro-cli",
                "args": ["acp"]
            }"#,
        )
        .expect("legacy kiro profile should deserialize");

        assert!(matches!(server.profile, crate::models::AcpProfile::Stdio));
        assert!(validate_acp_servers(&[server]).is_ok());
    }

    #[test]
    fn validate_acp_servers_accepts_stdio_command_profile() {
        let servers = vec![crate::models::AcpServerConfig {
            id: "opencode-acp".to_string(),
            name: "OpenCode ACP".to_string(),
            profile: crate::models::AcpProfile::Stdio,
            endpoint: None,
            command: Some("opencode".to_string()),
            args: vec!["acp".to_string()],
            auth_token: String::new(),
            default_model: None,
            enabled: false,
            priority: 20,
            headers: Vec::new(),
            env: Vec::new(),
        }];

        assert!(validate_acp_servers(&servers).is_ok());
    }

    #[test]
    fn validate_acp_servers_rejects_profile_transport_mismatch() {
        let kiro_without_command = crate::models::AcpServerConfig {
            id: "bad-kiro".to_string(),
            name: "Bad Kiro".to_string(),
            profile: crate::models::AcpProfile::Stdio,
            endpoint: Some("https://acp.example.test".to_string()),
            command: None,
            args: Vec::new(),
            auth_token: String::new(),
            default_model: None,
            enabled: true,
            priority: 0,
            headers: Vec::new(),
            env: Vec::new(),
        };
        let http_without_endpoint = crate::models::AcpServerConfig {
            id: "bad-http".to_string(),
            name: "Bad HTTP".to_string(),
            profile: crate::models::AcpProfile::GenericHttp,
            endpoint: None,
            command: Some("kiro-cli".to_string()),
            args: vec!["acp".to_string()],
            auth_token: String::new(),
            default_model: None,
            enabled: true,
            priority: 1,
            headers: Vec::new(),
            env: Vec::new(),
        };

        assert!(validate_acp_servers(&[kiro_without_command]).is_err());
        assert!(validate_acp_servers(&[http_without_endpoint]).is_err());
    }

    #[test]
    fn validate_acp_servers_rejects_mixed_transport_fields() {
        let kiro_with_endpoint = crate::models::AcpServerConfig {
            id: "kiro-mixed".to_string(),
            name: "Kiro Mixed".to_string(),
            profile: crate::models::AcpProfile::Stdio,
            endpoint: Some("https://acp.example.test".to_string()),
            command: Some("kiro-cli".to_string()),
            args: vec!["acp".to_string()],
            auth_token: String::new(),
            default_model: None,
            enabled: true,
            priority: 0,
            headers: Vec::new(),
            env: Vec::new(),
        };
        let http_with_stdio_fields = crate::models::AcpServerConfig {
            id: "http-mixed".to_string(),
            name: "HTTP Mixed".to_string(),
            profile: crate::models::AcpProfile::GenericHttp,
            endpoint: Some("https://acp.example.test".to_string()),
            command: Some("kiro-cli".to_string()),
            args: vec!["acp".to_string()],
            auth_token: String::new(),
            default_model: None,
            enabled: true,
            priority: 1,
            headers: Vec::new(),
            env: vec![crate::models::HeaderKeyValue {
                key: "FOO".to_string(),
                value: "bar".to_string(),
            }],
        };

        assert!(validate_acp_servers(&[kiro_with_endpoint]).is_err());
        assert!(validate_acp_servers(&[http_with_stdio_fields]).is_err());
    }

    #[test]
    fn validate_bridge_settings_accepts_acp_example_shape() {
        let settings = BridgeSettings {
            ai_approval: AiApprovalSettings::default(),
            project_ai_approval: Default::default(),
            default_approval_mode: Default::default(),
            model_providers: Vec::new(),
            built_in_plugins: Default::default(),
            agent_runtime_plugins: Default::default(),
            agent_runtime_policy: Default::default(),
            agent_runtime_policy_overrides: Default::default(),
            acp_servers: vec![
                crate::models::AcpServerConfig {
                    id: "kiro-local".to_string(),
                    name: "Kiro Local ACP".to_string(),
                    profile: crate::models::AcpProfile::Stdio,
                    endpoint: None,
                    command: Some("kiro-cli".to_string()),
                    args: vec!["acp".to_string()],
                    auth_token: String::new(),
                    default_model: Some("claude-sonnet-4".to_string()),
                    enabled: true,
                    priority: 0,
                    headers: Vec::new(),
                    env: Vec::new(),
                },
                crate::models::AcpServerConfig {
                    id: "opencode-acp".to_string(),
                    name: "OpenCode ACP".to_string(),
                    profile: crate::models::AcpProfile::Stdio,
                    endpoint: None,
                    command: Some("opencode".to_string()),
                    args: vec!["acp".to_string()],
                    auth_token: String::new(),
                    default_model: Some(String::new()),
                    enabled: false,
                    priority: 20,
                    headers: Vec::new(),
                    env: Vec::new(),
                },
                crate::models::AcpServerConfig {
                    id: "codex-acp".to_string(),
                    name: "Codex ACP".to_string(),
                    profile: crate::models::AcpProfile::Stdio,
                    endpoint: None,
                    command: Some("codex".to_string()),
                    args: vec!["acp".to_string()],
                    auth_token: String::new(),
                    default_model: Some(String::new()),
                    enabled: false,
                    priority: 30,
                    headers: Vec::new(),
                    env: Vec::new(),
                },
                crate::models::AcpServerConfig {
                    id: "acp-http".to_string(),
                    name: "ACP HTTP Gateway".to_string(),
                    profile: crate::models::AcpProfile::GenericHttp,
                    endpoint: Some("https://acp.example.com".to_string()),
                    command: None,
                    args: Vec::new(),
                    auth_token: "replace-me".to_string(),
                    default_model: Some("acp-default-model".to_string()),
                    enabled: false,
                    priority: 10,
                    headers: vec![crate::models::HeaderKeyValue {
                        key: "X-ACP-Client".to_string(),
                        value: "omni-code-bridge".to_string(),
                    }],
                    env: Vec::new(),
                },
            ],
        };

        assert!(validate_bridge_settings(&settings).is_ok());
    }

    #[tokio::test]
    async fn checked_in_acp_example_file_loads_and_validates() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("config")
            .join("settings.acp.example.json");
        let settings = super::load_settings_from_path(&path)
            .await
            .expect("checked-in ACP example should load")
            .expect("checked-in ACP example should exist");
        validate_bridge_settings(&settings).expect("checked-in ACP example should validate");
        assert_eq!(settings.acp_servers.len(), 4);
        assert!(
            settings
                .acp_servers
                .iter()
                .any(|server| server.id == "opencode-acp"
                    && matches!(server.profile, crate::models::AcpProfile::Stdio))
        );
        assert!(
            settings
                .acp_servers
                .iter()
                .any(|server| server.id == "codex-acp"
                    && matches!(server.profile, crate::models::AcpProfile::Stdio))
        );
    }
}
