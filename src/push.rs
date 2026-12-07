use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use chrono::Utc;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::models::{ApprovalRequest, PushDeviceRegistration, SessionSummary};

#[derive(Clone)]
pub struct PushService {
    client: Client,
    fcm: Option<FcmConfig>,
    xiaomi: Option<XiaomiConfig>,
    fcm_token_cache: Arc<Mutex<Option<CachedAccessToken>>>,
}

impl PushService {
    pub fn new() -> Self {
        Self {
            client: Client::new(),
            fcm: FcmConfig::from_env(),
            xiaomi: XiaomiConfig::from_env(),
            fcm_token_cache: Arc::new(Mutex::new(None)),
        }
    }

    pub async fn send_assistant_reply(
        &self,
        session: SessionSummary,
        body: String,
        devices: Vec<PushDeviceRegistration>,
    ) {
        let trimmed = body.trim().to_string();
        if trimmed.is_empty() {
            return;
        }

        for device in devices {
            if device
                .disabled_notifications
                .iter()
                .any(|kind| kind == "reply")
            {
                continue;
            }
            let is_xiaomi = device
                .manufacturer
                .as_deref()
                .map(|item| item.to_ascii_lowercase().contains("xiaomi"))
                .unwrap_or(false);

            if is_xiaomi
                && device.mi_push_reg_id.is_some()
                && self.xiaomi.is_some()
                && self
                    .send_xiaomi_notification(&session, &trimmed, &device)
                    .await
                    .is_ok()
            {
                continue;
            }

            if let Err(error) = self
                .send_fcm_notification(
                    &session,
                    &session.title,
                    &trimmed,
                    "assistant_reply",
                    &device,
                )
                .await
            {
                eprintln!("FCM push failed for client {}: {error:?}", device.client_id);
            }
        }
    }

    pub async fn send_approval_request(
        &self,
        session: SessionSummary,
        request: ApprovalRequest,
        devices: Vec<PushDeviceRegistration>,
    ) {
        let body = request
            .reason
            .as_deref()
            .or(request.command.as_deref())
            .unwrap_or("需要你审批后继续执行")
            .trim()
            .to_string();
        let body = if body.is_empty() {
            "需要你审批后继续执行".to_string()
        } else {
            body
        };

        for device in devices {
            if device
                .disabled_notifications
                .iter()
                .any(|kind| kind == "approval")
            {
                continue;
            }
            if let Err(error) = self
                .send_fcm_notification(&session, "需要审批", &body, "approval_request", &device)
                .await
            {
                eprintln!(
                    "FCM approval push failed for client {}: {error:?}",
                    device.client_id
                );
            }
        }
    }

    pub async fn send_session_alert(
        &self,
        session: SessionSummary,
        kind: &str,
        title: &str,
        devices: Vec<PushDeviceRegistration>,
    ) {
        for device in devices {
            if device
                .disabled_notifications
                .iter()
                .any(|item| item == kind)
            {
                continue;
            }
            if let Err(error) = self
                .send_fcm_notification(&session, title, &session.title, kind, &device)
                .await
            {
                eprintln!(
                    "FCM session alert failed for client {}: {error:?}",
                    device.client_id
                );
            }
        }
    }

    async fn send_fcm_notification(
        &self,
        session: &SessionSummary,
        title: &str,
        body: &str,
        notification_type: &str,
        device: &PushDeviceRegistration,
    ) -> Result<()> {
        let token = device.fcm_token.as_deref().context("missing fcm token")?;
        let config = self.fcm.as_ref().context("fcm is not configured")?;
        let access_token = self.fcm_access_token().await?;

        let mut payload = if matches!(notification_type, "input" | "failure") {
            serde_json::json!({
                "session": {
                    "id": session.id,
                    "project_id": session.project_id,
                    "title": session.title,
                    "agent": session.agent,
                    "status": session.status,
                    "updated_at": session.updated_at,
                    "unread_count": session.unread_count,
                },
            })
        } else {
            serde_json::json!({ "session": session })
        };
        if let Some(target) = &device.bridge_target {
            payload["bridge_target"] = serde_json::json!(target);
        }
        let payload_json = payload.to_string();

        let notification_tag = if notification_type == "approval_request" {
            format!(
                "{}::approval::{}",
                session.id,
                session
                    .pending_approval
                    .as_ref()
                    .map(|request| request.request_id.as_str())
                    .unwrap_or_default()
            )
        } else if notification_type == "assistant_reply" {
            session.id.clone()
        } else {
            format!("{}::{notification_type}", session.id)
        };
        let (android_notification, aps) = notification_delivery_options(
            device.notification_sound_mode.as_deref(),
            notification_type,
            &notification_tag,
        );

        self.client
            .post(format!(
                "https://fcm.googleapis.com/v1/projects/{}/messages:send",
                config.project_id
            ))
            .bearer_auth(access_token)
            .json(&serde_json::json!({
                "message": {
                    "token": token,
                    "notification": {
                        "title": title,
                        "body": body,
                    },
                    "data": {
                        "payload_json": payload_json,
                        "session_id": session.id,
                        "notification_type": notification_type,
                    },
                    "android": {
                        "collapse_key": session.id,
                        "priority": "high",
                        "notification": android_notification,
                    },
                    "apns": {
                        "headers": {
                            "apns-collapse-id": session.id,
                        },
                        "payload": {"aps": aps},
                    }
                }
            }))
            .send()
            .await?
            .error_for_status()?;

        Ok(())
    }

    async fn send_xiaomi_notification(
        &self,
        session: &SessionSummary,
        body: &str,
        device: &PushDeviceRegistration,
    ) -> Result<()> {
        let reg_id = device
            .mi_push_reg_id
            .as_deref()
            .context("missing xiaomi reg id")?;
        let config = self
            .xiaomi
            .as_ref()
            .context("xiaomi push is not configured")?;
        let mut payload = serde_json::json!({
            "session": session,
        });
        if let Some(target) = &device.bridge_target {
            payload["bridge_target"] = serde_json::json!(target);
        }
        let payload_json = payload.to_string();
        let notify_type =
            if plays_sound(device.notification_sound_mode.as_deref(), "assistant_reply") {
                "1"
            } else {
                "0"
            };

        self.client
            .post("https://api.xmpush.xiaomi.com/v3/message/regid")
            .header("Authorization", format!("key={}", config.app_secret))
            .form(&HashMap::from([
                ("registration_id", reg_id.to_string()),
                ("title", session.title.clone()),
                ("description", body.to_string()),
                ("payload", payload_json),
                ("restricted_package_name", config.package_name.clone()),
                ("notify_type", notify_type.to_string()),
                ("pass_through", "0".to_string()),
                ("extra.notify_foreground", "1".to_string()),
            ]))
            .send()
            .await?
            .error_for_status()?;

        Ok(())
    }

    async fn fcm_access_token(&self) -> Result<String> {
        {
            let cache = self.fcm_token_cache.lock().await;
            if let Some(token) = cache.as_ref()
                && token.expires_at > Instant::now() + Duration::from_secs(60)
            {
                return Ok(token.value.clone());
            }
        }

        let config = self.fcm.as_ref().context("fcm is not configured")?;
        let issued_at = Utc::now().timestamp();
        let expires_at = issued_at + 3600;
        let claims = FcmJwtClaims {
            iss: config.client_email.clone(),
            scope: "https://www.googleapis.com/auth/firebase.messaging".to_string(),
            aud: "https://oauth2.googleapis.com/token".to_string(),
            iat: issued_at,
            exp: expires_at,
        };

        let assertion = encode(
            &Header::new(Algorithm::RS256),
            &claims,
            &EncodingKey::from_rsa_pem(config.private_key_pem.as_bytes())?,
        )?;

        let response = self
            .client
            .post("https://oauth2.googleapis.com/token")
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ])
            .send()
            .await?
            .error_for_status()?
            .json::<FcmAccessTokenResponse>()
            .await?;

        let cached = CachedAccessToken {
            value: response.access_token.clone(),
            expires_at: Instant::now() + Duration::from_secs(response.expires_in.max(60)),
        };
        *self.fcm_token_cache.lock().await = Some(cached);

        Ok(response.access_token)
    }
}

#[derive(Clone)]
struct CachedAccessToken {
    value: String,
    expires_at: Instant,
}

#[derive(Clone)]
struct FcmConfig {
    project_id: String,
    client_email: String,
    private_key_pem: String,
}

impl FcmConfig {
    fn from_env() -> Option<Self> {
        if let Ok(json) = std::env::var("OMNI_CODE_FCM_SERVICE_ACCOUNT_JSON") {
            let parsed: FcmServiceAccountJson = serde_json::from_str(&json).ok()?;
            return Some(Self::from_service_account(parsed));
        }

        if let Ok(path) = std::env::var("OMNI_CODE_FCM_SERVICE_ACCOUNT_PATH") {
            let body = std::fs::read_to_string(path).ok()?;
            let parsed: FcmServiceAccountJson = serde_json::from_str(&body).ok()?;
            return Some(Self::from_service_account(parsed));
        }

        None
    }

    fn from_service_account(value: FcmServiceAccountJson) -> Self {
        Self {
            project_id: value.project_id,
            client_email: value.client_email,
            private_key_pem: value.private_key.replace("\\n", "\n"),
        }
    }
}

#[derive(Clone)]
struct XiaomiConfig {
    app_secret: String,
    package_name: String,
}

impl XiaomiConfig {
    fn from_env() -> Option<Self> {
        Some(Self {
            app_secret: std::env::var("OMNI_CODE_XIAOMI_APP_SECRET").ok()?,
            package_name: std::env::var("OMNI_CODE_XIAOMI_PACKAGE_NAME").ok()?,
        })
    }
}

#[derive(Deserialize)]
struct FcmServiceAccountJson {
    project_id: String,
    client_email: String,
    private_key: String,
}

#[derive(Serialize)]
struct FcmJwtClaims {
    iss: String,
    scope: String,
    aud: String,
    exp: i64,
    iat: i64,
}

#[derive(Deserialize)]
struct FcmAccessTokenResponse {
    access_token: String,
    expires_in: u64,
}

fn plays_sound(mode: Option<&str>, kind: &str) -> bool {
    match mode {
        Some("muted") => false,
        Some("importantOnly") => kind != "assistant_reply",
        _ => true,
    }
}

fn notification_delivery_options(
    mode: Option<&str>,
    kind: &str,
    tag: &str,
) -> (serde_json::Value, serde_json::Value) {
    let play_sound = plays_sound(mode, kind);
    let channel = if play_sound {
        "omni_code_replies_v2"
    } else {
        "omni_code_replies_silent_v2"
    };
    let android = serde_json::json!({
        "channel_id": channel,
        "tag": tag,
        "click_action": "FLUTTER_NOTIFICATION_CLICK",
        "default_sound": play_sound,
        "default_vibrate_timings": play_sound,
    });
    let aps = if play_sound {
        serde_json::json!({"sound": "default"})
    } else {
        serde_json::json!({})
    };
    (android, aps)
}

#[cfg(test)]
mod tests {
    use super::notification_delivery_options;

    #[test]
    fn push_sound_options_match_the_device_preference() {
        for (mode, kind, audible) in [
            (None, "assistant_reply", true),
            (Some("all"), "assistant_reply", true),
            (Some("importantOnly"), "assistant_reply", false),
            (Some("importantOnly"), "approval_request", true),
            (Some("importantOnly"), "input", true),
            (Some("importantOnly"), "failure", true),
            (Some("muted"), "approval_request", false),
        ] {
            let (android, aps) = notification_delivery_options(mode, kind, "session-1");
            assert_eq!(android["tag"], "session-1");
            assert_eq!(android["default_sound"], audible);
            assert_eq!(android["default_vibrate_timings"], audible);
            assert_eq!(
                android["channel_id"],
                if audible {
                    "omni_code_replies_v2"
                } else {
                    "omni_code_replies_silent_v2"
                }
            );
            assert_eq!(
                aps.get("sound").and_then(|sound| sound.as_str()),
                audible.then_some("default")
            );
        }
    }
}
