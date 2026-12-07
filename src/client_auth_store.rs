use std::{collections::HashMap, path::PathBuf};

use anyhow::{Context, Result};
use chrono::Utc;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::models::{ClientAuthRecord, ClientAuthStatus};

pub struct ClientAuthStore {
    path: PathBuf,
    records: RwLock<HashMap<String, ClientAuthRecord>>,
}

impl ClientAuthStore {
    pub async fn load() -> Self {
        Self::load_from_path(storage_path()).await
    }

    pub(crate) async fn load_from_path(path: PathBuf) -> Self {
        let records = HashMap::new();
        Self {
            path,
            records: RwLock::new(records),
        }
    }

    pub async fn list(&self) -> Result<Vec<ClientAuthRecord>> {
        let mut items = read_records(&self.path)
            .await?
            .into_values()
            .collect::<Vec<_>>();
        items.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        Ok(items)
    }

    pub async fn get(&self, request_id: &str) -> Option<ClientAuthRecord> {
        let mut record = read_records(&self.path).await.ok()?.remove(request_id)?;
        if record.status != ClientAuthStatus::Approved {
            record.token = None;
        }
        Some(record)
    }

    pub async fn find_approved_by_client_id(&self, client_id: &str) -> Option<ClientAuthRecord> {
        read_records(&self.path)
            .await
            .ok()?
            .values()
            .find(|record| {
                record.status == ClientAuthStatus::Approved
                    && record.client_id == client_id
                    && record.token.is_some()
            })
            .cloned()
    }

    pub async fn has_approved_client_id(&self, client_id: &str) -> bool {
        self.find_approved_by_client_id(client_id).await.is_some()
    }

    pub async fn token_matches(&self, client_id: &str, token: &str) -> bool {
        read_records(&self.path)
            .await
            .unwrap_or_default()
            .values()
            .any(|record| {
                record.status == ClientAuthStatus::Approved
                    && record.client_id == client_id
                    && record.token.as_deref() == Some(token)
            })
    }

    pub async fn upsert(&self, record: ClientAuthRecord) -> Result<ClientAuthRecord> {
        let _lock = self.lock().await?;
        self.reload().await?;
        {
            let mut records = self.records.write().await;
            anyhow::ensure!(
                !records
                    .values()
                    .any(|entry| entry.client_id == record.client_id
                        && entry.status == ClientAuthStatus::Disabled),
                "direct access disabled"
            );
            records.insert(record.request_id.clone(), record.clone());
        }
        self.save().await?;
        Ok(record)
    }

    pub async fn approve(&self, request_id: &str) -> Result<ClientAuthRecord> {
        let _lock = self.lock().await?;
        self.reload().await?;
        let mut records = self.records.write().await;
        let client_id = &records
            .get(request_id)
            .context("request not found")?
            .client_id;
        anyhow::ensure!(
            !records
                .values()
                .any(|entry| &entry.client_id == client_id
                    && entry.status == ClientAuthStatus::Disabled),
            "direct access disabled"
        );
        let record = records.get_mut(request_id).context("request not found")?;

        if record.status != ClientAuthStatus::Pending {
            anyhow::bail!("request {} is no longer pending", request_id);
        }

        let token = Uuid::new_v4().to_string().replace('-', "");
        record.status = ClientAuthStatus::Approved;
        record.token = Some(token);
        record.updated_at = Utc::now();

        let record = record.clone();
        drop(records);
        self.save().await?;
        Ok(record)
    }

    pub async fn reject(&self, request_id: &str) -> Result<ClientAuthRecord> {
        self.close_pending(request_id, ClientAuthStatus::Rejected)
            .await
    }

    pub async fn change_grant(&self, request_id: &str, action: GrantAction) -> Result<()> {
        let _lock = self.lock().await?;
        self.reload().await?;
        let mut records = self.records.write().await;
        let record = records.get(request_id).context("grant not found")?;
        anyhow::ensure!(
            matches!(
                record.status,
                ClientAuthStatus::Approved | ClientAuthStatus::Disabled
            ),
            "not a grant"
        );
        if matches!(action, GrantAction::Remove) {
            records.remove(request_id);
        } else {
            let enabled = matches!(action, GrantAction::Enable);
            let entry = records.get_mut(request_id).context("grant not found")?;
            entry.status = if enabled {
                ClientAuthStatus::Approved
            } else {
                ClientAuthStatus::Disabled
            };
            entry.updated_at = Utc::now();
        }
        drop(records);
        self.save().await
    }

    pub async fn withdraw(&self, request_id: &str) -> Result<ClientAuthRecord> {
        self.close_pending(request_id, ClientAuthStatus::Withdrawn)
            .await
    }

    async fn close_pending(
        &self,
        request_id: &str,
        status: ClientAuthStatus,
    ) -> Result<ClientAuthRecord> {
        let _lock = self.lock().await?;
        self.reload().await?;
        let mut records = self.records.write().await;
        let record = records.get_mut(request_id).context("request not found")?;
        anyhow::ensure!(
            record.status == ClientAuthStatus::Pending,
            "request is no longer pending"
        );
        record.status = status;
        record.updated_at = Utc::now();
        let result = record.clone();
        drop(records);
        self.save().await?;
        Ok(result)
    }

    async fn save(&self) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            tokio::fs::create_dir_all(parent).await.with_context(|| {
                format!(
                    "failed to create client auth directory: {}",
                    parent.display()
                )
            })?;
        }

        let body = {
            let records = self.records.read().await;
            serde_json::to_string_pretty(&*records).context("failed to encode client auth store")?
        };
        let temporary = self.path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        tokio::fs::write(&temporary, body).await?;
        tokio::fs::rename(&temporary, &self.path)
            .await
            .with_context(|| format!("failed to write client auth store: {}", self.path.display()))
    }

    async fn reload(&self) -> Result<()> {
        *self.records.write().await = read_records(&self.path).await?;
        Ok(())
    }

    async fn lock(&self) -> Result<std::fs::File> {
        let path = self.path.with_extension("lock");
        tokio::task::spawn_blocking(move || -> Result<_> {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            file.lock()?;
            Ok(file)
        })
        .await?
    }
}

async fn read_records(path: &PathBuf) -> Result<HashMap<String, ClientAuthRecord>> {
    let mut records: HashMap<String, ClientAuthRecord> = match tokio::fs::read(path).await {
        Ok(body) => serde_json::from_slice(&body).context("invalid client auth store")?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
        Err(error) => return Err(error.into()),
    };
    let now = Utc::now();
    for record in records.values_mut() {
        expire_pending_at(record, now);
    }
    Ok(records)
}

fn expire_pending_at(record: &mut ClientAuthRecord, now: chrono::DateTime<Utc>) {
    let deadline = record.request_deadline();
    if record.status == ClientAuthStatus::Pending && now >= deadline {
        record.status = ClientAuthStatus::Expired;
        record.updated_at = deadline;
    }
}

fn storage_path() -> PathBuf {
    crate::bridge_settings::data_dir().join("client-auth.json")
}

#[derive(Clone, Copy, clap::ValueEnum)]
pub enum GrantAction {
    Disable,
    Enable,
    Remove,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadline_is_inclusive_and_does_not_expire_approved_access() {
        let created_at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let mut pending = ClientAuthRecord {
            device_kind: None,
            request_id: "request".into(),
            client_id: "client".into(),
            device_name: None,
            status: ClientAuthStatus::Pending,
            token: None,
            created_at,
            updated_at: created_at,
        };
        let deadline = created_at + chrono::Duration::minutes(15);
        let before = deadline - chrono::Duration::nanoseconds(1);
        expire_pending_at(&mut pending, before);
        assert_eq!(pending.status, ClientAuthStatus::Pending);
        let mut approved = pending.clone();
        approved.status = ClientAuthStatus::Approved;
        approved.updated_at = before;
        expire_pending_at(&mut pending, deadline);
        assert_eq!(pending.status, ClientAuthStatus::Expired);
        let later = deadline + chrono::Duration::days(1);
        expire_pending_at(&mut pending, later);
        assert_eq!(pending.updated_at, deadline);
        expire_pending_at(&mut approved, later);
        assert_eq!(approved.status, ClientAuthStatus::Approved);
        assert_eq!(approved.updated_at, before);
    }

    #[tokio::test]
    async fn direct_grant_can_be_disabled_reenabled_and_permanently_removed() {
        let path = std::env::temp_dir().join(format!("client-auth-{}.json", Uuid::new_v4()));
        let store = ClientAuthStore::load_from_path(path.clone()).await;
        let now = Utc::now();
        let request = ClientAuthRecord {
            device_kind: None,
            request_id: "original".into(),
            client_id: "phone".into(),
            device_name: None,
            status: ClientAuthStatus::Pending,
            token: None,
            created_at: now,
            updated_at: now,
        };
        store.upsert(request.clone()).await.unwrap();
        let token = store.approve("original").await.unwrap().token.unwrap();
        store
            .change_grant("original", GrantAction::Disable)
            .await
            .unwrap();
        assert!(!store.token_matches("phone", &token).await);
        assert!(store.get("original").await.unwrap().token.is_none());
        let next = ClientAuthRecord {
            request_id: "next".into(),
            ..request
        };
        assert!(store.upsert(next.clone()).await.is_err());
        store
            .change_grant("original", GrantAction::Enable)
            .await
            .unwrap();
        assert!(store.token_matches("phone", &token).await);
        store
            .change_grant("original", GrantAction::Remove)
            .await
            .unwrap();
        assert!(store.get("original").await.is_none());
        assert!(
            store
                .change_grant("original", GrantAction::Enable)
                .await
                .is_err()
        );
        store.upsert(next).await.unwrap();
        store.approve("next").await.unwrap();
        assert!(!store.token_matches("phone", &token).await);
        tokio::fs::remove_file(path.with_extension("lock"))
            .await
            .unwrap();
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn approve_and_withdraw_accept_only_one_decision() {
        let path = std::env::temp_dir().join(format!("client-auth-{}.json", Uuid::new_v4()));
        let owner = ClientAuthStore::load_from_path(path.clone()).await;
        let requester = ClientAuthStore::load_from_path(path.clone()).await;
        let now = Utc::now();
        owner
            .upsert(ClientAuthRecord {
                device_kind: None,
                request_id: "request".into(),
                client_id: "device".into(),
                device_name: None,
                status: ClientAuthStatus::Pending,
                token: None,
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
        let (approved, withdrawn) =
            tokio::join!(owner.approve("request"), requester.withdraw("request"));
        assert_ne!(approved.is_ok(), withdrawn.is_ok());
        let winner = approved.or(withdrawn).unwrap();
        let saved = owner.get("request").await.unwrap();
        assert_eq!(winner.status, saved.status);
        assert_eq!(
            saved.token.is_some(),
            saved.status == ClientAuthStatus::Approved
        );
        tokio::fs::remove_file(path.with_extension("lock"))
            .await
            .unwrap();
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn terminal_requests_cannot_be_approved_even_after_reopening() {
        let path = std::env::temp_dir().join(format!("client-auth-{}.json", Uuid::new_v4()));
        let store = ClientAuthStore::load_from_path(path.clone()).await;
        for (request_id, minutes) in [("expired", 15), ("rejected", 0)] {
            let created_at = Utc::now() - chrono::Duration::minutes(minutes);
            store
                .upsert(ClientAuthRecord {
                    device_kind: None,
                    request_id: request_id.into(),
                    client_id: request_id.into(),
                    device_name: None,
                    status: ClientAuthStatus::Pending,
                    token: None,
                    created_at,
                    updated_at: created_at,
                })
                .await
                .unwrap();
        }
        store.reject("rejected").await.unwrap();
        let reopened = ClientAuthStore::load_from_path(path.clone()).await;
        for (request_id, status) in [
            ("expired", ClientAuthStatus::Expired),
            ("rejected", ClientAuthStatus::Rejected),
        ] {
            assert_eq!(reopened.get(request_id).await.unwrap().status, status);
            assert!(reopened.approve(request_id).await.is_err());
        }
        tokio::fs::remove_file(path.with_extension("lock"))
            .await
            .unwrap();
        tokio::fs::remove_file(path).await.unwrap();
    }
}
