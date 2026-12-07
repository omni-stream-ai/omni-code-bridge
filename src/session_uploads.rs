use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::session_domain::{Attachment, DomainMessage};
use crate::session_domain_store::DomainStoreError;

pub(crate) const ID_PREFIX: &str = "session-upload-";
pub(crate) const CLAIM_HEADER: &str = "x-omni-upload-claim";
const STAGING_SECONDS: i64 = 24 * 60 * 60;

pub(crate) const SCHEMA: &str = r#"
    CREATE TABLE IF NOT EXISTS domain_session_uploads (
        id TEXT PRIMARY KEY,
        session_id TEXT NOT NULL REFERENCES domain_sessions(id) ON DELETE CASCADE,
        uploader TEXT NOT NULL,
        claim_hash TEXT NOT NULL,
        file_name TEXT NOT NULL,
        content_type TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        digest TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        bound INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS domain_session_uploads_expiry
        ON domain_session_uploads(expires_at) WHERE bound = 0;
"#;

pub(crate) struct UploadClaims<'a> {
    pub(crate) uploader: &'a str,
    pub(crate) tokens: &'a HashMap<String, String>,
    pub(crate) require_verified: bool,
    pub(crate) legacy_root: &'a Path,
}

pub(crate) struct StagedUpload<'a> {
    pub(crate) id: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) uploader: &'a str,
    pub(crate) claim: &'a str,
    pub(crate) file_name: &'a str,
    pub(crate) content_type: &'a str,
    pub(crate) bytes: &'a [u8],
}

pub(crate) struct UploadRecord {
    pub(crate) session_id: String,
    pub(crate) content_type: String,
    file_name: String,
    size_bytes: u64,
    uploader: String,
    claim_hash: String,
    expires_at: i64,
    pub(crate) bound: bool,
}

impl UploadRecord {
    pub(crate) fn can_read(&self, uploader: &str, claim: Option<&str>) -> bool {
        self.bound || self.can_bind(uploader, claim)
    }

    fn can_bind(&self, uploader: &str, claim: Option<&str>) -> bool {
        self.expires_at > chrono::Utc::now().timestamp()
            && self.uploader == uploader
            && claim.is_some_and(|claim| self.claim_hash == hash(claim.as_bytes()))
    }

    fn attachment(&self, requested: &Attachment) -> Attachment {
        Attachment {
            id: requested.id.clone(),
            attachment_id: requested.attachment_id.clone(),
            label: requested.label.clone(),
            kind: if self.content_type.starts_with("image/") {
                "image"
            } else {
                "file"
            }
            .into(),
            file_name: self.file_name.clone(),
            content_type: self.content_type.clone(),
            size_bytes: self.size_bytes,
            url: format!("/uploads/{}", requested.id),
            provider_reference: None,
        }
    }
}

pub(crate) fn scoped_id(id: &str) -> bool {
    id.starts_with(ID_PREFIX)
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && !id.contains("..")
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn register(connection: &Connection, upload: &StagedUpload<'_>) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO domain_session_uploads
            (id, session_id, uploader, claim_hash, file_name, content_type, size_bytes, digest, expires_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            upload.id, upload.session_id, upload.uploader, hash(upload.claim.as_bytes()),
            upload.file_name, upload.content_type, upload.bytes.len() as i64, hash(upload.bytes),
            chrono::Utc::now().timestamp() + STAGING_SECONDS,
        ],
    )?;
    Ok(())
}

pub(crate) fn lookup(connection: &Connection, id: &str) -> rusqlite::Result<Option<UploadRecord>> {
    connection.query_row(
        "SELECT session_id, uploader, claim_hash, file_name, content_type, size_bytes, expires_at, bound
         FROM domain_session_uploads WHERE id = ?1",
        [id],
        |row| Ok(UploadRecord {
            session_id: row.get(0)?,
            uploader: row.get(1)?,
            claim_hash: row.get(2)?,
            file_name: row.get(3)?,
            content_type: row.get(4)?,
            size_bytes: row.get(5)?,
            expires_at: row.get(6)?,
            bound: row.get(7)?,
        }),
    ).optional()
}

// A scoped reference is rebound only from an authenticated upload or from the
// same session's existing binding. Call inside the command acceptance transaction.
pub(crate) fn bind(
    connection: &Connection,
    root: &Path,
    session_id: &str,
    requested: &[Attachment],
    claims: Option<&UploadClaims<'_>>,
) -> Result<Vec<Attachment>, DomainStoreError> {
    let mut canonical = Vec::with_capacity(requested.len());
    let mut unavailable = Vec::new();
    for attachment in requested {
        let id = &attachment.id;
        let accepted = if scoped_id(id) {
            let record = lookup(connection, id).map_err(storage)?;
            record
                .filter(|upload| {
                    upload.session_id == session_id
                        && valid_id(id)
                        && has_size(&root.join(id), upload.size_bytes)
                        && (upload.bound
                            || claims.is_some_and(|claims| {
                                upload.can_bind(
                                    claims.uploader,
                                    claims.tokens.get(id).map(String::as_str),
                                )
                            }))
                })
                .map(|upload| upload.attachment(attachment))
        } else if let Some(claims) = claims.filter(|claims| claims.require_verified) {
            verify_legacy(connection, claims.legacy_root, session_id, attachment)?
        } else {
            Some(attachment.clone())
        };
        if let Some(accepted) = accepted {
            canonical.push(accepted);
        } else {
            unavailable.push(
                attachment
                    .attachment_id
                    .clone()
                    .unwrap_or_else(|| id.clone()),
            );
        }
    }
    if !unavailable.is_empty() {
        return Err(DomainStoreError::AttachmentsUnavailable(unavailable));
    }
    for attachment in canonical.iter().filter(|item| scoped_id(&item.id)) {
        connection.execute(
            "UPDATE domain_session_uploads SET bound = 1, claim_hash = '' WHERE id = ?1 AND bound = 0",
            [&attachment.id],
        ).map_err(storage)?;
    }
    Ok(canonical)
}

fn has_size(path: &Path, length: u64) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|info| info.is_file() && info.len() == length)
}

// A previously stored attachment must identify an actual legacy upload, not
// just a file or an arbitrary link supplied with the new command.
fn verify_legacy(
    connection: &Connection,
    root: &Path,
    session_id: &str,
    attachment: &Attachment,
) -> Result<Option<Attachment>, DomainStoreError> {
    let id = &attachment.id;
    if !valid_id(id) {
        return Ok(None);
    }
    let disk_path = root.join(id);
    let Ok(file) = std::fs::symlink_metadata(&disk_path) else {
        return Ok(None);
    };
    if !file.is_file() {
        return Ok(None);
    }
    let url_path = format!("/uploads/{id}");
    let mut query = connection.prepare(
        "SELECT item.value FROM domain_turns t, json_each(t.state_json, '$.user_message.attachments') item
         WHERE t.session_id = ?1 AND json_extract(item.value, '$.id') = ?2
         UNION ALL
         SELECT item.value FROM domain_turns t, json_each(t.state_json, '$.segments') s,
             json_each(s.value, '$.message.attachments') item
         WHERE t.session_id = ?1 AND json_extract(s.value, '$.kind') = 'user_message'
             AND json_extract(item.value, '$.id') = ?2
         UNION ALL
         SELECT item.value FROM domain_session_queue q, json_each(q.view_json, '$.attachments') item
         WHERE q.session_id = ?1 AND json_extract(item.value, '$.id') = ?2",
    ).map_err(storage)?;
    let rows = query
        .query_map(params![session_id, id], |row| row.get::<_, String>(0))
        .map_err(storage)?;
    for row in rows {
        let mut stored: Attachment = serde_json::from_str(&row.map_err(storage)?)
            .map_err(|error| DomainStoreError::Storage(error.to_string()))?;
        let url_matches = stored.url == url_path
            || Path::new(&stored.url) == disk_path
            || url::Url::parse(&stored.url).is_ok_and(|url| url.path() == url_path);
        if url_matches && stored.size_bytes == file.len() {
            stored.attachment_id = attachment.attachment_id.clone();
            stored.label = attachment.label.clone();
            stored.url = disk_path.to_string_lossy().into_owned();
            return Ok(Some(stored));
        }
    }
    Ok(None)
}

pub(crate) fn provider_message(
    root: &Path,
    original: &DomainMessage,
) -> Result<DomainMessage, String> {
    let mut message = original.clone();
    for attachment in &mut message.attachments {
        if scoped_id(&attachment.id) {
            let path = root.join(&attachment.id);
            if !valid_id(&attachment.id) || !has_size(&path, attachment.size_bytes) {
                return Err(format!(
                    "Attachment \"{}\" is unavailable",
                    attachment.file_name
                ));
            }
            attachment.url = path.to_string_lossy().into_owned();
        }
    }
    Ok(message)
}

pub(crate) fn remove_expired(connection: &mut Connection, root: &Path) -> Result<(), String> {
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| error.to_string())?;
    let expired = {
        let mut statement = transaction
            .prepare("SELECT id FROM domain_session_uploads WHERE bound = 0 AND expires_at <= ?1")
            .map_err(|error| error.to_string())?;
        statement
            .query_map([chrono::Utc::now().timestamp()], |row| {
                row.get::<_, String>(0)
            })
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .map_err(|error| error.to_string())?
    };
    for id in expired {
        if !valid_id(&id) {
            continue;
        }
        match std::fs::remove_file(root.join(&id)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => continue,
        }
        transaction
            .execute("DELETE FROM domain_session_uploads WHERE id = ?1", [&id])
            .map_err(|error| error.to_string())?;
    }
    if let Ok(entries) = std::fs::read_dir(root) {
        let cutoff =
            std::time::SystemTime::now() - std::time::Duration::from_secs(STAGING_SECONDS as u64);
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(id) = name.to_str().filter(|id| scoped_id(id) && valid_id(id)) else {
                continue;
            };
            let is_old_file = entry.metadata().is_ok_and(|entry| {
                entry.is_file() && entry.modified().is_ok_and(|modified| modified < cutoff)
            });
            if is_old_file
                && lookup(&transaction, id)
                    .map_err(|error| error.to_string())?
                    .is_none()
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
    transaction.commit().map_err(|error| error.to_string())
}

pub(crate) fn contains_path(root: &Path, path: &Path) -> bool {
    std::fs::canonicalize(root).is_ok_and(|canonical: PathBuf| path.starts_with(canonical))
}

fn storage(error: rusqlite::Error) -> DomainStoreError {
    DomainStoreError::Storage(error.to_string())
}
