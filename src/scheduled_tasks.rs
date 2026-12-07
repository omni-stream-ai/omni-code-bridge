use std::{
    fs,
    io::{self, Read},
    path::Path,
    sync::Arc,
};

use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};

use crate::{
    app_state::AppState,
    models::{ApiError, ApiResponse, ProjectSummary},
    session_store::truncate_preview,
};

const MAX_DEFINITION_BYTES: u64 = 1024 * 1024;

#[derive(Default, Serialize)]
struct TaskSource {
    tasks: Vec<ScheduledTask>,
    incomplete: bool,
}

#[derive(Serialize)]
struct ScheduledTask {
    native_id: Option<String>,
    title: String,
    schedule: String,
    project: Option<String>,
    status: Option<&'static str>,
}

#[derive(Deserialize)]
struct CodexDefinition {
    id: Option<String>,
    name: String,
    rrule: String,
    status: Option<String>,
}

#[derive(Deserialize)]
struct ClaudeDefinitions {
    tasks: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct ClaudeDefinition {
    id: Option<String>,
    prompt: String,
    cron: String,
    #[serde(default)]
    recurring: bool,
}

pub(crate) async fn get(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, ApiError> {
    crate::api::authorize_request(&headers, &state).await?;
    let projects = state.list_projects().await;
    let (codex, claude) = tokio::task::spawn_blocking(move || {
        (
            read_codex(&crate::adapter::codex_home_dir().join("automations")),
            read_claude(&projects),
        )
    })
    .await
    .map_err(|_| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Could not read scheduled tasks".into(),
    })?;
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(ApiResponse {
            data: serde_json::json!({ "codex": codex, "claude": claude }),
        }),
    ))
}

fn read_definition(path: &Path) -> io::Result<Option<String>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !metadata.is_file() || metadata.len() > MAX_DEFINITION_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid task file",
        ));
    }
    let mut text = String::new();
    fs::File::open(path)?
        .take(MAX_DEFINITION_BYTES + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > MAX_DEFINITION_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Task file is too large",
        ));
    }
    Ok(Some(text))
}

fn read_codex(root: &Path) -> TaskSource {
    let mut source = TaskSource::default();
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) => {
            source.incomplete = error.kind() != io::ErrorKind::NotFound;
            return source;
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => {
                source.incomplete = true;
                continue;
            }
        };
        match entry.file_type() {
            Ok(kind) if !kind.is_dir() => continue,
            Ok(_) => {}
            Err(_) => {
                source.incomplete = true;
                continue;
            }
        }
        match read_definition(&entry.path().join("automation.toml")) {
            Ok(Some(text)) => match toml::from_str::<CodexDefinition>(&text) {
                Ok(task) if !task.name.trim().is_empty() && !task.rrule.trim().is_empty() => {
                    source.tasks.push(ScheduledTask {
                        native_id: task.id.or_else(|| entry.file_name().into_string().ok()),
                        title: truncate_preview(&task.name, 120),
                        schedule: truncate_preview(&task.rrule, 280),
                        project: None,
                        status: match task.status.as_deref() {
                            Some("ACTIVE") => Some("active"),
                            Some("PAUSED") => Some("paused"),
                            _ => None,
                        },
                    });
                }
                _ => source.incomplete = true,
            },
            Ok(None) => {}
            Err(_) => source.incomplete = true,
        }
    }
    source.tasks.sort_by(|a, b| a.title.cmp(&b.title));
    source
}

fn read_claude(projects: &[ProjectSummary]) -> TaskSource {
    let mut source = TaskSource::default();
    for project in projects {
        let config = Path::new(&project.root_path).join(".claude");
        match fs::symlink_metadata(&config) {
            Ok(metadata) if metadata.is_dir() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            _ => {
                source.incomplete = true;
                continue;
            }
        }
        let definitions = match read_definition(&config.join("scheduled_tasks.json")) {
            Ok(Some(text)) if text.trim().is_empty() => continue,
            Ok(Some(text)) => serde_json::from_str::<ClaudeDefinitions>(&text).ok(),
            Ok(None) => continue,
            Err(_) => None,
        };
        let Some(definitions) = definitions else {
            source.incomplete = true;
            continue;
        };
        for definition in definitions.tasks {
            let Ok(task) = serde_json::from_value::<ClaudeDefinition>(definition) else {
                source.incomplete = true;
                continue;
            };
            let title = task
                .prompt
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty());
            if let Some(title) = title.filter(|_| !task.cron.trim().is_empty()) {
                source.tasks.push(ScheduledTask {
                    native_id: task.id,
                    title: truncate_preview(title, 120),
                    schedule: truncate_preview(&task.cron, 280),
                    project: Some(project.name.clone()),
                    status: Some(if task.recurring { "recurring" } else { "once" }),
                });
            } else {
                source.incomplete = true;
            }
        }
    }
    source
        .tasks
        .sort_by(|a, b| a.project.cmp(&b.project).then(a.title.cmp(&b.title)));
    source
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let dir =
                std::env::temp_dir().join(format!("omni-scheduled-tasks-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }

        fn write(&self, file: &str, contents: &str) {
            let path = self.0.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, contents).unwrap();
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn reads_codex_automations_and_distinguishes_empty_from_partial() {
        let fixture = Fixture::new();
        let root = fixture.0.join("automations");
        let empty = read_codex(&root);
        assert!(empty.tasks.is_empty());
        assert!(!empty.incomplete);
        fixture.write(
            "automations/review/automation.toml",
            r#"name = "Review changes"
rrule = "RRULE:FREQ=DAILY;BYHOUR=9"
status = "PAUSED"
prompt = "private instructions""#,
        );
        fixture.write("automations/removed/memory.md", "old task notes");
        fixture.write("automations/invalid/automation.toml", "name = 3");

        let source = read_codex(&root);
        assert!(source.incomplete);
        assert_eq!(source.tasks.len(), 1);
        assert_eq!(source.tasks[0].title, "Review changes");
        assert_eq!(source.tasks[0].schedule, "RRULE:FREQ=DAILY;BYHOUR=9");
        assert_eq!(source.tasks[0].status, Some("paused"));
        assert!(
            !serde_json::to_string(&source)
                .unwrap()
                .contains("private instructions")
        );
    }

    #[test]
    fn reads_claude_project_schedules_even_if_another_entry_is_invalid() {
        let fixture = Fixture::new();
        let project = ProjectSummary {
            id: "alpha".into(),
            name: "Alpha".into(),
            root_path: fixture.0.to_str().unwrap().into(),
            updated_at: chrono::Utc::now(),
            session_count: 0,
            last_session_preview: None,
            icon_data_uri: None,
            git_branch: None,
            git_status: None,
        };
        fixture.write(
            ".claude/scheduled_tasks.json",
            r#"{"tasks":[
                {"id":"12345678","createdAt":1780000000000,"prompt":"\nReview CI\nTask details","cron":"*/15 * * * *","recurring":true},
                {"id":"invalid"},
                {"id":"abcdefgh","createdAt":1780000000001,"prompt":"Check build","cron":"15 10 3 12 *"}
            ]}"#,
        );

        let source = read_claude(&[project]);
        assert!(source.incomplete);
        assert_eq!(source.tasks.len(), 2);
        assert_eq!(source.tasks[0].status, Some("once"));
        let task = &source.tasks[1];
        assert_eq!(task.title, "Review CI");
        assert_eq!(task.schedule, "*/15 * * * *");
        assert_eq!(task.project.as_deref(), Some("Alpha"));
        assert_eq!(task.status, Some("recurring"));
    }
}
