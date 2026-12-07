use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures_util::{StreamExt, stream};
use serde::Serialize;

use crate::{
    app_state::{resolve_git_dir, workspace_project_git_status},
    models::{GitStatusDetail, SessionDiffEvent},
    session_domain::{ActivityKind, ArtifactKind, EntityState, Turn},
};

#[derive(Serialize)]
pub(crate) struct SessionInformation {
    pub repositories: Option<Vec<SessionRepository>>,
    pub changed_files: Vec<String>,
    pub overview_sections: Vec<crate::built_in_plugins::OverviewSection>,
}

#[derive(Serialize)]
pub(crate) struct SessionRepository {
    name: String,
    path: String,
    status: Option<GitStatusDetail>,
}

pub(crate) async fn repositories(project_path: &str) -> Option<Vec<SessionRepository>> {
    if project_path.contains("://") {
        return Some(Vec::new());
    }
    let root = PathBuf::from(project_path);
    let paths = tokio::time::timeout(
        Duration::from_secs(4),
        tokio::task::spawn_blocking({
            let root = root.clone();
            move || discover(&root)
        }),
    )
    .await
    .ok()?
    .ok()?
    .ok()?;
    let status_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let repositories = stream::iter(paths)
        .map(|path| {
            let root = &root;
            async move {
                let name = path
                    .file_name()
                    .unwrap_or(path.as_os_str())
                    .to_string_lossy()
                    .into_owned();
                let relative = path
                    .strip_prefix(root)
                    .expect("discovered repository is within project");
                let key = if relative.as_os_str().is_empty() {
                    ".".to_owned()
                } else {
                    relative
                        .components()
                        .map(|part| part.as_os_str().to_string_lossy())
                        .collect::<Vec<_>>()
                        .join("/")
                };
                let display_path = path.to_string_lossy();
                let status = tokio::time::timeout_at(
                    status_deadline,
                    workspace_project_git_status(&display_path),
                )
                .await
                .ok()
                .flatten();
                SessionRepository {
                    name,
                    path: key,
                    status,
                }
            }
        })
        .buffered(8)
        .collect()
        .await;
    Some(repositories)
}

fn is_repository(path: &Path) -> bool {
    resolve_git_dir(path).is_some_and(|directory| directory.join("HEAD").is_file())
}

fn discover(root: &Path) -> io::Result<Vec<PathBuf>> {
    if is_repository(root) {
        return Ok(vec![root.to_owned()]);
    }
    let mut parents = vec![root.to_owned()];
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    let mut unreadable = None;
    for _ in 0..3 {
        let mut next = Vec::new();
        for parent in parents {
            let mut directories = Vec::new();
            let entries = match std::fs::read_dir(parent) {
                Ok(entries) => entries,
                Err(error) => {
                    unreadable.get_or_insert(error);
                    continue;
                }
            };
            for entry in entries {
                if std::time::Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "repository discovery timed out",
                    ));
                }
                let entry = entry?;
                if entry.file_name() != ".git" && entry.file_type()?.is_dir() {
                    directories.push(entry.path());
                }
            }
            directories.sort_unstable();
            let repositories = directories
                .iter()
                .filter(|path| is_repository(path))
                .cloned()
                .collect::<Vec<_>>();
            if !repositories.is_empty() {
                return Ok(repositories);
            }
            next.extend(directories);
        }
        parents = next;
    }
    match unreadable {
        Some(error) => Err(error),
        None => Ok(Vec::new()),
    }
}

pub(crate) fn changed_files(
    turns: &[Turn],
    diffs: &[SessionDiffEvent],
    root: Option<&str>,
) -> Vec<String> {
    let mut entries = HashMap::<String, Option<DateTime<Utc>>>::new();
    let root = root.map(|path| path.replace('\\', "/"));
    let mut collect = |path: &str, updated_at: Option<DateTime<Utc>>| {
        let path = path.trim().replace('\\', "/");
        let path = root
            .as_deref()
            .and_then(|root| path.strip_prefix(root.trim_end_matches('/')))
            .and_then(|path| path.strip_prefix('/'))
            .unwrap_or(&path)
            .trim_start_matches("./");
        if path.is_empty() {
            return;
        }
        let entry = entries.entry(path.to_owned()).or_default();
        *entry = (*entry).max(updated_at);
    };
    for diff in diffs {
        for path in &diff.files {
            collect(path, None);
        }
    }
    for turn in turns {
        for artifact in &turn.artifacts {
            match artifact.kind {
                ArtifactKind::TurnCumulativeDiff => {
                    if let Some(files) = artifact.payload["files"].as_array() {
                        for path in files.iter().filter_map(|path| path.as_str()) {
                            collect(path, Some(artifact.updated_at));
                        }
                    }
                }
                ArtifactKind::GeneratedFile if artifact.state == EntityState::Completed => {
                    if let Some(path) = artifact.payload["path"].as_str() {
                        collect(path, Some(artifact.updated_at));
                    }
                }
                _ => {}
            }
        }
        let activities = || turn.segments.iter().flat_map(|segment| &segment.activities);
        for activity in activities() {
            let payload = &activity.payload;
            if activity.kind != ActivityKind::ToolResult
                || activity.state != EntityState::Completed
                || payload["source"].as_str() != Some("pi")
                || payload["is_error"].as_bool() == Some(true)
                || !matches!(payload["tool_name"].as_str(), Some("write" | "edit"))
            {
                continue;
            }
            let args = payload.get("args").or_else(|| {
                let id = payload["tool_call_id"].as_str()?;
                activities()
                    .find(|item| {
                        item.kind == ActivityKind::ToolCall
                            && item.payload["source"].as_str() == Some("pi")
                            && item.payload["tool_call_id"].as_str() == Some(id)
                    })?
                    .payload
                    .get("args")
            });
            if let Some(path) = args.and_then(|value| value["path"].as_str()) {
                collect(path, Some(activity.updated_at));
            }
        }
    }
    let mut entries = entries.into_iter().collect::<Vec<_>>();
    entries.sort_unstable_by(|(name, time), (other_name, other_time)| {
        other_time.cmp(time).then_with(|| name.cmp(other_name))
    });
    entries.into_iter().map(|(path, _)| path).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("omni-repositories-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&root).unwrap();
            Self(root)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn add_repository(path: &Path) {
        let git = path.join(".git");
        std::fs::create_dir_all(&git).unwrap();
        std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    }

    #[test]
    fn discovery_selects_the_project_or_the_first_repository_and_its_siblings() {
        let dir = TestDirectory::new();
        let root = dir.path();
        for path in ["a/nested/repo", "b/client", "b/server", "c/repo"] {
            add_repository(&root.join(path));
        }
        assert_eq!(
            discover(root).unwrap(),
            [root.join("b/client"), root.join("b/server")]
        );
        add_repository(root);
        assert_eq!(discover(root).unwrap(), [root.to_owned()]);
    }

    #[test]
    fn discovery_checks_the_third_level_and_recognizes_worktrees() {
        let dir = TestDirectory::new();
        let root = dir.path().join("project");
        add_repository(&root.join("a/b/c/too-deep"));
        assert!(discover(&root).unwrap().is_empty());
        let worktree_metadata = dir.path().join("repo/.git");
        add_repository(&dir.path().join("repo"));
        let worktree = root.join("a/b/worktree");
        std::fs::create_dir(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}", worktree_metadata.display()),
        )
        .unwrap();
        assert_eq!(discover(&root).unwrap(), [worktree]);
    }

    #[tokio::test]
    async fn repository_status_is_scoped_to_each_discovered_working_tree() {
        let dir = TestDirectory::new();
        for name in ["client", "server"] {
            let path = dir.path().join(name);
            std::fs::create_dir(&path).unwrap();
            assert!(
                std::process::Command::new("git")
                    .args(["init", "-q", "-b", name])
                    .current_dir(&path)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        std::fs::write(dir.path().join("client/notes.md"), "changed").unwrap();
        let repos = repositories(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(repos.len(), 2);
        assert_eq!(repos[0].path, "client");
        let client = repos[0].status.as_ref().unwrap();
        assert_eq!(client.branch.as_deref(), Some("client"));
        assert_eq!(client.changed_count, 1);
        assert!(!repos[1].status.as_ref().unwrap().dirty);
    }

    #[test]
    fn legacy_diffs_deduplicate_absolute_and_relative_project_paths() {
        let event = SessionDiffEvent {
            session_id: "session".into(),
            conversation_turn_id: None,
            files: [
                "docs/README.MD",
                "/project/docs/README.MD",
                "./notes.markdown",
                "lib/main.dart",
                "other.md.bak",
            ]
            .map(str::to_owned)
            .to_vec(),
            added: None,
            removed: None,
            patch: None,
            summary: None,
        };
        assert_eq!(
            changed_files(&[], &[event], Some("/project")),
            [
                "docs/README.MD",
                "lib/main.dart",
                "notes.markdown",
                "other.md.bak"
            ]
        );
    }
}
