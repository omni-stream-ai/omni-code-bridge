use std::{
    collections::VecDeque,
    fs,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::{Path as RoutePath, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::{get, post, put},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    api::authorize_request,
    app_state::AppState,
    bridge_settings::BridgeSettings,
    models::{ApiError, ApiResponse},
};

struct Plugin {
    id: &'static str,
    name: &'static str,
    description: &'static str,
    overview: Option<OverviewContribution>,
    preview_extensions: &'static [&'static str],
    skill_files: &'static [(&'static str, &'static [u8])],
}

struct OverviewContribution {
    default_title: &'static str,
    default_order: i32,
    file_extensions: &'static [&'static str],
}

macro_rules! openpencil_skill_files {
    ($($path:literal),* $(,)?) => {
        &[$(($path, include_bytes!(concat!("../plugins/openpencil/agent/", $path)))),*]
    };
}

const PLUGINS: &[Plugin] = &[Plugin {
    id: "openpencil",
    name: "OpenPencil",
    description: "Browse and preview OpenPencil design files.",
    overview: Some(OverviewContribution {
        default_title: "OpenPencil",
        default_order: 150,
        file_extensions: &["op"],
    }),
    preview_extensions: &["op"],
    skill_files: openpencil_skill_files![
        "skills/openpencil-design/SKILL.md",
        "skills/openpencil-design/LICENSE",
        "skills/openpencil-design/UPSTREAM.md",
        "skills/design-draft/SKILL.md",
        "skills/design-draft/scripts/check-op.mjs",
    ],
}];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PluginSettings {
    enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    overview: Option<OverviewSettings>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OverviewSettings {
    title: Option<String>,
    order: i32,
}

#[derive(Serialize)]
struct PluginEntry {
    id: &'static str,
    name: &'static str,
    description: &'static str,
    installed: bool,
    update_available: bool,
    #[serde(flatten)]
    settings: PluginSettings,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_overview_title: Option<&'static str>,
    preview_extensions: &'static [&'static str],
    skills_available: bool,
    skills: Vec<InstalledSkill>,
}

#[derive(Serialize)]
struct InstalledSkill {
    name: &'static str,
    path: PathBuf,
}

struct InstalledBundle {
    directory: PathBuf,
    digest: String,
}

const OWNER_FILE: &str = ".omni-code-plugin";
const PACKAGE_FILE: &str = ".omni-code-package";

#[derive(Serialize)]
pub(crate) struct OverviewSection {
    plugin_id: &'static str,
    title: Option<String>,
    default_title: &'static str,
    order: i32,
    files: Vec<OverviewFile>,
}

#[derive(Serialize)]
struct OverviewFile {
    path: String,
}

impl Plugin {
    fn settings(&self, settings: &BridgeSettings, installed: bool) -> PluginSettings {
        let configured = settings.built_in_plugins.get(self.id);
        PluginSettings {
            enabled: installed && configured.is_none_or(|settings| settings.enabled),
            overview: self.overview.as_ref().map(|contribution| {
                configured
                    .and_then(|settings| settings.overview.clone())
                    .unwrap_or(OverviewSettings {
                        title: None,
                        order: contribution.default_order,
                    })
            }),
        }
    }

    fn entry(&self, settings: &BridgeSettings, root: Option<&Path>) -> PluginEntry {
        let bundle = root.and_then(|root| self.installed_bundle(root));
        PluginEntry {
            id: self.id,
            name: self.name,
            description: self.description,
            installed: bundle.is_some(),
            update_available: bundle
                .as_ref()
                .is_some_and(|bundle| bundle.digest != self.package_digest()),
            settings: self.settings(settings, bundle.is_some()),
            default_overview_title: self.overview.as_ref().map(|item| item.default_title),
            preview_extensions: self.preview_extensions,
            skills_available: !self.skill_files.is_empty(),
            skills: bundle
                .map(|bundle| self.installed_skills(&bundle.directory))
                .unwrap_or_default(),
        }
    }

    fn installed_skills(&self, directory: &Path) -> Vec<InstalledSkill> {
        self.skill_files
            .iter()
            .filter_map(|(path, _)| {
                let relative = path.strip_prefix("skills/")?;
                let name = relative.strip_suffix("/SKILL.md")?;
                let path = directory.join(relative);
                path.is_file().then_some(InstalledSkill { name, path })
            })
            .collect()
    }

    fn package_digest(&self) -> String {
        let mut digest = Sha256::new();
        for (path, content) in self.skill_files {
            digest.update(path.as_bytes());
            digest.update((content.len() as u64).to_le_bytes());
            digest.update(content);
        }
        format!("{:x}", digest.finalize())
    }

    fn group(&self, root: &Path) -> PathBuf {
        root.join(format!("omni-code-{}", self.id))
    }

    fn installed_bundle(&self, root: &Path) -> Option<InstalledBundle> {
        let group = self.group(root);
        if !self.owns_group(&group) {
            return None;
        }
        let directory = group.join("skills");
        let digest = self.bundle_digest(&directory)?;
        Some(InstalledBundle { directory, digest })
    }

    fn bundle_digest(&self, directory: &Path) -> Option<String> {
        let receipt = read_receipt(directory, PACKAGE_FILE)?;
        let (id, digest) = receipt.split_once('\n')?;
        (id == self.id && digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()))
            .then(|| digest.to_owned())
    }

    fn owns_group(&self, group: &Path) -> bool {
        read_receipt(group, OWNER_FILE).is_some_and(|id| id == self.id)
    }

    fn write_bundle(&self, staging: &Path, digest: &str) -> io::Result<()> {
        for (path, content) in self.skill_files {
            let relative = path.strip_prefix("skills/").ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, "Invalid bundled skill path")
            })?;
            let target = staging.join(relative);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(target, content)?;
        }
        fs::write(staging.join(PACKAGE_FILE), format!("{}\n{digest}", self.id))
    }
}

fn read_receipt(directory: &Path, file: &str) -> Option<String> {
    if !fs::symlink_metadata(directory).ok()?.file_type().is_dir() {
        return None;
    }
    let path = directory.join(file);
    let metadata = fs::symlink_metadata(&path).ok()?;
    if !metadata.file_type().is_file() || metadata.len() > 256 {
        return None;
    }
    fs::read_to_string(&path).ok()
}

fn shared_skills_root() -> Option<PathBuf> {
    let profile = std::env::var_os("HOME");
    #[cfg(windows)]
    let profile = profile.or_else(|| std::env::var_os("USERPROFILE"));
    let home = PathBuf::from(profile?);
    home.is_absolute().then(|| home.join(".agents/skills"))
}

#[derive(Clone, Copy)]
enum PackageAction {
    Install,
    Update,
}

fn materialize_package(plugin: &Plugin, root: &Path, action: PackageAction) -> io::Result<()> {
    fs::create_dir_all(root)?;
    let root = root.canonicalize()?;
    let state = root.parent().ok_or_else(|| {
        io::Error::new(
            ErrorKind::InvalidInput,
            "The shared skill root has no parent",
        )
    })?;
    // Bridge processes using the same user skill directory share this lock.
    let lock = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(state.join(".omni-code-built-in-plugins.lock"))?;
    lock.lock()?;

    let group = plugin.group(&root);
    let owned = plugin.owns_group(&group);
    if group.symlink_metadata().is_ok() && !owned {
        return Err(io::Error::new(
            ErrorKind::AlreadyExists,
            "The plugin skill folder already exists and is not managed by Omni Code",
        ));
    }
    let live = group.join("skills");
    let previous = state.join(format!(".omni-code-{}.previous", plugin.id));
    // Restore the last installed package if an interrupted update only moved it
    // out of the shared skill directory.
    if owned
        && matches!(live.symlink_metadata(), Err(error) if error.kind() == ErrorKind::NotFound)
        && plugin.bundle_digest(&previous).is_some()
    {
        fs::rename(&previous, &live)?;
    }
    let current = plugin.installed_bundle(&root);
    let digest = plugin.package_digest();
    match (action, &current) {
        (PackageAction::Install, Some(_)) => return Ok(()),
        (PackageAction::Update, Some(bundle)) if bundle.digest == digest => return Ok(()),
        (PackageAction::Update, None) => {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                "Install the plugin first",
            ));
        }
        _ => {}
    }
    if live.symlink_metadata().is_ok() && current.is_none() {
        return Err(io::Error::new(
            ErrorKind::AlreadyExists,
            "The local skills directory is not managed by this plugin",
        ));
    }
    if previous.symlink_metadata().is_ok() {
        if plugin.bundle_digest(&previous).is_none() {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "The plugin update backup path already exists",
            ));
        }
        fs::remove_dir_all(&previous)?;
    }

    // Stage outside the shared skill directory so discovery only sees published
    // packages. Reserve the plugin folder with create_dir, which cannot replace
    // an existing user directory.
    let staging = state.join(format!(".omni-code-{}-{}", plugin.id, uuid::Uuid::new_v4()));
    fs::create_dir(&staging)?;
    let mut created_group = false;
    let result = (|| {
        plugin.write_bundle(&staging, &digest)?;
        if !owned {
            fs::create_dir(&group)?;
            created_group = true;
            fs::write(group.join(OWNER_FILE), plugin.id)?;
        }
        if current.is_some() {
            fs::rename(&live, &previous)?;
        }
        if let Err(error) = fs::rename(&staging, &live) {
            if current.is_some() {
                // Keep the backup available for the next retry if restoration
                // itself fails.
                let _ = fs::rename(&previous, &live);
            }
            return Err(error);
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&staging);
        if created_group {
            let _ = fs::remove_file(group.join(OWNER_FILE));
            let _ = fs::remove_dir(&group);
        }
    } else if current.is_some() {
        let _ = fs::remove_dir_all(&previous);
    }
    result
}

pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/plugins/built-in", get(list))
        .route("/plugins/built-in/{id}", put(update))
        .route("/plugins/built-in/{id}/skills", get(download_skills))
        .route("/plugins/built-in/{id}/install", post(install))
        .route("/plugins/built-in/{id}/update", post(update_package))
}

async fn list(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ApiResponse<Vec<PluginEntry>>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let settings = state.settings_store().get().await;
    let root = shared_skills_root();
    let data = PLUGINS
        .iter()
        .map(|plugin| plugin.entry(&settings, root.as_deref()))
        .collect();
    Ok(Json(ApiResponse { data }))
}

async fn install(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    RoutePath(id): RoutePath<String>,
) -> Result<Json<ApiResponse<PluginEntry>>, ApiError> {
    mutate_package(headers, state, id, PackageAction::Install).await
}

async fn update_package(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    RoutePath(id): RoutePath<String>,
) -> Result<Json<ApiResponse<PluginEntry>>, ApiError> {
    mutate_package(headers, state, id, PackageAction::Update).await
}

async fn mutate_package(
    headers: HeaderMap,
    state: Arc<AppState>,
    id: String,
    action: PackageAction,
) -> Result<Json<ApiResponse<PluginEntry>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let plugin = PLUGINS
        .iter()
        .find(|plugin| plugin.id == id)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Plugin package not found".to_owned()))?;
    let root = shared_skills_root().ok_or_else(|| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not locate the Bridge account's shared skill directory".to_owned(),
        )
    })?;
    let install_root = root.clone();
    tokio::task::spawn_blocking(move || materialize_package(plugin, &install_root, action))
        .await
        .map_err(|error| {
            eprintln!("Omni Code plugin installer did not finish: {error:#}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not install or update the plugin package".to_owned(),
            )
        })?
        .map_err(|error| match error.kind() {
            ErrorKind::AlreadyExists | ErrorKind::NotFound => {
                (StatusCode::CONFLICT, error.to_string())
            }
            _ => {
                eprintln!("failed to write an Omni Code plugin package: {error:#}");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Could not install or update the plugin package".to_owned(),
                )
            }
        })?;
    let settings = state.settings_store().get().await;
    Ok(Json(ApiResponse {
        data: plugin.entry(&settings, Some(&root)),
    }))
}

async fn download_skills(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    RoutePath(id): RoutePath<String>,
) -> Result<impl IntoResponse, ApiError> {
    authorize_request(&headers, &state).await?;
    let plugin = PLUGINS
        .iter()
        .find(|plugin| plugin.id == id && !plugin.skill_files.is_empty())
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Skill package not found".to_owned()))?;
    let archive = package_skills(plugin).map_err(|error| {
        eprintln!("failed to package Omni Code skills: {error:#}");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not prepare the skill package".to_owned(),
        )
    })?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/gzip".to_owned()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{}-skills.tar.gz\"", plugin.id),
            ),
        ],
        archive,
    ))
}

fn package_skills(plugin: &Plugin) -> std::io::Result<Vec<u8>> {
    use flate2::{Compression, write::GzEncoder};

    let mut archive = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
    for (path, content) in plugin.skill_files {
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o644);
        header.set_size(content.len() as u64);
        archive.append_data(&mut header, format!("{}/{path}", plugin.id), *content)?;
    }
    archive.into_inner()?.finish()
}

async fn update(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
    RoutePath(id): RoutePath<String>,
    Json(mut input): Json<PluginSettings>,
) -> Result<Json<ApiResponse<PluginEntry>>, ApiError> {
    authorize_request(&headers, &state).await?;
    let plugin = PLUGINS
        .iter()
        .find(|plugin| plugin.id == id)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Unknown Omni Code plugin".to_owned()))?;
    let root = shared_skills_root();
    if !root
        .as_deref()
        .is_some_and(|root| plugin.installed_bundle(root).is_some())
    {
        return Err((StatusCode::CONFLICT, "Install the plugin first".to_owned()).into());
    }
    if let Some(overview) = &mut input.overview {
        if plugin.overview.is_none() || !(0..=999).contains(&overview.order) {
            return Err((
                StatusCode::BAD_REQUEST,
                "Overview position must be between 0 and 999 for a plugin with an overview section"
                    .to_owned(),
            )
                .into());
        }
        let title = overview.title.as_deref().unwrap_or_default().trim();
        if title.chars().count() > 80 || title.chars().any(char::is_control) {
            return Err((
                StatusCode::BAD_REQUEST,
                "Overview titles must be a single line of at most 80 characters".to_owned(),
            )
                .into());
        }
        overview.title = (!title.is_empty()).then(|| title.to_owned());
    }
    let settings = state
        .settings_store()
        .update(|settings| {
            let mut configured = plugin.settings(settings, true);
            configured.enabled = input.enabled;
            if input.overview.is_some() {
                configured.overview = input.overview;
            }
            settings.built_in_plugins.insert(id, configured);
        })
        .await
        .map_err(|error| {
            eprintln!("failed to save Omni Code plugin settings: {error:#}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not save the Omni Code plugin settings".to_owned(),
            )
        })?;
    Ok(Json(ApiResponse {
        data: plugin.entry(&settings, root.as_deref()),
    }))
}

pub(crate) async fn overview_sections(
    project_root: Option<&str>,
    settings: &BridgeSettings,
) -> Vec<OverviewSection> {
    let root = shared_skills_root();
    overview_sections_with_skills(project_root, settings, root.as_deref()).await
}

async fn overview_sections_with_skills(
    project_root: Option<&str>,
    settings: &BridgeSettings,
    skills_root: Option<&Path>,
) -> Vec<OverviewSection> {
    let Some(root) = project_root.filter(|root| !root.contains("://")) else {
        return Vec::new();
    };
    let mut active = PLUGINS
        .iter()
        .filter_map(|plugin| {
            let installed = skills_root.is_some_and(|root| plugin.installed_bundle(root).is_some());
            let settings = plugin.settings(settings, installed);
            if !settings.enabled {
                return None;
            }
            Some((plugin.id, plugin.overview.as_ref()?, settings.overview?))
        })
        .collect::<Vec<_>>();
    if active.is_empty() {
        return Vec::new();
    }
    active.sort_by_key(|(id, _, settings)| (settings.order, *id));
    let root = PathBuf::from(root);
    tokio::task::spawn_blocking(move || {
        let paths = find_project_files(&root, |path| {
            active
                .iter()
                .any(|(_, contribution, _)| matches_extension(path, contribution.file_extensions))
        });
        active
            .into_iter()
            .map(|(id, contribution, settings)| OverviewSection {
                plugin_id: id,
                title: settings.title,
                default_title: contribution.default_title,
                order: settings.order,
                files: paths
                    .iter()
                    .filter(|path| matches_extension(Path::new(path), contribution.file_extensions))
                    .cloned()
                    .map(|path| OverviewFile { path })
                    .collect(),
            })
            .collect()
    })
    .await
    .unwrap_or_default()
}

fn matches_extension(path: &Path, extensions: &[&str]) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            extensions
                .iter()
                .any(|registered| extension.eq_ignore_ascii_case(registered))
        })
}

fn find_project_files(root: &Path, matches: impl Fn(&Path) -> bool) -> Vec<String> {
    let mut directories = VecDeque::from([root.to_owned()]);
    let mut matches_found = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(4);
    'scan: while let Some(directory) = directories.pop_front() {
        if Instant::now() >= deadline {
            break;
        }
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            if Instant::now() >= deadline {
                break 'scan;
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            if kind.is_dir() {
                if !entry.file_name().to_str().is_some_and(|name| {
                    matches!(
                        name,
                        ".git" | ".hg" | ".svn" | "node_modules" | ".dart_tool" | ".venv"
                    )
                }) {
                    directories.push_back(path);
                }
            } else if kind.is_file()
                && matches(&path)
                && let Ok(relative) = path.strip_prefix(root)
                && let Some(relative) = relative.to_str()
            {
                matches_found.push(relative.replace(std::path::MAIN_SEPARATOR, "/"));
            }
        }
    }
    matches_found.sort_unstable();
    matches_found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn project_overview_uses_saved_settings_and_lists_nested_designs() {
        let root = std::env::temp_dir().join(format!("omni-plugin-{}", uuid::Uuid::new_v4()));
        for directory in ["designs", "node_modules"] {
            std::fs::create_dir_all(root.join(directory)).unwrap();
        }
        for file in [
            "first.op",
            "designs/untracked.OP",
            "designs/notes.md",
            "node_modules/demo.op",
        ] {
            std::fs::write(root.join(file), b"").unwrap();
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink(root.join("designs/untracked.OP"), root.join("linked.op"))
            .unwrap();

        let mut settings = BridgeSettings::default();
        let root_path = root.to_str();
        let skills_root = root.join("profile/skills");
        assert!(
            overview_sections_with_skills(root_path, &settings, Some(&skills_root))
                .await
                .is_empty()
        );
        settings.built_in_plugins.insert(
            "openpencil".into(),
            PluginSettings {
                enabled: true,
                overview: Some(OverviewSettings {
                    title: Some("Designs".into()),
                    order: 50,
                }),
            },
        );
        assert!(
            overview_sections_with_skills(root_path, &settings, Some(&skills_root))
                .await
                .is_empty()
        );
        materialize_package(&PLUGINS[0], &skills_root, PackageAction::Install).unwrap();
        let sections =
            overview_sections_with_skills(root_path, &settings, Some(&skills_root)).await;
        std::fs::remove_dir_all(&root).unwrap();

        let [section] = sections.as_slice() else {
            panic!("expected one plugin overview section");
        };
        assert_eq!(section.plugin_id, "openpencil");
        assert_eq!(section.title.as_deref(), Some("Designs"));
        assert_eq!(section.default_title, "OpenPencil");
        assert_eq!(section.order, 50);
        assert_eq!(
            section
                .files
                .iter()
                .map(|file| file.path.as_str())
                .collect::<Vec<_>>(),
            ["designs/untracked.OP", "first.op"],
        );
    }

    #[test]
    fn unset_title_preserves_default_and_bundle_contains_both_skills() {
        let plugin = &PLUGINS[0];
        let entry = serde_json::to_value(plugin.entry(&BridgeSettings::default(), None)).unwrap();
        assert_eq!(entry["default_overview_title"], "OpenPencil");
        assert_eq!(entry["overview"]["order"], 150);
        assert!(entry["overview"]["title"].is_null());
        assert_eq!(entry["skills_available"], true);
        assert_eq!(entry["installed"], false);
        assert_eq!(entry["enabled"], false);
        assert_eq!(entry["update_available"], false);
        assert_eq!(entry["skills"], serde_json::json!([]));

        let archive = package_skills(plugin).unwrap();
        let decoder = flate2::read::GzDecoder::new(archive.as_slice());
        let names = tar::Archive::new(decoder)
            .entries()
            .unwrap()
            .map(|entry| entry.unwrap().path().unwrap().into_owned())
            .collect::<Vec<_>>();
        assert!(
            names
                .iter()
                .all(|path| path.starts_with("openpencil/skills"))
        );
        assert!(names.contains(&PathBuf::from(
            "openpencil/skills/openpencil-design/SKILL.md"
        )));
        assert!(names.contains(&PathBuf::from("openpencil/skills/design-draft/SKILL.md")));
        assert!(names.contains(&PathBuf::from(
            "openpencil/skills/design-draft/scripts/check-op.mjs"
        )));
    }

    #[test]
    fn installs_skills_once_and_only_replaces_edits_on_a_newer_package_update() {
        let profile = std::env::temp_dir().join(format!("omni-package-{}", uuid::Uuid::new_v4()));
        let root = profile.join(".agents/skills");
        let plugin = &PLUGINS[0];
        let mut settings = BridgeSettings::default();

        materialize_package(plugin, &root, PackageAction::Install).unwrap();
        let entry = plugin.entry(&settings, Some(&root));
        assert!(entry.installed);
        assert!(entry.settings.enabled);
        assert!(!entry.update_available);
        assert_eq!(entry.skills.len(), 2);
        assert!(entry.skills.iter().all(|skill| skill.path.is_absolute()));
        let draft = entry
            .skills
            .iter()
            .find(|skill| skill.name == "design-draft")
            .unwrap();
        let manifest = draft.path.parent().unwrap().join("scripts/check-op.mjs");
        assert!(manifest.is_file());

        fs::write(&draft.path, "Local user edits").unwrap();
        materialize_package(plugin, &root, PackageAction::Install).unwrap();
        materialize_package(plugin, &root, PackageAction::Update).unwrap();
        assert_eq!(fs::read_to_string(&draft.path).unwrap(), "Local user edits");

        let bundle = plugin.installed_bundle(&root).unwrap();
        fs::write(
            bundle.directory.join(PACKAGE_FILE),
            format!("{}\n{}", plugin.id, "0".repeat(64)),
        )
        .unwrap();
        assert!(plugin.entry(&settings, Some(&root)).update_available);
        materialize_package(plugin, &root, PackageAction::Install).unwrap();
        assert_eq!(fs::read_to_string(&draft.path).unwrap(), "Local user edits");
        materialize_package(plugin, &root, PackageAction::Update).unwrap();
        assert_ne!(fs::read_to_string(&draft.path).unwrap(), "Local user edits");
        assert!(!plugin.entry(&settings, Some(&root)).update_available);

        let disabled = PluginSettings {
            enabled: false,
            overview: None,
        };
        settings
            .built_in_plugins
            .insert(plugin.id.to_owned(), disabled);
        let entry = plugin.entry(&settings, Some(&root));
        assert!(entry.installed);
        assert!(!entry.settings.enabled);
        assert_eq!(entry.skills.len(), 2);
        fs::remove_dir_all(&profile).unwrap();
    }

    #[test]
    fn refuses_an_unmanaged_directory_and_restores_an_interrupted_update() {
        let profile = std::env::temp_dir().join(format!("omni-package-{}", uuid::Uuid::new_v4()));
        let root = profile.join(".agents/skills");
        let plugin = &PLUGINS[0];
        let group = plugin.group(&root);
        fs::create_dir_all(&group).unwrap();
        fs::write(group.join("user.md"), "Unrelated skill").unwrap();
        assert_eq!(
            materialize_package(plugin, &root, PackageAction::Install)
                .unwrap_err()
                .kind(),
            ErrorKind::AlreadyExists
        );
        assert_eq!(
            fs::read_to_string(group.join("user.md")).unwrap(),
            "Unrelated skill"
        );
        fs::remove_dir_all(&group).unwrap();

        materialize_package(plugin, &root, PackageAction::Install).unwrap();
        let bundle = plugin.installed_bundle(&root).unwrap();
        let draft = bundle.directory.join("design-draft/SKILL.md");
        fs::write(&draft, "Kept after interruption").unwrap();
        let previous = root
            .parent()
            .unwrap()
            .join(".omni-code-openpencil.previous");
        fs::rename(&bundle.directory, &previous).unwrap();
        materialize_package(plugin, &root, PackageAction::Install).unwrap();
        assert_eq!(
            fs::read_to_string(draft).unwrap(),
            "Kept after interruption"
        );
        assert!(!previous.exists());
        fs::remove_dir_all(&profile).unwrap();
    }
}
