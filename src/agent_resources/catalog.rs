use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

use super::{AGENTS, Scope, Selection};
use crate::{
    adapter,
    app_state::resolve_git_dir,
    models::{AgentKind, ProjectSummary},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum ResourceKind {
    Skill,
    Mcp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Global,
    Project,
    Profile,
    Plugin,
    Runtime,
}

#[derive(Clone, Serialize)]
struct ProjectRef {
    id: String,
    name: String,
}

impl From<&ProjectSummary> for ProjectRef {
    fn from(project: &ProjectSummary) -> Self {
        Self {
            id: project.id.clone(),
            name: project.name.clone(),
        }
    }
}

#[derive(Serialize)]
struct Entry {
    id: usize,
    name: String,
    description: String,
    kind: ResourceKind,
    source: Source,
    source_name: String,
    projects: Vec<ProjectRef>,
    overridden_projects: Vec<ProjectRef>,
    agents: Vec<AgentKind>,
    enabled: bool,
    profile_id: Option<String>,
    transport: Option<String>,
}

#[derive(Serialize)]
pub(super) struct Catalog {
    entries: Vec<Entry>,
    projects: Vec<ProjectRef>,
}

#[derive(Clone)]
struct Resource {
    name: String,
    description: String,
    kind: ResourceKind,
    source: Source,
    source_name: String,
    agent: AgentKind,
    enabled: bool,
    fingerprint: [u8; 32],
    profile_id: Option<String>,
    transport: Option<String>,
    skill_path: Option<String>,
}

fn skills(
    roots: Vec<PathBuf>,
    agent: AgentKind,
    source: Source,
    label: &str,
    flags: &BTreeMap<String, bool>,
) -> Vec<Resource> {
    adapter::collect_skills(roots)
        .into_iter()
        .map(|skill| {
            let content = fs::read(&skill.path).unwrap_or_else(|_| skill.path.as_bytes().to_vec());
            Resource {
                name: skill.name,
                description: skill.description,
                kind: ResourceKind::Skill,
                source,
                source_name: label.to_owned(),
                agent,
                enabled: flags.get(&skill.path).copied().unwrap_or(true),
                fingerprint: Sha256::digest(content).into(),
                profile_id: None,
                transport: None,
                skill_path: Some(skill.path),
            }
        })
        .collect()
}

fn codex_skill_flags(profile: &toml::Table) -> BTreeMap<String, bool> {
    profile
        .get("skills")
        .and_then(|table| table.get("config"))
        .and_then(toml::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let path = entry.get("path")?.as_str()?;
            let path = Path::new(path)
                .canonicalize()
                .unwrap_or_else(|_| PathBuf::from(path));
            Some((
                path.to_string_lossy().into_owned(),
                entry.get("enabled")?.as_bool()?,
            ))
        })
        .collect()
}

fn home() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

fn json_file(path: &Path) -> Value {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| json5::from_str(&text).ok())
        .unwrap_or_default()
}

fn toml_file(path: &Path) -> toml::Table {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or_default()
}

fn servers(value: &Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

fn claude_user_config() -> Value {
    let path = std::env::var_os("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .map(|path| path.join(".claude.json"))
        .or_else(|| home().map(|path| path.join(".claude.json")));
    path.map_or(Value::Null, |path| json_file(&path))
}

fn claude_project_servers(root: &Path, user: &Value) -> Vec<Map<String, Value>> {
    let local = user["projects"][root.to_string_lossy().as_ref()].clone();
    let mut project = servers(&json_file(&root.join(".mcp.json"))["mcpServers"]);
    let private_settings = std::env::var_os("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .or_else(|| home().map(|home| home.join(".claude")))
        .map_or(Value::Null, |dir| json_file(&dir.join("settings.json")));
    let local_settings = if local["hasTrustDialogAccepted"] == true {
        json_file(&root.join(".claude/settings.local.json"))
    } else {
        Value::Null
    };
    let trusted = [&private_settings, &local_settings, &local];
    let approved = |name: &str| {
        trusted.iter().any(|settings| {
            settings["enableAllProjectMcpServers"] == true
                || settings["enabledMcpjsonServers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|entry| entry.as_str() == Some(name))
        })
    };
    for (name, config) in &mut project {
        if !approved(name)
            && let Some(config) = config.as_object_mut()
        {
            config.insert("disabled".into(), Value::Bool(true));
        }
    }
    for settings in [
        json_file(&root.join(".claude/settings.json")),
        local_settings,
        local.clone(),
    ] {
        for name in settings["disabledMcpjsonServers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if let Some(server) = project.get_mut(name).and_then(Value::as_object_mut) {
                server.insert("disabled".into(), Value::Bool(true));
            }
        }
    }
    vec![project, servers(&local["mcpServers"])]
}

fn opencode_config_home() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| home().map(|path| path.join(".config")))
        .map(|path| path.join("opencode"))
}

fn opencode_servers(paths: impl IntoIterator<Item = PathBuf>) -> Vec<Map<String, Value>> {
    paths
        .into_iter()
        .map(|path| servers(&json_file(&path)["mcp"]))
        .collect()
}

fn mcp_resources(
    config: Map<String, Value>,
    agent: AgentKind,
    source: Source,
    label: &str,
    profile_id: Option<String>,
) -> Vec<Resource> {
    config
        .into_iter()
        .filter(|(_, value)| value.is_object())
        .map(|(name, value)| {
            let transport = value
                .get("type")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| value.get("url").map(|_| "http".into()))
                .or_else(|| value.get("command").map(|_| "stdio".into()));
            Resource {
                name,
                description: String::new(),
                kind: ResourceKind::Mcp,
                source,
                source_name: label.into(),
                agent,
                enabled: enabled(&value),
                fingerprint: Sha256::digest(serde_json::to_vec(&value).unwrap_or_default()).into(),
                profile_id: profile_id.clone(),
                transport,
                skill_path: None,
            }
        })
        .collect()
}

fn enabled(server: &Value) -> bool {
    server.get("enabled").and_then(Value::as_bool) != Some(false)
        && server.get("disabled").and_then(Value::as_bool) != Some(true)
}

fn codex_servers(config: &toml::Table) -> Map<String, Value> {
    config
        .get("mcp_servers")
        .and_then(|servers| serde_json::to_value(servers).ok())
        .map_or_else(Map::new, |value| servers(&value))
}

fn codex_config(profile: &str) -> toml::Table {
    crate::mcp::config_path(profile)
        .ok()
        .map_or_else(toml::Table::new, |path| toml_file(&path))
}

fn project_codex_configs(root: &Path) -> impl Iterator<Item = toml::Table> {
    let mut roots = adapter::project_skill_roots(root).collect::<Vec<_>>();
    roots.reverse();
    roots
        .into_iter()
        .map(|root| toml_file(&root.join(".codex/config.toml")))
}

pub(crate) fn codex_skill_flags_for_project(
    root: &Path,
    profile: Option<&toml::Table>,
) -> BTreeMap<String, bool> {
    let mut flags = codex_skill_flags(&codex_config("default"));
    flags.extend(project_codex_configs(root).flat_map(|config| codex_skill_flags(&config)));
    flags.extend(profile.into_iter().flat_map(codex_skill_flags));
    flags
}

fn codex_plugins(config: &toml::Table) -> Vec<(String, PathBuf)> {
    let base = adapter::codex_home_dir().join("plugins/cache");
    let Some(plugins) = config.get("plugins").and_then(toml::Value::as_table) else {
        return Vec::new();
    };
    plugins
        .iter()
        .filter(|(_, value)| value.get("enabled").and_then(toml::Value::as_bool) == Some(true))
        .filter_map(|(id, _)| {
            let (name, marketplace) = id.split_once('@')?;
            if [name, marketplace].iter().any(|value| {
                value.is_empty() || value.contains(['/', '\\']) || matches!(*value, "." | "..")
            }) {
                return None;
            }
            let cache = base.join(marketplace).join(name);
            let path = fs::read_dir(cache)
                .ok()?
                .flatten()
                .filter(|entry| entry.path().is_dir())
                .max_by_key(|entry| {
                    entry
                        .metadata()
                        .and_then(|metadata| metadata.modified())
                        .ok()
                })?
                .path();
            Some((id.clone(), path))
        })
        .collect()
}

fn global_resources(agent: AgentKind, profile: Option<&str>, all_profiles: bool) -> Vec<Resource> {
    let default = if agent == AgentKind::Codex {
        codex_config("default")
    } else {
        toml::Table::new()
    };
    let mut flags = codex_skill_flags(&default);
    if let Some(profile) = profile.filter(|id| *id != "default") {
        flags.extend(codex_skill_flags(&codex_config(profile)));
    }
    let mut entries = skills(
        adapter::global_skill_roots(agent),
        agent,
        Source::Global,
        "",
        &flags,
    );
    match agent {
        AgentKind::Codex => {
            let profiles = if all_profiles {
                crate::session_store::codex_profile_summaries()
                    .into_iter()
                    .map(|profile| profile.id)
                    .collect::<Vec<_>>()
            } else {
                vec!["default".into(), profile.unwrap_or("default").into()]
            };
            for id in profiles.into_iter().collect::<BTreeSet<_>>() {
                let config = codex_config(&id);
                entries.extend(mcp_resources(
                    codex_servers(&config),
                    agent,
                    Source::Profile,
                    &id,
                    Some(id.clone()),
                ));
                for (plugin, root) in codex_plugins(&config) {
                    entries.extend(skills(
                        vec![root.join("skills")],
                        agent,
                        Source::Plugin,
                        &plugin,
                        &flags,
                    ));
                    entries.extend(mcp_resources(
                        servers(&json_file(&root.join(".mcp.json"))["mcpServers"]),
                        agent,
                        Source::Plugin,
                        &plugin,
                        None,
                    ));
                }
            }
            entries.extend(mcp_resources(
                codex_servers(&toml_file(Path::new("/etc/codex/config.toml"))),
                agent,
                Source::Global,
                "",
                None,
            ));
        }
        AgentKind::ClaudeCode => entries.extend(mcp_resources(
            servers(&claude_user_config()["mcpServers"]),
            agent,
            Source::Global,
            "",
            None,
        )),
        AgentKind::OpenCode => {
            let dirs = opencode_config_home()
                .into_iter()
                .chain(std::env::var_os("OPENCODE_CONFIG_DIR").map(PathBuf::from));
            let paths = dirs
                .flat_map(|path| [path.join("opencode.json"), path.join("opencode.jsonc")])
                .chain(std::env::var_os("OPENCODE_CONFIG").map(PathBuf::from));
            for config in opencode_servers(paths) {
                entries.extend(mcp_resources(config, agent, Source::Global, "", None));
            }
        }
        _ => {}
    }
    entries
}

fn project_resources(root: &Path, agent: AgentKind) -> Vec<Resource> {
    let configs = if agent == AgentKind::Codex {
        project_codex_configs(root).collect()
    } else {
        Vec::new()
    };
    let flags = configs.iter().flat_map(codex_skill_flags).collect();
    let mut entries = skills(
        adapter::project_skill_paths(root, agent),
        agent,
        Source::Project,
        "",
        &flags,
    );
    let mcp = match agent {
        AgentKind::Codex => configs.iter().map(codex_servers).collect(),
        AgentKind::ClaudeCode => claude_project_servers(root, &claude_user_config()),
        AgentKind::OpenCode => opencode_servers(
            adapter::project_skill_roots(root)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .flat_map(|dir| {
                    [
                        dir.join("opencode.json"),
                        dir.join("opencode.jsonc"),
                        dir.join(".opencode/opencode.json"),
                        dir.join(".opencode/opencode.jsonc"),
                    ]
                }),
        ),
        _ => Vec::new(),
    };
    for config in mcp {
        entries.extend(mcp_resources(config, agent, Source::Project, "", None));
    }
    entries
}

fn is_linked_worktree(root: &Path) -> bool {
    if !root.is_absolute() {
        return false;
    }
    let root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    // A linked worktree's Git directory points to the shared repository via commondir.
    root.ancestors()
        .filter_map(resolve_git_dir)
        .any(|git_dir| git_dir.join("commondir").is_file())
}

pub(super) fn inventory(mut projects: Vec<ProjectSummary>) -> Catalog {
    projects.retain(|project| !is_linked_worktree(Path::new(&project.root_path)));
    projects.sort_by(|a, b| {
        a.name
            .to_lowercase()
            .cmp(&b.name.to_lowercase())
            .then(a.id.cmp(&b.id))
    });
    let mut grouped = BTreeMap::new();
    let mut project_origins =
        BTreeMap::<(ResourceKind, String), Vec<(AgentKind, ProjectRef)>>::new();
    let mut add = |resource: Resource, project: Option<&ProjectSummary>| {
        let key = (
            resource.kind,
            resource.name.to_lowercase(),
            resource.name.clone(),
            resource.source,
            resource.source_name.clone(),
            resource.enabled,
            resource.fingerprint,
        );
        let entry = grouped.entry(key).or_insert_with(|| Entry {
            id: 0,
            name: resource.name,
            description: resource.description,
            kind: resource.kind,
            source: resource.source,
            source_name: resource.source_name,
            projects: Vec::new(),
            overridden_projects: Vec::new(),
            agents: Vec::new(),
            enabled: resource.enabled,
            profile_id: resource.profile_id,
            transport: resource.transport,
        });
        if let Some(project) = project {
            if !entry
                .projects
                .iter()
                .any(|current| current.id == project.id)
            {
                entry.projects.push(project.into());
            }
            if resource.enabled {
                project_origins
                    .entry((entry.kind, entry.name.clone()))
                    .or_default()
                    .push((resource.agent, project.into()));
            }
        }
        if !entry.agents.contains(&resource.agent) {
            entry.agents.push(resource.agent);
        }
    };
    for agent in AGENTS {
        for resource in global_resources(agent, None, true) {
            add(resource, None);
        }
        for project in &projects {
            let root = Path::new(&project.root_path);
            if root.is_absolute() && root.is_dir() {
                for resource in project_resources(root, agent) {
                    add(resource, Some(project));
                }
            }
        }
    }
    let entries = grouped
        .into_values()
        .enumerate()
        .map(|(id, mut entry)| {
            entry.id = id;
            entry
                .projects
                .sort_by(|a, b| a.name.cmp(&b.name).then(a.id.cmp(&b.id)));
            if entry.source != Source::Project {
                for (agent, project) in project_origins
                    .get(&(entry.kind, entry.name.clone()))
                    .into_iter()
                    .flatten()
                {
                    if entry.agents.contains(agent)
                        && !entry.overridden_projects.iter().any(|p| p.id == project.id)
                    {
                        entry.overridden_projects.push(project.clone());
                    }
                }
            }
            entry
        })
        .collect();
    Catalog {
        entries,
        projects: projects.iter().map(Into::into).collect(),
    }
}

#[derive(Serialize)]
struct Choice {
    name: String,
    source: Source,
    source_name: String,
}

#[derive(Serialize)]
pub(super) struct Choices {
    skills: Vec<Choice>,
    mcp: Vec<Choice>,
}

pub(super) fn choices(scope: &Scope, discovered: Option<&[adapter::AgentSkill]>) -> Choices {
    let project_root = scope
        .project
        .as_ref()
        .map(|project| Path::new(&project.root_path));
    let local = project_root.map_or_else(Vec::new, |root| project_resources(root, scope.agent));
    let mut global = global_resources(
        scope.agent,
        scope.profile_id.as_deref(),
        scope.session_id.is_none(),
    );
    global.sort_by_key(|resource| {
        resource.profile_id.as_deref() != scope.profile_id.as_deref().or(Some("default"))
    });
    let mut skills = BTreeMap::new();
    let mut mcp = BTreeMap::new();
    let source_name = |resource: &Resource| {
        if resource.source == Source::Project {
            scope
                .project
                .as_ref()
                .map(|project| project.name.clone())
                .unwrap_or_default()
        } else {
            resource.source_name.clone()
        }
    };
    // Skill discovery prefers the nearest installed definition. Configuration files
    // for MCP load from lower to higher priority, so reverse local MCP rows.
    for resource in local
        .iter()
        .filter(|r| r.kind == ResourceKind::Skill)
        .chain(local.iter().rev().filter(|r| r.kind == ResourceKind::Mcp))
        .chain(&global)
    {
        let target = match resource.kind {
            ResourceKind::Skill if discovered.is_some() => continue,
            ResourceKind::Skill => &mut skills,
            ResourceKind::Mcp => &mut mcp,
        };
        target.entry(resource.name.clone()).or_insert_with(|| {
            resource.enabled.then(|| Choice {
                name: resource.name.clone(),
                source: resource.source,
                source_name: source_name(resource),
            })
        });
    }
    if let Some(discovered) = discovered {
        let resources_by_path: BTreeMap<_, _> = global
            .iter()
            .chain(&local)
            .filter_map(|resource| Some((resource.skill_path.as_deref()?, resource)))
            .collect();
        for skill in discovered {
            skills.entry(skill.name.clone()).or_insert_with(|| {
                let resource = resources_by_path.get(skill.path.as_str()).copied();
                Some(Choice {
                    name: skill.name.clone(),
                    source: resource.map_or(Source::Runtime, |entry| entry.source),
                    source_name: resource.map_or_else(String::new, source_name),
                })
            });
        }
    }
    Choices {
        skills: skills.into_values().flatten().collect(),
        mcp: mcp.into_values().flatten().collect(),
    }
}

fn merge_servers(current: &mut Map<String, Value>, next: Map<String, Value>) {
    for (name, config) in next {
        if let (Some(previous), Some(updates)) = (
            current.get_mut(&name).and_then(Value::as_object_mut),
            config.as_object(),
        ) {
            previous.extend(updates.clone());
        } else {
            current.insert(name, config);
        }
    }
}

pub(crate) fn codex_mcp_profile(
    root: &Path,
    profile: Option<&toml::Table>,
    selection: &Selection,
) -> anyhow::Result<toml::Table> {
    let mut merged = codex_servers(&toml_file(Path::new("/etc/codex/config.toml")));
    let default = codex_config("default");
    merge_servers(&mut merged, codex_servers(&default));
    for config in project_codex_configs(root) {
        merge_servers(&mut merged, codex_servers(&config));
    }
    if let Some(profile) = profile {
        merge_servers(&mut merged, codex_servers(profile));
    }
    let mut overrides = profile.cloned().unwrap_or_default();
    let table = overrides
        .entry("mcp_servers")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .ok_or_else(|| anyhow::anyhow!("Invalid Codex MCP profile"))?;
    // Keep each server name as one TOML key, including names that contain dots.
    // Copy only deny flags from the effective config into the process-local profile.
    for name in merged.keys().filter(|name| !selection.allows(name)) {
        let server = table
            .entry(name)
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .ok_or_else(|| anyhow::anyhow!("Invalid Codex MCP server configuration"))?;
        server.insert("enabled".into(), toml::Value::Boolean(false));
    }
    Ok(overrides)
}

pub(crate) fn claude_mcp_override(root: &Path, selection: &Selection) -> Value {
    let user = claude_user_config();
    let mut merged = servers(&user["mcpServers"]);
    for servers in claude_project_servers(root, &user) {
        merged.extend(servers);
    }
    merged.retain(|name, config| selection.allows(name) && enabled(config));
    json!({"mcpServers": merged})
}

#[cfg(test)]
mod tests {
    use super::*;

    fn project(root: &Path, name: &str) -> ProjectSummary {
        ProjectSummary {
            id: name.into(),
            name: name.into(),
            root_path: root.to_string_lossy().into_owned(),
            updated_at: chrono::Utc::now(),
            session_count: 0,
            last_session_preview: None,
            icon_data_uri: None,
            git_branch: None,
            git_status: None,
        }
    }

    #[test]
    fn session_skill_choices_use_the_runtime_catalog_and_keep_source_labels() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(".git")).unwrap();
        for name in ["project-skill", "disk-only-skill"] {
            let directory = root.path().join(".agents/skills").join(name);
            fs::create_dir_all(&directory).unwrap();
            fs::write(
                directory.join("SKILL.md"),
                format!("---\nname: {name}\ndescription: Check the project\n---\n"),
            )
            .unwrap();
        }
        let scope = Scope {
            agent: AgentKind::Codex,
            project: Some(project(root.path(), "Project A")),
            session_id: Some("session".into()),
            profile_id: Some("default".into()),
        };
        let discovered = [
            adapter::AgentSkill {
                name: "project-skill".into(),
                description: "Check the project".into(),
                path: root
                    .path()
                    .join(".agents/skills/project-skill/SKILL.md")
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            },
            adapter::AgentSkill {
                name: "runtime-skill".into(),
                description: "Reported by the current runtime".into(),
                path: root.path().join("runtime/SKILL.md").display().to_string(),
            },
        ];
        let choices = choices(&scope, Some(&discovered)).skills;
        assert_eq!(choices.len(), 2);
        assert_eq!(choices[0].name, "project-skill");
        assert_eq!(choices[0].source, Source::Project);
        assert_eq!(choices[0].source_name, "Project A");
        assert_eq!(choices[1].name, "runtime-skill");
        assert_eq!(choices[1].source, Source::Runtime);
    }

    #[test]
    fn resource_inventory_groups_shared_projects_and_keeps_distinct_definitions() {
        let temp = tempfile::tempdir().unwrap();
        let mut projects = Vec::new();
        for (name, body) in [("one", "shared"), ("two", "shared"), ("three", "separate")] {
            let root = temp.path().join(name);
            let folder = root.join(".agents/skills/resource-fixture");
            fs::create_dir_all(&folder).unwrap();
            fs::write(
                folder.join("SKILL.md"),
                format!("---\nname: resource-fixture\ndescription: Review\n---\n{body}"),
            )
            .unwrap();
            fs::create_dir_all(root.join(".codex")).unwrap();
            fs::write(root.join(".codex/config.toml"), "[mcp_servers.inventory_fixture]\ncommand = 'fixture'\n[mcp_servers.inventory_fixture.env]\nSECRET = 'resource-catalog-private-value'\n").unwrap();
            projects.push(project(&root, name));
        }
        let snapshot = inventory(projects);
        let skills = snapshot
            .entries
            .iter()
            .filter(|row| row.name == "resource-fixture")
            .collect::<Vec<_>>();
        assert_eq!(skills.len(), 2);
        let shared = skills.iter().find(|row| row.projects.len() == 2).unwrap();
        assert_eq!(
            shared
                .projects
                .iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            ["one", "two"]
        );
        assert!(shared.agents.contains(&AgentKind::Codex));
        let server = snapshot
            .entries
            .iter()
            .find(|row| row.name == "inventory_fixture")
            .unwrap();
        assert_eq!(server.projects.len(), 3);
        assert!(
            !serde_json::to_string(&snapshot)
                .unwrap()
                .contains("resource-catalog-private-value")
        );
    }

    #[test]
    fn resource_inventory_excludes_linked_worktrees_and_their_subdirectories() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let worktree = repo.join(".claude/worktrees/agent-resource-fixture");
        let worktree_git_dir = repo.join(".git/worktrees/agent-resource-fixture");
        fs::create_dir_all(worktree.join("client")).unwrap();
        fs::create_dir_all(&worktree_git_dir).unwrap();
        fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", worktree_git_dir.display()),
        )
        .unwrap();
        fs::write(worktree_git_dir.join("commondir"), "../..\n").unwrap();

        let separate = temp.path().join("agent-standalone");
        fs::create_dir(&separate).unwrap();
        fs::create_dir(temp.path().join("standalone.git")).unwrap();
        fs::write(separate.join(".git"), "gitdir: ../standalone.git\n").unwrap();

        for root in [&repo, &worktree, &separate] {
            let folder = root.join(".agents/skills/resource-worktree-fixture");
            fs::create_dir_all(&folder).unwrap();
            fs::write(
                folder.join("SKILL.md"),
                "---\nname: resource-worktree-fixture\ndescription: Fixture\n---\n",
            )
            .unwrap();
        }
        fs::create_dir(worktree.join(".codex")).unwrap();
        fs::write(
            worktree.join(".codex/config.toml"),
            "[mcp_servers.worktree_only_fixture]\ncommand = 'fixture'\n",
        )
        .unwrap();

        let snapshot = inventory(vec![
            project(&repo, "repo"),
            project(&worktree, "worktree"),
            project(&worktree.join("client"), "worktree-client"),
            project(&separate, "agent-standalone"),
        ]);
        let names = |projects: &[ProjectRef]| {
            projects
                .iter()
                .map(|item| item.name.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(&snapshot.projects), ["agent-standalone", "repo"]);
        let skill = snapshot
            .entries
            .iter()
            .find(|row| row.name == "resource-worktree-fixture" && row.source == Source::Project)
            .unwrap();
        assert_eq!(names(&skill.projects), ["agent-standalone", "repo"]);
        assert!(
            !snapshot.entries.iter().any(|row| {
                row.name == "worktree_only_fixture" && row.source == Source::Project
            })
        );
    }

    #[test]
    fn resource_mcp_scope_preserves_unselected_and_unapproved_server_boundaries() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(".codex")).unwrap();
        fs::write(
            root.path().join(".codex/config.toml"),
            r#"
[mcp_servers.scope_fixture_keep]
command = "kept"
[mcp_servers.scope_fixture_drop]
command = "dropped"
"#,
        )
        .unwrap();
        let overrides = codex_mcp_profile(
            root.path(),
            None,
            &Selection::Only {
                names: vec!["scope_fixture_keep".into()],
            },
        )
        .unwrap();
        let servers = overrides["mcp_servers"].as_table().unwrap();
        assert_eq!(
            servers["scope_fixture_drop"]["enabled"].as_bool(),
            Some(false)
        );
        assert!(!servers.contains_key("scope_fixture_keep"));
        fs::write(
            root.path().join(".mcp.json"),
            r#"{"mcpServers":{"unapproved-fixture":{"command":"not-authorized"}}}"#,
        )
        .unwrap();
        let selected = claude_mcp_override(
            root.path(),
            &Selection::Only {
                names: vec!["unapproved-fixture".into()],
            },
        );
        assert_eq!(selected, json!({"mcpServers": {}}));
    }
}
