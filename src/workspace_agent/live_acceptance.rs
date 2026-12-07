//! Opt-in real-provider HTTP fixture for desktop/mobile acceptance.
//! Only synthetic records and a copied settings file under OMNI_WA_SERVE_DIR.
use super::*;

#[tokio::test]
#[ignore = "Uses real model credentials; requires isolated OMNI_WA_SERVE_DIR"]
async fn live_workspace_assistant_http_fixture() {
    let root =
        PathBuf::from(std::env::var("OMNI_WA_SERVE_DIR").expect("isolated acceptance directory"));
    assert!(root.starts_with(std::env::temp_dir()));
    let codex_home = PathBuf::from(
        std::env::var_os("CODEX_HOME").expect("isolated CODEX_HOME for MCP configuration writes"),
    );
    assert!(
        codex_home.starts_with(&root),
        "MCP acceptance must not access the normal Codex configuration"
    );
    let _ = std::fs::remove_file(root.join("stop"));
    std::fs::create_dir_all(root.join("project")).unwrap();
    let pi = crate::adapter::ProviderRegistry::new()
        .get(crate::models::AgentKind::Pi)
        .unwrap();
    let mut state = AppState::new_with_paths_and_providers(
        root.join("settings.json"),
        root.join("runtime.json"),
        root.join("metadata.json"),
        crate::adapter::ProviderRegistry::from_map(HashMap::from([(
            crate::models::AgentKind::Pi,
            pi,
        )])),
    )
    .await;
    state
        .set_client_auth_path_for_test(root.join("auth.json"))
        .await;
    let state = Arc::new(state);
    let project = state
        .create_project(crate::models::CreateProjectInput {
            name: "验收草稿项目".into(),
            root_path: root.join("project").display().to_string(),
        })
        .await;
    for index in 0..4 {
        let session = state
            .create_session(crate::models::CreateSessionInput {
                client_session_id: format!("wa-history-{index}"),
                project_id: project.id.clone(),
                title: Some(format!("离线草稿恢复方案 {index}")),
                agent: crate::models::AgentKind::Pi,
                brief_reply_mode: false,
                approval_mode: None,
                provider_id: None,
                model: None,
                reasoning_effort: None,
            })
            .await
            .unwrap();
        state.create_domain_turn(&session.id,&crate::session_domain::CreateTurnCommand{
            body_parts: None,
            command_id:format!("seed-{index}"),turn_id:format!("seed-{index}"),user_message_id:format!("seed-message-{index}"),
            content:format!("离线草稿恢复讨论 {index}：已比较本地缓存与服务端草稿，断网时本地保留，重连后让用户选择恢复。这里仅有讨论，没有实现功能。"),
            attachments:vec![],input_mode:crate::models::InputMode::Text,system_prompt:None,expected_session_version:None,provider_id:None,model:None,reasoning_effort:None,
        }).await.unwrap();
    }
    let token = if root.join("client.json").exists() {
        let previous: Value =
            serde_json::from_slice(&std::fs::read(root.join("client.json")).unwrap()).unwrap();
        let token = previous["WA_TOKEN"].as_str().unwrap().to_owned();
        let mut headers = HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        headers.insert("x-omni-code-client-id", "wa-live-device".parse().unwrap());
        crate::api::authorize_request(&headers, &state)
            .await
            .unwrap();
        token
    } else {
        let auth = state
            .request_client_auth(crate::models::ClientAuthRequestInput {
                client_id: "wa-live-device".into(),
                device_name: Some("Isolated acceptance device".into()),
                device_kind: None,
            })
            .await
            .unwrap();
        state
            .approve_client_auth_for_test(&auth.request_id)
            .await
            .unwrap()
            .token
            .unwrap()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:19847")
        .await
        .unwrap();
    let settings = state.bridge_settings().await;
    let provider = settings
        .model_providers
        .iter()
        .find(|provider| provider.enabled && provider.model.is_some())
        .unwrap();
    let config = json!({"WA_BRIDGE_URL":"http://127.0.0.1:19847","WA_TOKEN":token,"WA_CLIENT_ID":"wa-live-device","WA_PROJECT_ID":project.id,
        "WA_MODEL_PROVIDER":provider.id,"WA_MODEL":provider.model});
    std::fs::write(root.join("client.json"), config.to_string()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            root.join("client.json"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    let server = tokio::spawn(axum::serve(listener, crate::router(state.clone())).into_future());
    println!(
        "Isolated assistant HTTP fixture ready on port 19847; synthetic project and four histories."
    );
    tokio::time::timeout(Duration::from_secs(1800), async {
        while !root.join("stop").exists() {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .expect("acceptance driver must signal completion");
    server.abort();
}
