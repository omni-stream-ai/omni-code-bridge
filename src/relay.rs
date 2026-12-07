use crate::{api::authorize_request, app_state::AppState};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, Uri},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::any,
};
use omni_relay_connector::{Host, UPSTREAM_CLIENT_ID};
use std::{net::SocketAddr, sync::Arc};

pub fn host(port: u16) -> anyhow::Result<Arc<Host>> {
    let root = crate::bridge_settings::settings_path()
        .parent()
        .ok_or_else(|| anyhow::anyhow!("settings directory missing"))?
        .join("relay");
    Ok(Arc::new(Host::open(
        &root,
        "omni-code",
        &format!("http://127.0.0.1:{port}"),
        "Omni Code Bridge",
    )?))
}

pub fn router() -> Router<Arc<AppState>> {
    Router::new().route("/relay/{*operation}", any(control))
}

pub fn issue_local_owner_key(port: u16) -> anyhow::Result<String> {
    let directory = crate::bridge_settings::data_dir();
    std::fs::create_dir_all(&directory)?;
    let path = directory.join(format!("relay-owner-{port}.key"));
    match std::fs::remove_file(&path) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    let key = omni_relay_connector::util::secret();
    omni_relay_connector::util::write_private(&path, &key)?;
    Ok(omni_relay_connector::util::hash(&key))
}

pub async fn cli(arguments: &[String]) -> anyhow::Result<()> {
    let host = host(8787)?;
    let args: Vec<_> = arguments.iter().map(String::as_str).collect();
    let (service, action) = match args.as_slice() {
        ["clients", service] => (*service, None),
        ["manage", service, "policy", policy @ ("auto" | "approval")] => (
            *service,
            Some(serde_json::json!({"action":"policy", "policy":policy})),
        ),
        [
            "manage",
            service,
            action @ ("approve" | "revoke" | "ban" | "unban" | "kick"),
            client,
        ] if !client.is_empty() => (
            *service,
            Some(serde_json::json!({"action":action,"client":client})),
        ),
        ["clients" | "manage", ..] => anyhow::bail!(
            "usage: relay clients SERVICE | relay manage SERVICE approve|revoke|ban|unban|kick CLIENT | relay manage SERVICE policy approval|auto"
        ),
        _ => return omni_relay_connector::host_cli(&host, arguments).await,
    };
    let status = host.request("GET", "/relay/status", &[]).await?;
    anyhow::ensure!(
        status["service_id"].as_str() == Some(service),
        "local Relay service changed; refresh before managing access"
    );
    if let Some(body) = action {
        host.request("POST", "/relay/manage", &serde_json::to_vec(&body)?)
            .await?;
    } else {
        println!("{}", host.request("GET", "/relay/clients", &[]).await?);
    }
    Ok(())
}
fn is_tunnel(headers: &HeaderMap) -> bool {
    headers
        .get("x-omni-code-client-id")
        .is_some_and(|value| value == UPSTREAM_CLIENT_ID)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn desktop_session_enrolls_once_and_is_never_persisted() {
        use omni_relay_connector::util;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let token = util::secret();
        let expected = format!("Bearer {token}");
        let enrollment_count = Arc::new(AtomicUsize::new(0));
        let requests = enrollment_count.clone();
        let app = Router::new().route(
            "/v1/services",
            axum::routing::get({
                let expected = expected.clone();
                move |headers: HeaderMap| async move {
                    let services = if headers.get("authorization").is_some_and(|v| v == &expected) {
                        vec![serde_json::json!({"id":"service"})]
                    } else {
                        vec![]
                    };
                    Json(serde_json::json!({"services":services}))
                }
            })
            .post(
                move |headers: HeaderMap, Json(body): Json<serde_json::Value>| async move {
                    assert!(headers.get("authorization").is_some_and(|v| v == &expected));
                    assert_eq!(body["policy"], "approval");
                    requests.fetch_add(1, Ordering::Relaxed);
                    Json(serde_json::json!({"id":"service", "connector_token":util::secret()}))
                },
            ),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let root =
            std::env::temp_dir().join(format!("omni-relay-session-{}", uuid::Uuid::new_v4()));
        let host = Host::open(&root, "omni-code", "http://127.0.0.1:8787", "workstation").unwrap();
        let body = serde_json::to_vec(&serde_json::json!({
            "relay": origin, "name": "workstation", "token": token
        }))
        .unwrap();
        let enable = "/relay/enable/from-session";
        let status = host.request("POST", enable, &body).await.unwrap();
        assert_eq!(status["enabled"], true);
        assert_eq!(status["service_id"], "service");
        assert!(!status.to_string().contains(&token));
        let file = root.join("relay.json");
        let stored = std::fs::read_to_string(&file).unwrap();
        assert!(!stored.contains(&token));
        host.request("POST", "/relay/disable", b"{}").await.unwrap();
        let second = host.request("POST", enable, &body).await.unwrap();
        assert_eq!(second["service_id"], status["service_id"]);
        assert_eq!(enrollment_count.load(Ordering::Relaxed), 1);
        host.shutdown().await;
        server.abort();
        std::fs::remove_file(file).unwrap();
        std::fs::remove_dir(root).unwrap();
    }

    #[tokio::test]
    async fn new_relay_service_requests_manual_device_approval() {
        use omni_relay_connector::util;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let (sender, mut received) = tokio::sync::mpsc::channel(1);
        let app = Router::new().route(
            "/v1/services",
            axum::routing::post(move |Json(body): Json<serde_json::Value>| async move {
                sender.send(body).await.unwrap();
                Json(serde_json::json!({"id":"service", "connector_token":util::secret()}))
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let root = std::env::temp_dir().join(format!("omni-relay-policy-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let file = root.join("relay.json");
        let stored = serde_json::json!({"relay":origin,"name":"workstation","enabled":false,"service":null,"session":{"relay":origin,"token":util::secret(),"client_key":util::secret(),"client_id":"owner","expires_at":util::now()+600}});
        util::write_private(&file, &stored.to_string()).unwrap();
        let host = Host::open(&root, "omni-code", "http://127.0.0.1:8787", "workstation").unwrap();
        host.request("POST", "/relay/enable", b"{}").await.unwrap();
        assert_eq!(received.recv().await.unwrap()["policy"], "approval");
        host.shutdown().await;
        server.abort();
        std::fs::remove_file(file).unwrap();
        std::fs::remove_dir(root).unwrap();
    }
}
pub async fn guard(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if path == "/relay/enable/from-session"
        && !request
            .extensions()
            .get::<axum::extract::ConnectInfo<SocketAddr>>()
            .is_some_and(|peer| peer.0.ip().is_loopback())
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    if is_tunnel(request.headers())
        && (path == "/relay"
            || path.starts_with("/relay/")
            || path == "/client-auth"
            || path.starts_with("/client-auth/"))
    {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({"error":"Relay clients cannot manage host credentials or remote access"}))).into_response();
    }
    next.run(request).await
}
async fn control(
    State(state): State<Arc<AppState>>,
    method: axum::http::Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    if uri.path() == "/relay/enable/from-session"
        && !headers
            .get("x-omni-local-verified")
            .is_some_and(|value| value == "1")
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let owner_hash = headers
        .get("x-omni-relay-owner")
        .and_then(|value| value.to_str().ok())
        .map(omni_relay_connector::util::hash);
    if owner_hash.is_none()
        || owner_hash != state.relay_owner_hash
        || is_tunnel(&headers)
        || matches!(uri.path(), "/relay/manage" | "/relay/clients")
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(host) = &state.relay else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match host.request(method.as_str(), uri.path(), &body).await {
        Ok(value) => Json(value).into_response(),
        Err(_) => (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error":"Relay operation failed; check login, network and configuration"}))).into_response(),
    }
}
