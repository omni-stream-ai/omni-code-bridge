//! Each authenticated WebSocket owns exactly one loopback ADB transport.
use crate::{api::authorize_request, app_state::AppState};
use anyhow::{Result, anyhow, bail, ensure};
use axum::{
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use base64::Engine;
use std::{process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::Command,
    time::timeout,
};

#[derive(Clone, serde::Serialize)]
struct SharedPhone {
    id: uuid::Uuid,
    address: String,
    model: String,
}

type Phones = Arc<std::sync::Mutex<std::collections::BTreeMap<String, SharedPhone>>>;

pub(crate) fn router() -> axum::Router<Arc<AppState>> {
    axum::Router::new()
        .route("/v2/mobile-adb", axum::routing::get(upgrade))
        .route("/v2/mobile-adb/devices", axum::routing::get(devices))
        .layer(axum::Extension(Phones::default()))
}

async fn devices(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    axum::Extension(phones): axum::Extension<Phones>,
) -> Response {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    axum::Json(phones.lock().unwrap().values().cloned().collect::<Vec<_>>()).into_response()
}

struct Publication {
    phones: Phones,
    address: String,
}
impl Drop for Publication {
    fn drop(&mut self) {
        self.phones.lock().unwrap().remove(&self.address);
    }
}

async fn upgrade(
    axum::Extension(phones): axum::Extension<Phones>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if let Err(error) = authorize_request(&headers, &state).await {
        return error.into_response();
    }
    ws.max_message_size(128 * 1024)
        .on_upgrade(move |mut socket| async move {
            if let Err(e) = session(&mut socket, &headers, &state, phones).await {
                let _ = socket
                    .send(Message::Text(format!("error {e}").into()))
                    .await;
            }
            let _ = socket.send(Message::Close(None)).await;
        })
}

async fn adb(args: &[&str], code: Option<&str>) -> Result<Vec<u8>> {
    let mut child = Command::new("adb")
        .args(args)
        .stdin(if code.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    if let Some(code) = code {
        let mut input = child.stdin.take().unwrap();
        input.write_all(format!("{code}\n").as_bytes()).await?;
    }
    let limit = if args.first() == Some(&"-s") {
        64 * 1024 * 1024
    } else {
        16384
    };
    timeout(Duration::from_secs(45), async {
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .unwrap()
            .take(limit + 1)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(
            (bytes.len() as u64) <= limit,
            "ADB output exceeds size limit"
        );
        ensure!(child.wait().await?.success(), "adb {} failed", args[0]);
        Ok(bytes)
    })
    .await?
}

async fn session(
    ws: &mut WebSocket,
    headers: &HeaderMap,
    state: &AppState,
    phones: Phones,
) -> Result<()> {
    let Some(Ok(Message::Text(mode))) = timeout(Duration::from_secs(15), ws.recv()).await? else {
        bail!("missing operation")
    };
    let code = mode.strip_prefix("pair ");
    ensure!(
        mode == "connect"
            || code.is_some_and(|s| s.len() == 6 && s.bytes().all(|b| b.is_ascii_digit())),
        "invalid operation"
    );
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let serial = listener.local_addr()?.to_string();
    let publication = Publication {
        phones,
        address: serial.clone(),
    };
    let result = transfer(ws, headers, state, code, &listener, &serial, &publication).await;
    drop(publication);
    if code.is_none() {
        // Keep the port reserved until adb has discarded its reconnect state.
        let _ = timeout(Duration::from_secs(3), adb(&["disconnect", &serial], None)).await;
    }
    result
}

async fn transfer(
    ws: &mut WebSocket,
    headers: &HeaderMap,
    state: &AppState,
    code: Option<&str>,
    listener: &TcpListener,
    serial: &str,
    publication: &Publication,
) -> Result<()> {
    let args = [if code.is_some() { "pair" } else { "connect" }, serial];
    let operation = adb(&args, code);
    tokio::pin!(operation);
    let (mut stream, _) = tokio::select! {
        result = &mut operation => { result?; bail!("ADB did not open the tunnel") }
        conn = timeout(Duration::from_secs(30), listener.accept()) => conn??,
    };
    let mut ready = false;
    let mut eof = false;
    let mut remote_eof = false;
    let mut buffer = [0u8; 32768];
    let mut auth_tick = tokio::time::interval(Duration::from_secs(15));
    let mut capture: Option<futures_util::future::BoxFuture<'static, Result<Vec<u8>>>> = None;
    loop {
        tokio::select! {
            result = &mut operation, if !ready => {
                let output = result?;
                let reply = String::from_utf8_lossy(&output);
                if code.is_some() {
                    ensure!(reply.contains("Successfully paired"), "配对失败，请检查配对码和端口");
                    ws.send(Message::Text("paired".into())).await?;
                    break;
                }
                ensure!(reply.starts_with("connected to "), "ADB 连接失败，请确认已配对");
                ready = true;
                ws.send(Message::Text(format!("connected {serial}").into())).await?;
            }
            _ = auth_tick.tick() => { authorize_request(headers, state).await.map_err(|_|anyhow!("authorization expired"))?; }
            result = async { capture.as_mut().unwrap().as_mut().await }, if capture.is_some() => {
                let png: Vec<u8> = result?;
                ensure!(png.starts_with(b"\x89PNG\r\n\x1a\n"), "screenshot failed");
                for chunk in png.chunks(32768) {
                    let data = base64::engine::general_purpose::STANDARD.encode(chunk);
                    ws.send(Message::Text(format!("screenshot {data}").into())).await?;
                }
                ws.send(Message::Text("screenshot-end".into())).await?;
                capture = None;
            }
            received = ws.recv() => match received {
                Some(Ok(Message::Binary(data))) if !remote_eof => {
                    timeout(Duration::from_secs(15), stream.write_all(&data)).await??;
                }
                Some(Ok(Message::Text(text))) if text == "eof" => {stream.shutdown().await?; remote_eof=true; if ready {break;} }
                Some(Ok(Message::Text(text))) if ready && text.starts_with("share ") => {
                    let model = text[6..].trim();
                    ensure!(!model.is_empty() && model.len() <= 256 && !model.chars().any(char::is_control), "Invalid device name");
                    publication.phones.lock().unwrap().entry(serial.to_owned()).or_insert_with(|| SharedPhone {
                        id: uuid::Uuid::new_v4(), address: serial.to_owned(), model: model.to_owned(),
                    });
                    ws.send(Message::Text("shared".into())).await?;
                }
                Some(Ok(Message::Text(text))) if ready && text == "unshare" => {
                    publication.phones.lock().unwrap().remove(serial);
                    ws.send(Message::Text("unshared".into())).await?;
                }
                Some(Ok(Message::Text(text))) if text == "screenshot" && ready && capture.is_none() => {
                    let serial = serial.to_owned();
                    capture = Some(Box::pin(async move { adb(&["-s",&serial,"exec-out","screencap","-p"],None).await }));
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                _ => break,
            },
            len = stream.read(&mut buffer), if !eof => {
                let len = len?;
                if len == 0 { eof = true; if ready {break;} }
                else { ws.send(Message::Binary(buffer[..len].to_vec().into())).await?; }
            }
        }
    }
    Ok(())
}
