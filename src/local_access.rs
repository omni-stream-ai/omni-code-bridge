use std::{net::SocketAddr, sync::Arc};

use axum::{
    extract::{ConnectInfo, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
};
use omni_relay_connector::util;

use crate::app_state::AppState;

pub const PREFIX: &str = "local-v1.";

pub fn issue(port: u16) -> anyhow::Result<String> {
    let dir = crate::bridge_settings::data_dir();
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("desktop-access-{port}.key"));
    match std::fs::remove_file(&path) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    let key = format!("{PREFIX}{}", util::secret());
    #[cfg(unix)]
    util::write_private(&path, &key)?;
    #[cfg(windows)]
    windows_private_file(&path, &key)?;
    Ok(util::hash(&key))
}

#[cfg(windows)]
fn windows_private_file(path: &std::path::Path, key: &str) -> anyhow::Result<()> {
    use std::{
        ffi::c_void,
        io::Write,
        os::windows::{ffi::OsStrExt, io::FromRawHandle},
    };
    #[repr(C)]
    struct Attributes {
        length: u32,
        descriptor: *mut c_void,
        inherit: i32,
    }
    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
            text: *const u16,
            revision: u32,
            descriptor: *mut *mut c_void,
            size: *mut u32,
        ) -> i32;
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateFileW(
            path: *const u16,
            access: u32,
            sharing: u32,
            attributes: *const Attributes,
            disposition: u32,
            flags: u32,
            template: *mut c_void,
        ) -> *mut c_void;
        fn LocalFree(value: *mut c_void) -> *mut c_void;
    }
    let acl: Vec<u16> = "D:P(A;;FA;;;OW)(A;;FA;;;SY)\0".encode_utf16().collect();
    let name: Vec<_> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut descriptor = std::ptr::null_mut();
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            acl.as_ptr(),
            1,
            &mut descriptor,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    let attributes = Attributes {
        length: size_of::<Attributes>() as u32,
        descriptor,
        inherit: 0,
    };
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            0x40000000,
            0,
            &attributes,
            1,
            0x80,
            std::ptr::null_mut(),
        )
    };
    let error = std::io::Error::last_os_error();
    unsafe {
        LocalFree(descriptor);
    }
    if handle as isize == -1 {
        return Err(error.into());
    }
    let mut file = unsafe { std::fs::File::from_raw_handle(handle) };
    file.write_all(key.as_bytes())?;
    file.sync_all()?;
    Ok(())
}

pub async fn guard(State(state): State<Arc<AppState>>, mut req: Request, next: Next) -> Response {
    req.headers_mut().remove("x-omni-local-verified");
    let token = req
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if let Some(key) = token.filter(|value| value.starts_with(PREFIX)) {
        let local_peer = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .is_some_and(|peer| peer.0.ip().is_loopback());
        if !local_peer
            || state.desktop_access_hash.as_deref() != Some(util::hash(key).as_str())
            || req
                .headers()
                .get("x-omni-code-client-id")
                .is_some_and(|id| id == omni_relay_connector::UPSTREAM_CLIENT_ID)
        {
            return StatusCode::FORBIDDEN.into_response();
        }
        req.headers_mut()
            .insert("x-omni-local-verified", "1".parse().unwrap());
    }
    next.run(req).await
}
