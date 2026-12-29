//! 管理端 HTTP API：管理母账号（Cookie）与子账号（用户名/密码/根目录/权限）。
//!
//! 仅在 `--admin-addr` 指定的地址上监听（默认 127.0.0.1:8081，只允许本机访问），
//! 与 WebDAV 业务端口分离。管理请求需要 Bearer 管理密钥（`--admin-key` / `ADMIN_KEY`）。

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use serde::Deserialize;
use tracing::{error, info};

use crate::accounts::{AccountRegistry, ChildAccount, MasterAccount, Permission};

const ADMIN_UI_HTML: &str = include_str!("admin_ui.html");

pub struct AdminServer {
    pub bind: String,
    pub key: String,
    pub registry: Arc<AccountRegistry>,
    /// 显示在管理面板上的 WebDAV 对外地址（用于点击复制）
    pub public_urls: Vec<String>,
}

impl AdminServer {
    pub async fn serve(self) -> Result<()> {
        let addr: SocketAddr = self.bind.parse()?;
        let listener = tokio::net::TcpListener::bind(addr).await?;
        info!("admin api listening on http://{}", listener.local_addr()?);
        let state = Arc::new(self);
        loop {
            let (tcp, _) = listener.accept().await?;
            let io = TokioIo::new(tcp);
            let st = state.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = st.clone();
                    async move { Ok::<_, Infallible>(st.handle(req).await) }
                });
                if let Err(e) = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await
                {
                    error!("admin http error: {}", e);
                }
            });
        }
    }

    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        // 管理面板页面（静态 HTML，不需要密钥；页面里的 API 调用需要密钥）
        let path0 = req.uri().path().to_string();
        if req.method() == Method::GET && (path0 == "/" || path0 == "/index.html") {
            // 把对外地址注入页面（JSON 数组，转义后写入 script 占位符）
            let urls_json = serde_json::to_string(&self.public_urls)
                .unwrap_or_else(|_| "[]".to_string())
                .replace('<', "\\u003c");
            let html = ADMIN_UI_HTML.replace("/*__WEBDAV_URLS__*/[]", &urls_json);
            return Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "text/html; charset=utf-8")
                .body(Full::new(Bytes::from(html)))
                .unwrap();
        }
        // 鉴权
        let ok = req
            .headers()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(|v| v == format!("Bearer {}", self.key))
            .unwrap_or(false);
        if !ok {
            return json_err(StatusCode::UNAUTHORIZED, "unauthorized");
        }
        let method = req.method().clone();
        let path = req.uri().path().to_string();
        let body = match req.into_body().collect().await {
            Ok(b) => b.to_bytes(),
            Err(e) => return json_err(StatusCode::BAD_REQUEST, &format!("read body: {}", e)),
        };
        let segs: Vec<&str> = path.trim_matches('/').split('/').collect();

        match (method, segs.as_slice()) {
            // GET /api/state
            (Method::GET, ["api", "state"]) => {
                let st = self.registry.snapshot();
                // 持久化状态包含明文密码，列表只返回管理面板需要的字段。
                let masters: Vec<_> = st.masters.iter().map(view_master).collect();
                json_ok(serde_json::json!({"masters": masters}))
            }
            // GET /api/users  —— 所有子账号列表（扁平）
            (Method::GET, ["api", "users"]) => {
                let st = self.registry.snapshot();
                let users: Vec<serde_json::Value> = st
                    .masters
                    .iter()
                    .flat_map(|m| {
                        m.children.iter().map(move |c| {
                            serde_json::json!({
                                "id": c.id,
                                "master_id": m.id,
                                "master_name": m.name,
                                "username": c.username,
                                "root": c.root,
                                "permission": c.permission,
                                "enabled": c.enabled,
                            })
                        })
                    })
                    .collect();
                json_ok(serde_json::Value::Array(users))
            }
            // POST /api/masters  {name, cookie}
            (Method::POST, ["api", "masters"]) => {
                let p: MasterReq = match parse_body(&body) {
                    Ok(v) => v,
                    Err(e) => return json_err(StatusCode::BAD_REQUEST, &e),
                };
                match self.registry.add_master(p.name, p.cookie) {
                    Ok(m) => json_ok(view_master(&m)),
                    Err(e) => json_err(StatusCode::BAD_REQUEST, &e.to_string()),
                }
            }
            // PATCH /api/masters/{id}
            (Method::PATCH, ["api", "masters", id]) => {
                let p: MasterPatch = match parse_body(&body) {
                    Ok(v) => v,
                    Err(e) => return json_err(StatusCode::BAD_REQUEST, &e),
                };
                match self.registry.update_master(id, p.name, p.cookie, p.enabled) {
                    Ok(m) => json_ok(serde_json::json!({
                        "id": m.id, "name": m.name, "enabled": m.enabled,
                        "cookie": mask_cookie(&m.cookie),
                    })),
                    Err(e) => json_err(StatusCode::BAD_REQUEST, &e.to_string()),
                }
            }
            // DELETE /api/masters/{id}
            (Method::DELETE, ["api", "masters", id]) => match self.registry.delete_master(id) {
                Ok(()) => json_ok(serde_json::json!({"deleted": id})),
                Err(e) => json_err(StatusCode::BAD_REQUEST, &e.to_string()),
            },
            // POST /api/masters/{id}/children
            (Method::POST, ["api", "masters", id, "children"]) => {
                let p: ChildReq = match parse_body(&body) {
                    Ok(v) => v,
                    Err(e) => return json_err(StatusCode::BAD_REQUEST, &e),
                };
                let root = p.root.unwrap_or_else(|| "/".to_string());
                let perm = p.permission.unwrap_or_default();
                let enabled = p.enabled.unwrap_or(true);
                match self
                    .registry
                    .add_child(id, p.username, p.password, root, perm, enabled)
                {
                    Ok(c) => json_ok(view_child(&c)),
                    Err(e) => json_err(StatusCode::BAD_REQUEST, &e.to_string()),
                }
            }
            // GET /api/children/{id}/password
            (Method::GET, ["api", "children", id, "password"]) => {
                match self.registry.child_password(id) {
                    Some(password) => json_ok(serde_json::json!({"password": password})),
                    None => json_err(StatusCode::NOT_FOUND, "子账号不存在"),
                }
            }
            // PATCH /api/children/{id}
            (Method::PATCH, ["api", "children", id]) => {
                let p: ChildPatch = match parse_body(&body) {
                    Ok(v) => v,
                    Err(e) => return json_err(StatusCode::BAD_REQUEST, &e),
                };
                match self
                    .registry
                    .update_child(id, p.username, p.password, p.root, p.permission, p.enabled)
                {
                    Ok(c) => json_ok(view_child(&c)),
                    Err(e) => json_err(StatusCode::BAD_REQUEST, &e.to_string()),
                }
            }
            // DELETE /api/children/{id}
            (Method::DELETE, ["api", "children", id]) => {
                match self.registry.delete_child(id) {
                    Ok(()) => json_ok(serde_json::json!({"deleted": id})),
                    Err(e) => json_err(StatusCode::BAD_REQUEST, &e.to_string()),
                }
            }
            // GET /api/health
            (Method::GET, ["api", "health"]) => json_ok(serde_json::json!({"ok": true})),
            _ => json_err(StatusCode::NOT_FOUND, "not found"),
        }
    }
}

fn mask_cookie(c: &str) -> String {
    if c.len() <= 24 {
        return "***".to_string();
    }
    format!("{}...（共 {} 字节）", &c[..12], c.len())
}

fn view_master(m: &MasterAccount) -> serde_json::Value {
    let children: Vec<_> = m.children.iter().map(view_child).collect();
    serde_json::json!({
        "id": m.id,
        "name": m.name,
        "enabled": m.enabled,
        "cookie": mask_cookie(&m.cookie),
        "children": children,
    })
}

fn view_child(c: &ChildAccount) -> serde_json::Value {
    serde_json::json!({
        "id": c.id,
        "username": c.username,
        "root": c.root,
        "permission": c.permission,
        "enabled": c.enabled,
    })
}

fn parse_body<T: for<'de> Deserialize<'de>>(body: &Bytes) -> Result<T, String> {
    serde_json::from_slice(body).map_err(|e| format!("JSON 解析失败: {}", e))
}

fn json_ok(v: serde_json::Value) -> Response<Full<Bytes>> {
    json_resp(StatusCode::OK, &v.to_string())
}

fn json_err(code: StatusCode, msg: &str) -> Response<Full<Bytes>> {
    json_resp(code, &serde_json::json!({"error": msg}).to_string())
}

fn json_resp(code: StatusCode, body: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(code)
        .header("Content-Type", "application/json; charset=utf-8")
        .header("Cache-Control", "no-store")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap()
}

#[derive(Deserialize)]
struct MasterReq {
    name: String,
    cookie: String,
}

#[derive(Deserialize)]
struct MasterPatch {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    cookie: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
}

#[derive(Deserialize)]
struct ChildReq {
    username: String,
    password: String,
    #[serde(default)]
    root: Option<String>,
    #[serde(default)]
    permission: Option<Permission>,
    #[serde(default)]
    enabled: Option<bool>,
}

#[derive(Deserialize)]
struct ChildPatch {
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    root: Option<String>,
    #[serde(default)]
    permission: Option<Permission>,
    #[serde(default)]
    enabled: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn master_view_masks_cookie_and_omits_child_passwords() {
        let master: MasterAccount = serde_json::from_value(serde_json::json!({
            "id": "m1", "name": "test", "cookie": "key=secret",
            "children": [{"id": "c1", "username": "alice", "password": "private"}],
        }))
        .unwrap();
        let view = view_master(&master);
        assert_eq!(view["cookie"], "***");
        let child = &view["children"][0];
        assert_eq!(child["username"], "alice");
        assert!(child.get("password").is_none());
    }
}
