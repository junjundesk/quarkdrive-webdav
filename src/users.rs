//! 多账号配置：每个用户独立 Cookie、根目录、只读权限。
//!
//! 通过 `--users-config <path>`（环境变量 `USERS_CONFIG`）加载 JSON：
//!
//! ```json
//! {
//!   "users": [
//!     { "username": "alice", "password": "s3cret", "cookie": "b-user-id=...; ...", "root": "/影视", "read_only": true },
//!     { "username": "bob",   "password": "s3cret2", "cookie_file": "/run/secrets/bob-cookie", "root": "/备份" }
//!   ]
//! }
//! ```

use std::collections::HashSet;
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

fn default_root() -> String {
    "/".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct UserConfig {
    /// WebDAV 登录用户名
    pub username: String,
    /// WebDAV 登录密码
    pub password: String,
    /// 夸克网盘 Cookie（与 cookie_file 二选一）
    #[serde(default)]
    pub cookie: Option<String>,
    /// 存放 Cookie 的文件（与 cookie 二选一），文件内容即 Cookie 字符串
    #[serde(default)]
    pub cookie_file: Option<String>,
    /// 该用户可见的根目录，默认 "/"
    #[serde(default = "default_root")]
    pub root: String,
    /// 该用户只读，默认 false
    #[serde(default)]
    pub read_only: bool,
}

impl UserConfig {
    /// 解析 Cookie：优先 cookie 字段，其次 cookie_file
    pub fn resolve_cookie(&self) -> Result<String> {
        let raw = match (&self.cookie, &self.cookie_file) {
            (Some(c), _) if !c.trim().is_empty() => c.clone(),
            (_, Some(f)) => {
                let content = fs::read_to_string(f)
                    .with_context(|| format!("读取 cookie_file 失败: {}", f))?;
                content.trim().to_string()
            }
            _ => bail!("用户 {} 缺少 cookie / cookie_file", self.username),
        };
        if raw.is_empty() {
            bail!("用户 {} 的 Cookie 为空", self.username);
        }
        Ok(raw)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct UsersConfig {
    #[serde(default)]
    pub users: Vec<UserConfig>,
}

/// 读取并校验多账号配置文件
pub fn load_users_config(path: &Path) -> Result<UsersConfig> {
    let text = fs::read_to_string(path)
        .with_context(|| format!("读取多账号配置失败: {}", path.display()))?;
    let cfg: UsersConfig = serde_json::from_str(&text)
        .with_context(|| format!("解析多账号配置失败（需为 JSON）: {}", path.display()))?;

    if cfg.users.is_empty() {
        bail!("多账号配置 {} 中没有任何用户", path.display());
    }

    let mut seen = HashSet::new();
    for u in &cfg.users {
        if u.username.trim().is_empty() {
            bail!("多账号配置中存在空用户名");
        }
        if u.password.is_empty() {
            bail!("用户 {} 的密码不能为空", u.username);
        }
        if !seen.insert(u.username.clone()) {
            bail!("用户名重复: {}", u.username);
        }
        if !u.root.starts_with('/') {
            bail!("用户 {} 的 root 必须以 / 开头: {}", u.username, u.root);
        }
        if u.cookie.is_some() && u.cookie_file.is_some() {
            bail!("用户 {} 同时配置了 cookie 和 cookie_file，请只保留一个", u.username);
        }
    }

    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn tmp_file(name: &str, content: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("quark_users_test_{}_{}", std::process::id(), name));
        let mut f = fs::File::create(&p).unwrap();
        f.write_all(content.as_bytes()).unwrap();
        p
    }

    #[test]
    fn test_parse_users_config() {
        let p = tmp_file(
            "ok.json",
            r#"{
                "users": [
                    {"username":"alice","password":"a","cookie":"k=v","root":"/影视","read_only":true},
                    {"username":"bob","password":"b","cookie_file":"/tmp/x","root":"/"}
                ]
            }"#,
        );
        let cfg = load_users_config(&p).unwrap();
        assert_eq!(cfg.users.len(), 2);
        assert_eq!(cfg.users[0].root, "/影视");
        assert!(cfg.users[0].read_only);
        assert_eq!(cfg.users[1].root, "/");
        assert!(!cfg.users[1].read_only);
        let _ = fs::remove_file(p);
    }

    #[test]
    fn test_reject_duplicate_username() {
        let p = tmp_file(
            "dup.json",
            r#"{"users":[
                {"username":"a","password":"1","cookie":"k=v"},
                {"username":"a","password":"2","cookie":"k=v"}
            ]}"#,
        );
        let err = load_users_config(&p).unwrap_err().to_string();
        assert!(err.contains("用户名重复"), "unexpected error: {err}");
        let _ = fs::remove_file(p);
    }

    #[test]
    fn test_reject_bad_root() {
        let p = tmp_file(
            "root.json",
            r#"{"users":[{"username":"a","password":"1","cookie":"k=v","root":"影视"}]}"#,
        );
        assert!(load_users_config(&p).is_err());
        let _ = fs::remove_file(p);
    }

    #[test]
    fn test_reject_empty_users() {
        let p = tmp_file("empty.json", r#"{"users":[]}"#);
        assert!(load_users_config(&p).is_err());
        let _ = fs::remove_file(p);
    }

    #[test]
    fn test_resolve_cookie_file() {
        let cookie = tmp_file("cookie.txt", " b-user-id=abc; ctoken=xyz \n");
        let u = UserConfig {
            username: "u".into(),
            password: "p".into(),
            cookie: None,
            cookie_file: Some(cookie.to_string_lossy().into_owned()),
            root: "/".into(),
            read_only: false,
        };
        assert_eq!(u.resolve_cookie().unwrap(), "b-user-id=abc; ctoken=xyz");
        let _ = fs::remove_file(cookie);
    }
}
