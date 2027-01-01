//! 分发系统：管理员 → 母账号（夸克 Cookie）→ 子账号（独立用户名/密码/根目录/权限）。
//!
//! 状态保存在 JSON 文件中（`--state-file`），管理端通过管理端口上的 REST API 增删改，
//! WebDAV 请求按子账号凭据实时解析到对应母账号的网盘，并在配置变化后自动重建运行时。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use anyhow::{bail, Context, Result};
use dashmap::DashMap;
use dav_server::memls::MemLs;
use dav_server::DavHandler;
use serde::{Deserialize, Serialize};
use tracing::{debug, error, info};

use crate::drive::{DriveConfig, QuarkDrive};
use crate::vfs::{QuarkDriveFileSystem, UploadMode};
use crate::webdav::UserRuntime;

fn default_root() -> String {
    "/".to_string()
}

fn default_true() -> bool {
    true
}

/// 子账号权限
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Permission {
    #[serde(alias = "ro", alias = "read-only", alias = "read_only")]
    ReadOnly,
    #[serde(alias = "rw", alias = "read-write", alias = "read_write", alias = "readwrite")]
    #[default]
    ReadWrite,
}

impl Permission {
    pub fn is_read_only(self) -> bool {
        matches!(self, Permission::ReadOnly)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChildAccount {
    pub id: String,
    /// WebDAV 登录用户名（全局唯一）
    pub username: String,
    pub password: String,
    /// 该子账号可见的根目录（相对于母账号网盘），默认 "/"
    #[serde(default = "default_root")]
    pub root: String,
    #[serde(default)]
    pub permission: Permission,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasterAccount {
    pub id: String,
    pub name: String,
    /// 夸克网盘 Cookie
    #[serde(default)]
    pub cookie: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub children: Vec<ChildAccount>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppState {
    #[serde(default)]
    pub masters: Vec<MasterAccount>,
}

impl AppState {
    fn find_child(&self, child_id: &str) -> Option<(&MasterAccount, &ChildAccount)> {
        self.masters.iter().find_map(|m| {
            m.children
                .iter()
                .find(|c| c.id == child_id)
                .map(|c| (m, c))
        })
    }

    fn username_taken(&self, username: &str, except_child_id: Option<&str>) -> bool {
        self.masters.iter().any(|m| {
            m.children
                .iter()
                .any(|c| c.username == username && Some(c.id.as_str()) != except_child_id)
        })
    }
}

fn gen_id(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{}{:x}{:x}", prefix, t, n)
}

/// 构建单个 WebDAV 用户运行时所需的全局参数（来自命令行）
#[derive(Debug, Clone)]
pub struct RuntimeFactory {
    pub cache_size: u64,
    pub cache_ttl: u64,
    /// 目录列表的新鲜窗口（秒）。见 cache.rs / vfs.rs 的 `set_dir_revalidate_secs`。
    pub dir_revalidate_secs: u64,
    pub no_trash: bool,
    pub force_read_only: bool,
    pub upload_buffer_size: usize,
    pub skip_upload_same_size: bool,
    pub prefer_http_download: bool,
    pub upload_wait_timeout: u64,
    pub chunk_cache_mb: u64,
    pub read_buffer_size: usize,
    pub auto_index: bool,
    pub redirect: bool,
    pub strip_prefix: Option<String>,
    pub upload_mode: UploadMode,
    pub upload_concurrency: usize,
}

impl RuntimeFactory {
    /// 用 Cookie + 根目录 + 只读开关构建 (FileSystem, DavHandler)
    pub fn build(
        &self,
        cookie: &str,
        root: String,
        read_only: bool,
    ) -> Result<(QuarkDriveFileSystem, DavHandler)> {
        let init_cookie = Arc::new(DashMap::new());
        for pair in cookie.split(';') {
            if let Some((k, v)) = pair.trim().split_once('=') {
                init_cookie.insert(k.trim().to_string(), v.trim().to_string());
            }
        }
        if init_cookie.is_empty() {
            bail!("Cookie 为空或格式不正确（应为 k=v; k2=v2）");
        }
        let drive_config = DriveConfig {
            api_base_url: "https://drive.quark.cn".to_string(),
            cookie: init_cookie,
        };
        let drive = QuarkDrive::new(drive_config)?;
        let mut fs = QuarkDriveFileSystem::new(drive, root, self.cache_size, self.cache_ttl)?;
        fs.set_no_trash(self.no_trash)
            .set_read_only(self.force_read_only || read_only)
            .set_upload_buffer_size(self.upload_buffer_size)
            .set_skip_upload_same_size(self.skip_upload_same_size)
            .set_prefer_http_download(self.prefer_http_download)
            .set_upload_wait_timeout(self.upload_wait_timeout)
            .set_upload_mode(self.upload_mode)
            .set_upload_concurrency(self.upload_concurrency)
            .set_chunk_cache_bytes(self.chunk_cache_mb * 1024 * 1024)
            .set_dir_revalidate_secs(self.dir_revalidate_secs);
        let mut builder = DavHandler::builder()
            .filesystem(Box::new(fs.clone()))
            .locksystem(MemLs::new())
            .read_buf_size(self.read_buffer_size)
            .autoindex(self.auto_index)
            .redirect(self.redirect);
        if let Some(prefix) = &self.strip_prefix {
            builder = builder.strip_prefix(prefix.clone());
        }
        let handler = builder.build_handler();
        Ok((fs, handler))
    }
}

struct CachedRuntime {
    fingerprint: String,
    runtime: UserRuntime,
}

pub struct AccountRegistry {
    state_path: PathBuf,
    state: RwLock<AppState>,
    runtimes: DashMap<String, CachedRuntime>,
    factory: RuntimeFactory,
}

impl AccountRegistry {
    pub fn load(state_path: PathBuf, factory: RuntimeFactory) -> Result<Arc<Self>> {
        let state = if state_path.exists() {
            let text = fs::read_to_string(&state_path)
                .with_context(|| format!("读取状态文件失败: {}", state_path.display()))?;
            if text.trim().is_empty() {
                AppState::default()
            } else {
                serde_json::from_str(&text)
                    .with_context(|| format!("解析状态文件失败: {}", state_path.display()))?
            }
        } else {
            AppState::default()
        };
        let reg = Arc::new(Self {
            state_path,
            state: RwLock::new(state),
            runtimes: DashMap::new(),
            factory,
        });
        // 校验已有数据
        {
            let st = reg.state.read().unwrap_or_else(|e| e.into_inner());
            st.validate()?;
        }
        reg.persist()?;
        Ok(reg)
    }

    /// 清理所有已构建运行时的目录缓存（周期性 / SIGHUP 时调用）
    pub fn invalidate_all_caches(&self) {
        for entry in self.runtimes.iter() {
            entry.runtime.fs.dir_cache.invalidate_all();
        }
    }

    pub fn snapshot(&self) -> AppState {
        self.state.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// 仅供管理端按需读取单个子账号的密码，不复制整个状态。
    pub fn child_password(&self, child_id: &str) -> Option<String> {
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        st.find_child(child_id).map(|(_, c)| c.password.clone())
    }

    fn persist(&self) -> Result<()> {
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        let text = serde_json::to_string_pretty(&*st)?;
        drop(st);
        if let Some(parent) = self.state_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).ok();
            }
        }
        let tmp = self.state_path.with_extension("json.tmp");
        fs::write(&tmp, text).with_context(|| format!("写入状态文件失败: {}", tmp.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
        }
        fs::rename(&tmp, &self.state_path)
            .with_context(|| format!("替换状态文件失败: {}", self.state_path.display()))?;
        Ok(())
    }

    /// 按子账号用户名 + 密码认证，返回对应运行时（首次访问/配置变更后自动构建）
    pub fn authenticate(&self, username: &str, password: &str) -> Option<UserRuntime> {
        let (master, child) = {
            let st = self.state.read().unwrap_or_else(|e| e.into_inner());
            let found = st.masters.iter().filter(|m| m.enabled).find_map(|m| {
                m.children
                    .iter()
                    .find(|c| c.enabled && c.username == username)
                    .map(|c| (m.clone(), c.clone()))
            });
            match found {
                Some((m, c)) if c.password == password => (m, c),
                _ => return None,
            }
        };

        let read_only = self.factory.force_read_only || child.permission.is_read_only();
        let fp = format!(
            "{:x}",
            md5::compute(format!(
                "{}|{}|{}",
                master.cookie, child.root, read_only
            ))
        );
        if let Some(cached) = self.runtimes.get(&child.id) {
            if cached.fingerprint == fp {
                debug!(username = %username, child_id = %child.id, "registry: runtime cache hit");
                return Some(cached.runtime.clone());
            }
        }

        match self.factory.build(&master.cookie, child.root.clone(), read_only) {
            Ok((fs, handler)) => {
                let runtime = UserRuntime {
                    username: child.username.clone(),
                    password: child.password.clone(),
                    handler,
                    fs,
                };
                info!(
                    username = %child.username,
                    master = %master.name,
                    root = %child.root,
                    read_only,
                    "registry: runtime built"
                );
                self.runtimes.insert(
                    child.id.clone(),
                    CachedRuntime {
                        fingerprint: fp,
                        runtime: runtime.clone(),
                    },
                );
                Some(runtime)
            }
            Err(e) => {
                error!(username = %username, error = %e, "registry: build runtime failed");
                None
            }
        }
    }

    pub fn add_master(&self, name: String, cookie: String) -> Result<MasterAccount> {
        if name.trim().is_empty() {
            bail!("母账号名称不能为空");
        }
        if cookie.trim().is_empty() {
            bail!("Cookie 不能为空");
        }
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        let master = MasterAccount {
            id: gen_id("m_"),
            name: name.trim().to_string(),
            cookie: cookie.trim().to_string(),
            enabled: true,
            children: Vec::new(),
        };
        st.masters.push(master.clone());
        Self::persist_locked(&st, &self.state_path)?;
        Ok(master)
    }

    pub fn update_master(
        &self,
        id: &str,
        name: Option<String>,
        cookie: Option<String>,
        enabled: Option<bool>,
    ) -> Result<MasterAccount> {
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        let master = st
            .masters
            .iter_mut()
            .find(|m| m.id == id)
            .with_context(|| format!("母账号不存在: {}", id))?;
        if let Some(n) = name {
            if n.trim().is_empty() {
                bail!("母账号名称不能为空");
            }
            master.name = n.trim().to_string();
        }
        if let Some(c) = cookie {
            if c.trim().is_empty() {
                bail!("Cookie 不能为空");
            }
            master.cookie = c.trim().to_string();
        }
        if let Some(e) = enabled {
            master.enabled = e;
        }
        let updated = master.clone();
        let child_ids: Vec<String> = updated.children.iter().map(|c| c.id.clone()).collect();
        Self::persist_locked(&st, &self.state_path)?;
        drop(st);
        for cid in child_ids {
            self.runtimes.remove(&cid);
        }
        Ok(updated)
    }

    pub fn delete_master(&self, id: &str) -> Result<()> {
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        let pos = st
            .masters
            .iter()
            .position(|m| m.id == id)
            .with_context(|| format!("母账号不存在: {}", id))?;
        let removed = st.masters.remove(pos);
        Self::persist_locked(&st, &self.state_path)?;
        drop(st);
        for c in removed.children {
            self.runtimes.remove(&c.id);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_child(
        &self,
        master_id: &str,
        username: String,
        password: String,
        root: String,
        permission: Permission,
        enabled: bool,
    ) -> Result<ChildAccount> {
        validate_child(&username, &password, &root)?;
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        if st.username_taken(&username, None) {
            bail!("用户名已存在: {}", username);
        }
        let master = st
            .masters
            .iter_mut()
            .find(|m| m.id == master_id)
            .with_context(|| format!("母账号不存在: {}", master_id))?;
        let child = ChildAccount {
            id: gen_id("c_"),
            username,
            password,
            root,
            permission,
            enabled,
        };
        master.children.push(child.clone());
        Self::persist_locked(&st, &self.state_path)?;
        Ok(child)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_child(
        &self,
        child_id: &str,
        username: Option<String>,
        password: Option<String>,
        root: Option<String>,
        permission: Option<Permission>,
        enabled: Option<bool>,
    ) -> Result<ChildAccount> {
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        // 先确认 child 存在并取出当前值做校验
        let (cur_username, cur_password, cur_root) = {
            let (_, c) = st
                .find_child(child_id)
                .with_context(|| format!("子账号不存在: {}", child_id))?;
            (c.username.clone(), c.password.clone(), c.root.clone())
        };
        let new_username = username.unwrap_or(cur_username);
        let new_password = password.unwrap_or(cur_password);
        let new_root = root.unwrap_or(cur_root);
        validate_child(&new_username, &new_password, &new_root)?;
        if st.username_taken(&new_username, Some(child_id)) {
            bail!("用户名已存在: {}", new_username);
        }
        let updated = {
            let (_, c) = st
                .find_child(child_id)
                .with_context(|| format!("子账号不存在: {}", child_id))?;
            let mut c = c.clone();
            c.username = new_username;
            c.password = new_password;
            c.root = new_root;
            if let Some(p) = permission {
                c.permission = p;
            }
            if let Some(e) = enabled {
                c.enabled = e;
            }
            c
        };
        for m in st.masters.iter_mut() {
            if let Some(c) = m.children.iter_mut().find(|c| c.id == child_id) {
                *c = updated.clone();
                break;
            }
        }
        Self::persist_locked(&st, &self.state_path)?;
        drop(st);
        self.runtimes.remove(child_id);
        Ok(updated)
    }

    pub fn delete_child(&self, child_id: &str) -> Result<()> {
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        let mut removed = false;
        for m in st.masters.iter_mut() {
            if let Some(pos) = m.children.iter().position(|c| c.id == child_id) {
                m.children.remove(pos);
                removed = true;
                break;
            }
        }
        if !removed {
            bail!("子账号不存在: {}", child_id);
        }
        Self::persist_locked(&st, &self.state_path)?;
        drop(st);
        self.runtimes.remove(child_id);
        Ok(())
    }

    fn persist_locked(st: &AppState, path: &Path) -> Result<()> {
        let text = serde_json::to_string_pretty(st)?;
        let tmp = path.with_extension("json.tmp");
        fs::write(&tmp, text).with_context(|| format!("写入状态文件失败: {}", tmp.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
        }
        fs::rename(&tmp, path)
            .with_context(|| format!("替换状态文件失败: {}", path.display()))?;
        Ok(())
    }
}

impl AppState {
    fn validate(&self) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        for m in &self.masters {
            if m.id.is_empty() || m.name.is_empty() {
                bail!("母账号缺少 id 或 name");
            }
            for c in &m.children {
                validate_child(&c.username, &c.password, &c.root)?;
                if !seen.insert(c.username.clone()) {
                    bail!("用户名重复: {}", c.username);
                }
            }
        }
        Ok(())
    }
}

fn validate_child(username: &str, password: &str, root: &str) -> Result<()> {
    if username.trim().is_empty() {
        bail!("用户名不能为空");
    }
    if username.contains('/') || username.contains('\\') || username.chars().any(|c| c.is_control()) {
        bail!("用户名不能包含 / \\ 或控制字符");
    }
    if password.is_empty() {
        bail!("密码不能为空");
    }
    if !root.starts_with('/') {
        bail!("root 必须以 / 开头: {}", root);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn factory() -> RuntimeFactory {
        RuntimeFactory {
            cache_size: 100,
            cache_ttl: 60,
            dir_revalidate_secs: 5,
            no_trash: false,
            force_read_only: false,
            upload_buffer_size: 1024,
            skip_upload_same_size: false,
            prefer_http_download: false,
            upload_wait_timeout: 280,
            chunk_cache_mb: 8,
            read_buffer_size: 1024,
            auto_index: false,
            redirect: false,
            strip_prefix: None,
            upload_mode: UploadMode::Stream,
            upload_concurrency: 0,
        }
    }

    fn tmp_state(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "quark_state_test_{}_{}.json",
            std::process::id(),
            name
        ));
        let _ = fs::remove_file(&p);
        p
    }

    #[test]
    fn test_crud_and_persistence() {
        let path = tmp_state("crud");
        let reg = AccountRegistry::load(path.clone(), factory()).unwrap();
        let m = reg
            .add_master("主账号".into(), "k=v; ctoken=x".into())
            .unwrap();
        let c = reg
            .add_child(
                &m.id,
                "alice".into(),
                "pw1".into(),
                "/影视".into(),
                Permission::ReadOnly,
                true,
            )
            .unwrap();
        // 重复用户名
        assert!(reg
            .add_child(
                &m.id,
                "alice".into(),
                "pw2".into(),
                "/".into(),
                Permission::ReadWrite,
                true
            )
            .is_err());
        // 重新加载验证持久化
        let reg2 = AccountRegistry::load(path.clone(), factory()).unwrap();
        let st = reg2.snapshot();
        assert_eq!(st.masters.len(), 1);
        assert_eq!(st.masters[0].children.len(), 1);
        assert_eq!(st.masters[0].children[0].username, "alice");
        assert_eq!(st.masters[0].children[0].root, "/影视");
        assert_eq!(st.masters[0].children[0].permission, Permission::ReadOnly);
        assert_eq!(reg2.child_password(&c.id).as_deref(), Some("pw1"));
        // 更新
        reg2.update_child(
            &c.id,
            None,
            Some("pw2".into()),
            Some("/".into()),
            Some(Permission::ReadWrite),
            Some(false),
        )
        .unwrap();
        assert_eq!(reg2.child_password(&c.id).as_deref(), Some("pw2"));
        assert!(reg2.authenticate("alice", "pw1").is_none());
        // disabled → 不可认证
        assert!(reg2.authenticate("alice", "pw2").is_none());
        reg2.update_child(&c.id, None, None, None, None, Some(true))
            .unwrap();
        assert!(reg2.authenticate("alice", "pw2").is_some());
        // 删除
        reg2.delete_child(&c.id).unwrap();
        assert!(reg2.child_password(&c.id).is_none());
        assert!(reg2.snapshot().masters[0].children.is_empty());
        reg2.delete_master(&m.id).unwrap();
        assert!(reg2.snapshot().masters.is_empty());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn test_permission_serde_aliases() {
        let cases = [
            ("\"readonly\"", Permission::ReadOnly),
            ("\"readwrite\"", Permission::ReadWrite),
            ("\"ro\"", Permission::ReadOnly),
            ("\"rw\"", Permission::ReadWrite),
            ("\"read-only\"", Permission::ReadOnly),
        ];
        for (json, expect) in cases {
            let p: Permission = serde_json::from_str(json).unwrap();
            assert_eq!(p, expect, "json={}", json);
        }
    }

    #[test]
    fn test_validate_child() {
        assert!(validate_child("", "p", "/").is_err());
        assert!(validate_child("a/b", "p", "/").is_err());
        assert!(validate_child("u", "", "/").is_err());
        assert!(validate_child("u", "p", "no-slash").is_err());
        assert!(validate_child("u", "p", "/").is_ok());
    }
}
