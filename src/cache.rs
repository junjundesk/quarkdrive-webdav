use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use moka::future::Cache as MokaCache;
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, warn};

use crate::drive::model::QuarkFile;
use crate::drive::QuarkDrive;

const ONE_PAGE: u32 = 500;
/// 夸克 ES 侧的单目录上限约 10000 条，按每页 500 条算最多 20 页。
const MAX_PAGES: u32 = 20;

/// 目录列表默认的「新鲜窗口」。
///
/// 之前目录列表只有两层兜底：moka 的 TTL（默认 600 秒）和每 300 秒一次的
/// `invalidate_all`。两者都跟「用户刚在夸克 App / 网页 / 另一个子账号里传了个文件」
/// 没有任何关系——那次上传根本不会经过本进程，于是 WebDAV 端刷新看到的还是旧列表，
/// 最多要等 5 分钟。
///
/// 现在改成：条目超过这个窗口就在下次被读到时按 fid 定向重查一次（只查这一层目录，
/// 不用从根 DFS），窗口内的高频请求仍然吃缓存。
pub const DEFAULT_REVALIDATE_SECS: u64 = 5;

/// 进程级写入代次。任何一个运行时（子账号）做过写操作都会推进它，
/// 所有运行时的缓存条目在读到时都会发现自己落后于代次并重查。
///
/// 同一母账号下的子账号各有一份独立的 `Cache`（见 accounts.rs），只失效自己那份的话，
/// A 传完文件、B 刷新仍然是旧列表——跨运行时的可见性靠这个代次统一。
static WRITE_EPOCH: AtomicU64 = AtomicU64::new(0);

/// 推进写入代次。所有写路径最终都会走到 `Cache::invalidate*`，在那里统一调用。
pub fn bump_write_epoch() -> u64 {
    WRITE_EPOCH.fetch_add(1, Ordering::SeqCst) + 1
}

fn write_epoch() -> u64 {
    WRITE_EPOCH.load(Ordering::SeqCst)
}

/// 目录内容的摘要，用作目录的 ETag。
///
/// 夸克给目录的 `updated_at` 只反映目录自身，改名 / 移动 / 增删子文件都不会动它。
/// dav-server 默认的 `etag()` 恰恰就是拿 `modified()` 算的，于是目录 ETag 永远不变，
/// 拿 ETag 当缓存键的客户端（Windows 资源管理器、rclone 之类）就永远判定「没变化」。
pub fn listing_digest(files: &[QuarkFile]) -> String {
    let mut ctx = md5::Context::new();
    for f in files {
        ctx.consume(f.fid.as_bytes());
        ctx.consume(b"\0");
        ctx.consume(f.file_name.as_bytes());
        ctx.consume(b"\0");
        ctx.consume(f.pdir_fid.as_bytes());
        ctx.consume(b"\0");
        ctx.consume(f.size.to_le_bytes());
        ctx.consume(f.updated_at.to_le_bytes());
        ctx.consume([f.dir as u8, f.file as u8, f.status]);
    }
    format!("{:x}", ctx.compute())
}

#[derive(Clone)]
struct Entry {
    files: Arc<Vec<QuarkFile>>,
    /// 这一层目录自己的 fid。重查时直接用它向夸克要列表，省掉从根一路 DFS。
    fid: String,
    fetched_at: Instant,
    /// 拉取时的写入代次。
    epoch: u64,
}

impl Entry {
    fn is_fresh(&self, epoch: u64, now: Instant, window: Duration) -> bool {
        self.epoch == epoch && now.saturating_duration_since(self.fetched_at) <= window
    }
}

/// 一次目录拉取的结果。
enum Fetch {
    Ok(Vec<QuarkFile>),
    /// 夸克返回 404：目录已经不存在了。
    Gone,
    /// 请求失败（网络 / 限流 / 5xx）。调用方应当退回旧数据，而不是让浏览失败。
    Failed,
}

#[derive(Clone)]
pub struct Cache {
    inner: MokaCache<String, Entry>,
    drive: QuarkDrive,
    /// 距上次拉取超过这么久就重查。0 = 每次读都重查。
    revalidate_after: Duration,
    /// 每个 key 一把锁：同一目录的并发读只触发一次重查。
    inflight: Arc<DashMap<String, Arc<AsyncMutex<()>>>>,
}

impl Cache {
    pub fn new(max_capacity: u64, ttl: u64, drive: QuarkDrive) -> Self {
        let inner = MokaCache::builder()
            .max_capacity(max_capacity)
            .time_to_live(Duration::from_secs(ttl))
            .build();

        Self {
            inner,
            drive,
            revalidate_after: Duration::from_secs(DEFAULT_REVALIDATE_SECS),
            inflight: Arc::new(DashMap::new()),
        }
    }

    /// 目录列表的新鲜窗口（秒）。0 = 每次读都重查。
    pub fn set_revalidate_secs(&mut self, secs: u64) -> &mut Self {
        self.revalidate_after = Duration::from_secs(secs);
        self
    }

    pub async fn get_or_insert(&self, key: &str) -> Option<Vec<QuarkFile>> {
        debug!(key = %key, "cache: get_or_insert");

        // 1) 新鲜命中：直接返回，不打夸克。
        if let Some(entry) = self.fresh(key).await {
            return Some(entry.files.as_ref().clone());
        }

        // 2) 过期 / 落后于写入代次 / 未命中：按 key 单飞，避免并发请求各拉一次。
        let lock = self.lock_for(key);
        let guard = lock.lock().await;

        if let Some(entry) = self.fresh(key).await {
            drop(guard);
            self.release_lock(key, &lock);
            return Some(entry.files.as_ref().clone());
        }

        // 2a) 有旧条目：按 fid 定向重查这一层目录。祖先目录不用动——
        //     它们只用来把路径解析成 fid，DFS 路径上每一层都会重新拉。
        if let Some(stale) = self.get(key).await {
            match self.fetch_dir(&stale.fid, key).await {
                Fetch::Ok(files) => {
                    self.insert(key.to_string(), stale.fid.clone(), files.clone())
                        .await;
                    drop(guard);
                    self.release_lock(key, &lock);
                    return Some(files);
                }
                Fetch::Failed => {
                    // 夸克抽风时宁可给旧列表，也不要让整个目录 404。
                    warn!(key = %key, fid = %stale.fid, "cache: revalidate failed, serving stale listing");
                    drop(guard);
                    self.release_lock(key, &lock);
                    return Some(stale.files.as_ref().clone());
                }
                Fetch::Gone => {
                    // 目录被删了（或同名的目录被删后重建，fid 换了）：丢掉旧条目，
                    // 落到下面的 DFS 重新解析路径。
                    debug!(key = %key, fid = %stale.fid, "cache: directory gone, falling back to dfs");
                    self.inner.invalidate(key).await;
                }
            }
        }

        // 3) 未命中：从最近的已缓存祖先开始自上而下 DFS（原来的行为）。
        let result = self.resolve_by_dfs(key).await;

        drop(guard);
        self.release_lock(key, &lock);
        result
    }

    /// 未命中时的路径解析：从最近的已缓存祖先往下逐层拉取，直到目标目录。
    async fn resolve_by_dfs(&self, key: &str) -> Option<Vec<QuarkFile>> {
        if key == "/" {
            self.dfs(QuarkFile::new_root(), key, "/").await;
        } else {
            let mut path = Path::new(key);
            let mut dsf_root_file = None;
            // 这里用的是「任何状态的条目」（含过期的）：祖先只用来定位 fid，
            // 沿途每一层在 dfs 里都会重新拉取，所以不会把旧内容带进来。
            while let Some(parent) = path.parent() {
                if let Some(c_files) = self.get(parent.to_str().unwrap()).await {
                    let file_name = path.file_name().and_then(|os_str| os_str.to_str());
                    let found = c_files
                        .files
                        .iter()
                        .find(|quark_file| Some(quark_file.file_name.as_str()) == file_name)
                        .cloned();
                    if found.is_none() {
                        debug!(key = %key, "cache: no file found for path: {}", path.to_str().unwrap());
                        path = parent;
                        continue;
                    }
                    dsf_root_file = found;
                    break;
                }

                path = parent;

                if path.to_str() == Some("/") {
                    break;
                }
            }
            if path.to_str() == Some("/") {
                self.dfs(QuarkFile::new_root(), key, "/").await;
            } else {
                match dsf_root_file {
                    Some(dsf_root_fil) => {
                        debug!(key = %key, "cache: found root file: {}", dsf_root_fil.file_name);
                        self.dfs(dsf_root_fil, key, path.to_str().unwrap()).await;
                    }
                    None => {
                        debug!(key = %key, "cache: no root file found for path: {}", path.to_str().unwrap());
                        return None;
                    }
                }
            }
        }
        self.get(key).await.map(|entry| entry.files.as_ref().clone())
    }

    async fn dfs(&self, file: QuarkFile, target_path: &str, dfs_path: &str) {
        if !file.dir {
            return;
        }
        let current_files = match self.fetch_dir(&file.fid, dfs_path).await {
            Fetch::Ok(files) => files,
            Fetch::Gone => {
                debug!(file_id = %file.fid, dfs_path = %dfs_path, "cache: directory not found while walking down");
                return;
            }
            Fetch::Failed => {
                debug!(file_id = %file.fid, dfs_path = %dfs_path, "cache: failed to list directory while walking down");
                return;
            }
        };

        self.insert(dfs_path.to_string(), file.fid.clone(), current_files.clone())
            .await;
        debug!("{} in cache", &dfs_path);
        if dfs_path == target_path {
            return;
        }
        for curr_f in current_files {
            let file_path = if dfs_path == "/" {
                format!("{}{}", dfs_path, curr_f.file_name)
            } else {
                format!("{}/{}", dfs_path, curr_f.file_name)
            };
            // 必须按路径段匹配："/abc" 不能命中 "/abcdef"。
            if target_path == file_path
                || target_path
                    .strip_prefix(&file_path)
                    .is_some_and(|rest| rest.starts_with('/'))
            {
                Box::pin(self.dfs(curr_f, target_path, &file_path)).await;
            }
        }
    }

    /// 拉取一个目录下的全部条目（分页）。
    async fn fetch_dir(&self, fid: &str, dfs_path: &str) -> Fetch {
        let mut current_files = Vec::<QuarkFile>::new();
        for page_no in 1..=MAX_PAGES {
            let (files, total) = match self.drive.get_files_by_pdir_fid(fid, page_no, ONE_PAGE).await {
                Ok((Some(files), total)) => (files, total),
                Ok((None, _)) => return Fetch::Gone,
                Err(e) => {
                    debug!(error = %e, file_id = fid, dfs_path = %dfs_path, page_no = page_no,
                                "Failed to get files from drive");
                    return Fetch::Failed;
                }
            };
            let mut files = files;
            // add dfs_path to each file
            for f in files.list.iter_mut() {
                f.parent_path = Some(dfs_path.to_string());
            }
            let size = files.list.len();
            current_files.extend(files.list);
            // guess: es limit is 10000
            if size < ONE_PAGE as usize || page_no >= total / ONE_PAGE + 1 {
                break;
            }
        }
        Fetch::Ok(current_files)
    }

    /// 任意状态的条目（可能过期）。只用于定位 fid，不直接对外返回内容。
    async fn get(&self, key: &str) -> Option<Entry> {
        debug!(key = %key, "cache: get");
        self.inner.get(key).await
    }

    /// 新鲜的条目：代次是最新的，且还在新鲜窗口内。
    async fn fresh(&self, key: &str) -> Option<Entry> {
        let entry = self.inner.get(key).await?;
        if entry.is_fresh(write_epoch(), Instant::now(), self.revalidate_after) {
            Some(entry)
        } else {
            None
        }
    }

    async fn insert(&self, key: String, fid: String, value: Vec<QuarkFile>) {
        debug!(key = %key, "cache: insert");
        self.inner
            .insert(
                key,
                Entry {
                    files: Arc::new(value),
                    fid,
                    fetched_at: Instant::now(),
                    epoch: write_epoch(),
                },
            )
            .await;
    }

    fn lock_for(&self, key: &str) -> Arc<AsyncMutex<()>> {
        self.inflight
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    /// 没有等待者时把锁条目收掉，免得 map 跟着访问过的目录数一起长。
    fn release_lock(&self, key: &str, lock: &Arc<AsyncMutex<()>>) {
        if Arc::strong_count(lock) == 1 {
            self.inflight.remove(key);
        }
    }

    /// 写操作后失效某个目录。统一在这里推进全局写入代次：
    /// 同一母账号的其它子账号运行时、以及本运行时的其它层目录都会在下次读到时重查。
    pub async fn invalidate(&self, path: &Path) {
        let key = path.to_string_lossy().into_owned();
        debug!(path = %path.display(), key = %key, "cache: invalidate");
        bump_write_epoch();
        self.inner.invalidate(&key).await;
    }

    pub async fn invalidate_parent(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            self.invalidate(parent).await;
        }
    }

    pub fn invalidate_all(&self) {
        debug!("cache: invalidate all");
        self.inner.invalidate_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(fid: &str, name: &str, size: u64, updated_at: u64) -> QuarkFile {
        QuarkFile {
            fid: fid.to_string(),
            file_name: name.to_string(),
            pdir_fid: "0".to_string(),
            size,
            format_type: String::new(),
            status: 1,
            created_at: updated_at,
            updated_at,
            dir: false,
            file: true,
            download_url: None,
            content_hash: None,
            parent_path: None,
        }
    }

    fn entry(epoch: u64, age: Duration) -> Entry {
        Entry {
            files: Arc::new(vec![]),
            fid: "0".to_string(),
            fetched_at: Instant::now() - age,
            epoch,
        }
    }

    #[test]
    fn test_fresh_within_window_and_epoch() {
        let window = Duration::from_secs(5);
        assert!(entry(3, Duration::from_secs(1)).is_fresh(3, Instant::now(), window));
        // 超出新鲜窗口
        assert!(!entry(3, Duration::from_secs(6)).is_fresh(3, Instant::now(), window));
        // 落后于写入代次
        assert!(!entry(2, Duration::from_secs(1)).is_fresh(3, Instant::now(), window));
        // 窗口为 0：只有同一瞬间算新鲜，实际上等于每次都重查
        assert!(!entry(3, Duration::from_secs(1)).is_fresh(3, Instant::now(), Duration::ZERO));
    }

    #[test]
    fn test_bump_write_epoch_is_monotonic_and_global() {
        let before = write_epoch();
        let after = bump_write_epoch();
        assert!(after > before);
        assert_eq!(write_epoch(), after);
    }

    #[test]
    fn test_listing_digest_tracks_content() {
        let a = vec![file("1", "a.txt", 10, 100)];
        let b = vec![file("1", "a.txt", 10, 100), file("2", "b.txt", 20, 200)];
        let renamed = vec![file("1", "a2.txt", 10, 100)];
        let resized = vec![file("1", "a.txt", 11, 100)];
        let touched = vec![file("1", "a.txt", 10, 101)];

        assert_eq!(listing_digest(&a), listing_digest(&a.clone()));
        // 目录里多一个文件 → 摘要必须变
        assert_ne!(listing_digest(&a), listing_digest(&b));
        assert_ne!(listing_digest(&a), listing_digest(&renamed));
        assert_ne!(listing_digest(&a), listing_digest(&resized));
        assert_ne!(listing_digest(&a), listing_digest(&touched));
        // 顺序不同也视为不同内容（列表顺序本身也是客户端看到的差异）
        let mut reversed = b.clone();
        reversed.reverse();
        assert_ne!(listing_digest(&b), listing_digest(&reversed));
    }
}
