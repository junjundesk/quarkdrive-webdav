use std::fmt::{Debug, Formatter};
use std::io::{SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use bytes::{Buf, Bytes, BytesMut};
use dashmap::DashMap;
use dav_server::{
    davpath::DavPath,
    fs::{
        DavDirEntry, DavFile, DavFileSystem, DavMetaData, FsError, FsFuture, FsResult, FsStream,
        OpenOptions, ReadDirMeta,
    },
};
use futures_util::future::{ready, FutureExt};
use tracing::{debug, error, info, trace, warn};
use crate::{
    cache::Cache,
    drive::{QuarkDrive, QuarkFile},
};

use md5::Context as Md5Context;
use sha1::Sha1;
use tokio::io::AsyncWriteExt;

use sha1::Digest;
use tokio::fs::File;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::drive::model::{Callback, UpAuthAndCommitRequest, UpPartMethodRequest};
use crate::drive::part_hash::{BLOCK_SIZE, PartHasher};
use tokio::io::AsyncReadExt;

mod visibility;
use visibility::wait_until_visible;

#[derive(Clone)]
pub struct QuarkDriveFileSystem {
    pub(crate) drive: QuarkDrive,
    pub(crate) dir_cache: Cache,
    /// 已拉回的分块，按 (fid, 块号) 共享。见 prefetch.rs——**必须在这一层**，
    /// 因为 dav-server 每个请求都新建一个 DavFile，挂在句柄上会随连接一起丢掉。
    pub(crate) chunk_cache: crate::prefetch::ChunkCache,
    uploading: Arc<DashMap<String, Vec<QuarkFile>>>,
    pub(crate) root: PathBuf,
    no_trash: bool,
    read_only: bool,
    upload_buffer_size: usize,
    skip_upload_same_size: bool,
    prefer_http_download: bool,
    upload_wait_timeout: u64,
    upload_mode: UploadMode,
    upload_concurrency: usize,
}

/// 上传路径的选择。
///
/// `Stream` = 边收边传：客户端的 body 还在发，分片就已经在往夸克 OSS 上传了，全程
/// 不碰本地磁盘。前提是知道总大小（dav-server 会把 `Content-Length` /
/// macOS 的 `X-Expected-Entity-Length` 填进 `OpenOptions::size`），否则自动退回
/// `Buffer`。
///
/// `Buffer` = 旧行为：全量写临时文件，flush 时再从磁盘读回来传。chunked 传输
/// （没有 Content-Length）的客户端只能走这条。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadMode {
    Stream,
    Buffer,
}

impl UploadMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "stream" | "streaming" => Some(UploadMode::Stream),
            "buffer" | "buffered" | "temp" => Some(UploadMode::Buffer),
            _ => None,
        }
    }
}

/// 单个分片的大小上下限。夸克会在 `up_pre` 的 metadata 里给一个 `part_size`，
/// 我们优先用它；给出的值离谱时就夹到这个区间里——OSS 允许客户端自己定分片大小
/// （除最后一片外每片 ≥ 100KB），所以夹一下不会破坏 multipart 契约。
const MIN_PART_SIZE: usize = 1024 * 1024;
const MAX_PART_SIZE: usize = 64 * 1024 * 1024;

/// 流式上传在途分片的内存硬上限。并发度会被压到 `MAX_INFLIGHT / part_size`，
/// 至少保留 1——小内存机器上不能因为一个 64MB 分片 × 8 并发就吃掉半个 G。
const MAX_INFLIGHT_BYTES: usize = 256 * 1024 * 1024;

/// 兼容已有部署：仅显式设置 2..8 或 max 时开启 OSS 并行协议。
const DEFAULT_PART_CONCURRENCY: usize = 1;
const MAX_PART_CONCURRENCY: usize = 8;

pub(crate) fn parse_upload_concurrency(value: &str) -> Result<usize, String> {
    if value.trim().eq_ignore_ascii_case("max") {
        return Ok(MAX_PART_CONCURRENCY);
    }
    value.trim().parse::<usize>()
        .map(|n| n.min(MAX_PART_CONCURRENCY))
        .map_err(|_| "并发数应为非负整数或 max".to_string())
}

/// 全局在途分片上传数上限（跨所有连接 / 所有文件）。
///
/// 多个客户端同时传文件时，每个连接自己都想开满并发。这个信号量是兜底：不管外面
/// 有多少个上传在跑，同时真正在打夸克 OSS 的 PUT 不超过这个数，免得把账号推进限流档。
fn upload_slots() -> &'static Semaphore {
    static SLOTS: OnceLock<Semaphore> = OnceLock::new();
    SLOTS.get_or_init(|| Semaphore::new(MAX_PART_CONCURRENCY * 2))
}

/// 由总大小 + 后端给的分片大小，算出实际用的 `(分片大小, 分片数)`。
///
/// 后端给的值离谱（0、或者大到能把内存吃光）时夹到 `[MIN_PART_SIZE, MAX_PART_SIZE]`。
/// OSS 允许客户端自定分片大小（除最后一片外每片 ≥ 100KB），所以夹取不破坏 multipart 契约。
fn plan_parts(total: u64, given: u64) -> (usize, u64) {
    let given = given as usize;
    let part_size = if given < MIN_PART_SIZE || given > MAX_PART_SIZE {
        let clamped = given.clamp(MIN_PART_SIZE, MAX_PART_SIZE);
        warn!(given, used = clamped, "part_size out of expected range, clamped");
        clamped
    } else {
        given
    };
    // 非尾片对齐到 SHA-1 块，下一片的 OSS 上下文才没有未处理的残余字节。
    let part_size = part_size.next_multiple_of(BLOCK_SIZE);
    // 0 字节文件也要传一个空分片，否则 commit 阶段没有 Part 可引用
    let part_count = if total == 0 {
        1
    } else {
        total.div_ceil(part_size as u64)
    };
    (part_size, part_count)
}

/// 显式设置并发度，再按在途分片的内存上界限制。
fn plan_concurrency(configured: usize, part_size: usize) -> usize {
    let mut concurrency = if configured > 0 {
        configured
    } else {
        DEFAULT_PART_CONCURRENCY
    };
    concurrency = concurrency.clamp(1, MAX_PART_CONCURRENCY);
    if part_size > 0 {
        let by_mem = (MAX_INFLIGHT_BYTES / part_size).max(1);
        if concurrency > by_mem {
            warn!(concurrency, by_mem, part_size, "upload concurrency limited by memory budget");
            concurrency = by_mem;
        }
    }
    concurrency
}

impl QuarkDriveFileSystem {
    #[allow(clippy::too_many_arguments)]
    pub fn new(drive: QuarkDrive, root: String, cache_size: u64, cache_ttl: u64) -> Result<Self> {
        let dir_cache = Cache::new(cache_size, cache_ttl, drive.clone());
        debug!("dir cache initialized");
        let root = if root.starts_with('/') {
            PathBuf::from(root)
        } else {
            Path::new("/").join(root)
        };
        Ok(Self {
            drive,
            dir_cache,
            chunk_cache: crate::prefetch::new_chunk_cache(crate::prefetch::DEFAULT_CACHE_BYTES),
            uploading: Arc::new(DashMap::new()),
            root,
            no_trash: false,
            read_only: false,
            upload_buffer_size: 16 * 1024 * 1024,
            skip_upload_same_size: false,
            prefer_http_download: false,
            upload_wait_timeout: 280,
            upload_mode: UploadMode::Stream,
            upload_concurrency: 0,
        })
    }

    /// 分块预取缓存的上限（字节）。0 = 关掉缓存（每个窗口各拉各的）。
    ///
    /// 和其它选项一样做成 setter 而不是 `new` 的参数：`new` 的签名是这个库的
    /// 公开面，为一个可选项去动它，所有调用方都得跟着改。
    pub fn set_chunk_cache_bytes(&mut self, bytes: u64) -> &mut Self {
        self.chunk_cache = crate::prefetch::new_chunk_cache(bytes);
        self
    }

    pub fn set_read_only(&mut self, read_only: bool) -> &mut Self {
        self.read_only = read_only;
        self
    }

    pub fn set_no_trash(&mut self, no_trash: bool) -> &mut Self {
        self.no_trash = no_trash;
        self
    }

    pub fn set_upload_buffer_size(&mut self, upload_buffer_size: usize) -> &mut Self {
        self.upload_buffer_size = upload_buffer_size;
        self
    }

    pub fn set_skip_upload_same_size(&mut self, skip_upload_same_size: bool) -> &mut Self {
        self.skip_upload_same_size = skip_upload_same_size;
        self
    }

    pub fn set_prefer_http_download(&mut self, prefer_http_download: bool) -> &mut Self {
        self.prefer_http_download = prefer_http_download;
        self
    }

    pub fn set_upload_wait_timeout(&mut self, upload_wait_timeout: u64) -> &mut Self {
        self.upload_wait_timeout = upload_wait_timeout;
        self
    }

    pub fn set_upload_mode(&mut self, mode: UploadMode) -> &mut Self {
        self.upload_mode = mode;
        self
    }

    /// 0 或 1 保持串行，2..8 启用并行上传协议。
    pub fn set_upload_concurrency(&mut self, concurrency: usize) -> &mut Self {
        self.upload_concurrency = concurrency;
        self
    }

    /// 目录列表的新鲜窗口（秒）。0 = 每次读都向夸克重查。
    ///
    /// 见 cache.rs：外部（夸克 App / 网页 / 其它子账号）新增的文件不会经过本进程，
    /// 只能靠读到时重查这一层目录来发现。
    pub fn set_dir_revalidate_secs(&mut self, secs: u64) -> &mut Self {
        self.dir_cache.set_revalidate_secs(secs);
        self
    }
    fn list_uploading_files(&self, parent_file_path: &str) -> Vec<QuarkFile> {
        self.uploading
            .get(parent_file_path)
            .map(|val_ref| val_ref.value().clone())
            .unwrap_or_default()
    }

    fn remove_uploading_file(&self, parent_file_path: &str, file_name: &str) {
        if let Some(mut files) = self.uploading.get_mut(parent_file_path) {
            if let Some(index) = files.iter().position(|x| x.file_name == file_name) {
                files.swap_remove(index);
            }
        }
    }

    async fn find_in_cache(&self, path: &Path) -> Result<Option<QuarkFile>, FsError> {
        if let Some(parent) = path.parent() {
            let parent_str = parent.to_string_lossy();
            let file_name = path
                .file_name()
                .ok_or(FsError::NotFound)?
                .to_string_lossy()
                .into_owned();
            let file = self.dir_cache.get_or_insert(&parent_str).await.and_then(|files| {
                for file in &files {
                    if file.file_name == file_name {
                        return Some(file.clone());
                    }
                }
                None
            });
            Ok(file)
        } else {
            let root = QuarkFile::new_root();
            Ok(Some(root))
        }
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    pub(crate) async fn get_file(&self, path: PathBuf) -> Result<Option<QuarkFile>, FsError> {
        let file = self.find_in_cache(&path).await?;
        if let Some(file) = file {
            trace!(path = %path.display(), file_id = %file.fid, "file found in cache");
            Ok(Some(file))
        } else {
            // find in drive
            Ok(None)
        }
    }


    pub(crate) async fn get_file_md5_for_path(&self, path: &Path) -> Option<String> {
        let file = self.get_file(path.to_path_buf()).await.ok()??;
        if file.fid.is_empty() {
            return None;
        }
        // Try cached md5 first (populated by get_download_urls during file serving)
        if let Some(md5) = self.drive.get_cached_md5(&file.fid) {
            return Some(md5);
        }
        // Fall back to API call
        self.drive.get_file_md5(&file.fid).await.ok()?
    }

    fn normalize_dav_path(&self, dav_path: &DavPath) -> PathBuf {
        let path = dav_path.as_pathbuf();
        if self.root.parent().is_none() || path.starts_with(&self.root) {
            return path;
        }
        let rel_path = dav_path.as_rel_ospath();
        if rel_path == Path::new("") {
            return self.root.clone();
        }
        self.root.join(rel_path)
    }
}

impl QuarkDriveFileSystem {
    /// 同账号云端秒复制（文件或目录），走夸克 `/file/copy` 接口，不经过本地下载/上传。
    /// `from` / `to` 均为网盘内绝对路径（已包含该用户的 root）。
    /// 返回 true 表示目标原本已存在并被覆盖（调用方据此返回 204 / 201）。
    pub(crate) async fn instant_copy(
        &self,
        from: &Path,
        to: &Path,
        overwrite: bool,
    ) -> Result<bool, FsError> {
        if self.read_only {
            return Err(FsError::Forbidden);
        }
        let src = self
            .get_file(from.to_path_buf())
            .await?
            .ok_or(FsError::NotFound)?;
        let to_parent = to.parent().ok_or(FsError::Forbidden)?;
        let dest_parent = self
            .get_file(to_parent.to_path_buf())
            .await?
            .ok_or(FsError::NotFound)?;
        if !dest_parent.dir {
            return Err(FsError::Forbidden);
        }
        let dest_name = to
            .file_name()
            .ok_or(FsError::Forbidden)?
            .to_string_lossy()
            .into_owned();

        let existing = self.get_file(to.to_path_buf()).await?;
        let overwritten = existing.is_some();
        if let Some(ex) = existing {
            if !overwrite {
                return Err(FsError::Exists);
            }
            debug!(path = %to.display(), fid = %ex.fid, "instant_copy: removing existing destination");
            self.drive
                .remove_file(&ex.fid, !self.no_trash)
                .await
                .map_err(|err| {
                    error!(path = %to.display(), error = %err, "instant_copy: remove destination failed");
                    FsError::GeneralFailure
                })?;
            self.dir_cache.invalidate(to_parent).await;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }

        debug!(from = %from.display(), to = %to.display(), src_fid = %src.fid, "instant_copy: server side copy");
        let task_id = self
            .drive
            .copy_file(&src.fid, &dest_parent.fid)
            .await
            .map_err(|err| {
                error!(from = %from.display(), to = %to.display(), error = %err, "instant_copy: copy api failed");
                FsError::GeneralFailure
            })?;
        self.drive
            .wait_task(&task_id, std::time::Duration::from_secs(60))
            .await
            .map_err(|err| {
                error!(from = %from.display(), to = %to.display(), task = %task_id, error = %err, "instant_copy: wait task failed");
                FsError::GeneralFailure
            })?;

        // 目标文件名和源文件名不同 → 复制后重命名
        // 注意：云端复制出来的文件先保持源文件名，需要先按源名找到它再改名
        if dest_name != src.file_name {
            let copied_path = to_parent.join(&src.file_name);
            let mut new_fid: Option<String> = None;
            for _ in 0..10 {
                self.dir_cache.invalidate(to_parent).await;
                if let Some(f) = self.get_file(copied_path.clone()).await? {
                    new_fid = Some(f.fid);
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            match new_fid {
                Some(fid) => {
                    self.drive
                        .rename_file(&fid, &dest_name)
                        .await
                        .map_err(|err| {
                            error!(to = %to.display(), error = %err, "instant_copy: rename after copy failed");
                            FsError::GeneralFailure
                        })?;
                }
                None => {
                    error!(to = %to.display(), "instant_copy: copied file not found in destination");
                    return Err(FsError::GeneralFailure);
                }
            }
        }

        // 让目录缓存尽快看到新内容
        self.dir_cache.invalidate(to_parent).await;
        self.dir_cache.invalidate(to).await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        self.dir_cache.invalidate(to_parent).await;
        Ok(overwritten)
    }
}

/// 目录的元数据：ETag 取目录内容的摘要，而不是夸克给目录自身的 `updated_at`。
///
/// 夸克在目录里增删文件时不改目录的 `updated_at`，而 dav-server 默认的 `etag()` 正是
/// 拿 `modified()` 算的，于是目录 ETag 恒定不变。见 `metadata()` 里的说明。
#[derive(Debug, Clone)]
struct DirMeta {
    inner: QuarkFile,
    etag: String,
}

impl DavMetaData for DirMeta {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn modified(&self) -> FsResult<SystemTime> {
        self.inner.modified()
    }

    fn is_dir(&self) -> bool {
        true
    }

    fn created(&self) -> FsResult<SystemTime> {
        self.inner.created()
    }

    fn etag(&self) -> Option<String> {
        Some(self.etag.clone())
    }
}

impl DavFileSystem for QuarkDriveFileSystem {
    fn open<'a>(
        &'a self,
        dav_path: &'a DavPath,
        options: OpenOptions,
    ) -> FsFuture<'a, Box<dyn DavFile>> {
        let path = self.normalize_dav_path(dav_path);
        let mode = if options.write { "write" } else { "read" };
        debug!(path = %path.display(), mode = %mode, "fs: open");
        async move {
            if options.append {
                // Can't support open in write-append mode
                error!(path = %path.display(), "unsupported write-append mode");
                return Err(FsError::NotImplemented);
            }
            let parent_path = path.parent().ok_or(FsError::NotFound)?;
            let parent_file = self
                .get_file(parent_path.to_path_buf())
                .await?
                .ok_or(FsError::NotFound)?;
            let sha1 = options.checksum.and_then(|c| {
                if let Some((algo, hash)) = c.split_once(':') {
                    if algo.eq_ignore_ascii_case("sha1") {
                        Some(hash.to_string())
                    } else {
                        None
                    }
                } else {
                    None
                }
            });

            // 边收边传的两个前提，dav-server 都已经给我们了：
            //   * `size` —— handle_put 会把 Content-Length（或 macOS 的
            //     X-Expected-Entity-Length）填进来，`up_pre` 要这个值才能开分片任务；
            //   * `truncate` —— 只有整文件覆盖写才成立。带 Content-Range 的 PUT / PATCH
            //     会先 seek 到中间再写，流式从头传会把文件写坏。
            // 缺任何一个都退回“落盘再传”。
            let declared_size = options.size;
            let allow_stream = options.write && options.truncate && !options.append;

            #[cfg(feature = "local_upload_hash")]
            if options.write && path.is_file() && sha1.is_none() {
                if let Ok((_, sha1_val)) = calc_md5_sha1(&path) {
                    sha1 = Some(sha1_val);
                }
            }
            let mut dav_file = if let Some(file) = self.get_file(path.clone()).await? {
                if options.write && options.create_new {
                    return Err(FsError::Exists);
                }
                if options.write && self.read_only {
                    return Err(FsError::Forbidden);
                }
                QuarkDavFile::new(
                    self.clone(),
                    file,
                    parent_file.fid,
                    parent_path.to_path_buf(),
                    // Always start at 0: consume_buf() accumulates the actual bytes written
                    0u64,
                    declared_size,
                    allow_stream,
                    false,
                )
            } else if options.write && (options.create || options.create_new) {
                if self.read_only {
                    return Err(FsError::Forbidden);
                }

                let size = options.size;
                let name = dav_path
                    .file_name()
                    .ok_or(FsError::GeneralFailure)?
                    .to_string();

                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis();

                let file = QuarkFile {
                    fid: "".to_string(),
                    file_name: name,
                    pdir_fid: parent_file.fid.clone(),
                    size: size.unwrap_or(0),
                    format_type: "application/octet-stream".to_string(),
                    status: 1,
                    dir: false,
                    file: true,
                    content_hash: sha1.clone(),
                    created_at: now as u64,
                    updated_at: now as u64,
                    download_url: None,
                    parent_path: Some(parent_path.to_string_lossy().into_owned()),
                };

                let mut uploading = self.uploading.entry(parent_path.to_str().unwrap().to_string()).or_default();
                uploading.push(file.clone());
                QuarkDavFile::new(
                    self.clone(),
                    file,
                    parent_file.fid,
                    parent_path.to_path_buf(),
                   // size.unwrap_or(0),
                    // 累加值从 0 开始：落盘模式下实际写了多少就是多少
                    0u64,
                    declared_size,
                    allow_stream,
                    true,
                )
            } else {
                return Err(FsError::NotFound);
            };
            dav_file.http_download = self.prefer_http_download;
            Ok(Box::new(dav_file) as Box<dyn DavFile>)
        }
            .boxed()
    }

    fn read_dir<'a>(
        &'a self,
        path: &'a DavPath,
        _meta: ReadDirMeta,
    ) -> FsFuture<'a, FsStream<Box<dyn DavDirEntry>>> {
        let path = self.normalize_dav_path(path);
        debug!(path = %path.display(), "fs: read_dir");
        async move {
            let files = self.dir_cache.get_or_insert(&path.to_string_lossy())
                .await
                .ok_or(FsError::NotFound)
                .and_then(|files| {
                    Ok(files)
                })?;

            // 创建包含结果的向量
            let mut v: Vec<Result<Box<dyn DavDirEntry>, FsError>> = Vec::with_capacity(files.len());

            // 将每个文件转换为 trait 对象
            for file in files {
                v.push(Ok(Box::new(file))); // 现在类型匹配了
            }

            // 创建流并装箱
            let stream = futures_util::stream::iter(v);
            Ok(Box::pin(stream) as FsStream<Box<dyn DavDirEntry>>)
        }
            .boxed()
    }

    fn metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        let mut path = self.normalize_dav_path(path);
        if path.as_path().to_str() == Some("0") {
            // root path
            debug!("fs: metadata for root");
            path = PathBuf::from("/");
        }
        debug!(path = %path.display(), "fs: metadata");
        async move {
            let file = if path == self.root {
                debug!("fs: metadata for root");
                Some(QuarkFile::new_root())
            } else {
                // if not found in cache, get from uploading files: self.fs.uploading
                let mut file = self.get_file(path.clone()).await.unwrap_or_else(|_| Option::None);
                if file.is_none() {
                    let parent_path = path.parent().ok_or(FsError::NotFound)?;
                    // 其他文件的在途占位不能让本次 PUT 误判为覆盖写（204 / 412）。
                    let name = path.file_name().ok_or(FsError::NotFound)?.to_string_lossy();
                    file = self.list_uploading_files(parent_path.to_str().unwrap())
                        .into_iter().find(|entry| entry.file_name == name);

                };
                file
            };

            let file = file.ok_or(FsError::NotFound)?;

            // 目录的 ETag 必须跟着内容变。夸克给目录的 updated_at 只反映目录自身，
            // 里面增删文件不会动它；dav-server 默认拿 modified() 算 ETag，于是目录 ETag
            // 恒定不变，拿 ETag 当缓存键的客户端刷新多少次都判定「没变化」。
            if file.dir {
                if let Some(files) = self.dir_cache.get_or_insert(&path.to_string_lossy()).await {
                    return Ok(Box::new(DirMeta {
                        etag: crate::cache::listing_digest(&files),
                        inner: file,
                    }) as Box<dyn DavMetaData>);
                }
            }

            Ok(Box::new(file) as Box<dyn DavMetaData>)
        }
            .boxed()
    }
    fn have_props<'a>(
        &'a self,
        _path: &'a DavPath,
    ) -> std::pin::Pin<Box<dyn futures_util::Future<Output = bool> + Send + 'a>> {
        Box::pin(ready(true))
    }

    fn get_prop(&self, dav_path: &DavPath, prop: dav_server::fs::DavProp) -> FsFuture<Vec<u8>> {
        let path = self.normalize_dav_path(dav_path);
        let prop_name = match prop.prefix.as_ref() {
            Some(prefix) => format!("{}:{}", prefix, prop.name),
            None => prop.name.to_string(),
        };
        debug!(path = %path.display(), prop = %prop_name, "fs: get_prop");
        async move {
            if prop.namespace.as_deref() == Some("http://owncloud.org/ns")
                && prop.name == "checksums"
            {
                let file = self.get_file(path).await?.ok_or(FsError::NotFound)?;
                if let Some(sha1) = file.content_hash {
                    let xml = format!(
                        r#"<?xml version="1.0"?>
                        <oc:checksums xmlns:d="DAV:" xmlns:nc="http://nextcloud.org/ns" xmlns:oc="http://owncloud.org/ns">
                            <oc:checksum>sha1:{}</oc:checksum>
                        </oc:checksums>
                    "#,
                        sha1
                    );
                    return Ok(xml.into_bytes());
                }
            }
            Err(FsError::NotImplemented)
        }
            .boxed()
    }

    fn get_quota(&self) -> FsFuture<(u64, Option<u64>)> {
        debug!("fs: get_quota");
        async move {
            let (used, total) = self.drive.get_quota().await.map_err(|err| {
                error!(error = %err, "get quota failed");
                FsError::GeneralFailure
            })?;
            Ok((used, Some(total)))
        }
            .boxed()
    }

    fn create_dir<'a>(&'a self, dav_path: &'a DavPath) -> FsFuture<'a, ()> {
        let path = self.normalize_dav_path(dav_path);
        debug!(path = %path.display(), "fs: create_dir");
        async move {
            if self.read_only {
                return Err(FsError::Forbidden);
            }
            let parent_path = path.parent().ok_or(FsError::NotFound)?;
            let parent_file = self
                .get_file(parent_path.to_path_buf())
                .await?
                .ok_or(FsError::NotFound)?;
            if !parent_file.dir {
                return Err(FsError::Forbidden);
            }
            // check if the folder already exists
            if self.get_file(path.clone()).await?.is_some() {
                return Err(FsError::Exists);
            }
            if let Some(name) = path.file_name() {
                self.dir_cache.invalidate(parent_path).await;
                let name = name.to_string_lossy().into_owned();
                self.drive
                    .create_folder(&parent_file.fid, &name)
                    .await
                    .map_err(|err| {
                        error!(path = %path.display(), error = %err, "create folder failed");
                        FsError::GeneralFailure
                    })?;
                // sleep 1s for quark server to update cache
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                self.dir_cache.invalidate(&path).await;
                self.dir_cache.invalidate_parent(&path).await;
                Ok(())
            } else {
                Err(FsError::Forbidden)
            }
        }
            .boxed()
    }


    fn remove_dir<'a>(&'a self, dav_path: &'a DavPath) -> FsFuture<'a, ()> {
        let path = self.normalize_dav_path(dav_path);
        debug!(path = %path.display(), "fs: remove_dir");
        async move {
            if self.read_only {
                return Err(FsError::Forbidden);
            }

            let file = self
                .get_file(path.clone())
                .await?
                .ok_or(FsError::NotFound)?;
            if !file.dir {
                return Err(FsError::Forbidden);
            }
            self.drive
                .remove_file(&file.fid, !self.no_trash)
                .await
                .map_err(|err| {
                    error!(path = %path.display(), error = %err, "remove directory failed");
                    FsError::GeneralFailure
                })?;
            // sleep 1s for quark server to update cache
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            self.dir_cache.invalidate(&path).await;
            self.dir_cache.invalidate_parent(&path).await;
            Ok(())
        }
            .boxed()
    }

    fn remove_file<'a>(&'a self, dav_path: &'a DavPath) -> FsFuture<'a, ()> {
        let path = self.normalize_dav_path(dav_path);
        debug!(path = %path.display(), "fs: remove_file");
        async move {
            if self.read_only {
                return Err(FsError::Forbidden);
            }

            let file = self
                .get_file(path.clone())
                .await?
                .ok_or(FsError::NotFound)?;
            if !file.file {
                return Err(FsError::Forbidden);
            }
            self.drive
                .remove_file(&file.fid, !self.no_trash)
                .await
                .map_err(|err| {
                    error!(path = %path.display(), error = %err, "remove file failed");
                    FsError::GeneralFailure
                })?;
            // sleep 1s for quark server to update cache
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            self.dir_cache.invalidate_parent(&path).await;
            Ok(())
        }
            .boxed()
    }

    fn copy<'a>(&'a self, from_dav: &'a DavPath, to_dav: &'a DavPath) -> FsFuture<'a, ()> {
        let from = self.normalize_dav_path(from_dav);
        let to = self.normalize_dav_path(to_dav);
        async move {
            // 云端秒复制（夸克 /file/copy 接口）
            self.instant_copy(&from, &to, true).await?;
            Ok(())
        }.boxed()
    }

    fn rename<'a>(&'a self, from_dav: &'a DavPath, to_dav: &'a DavPath) -> FsFuture<'a, ()> {
        let from = self.normalize_dav_path(from_dav);
        let to = self.normalize_dav_path(to_dav);
        debug!(from = %from.display(), to = %to.display(), "fs: rename");
        async move {
            if self.read_only {
                return Err(FsError::Forbidden);
            }

            let is_dir;
            if from.parent() == to.parent() {
                // rename
                if let Some(name) = to.file_name() {
                    let file = self
                        .get_file(from.clone())
                        .await?
                        .ok_or(FsError::NotFound)?;
                    is_dir = file.dir;
                    let name = name.to_string_lossy().into_owned();
                    self.drive
                        .rename_file(&file.fid, &name)
                        .await
                        .map_err(|err| {
                            error!(from = %from.display(), to = %to.display(), error = %err, "rename file failed");
                            FsError::GeneralFailure
                        })?;
                    // sleep 1s for quark server to update cache
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    self.dir_cache.invalidate_parent(&from).await;
                } else {
                    return Err(FsError::Forbidden);
                }
            } else {
                // move
                let file = self
                    .get_file(from.clone())
                    .await?
                    .ok_or(FsError::NotFound)?;
                is_dir = file.dir;
                let to_parent_file = self
                    .get_file(to.parent().unwrap().to_path_buf())
                    .await?
                    .ok_or(FsError::NotFound)?;
                let new_name = to_dav.file_name();
                self.drive
                    .move_file(&file.fid, &to_parent_file.fid)
                    // then rename ...
                    .await
                    .map_err(|err| {
                        error!(from = %from.display(), to = %to.display(), error = %err, "move file failed");
                        FsError::GeneralFailure
                    })?;
                if let Some(to_name) = new_name {
                    if let Some(from_name) = from_dav.file_name(){
                        if from_name != to_name {
                            self.drive.rename_file(&file.fid, to_name)
                                .await
                                .map_err(|err| {
                                    error!(from = %from.display(), to = %to.display(), error = %err, "rename file after move failed");
                                    FsError::GeneralFailure
                                })?;
                        }
                    }
                }
                // sleep 1s for quark server to update cache
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                self.dir_cache.invalidate_parent(&from).await;
                self.dir_cache.invalidate_parent(&to).await;

            }


            // sleep 1s for quark server to update cache
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            if is_dir {
                self.dir_cache.invalidate(&from).await;
            }
            self.dir_cache.invalidate_parent(&from).await;
            self.dir_cache.invalidate_parent(&to).await;
            Ok(())
        }
            .boxed()
    }

}

#[derive(Debug, Clone)]
struct UploadState {
    size: u64,
    chunk_count: u64,
    chunk_size: u64,
    upload_id: String,
    upload_url: String,
    task_id: String,
    temp_file_path: String,
    is_finished: bool,
    bucket: String,
    obj_key: String,
    mime_type: String,
    auth_info: String,
    callback: Option<Callback>,
    is_uploading: bool,
    flush_count: u32,

}

impl Default for UploadState {
    fn default() -> Self {
        Self {
            size: 0,
            chunk_count: 0,
            chunk_size: 0,
            upload_id: String::new(),
            upload_url: "".to_string(),
            task_id: "".to_string(),
            temp_file_path: "".to_string(),
            is_finished: false,
            bucket: "".to_string(),
            obj_key: "".to_string(),
            mime_type: "application/octet-stream".to_string(),
            auth_info: "".to_string(),
            callback: None,
            is_uploading: false,
            flush_count: 0,
        }
    }
}

// ---------------------------------------------------------------------------
// 边收边传（流式上传）
//
// ## 为什么
//
// 原来的路径是「客户端发完 → 全量落盘 → 从磁盘读回来 → 逐片串行传夸克」。两个问题：
//
//   1. 数据过两次（网络 → 磁盘 → 网络），而且两条链路**不重叠**：总耗时是
//      T(客户端发) + T(夸克收)，不是 max()。
//   2. 分片串行。夸克是按**连接**限速的——下载侧实测单流 ~10 Mbps、4 并发 303 Mbps
//      （见 prefetch.rs 文件头）。上传走同一条 OSS 通道，串行 PUT 正好落在被惩罚那一档。
//
// ## 形状
//
// `up_pre` 只依赖「文件名 + 总大小 + 父目录」，总大小从 `Content-Length` 就能拿到，
// 所以**第一个字节到达之前**就能开出分片任务。之后每攒满一个 `part_size` 就扔给
// 后台任务，攒的同时下一片继续攒——客户端还在发，夸克已经在收。
//
// ## 两个必须遵守的约束
//
//   * **背压**。分片槽位（`Semaphore`）在 `dispatch` 里 await：夸克收得比客户端发得
//     慢时，`write_buf` 就不返回，dav-server 自然停止读 body。内存上界 =
//     并发数 × part_size，而不是整个文件。
//   * **旧文件最后删**。覆盖写时旧文件在**所有分片都落到 OSS 之后**才删。客户端中途
//     断线 = 旧文件完好，而不是两头空。
// ---------------------------------------------------------------------------

/// 单个分片任务的结果。
enum PartOutcome {
    Etag(String),
    /// 后端在某个分片上就返回了 "finish"（旧代码里的特殊分支）：整体提前完成，不用 commit。
    Finished,
}

/// 只统计同一文件正在进行的 OSS PUT，不包含等待槽位、取签名的任务。
#[derive(Default)]
struct PartStats {
    active: AtomicUsize,
    peak: AtomicUsize,
}

/// 分片上传需要的、可以跨任务克隆的上下文。
#[derive(Clone, Default)]
struct PartContext {
    stats: Arc<PartStats>,
    auth_info: String,
    task_id: String,
    upload_id: String,
    upload_url: String,
    bucket: String,
    obj_key: String,
    mime_type: String,
}

/// 一个分片要试几次（含重新换签名）。
const PART_TASK_ATTEMPTS: u32 = 3;

/// 传一个分片：先找夸克换一个 OSS 签名，再 PUT。
///
/// auth + PUT **一起**重试：签名绑定了 `x-oss-date`，拿旧签名重试 PUT 没意义。
async fn upload_one_part(
    drive: &QuarkDrive,
    ctx: &PartContext,
    part_number: u32,
    bytes: Bytes,
    hash_ctx: Option<String>,
) -> Result<PartOutcome, anyhow::Error> {
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..PART_TASK_ATTEMPTS {
        if attempt > 0 {
            let backoff = std::time::Duration::from_millis(500 * (1u64 << attempt));
            warn!(part_number, attempt, "part upload retry after {:?}", backoff);
            tokio::time::sleep(backoff).await;
        }

        let utc_time = chrono::Utc::now()
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let auth_meta = drive
            .up_part_auth_meta(
                &ctx.mime_type,
                &utc_time,
                &ctx.bucket,
                &ctx.obj_key,
                part_number,
                &ctx.upload_id,
                hash_ctx.as_deref(),
            )
            .await?;
        let auth_res = drive.auth(&ctx.auth_info, &auth_meta, &ctx.task_id).await?;

        let active = ctx.stats.active.fetch_add(1, Ordering::Relaxed) + 1;
        ctx.stats.peak.fetch_max(active, Ordering::Relaxed);
        let res = drive
            .up_part(UpPartMethodRequest {
                auth_key: auth_res.data.auth_key,
                hash_ctx: hash_ctx.clone(),
                mime_type: ctx.mime_type.clone(),
                utc_time,
                bucket: ctx.bucket.clone(),
                upload_url: ctx.upload_url.clone(),
                obj_key: ctx.obj_key.clone(),
                part_number,
                upload_id: ctx.upload_id.clone(),
                part_bytes: bytes.clone(),
            })
            .await;
        ctx.stats.active.fetch_sub(1, Ordering::Relaxed);

        match res {
            Ok(Some(etag)) if etag == "finish" => return Ok(PartOutcome::Finished),
            Ok(Some(etag)) => return Ok(PartOutcome::Etag(etag)),
            // 204 拿不到 ETag，commit 时没法引用这一片，只能当失败重试
            Ok(None) => {
                last_err = Some(anyhow::anyhow!(
                    "part {} returned 204 without Etag",
                    part_number
                ));
            }
            Err(err) => {
                debug!(part_number, error = %err, "part upload attempt failed");
                last_err = Some(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("part {} upload failed", part_number)))
}

/// 一次流式上传的全部状态。
struct StreamUpload {
    ctx: PartContext,
    hasher: PartHasher,
    parallel: bool,
    callback: Callback,
    part_size: usize,
    /// `Content-Length` 给出的总大小。
    total: u64,
    received: u64,
    next_part: u32,
    part_buf: BytesMut,
    etags: Vec<Option<String>>,
    inflight: JoinSet<(u32, Result<PartOutcome, String>)>,
    /// 本次上传的分片并发槽位。`dispatch` 里 await 它——这就是背压。
    slots: Arc<Semaphore>,
    /// 覆盖写时的旧文件。**所有分片都安全落到 OSS 之后**才删。
    old_fid: Option<String>,
    /// 只收不传：`up_pre` 就秒传了，或 `--skip-upload-same-size` 生效。
    /// body 仍然必须读完，否则 dav-server 会判 premature EOF 回 400。
    discard: bool,
    /// `up_pre` 阶段就秒传了，不需要再 commit。
    instant: bool,
    /// 某个分片返回了 "finish"，整体提前完成。
    early_finish: bool,
}

impl StreamUpload {
    /// 一个「只收不传」的占位状态。`ctx` 带着 task_id / obj_key，收尾时还要用它们
    /// 调一次 `finish` 把任务关掉。
    fn discarding(
        total: u64,
        old_fid: Option<String>,
        instant: bool,
        ctx: PartContext,
    ) -> Self {
        Self {
            ctx,
            hasher: PartHasher::default(),
            parallel: false,
            callback: Callback {
                callback_url: String::new(),
                callback_body: String::new(),
            },
            part_size: usize::MAX,
            total,
            received: 0,
            next_part: 1,
            part_buf: BytesMut::new(),
            etags: Vec::new(),
            inflight: JoinSet::new(),
            slots: Arc::new(Semaphore::new(1)),
            old_fid,
            discard: true,
            instant,
            early_finish: false,
        }
    }

    /// 发一个分片。**槽位满了就在这里 await**，从而把背压传回客户端。
    async fn dispatch(&mut self, drive: &QuarkDrive, bytes: Bytes) -> Result<(), FsError> {
        let permit = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| FsError::GeneralFailure)?;
        self.reap()?;
        let part_number = self.next_part;
        self.next_part += 1;
        // 在有序生产端按 OSS 分片而非 HTTP frame 计算。重试复用快照，不重复更新哈希。
        let hash_ctx = self.hasher.push(&bytes, self.parallel);

        let ctx = self.ctx.clone();
        let drive = drive.clone();
        self.inflight.spawn(async move {
            // 全局槽位：跨连接 / 跨文件限流，免得多个客户端同时传时把账号打进限流档
            let _global = upload_slots().acquire().await.ok();
            // 本次上传的槽位：任务结束才归还
            let _permit = permit;
            let res = upload_one_part(&drive, &ctx, part_number, bytes, hash_ctx)
                .await
                .map_err(|e| e.to_string());
            (part_number, res)
        });
        Ok(())
    }

    /// 收已经跑完的分片任务（不等待）。
    fn reap(&mut self) -> Result<(), FsError> {
        while let Some(joined) = self.inflight.try_join_next() {
            self.record(joined)?;
        }
        Ok(())
    }

    /// 等所有在途分片结束。
    async fn drain(&mut self) -> Result<(), FsError> {
        while let Some(joined) = self.inflight.join_next().await {
            self.record(joined)?;
        }
        Ok(())
    }

    fn record(
        &mut self,
        joined: Result<(u32, Result<PartOutcome, String>), tokio::task::JoinError>,
    ) -> Result<(), FsError> {
        record_part(&mut self.etags, &mut self.early_finish, joined)
    }
}

/// 记下一个分片任务的结果。流式和落盘两条路径共用。
fn record_part(
    etags: &mut [Option<String>],
    early_finish: &mut bool,
    joined: Result<(u32, Result<PartOutcome, String>), tokio::task::JoinError>,
) -> Result<(), FsError> {
    let (part_number, res) = joined.map_err(|err| {
        error!(error = %err, "part task panicked or was cancelled");
        FsError::GeneralFailure
    })?;
    match res {
        Ok(PartOutcome::Etag(etag)) => {
            let idx = (part_number - 1) as usize;
            if idx >= etags.len() {
                error!(part_number, parts = etags.len(), "part number out of range");
                return Err(FsError::GeneralFailure);
            }
            etags[idx] = Some(etag);
        }
        Ok(PartOutcome::Finished) => {
            info!(part_number, "backend finished upload early");
            *early_finish = true;
        }
        Err(err) => {
            error!(part_number, error = %err, "part upload failed");
            return Err(FsError::GeneralFailure);
        }
    }
    Ok(())
}

/// 上传结束后的收尾：删临时文件、删占位、失效目录缓存。
/// 可见性检查不写入缓存。立即失效一次，后台 2 秒后再失效一次，避免留存旧列表。
async fn finish_upload_cleanup(
    fs: QuarkDriveFileSystem,
    parent_path: String,
    file_name: String,
    parent_dir: PathBuf,
    temp_path: Option<String>,
) {
    if let Some(temp_path) = temp_path {
        if tokio::fs::metadata(&temp_path).await.is_ok() {
            if let Err(err) = tokio::fs::remove_file(&temp_path).await {
                error!(path = %temp_path, error = %err, "remove temp file failed");
            }
        }
    }
    fs.remove_uploading_file(&parent_path, &file_name);
    fs.dir_cache.invalidate(parent_dir.as_path()).await;

    let dir = parent_dir.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        fs.dir_cache.invalidate(dir.as_path()).await;
    });
}

/// 本次 PUT 实际走的那条路。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveMode {
    /// 还没写过任何字节。
    Undecided,
    Stream,
    Buffer,
}

/// 落盘模式的临时文件路径。
///
/// 文件名来自客户端 / 网盘 API，直接拼进 `/tmp` 里不安全：带 `/` 会写到别的目录去。
/// 这里只留一个无害的后缀，**冲突靠时间戳 + 进程内计数器避开**（两个客户端同时传
/// 同名文件时，时间戳到毫秒仍然可能撞）。
fn temp_file_path(file_name: &str) -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    let mut safe = String::with_capacity(file_name.len().min(64));
    for ch in file_name.chars().take(64) {
        // 只保留可见字符；分隔符、控制字符一律换成下划线
        if ch.is_control() || ch == '/' || ch == '\\' || ch == ':' {
            safe.push('_');
        } else {
            safe.push(ch);
        }
    }
    format!("/tmp/qdav_{}_{}_{}", ts, seq, safe)
}

struct QuarkDavFile {
    fs: QuarkDriveFileSystem,
    file: QuarkFile,
    parent_file_id: String,
    parent_dir: PathBuf,
    current_pos: u64,
    upload_state: UploadState,
    mode: ActiveMode,
    /// `Content-Length`（或 macOS 的 `X-Expected-Entity-Length`）。
    declared_size: Option<u64>,
    /// 整文件覆盖写才允许流式。
    allow_stream: bool,
    /// open() 里往 `fs.uploading` 推了占位——只有这条句柄有权删它。
    owns_placeholder: bool,
    /// 流式上传状态。`Some` 当且仅当 `mode == ActiveMode::Stream`。
    stream: Option<StreamUpload>,
    /// 落盘模式的临时文件句柄。**整个上传期间只开一次**——旧实现每个 body frame
    /// （hyper 一帧只有 8~64 KB）都 open + append + close 一次。
    temp_file: Option<File>,
    http_download: bool,
    /// 滑动窗口预取器。见 prefetch.rs——单流被夸克压在 10 Mbps，并发能到 300。
    prefetch: Option<crate::prefetch::Prefetcher>,
    md5_ctx: Md5Context,
    sha1_ctx: Sha1,
}

impl Debug for QuarkDavFile {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuarkDavFile")
            .field("file", &self.file)
            .field("parent_file_id", &self.parent_file_id)
            .field("current_pos", &self.current_pos)
            .field("mode", &self.mode)
            .field("declared_size", &self.declared_size)
            .field("upload_state", &self.upload_state)
            .field(
                "stream",
                &self
                    .stream
                    .as_ref()
                    .map(|s| (s.total, s.received, s.next_part, s.discard)),
            )
            .finish()
    }
}

impl Drop for QuarkDavFile {
    fn drop(&mut self) {
        // 客户端断线 / 出错时 dav-server 直接丢句柄，不调 flush。占位必须在这里收掉，
        // 否则 uploading 表里会永远留着一个并不存在的文件，PROPFIND 一直能看到它。
        if !self.owns_placeholder {
            return;
        }
        if let Some(parent_path) = self.file.parent_path.as_ref() {
            self.fs.remove_uploading_file(parent_path, &self.file.file_name);
        }
    }
}

impl QuarkDavFile {

    fn new(
        fs: QuarkDriveFileSystem,
        file: QuarkFile,
        parent_file_id: String,
        parent_dir: PathBuf,
        size: u64,
        declared_size: Option<u64>,
        allow_stream: bool,
        owns_placeholder: bool,
    ) -> Self {
        Self {
            fs,
            file,
            parent_file_id,
            parent_dir,
            current_pos: 0,
            prefetch: None,
            upload_state: UploadState {
                size,
                ..Default::default()
            },
            mode: ActiveMode::Undecided,
            declared_size,
            allow_stream,
            owns_placeholder,
            stream: None,
            temp_file: None,
            http_download: false,
            md5_ctx: Md5Context::new(),
            sha1_ctx: Sha1::default(),
        }
    }

    fn stream_eligible(&self) -> bool {
        self.fs.upload_mode == UploadMode::Stream
            && self.allow_stream
            && self.declared_size.is_some()
    }

    /// 第一次写入时调用：选定路径。流式走不通（拿不到分片大小等）就自动退回落盘。
    async fn start_upload(&mut self) -> Result<(), FsError> {
        if self.mode != ActiveMode::Undecided {
            return Ok(());
        }
        if self.stream_eligible() {
            match self.stream_start().await {
                Ok(true) => {
                    self.mode = ActiveMode::Stream;
                    return Ok(());
                }
                Ok(false) => {
                    warn!(file_name = %self.file.file_name, "streaming unavailable, falling back to buffered upload");
                }
                Err(err) => return Err(err),
            }
        }
        self.buffer_start().await?;
        self.mode = ActiveMode::Buffer;
        Ok(())
    }

    /// 落盘模式的准备：建临时文件路径并打开句柄。
    async fn buffer_start(&mut self) -> Result<(), FsError> {
        if self.temp_file.is_some() {
            return Ok(());
        }
        self.upload_state.is_uploading = true;
        let temp_path = temp_file_path(&self.file.file_name);
        if let Some(parent) = Path::new(&temp_path).parent() {
            if let Err(err) = tokio::fs::create_dir_all(parent).await {
                error!(error = %err, path = %parent.display(), "create temp dir failed");
            }
        }
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)
            .await
            .map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "open temp file failed");
                FsError::GeneralFailure
            })?;
        self.upload_state.temp_file_path = temp_path;
        self.temp_file = Some(file);
        Ok(())
    }

    /// 开一次流式上传。返回 `Ok(false)` 表示这条路走不通，调用方应退回落盘。
    async fn stream_start(&mut self) -> Result<bool, FsError> {
        let total = self.declared_size.unwrap_or(0);
        let old_fid = if self.file.fid.is_empty() {
            None
        } else {
            Some(self.file.fid.clone())
        };

        // 大小相同就整文件跳过。内容一个字节都不传，但 body 必须读完。
        if self.fs.skip_upload_same_size && old_fid.is_some() && self.file.size == total {
            info!(file_name = %self.file.file_name, size = total, "skip uploading: same size");
            self.stream = Some(StreamUpload::discarding(
                total,
                old_fid,
                false,
                PartContext::default(),
            ));
            return Ok(true);
        }

        let parallel = self.fs.upload_concurrency > 1 && total > 0;
        let res = self
            .fs
            .drive
            .up_pre(&self.file.file_name, total, &self.parent_file_id, parallel)
            .await
            .map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "create file with proof failed");
                FsError::GeneralFailure
            })?;

        self.file.fid = res.data.fid;
        self.file.size = total;
        if res.data.finish {
            // 秒传：up_pre 阶段就命中了
            info!(file_name = %self.file.file_name, "instant upload: hit at up_pre");
            self.stream = Some(StreamUpload::discarding(
                total,
                old_fid,
                true,
                PartContext {
                    auth_info: res.data.auth_info,
                    task_id: res.data.task_id,
                    bucket: res.data.bucket,
                    obj_key: res.data.obj_key,
                    mime_type: res.data.format_type,
                    ..Default::default()
                },
            ));
            return Ok(true);
        }

        let Some(upload_id) = res.data.upload_id else {
            error!(file_name = %self.file.file_name, "up_pre returned no upload_id");
            return Err(FsError::GeneralFailure);
        };

        // 分片大小：优先用后端给的，离谱就夹到安全区间（OSS 允许客户端自定分片大小）
        let (part_size, part_count) = plan_parts(total, res.metadata.part_size);
        let concurrency = plan_concurrency(self.fs.upload_concurrency, part_size);

        let mime_type = if res.data.format_type.is_empty() {
            "application/octet-stream".to_string()
        } else {
            res.data.format_type.clone()
        };
        let upload_url = res
            .data
            .upload_url
            .strip_prefix("https://")
            .or_else(|| res.data.upload_url.strip_prefix("http://"))
            .unwrap_or(&res.data.upload_url)
            .to_string();

        debug!(
            file_name = %self.file.file_name,
            total,
            part_size,
            part_count,
            concurrency,
            "streaming upload started"
        );

        self.stream = Some(StreamUpload {
            hasher: PartHasher::default(),
            parallel,
            ctx: PartContext {
                stats: Arc::default(),
                auth_info: res.data.auth_info,
                task_id: res.data.task_id,
                upload_id,
                upload_url,
                bucket: res.data.bucket,
                obj_key: res.data.obj_key,
                mime_type,
            },
            callback: res.data.callback,
            part_size,
            total,
            received: 0,
            next_part: 1,
            part_buf: BytesMut::with_capacity(total.min(part_size as u64) as usize),
            etags: vec![None; part_count as usize],
            inflight: JoinSet::new(),
            slots: Arc::new(Semaphore::new(concurrency)),
            old_fid,
            discard: false,
            instant: false,
            early_finish: false,
        });
        Ok(true)
    }

    /// 流式写入：把收到的字节攒成分片，攒满就发出去。
    async fn stream_write(&mut self, bytes: Bytes) -> Result<(), FsError> {
        let QuarkDavFile {
            stream,
            md5_ctx,
            fs,
            ..
        } = self;
        let st = stream.as_mut().expect("stream state missing");
        st.received += bytes.len() as u64;
        if st.discard {
            return Ok(());
        }
        md5_ctx.consume(&bytes);
        let mut remaining = bytes.as_ref();
        while !remaining.is_empty() {
            let n = remaining.len().min(st.part_size - st.part_buf.len());
            st.part_buf.extend_from_slice(&remaining[..n]);
            remaining = &remaining[n..];
            if st.part_buf.len() == st.part_size {
                let part = st.part_buf.split().freeze();
                st.dispatch(&fs.drive, part).await?;
                let left = st.total.saturating_sub((st.next_part as u64 - 1) * st.part_size as u64);
                st.part_buf.reserve(left.min(st.part_size as u64) as usize);
            }
        }
        // 收掉已经跑完的任务：早发现失败，也早释放内存
        st.reap()?;
        Ok(())
    }

    /// 落盘写入：追加到临时文件，同时更新哈希。
    async fn buffer_write(&mut self, bytes: Bytes) -> Result<(), FsError> {
        if self.upload_state.is_finished {
            return Ok(());
        }
        if self.temp_file.is_none() {
            self.buffer_start().await?;
        }
        let file = self.temp_file.as_mut().ok_or(FsError::GeneralFailure)?;
        file.write_all(&bytes).await.map_err(|err| {
            error!(file_name = %self.file.file_name, error = %err, "write to temp file failed");
            FsError::GeneralFailure
        })?;
        self.md5_ctx.consume(&bytes);
        self.sha1_ctx.update(&bytes);
        self.upload_state.size += bytes.len() as u64;
        Ok(())
    }

    /// 写入的统一入口。首次写入时选路。
    async fn on_write(&mut self, bytes: Bytes) -> Result<(), FsError> {
        if self.mode == ActiveMode::Undecided {
            self.start_upload().await?;
        }
        let res = match self.mode {
            ActiveMode::Stream => self.stream_write(bytes).await,
            ActiveMode::Buffer => self.buffer_write(bytes).await,
            ActiveMode::Undecided => Err(FsError::GeneralFailure),
        };
        if res.is_err() && self.mode == ActiveMode::Stream {
            // body 传到一半失败：dav-server 不会再调 flush，所以这里必须自己收尾——
            // 否则 open() 里推的占位会永远留在 uploading 表里，PROPFIND 会看到一个
            // 并不存在的文件。
            error!(file_name = %self.file.file_name, "streaming write failed, aborting multipart");
            if let Some(mut st) = self.stream.take() {
                self.abort_stream(&mut st).await;
            }
            self.finish_cleanup().await;
        }
        res
    }

    /// 流式上传收尾：尾片 → 等在途分片 → up_hash → 删旧文件 → commit → finish。
    ///
    /// 所有出口（成功 / 长度不符 / 分片失败）都会走到 abort + cleanup。
    async fn stream_finish(&mut self) -> Result<(), FsError> {
        let Some(mut st) = self.stream.take() else {
            return Ok(());
        };
        let result = self.stream_finalize(&mut st).await;
        if let Err(err) = &result {
            error!(file_name = %self.file.file_name, error = ?err, "streaming upload failed, aborting multipart");
            self.abort_stream(&mut st).await;
        }
        self.finish_cleanup().await;
        result
    }

    async fn stream_finalize(&mut self, st: &mut StreamUpload) -> Result<(), FsError> {
        // 1. 尾片 + 等所有在途分片
        if !st.discard && !st.part_buf.is_empty() {
            let part = st.part_buf.split().freeze();
            st.dispatch(&self.fs.drive, part).await?;
        }
        st.drain().await?;
        if st.received != st.total {
            error!(
                file_name = %self.file.file_name,
                received = st.received,
                expected = st.total,
                "streaming upload: body length mismatch, refusing to commit"
            );
            return Err(FsError::GeneralFailure);
        }
        self.stream_commit(st).await?;
        // 秒传也要确认可见；只有跳过同大小文件时没有新文件。
        if !st.discard || st.instant {
            wait_until_visible(&self.fs.drive, &self.file, st.old_fid.as_deref()).await;
        }
        if !st.discard && st.etags.len() > 1 {
            info!(bytes = st.total, part_size = st.part_size, parts = st.etags.len(),
                concurrency = st.slots.available_permits(),
                peak_puts = st.ctx.stats.peak.load(Ordering::Relaxed), "stream upload complete");
        }
        Ok(())
    }

    async fn stream_commit(&mut self, st: &StreamUpload) -> Result<(), FsError> {
        // 只收不传的两种情况
        if st.discard && !st.instant {
            // --skip-upload-same-size：旧文件原封不动
            return Ok(());
        }

        // 2. up_hash。流式下哈希是最后才算出来的，所以秒传判定也只能放在这里：
        //    命中就跳过 commit（分片白传了，但换来的是全程时间重叠）。
        if !st.instant && !st.early_finish {
            let md5 = format!("{:x}", self.md5_ctx.clone().compute());
            let sha1 = st.hasher.hex();
            let res = self
                .fs
                .drive
                .up_hash(&md5, &sha1, &st.ctx.task_id)
                .await
                .map_err(|err| {
                    error!(file_name = %self.file.file_name, error = %err, "hash file failed");
                    FsError::GeneralFailure
                })?;
            if res.data.finish {
                info!(file_name = %self.file.file_name, "instant upload: hit at up_hash");
                self.remove_old_file(st).await;
                self.best_effort_finish(st).await;
                return Ok(());
            }
        }

        // 3. 覆盖写：数据已经全部在 OSS 上了，现在才动旧文件。
        //    放在 commit **之前**：夸克同名文件会互相干扰；
        //    放在全部分片成功**之后**：客户端中途断线不会把原文件弄丢。
        self.remove_old_file(st).await;

        if st.instant || st.early_finish {
            self.best_effort_finish(st).await;
            return Ok(());
        }

        // 4. commit + finish。commit 失败重试：分片还在 OSS 上，重试代价只是几个请求。
        let mut etags = Vec::with_capacity(st.etags.len());
        for (idx, etag) in st.etags.iter().enumerate() {
            match etag {
                Some(etag) => etags.push(etag.clone()),
                None => {
                    error!(file_name = %self.file.file_name, part = idx + 1, "missing etag for part");
                    return Err(FsError::GeneralFailure);
                }
            }
        }

        let commit_req = UpAuthAndCommitRequest {
            md5s: etags,
            callback: st.callback.clone(),
            bucket: st.ctx.bucket.clone(),
            obj_key: st.ctx.obj_key.clone(),
            upload_id: st.ctx.upload_id.clone(),
            auth_info: st.ctx.auth_info.clone(),
            task_id: st.ctx.task_id.clone(),
            upload_url: st.ctx.upload_url.clone(),
        };

        let mut last_err = None;
        for attempt in 0..3 {
            if attempt > 0 {
                warn!(file_name = %self.file.file_name, attempt, "retry commit");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            match self.fs.drive.up_auth_and_commit(commit_req.clone()).await {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(err) => {
                    error!(file_name = %self.file.file_name, error = %err, "commit upload failed");
                    last_err = Some(err);
                }
            }
        }
        if let Some(err) = last_err {
            error!(file_name = %self.file.file_name, error = %err, "commit upload failed after retries");
            return Err(FsError::GeneralFailure);
        }

        self.fs
            .drive
            .finish(&st.ctx.obj_key, &st.ctx.task_id)
            .await
            .map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "finish upload failed");
                FsError::GeneralFailure
            })?;
        Ok(())
    }

    /// 删除被覆盖的旧文件。失败只记日志——不能因为删旧文件失败就丢掉已经传完的新文件。
    async fn remove_old_file(&self, st: &StreamUpload) {
        let Some(fid) = st.old_fid.as_deref() else {
            return;
        };
        if let Err(err) = self.fs.drive.remove_file(fid, !self.fs.no_trash).await {
            error!(file_name = %self.file.file_name, fid, error = %err, "delete old file before commit failed");
        }
    }

    /// 秒传 / 提前完成时关掉上传任务。
    ///
    /// 后端既然已经返回 finish，通常不需要再调；但不调的风险是任务悬着、文件要等
    /// 后台扫一遍才出现——0 字节文件必走 `up_hash` 秒传，实测不调 finish 时 PUT 返回
    /// 201 而文件根本不存在。所以调一次，失败只记日志：不能因为收尾失败就回滚一个
    /// 已经成功的上传。
    async fn best_effort_finish(&self, st: &StreamUpload) {
        self.finish_task(&st.ctx.task_id, &st.ctx.obj_key).await;
    }

    async fn finish_task(&self, task_id: &str, obj_key: &str) {
        if task_id.is_empty() || obj_key.is_empty() {
            return;
        }
        if let Err(err) = self.fs.drive.finish(obj_key, task_id).await {
            debug!(file_name = %self.file.file_name, error = %err, "finish after instant upload failed (ignored)");
        }
    }

    /// 上传失败时尽力释放 OSS 上已传的分片。
    ///
    /// 先停掉在途任务：否则一个 PUT 可能在 AbortMultipartUpload 之后才落地，
    /// abort 就白做了（分片靠 OSS 过期回收，不会报错）。
    async fn abort_stream(&self, st: &mut StreamUpload) {
        st.inflight.abort_all();
        if st.discard || st.ctx.upload_id.is_empty() {
            return;
        }
        if let Err(err) = self
            .fs
            .drive
            .abort_upload(
                &st.ctx.auth_info,
                &st.ctx.task_id,
                &st.ctx.bucket,
                &st.ctx.upload_url,
                &st.ctx.obj_key,
                &st.ctx.upload_id,
            )
            .await
        {
            debug!(file_name = %self.file.file_name, error = %err, "abort multipart upload failed (ignored)");
        }
    }

    /// 上传结束后的收尾：删占位、失效目录缓存。
    async fn finish_cleanup(&mut self) {
        let temp_path = if self.upload_state.temp_file_path.is_empty() {
            None
        } else {
            Some(self.upload_state.temp_file_path.clone())
        };
        self.temp_file = None;
        self.stream = None;
        self.upload_state = UploadState::default();
        finish_upload_cleanup(
            self.fs.clone(),
            self.file.parent_path.clone().unwrap_or_default(),
            self.file.file_name.clone(),
            self.parent_dir.clone(),
            temp_path,
        )
        .await;
    }

    /// 落盘与空文件的成功出口。跳过上传、失败清理不走可见性检查。
    async fn finish_visible_upload(&mut self, old_fid: Option<&str>) {
        wait_until_visible(&self.fs.drive, &self.file, old_fid).await;
        self.finish_cleanup().await;
    }

    async fn do_flush(&mut self) -> Result<(), FsError> {
        let size = self.upload_state.size;

        // Compute final SHA-1 and MD5 (all data has been written)
        let sha1 = hex::encode(self.sha1_ctx.clone().finalize());
        let md5 = format!("{:x}", self.md5_ctx.clone().compute());

        // 旧文件先只**比对**，不删：落盘模式要先把分片传完才能动它，
        // 否则客户端中途断线就是两头空。
        let old_fid = if self.file.fid.is_empty() {
            None
        } else {
            Some(self.file.fid.clone())
        };

        if let Some(fid) = old_fid.as_deref() {
            // Fetch the cloud file's MD5 via download API and compare
            match self.fs.drive.get_file_md5(fid).await {
                Ok(Some(cloud_md5)) if cloud_md5.eq_ignore_ascii_case(&md5) => {
                    debug!(file_name = %self.file.file_name, md5 = %md5,
                           "skip uploading: content hash unchanged");
                    self.finish_cleanup().await;
                    return Ok(());
                }
                Ok(_) => {
                    // MD5 differs or not available, proceed with upload
                }
                Err(err) => {
                    // Failed to get MD5, proceed with upload anyway
                    debug!(file_name = %self.file.file_name, error = %err,
                           "failed to get cloud file md5, proceeding with upload");
                }
            }
            if self.fs.skip_upload_same_size && self.file.size == size {
                debug!(file_name = %self.file.file_name, size = size,
                       "skip uploading: same size");
                self.finish_cleanup().await;
                return Ok(());
            }
        }

        // 落盘模式**保持旧顺序**：先删旧文件再 up_pre。
        //
        // 这是线上跑过的行为，所以 buffer 模式是 stream 模式的真正兜底——stream 模式把
        // 删除推迟到分片传完之后（避免客户端断线丢数据），但那意味着 up_pre 是在同名文件
        // 还存在时调用的；如果夸克拒绝这种 up_pre，stream 的覆盖写就会失败。
        // 那时切到 buffer 就能回到已验证的路径。
        // 代价是断线会丢旧文件——这是旧行为，不是回退。
        if let Some(fid) = old_fid.as_deref() {
            if let Err(err) = self.fs.drive.remove_file(fid, !self.fs.no_trash).await {
                error!(file_name = %self.file.file_name, error = %err,
                       "delete file before upload failed");
            }
        }

        let parallel = self.fs.upload_concurrency > 1 && size > 0;
        let res = self
            .fs
            .drive
            .up_pre(&self.file.file_name, size, &self.parent_file_id, parallel)
            .await
            .map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "create file with proof failed");
                FsError::GeneralFailure
            })?;

        self.file.fid = res.data.fid;
        self.file.size = size;
        if res.data.finish {
            // 秒传
            info!(file_name = %self.file.file_name, "instant upload: hit at up_pre");
            self.finish_task(&res.data.task_id, &res.data.obj_key).await;
            self.finish_visible_upload(old_fid.as_deref()).await;
            return Ok(());
        }
        self.upload_state.auth_info = res.data.auth_info;
        self.upload_state.callback = Some(res.data.callback.clone());
        self.upload_state.task_id = res.data.task_id.clone();
        self.upload_state.upload_url =
            res.data.upload_url
                .strip_prefix("https://")
                .or_else(|| res.data.upload_url.strip_prefix("http://"))
                .unwrap_or(&res.data.upload_url)
                .to_string();
        self.upload_state.bucket = res.data.bucket;
        self.upload_state.obj_key = res.data.obj_key;
        if res.data.format_type != "" {
            self.upload_state.mime_type = res.data.format_type;
        }

        let (chunk_size, chunk_count) = plan_parts(size, res.metadata.part_size);
        self.upload_state.chunk_size = chunk_size as u64;
        self.upload_state.chunk_count = chunk_count;
        let Some(upload_id) = res.data.upload_id else {
            error!("create file with proof failed: missing upload_id");
            return Err(FsError::GeneralFailure);
        };
        self.upload_state.upload_id = upload_id;

        // up_hash (reuse already-computed md5 and sha1)
        let task_id = self.upload_state.task_id.clone();
        let res = self.fs.drive.up_hash(&md5, &sha1, &task_id).await.map_err(|err| {
            error!(file_id = %self.file.fid, file_name = %self.file.file_name, error = %err, "hash file failed");
            FsError::GeneralFailure
        })?;
        if res.data.finish {
            info!(file_name = %self.file.file_name, "instant upload: hit at up_hash");
            self.finish_task(&self.upload_state.task_id, &self.upload_state.obj_key).await;
            self.finish_visible_upload(old_fid.as_deref()).await;
            return Ok(());
        }

        // 临时文件写完了：刷盘 + 关句柄，接下来要从磁盘读回来。
        if let Some(mut file) = self.temp_file.take() {
            file.flush().await.map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "flush temp file failed");
                FsError::GeneralFailure
            })?;
        }

        let chunk_size = self.upload_state.chunk_size as usize;
        let concurrency = self.part_concurrency(chunk_size);

        // Spawn upload task so it won't be cancelled if client disconnects.
        // We still await the result — if the client stays connected, it gets the real result.
        // If the client disconnects (e.g. timeout), the spawned task continues uploading.
        let drive = self.fs.drive.clone();
        let upload_state = self.upload_state.clone();
        let uploaded = self.file.clone();
        let file_name = self.file.file_name.clone();
        let parent_path = self.file.parent_path.clone().unwrap_or_default();
        let parent_dir = self.parent_dir.clone();
        let fs = self.fs.clone();

        let handle = tokio::spawn(async move {
            let temp_path = upload_state.temp_file_path.clone();
            let file = File::open(&temp_path).await.map_err(|err| {
                error!(file_name = %file_name, error = %err, "open temp file failed");
                FsError::GeneralFailure
            })?;
            let mut reader = tokio::io::BufReader::new(file);
            let chunk_count = upload_state.chunk_count;
            let mut etags: Vec<Option<String>> = vec![None; chunk_count as usize];
            let mut early_finish = false;

            let ctx = PartContext {
                stats: Arc::default(),
                auth_info: upload_state.auth_info.clone(),
                task_id: upload_state.task_id.clone(),
                upload_id: upload_state.upload_id.clone(),
                upload_url: upload_state.upload_url.clone(),
                bucket: upload_state.bucket.clone(),
                obj_key: upload_state.obj_key.clone(),
                mime_type: upload_state.mime_type.clone(),
            };

            // 收到 up_pre 才知道分片边界。并行模式在顺序读盘时生成各片上下文。
            let mut hasher = PartHasher::default();
            let slots = Arc::new(Semaphore::new(concurrency));
            let mut inflight: JoinSet<(u32, Result<PartOutcome, String>)> = JoinSet::new();

            let upload_result: Result<(), FsError> = async {
                for chunk_idx in 1..=chunk_count {
                    let bytes_to_read = if chunk_idx == chunk_count {
                        let remaining_bytes =
                            upload_state.size as usize - ((chunk_idx - 1) as usize * chunk_size);
                        std::cmp::min(remaining_bytes, chunk_size)
                    } else {
                        chunk_size
                    };
                    let mut buf = vec![0u8; bytes_to_read];
                    reader.read_exact(&mut buf).await.map_err(|err| {
                        error!(file_name = %file_name, error = %err, "read temp file failed");
                        FsError::GeneralFailure
                    })?;

                    let hash_ctx = if parallel { hasher.push(&buf, true) } else { None };
                    let permit = slots
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|_| FsError::GeneralFailure)?;
                    let drive = drive.clone();
                    let ctx = ctx.clone();
                    inflight.spawn(async move {
                        let _global = upload_slots().acquire().await.ok();
                        let _permit = permit;
                        let res = upload_one_part(&drive, &ctx, chunk_idx as u32, Bytes::from(buf), hash_ctx)
                            .await
                            .map_err(|e| e.to_string());
                        (chunk_idx as u32, res)
                    });

                    while let Some(joined) = inflight.try_join_next() {
                        record_part(&mut etags, &mut early_finish, joined)?;
                    }
                }
                while let Some(joined) = inflight.join_next().await {
                    record_part(&mut etags, &mut early_finish, joined)?;
                }
                Ok(())
            }
            .await;

            if let Err(err) = upload_result {
                // 分片没传完，直接放弃（OSS 分片靠过期回收）。注意落盘模式下旧文件
                // 已经删掉了——这是旧行为，切到 buffer 模式就要接受这个风险。
                error!(file_name = %file_name, "buffered upload aborted");
                finish_upload_cleanup(fs, parent_path, file_name, parent_dir, Some(temp_path)).await;
                return Err(err);
            }

            if !early_finish {
                // 旧文件已在 up_pre 之前删除
                let mut md5s = Vec::with_capacity(etags.len());
                for (idx, etag) in etags.iter().enumerate() {
                    match etag {
                        Some(etag) => md5s.push(etag.clone()),
                        None => {
                            error!(file_name = %file_name, part = idx + 1, "missing etag for part");
                            return Err(FsError::GeneralFailure);
                        }
                    }
                }

                let commit_req = UpAuthAndCommitRequest {
                    md5s,
                    callback: upload_state.callback.clone().unwrap(),
                    bucket: ctx.bucket.clone(),
                    obj_key: ctx.obj_key.clone(),
                    upload_id: ctx.upload_id.clone(),
                    auth_info: ctx.auth_info.clone(),
                    task_id: ctx.task_id.clone(),
                    upload_url: ctx.upload_url.clone(),
                };
                drive.up_auth_and_commit(commit_req).await.map_err(|err| {
                    error!(file_name = %file_name, error = %err, "commit upload failed");
                    FsError::GeneralFailure
                })?;
                drive.finish(&ctx.obj_key, &ctx.task_id).await.map_err(|err| {
                    error!(file_name = %file_name, error = %err, "finish upload failed");
                    FsError::GeneralFailure
                })?;
            }

            wait_until_visible(&drive, &uploaded, old_fid.as_deref()).await;
            if chunk_count > 1 {
                info!(bytes = upload_state.size, part_size = chunk_size, parts = chunk_count,
                    concurrency, peak_puts = ctx.stats.peak.load(Ordering::Relaxed), "buffer upload complete");
            }
            finish_upload_cleanup(fs, parent_path, file_name, parent_dir, Some(temp_path)).await;
            Ok::<(), FsError>(())
        });

        // Wait for upload to complete, but return early if upload_wait_timeout is reached
        // to avoid client timeout. The spawned task continues uploading in the background.
        let upload_wait_timeout = self.fs.upload_wait_timeout;
        if upload_wait_timeout > 0 {
            match tokio::time::timeout(
                std::time::Duration::from_secs(upload_wait_timeout),
                handle,
            ).await {
                Ok(result) => {
                    // Upload finished within timeout, return real result
                    result.map_err(|err| {
                        error!(file_name = %self.file.file_name, error = %err, "upload task join failed");
                        FsError::GeneralFailure
                    })??;
                }
                Err(_) => {
                    // Timeout reached, upload continues in background
                    info!(file_name = %self.file.file_name, timeout_secs = upload_wait_timeout,
                          "upload still in progress, returning early to avoid client timeout");
                }
            }
        } else {
            // Wait indefinitely
            handle.await.map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "upload task join failed");
                FsError::GeneralFailure
            })??;
        }

        self.upload_state = UploadState::default();
        Ok(())
    }


    async fn upload_mini_byte_file(&mut self) -> Result<(), FsError> {
        // Empty file MD5
        let empty_md5 = "d41d8cd98f00b204e9800998ecf8427e";

        // If old file exists, compare hash before deleting
        let old_fid = if self.file.fid.is_empty() {
            None
        } else {
            Some(self.file.fid.clone())
        };
        if let Some(fid) = old_fid.as_deref() {
            match self.fs.drive.get_file_md5(fid).await {
                Ok(Some(cloud_md5)) if cloud_md5.eq_ignore_ascii_case(empty_md5) => {
                    debug!(file_name = %self.file.file_name,
                           "skip uploading: empty file content hash unchanged");
                    self.finish_cleanup().await;
                    return Ok(());
                }
                Ok(_) => {}
                Err(err) => {
                    debug!(file_name = %self.file.file_name, error = %err,
                           "failed to get cloud file md5, proceeding with upload");
                }
            }
        }

        // pre -> hash -> commit -> finish
        // up_pre
        let res = self
            .fs
            .drive
            .up_pre(&self.file.file_name, 0, &self.parent_file_id, false)
            .await
            .map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "create file with proof failed");
                FsError::GeneralFailure
            })?;

        self.file.fid = res.data.fid;
        self.file.size = 0;
        if res.data.finish {
            // 秒传
            self.finish_task(&res.data.task_id, &res.data.obj_key).await;
            self.finish_visible_upload(old_fid.as_deref()).await;
            return Ok(());
        }

        // 与 do_flush 一致：先删旧文件再开分片任务（这条路径只有 0 字节文件在用，
        // 没有中途断线丢数据的顾虑——body 已经收完了）。
        if let Some(fid) = old_fid.as_deref() {
            if let Err(err) = self.fs.drive.remove_file(fid, !self.fs.no_trash).await {
                error!(file_name = %self.file.file_name, error = %err, "delete file before upload failed");
            }
        }

        self.upload_state.auth_info = res.data.auth_info;
        self.upload_state.callback = Some(res.data.callback.clone());
        self.upload_state.task_id = res.data.task_id.clone();
        self.upload_state.upload_url =
            res.data.upload_url
                .strip_prefix("https://")
                .or_else(|| res.data.upload_url.strip_prefix("http://"))
                .unwrap_or(&res.data.upload_url)
                .to_string();
        self.upload_state.bucket = res.data.bucket;
        self.upload_state.obj_key = res.data.obj_key;
        if res.data.format_type != "" {
            self.upload_state.mime_type = res.data.format_type;
        }

        self.upload_state.chunk_size = 0;
        let chunk_count = 1 ;
        self.upload_state.chunk_count = chunk_count;
        let Some(upload_id) = res.data.upload_id else {
            error!("create file with proof failed: missing upload_id");
            return Err(FsError::GeneralFailure);
        };
        self.upload_state.upload_id = upload_id;

        // unHash
        let md5 = "d41d8cd98f00b204e9800998ecf8427e";
        let sha1 = "da39a3ee5e6b4b0d3255bfef95601890afd80709";
        let task_id = self.upload_state.task_id.clone();
        let res = self.fs.drive.up_hash(&md5, &sha1, &task_id).await.map_err(|err| {
            error!(file_id = %self.file.fid, file_name = %self.file.file_name, error = %err, "hash file failed");
            FsError::GeneralFailure
        })?;
        if res.data.finish {
            info!(file_name = %self.file.file_name, "instant upload: empty file hit at up_hash");
            self.finish_task(&self.upload_state.task_id, &self.upload_state.obj_key).await;
            self.finish_visible_upload(old_fid.as_deref()).await;
            return Ok(());
        }
        self.upload_state.temp_file_path = temp_file_path(&self.file.file_name);

        // 创建一个空白文件
        if let Some(parent) = Path::new(&self.upload_state.temp_file_path).parent() {
            if let Err(err) = tokio::fs::create_dir_all(parent).await {
                error!(error = %err, "create temp dir failed");
            }
        }
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.upload_state.temp_file_path)
            .await
            .map_err(|e| {
                error!(file_name = %self.file.file_name, error = %e, "failed to create temp file");
                FsError::GeneralFailure
            })?;
        file.flush().await.map_err(|e| {
            error!(file_name = %self.file.file_name, error = %e, "flush temp file failed");
            FsError::GeneralFailure
        })?;
        drop(file);

        self.upload_chunk().await?;
        self.finish_visible_upload(old_fid.as_deref()).await;

        Ok(())
    }

    async fn upload_chunk(&mut self) -> Result<(), FsError> {
        let chunk_size = self.upload_state.chunk_size as usize;
        let temp_path = self.upload_state.temp_file_path.clone();
        let file = File::open(&temp_path).await.map_err(|err| {
            error!(file_name = %self.file.file_name, error = %err, "open temp file failed");
            FsError::GeneralFailure
        })?;
        let mut reader = tokio::io::BufReader::new(file);
        let chunk_count = self.upload_state.chunk_count;
        let mut etags: Vec<Option<String>> = vec![None; chunk_count as usize];

        let ctx = PartContext {
            stats: Arc::default(),
            auth_info: self.upload_state.auth_info.clone(),
            task_id: self.upload_state.task_id.clone(),
            upload_id: self.upload_state.upload_id.clone(),
            upload_url: self.upload_state.upload_url.clone(),
            bucket: self.upload_state.bucket.clone(),
            obj_key: self.upload_state.obj_key.clone(),
            mime_type: self.upload_state.mime_type.clone(),
        };

        // 这条路径现在只剩 0 字节文件（upload_mini_byte_file）在用：单分片，串行即可。
        for chunk_idx in 1..=chunk_count {
            let bytes_to_read = if chunk_idx == chunk_count {
                let remaining_bytes =
                    self.upload_state.size as usize - ((chunk_idx - 1) as usize * chunk_size);
                std::cmp::min(remaining_bytes, chunk_size)
            } else {
                chunk_size
            };
            let mut buf = vec![0u8; bytes_to_read];
            reader.read_exact(&mut buf).await.map_err(|err| {
                error!(file_name = %self.file.file_name, error = %err, "read temp file failed");
                FsError::GeneralFailure
            })?;

            let outcome = upload_one_part(&self.fs.drive, &ctx, chunk_idx as u32, Bytes::from(buf), None)
                .await
                .map_err(|err| {
                    error!(file_name = %self.file.file_name, error = %err, "upload chunk failed");
                    FsError::GeneralFailure
                })?;
            match outcome {
                PartOutcome::Etag(etag) => etags[(chunk_idx - 1) as usize] = Some(etag),
                // 后端提前完成，不用 commit
                PartOutcome::Finished => return Ok(()),
            }
        }

        let md5s = etags
            .into_iter()
            .enumerate()
            .map(|(idx, etag)| match etag {
                Some(etag) => Ok(etag),
                None => {
                    error!(file_name = %self.file.file_name, part = idx + 1, "missing etag for part");
                    Err(FsError::GeneralFailure)
                }
            })
            .collect::<Result<Vec<String>, FsError>>()?;

        let commit_req = UpAuthAndCommitRequest {
            md5s,
            callback: self.upload_state.callback.clone().unwrap(),
            bucket: ctx.bucket.clone(),
            obj_key: ctx.obj_key.clone(),
            upload_id: ctx.upload_id.clone(),
            auth_info: ctx.auth_info.clone(),
            task_id: ctx.task_id.clone(),
            upload_url: ctx.upload_url.clone(),
        };
        self.fs.drive.up_auth_and_commit(commit_req).await.map_err(|err| {
            error!(file_name = %self.file.file_name, error = %err, "commit upload failed");
            FsError::GeneralFailure
        })?;
        self.fs.drive.finish(&ctx.obj_key, &ctx.task_id).await.map_err(|err| {
            error!(file_name = %self.file.file_name, error = %err, "finish upload failed");
            FsError::GeneralFailure
        })?;

        Ok(())
    }

    /// 分片并发度（落盘模式）：只给一个内存上界。
    fn part_concurrency(&self, part_size: usize) -> usize {
        plan_concurrency(self.fs.upload_concurrency, part_size)
    }

    async fn get_download_url(&self) -> Result<String, FsError> {
        self.fs.drive.get_download_url(&self.file.fid).await.map_err(|err| {
            error!(file_id = %self.file.fid, file_name = %self.file.file_name, error = %err, "get download url failed");
            FsError::GeneralFailure
        })
    }

}

impl DavFile for QuarkDavFile {
    fn metadata(&'_ mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        debug!(file_id = %self.file.fid, file_name = %self.file.file_name, "file: metadata");
        async move {
            let file = self.file.clone();
            Ok(Box::new(file) as Box<dyn DavMetaData>)
        }
            .boxed()
    }

    fn redirect_url(&mut self) -> FsFuture<Option<String>> {
        debug!(file_id = %self.file.fid, file_name = %self.file.file_name, "file: redirect_url");
        async move {
            if self.file.fid.is_empty() {
                return Err(FsError::NotFound);
            }
            let download_url = self.fs.drive.get_download_url(&self.file.fid).await.unwrap();

            return Ok(Some(download_url));

        }
            .boxed()
    }



    fn seek(&mut self, pos: SeekFrom) -> FsFuture<u64> {
        debug!(
            file_id = %self.file.fid,
            file_name = %self.file.file_name,
            pos = ?pos,
            "file: seek"
        );
        async move {
            let new_pos = match pos {
                SeekFrom::Start(pos) => pos,
                SeekFrom::End(pos) => (self.file.size as i64 + pos) as u64,
                SeekFrom::Current(size) => self.current_pos + size as u64,
            };
            self.current_pos = new_pos;
            Ok(new_pos)
        }
            .boxed()
    }

    /// write file : open -> metadata -> flush -> write_buf/write_byte -> flush
    ///
    /// 每次调用就是 body 里的一个 frame（hyper 一帧 8~64 KB）。流式模式下攒满一个
    /// `part_size` 就发出去；夸克收不过来时，`dispatch` 里的信号量会在这里 await，
    /// 从而把背压传回客户端。
    fn write_buf(&mut self, mut buf: Box<dyn bytes::Buf + Send>) -> FsFuture<()> {
        debug!(file_id = %self.file.fid, file_name = %self.file.file_name, "file: write_buf");
        async move {
            let remaining = buf.remaining();
            if remaining == 0 {
                return Ok(());
            }
            let bytes = buf.copy_to_bytes(remaining);
            self.on_write(bytes).await
        }
            .boxed()
    }


    /// dav-server 在 body frame 本身就是 `Bytes` 时走这条路——零拷贝直通。
    fn write_bytes(&mut self, buf: bytes::Bytes) -> FsFuture<()> {
        async move { self.on_write(buf).await }.boxed()
    }

    fn read_bytes(&mut self, count: usize) -> FsFuture<Bytes> {
        debug!(
            file_id = %self.file.fid,
            file_name = %self.file.file_name,
            pos = self.current_pos,
            count = count,
            size = self.file.size,
            "file: read_bytes",
        );
        async move {
            if self.file.fid.is_empty() {
                // upload in progress
                return Err(FsError::NotFound);
            }
            // 检查现有 URL 是否有效
            let is_valid = self.file.download_url.as_ref()
                .map(|url| !is_url_expired(url))
                .unwrap_or(false);

            if !is_valid {
                let new_url = self.get_download_url().await.unwrap();
                self.file.download_url = Some(new_url);
            }
            let download_url = match self.file.download_url.as_ref() {
                Some(url) => url,
                None => {
                    // 详细记录文件信息
                    error!(
                        "文件缺少下载URL: {:?}\n文件元数据: {:#?}",
                        self.file.download_url,
                        self.file);
                    return Err(dav_server::fs::FsError::NotFound);
                }
            };

            if download_url.is_empty() {
                return Err(FsError::NotFound);
            }

            /*
                走预取窗口，而不是原来那种「一次读 = 一次上游请求」。

                后者在夸克这里是最坏的访问模式：单条串行连接被限速压在 ~10 Mbps，
                而同一个文件用 4 个并发拉连续区间实测 303 Mbps（见 prefetch.rs 的
                文件头）。差 30 倍，而且**调 buffer size 和 cache TTL 都碰不到**
                ——那些只改请求的形状，不改并发度。

                窗口只在两种情况下重建：URL 换了（过期重取），或 pos 跳出窗口
                （播放器 seek）。顺序播放时它一直往前滚。
            */
            let url = download_url.clone();
            let size = self.file.size;
            let pos = self.current_pos;

            let usable = self
                .prefetch
                .as_ref()
                .map(|p| p.serves(&url, pos))
                .unwrap_or(false);
            if !usable {
                // 旧窗口在这里被 drop。它的 Drop **不** abort 在途请求：让它们跑完
                // 进共享缓存，下一条连接能直接命中；并发上限由 prefetch.rs 里的
                // DOWNLOAD_SLOTS 信号量兜底。见 Prefetcher 的 Drop 注释。
                self.prefetch = Some(crate::prefetch::Prefetcher::new(
                    self.fs.drive.clone(),
                    url,
                    self.file.fid.clone(),
                    self.fs.chunk_cache.clone(),
                    size,
                    pos,
                ));
            }

            let got = self.prefetch.as_mut().unwrap().read(pos, count).await;
            match got {
                Some(content) if !content.is_empty() => {
                    self.current_pos += content.len() as u64;
                    Ok(content)
                }
                _ => {
                    // 预取落空就退回原来那条路：慢，但能播完。上游偶发 5xx、直链
                    // 正好在窗口中途过期都会走到这里，为一次抖动整个断流不值得。
                    warn!(pos = pos, "prefetch miss, falling back to direct range read");
                    self.prefetch = None;
                    let fallback_url = self.file.download_url.clone().unwrap_or_default();
                    let content = self
                        .fs
                        .drive
                        .download(fallback_url, Some((pos, count)))
                        .await
                        .map_err(|_| FsError::NotFound)?;
                    self.current_pos += content.len() as u64;
                    Ok(content)
                }
            }
        }
            .boxed()
    }

    fn flush(&mut self) -> FsFuture<()> {
        debug!(file_id = %self.file.fid, file_name = %self.file.file_name, "file: flush");
        async move {
            match self.mode {
                ActiveMode::Stream => {
                    if self.stream.is_none() {
                        return Ok(());
                    }
                    if let Err(err) = self.stream_finish().await {
                        error!(file_id = %self.file.fid, file_name = %self.file.file_name, error = %err, "file: streaming flush failed");
                        return Err(err);
                    }
                    return Ok(());
                }
                ActiveMode::Buffer => {
                    if self.upload_state.is_finished {
                        debug!(file_id = %self.file.fid, file_name = %self.file.file_name, "file: flush - already finished");
                        return Ok(());
                    }
                    let res = self.do_flush().await;
                    if let Err(err) = res {
                        error!(file_id = %self.file.fid, file_name = %self.file.file_name, error = %err, "file: flush failed");
                        self.finish_cleanup().await;
                        return Err(err);
                    }
                    return Ok(());
                }
                ActiveMode::Undecided => {
                    // 一个字节都没写。两种情况：
                    //   * 真的是 0 字节文件 —— 必须建一个空文件，否则 dav-server 回 201
                    //     而网盘里什么都没有，而且 open() 里推的占位会永远留在 uploading 表里；
                    //   * 只读打开 / 其他 —— 什么都不做。
                    self.upload_state.flush_count += 1;
                    if self.declared_size == Some(0) {
                        debug!(file_name = %self.file.file_name, "file: flush - creating empty file");
                        if let Err(err) = self.upload_mini_byte_file().await {
                            error!(file_name = %self.file.file_name, error = %err, "create empty file failed");
                            self.finish_cleanup().await;
                            return Err(err);
                        }
                    } else {
                        debug!(file_name = %self.file.file_name, "file: flush - nothing written");
                    }
                }
            }
            Ok(())
        }.boxed()

    }
}



fn is_url_expired(url: &str) -> bool {
    if let Ok(oss_url) = ::url::Url::parse(url) {
        let expires = oss_url.query_pairs().find_map(|(k, v)| {
            if k == "Expires" {
                if let Ok(expires) = v.parse::<u64>() {
                    return Some(expires);
                }
            }
            None
        });
        if let Some(expires) = expires {
            let current_ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("Time went backwards")
                .as_secs();
            // 预留 1 分钟
            return current_ts + 60 >= expires;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_url_expired_with_past_timestamp() {
        // Expires=0 is definitely in the past
        let url = "https://example.com/file?Expires=0";
        assert!(is_url_expired(url));
    }

    #[test]
    fn test_is_url_expired_with_future_timestamp() {
        // Use a timestamp far in the future (year ~2100)
        let url = "https://example.com/file?Expires=4102444800";
        assert!(!is_url_expired(url));
    }

    #[test]
    fn test_is_url_expired_no_expires_param() {
        let url = "https://example.com/file?key=value";
        // No Expires param => not expired (returns false)
        assert!(!is_url_expired(url));
    }

    #[test]
    fn test_is_url_expired_invalid_url() {
        let url = "not a valid url";
        // Invalid URL => not expired (returns false)
        assert!(!is_url_expired(url));
    }

    #[test]
    fn test_is_url_expired_within_60s_buffer() {
        // Get current time + 30 seconds (within the 60s buffer)
        let expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() + 30;
        let url = format!("https://example.com/file?Expires={}", expires);
        // Should be considered expired (within 60s buffer)
        assert!(is_url_expired(&url));
    }

    #[test]
    fn test_is_url_expired_beyond_60s_buffer() {
        // Get current time + 120 seconds (beyond the 60s buffer)
        let expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() + 120;
        let url = format!("https://example.com/file?Expires={}", expires);
        assert!(!is_url_expired(&url));
    }

    #[test]
    fn test_is_url_expired_empty_string() {
        assert!(!is_url_expired(""));
    }

    #[test]
    fn test_is_url_expired_with_multiple_params() {
        // URL with multiple params, Expires in the middle
        let url = "https://example.com/file?OSSAccessKeyId=xxx&Expires=0&Signature=yyy";
        assert!(is_url_expired(url));
    }

    #[test]
    fn test_is_url_expired_exactly_at_boundary() {
        // Get current time + exactly 60 seconds (at boundary)
        let expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() + 60;
        let url = format!("https://example.com/file?Expires={}", expires);
        // current_ts + 60 >= expires → should be expired at boundary
        assert!(is_url_expired(&url));
    }

    #[test]
    fn test_is_url_expired_non_numeric_expires() {
        let url = "https://example.com/file?Expires=not_a_number";
        // Non-numeric Expires should not cause a panic, returns false
        assert!(!is_url_expired(url));
    }

    // ---------------- 上传路径 ----------------

    #[test]
    fn test_upload_mode_parse() {
        assert_eq!(UploadMode::parse("stream"), Some(UploadMode::Stream));
        assert_eq!(UploadMode::parse("STREAM"), Some(UploadMode::Stream));
        assert_eq!(UploadMode::parse(" streaming "), Some(UploadMode::Stream));
        assert_eq!(UploadMode::parse("buffer"), Some(UploadMode::Buffer));
        assert_eq!(UploadMode::parse("temp"), Some(UploadMode::Buffer));
        assert_eq!(UploadMode::parse("direct"), None);
        assert_eq!(UploadMode::parse(""), None);
    }

    #[test]
    fn test_plan_parts_uses_backend_size() {
        let (size, count) = plan_parts(100 * 1024 * 1024, 10 * 1024 * 1024);
        assert_eq!(size, 10 * 1024 * 1024);
        assert_eq!(count, 10);
    }

    #[test]
    fn test_plan_parts_rounds_up_last_part() {
        let (_, count) = plan_parts(10 * 1024 * 1024 + 1, 10 * 1024 * 1024);
        assert_eq!(count, 2, "最后一片不足一个分片也要占一个 part number");
    }

    #[test]
    fn test_plan_parts_empty_file_still_one_part() {
        let (_, count) = plan_parts(0, 10 * 1024 * 1024);
        assert_eq!(count, 1, "0 字节文件也要有一个分片，否则 commit 没有 Part 可引用");
    }

    #[test]
    fn test_plan_parts_clamps_absurd_sizes() {
        // 后端给 0：必须抬到下限，否则每片都小于 OSS 的 100KB 下限
        let (size, count) = plan_parts(10 * 1024 * 1024, 0);
        assert_eq!(size, MIN_PART_SIZE);
        assert_eq!(count, 10);

        // 后端给一个会把内存吃光的值：必须压到上限
        let (size, _) = plan_parts(1024 * 1024 * 1024, 512 * 1024 * 1024);
        assert_eq!(size, MAX_PART_SIZE);
    }

    #[test]
    fn test_plan_concurrency_priority() {
        assert_eq!(plan_concurrency(2, 8 * 1024 * 1024), 2);
        // 不传 → 默认值（当前是 1 = 串行，见 DEFAULT_PART_CONCURRENCY 的注释）
        assert_eq!(plan_concurrency(0, 8 * 1024 * 1024), DEFAULT_PART_CONCURRENCY);
        assert_eq!(DEFAULT_PART_CONCURRENCY, 1);
        assert_eq!(parse_upload_concurrency("max").unwrap(), 8);
        assert_eq!(parse_upload_concurrency("2").unwrap(), 2);
        assert_eq!(parse_upload_concurrency("0").unwrap(), 0);
        assert!(parse_upload_concurrency("-1").is_err());
    }

    #[test]
    fn test_parallel_part_alignment_and_out_of_order_results() {
        let (size, count) = plan_parts(3 * MIN_PART_SIZE as u64, MIN_PART_SIZE as u64 + 1);
        assert_eq!(size % BLOCK_SIZE, 0);
        assert_eq!(count, 3);
        let mut etags = vec![None; 3];
        let mut early = false;
        for n in [3, 1, 2] {
            record_part(&mut etags, &mut early, Ok((n, Ok(PartOutcome::Etag(n.to_string()))))).unwrap();
        }
        assert_eq!(etags, ["1", "2", "3"].map(|s| Some(s.to_owned())));
        assert!(!early);
    }

    #[test]
    fn test_plan_concurrency_capped() {
        assert_eq!(plan_concurrency(64, 8 * 1024 * 1024), MAX_PART_CONCURRENCY);
        // 内存上界：256MB / 64MB = 4
        assert_eq!(plan_concurrency(8, 64 * 1024 * 1024), 4);
        // 再大的分片也至少留 1 条并发
        assert_eq!(plan_concurrency(8, 1024 * 1024 * 1024), 1);
    }
}
