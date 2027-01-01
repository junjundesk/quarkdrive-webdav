use std::env;
use std::path::PathBuf;
use std::sync::{Arc};
use std::time::Duration;
use anyhow::{bail, Context};
use clap::{Parser, Subcommand};
#[cfg(unix)]
use futures_util::stream::StreamExt;
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;
#[cfg(unix)]
use {signal_hook::consts::signal::*, signal_hook_tokio::Signals};

use cache::Cache;
use vfs::UploadMode;
use webdav::{AuthBackend, UserRuntime, WebDavServer};
use accounts::{AccountRegistry, RuntimeFactory};
use admin::AdminServer;

mod cache;
mod prefetch;
mod drive;
mod vfs;
mod webdav;
mod users;
mod accounts;
mod admin;
use tokio::time::interval;

#[derive(Parser, Debug)]
#[command(name = "quarkdrive-webdav", about, version, author)]
#[command(args_conflicts_with_subcommands = true)]
struct Opt {
    /// Listen host
    #[arg(long, env = "HOST", default_value = "0.0.0.0")]
    host: String,
    /// Listen port
    #[arg(short, env = "PORT", default_value = "8080")]
    port: u16,

    ///  drive client_secret
    #[arg(long, env = "QUARK_COOKIE")]
    quark_cookie: Option<String>,

    /// WebDAV authentication username
    #[arg(short = 'U', long, env = "WEBDAV_AUTH_USER")]
    auth_user: Option<String>,
    /// WebDAV authentication password
    #[arg(short = 'W', long, env = "WEBDAV_AUTH_PASSWORD")]
    auth_password: Option<String>,
    /// 多账号配置文件（JSON）。每个用户独立 Cookie / 根目录 / 只读权限；
    /// 指定后忽略 QUARK_COOKIE / WEBDAV_AUTH_USER / WEBDAV_AUTH_PASSWORD / WEBDAV_ROOT
    #[arg(long, env = "USERS_CONFIG")]
    users_config: Option<PathBuf>,
    /// 分发系统状态文件（JSON）：管理员 → 母账号（Cookie）→ 子账号（用户名/密码/目录/权限）。
    /// 指定后启用分发模式：WebDAV 只接受子账号登录，管理通过 --admin-addr 上的 REST API 进行
    #[arg(long, env = "STATE_FILE")]
    state_file: Option<PathBuf>,
    /// 管理端 HTTP API 监听地址（仅 STATE_FILE 模式生效）
    #[arg(long, env = "ADMIN_ADDR", default_value = "127.0.0.1:8081")]
    admin_addr: String,
    /// 管理端 Bearer 密钥（STATE_FILE 模式必填，可用 openssl rand -hex 24 生成）
    #[arg(long, env = "ADMIN_KEY")]
    admin_key: Option<String>,
    /// 显示在管理面板上的 WebDAV 对外地址，多个用英文逗号分隔
    #[arg(long, env = "PUBLIC_URL", default_value = "")]
    public_url: String,
    /// Automatically generate index.html
    #[arg(short = 'I', long)]
    auto_index: bool,
    /// Read/download buffer size in bytes, defaults to 10MB
    #[arg(short = 'S', long, default_value = "10485760")]
    read_buffer_size: usize,
    /// 上传路径：stream = 边收边传（客户端还在发，分片已经往夸克上传，全程不落盘）；
    /// buffer = 旧行为，全量写临时文件后再传。stream 需要 Content-Length，
    /// 拿不到时自动退回 buffer。
    #[arg(long, env = "UPLOAD_MODE", default_value = "stream")]
    upload_mode: String,

    /// 单文件分片并发数。0 或 1 = 串行，max = 8，受在途分片内存上限约束。
    #[arg(long, env = "UPLOAD_CONCURRENCY", default_value = "0", value_parser = vfs::parse_upload_concurrency)]
    upload_concurrency: usize,

    /// [已废弃] 保留只为兼容旧部署，上传路径不再读它。
    /// 流式上传的内存占用由分片大小 × 并发数决定，见 --upload-concurrency。
    #[arg(long, default_value = "16777216")]
    upload_buffer_size: usize,
    /// Directory entries cache size
    #[arg(long, default_value = "1000")]
    cache_size: u64,
    /// Directory entries cache expiration time in seconds
    #[arg(long, default_value = "600")]
    cache_ttl: u64,
    /// 目录列表的新鲜窗口（秒）。距上次拉取超过这么久，下次读到时按 fid 向夸克重查这一层
    /// 目录（只查这一层，不从根 DFS）；窗口内的请求仍吃缓存。
    /// 夸克 App / 网页 / 其它子账号新增的文件不经过本进程，只能靠重查发现。
    /// 0 = 每次读都重查；调大 = 更省 API 调用，但外部新增的文件更晚可见。
    #[arg(long, env = "DIR_REVALIDATE_SECS", default_value = "5")]
    dir_revalidate_secs: u64,
    /// 分块预取缓存的上限（MB）。见 prefetch.rs：播放器每隔十几秒换一条连接，
    /// 缓存配合单飞去重让新连接能命中上一条已经拉回（或在途）的块，实测把上游
    /// 放大比从 1.91× 压到 1.41×。
    /// 内存换带宽——远程播放（受家宽上行限制）时这笔买卖尤其划算。
    #[arg(long, env = "CHUNK_CACHE_MB", default_value = "128")]
    chunk_cache_mb: u64,
    /// Root directory path
    #[arg(long, env = "WEBDAV_ROOT", default_value = "/")]
    root: String,
    /// Delete file permanently instead of trashing it
    #[arg(long)]
    no_trash: bool,
    /// Enable read only mode
    #[arg(long)]
    read_only: bool,
    /// TLS certificate file path
    #[arg(long, env = "TLS_CERT")]
    tls_cert: Option<PathBuf>,
    /// TLS private key file path
    #[arg(long, env = "TLS_KEY")]
    tls_key: Option<PathBuf>,
    /// Prefix to be stripped off when handling request.
    #[arg(long, env = "WEBDAV_STRIP_PREFIX")]
    strip_prefix: Option<String>,
    /// Enable debug log
    #[arg(long)]
    debug: bool,
    /// Disable self auto upgrade
    #[arg(long)]
    no_self_upgrade: bool,
    /// Skip uploading same size file
    #[arg(long)]
    skip_upload_same_size: bool,
    /// Prefer downloading using HTTP protocol
    #[arg(long)]
    prefer_http_download: bool,
    /// Enable 302 redirect when possible
    #[arg(long)]
    redirect: bool,

    #[command(subcommand)]
    subcommands: Option<Commands>,

    #[arg(long, env = "REFRESH_CACHE_SECS_INTERVAL", default_value = "300")]
    refresh_cache_secs_interval: u64,

    /// Max seconds to wait for upload completion before returning early to client.
    /// If upload is still in progress after this timeout, return success to avoid
    /// client timeout while upload continues in the background.
    /// Set to 0 to wait indefinitely. Defaults to 280 seconds.
    #[arg(long, env = "UPLOAD_WAIT_TIMEOUT", default_value = "280")]
    upload_wait_timeout: u64,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Scan QRCode
    #[command(subcommand)]
    Qr(QrCommand),
}

#[derive(Subcommand, Debug)]
enum QrCommand {
    /// Scan QRCode login to get a token
    Login,
    /// Generate a QRCode
    Generate,
    /// Query the QRCode login result
    #[command(arg_required_else_help = true)]
    Query {
        /// Query parameter sid
        #[arg(long)]
        sid: String,
    },
}

pub fn start_periodic_invalidate(cache: Arc<Cache>, secs: u64) {
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(secs));
        loop {
            ticker.tick().await;
            cache.invalidate_all();
        }
    });
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let opt = Opt::parse();
    if env::var("RUST_LOG").is_err() {
        if opt.debug {
            unsafe { env::set_var("RUST_LOG", "quarkdrive_webdav=debug,reqwest=debug"); }
        } else {
            unsafe { env::set_var("RUST_LOG", "quarkdrive_webdav=info,reqwest=warn"); }
        }
    }
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_timer(tracing_subscriber::fmt::time::time())
        .init();

    let tls_config = match (opt.tls_cert.clone(), opt.tls_key.clone()) {
        (Some(cert), Some(key)) => Some((cert, key)),
        (None, None) => None,
        _ => bail!("tls-cert and tls-key must be specified together."),
    };

    let upload_mode = UploadMode::parse(&opt.upload_mode).ok_or_else(|| {
        anyhow::anyhow!(
            "--upload-mode 只能是 stream 或 buffer，收到: {}",
            opt.upload_mode
        )
    })?;
    info!(mode = ?upload_mode, concurrency = opt.upload_concurrency, "上传模式");

    // 构建全局运行时工厂（供多账号 / 分发系统共用）
    let factory = RuntimeFactory {
        cache_size: opt.cache_size,
        cache_ttl: opt.cache_ttl,
        dir_revalidate_secs: opt.dir_revalidate_secs,
        no_trash: opt.no_trash,
        force_read_only: opt.read_only,
        upload_buffer_size: opt.upload_buffer_size,
        skip_upload_same_size: opt.skip_upload_same_size,
        prefer_http_download: opt.prefer_http_download,
        upload_wait_timeout: opt.upload_wait_timeout,
        chunk_cache_mb: opt.chunk_cache_mb,
        read_buffer_size: opt.read_buffer_size,
        auto_index: opt.auto_index,
        redirect: opt.redirect,
        strip_prefix: opt.strip_prefix.clone(),
        upload_mode,
        upload_concurrency: opt.upload_concurrency,
    };

    let mut caches: Vec<Arc<Cache>> = Vec::new();
    let backend: AuthBackend;

    if let Some(state_path) = opt.state_file.clone() {
        // ===== 分发系统模式：管理员 / 母账号 / 子账号 =====
        let admin_key = opt
            .admin_key
            .clone()
            .filter(|k| !k.trim().is_empty())
            .context("STATE_FILE 模式下必须设置 --admin-key 或环境变量 ADMIN_KEY")?;
        let registry = AccountRegistry::load(state_path.clone(), factory)?;
        info!(state = %state_path.display(), "分发系统模式已启用");
        let admin = AdminServer {
            bind: opt.admin_addr.clone(),
            key: admin_key,
            registry: registry.clone(),
            public_urls: opt
                .public_url
                .split(',')
                .map(|u| u.trim().trim_end_matches('/').to_string())
                .filter(|u| !u.is_empty())
                .collect(),
        };
        tokio::spawn(async move {
            if let Err(e) = admin.serve().await {
                error!(error = %e, "admin server exited");
            }
        });
        // 周期性清理注册表内所有运行时的目录缓存
        {
            let reg = registry.clone();
            let secs = opt.refresh_cache_secs_interval;
            tokio::spawn(async move {
                let mut ticker = interval(Duration::from_secs(secs.max(1)));
                loop {
                    ticker.tick().await;
                    reg.invalidate_all_caches();
                }
            });
        }
        backend = AuthBackend::Registry(registry);
    } else if let Some(cfg_path) = opt.users_config.clone() {
        // ===== 静态多账号模式 =====
        let cfg = users::load_users_config(&cfg_path)?;
        info!(users = cfg.users.len(), path = %cfg_path.display(), "多账号模式已启用");
        let mut runtimes: Vec<UserRuntime> = Vec::new();
        for u in &cfg.users {
            let cookie_str = u.resolve_cookie()?;
            let read_only = opt.read_only || u.read_only;
            let (fs, handler) = factory.build(&cookie_str, u.root.clone(), read_only)?;
            info!(
                username = %u.username,
                root = %u.root,
                read_only,
                "user configured"
            );
            caches.push(Arc::new(fs.dir_cache.clone()));
            runtimes.push(UserRuntime {
                username: u.username.clone(),
                password: u.password.clone(),
                handler,
                fs,
            });
        }
        backend = AuthBackend::Static {
            users: Arc::new(runtimes),
            auth_required: true,
        };
    } else {
        // ===== 单账号模式（向后兼容）=====
        let auth_user = opt.auth_user.clone();
        let auth_password = opt.auth_password.clone();
        if (auth_user.is_some() && auth_password.is_none())
            || (auth_user.is_none() && auth_password.is_some())
        {
            bail!("auth-user and auth-password must be specified together.");
        }
        let cookie_str = opt.quark_cookie.clone().unwrap_or_else(|| {
            panic!("QUARK_COOKIE must be specified. Please set it in the environment or use --quark-cookie option, or use --users-config / --state-file.");
        });
        let (fs, handler) = factory.build(&cookie_str, opt.root.clone(), opt.read_only)?;
        caches.push(Arc::new(fs.dir_cache.clone()));
        let need_auth = auth_user.is_some() && auth_password.is_some();
        backend = AuthBackend::Static {
            users: Arc::new(vec![UserRuntime {
                username: auth_user.unwrap_or_default(),
                password: auth_password.unwrap_or_default(),
                handler,
                fs,
            }]),
            auth_required: need_auth,
        };
    }

    for c in &caches {
        start_periodic_invalidate(c.clone(), opt.refresh_cache_secs_interval);
    }
    debug!(
        read_buffer_size = opt.read_buffer_size,
        auto_index = opt.auto_index,
        "webdav handler initialized"
    );

    let server = WebDavServer {
        host: opt.host.clone(),
        port: opt.port,
        backend,
        tls_config,
        strip_prefix: opt.strip_prefix.clone(),
    };

    #[cfg(not(unix))]
    server.serve().await?;
    #[cfg(unix)]
    {
        let signals = Signals::new([SIGHUP])?;
        let handle = signals.handle();
        let signals_task = tokio::spawn(handle_signals(signals, caches, opt.state_file.clone()));

        server.serve().await?;

        // Terminate the signal stream.
        handle.close();
        signals_task.await?;
    }
    Ok(())
}

#[cfg(unix)]
async fn handle_signals(mut signals: Signals, dir_caches: Vec<Arc<Cache>>, state_file: Option<PathBuf>) {
    while let Some(signal) = signals.next().await {
        match signal {
            SIGHUP => {
                for c in &dir_caches {
                    c.invalidate_all();
                }
                info!(state_file = ?state_file, "directory cache invalidated by SIGHUP");
            }
            _ => unreachable!(),
        }
    }
}
