use std::env;
use std::path::PathBuf;
use std::sync::{Arc};
use std::time::Duration;
use anyhow::bail;
use clap::{Parser, Subcommand};
use dashmap::DashMap;
use dav_server::{memls::MemLs, DavHandler};
#[cfg(unix)]
use futures_util::stream::StreamExt;
use tracing::{debug, info};
use tracing_subscriber::EnvFilter;
#[cfg(unix)]
use {signal_hook::consts::signal::*, signal_hook_tokio::Signals};

use cache::Cache;
use drive::*;
use vfs::QuarkDriveFileSystem;
use webdav::{UserRuntime, WebDavServer};

mod cache;
mod prefetch;
mod drive;
mod vfs;
mod webdav;
mod users;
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
    /// Automatically generate index.html
    #[arg(short = 'I', long)]
    auto_index: bool,
    /// Read/download buffer size in bytes, defaults to 10MB
    #[arg(short = 'S', long, default_value = "10485760")]
    read_buffer_size: usize,
    /// Upload buffer size in bytes, defaults to 16MB
    #[arg(long, default_value = "16777216")]
    upload_buffer_size: usize,
    /// Directory entries cache size
    #[arg(long, default_value = "1000")]
    cache_size: u64,
    /// Directory entries cache expiration time in seconds
    #[arg(long, default_value = "600")]
    cache_ttl: u64,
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

    // 多账号模式：每个用户一份 QuarkDrive + FileSystem + DavHandler
    // 单账号模式：沿用原有 --quark-cookie / --auth-user / --auth-password / --root 参数
    let mut runtimes: Vec<UserRuntime> = Vec::new();
    let mut caches: Vec<Arc<Cache>> = Vec::new();
    let auth_required: bool;

    if let Some(cfg_path) = opt.users_config.clone() {
        let cfg = users::load_users_config(&cfg_path)?;
        info!(users = cfg.users.len(), path = %cfg_path.display(), "多账号模式已启用");
        for u in &cfg.users {
            let cookie_str = u.resolve_cookie()?;
            let read_only = opt.read_only || u.read_only;
            let (fs, handler) =
                build_user_runtime(&opt, &cookie_str, u.root.clone(), read_only)?;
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
        auth_required = true;
    } else {
        let auth_user = opt.auth_user.clone();
        let auth_password = opt.auth_password.clone();
        if (auth_user.is_some() && auth_password.is_none())
            || (auth_user.is_none() && auth_password.is_some())
        {
            bail!("auth-user and auth-password must be specified together.");
        }
        let cookie_str = opt.quark_cookie.clone().unwrap_or_else(|| {
            panic!("QUARK_COOKIE must be specified. Please set it in the environment or use --quark-cookie option, or use --users-config for multi-account mode.");
        });
        let (fs, handler) =
            build_user_runtime(&opt, &cookie_str, opt.root.clone(), opt.read_only)?;
        caches.push(Arc::new(fs.dir_cache.clone()));
        let need_auth = auth_user.is_some() && auth_password.is_some();
        runtimes.push(UserRuntime {
            username: auth_user.unwrap_or_default(),
            password: auth_password.unwrap_or_default(),
            handler,
            fs,
        });
        auth_required = need_auth;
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
        users: Arc::new(runtimes),
        auth_required,
        tls_config,
        strip_prefix: opt.strip_prefix.clone(),
    };

    #[cfg(not(unix))]
    server.serve().await?;
    #[cfg(unix)]
    {
        let signals = Signals::new([SIGHUP])?;
        let handle = signals.handle();
        let signals_task = tokio::spawn(handle_signals(signals, caches));

        server.serve().await?;

        // Terminate the signal stream.
        handle.close();
        signals_task.await?;
    }
    Ok(())
}

/// 根据 Cookie / 根目录 / 只读开关构建一个用户实例的 FileSystem 与 DavHandler。
/// 其余全局参数（缓存、上传、strip_prefix 等）沿用命令行配置。
fn build_user_runtime(
    opt: &Opt,
    cookie_str: &str,
    root: String,
    read_only: bool,
) -> anyhow::Result<(QuarkDriveFileSystem, DavHandler)> {
    let init_cookie = Arc::new(DashMap::new());
    for pair in cookie_str.split(';') {
        if let Some((k, v)) = pair.trim().split_once('=') {
            init_cookie.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    let drive_config = DriveConfig {
        api_base_url: "https://drive.quark.cn".to_string(),
        cookie: init_cookie,
    };
    let drive = QuarkDrive::new(drive_config)?;
    let mut fs = QuarkDriveFileSystem::new(drive, root, opt.cache_size, opt.cache_ttl)?;
    fs.set_no_trash(opt.no_trash)
        .set_read_only(read_only)
        .set_upload_buffer_size(opt.upload_buffer_size)
        .set_skip_upload_same_size(opt.skip_upload_same_size)
        .set_prefer_http_download(opt.prefer_http_download)
        .set_upload_wait_timeout(opt.upload_wait_timeout)
        .set_chunk_cache_bytes(opt.chunk_cache_mb * 1024 * 1024);
    let mut dav_server_builder = DavHandler::builder()
        .filesystem(Box::new(fs.clone()))
        .locksystem(MemLs::new())
        .read_buf_size(opt.read_buffer_size)
        .autoindex(opt.auto_index)
        .redirect(opt.redirect);
    if let Some(prefix) = &opt.strip_prefix {
        dav_server_builder = dav_server_builder.strip_prefix(prefix.clone());
    }
    let handler = dav_server_builder.build_handler();
    Ok((fs, handler))
}

#[cfg(unix)]
async fn handle_signals(mut signals: Signals, dir_caches: Vec<Arc<Cache>>) {
    while let Some(signal) = signals.next().await {
        match signal {
            SIGHUP => {
                for c in &dir_caches {
                    c.invalidate_all();
                }
                info!("directory cache invalidated by SIGHUP");
            }
            _ => unreachable!(),
        }
    }
}
