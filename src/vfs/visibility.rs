//! `finish` 成功时文件不一定已进入目录。PUT 完立即 GET 要能按名字找到本次上传的文件。
use crate::drive::{QuarkDrive, QuarkFile, model::QuarkFiles};
use tokio::time::{Duration, Instant, sleep_until, timeout_at};
use tracing::debug;

const MAX_WAIT: Duration = Duration::from_secs(2);

pub(super) async fn wait_until_visible(
    drive: &QuarkDrive,
    uploaded: &QuarkFile,
    old_fid: Option<&str>,
) {
    let start = Instant::now();
    let visible = wait_with_probe(uploaded, old_fid, || async {
        // 绕过目录缓存和本地上传占位。只查首页，不将局部列表写回缓存；
        // 大目录中若新文件不在首页，仍按原来的 2 秒兜底，不逐页扫描。
        let (files, _) = drive
            .get_files_by_pdir_fid(&uploaded.pdir_fid, 1, 100)
            .await?;
        Ok(files)
    })
    .await;
    debug!(visible, wait_ms = start.elapsed().as_millis(), "upload visibility check");
}

async fn wait_with_probe<F>(
    uploaded: &QuarkFile,
    old_fid: Option<&str>,
    mut probe: impl FnMut() -> F,
) -> bool
where
    F: Future<Output = anyhow::Result<Option<QuarkFiles>>> + Send,
{
    let deadline = Instant::now() + MAX_WAIT;
    // 无法区分新旧文件时，不凭同名、同大小提前确认覆盖成功。
    if !uploaded.fid.is_empty() && old_fid != Some(uploaded.fid.as_str()) {
        for delay_ms in [0, 100, 200, 400, 800] {
            let next = Instant::now() + Duration::from_millis(delay_ms);
            if next >= deadline {
                break;
            }
            if delay_ms != 0 {
                sleep_until(next).await;
            }
            // 整个请求（包括 HTTP 中间件内部重试）也计入同一个预算。
            let Ok(Ok(Some(files))) = timeout_at(deadline, probe()).await else {
                break;
            };
            // 与 find_in_cache 一致，以第一个同名条目为准，不能跳过仍排在前面的旧文件。
            let found = files.list.iter().find(|f| f.file_name == uploaded.file_name);
            if found.is_some_and(|f| {
                f.fid == uploaded.fid
                    && f.pdir_fid == uploaded.pdir_fid
                    && f.size == uploaded.size
                    && f.file
                    && !f.dir
                    && f.status == 1
            }) {
                return true;
            }
        }
    }
    // 查询失败或尚未可见不能让已提交的上传失败，也不能再额外等两秒。
    sleep_until(deadline).await;
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uploaded() -> QuarkFile {
        QuarkFile {
            fid: "new".into(),
            file_name: "test.bin".into(),
            pdir_fid: "parent".into(),
            file: true,
            dir: false,
            ..QuarkFile::new_root()
        }
    }

    fn page(list: Vec<QuarkFile>) -> Option<QuarkFiles> {
        Some(QuarkFiles { total: list.len() as u32, list })
    }

    #[tokio::test(start_paused = true)]
    async fn visible_empty_file_returns_immediately() {
        let file = uploaded();
        let start = Instant::now();
        assert!(wait_with_probe(&file, None, || async { Ok(page(vec![file.clone()])) }).await);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn overwrite_waits_for_the_correct_version_and_size() {
        let file = QuarkFile { size: 19, ..uploaded() };
        let start = Instant::now();
        let mut calls = Vec::new();
        let visible = wait_with_probe(&file, Some("old"), || {
            calls.push(start.elapsed().as_millis());
            let entries = match calls.len() {
                1 => vec![],
                2 => vec![QuarkFile { fid: "old".into(), ..file.clone() }, file.clone()],
                3 => vec![QuarkFile { size: 0, ..file.clone() }],
                4 => vec![QuarkFile { status: 0, ..file.clone() }],
                _ => vec![file.clone()],
            };
            std::future::ready(Ok(page(entries)))
        })
        .await;
        assert!(visible);
        assert_eq!(calls, [0, 100, 300, 700, 1500]);
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_or_reused_id_cannot_confirm_an_overwrite() {
        for fid in ["", "old"] {
            let file = QuarkFile { fid: fid.into(), ..uploaded() };
            let start = Instant::now();
            assert!(!wait_with_probe(&file, Some("old"), || async { unreachable!() }).await);
            assert_eq!(start.elapsed(), MAX_WAIT);
        }
    }

    // 不接触真实网盘：首次目录读取缓存空目录，finish 后第一次仍然为空，第二次才有文件。
    #[tokio::test]
    async fn put_then_get_bypasses_stale_cache_and_refreshes_the_parent() {
        use crate::{drive::DriveConfig, vfs::QuarkDriveFileSystem};
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
        use hyper_util::rt::TokioIo;
        use serde_json::json;
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let mock = service_fn(move |req: Request<Incoming>| {
            let count = count.clone();
            async move {
                let path = req.uri().path().to_owned();
                req.into_body().collect().await.unwrap();
                let mut response = json!({"status":200,"code":0,"message":"ok","timestamp":0,
                    "data":{},"metadata":{}});
                match path.as_str() {
                    "/1/clouddrive/file/sort" => {
                        let mut entries = vec![];
                        if count.fetch_add(1, Ordering::SeqCst) >= 2 {
                            entries.push(QuarkFile {
                                pdir_fid: "0".into(),
                                size: 3,
                                download_url: Some(format!("http://{addr}/data")),
                                ..uploaded()
                            });
                        }
                        let n = entries.len();
                        response["data"] = json!({"list":entries});
                        response["metadata"] = json!({"_total":n,"_count":n,"_page":1});
                    }
                    "/1/clouddrive/file/upload/pre" => {
                        response["data"] = json!({"finish":true,"fid":"new","task_id":"task",
                            "obj_key":"key","bucket":"","auth_info":"","upload_url":"",
                            "format_type":"","auth_info_expried":0,
                            "callback":{"callbackUrl":"","callbackBody":""}});
                        response["metadata"] = json!({"part_size":4194304,"part_thread":1});
                    }
                    "/1/clouddrive/file/upload/finish" => {}
                    "/data" => return Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from_static(b"abc")))),
                    _ => panic!("unexpected request: {path}"),
                }
                Ok(Response::new(Full::new(Bytes::from(response.to_string()))))
            }
        });
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let conn = http1::Builder::new().serve_connection(TokioIo::new(stream), mock.clone());
                tokio::spawn(conn);
            }
        });
        let drive = QuarkDrive::new(DriveConfig {
            api_base_url: format!("http://{addr}"),
            cookie: Default::default(),
        }).unwrap();
        let fs = QuarkDriveFileSystem::new(drive, "/".into(), 100, 600).unwrap();
        let dav = dav_server::DavHandler::builder().filesystem(Box::new(fs)).build_handler();
        let put = Request::put("/test.bin").header("Content-Length", "3")
            .body(Full::new(Bytes::from_static(b"abc"))).unwrap();
        assert_eq!(dav.handle(put).await.status(), 201);
        assert_eq!(reads.load(Ordering::SeqCst), 3);
        let get = Request::get("/test.bin").body(Full::new(Bytes::new())).unwrap();
        let response = dav.handle(get).await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "abc");
        assert_eq!(reads.load(Ordering::SeqCst), 4);
        server.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn missing_file_failed_request_and_slow_request_share_one_deadline() {
        for scenario in ["missing", "error", "slow"] {
            let start = Instant::now();
            let mut calls = 0;
            let visible = wait_with_probe(&uploaded(), None, || {
                calls += 1;
                async move {
                    match scenario {
                        "error" => anyhow::bail!("offline"),
                        "slow" => tokio::time::sleep(Duration::from_secs(30)).await,
                        _ => {}
                    }
                    Ok(page(vec![]))
                }
            })
            .await;
            assert!(!visible);
            assert_eq!(calls, if scenario == "missing" { 5 } else { 1 });
            assert_eq!(start.elapsed(), MAX_WAIT);
        }
    }
}
