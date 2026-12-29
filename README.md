# quarkdrive-webdav

通过 WebDAV 访问多个夸克网盘。可为每个子账号指定目录，并设置只读或读写权限。

## Docker 部署

本仓库镜像支持 AMD64 和 ARM64。在 Bash 中设置管理密钥，再任选一种方式启动：

```bash
read -rsp '设置管理密钥：' ADMIN_KEY; echo
export ADMIN_KEY
```

### Docker Run（无需下载源码）

```bash
docker run -d --name quarkdrive-webdav --restart unless-stopped \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:8081:8081 \
  -e ADMIN_KEY -e ADMIN_ADDR=0.0.0.0:8081 \
  -e STATE_FILE=/data/state.json -v quarkdrive-data:/data \
  ghcr.io/junjundesk/quarkdrive-webdav:latest
```

### Docker Compose

使用本仓库的 [compose.yaml](compose.yaml)：

```bash
git clone https://github.com/junjundesk/quarkdrive-webdav.git
cd quarkdrive-webdav
docker compose up -d
```

两种方式都将账号数据保存在 Docker 数据卷中，默认仅允许本机访问。

## 源码运行（可选）

安装 [Rust](https://rustup.rs/) 并设置 `ADMIN_KEY` 后，在仓库根目录运行：

```bash
cargo run --release -- --host 127.0.0.1 --state-file "$HOME/.quarkdrive-webdav.json"
```

## 上传

上传是「边收边传」：客户端的 body 还在发，分片就已经在往夸克上传了，全程不落本地磁盘。
总耗时是 `max(客户端发, 夸克收)`，而不是两者相加。

> **分片并发目前不可用。** 下载侧的实测（单流约 10 Mbps、4 并发 300 Mbps）说明并发
> 理论上收益巨大，但夸克 OSS 的 multipart 拒绝并发分片：第 2 片及之后返回
> `NoHashContext`（"Has No Hash Context in Parallel Multipart file"）。这个限制与
> `up_hash` 的调用顺序无关——`buffer` 模式（`up_hash` 在分片之前）同样失败。
> 所以默认串行；`--upload-concurrency` 保留为开关，等后端放开后再启用。

| 参数 | 默认 | 说明 |
|---|---|---|
| `--upload-mode` / `UPLOAD_MODE` | `stream` | `stream` = 边收边传；`buffer` = 全量写临时文件后再传（旧行为） |
| `--upload-concurrency` / `UPLOAD_CONCURRENCY` | `0` | 分片并发数。**0 = 串行**，上限 8。并发目前不可用，见下 |
| `--skip-upload-same-size` | 关 | 大小相同就整文件跳过 |
| `--upload-wait-timeout` / `UPLOAD_WAIT_TIMEOUT` | `280` | 只对 `buffer` 模式生效：超过这个秒数就先回客户端，后台继续传 |

说明：

- `stream` 需要 `Content-Length`（macOS Finder 用 `X-Expected-Entity-Length`）。拿不到
  （chunked 传输）或带 `Content-Range` 的分段写入会自动退回落盘模式，不需要手动切。
- 流式模式下内存占用 ≈ 并发数 × 分片大小（上限 256 MB）；落盘模式需要一块等于文件
  大小的本地磁盘空间。
- 覆盖写时，`stream` 模式在**所有分片都上传成功之后**才删旧文件，客户端中途断线不会丢
  原文件。`buffer` 模式保持旧行为（先删再传），断线会丢原文件——`buffer` 是 `stream`
  出问题时的兜底路径，不是更安全的选项。
- 秒传（`up_hash` 命中）在流式模式下会在分片上传完之后才判定——命中时那几个分片
  白传了，但换来的是全程时间重叠。不想要这个代价可以用 `--upload-mode buffer`。
- 上传成功后会等 2 秒再返回。夸克的 `finish` 是异步的，返回成功时文件可能还没进目录，
  立刻 GET 会拿到 404。这 2 秒必须在响应路径上，不能挪到后台。

## 连接

1. 打开[管理面板](http://127.0.0.1:8081/)，输入管理密钥，添加母账号并创建子账号。
2. 在 WebDAV 客户端中，用子账号连接 `http://127.0.0.1:8080/`。

请勿公开管理密钥或状态文件，后者含网盘 Cookie 和子账号密码。

[MIT 许可证](LICENSE)

原作者仓库：[chenqimiao/quarkdrive-webdav](https://github.com/chenqimiao/quarkdrive-webdav)
