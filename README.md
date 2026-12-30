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

### 从旧镜像升级

镜像在 2026-12 之后加了两个会**直接导致服务起不来**的变化。从旧镜像升级时必须一起改，
否则容器会启动失败或立刻退出：

**1. 容器内 `app` 用户的 uid 变了（100 → 10001）**

旧镜像 `app` 是 uid 100，新镜像是 10001。数据目录如果还是旧属主，新进程没有权限读写
`/data`（实测 `ls` / `cat` / `touch` 全部 `Permission denied`），state 读不了也写不回去。

```bash
chown -R 10001:10001 /path/to/data    # 改属主，文件内容不动
```

uid 100 在宿主机上通常是别的系统用户（实测是 `dhcpcd`）。这不影响它——我们只改数据目录
的属主，不改系统用户。但如果 `/data` 里的东西还被别的服务以 uid 100 读，先确认一下。

**2. 新镜像有 `ENTRYPOINT`，会吃掉 `command:`**

```yaml
# ✗ 旧写法：command: 会被当成参数传给 ENTRYPOINT，
#    启动即报 `error: unrecognized subcommand '/bin/sh'`
services:
  webdav:
    image: ghcr.io/junjundesk/quarkdrive-webdav:latest
    command: ["/bin/sh", "-ec", "..."]

# ✓ 新写法：用 entrypoint: 整体覆盖
services:
  webdav:
    image: ghcr.io/junjundesk/quarkdrive-webdav:latest
    entrypoint: ["/bin/sh", "-ec", "..."]
```

新镜像的 `ENTRYPOINT` 是
`/bin/sh -c "crond && exec su-exec app:app quarkdrive-webdav \"$@\"" --`。
它已经处理了 cron 和降权，只有需要**从 secrets 文件读 `ADMIN_KEY`**（而不是从环境变量）
时才需要覆盖它——这时把 `crond` 和 `su-exec app:app` 也一起写上。

**升级步骤**

```bash
# 1. 备份 state 和 compose
cp -a data/state.json compose.yaml /path/to/backup/

# 2. 拉新镜像，确认 revision 是你要的 commit
docker pull ghcr.io/junjundesk/quarkdrive-webdav:latest
docker image inspect ghcr.io/junjundesk/quarkdrive-webdav:latest \
  --format '{{index .Config.Labels "org.opencontainers.image.revision"}}'

# 3. 改 compose（entrypoint:）+ 改数据目录属主
chown -R 10001:10001 data

# 4. 先用一个临时 project 演练，不碰生产：
#    复制 compose.yaml，把 image: 改成新 tag、command: 改成 entrypoint:、
#    去掉 ports: 和 container_name:，数据目录指向 state.json 的副本，
#    然后 up -d --no-build，确认能 healthy、能读 state、未认证 401。

# 5. 切换
docker compose up -d --no-build

# 6. 验证（管理面板 200 / WebDAV 未认证 401 / 上传后立刻 GET 能读到）
curl -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8081/     # 200
curl -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/     # 401
```

**回退**：旧镜像 tag 留着就能直接回退——`docker compose up -d` 之前把
`image:` 改回旧 tag，并把数据目录属主改回 100。

**不要在服务器上编译。** 镜像由 GitHub Actions 构建并推到 GHCR（`push` 到默认分支或
手动触发 `Docker` workflow），服务器只需要 `docker pull`。在服务器上跑 `cargo build`
会拉 1.3 GB 的 Rust 工具链镜像外加几百 MB 的 `target/`，而且编译出的二进制和 CI 验证过
的不是同一个。

## 源码运行（可选）

安装 [Rust](https://rustup.rs/) 并设置 `ADMIN_KEY` 后，在仓库根目录运行：

```bash
cargo run --release -- --host 127.0.0.1 --state-file "$HOME/.quarkdrive-webdav.json"
```

## 上传

默认边收边传：收到完整分片后就可以将它发往夸克，同时继续接收客户端的数据。
默认串行；需要单文件并发时，在 Compose 中设置 `UPLOAD_CONCURRENCY=max` 后重新创建容器，
或在命令行传 `--upload-concurrency max`。要退回串行，改为 `0` 并重新创建容器。

并行模式按顺序计算文件哈希，从第 2 片起在签名和 PUT 中携带相同的 `X-Oss-Hash-Ctx`，
分片可乱序完成，提交时按片号排序。多分片成功日志中的 `concurrency` 为并发上限，
`peak_puts` 为实际同时进行的分片 PUT 峰值；客户端上行较慢或分片数少时不一定跑满。

| 参数 | 默认 | 说明 |
|---|---|---|
| `--upload-mode` / `UPLOAD_MODE` | `stream` | `stream` = 边收边传；`buffer` = 全量写临时文件后再传（旧行为） |
| `--upload-concurrency` / `UPLOAD_CONCURRENCY` | `0` | 单文件分片并发数。0、1 为串行，2–8 为并行，`max` 表示 8 |
| `--skip-upload-same-size` | 关 | 大小相同就整文件跳过 |
| `--upload-wait-timeout` / `UPLOAD_WAIT_TIMEOUT` | `280` | 只对 `buffer` 模式生效：超过这个秒数就先回客户端，后台继续传 |

说明：

- `stream` 需要 `Content-Length`（macOS Finder 用 `X-Expected-Entity-Length`）。拿不到
  （chunked 传输）或带 `Content-Range` 的分段写入会自动退回落盘模式，不需要手动切。
- 单文件在途分片按 256 MiB 预算限制并发（例如每片 64 MiB 时最多 4 路），此外需要
  正在填充的一片及网络缓冲。进程内各文件共享 16 个分片上传槽位。落盘模式还需临时磁盘空间。
- 覆盖写时，`stream` 模式在**所有分片都上传成功之后**才删旧文件，客户端中途断线不会丢
  原文件。`buffer` 模式保持旧行为（先删再传），断线会丢原文件——`buffer` 是 `stream`
  出问题时的兜底路径，不是更安全的选项。
- 秒传（`up_hash` 命中）在流式模式下会在分片上传完之后才判定——命中时那几个分片
  白传了，但换来的是全程时间重叠。不想要这个代价可以用 `--upload-mode buffer`。
- 夸克的 `finish` 是异步的。上传成功后立即绕过缓存查询父目录首页，确认新文件的 ID、
  名称、大小和状态正确就返回；尚未可见时依次间隔 100、200、400、800 毫秒重查。
  **可见性检查总共最多 2 秒**（含查询耗时）。接口异常、无法区分新旧文件或首页未查到时，
  只等满剩余时间，不把已提交的上传判为失败。超时后立即 GET 仍可能短暂返回 404。

## 连接

1. 打开[管理面板](http://127.0.0.1:8081/)，输入管理密钥，添加母账号并创建子账号。
2. 在 WebDAV 客户端中，用子账号连接 `http://127.0.0.1:8080/`。

请勿公开管理密钥或状态文件，后者含网盘 Cookie 和子账号密码。

[MIT 许可证](LICENSE)

原作者仓库：[chenqimiao/quarkdrive-webdav](https://github.com/chenqimiao/quarkdrive-webdav)
