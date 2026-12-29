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

## 连接

1. 打开[管理面板](http://127.0.0.1:8081/)，输入管理密钥，添加母账号并创建子账号。
2. 在 WebDAV 客户端中，用子账号连接 `http://127.0.0.1:8080/`。

请勿公开管理密钥或状态文件，后者含网盘 Cookie 和子账号密码。

[MIT 许可证](LICENSE)

原作者仓库：[chenqimiao/quarkdrive-webdav](https://github.com/chenqimiao/quarkdrive-webdav)
