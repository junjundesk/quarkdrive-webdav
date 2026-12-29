# quarkdrive-webdav

通过 WebDAV 访问多个夸克网盘。可为每个子账号指定目录，并设置只读或读写权限。

## 本地启动

镜像：`ghcr.io/junjundesk/quarkdrive-webdav:latest`（AMD64 / ARM64）。
在仓库根目录用 Bash 运行：

```bash
read -rsp '设置管理密钥：' ADMIN_KEY; echo
export ADMIN_KEY
docker compose up -d
```

也可用 [Rust](https://rustup.rs/) 直接运行：`cargo run --release -- --host 127.0.0.1 --state-file "$HOME/.quarkdrive-webdav.json"`。

1. 打开[管理面板](http://127.0.0.1:8081/)，输入管理密钥，添加母账号并创建子账号。
2. 在 WebDAV 客户端中，用子账号连接 `http://127.0.0.1:8080/`。

请勿公开管理密钥或状态文件，后者含网盘 Cookie 和子账号密码。

[上游项目](https://github.com/chenqimiao/quarkdrive-webdav) · [MIT 许可证](LICENSE)
