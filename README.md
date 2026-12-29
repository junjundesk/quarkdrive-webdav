# quarkdrive-webdav
夸克网盘 WebDAV 服务

[![Docker Image](https://img.shields.io/badge/version-latest-blue)](https://ghcr.io/chenqimiao/quarkdrive-webdav)
[![Crates.io](https://img.shields.io/crates/v/quarkdrive-webdav.svg)](https://crates.io/crates/quarkdrive-webdav)

 
 ## 核心特性
- 🐳 Docker 容器化部署 - 快速启动，零环境依赖，无需繁琐配置即可完成部署
- 📦 二进制包 + 命令行启动 - 支持直接下载二进制包，通过命令行快速启动，部署方式灵活多样
- 🌱 极致轻量级运行 - 仅需约 10MB 内存占用，低资源消耗特性使其可流畅运行在低配置环境中
- 🔄 NAS 与云盘双向同步 - 支持 NAS 与云盘间文件基于WebDAV协议的备份、下载、上传操作
- 🎬 云盘影音无缝播放 - 完美适配  [Infuse](https://firecore.com/infuse)、[nPlayer](https://nplayer.com) 等支持 WebDAV 协议的客户端 App直接播放云盘内容



如果项目对你有帮助，欢迎 Star 或者赞助我，以支持本项目的继续开发

## 支付码

<p align="center">
  <img src="https://github.com/chenqimiao/chenqimiao/raw/main/pic/alipay.JPG" alt="alipay" width="400" height="400" style="margin-right: 40px;"/>
  <img src="https://github.com/chenqimiao/chenqimiao/raw/main/pic/wechat_pay.JPG" alt="wechat_pay" width="400" height="400"/>
</p>

## 💖 鸣谢捐赠

衷心感谢以下朋友的支持，正是你们的鼓励让本项目得以持续迭代 🙏

| 日期 | 渠道 | 捐赠者 | 金额 |
| :---: | :---: | :---: | :---: |
| 2026-09-22 | WeChat | 5*m | ¥10.00 |
| 2026-06-06 | WeChat | J\*o | ¥100.00 |
| 2026-03-26 | WeChat | M\*u | ¥50.00 |
| 2026-03-25 | WeChat | \*途 | ¥10.00 |
| 2025-08-06 | WeChat | \*平 | ¥18.50 |
| 2025-05-04 | WeChat | L\*s | ¥100.00 |
| 2025-01-07 | WeChat | \*良 | ¥25.00 |
| **合计** |  | **6 位** | **¥313.50** |


> **Note**
>
> 本项目作者没有上传需求, 所以上传实现较为简单，测试场景不能全部覆盖，后续会慢慢优化

## 二进制安装

### 从 GitHub Releases 下载

可以从 [GitHub Releases](https://github.com/chenqimiao/quarkdrive-webdav/releases) 页面下载预先构建的二进制包，支持 Linux、macOS、Windows 多平台。

### 通过 Cargo 安装

如果已安装 [Rust](https://www.rust-lang.org/tools/install) 工具链，可以直接通过 Cargo 安装：

```bash
cargo install quarkdrive-webdav
```

## 命令行启动

```bash
quarkdrive-webdav --quark-cookie '你的cookie' -U '用户名' -W '密码' -p 8080
```


## Docker 

### docker run
```bash
docker run -d --name=quarkdrive-webdav --restart=unless-stopped -p 8080:8080 \
  -e QUARK_COOKIE='your quark cookie' \
  -e WEBDAV_AUTH_USER=admin \
  -e WEBDAV_AUTH_PASSWORD=admin \
  ghcr.io/chenqimiao/quarkdrive-webdav:latest
```

### docker compose

```yaml
version: '3.8'
services:
  quarkdrive-webdav:
    image: ghcr.io/chenqimiao/quarkdrive-webdav:latest
    container_name: quarkdrive-webdav
    restart: unless-stopped
    ports:
      - "8080:8080"
    environment:
      - QUARK_COOKIE=your quark cookie
      - WEBDAV_AUTH_USER=admin
      - WEBDAV_AUTH_PASSWORD=admin
```

其中，`QUARK_COOKIE` 环境变量为你的夸克云盘 `cookie`，`WEBDAV_AUTH_USER`
和 `WEBDAV_AUTH_PASSWORD` 为连接 WebDAV 服务的用户名和密码。



启动后，用webdav客户端或者浏览器连接http://nas地址:8080 即可


## 🚨 免责声明

本项目仅供学习和研究目的，不得用于任何商业活动。用户在使用本项目时应遵守所在地区的法律法规，对于违法使用所导致的后果，本项目及作者不承担任何责任。
本项目可能存在未知的缺陷和风险（包括但不限于设备损坏和账号封禁等），使用者应自行承担使用本项目所产生的所有风险及责任。
作者不保证本项目的准确性、完整性、及时性、可靠性，也不承担任何因使用本项目而产生的任何损失或损害责任。
使用本项目即表示您已阅读并同意本免责声明的全部内容。

## 多账号模式（每个用户独立 Cookie / 目录 / 权限）

通过 `--users-config <path>`（环境变量 `USERS_CONFIG`）加载 JSON 配置文件，即可在一个进程内挂载多个夸克账号，每个用户拥有独立的 WebDAV 凭据、根目录和只读权限。

```json
{
  "users": [
    {
      "username": "alice",
      "password": "s3cret",
      "cookie": "b-user-id=...; ctoken=...",
      "root": "/",
      "read_only": false
    },
    {
      "username": "bob",
      "password": "s3cret2",
      "cookie_file": "/run/secrets/bob-cookie.txt",
      "root": "/影视",
      "read_only": true
    }
  ]
}
```

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `username` | 是 | WebDAV 登录用户名（不可重复） |
| `password` | 是 | WebDAV 登录密码 |
| `cookie` | 二选一 | 夸克网盘 Cookie 字符串 |
| `cookie_file` | 二选一 | 存放 Cookie 的文件路径（内容即 Cookie） |
| `root` | 否 | 该用户可见的根目录，默认 `/`，必须以 `/` 开头 |
| `read_only` | 否 | 该用户只读，默认 `false`（全局 `--read-only` 为真时所有用户强制只读） |

示例：

```bash
quarkdrive-webdav --users-config /etc/quarkdrive/users.json -p 8080
```

说明：

- 启用多账号后忽略 `QUARK_COOKIE` / `WEBDAV_AUTH_USER` / `WEBDAV_AUTH_PASSWORD` / `WEBDAV_ROOT`；
- 其余全局参数（缓存、上传、`--strip-prefix`、`--auto-index` 等）对所有用户生效；
- 每个用户的 `/` 映射到各自 `root` 对应的夸克目录，互相隔离、无法访问别人的目录；
- Docker 挂载配置文件和 Cookie 文件即可，例如：

```yaml
services:
  quarkdrive-webdav:
    image: ghcr.io/chenqimiao/quarkdrive-webdav:latest
    ports:
      - "8080:8080"
    volumes:
      - ./users.json:/etc/quarkdrive/users.json:ro
      - ./secrets:/run/secrets:ro
    command: ["--users-config", "/etc/quarkdrive/users.json"]
```

## 分发系统（管理员 → 母账号 → 子账号）

通过 `--state-file <path>`（环境变量 `STATE_FILE`）启用分发模式：一个进程内管理多个母账号（夸克网盘 Cookie），每个母账号下可分配多个子账号，子账号独立设置 **可见根目录** 与 **权限（只读 / 读写）**。配置持久化在状态 JSON 文件中，支持热更新（改动即时生效，无需重启）。

```bash
quarkdrive-webdav   --state-file /etc/quarkdrive/state.json   --admin-addr 127.0.0.1:8081   --admin-key  <随机密钥，如 openssl rand -hex 24>   -p 8080
```

- **WebDAV 端口**（`-p`）：只接受子账号登录（HTTP Basic Auth），按子账号映射到所属母账号的网盘目录
- **管理端口**（`--admin-addr`，默认 `127.0.0.1:8081`）：管理面板 + REST API，需要 `Authorization: Bearer <admin-key>`
- 打开 `http://<admin-addr>/` 即为管理面板：添加/删除母账号、更换 Cookie、给母账号分配子账号、切换只读/读写、启用/禁用、改密码
- 子账号密码默认隐藏。管理员点击「显密」可查看当前密码，点击「隐藏」、切换到其他标签页或等待 30 秒后会重新隐藏。「复制密码」无需先显密；「复制连接」只复制地址和用户名。
- 管理密钥可用于读取子账号明文密码，请妥善保管。远程访问管理面板时请使用 HTTPS。
- 权限说明：
  - `readwrite`（读写）：可读写、上传、删除、复制、移动
  - `readonly`（只读）：所有写操作返回 403
  - 全局 `--read-only` 为真时所有子账号强制只读

### 管理 API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 全部母账号 + 子账号（Cookie 脱敏，不返回密码） |
| GET | `/api/users` | 子账号扁平列表（不返回密码） |
| GET | `/api/children/{id}/password` | 读取指定子账号的当前密码，返回 `{"password":"..."}`（禁止缓存） |
| POST | `/api/masters` | 新增母账号 `{name, cookie}` |
| PATCH | `/api/masters/{id}` | 改名称 / 换 Cookie / 启停 `{name?, cookie?, enabled?}` |
| DELETE | `/api/masters/{id}` | 删除母账号（连带子账号） |
| POST | `/api/masters/{id}/children` | 新增子账号 `{username, password, root?, permission?, enabled?}` |
| PATCH | `/api/children/{id}` | 改子账号 `{username?, password?, root?, permission?, enabled?}` |
| DELETE | `/api/children/{id}` | 删除子账号 |

示例：

```bash
# 添加母账号
curl -X POST http://127.0.0.1:8081/api/masters   -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json'   -d '{"name":"主账号A","cookie":"b-user-id=...; ctoken=..."}'

# 在母账号下添加子账号（只读、只能看 /影视）
curl -X POST http://127.0.0.1:8081/api/masters/<master_id>/children   -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json'   -d '{"username":"bob","password":"secret","root":"/影视","permission":"readonly"}'

# 修改子账号权限为读写
curl -X PATCH http://127.0.0.1:8081/api/children/<child_id>   -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json'   -d '{"permission":"readwrite"}'
```

子账号的 `root` 相对于母账号网盘根目录，子账号的 `/` 即映射到该目录，互相隔离。

## 同账号秒复制（WebDAV COPY）

在同一母账号内复制文件或文件夹时，`COPY` 请求直接调用夸克云端 `/file/copy` 接口（服务端复制，不经过本地下载/上传），**大文件也是秒级完成**（实测 616MB 文件约 1 秒）。支持：

- 文件与整个文件夹复制
- `Destination` 支持完整 URL 或路径
- `Overwrite: F` 目标存在返回 412；`Overwrite: T` 覆盖后返回 204；新建返回 201
- 目标文件名与源不同时自动重命名
- 只读子账号返回 403；目标父目录不存在返回 409
