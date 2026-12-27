# 叠号 · 服务器版（B/S）

本 fork 把原本的 Tauri 桌面端改造成 **浏览器访问的服务器版**：后端核心（账号协议、群聊、存储、
代理池、笔记）原样复用，外壳换成 HTTP 服务 + 浏览器 UI。

## 架构

```
浏览器 ──HTTPS/WS──> nginx ──> maam-server (axum, 127.0.0.1:8787)
                                ├─ 静态前端 (dist/)
                                ├─ POST /api/cmd/<命令>   ← 195 个原 tauri 命令
                                ├─ GET  /ws               ← 原 app.emit 事件推送
                                ├─ 账号浏览器内核 (CDP Chromium)  ← 后续阶段
                                └─ 数据目录 (SQLite + Cookie Jar + 浏览器 Profile)
```

- `src-tauri/crates/tauri`：**tauri 兼容层**（AppHandle/Webview/State/Emitter/async_runtime），
  让 14 万行原有 Rust 代码在无桌面环境下编译；事件走 broadcast 通道，由 `/ws` 推给浏览器。
- `src-tauri/crates/tauri-build`：构建脚本占位，把目标当作「非桌面（mobile 形态）」编译路径。
- `src-tauri/crates/tauri-plugin-notification`：通知改为事件广播，浏览器端可弹系统通知。
- `src-tauri/src/server_mobile.rs`：服务器版「账号会话桥」——Cookie Jar、设备身份、
  HTTP 转发等，对应原 Android/iOS 原生桥的接口。
- `src-tauri/src/server_rt/`：axum 服务、登录鉴权、命令分发（`dispatch.rs` 自动生成）、
  事件 WebSocket、账号浏览器层（`browser.rs`）。
- `src/server_bridge/`：前端 `invoke`/`listen` 的浏览器实现（vite 别名替换 `@tauri-apps/api`）。
- `src-tauri/scripts/gen_server_dispatch.py`：从 `src/lib.rs` 的 `#[tauri::command]` 生成命令分发器。

## 构建

```bash
npm ci && npm run build                 # 前端 -> dist/
cd src-tauri && cargo build --release --features server
# 产物：src-tauri/target/release/multi-agent-account-manager
```

## 运行

```bash
MAAM_DATA_DIR=/opt/maam/data \
MAAM_STATIC_DIR=/opt/maam/web \
MAAM_BIND=127.0.0.1:8787 \
MAAM_PASSWORD='<访问密码>' \      # 或写在 <data_dir>/password.txt（0600）
MAAM_SECURE_COOKIES=1 \
/opt/maam/bin/maam-server
```

- 首次打开 `https://<domain>/login` 输入访问密码；会话 Cookie 为 HttpOnly，
  会话表持久化在 `<data_dir>/sessions.json`。
- `/healthz` 返回 `ok`（免登录，供探活用）。
- 账号 Cookie 以 `cookie-jars/<uuid>.json` 存于数据目录，由「导入 Cookie」写入。

## 部署

见 `deploy/`：`maam.service`（systemd）、`nginx/maam.example.com.conf`（反代 + CF 网段白名单）、
`deploy.sh`（备份 → 覆盖 → 重启 → 公网自检）。

```bash
DEPLOY_HOST=root@<host> DEPLOY_PORT=<port> DEPLOY_KEY=~/.ssh/<key> \
DOMAIN=<domain> bash deploy/deploy.sh --build
```

## 当前进度 / 路线

- [x] 服务器可编译运行：登录、快照、命令分发、事件 WebSocket、静态前端
- [x] Cookie 导入 + Cookie Jar（协议型平台可接入）
- [ ] 服务端账号浏览器（CDP Chromium）：登录流程、页面身份/额度探测、画面串流到浏览器
      （`server_rt/browser.rs` 的 `open_account_session` 是入口；未完成前该命令返回提示，账号仍可用 Cookie 导入）
- [ ] 附件上传/下载在浏览器端的完整适配
