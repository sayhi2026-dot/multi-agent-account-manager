# 叠号 · 服务器版（B/S）

本 fork 把原本的 Tauri 桌面端改造成 **浏览器访问的服务器版**：后端核心（账号协议、群聊、存储、
代理池、笔记）原样复用，外壳换成 HTTP 服务 + 浏览器 UI。

## 架构

```
浏览器 ──HTTPS/WS──> nginx ──> maam-server (axum, 127.0.0.1:8787)
                                ├─ 静态前端 (dist/)
                                ├─ POST /api/cmd/<命令>   ← 原 tauri 命令
                                ├─ GET  /ws               ← 事件推送 + 账号浏览器画面/输入
                                ├─ GET  /api/dl/<id>/<名> ← 文件下载（媒体/远程浏览器下载）
                                ├─ 账号浏览器内核 (CDP Chromium, 每账号一个 profile)
                                └─ 数据目录 (SQLite + Cookie Jar + 浏览器 Profile + downloads)
```

- `src-tauri/crates/tauri`：**tauri 兼容层**（AppHandle/Webview/State/Emitter/async_runtime），
  让 14 万行原有 Rust 代码在无桌面环境下编译；事件走 broadcast 通道，由 `/ws` 推给浏览器。
- `src-tauri/crates/tauri-build`：构建脚本占位，把目标当作「非桌面（mobile 形态）」编译路径。
- `src-tauri/crates/tauri-plugin-notification`：通知改为事件广播，浏览器端弹系统通知。
- `src-tauri/src/server_mobile.rs`：服务器版「账号会话桥」——Cookie Jar、设备身份、
  HTTP 转发、打开授权链接（有活动账号浏览器时在服务端浏览器里打开）等。
- `src-tauri/src/server_rt/`：axum 服务、登录鉴权、命令分发（`dispatch.rs` 自动生成）、
  事件 WebSocket、账号浏览器层（`browser.rs`）、下载链接（`dl.rs`）。
- `src/server_bridge/`：前端 `invoke`/`listen` 的浏览器实现（vite 别名替换 `@tauri-apps/api`）、
  远端画面视图（`remote_view.ts`：canvas 串流 + 鼠标/键盘/滚轮/输入法输入 + 工具栏）。

## 账号浏览器（对标桌面端 webview）

- 每个账号一个 Chromium profile：`<data_dir>/browser-profiles/<uuid>`，登录态持久化。
- 画面以 JPEG 帧（CDP `Page.startScreencast`）推给浏览器，输入经 `/ws` 回传
  （`Input.dispatchMouseEvent/insertText/dispatchKeyEvent`）。
- 身份/额度探针：`session_manager::SERVER_IDENTITY_PROBE_JS` 定期执行，命中即发
  `IdentityDetected`（等同移动端原生桥）。
- **暖会话池**：切走账号后浏览器进程保留（不刷新页面），切回时毫秒级恢复；超过
  `MAAM_WARM_MAX`（默认 2）按最近最少使用回收。服务启动时清理遗留的 profile Chromium。
- **下载**：账号页内的下载落到 `<data_dir>/downloads/<uuid>/`，随后通过 `maam-download`
  事件自动触发用户本机浏览器下载；聊天媒体「保存」返回 `/api/dl/...` 下载链接。
- **OAuth/外链**：页面里 `window.open`/`target=_blank` 改为同页跳转；`open_external_url`
  在有活动账号浏览器时在服务端页面内打开（本地回调端口在服务器上可达）。
  `cue://` 等自定义 scheme 跳转被拦截为 `OAuthCallback` 事件。
- **通知**：`send_system_notification` → 浏览器 `Notification API` + 右下角 toast。
- **省 CPU**：只有存在已连接的 `/ws` 观看者且页面可见时才开 screencast；最后一个观看者断开
  或标签页隐藏（`vis` 消息）即停帧，切回/可见时恢复。`/api/view/state` 带远端视口宽高
  （`w`/`h`），前端在首帧前就按正确比例绘制 canvas，点击坐标 1:1 映射。
- **多标签/弹窗**：除 `window.open` 与 `a[target=_blank]`，还拦截 `form[target=_blank]`；
  探针循环定期扫 `/json/list`，把意外产生的额外标签页「收编」为主页面跳转并关闭。
- **外部链接**：普通外链在用户本机新标签打开（弹窗被拦时右下角给可点击链接）；
  仅 OAuth 授权链接（`accounts.google.com`/`auth.openai.com`/带 localhost redirect_uri 等）
  在服务端账号浏览器内打开。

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
MAAM_WARM_MAX=2 \                # 暖会话上限（默认 2）
MAAM_CHROME_BIN=/path/to/chrome \
/opt/maam/bin/maam-server
```

- 首次打开 `https://<domain>/login` 输入访问密码；会话 Cookie 为 HttpOnly，
  会话表持久化在 `<data_dir>/sessions.json`。
- `/healthz` 返回 `ok`（免登录，供探活用）。
- 账号 Cookie 以 `cookie-jars/<uuid>.json` 存于数据目录；账号浏览器启动时会导入 cookie jar。

## 部署

见 `deploy/`：`maam.service`（systemd）、`nginx/maam.example.com.conf`（反代 + CF 网段白名单）、
`deploy.sh`（备份 → 覆盖 → 重启 → 公网自检）。

```bash
DEPLOY_HOST=root@<host> DEPLOY_PORT=<port> DEPLOY_KEY=~/.ssh/<key> \
DOMAIN=<domain> bash deploy/deploy.sh --build
```

## 已知差异（相对桌面端）

- 桌面端系统级功能在服务器版不可用：桌面控制（computer use）、MCP 本地服务暴露到用户本机、
  浏览器扩展、窗口控制、热更新。
- 单活动账号会话（与移动端一致）；切走保留暖会话，但同一时间只串流一个账号画面。
- 附件选择走浏览器文件选择器；`localPath` 为服务器路径。
