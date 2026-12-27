// In-browser view of the server-side account browser (CDP Chromium).
//
// The server pushes JPEG frames over the event websocket (`maam-frame`); this
// module mounts a canvas inside `.wx-webview-mount-hole`, paints frames, and
// forwards mouse / wheel / keyboard input back over the same websocket
// (`{"type":"mouse"|"wheel"|"text"|"key"|"nav"|"back"|"reload", ...}`).

import { listen, sendSocket } from "./event";

interface FramePayload {
  uuid: string;
  seq: number;
  data: string;
  w: number;
  h: number;
  ts: number;
}

let canvas: HTMLCanvasElement | null = null;
let ctx: CanvasRenderingContext2D | null = null;
let urlLabel: HTMLDivElement | null = null;
let statusLabel: HTMLSpanElement | null = null;
let lastFrame: FramePayload | null = null;
let remoteW = 0;
let remoteH = 0;
let decoding = false;
let pendingFrame: FramePayload | null = null;
let styleInjected = false;
let pollTimer: number | null = null;
let lastMoveSent = 0;
let frameCount = 0;

function injectStyle(): void {
  if (styleInjected) return;
  styleInjected = true;
  const style = document.createElement("style");
  style.id = "maam-rv-style";
  style.textContent = `
.rv-root { position: relative; width: 100%; height: 100%; display: flex; flex-direction: column; background: #eef2f8; overflow: hidden; }
.rv-bar { display: flex; align-items: center; gap: 6px; padding: 6px 8px; background: #fff; border-bottom: 1px solid #e6ebf3; flex: 0 0 auto; }
.rv-bar button { width: 28px; height: 28px; border-radius: 8px; border: 1px solid #d7deea; background: #fff; color: #334155; cursor: pointer; font-size: 14px; line-height: 1; display: grid; place-items: center; }
.rv-bar button:hover { background: #f1f5fb; }
.rv-url { flex: 1; min-width: 0; height: 28px; border-radius: 8px; background: #f1f5fb; border: 1px solid #e2e8f0; padding: 0 10px; font-size: 12px; color: #475569; display: flex; align-items: center; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
.rv-status { font-size: 11px; color: #64748b; padding: 0 4px; flex: 0 0 auto; }
.rv-stage { flex: 1; min-height: 0; display: flex; align-items: center; justify-content: center; background: #0f172a08; overflow: hidden; }
.rv-canvas { max-width: 100%; max-height: 100%; background: #fff; box-shadow: 0 4px 18px rgba(15,23,42,.12); outline: none; cursor: default; display: block; }
.rv-canvas:focus { box-shadow: 0 0 0 2px #2563eb, 0 4px 18px rgba(15,23,42,.12); }
.rv-toast { position: fixed; right: 18px; bottom: 18px; z-index: 9999; max-width: 340px; padding: 9px 14px; border-radius: 10px;
  background: #0f172a; color: #fff; font-size: 12.5px; line-height: 1.45; box-shadow: 0 8px 28px rgba(15,23,42,.3);
  opacity: 0; transform: translateY(8px); transition: opacity .18s ease, transform .18s ease; pointer-events: none; }
.rv-toast.show { opacity: 1; transform: translateY(0); }
.rv-toast a { color: #93c5fd; text-decoration: underline; pointer-events: auto; word-break: break-all; }
`;
  document.head.appendChild(style);
}

function setStatus(text: string): void {
  if (statusLabel) statusLabel.textContent = text;
}

let toastEl: HTMLDivElement | null = null;
let toastTimer: number | null = null;
function showToast(text: string): void {
  if (!text) return;
  injectStyle();
  if (!toastEl || !toastEl.isConnected) {
    toastEl = document.createElement("div");
    toastEl.className = "rv-toast";
    document.body.appendChild(toastEl);
  }
  toastEl.textContent = text;
  toastEl.classList.add("show");
  if (toastTimer !== null) window.clearTimeout(toastTimer);
  toastTimer = window.setTimeout(() => {
    toastEl?.classList.remove("show");
  }, 3200);
}

function showToastLink(text: string, url: string): void {
  injectStyle();
  if (!toastEl || !toastEl.isConnected) {
    toastEl = document.createElement("div");
    toastEl.className = "rv-toast";
    document.body.appendChild(toastEl);
  }
  toastEl.textContent = text + " ";
  const a = document.createElement("a");
  a.href = url;
  a.target = "_blank";
  a.rel = "noopener noreferrer";
  a.textContent = url.length > 64 ? url.slice(0, 64) + "…" : url;
  toastEl.appendChild(a);
  toastEl.classList.add("show");
  if (toastTimer !== null) window.clearTimeout(toastTimer);
  toastTimer = window.setTimeout(() => {
    toastEl?.classList.remove("show");
  }, 15000);
}

/** Trigger a browser download of a server-side file (saved media / remote browser download). */
export function triggerServerDownload(url: string, name?: string): void {
  const a = document.createElement("a");
  a.href = url;
  if (name) a.download = name;
  a.rel = "noopener";
  a.style.display = "none";
  document.body.appendChild(a);
  a.click();
  window.setTimeout(() => a.remove(), 1500);
}

function showSystemNotification(title: string, body: string): void {
  const fire = () => {
    try {
      new Notification(title || "叠号", { body: body || "" });
    } catch {
      /* ignore */
    }
  };
  if (typeof Notification === "undefined") return;
  if (Notification.permission === "granted") {
    fire();
  } else if (Notification.permission === "default") {
    void Notification.requestPermission().then((p) => {
      if (p === "granted") fire();
    });
  }
}

function paint(): void {
  if (!canvas || !ctx || !lastFrame) return;
  if (decoding) {
    pendingFrame = lastFrame;
    return;
  }
  const frame = lastFrame;
  const target = canvas;
  const targetCtx = ctx;
  decoding = true;
  const img = new Image();
  img.onload = () => {
    decoding = false;
    frameCount += 1;
    if (canvas === target && ctx === targetCtx) {
      if (target.width !== img.naturalWidth || target.height !== img.naturalHeight) {
        target.width = img.naturalWidth;
        target.height = img.naturalHeight;
      }
      targetCtx.drawImage(img, 0, 0);
      setStatus(`已连接 · ${img.naturalWidth}×${img.naturalHeight}`);
    }
    if (pendingFrame && pendingFrame !== frame) {
      const next = pendingFrame;
      pendingFrame = null;
      lastFrame = next;
      paint();
    }
  };
  img.onerror = () => {
    decoding = false;
    if (pendingFrame) {
      const next = pendingFrame;
      pendingFrame = null;
      lastFrame = next;
      paint();
    }
  };
  img.src = `data:image/jpeg;base64,${frame.data}`;
}

function send(obj: Record<string, unknown>): void {
  sendSocket(obj);
}

function mapPoint(ev: MouseEvent | WheelEvent): { x: number; y: number } | null {
  if (!canvas) return null;
  const rect = canvas.getBoundingClientRect();
  if (rect.width <= 0 || rect.height <= 0) return null;
  const scaleX = canvas.width / rect.width;
  const scaleY = canvas.height / rect.height;
  const x = (ev.clientX - rect.left) * scaleX;
  const y = (ev.clientY - rect.top) * scaleY;
  return { x: Math.max(0, Math.min(canvas.width, x)), y: Math.max(0, Math.min(canvas.height, y)) };
}

function modifiersOf(ev: KeyboardEvent | MouseEvent): number {
  let m = 0;
  if (ev.altKey) m |= 1;
  if (ev.ctrlKey) m |= 2;
  if (ev.metaKey) m |= 4;
  if (ev.shiftKey) m |= 8;
  return m;
}

function keyCodeOf(ev: KeyboardEvent): number {
  const k = ev.key;
  if (ev.keyCode) return ev.keyCode;
  if (k === "Enter") return 13;
  if (k === "Escape") return 27;
  if (k === "Backspace") return 8;
  if (k === "Tab") return 9;
  if (k === "Delete") return 46;
  if (k === "ArrowLeft") return 37;
  if (k === "ArrowUp") return 38;
  if (k === "ArrowRight") return 39;
  if (k === "ArrowDown") return 40;
  if (k.length === 1) return k.toUpperCase().charCodeAt(0);
  return 0;
}

function bindCanvas(cv: HTMLCanvasElement): void {
  cv.addEventListener("mousedown", (ev) => {
    cv.focus();
    const p = mapPoint(ev);
    if (!p) return;
    ev.preventDefault();
    send({ type: "mouse", action: "down", x: p.x, y: p.y, button: ev.button === 2 ? "right" : ev.button === 1 ? "middle" : "left" });
  });
  cv.addEventListener("mouseup", (ev) => {
    const p = mapPoint(ev);
    if (!p) return;
    send({ type: "mouse", action: "up", x: p.x, y: p.y, button: ev.button === 2 ? "right" : ev.button === 1 ? "middle" : "left" });
  });
  cv.addEventListener("mousemove", (ev) => {
    const now = performance.now();
    if (now - lastMoveSent < 33) return;
    lastMoveSent = now;
    const p = mapPoint(ev);
    if (!p) return;
    send({ type: "mouse", action: "move", x: p.x, y: p.y });
  });
  cv.addEventListener("contextmenu", (ev) => ev.preventDefault());
  cv.addEventListener(
    "wheel",
    (ev) => {
      ev.preventDefault();
      const p = mapPoint(ev);
      if (!p) return;
      send({ type: "wheel", x: p.x, y: p.y, dy: -ev.deltaY, dx: -ev.deltaX });
    },
    { passive: false }
  );
  cv.addEventListener("keydown", (ev) => {
    const meta = ev.ctrlKey || ev.metaKey;
    if (meta && (ev.key === "v" || ev.key === "V")) {
      ev.preventDefault();
      void navigator.clipboard
        ?.readText()
        .then((text) => {
          if (text) send({ type: "text", text });
        })
        .catch(() => {});
      return;
    }
    if (!meta && !ev.altKey && ev.key.length === 1) {
      ev.preventDefault();
      send({ type: "text", text: ev.key });
      return;
    }
    if (ev.key === "Process" || ev.isComposing) return;
    ev.preventDefault();
    send({
      type: "key",
      key: ev.key,
      code: ev.code,
      keyCode: keyCodeOf(ev),
      modifiers: modifiersOf(ev),
    });
  });
  cv.addEventListener("compositionend", (ev) => {
    if (ev.data) send({ type: "text", text: ev.data });
  });
}

function buildView(hole: HTMLElement): void {
  injectStyle();
  hole.innerHTML = "";
  const root = document.createElement("div");
  root.className = "rv-root";

  const bar = document.createElement("div");
  bar.className = "rv-bar";
  const backBtn = document.createElement("button");
  backBtn.type = "button";
  backBtn.title = "后退";
  backBtn.textContent = "←";
  backBtn.addEventListener("click", () => send({ type: "back" }));
  const reloadBtn = document.createElement("button");
  reloadBtn.type = "button";
  reloadBtn.title = "刷新";
  reloadBtn.textContent = "⟳";
  reloadBtn.addEventListener("click", () => send({ type: "reload" }));
  urlLabel = document.createElement("div");
  urlLabel.className = "rv-url";
  urlLabel.textContent = "about:blank";
  statusLabel = document.createElement("span");
  statusLabel.className = "rv-status";
  statusLabel.textContent = "等待画面…";
  bar.append(backBtn, reloadBtn, urlLabel, statusLabel);

  const stage = document.createElement("div");
  stage.className = "rv-stage";
  const cv = document.createElement("canvas");
  cv.className = "rv-canvas";
  cv.tabIndex = 0;
  cv.width = remoteW > 0 ? remoteW : 1440;
  cv.height = remoteH > 0 ? remoteH : 900;
  bindCanvas(cv);
  stage.appendChild(cv);

  root.append(bar, stage);
  hole.appendChild(root);
  canvas = cv;
  ctx = cv.getContext("2d");
  if (lastFrame) {
    lastFrame = { ...lastFrame };
    paint();
  }
  void refreshState();
}

async function refreshState(): Promise<void> {
  try {
    const res = await fetch("/api/view/state", { credentials: "same-origin" });
    if (!res.ok) return;
    const data = await res.json();
    const r = data?.result;
    if (r && r.active) {
      if (urlLabel) {
        urlLabel.textContent = r.url || "about:blank";
        urlLabel.title = r.url || "";
      }
      if (typeof r.w === "number" && r.w > 0 && typeof r.h === "number" && r.h > 0) {
        remoteW = r.w;
        remoteH = r.h;
        // Before the first frame arrives, keep the canvas aspect ratio in sync
        // with the remote viewport so click coordinates map 1:1.
        if (canvas && canvas.width !== r.w && frameCount === 0) {
          canvas.width = r.w;
          canvas.height = r.h;
        }
      }
    }
  } catch {
    /* ignore */
  }
}

function scheduleMount(): void {
  const hole = document.querySelector<HTMLElement>(".wx-webview-mount-hole");
  if (!hole) {
    canvas = null;
    ctx = null;
    return;
  }
  if (canvas && hole.contains(canvas)) return;
  buildView(hole);
}

export function initRemoteView(): void {
  void listen<FramePayload>("maam-frame", (ev) => {
    const f = ev.payload;
    if (!f || !f.data) return;
    lastFrame = f;
    if (typeof f.w === "number" && f.w > 0 && typeof f.h === "number" && f.h > 0) {
      remoteW = Math.round(f.w);
      remoteH = Math.round(f.h);
    }
    paint();
  });
  void listen<{ url?: string }>("maam-open-url", (ev) => {
    const url = ev.payload?.url;
    if (!url) return;
    let win: Window | null = null;
    try {
      win = window.open(url, "_blank");
      if (win) {
        try {
          win.opener = null;
        } catch {
          /* ignore */
        }
        return;
      }
    } catch {
      win = null;
    }
    // Popup blocked (event-driven, no user gesture): show a clickable link.
    showToastLink("请打开外部链接：", url);
  });
  void listen<{ filename?: string; url?: string }>("maam-download", (ev) => {
    const f = ev.payload;
    if (!f?.url) return;
    triggerServerDownload(f.url, f.filename);
    showToast(`正在下载：${f.filename || "文件"}`);
  });
  void listen<{ title?: string; body?: string }>("maam-notification", (ev) => {
    const n = ev.payload;
    if (!n) return;
    showSystemNotification(n.title || "叠号", n.body || "");
    showToast(`🔔 ${n.title || "通知"}${n.body ? `：${n.body}` : ""}`);
  });
  // Ask for notification permission on the first user gesture (browsers require it).
  const askPermission = (): void => {
    if (typeof Notification !== "undefined" && Notification.permission === "default") {
      void Notification.requestPermission();
    }
    document.removeEventListener("pointerdown", askPermission, true);
  };
  document.addEventListener("pointerdown", askPermission, true);
  // Pause/resume the server-side frame stream with tab visibility so an
  // unwatched tab does not burn CPU encoding screenshots.
  document.addEventListener("visibilitychange", () => {
    send({ type: "vis", visible: !document.hidden });
  });
  window.setTimeout(() => send({ type: "vis", visible: !document.hidden }), 1200);
  const observer = new MutationObserver(() => {
    scheduleMount();
  });
  observer.observe(document.body, { childList: true, subtree: true });
  scheduleMount();
  pollTimer = window.setInterval(() => {
    if (document.querySelector(".wx-webview-mount-hole")) {
      void refreshState();
    }
  }, 2000);
  void pollTimer;
}
