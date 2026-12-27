// Browser build replacement for `@tauri-apps/api/event`: `listen` subscribes
// over the server's /ws websocket, which forwards every backend `emit`.

type UnlistenFn = () => void;

export interface Event<T> {
  event: string;
  id: number;
  payload: T;
}

type EventCallback<T> = (event: Event<T>) => void;

const listeners = new Map<string, Set<EventCallback<any>>>();
let socket: WebSocket | null = null;
let reconnectTimer: number | null = null;
let nextEventId = 0;

function ensureSocket(): void {
  if (socket && (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING)) {
    return;
  }
  const proto = window.location.protocol === "https:" ? "wss" : "ws";
  try {
    socket = new WebSocket(`${proto}://${window.location.host}/ws`);
  } catch (err) {
    console.error("[maam] websocket connect failed", err);
    scheduleReconnect();
    return;
  }
  socket.onmessage = (raw) => {
    let msg: any;
    try {
      msg = JSON.parse(String(raw.data));
    } catch {
      return;
    }
    if (!msg || typeof msg.event !== "string") return;
    const set = listeners.get(msg.event);
    if (!set || set.size === 0) return;
    const event: Event<any> = { event: msg.event, id: ++nextEventId, payload: msg.payload };
    set.forEach((cb) => {
      try {
        cb(event);
      } catch (err) {
        console.error("[maam] event handler error", msg.event, err);
      }
    });
  };
  socket.onclose = () => {
    socket = null;
    if (listeners.size > 0) scheduleReconnect();
  };
  socket.onerror = () => {
    try {
      socket?.close();
    } catch {
      /* ignore */
    }
  };
}

function scheduleReconnect(): void {
  if (reconnectTimer !== null) return;
  reconnectTimer = window.setTimeout(() => {
    reconnectTimer = null;
    ensureSocket();
  }, 1500);
}

export async function listen<T>(event: string, handler: EventCallback<T>): Promise<UnlistenFn> {
  let set = listeners.get(event);
  if (!set) {
    set = new Set();
    listeners.set(event, set);
  }
  set.add(handler as EventCallback<any>);
  ensureSocket();
  return () => {
    const cur = listeners.get(event);
    if (!cur) return;
    cur.delete(handler as EventCallback<any>);
    if (cur.size === 0) listeners.delete(event);
  };
}

export async function once<T>(event: string, handler: EventCallback<T>): Promise<UnlistenFn> {
  const unlisten = await listen<T>(event, (e) => {
    unlisten();
    handler(e);
  });
  return unlisten;
}

export async function emit(event: string, payload?: unknown): Promise<void> {
  await fetch("/api/emit", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin",
    body: JSON.stringify({ event, payload }),
  }).catch(() => {});
}

/** Send a raw JSON message to the server over the shared event websocket. */
export function sendSocket(obj: unknown): boolean {
  ensureSocket();
  if (!socket || socket.readyState !== WebSocket.OPEN) return false;
  try {
    socket.send(JSON.stringify(obj));
    return true;
  } catch {
    return false;
  }
}
