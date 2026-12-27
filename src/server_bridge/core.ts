// Browser build replacement for `@tauri-apps/api/core` — every `invoke` call
// becomes a POST to the server's /api/cmd/<name> endpoint.

type InvokeArgs = Record<string, unknown> | undefined;

export async function invoke<T = unknown>(cmd: string, args?: InvokeArgs): Promise<T> {
  let res: Response;
  try {
    res = await fetch(`/api/cmd/${encodeURIComponent(cmd)}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "same-origin",
      body: JSON.stringify(args ?? {}),
    });
  } catch (err) {
    throw `无法连接服务器：${String(err)}`;
  }
  if (res.status === 401) {
    if (window.location.pathname !== "/login") {
      window.location.href = "/login";
    }
    throw "未登录或会话已过期";
  }
  let data: any = null;
  try {
    data = await res.json();
  } catch {
    data = null;
  }
  if (!res.ok || !data || data.ok === false) {
    const msg =
      data && (data.error || data.message)
        ? String(data.error || data.message)
        : `请求失败 (HTTP ${res.status})`;
    throw msg;
  }
  return data.result as T;
}

export function isTauri(): boolean {
  return false;
}

export function convertFileSrc(url: string): string {
  return url;
}
