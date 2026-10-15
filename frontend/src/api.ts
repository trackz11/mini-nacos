// 同源 fetch 封装：token 存取、Authorization 头注入、401 统一跳登录、错误统一抛 ApiError。

import type { LoginResp } from "./types";

export const TOKEN_KEY = "mininacos_token";

// 带 status 的 API 错误，页面捕获后展示错误条。
export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

export function getToken(): string | null {
  return localStorage.getItem(TOKEN_KEY);
}

export function setToken(token: string): void {
  localStorage.setItem(TOKEN_KEY, token);
}

export function clearToken(): void {
  localStorage.removeItem(TOKEN_KEY);
}

// 从 JWT payload 解出 sub/role，仅用于顶栏展示；解析失败返回 null。
export interface JwtInfo {
  sub?: string;
  role?: string;
}

export function decodeJwtInfo(token: string): JwtInfo | null {
  const parts = token.split(".");
  if (parts.length !== 3) return null;
  try {
    const b64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    const bytes = Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
    const payload: unknown = JSON.parse(new TextDecoder().decode(bytes));
    if (typeof payload !== "object" || payload === null) return null;
    const rec = payload as Record<string, unknown>;
    const info: JwtInfo = {};
    if (typeof rec.sub === "string") info.sub = rec.sub;
    if (typeof rec.role === "string") info.role = rec.role;
    return info;
  } catch {
    return null;
  }
}

// 从错误响应体提取可读 message；解析失败回退到状态码描述。
async function extractMessage(resp: Response): Promise<string> {
  try {
    const body: unknown = await resp.json();
    if (typeof body === "object" && body !== null) {
      const msg = (body as Record<string, unknown>).message;
      if (typeof msg === "string" && msg !== "") return msg;
    }
  } catch {
    // 响应体非 JSON，走下面的回退。
  }
  return `请求失败（HTTP ${resp.status}）`;
}

interface RequestOptions {
  // 登录接口 401 不触发跳转（由页面自行展示错误）。
  keepOn401?: boolean;
}

async function request<T>(path: string, init: RequestInit, opts: RequestOptions = {}): Promise<T> {
  const headers = new Headers(init.headers);
  if (init.body !== undefined && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  const token = getToken();
  if (token) headers.set("Authorization", `Bearer ${token}`);

  const resp = await fetch(path, { ...init, headers });

  if (resp.status === 401 && !opts.keepOn401) {
    // 鉴权开且凭证失效：清 token 并跳登录页（用 location.assign 避免 router 循环依赖）。
    clearToken();
    window.location.assign("/login");
    throw new ApiError(401, "登录已过期，请重新登录");
  }
  if (!resp.ok) {
    throw new ApiError(resp.status, await extractMessage(resp));
  }
  return (await resp.json()) as T;
}

export function apiGet<T>(path: string): Promise<T> {
  return request<T>(path, { method: "GET" });
}

export function apiPost<T>(path: string, body?: unknown): Promise<T> {
  return request<T>(path, {
    method: "POST",
    body: JSON.stringify(body ?? {}),
  });
}

export function apiDelete<T>(path: string): Promise<T> {
  return request<T>(path, { method: "DELETE" });
}

// 登录例外：401 不跳转，交给登录页展示错误。
export function apiLogin(username: string, password: string): Promise<LoginResp> {
  return request("/v1/auth/login", {
    method: "POST",
    body: JSON.stringify({ username, password }),
  }, { keepOn401: true });
}

// 拉取 Prometheus 文本（/metrics），带同样的鉴权与 401 逻辑。
export async function apiGetText(path: string): Promise<string> {
  const headers = new Headers();
  const token = getToken();
  if (token) headers.set("Authorization", `Bearer ${token}`);
  const resp = await fetch(path, { method: "GET", headers });
  if (resp.status === 401) {
    clearToken();
    window.location.assign("/login");
    throw new ApiError(401, "登录已过期，请重新登录");
  }
  if (!resp.ok) {
    throw new ApiError(resp.status, await extractMessage(resp));
  }
  return resp.text();
}

// 统一把 catch 到的未知错误转成可展示文案。
export function errorMessage(e: unknown): string {
  if (e instanceof ApiError) return e.message;
  if (e instanceof Error) return e.message;
  return String(e);
}
