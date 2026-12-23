/**
 * Minimal typed JSON client for the XtreamFilter FastAPI backend.
 *
 * The backend returns plain dicts for most endpoints, so response shapes are
 * declared in `types.ts` and asserted here via generics.
 */

export class ApiError extends Error {
  readonly status: number;
  readonly payload: unknown;

  constructor(status: number, message: string, payload?: unknown) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.payload = payload;
  }
}

async function parseBody(response: Response): Promise<unknown> {
  const contentType = response.headers.get("content-type") ?? "";
  if (!contentType.includes("application/json")) {
    const text = await response.text();
    return text || undefined;
  }
  return response.json().catch(() => undefined);
}

function extractErrorMessage(response: Response, payload: unknown): string {
  if (payload && typeof payload === "object") {
    const data = payload as Record<string, unknown>;
    if (typeof data.detail === "string") return data.detail;
    if (Array.isArray(data.detail)) {
      const parts = data.detail
        .map((item) =>
          item && typeof item === "object" && "msg" in item
            ? String((item as { msg: unknown }).msg)
            : JSON.stringify(item),
        )
        .filter(Boolean);
      if (parts.length > 0) return parts.join(", ");
    }
    if (typeof data.error === "string") return data.error;
    if (typeof data.message === "string") return data.message;
  }
  return response.statusText || `Request failed (${response.status})`;
}

let signedOut = () => {};

/** What to do when the server no longer knows this browser. */
export function whenSignedOut(act: () => void) {
  signedOut = act;
}

async function request<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
  const init: RequestInit = { method, signal };
  if (body !== undefined) {
    init.headers = { "Content-Type": "application/json" };
    init.body = JSON.stringify(body);
  }
  const response = await fetch(path, init);
  const payload = await parseBody(response);
  if (!response.ok) {
    if (response.status === 401 && !path.startsWith("/api/auth")) signedOut();
    throw new ApiError(response.status, extractErrorMessage(response, payload), payload);
  }
  return payload as T;
}

/** With a signal, the server drops a slow answer that the page no longer waits for. */
export function apiGet<T>(path: string, signal?: AbortSignal): Promise<T> {
  return request<T>("GET", path, undefined, signal);
}

export function apiSend<T>(
  method: "POST" | "PUT" | "PATCH" | "DELETE",
  path: string,
  body?: unknown,
): Promise<T> {
  return request<T>(method, path, body);
}

/** Build a query string, skipping undefined/null/empty-string values. */
export function buildQuery(
  params: Record<string, string | number | boolean | undefined | null>,
): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === "") continue;
    search.set(key, String(value));
  }
  const qs = search.toString();
  return qs ? `?${qs}` : "";
}