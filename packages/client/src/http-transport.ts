export type HeadersProvider = HeadersInit | (() => HeadersInit | Promise<HeadersInit>);

/** Shared HTTP transport configuration for `renewUrl` and `useLiveQuery(url)`. */
export interface PGLivenHttpOptions {
  /** Optional API base URL prepended to relative paths (e.g. `"/api/..."`); absolute URLs pass through unchanged. */
  baseUrl?: string;
  /** Static or async headers (e.g. Bearer token in Expo/React Native). Resolved on every request. */
  headers?: HeadersProvider;
  /**
   * Optional Fetch credentials mode (e.g. `"include"` for cross-origin cookie SPAs).
   * Only forwarded in `RequestInit` when explicitly set so custom `fetch` wrappers aren't clobbered.
   */
  credentials?: RequestCredentials;
  /** Optional custom `fetch` implementation (e.g. shared monorepo `authFetch`). */
  fetch?: typeof globalThis.fetch;
}

export class PGLivenHttpError extends Error {
  readonly status: number;
  readonly url: string;

  constructor(message: string, status: number, url: string) {
    super(message);
    this.name = "PGLivenHttpError";
    this.status = status;
    this.url = url;
  }
}

export function resolveHttpUrl(url: string, baseUrl?: string): string {
  if (!baseUrl || /^https?:\/\//i.test(url)) {
    return url;
  }
  const cleanBase = baseUrl.replace(/\/+$/, "");
  const cleanPath = url.startsWith("/") ? url : `/${url}`;
  return `${cleanBase}${cleanPath}`;
}

export async function executePGLivenFetch(
  url: string,
  http: PGLivenHttpOptions,
  init: {
    method?: string;
    body?: string;
    signal?: AbortSignal;
    defaultContentType?: string;
  } = {},
): Promise<Response> {
  const resolvedUrl = resolveHttpUrl(url, http.baseUrl);
  const resolvedHeaders =
    typeof http.headers === "function" ? await http.headers() : http.headers;
  const headers = new Headers(resolvedHeaders);
  if (init.defaultContentType && !headers.has("content-type")) {
    headers.set("content-type", init.defaultContentType);
  }

  const reqInit: RequestInit = {
    ...(init.method ? { method: init.method } : {}),
    ...(init.body !== undefined ? { body: init.body } : {}),
    ...(init.signal ? { signal: init.signal } : {}),
    ...(http.credentials !== undefined ? { credentials: http.credentials } : {}),
    headers,
  };

  const fetchImpl = http.fetch ?? globalThis.fetch;
  const res = await fetchImpl(resolvedUrl, reqInit);
  if (!res.ok) {
    throw new PGLivenHttpError(
      `PGLiven HTTP request failed (${res.status})`,
      res.status,
      resolvedUrl,
    );
  }
  return res;
}
