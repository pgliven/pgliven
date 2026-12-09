import type { RlsContext, TicketPayload } from "./protocol.js";
import type { PGLivenServerClient } from "./ticket.js";

/** Maximum accepted JSON payload size for ticket renewal requests (128 KiB). */
export const MAX_RENEW_BODY_BYTES = 128 * 1024;

export type RenewErrorCode =
  | "METHOD_NOT_ALLOWED"
  | "PAYLOAD_TOO_LARGE"
  | "INVALID_REQUEST"
  | "INVALID_TOKEN"
  | "SESSION_EXPIRED"
  | "UNAUTHORIZED"
  | "FORBIDDEN"
  | "INTERNAL_ERROR";

export type RenewHttpStatus = 200 | 400 | 401 | 403 | 405 | 413 | 500;

export interface RenewSuccessBody {
  liveToken: string;
  expiresAt: number;
}

export interface RenewErrorBody {
  error: string;
  code: RenewErrorCode;
}

/** Pure, framework-agnostic HTTP response representation produced by `executeRenewRequest`. */
export interface RenewHttpResult {
  status: RenewHttpStatus;
  headers: Record<string, string>;
  body: RenewSuccessBody | RenewErrorBody;
}

/** Pure, framework-agnostic request input consumed by `executeRenewRequest`. */
export interface RenewRawInput<TRequest = unknown> {
  method: string;
  body?: unknown;
  /** Set by adapters when the incoming request body exceeds `MAX_RENEW_BODY_BYTES`. */
  bodyTooLarge?: boolean;
  /** Set by adapters when the incoming body could not be parsed as JSON. */
  parseError?: boolean;
  /** Original framework request/context object forwarded to `authorize` and `onError`. */
  request: TRequest;
}

export interface RenewAuthorizeContext<TRequest = unknown> {
  /** Verified, decrypted ticket payload being renewed (contains `sql`, `params`, `rls`, `tags`, `exp`, etc.). */
  ticket: TicketPayload;
  /** Framework request or context object (e.g. `Request`, Hono `Context`, Express `req`, SvelteKit `event`). */
  request: TRequest;
}

export type RenewAuthorizeDecision =
  | boolean
  | {
      allow?: boolean;
      /** HTTP status to return when `allow === false` (defaults to `403`; use `401` for unauthenticated callers). */
      status?: 401 | 403;
      /** Optional safe error message returned in `{ error }` when denied. */
      message?: string;
      /** Optional updated RLS context to embed in the renewed ticket. */
      rls?: RlsContext;
      /** Optional updated revocation tags to embed in the renewed ticket. */
      tags?: string[];
      /** Optional per-request TTL override in seconds (clamped to server limits). */
      ttlSecs?: number;
    };

export interface RenewHandlerOptions<TRequest = unknown> {
  /**
   * Authorization guard invoked with the verified ticket and framework request/context.
   *
   * Return:
   * - `true` to allow renewal with the existing ticket metadata
   * - `false` to deny with `403 Forbidden`
   * - `{ allow: false, status: 401 | 403, message? }` to deny with a specific auth status
   * - `{ rls?, tags?, ttlSecs? }` to allow and refresh ticket metadata
   *
   * Authenticated apps should always provide `authorize` (or protect the route with auth middleware).
   */
  authorize?: (
    ctx: RenewAuthorizeContext<TRequest>,
  ) => RenewAuthorizeDecision | Promise<RenewAuthorizeDecision>;
  /** Default TTL in seconds for renewed tickets (falls back to server config). */
  ttlSecs?: number;
  /** Default override for RLS context (can also be returned dynamically from `authorize`). */
  rls?: RlsContext;
  /** Default override for revocation tags (can also be returned dynamically from `authorize`). */
  tags?: string[];
  /** Override expired-ticket grace window in seconds (defaults to server config, 300s). */
  maxExpiredGraceSecs?: number;
  /** Optional extra response headers (e.g. custom CORS headers). */
  headers?: Record<string, string>;
  /** Optional hook for logging unexpected internal errors (`500`). */
  onError?: (
    error: unknown,
    ctx: { request: TRequest; stage: "authorize" | "renew" | "read" },
  ) => void;
}

/**
 * Pluggable framework adapter contract.
 *
 * Adding support for any new web framework only requires implementing `readInput` (extract HTTP method,
 * parsed JSON body, and request context) and `writeResult` (serialize `RenewHttpResult` into the
 * framework's native response).
 */
export interface RenewFrameworkAdapter<
  TArgs extends unknown[],
  TRequest,
  TReturn,
> {
  readInput(...args: TArgs): RenewRawInput<TRequest> | Promise<RenewRawInput<TRequest>>;
  writeResult(result: RenewHttpResult, ...args: TArgs): TReturn | Promise<TReturn>;
}

/** Minimal structural shape for Hono's `Context` (zero runtime dependency on `hono`). */
export interface HonoContextLike {
  req: {
    raw: Request;
    readonly method?: string;
    json?(): Promise<unknown>;
  };
}

/** Minimal structural shape for Node `IncomingMessage` / Express / Next.js Pages Router `req`. */
export interface NodeReqLike {
  method?: string;
  headers?: { [key: string]: string | string[] | undefined };
  body?: unknown;
}

/** Minimal structural shape for Node `ServerResponse` / Express / Next.js Pages Router `res`. */
export interface NodeResLike {
  statusCode?: number;
  setHeader(name: string, value: string): unknown;
  end(chunk?: string): unknown;
}

/** Minimal structural shape for Fastify's `FastifyRequest`. */
export interface FastifyRequestLike {
  method: string;
  body?: unknown;
}

/** Minimal structural shape for Fastify's `FastifyReply`. */
export interface FastifyReplyLike {
  code(statusCode: number): unknown;
  send(payload?: unknown): unknown;
}

/** Minimal structural shape for SvelteKit / Astro / React Router / Remix request events. */
export interface RequestEventLike {
  request: Request;
}

export interface RenewHandlerFactory {
  /**
   * Creates a Web Standard Fetch API handler (`(request: Request) => Promise<Response>`).
   * Works out of the box in Next.js App Router, Vite+, TanStack Start, Cloudflare Workers, Bun, and Deno.
   */
  <TRequest extends Request = Request>(
    options?: RenewHandlerOptions<TRequest>,
  ): (request: TRequest) => Promise<Response>;

  /** Alias for the Web Standard Fetch API handler (`(request: Request) => Promise<Response>`). */
  fetch<TRequest extends Request = Request>(
    options?: RenewHandlerOptions<TRequest>,
  ): (request: TRequest) => Promise<Response>;

  /** Creates a native Hono handler (`(c: Context) => Promise<Response>`) with access to `c` inside `authorize`. */
  hono<TCtx extends HonoContextLike = HonoContextLike>(
    options?: RenewHandlerOptions<TCtx>,
  ): (c: TCtx) => Promise<Response>;

  /** Creates a native Node `http` / Express / Next.js Pages Router handler (`(req, res) => Promise<void>`). */
  node<TReq extends NodeReqLike = NodeReqLike, TRes extends NodeResLike = NodeResLike>(
    options?: RenewHandlerOptions<TReq>,
  ): (req: TReq, res: TRes) => Promise<void>;

  /** Creates a native Fastify handler (`(request, reply) => Promise<unknown>`). */
  fastify<
    TReq extends FastifyRequestLike = FastifyRequestLike,
    TReply extends FastifyReplyLike = FastifyReplyLike,
  >(
    options?: RenewHandlerOptions<TReq>,
  ): (request: TReq, reply: TReply) => Promise<unknown>;

  /**
   * Creates a native request-event handler (`(event: { request: Request }) => Promise<Response>`).
   * Works out of the box in SvelteKit, Astro, React Router v7, and Remix (exposing `event.locals`, etc.).
   */
  event<TEvent extends RequestEventLike = RequestEventLike>(
    options?: RenewHandlerOptions<TEvent>,
  ): (event: TEvent) => Promise<Response>;

  /** Creates a handler using any custom `RenewFrameworkAdapter` for future or bespoke frameworks. */
  custom<TArgs extends unknown[], TRequest, TReturn>(
    adapter: RenewFrameworkAdapter<TArgs, TRequest, TReturn>,
    options?: RenewHandlerOptions<TRequest>,
  ): (...args: TArgs) => Promise<Awaited<TReturn>>;
}

class RenewRouteError extends Error {
  readonly status: RenewHttpStatus;
  readonly code: RenewErrorCode;

  constructor(status: RenewHttpStatus, code: RenewErrorCode, message: string) {
    super(message);
    this.name = "RenewRouteError";
    this.status = status;
    this.code = code;
  }
}

function buildHeaders(
  extra?: Record<string, string>,
  overrides?: Record<string, string>,
): Record<string, string> {
  return {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
    ...extra,
    ...overrides,
  };
}

function isTicketCryptoOrValidationError(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const name = "name" in err && typeof err.name === "string" ? err.name : "";
  if (name === "OperationError" || name === "DOMException") return true;
  const msg = "message" in err && typeof err.message === "string" ? err.message : "";
  return (
    msg.includes("Ticket ") ||
    msg.includes("ticket ") ||
    msg.includes("Malformed ticket") ||
    msg.includes("Unsupported ticket") ||
    msg.includes("Unknown ticket") ||
    msg.includes("Invalid ticket")
  );
}

function extractThrownAuthStatus(err: unknown): { status: 401 | 403; message?: string } | null {
  if (!err || typeof err !== "object") return null;
  if (typeof Response !== "undefined" && err instanceof Response) {
    if (err.status === 401 || err.status === 403) {
      return { status: err.status };
    }
    return null;
  }
  const candidate = err as { status?: unknown; statusCode?: unknown; message?: unknown };
  const st = candidate.status ?? candidate.statusCode;
  if (st === 401 || st === 403) {
    return {
      status: st,
      message:
        typeof candidate.message === "string" && candidate.message.trim().length > 0
          ? candidate.message
          : undefined,
    };
  }
  return null;
}

/**
 * Pure, framework-agnostic core handler for `POST /api/pgliven/renew`.
 *
 * Enforces method validation, payload parsing/size limits, ticket verification, optional `authorize`
 * hook, `Cache-Control: no-store`, and clean HTTP status/error code mapping in one place.
 */
export async function executeRenewRequest<TRequest = unknown>(
  server: Pick<PGLivenServerClient, "renewWithMeta">,
  input: RenewRawInput<TRequest>,
  options: RenewHandlerOptions<TRequest> = {},
): Promise<RenewHttpResult> {
  const method = (input.method || "").toUpperCase();
  if (method !== "POST") {
    return {
      status: 405,
      headers: buildHeaders(options.headers, { allow: "POST" }),
      body: { error: "Method not allowed", code: "METHOD_NOT_ALLOWED" },
    };
  }

  if (input.bodyTooLarge) {
    return {
      status: 413,
      headers: buildHeaders(options.headers),
      body: { error: "Request body too large", code: "PAYLOAD_TOO_LARGE" },
    };
  }

  if (input.parseError || !input.body || typeof input.body !== "object" || Array.isArray(input.body)) {
    return {
      status: 400,
      headers: buildHeaders(options.headers),
      body: { error: "Expected JSON body `{ token: string }`", code: "INVALID_REQUEST" },
    };
  }

  const rawBody = input.body as { token?: unknown; liveToken?: unknown };
  const token =
    typeof rawBody.token === "string"
      ? rawBody.token.trim()
      : typeof rawBody.liveToken === "string"
        ? rawBody.liveToken.trim()
        : "";
  if (!token) {
    return {
      status: 400,
      headers: buildHeaders(options.headers),
      body: { error: "Missing or invalid `token`", code: "INVALID_REQUEST" },
    };
  }

  try {
    const renewed = await server.renewWithMeta(token, {
      ttlSecs: options.ttlSecs,
      rls: options.rls,
      tags: options.tags,
      maxExpiredGraceSecs: options.maxExpiredGraceSecs,
      authorize: options.authorize
        ? async (ticket) => {
            let decision: RenewAuthorizeDecision;
            try {
              decision = await options.authorize!({ ticket, request: input.request });
            } catch (err) {
              const authErr = extractThrownAuthStatus(err);
              if (authErr) {
                throw new RenewRouteError(
                  authErr.status,
                  authErr.status === 401 ? "UNAUTHORIZED" : "FORBIDDEN",
                  authErr.message ??
                    (authErr.status === 401 ? "Authentication required" : "Unauthorized"),
                );
              }
              options.onError?.(err, { request: input.request, stage: "authorize" });
              throw new RenewRouteError(500, "INTERNAL_ERROR", "Internal renewal error");
            }

            if (decision === false) {
              throw new RenewRouteError(403, "FORBIDDEN", "Unauthorized");
            }
            if (decision === true) {
              return true;
            }
            if (!decision || typeof decision !== "object") {
              throw new RenewRouteError(403, "FORBIDDEN", "Unauthorized");
            }
            if (decision.allow === false) {
              const status = decision.status === 401 ? 401 : 403;
              const code = status === 401 ? "UNAUTHORIZED" : "FORBIDDEN";
              throw new RenewRouteError(
                status,
                code,
                decision.message ?? (status === 401 ? "Authentication required" : "Unauthorized"),
              );
            }
            return {
              allow: true,
              rls: decision.rls,
              tags: decision.tags,
              ttlSecs: decision.ttlSecs,
            };
          }
        : undefined,
    });

    return {
      status: 200,
      headers: buildHeaders(options.headers),
      body: {
        liveToken: renewed.liveToken,
        expiresAt: renewed.expiresAt,
      },
    };
  } catch (err) {
    if (err instanceof RenewRouteError) {
      return {
        status: err.status,
        headers: buildHeaders(options.headers),
        body: { error: err.message, code: err.code },
      };
    }

    const msg = err instanceof Error ? err.message : "";
    if (msg.includes("exceeded max age")) {
      return {
        status: 401,
        headers: buildHeaders(options.headers),
        body: {
          error: "Ticket session expired; refetch required",
          code: "SESSION_EXPIRED",
        },
      };
    }

    if (isTicketCryptoOrValidationError(err)) {
      return {
        status: 401,
        headers: buildHeaders(options.headers),
        body: {
          error: "Ticket expired or invalid; refetch required",
          code: "INVALID_TOKEN",
        },
      };
    }

    options.onError?.(err, { request: input.request, stage: "renew" });
    return {
      status: 500,
      headers: buildHeaders(options.headers),
      body: { error: "Internal renewal error", code: "INTERNAL_ERROR" },
    };
  }
}

/**
 * Binds any `RenewFrameworkAdapter` to a `PGLivenServerClient` and handler options.
 */
export function createRenewAdapter<TArgs extends unknown[], TRequest, TReturn>(
  server: Pick<PGLivenServerClient, "renewWithMeta">,
  adapter: RenewFrameworkAdapter<TArgs, TRequest, TReturn>,
  options: RenewHandlerOptions<TRequest> = {},
): (...args: TArgs) => Promise<Awaited<TReturn>> {
  return async (...args: TArgs): Promise<Awaited<TReturn>> => {
    let input: RenewRawInput<TRequest>;
    try {
      input = await adapter.readInput(...args);
    } catch (err) {
      options.onError?.(err, { request: args[0] as TRequest, stage: "read" });
      const fallback: RenewHttpResult = {
        status: 400,
        headers: buildHeaders(options.headers),
        body: { error: "Failed to read request body", code: "INVALID_REQUEST" },
      };
      return (await adapter.writeResult(fallback, ...args)) as Awaited<TReturn>;
    }
    const result = await executeRenewRequest(server, input, options);
    return (await adapter.writeResult(result, ...args)) as Awaited<TReturn>;
  };
}

function parseContentLength(raw: string | string[] | null | undefined): number | null {
  const val = Array.isArray(raw) ? raw[0] : raw;
  if (!val) return null;
  const parsed = Number.parseInt(val, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
}

async function readFetchJsonBody(
  request: Request,
): Promise<{ body?: unknown; bodyTooLarge?: boolean; parseError?: boolean }> {
  const contentLength = parseContentLength(request.headers.get("content-length"));
  if (contentLength !== null && contentLength > MAX_RENEW_BODY_BYTES) {
    return { bodyTooLarge: true };
  }

  let text: string;
  if (request.body && typeof request.body.getReader === "function") {
    const reader = request.body.getReader();
    const chunks: Uint8Array[] = [];
    let total = 0;
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value) {
          total += value.byteLength;
          if (total > MAX_RENEW_BODY_BYTES) {
            void reader.cancel().catch(() => {});
            return { bodyTooLarge: true };
          }
          chunks.push(value);
        }
      }
    } catch {
      return { parseError: true };
    }
    const merged = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      merged.set(chunk, offset);
      offset += chunk.byteLength;
    }
    text = new TextDecoder().decode(merged);
  } else {
    try {
      text = await request.text();
    } catch {
      return { parseError: true };
    }
    if (new TextEncoder().encode(text).byteLength > MAX_RENEW_BODY_BYTES) {
      return { bodyTooLarge: true };
    }
  }

  if (!text.trim()) {
    return { parseError: true };
  }
  try {
    return { body: JSON.parse(text) };
  } catch {
    return { parseError: true };
  }
}

async function readNodeJsonBody(
  req: NodeReqLike,
): Promise<{ body?: unknown; bodyTooLarge?: boolean; parseError?: boolean }> {
  // Express (`express.json()`) / Next.js Pages Router pre-parsed body
  if (req.body !== undefined) {
    if (typeof req.body === "string") {
      if (req.body.length > MAX_RENEW_BODY_BYTES) {
        return { bodyTooLarge: true };
      }
      try {
        return { body: JSON.parse(req.body) };
      } catch {
        return { parseError: true };
      }
    }
    if (req.body instanceof Uint8Array) {
      if (req.body.byteLength > MAX_RENEW_BODY_BYTES) {
        return { bodyTooLarge: true };
      }
      try {
        return { body: JSON.parse(new TextDecoder().decode(req.body)) };
      } catch {
        return { parseError: true };
      }
    }
    return { body: req.body };
  }

  const contentLength = parseContentLength(req.headers?.["content-length"]);
  if (contentLength !== null && contentLength > MAX_RENEW_BODY_BYTES) {
    return { bodyTooLarge: true };
  }

  const streamReq = req as NodeReqLike & {
    on?: (event: string, listener: (...args: unknown[]) => void) => unknown;
    removeListener?: (event: string, listener: (...args: unknown[]) => void) => unknown;
  };
  if (typeof streamReq.on !== "function") {
    return { parseError: true };
  }

  return new Promise((resolve) => {
    const chunks: Uint8Array[] = [];
    let total = 0;
    let settled = false;
    const encoder = new TextEncoder();

    const finish = (out: { body?: unknown; bodyTooLarge?: boolean; parseError?: boolean }) => {
      if (settled) return;
      settled = true;
      streamReq.removeListener?.("data", onData);
      streamReq.removeListener?.("end", onEnd);
      streamReq.removeListener?.("error", onError);
      resolve(out);
    };

    const onData = (chunk: unknown) => {
      if (settled) return;
      const bytes =
        chunk instanceof Uint8Array
          ? chunk
          : typeof chunk === "string"
            ? encoder.encode(chunk)
            : null;
      if (!bytes) return;
      total += bytes.byteLength;
      if (total > MAX_RENEW_BODY_BYTES) {
        finish({ bodyTooLarge: true });
        return;
      }
      chunks.push(bytes);
    };

    const onEnd = () => {
      const merged = new Uint8Array(total);
      let offset = 0;
      for (const c of chunks) {
        merged.set(c, offset);
        offset += c.byteLength;
      }
      const text = new TextDecoder().decode(merged);
      if (!text.trim()) {
        finish({ parseError: true });
        return;
      }
      try {
        finish({ body: JSON.parse(text) });
      } catch {
        finish({ parseError: true });
      }
    };

    const onError = () => finish({ parseError: true });

    streamReq.on!("data", onData);
    streamReq.on!("end", onEnd);
    streamReq.on!("error", onError);
  });
}

/** Built-in Web Standard Fetch API adapter (Next.js App Router, Vite+, TanStack Start, Workers, Bun, Deno). */
export const fetchRenewAdapter: RenewFrameworkAdapter<[Request], Request, Response> = {
  async readInput(request: Request) {
    const method = request.method || "GET";
    if (method.toUpperCase() !== "POST") {
      return { method, request };
    }
    const parsed = await readFetchJsonBody(request);
    return { method, request, ...parsed };
  },
  writeResult(result) {
    return new Response(JSON.stringify(result.body), {
      status: result.status,
      headers: result.headers,
    });
  },
};

/** Built-in Hono adapter (`(c: Context) => Promise<Response>`). */
export const honoRenewAdapter: RenewFrameworkAdapter<[HonoContextLike], HonoContextLike, Response> = {
  async readInput(c) {
    const method = c.req.method ?? c.req.raw.method ?? "GET";
    if (method.toUpperCase() !== "POST") {
      return { method, request: c };
    }
    if (c.req.raw.bodyUsed && typeof c.req.json === "function") {
      try {
        return { method, request: c, body: await c.req.json() };
      } catch {
        return { method, request: c, parseError: true };
      }
    }
    const parsed = await readFetchJsonBody(c.req.raw);
    return { method, request: c, ...parsed };
  },
  writeResult(result, c) {
    const payload = JSON.stringify(result.body);
    const maybeNewResponse = (
      c as {
        newResponse?: (
          data: string | null,
          status?: RenewHttpStatus,
          headers?: Record<string, string>,
        ) => Response;
      }
    ).newResponse;
    if (typeof maybeNewResponse === "function") {
      return maybeNewResponse.call(c, payload, result.status, result.headers);
    }
    return new Response(payload, {
      status: result.status,
      headers: result.headers,
    });
  },
};

/** Built-in Node `http` / Express / Next.js Pages Router adapter (`(req, res) => Promise<void>`). */
export const nodeRenewAdapter: RenewFrameworkAdapter<[NodeReqLike, NodeResLike], NodeReqLike, void> =
  {
    async readInput(req) {
      const method = req.method || "GET";
      if (method.toUpperCase() !== "POST") {
        return { method, request: req };
      }
      const parsed = await readNodeJsonBody(req);
      return { method, request: req, ...parsed };
    },
    writeResult(result, _req, res) {
      res.statusCode = result.status;
      for (const [k, v] of Object.entries(result.headers)) {
        res.setHeader(k, v);
      }
      res.end(JSON.stringify(result.body));
    },
  };

/** Built-in Fastify adapter (`(request, reply) => Promise<unknown>`). */
export const fastifyRenewAdapter: RenewFrameworkAdapter<
  [FastifyRequestLike, FastifyReplyLike],
  FastifyRequestLike,
  unknown
> = {
  readInput(request) {
    const method = request.method || "GET";
    if (method.toUpperCase() !== "POST") {
      return { method, request };
    }
    if (typeof request.body === "string") {
      if (request.body.length > MAX_RENEW_BODY_BYTES) {
        return { method, request, bodyTooLarge: true };
      }
      try {
        return { method, request, body: JSON.parse(request.body) };
      } catch {
        return { method, request, parseError: true };
      }
    }
    return { method, request, body: request.body };
  },
  writeResult(result, _request, reply) {
    reply.code(result.status);
    const r = reply as FastifyReplyLike & {
      headers?: (values: Record<string, string>) => unknown;
      header?: (name: string, value: string) => unknown;
    };
    if (typeof r.headers === "function") {
      r.headers(result.headers);
    } else if (typeof r.header === "function") {
      for (const [k, v] of Object.entries(result.headers)) {
        r.header(k, v);
      }
    }
    return reply.send(result.body);
  },
};

/** Built-in RequestEvent adapter for SvelteKit, Astro, React Router v7, and Remix. */
export const eventRenewAdapter: RenewFrameworkAdapter<
  [RequestEventLike],
  RequestEventLike,
  Response
> = {
  async readInput(event) {
    const method = event.request.method || "GET";
    if (method.toUpperCase() !== "POST") {
      return { method, request: event };
    }
    const parsed = await readFetchJsonBody(event.request);
    return { method, request: event, ...parsed };
  },
  writeResult(result) {
    return new Response(JSON.stringify(result.body), {
      status: result.status,
      headers: result.headers,
    });
  },
};

/**
 * Creates a callable `renewHandler` bundle attached to `PGLivenServerClient` / `createPGLiven()`.
 *
 * - Default call `renewHandler(opts)` -> Web Fetch API `(request: Request) => Promise<Response>`
 * - `.hono(opts)` -> Hono `(c) => Promise<Response>`
 * - `.node(opts)` -> Node `http` / Express / Next.js Pages Router `(req, res) => Promise<void>`
 * - `.fastify(opts)` -> Fastify `(request, reply) => Promise<unknown>`
 * - `.event(opts)` -> SvelteKit / Astro / React Router / Remix `(event) => Promise<Response>`
 * - `.custom(adapter, opts)` -> Any custom `RenewFrameworkAdapter`
 */
export function createRenewHandlers(
  server: Pick<PGLivenServerClient, "renewWithMeta">,
): RenewHandlerFactory {
  const fetchFn = <TRequest extends Request = Request>(
    options?: RenewHandlerOptions<TRequest>,
  ) =>
    createRenewAdapter(
      server,
      fetchRenewAdapter as unknown as RenewFrameworkAdapter<[TRequest], TRequest, Response>,
      options,
    );

  const factory = fetchFn as RenewHandlerFactory;
  factory.fetch = fetchFn;
  factory.hono = <TCtx extends HonoContextLike = HonoContextLike>(
    options?: RenewHandlerOptions<TCtx>,
  ) =>
    createRenewAdapter(
      server,
      honoRenewAdapter as unknown as RenewFrameworkAdapter<[TCtx], TCtx, Response>,
      options,
    );
  factory.node = <TReq extends NodeReqLike = NodeReqLike, TRes extends NodeResLike = NodeResLike>(
    options?: RenewHandlerOptions<TReq>,
  ) =>
    createRenewAdapter(
      server,
      nodeRenewAdapter as unknown as RenewFrameworkAdapter<[TReq, TRes], TReq, void>,
      options,
    );
  factory.fastify = <
    TReq extends FastifyRequestLike = FastifyRequestLike,
    TReply extends FastifyReplyLike = FastifyReplyLike,
  >(
    options?: RenewHandlerOptions<TReq>,
  ) =>
    createRenewAdapter(
      server,
      fastifyRenewAdapter as unknown as RenewFrameworkAdapter<[TReq, TReply], TReq, unknown>,
      options,
    );
  factory.event = <TEvent extends RequestEventLike = RequestEventLike>(
    options?: RenewHandlerOptions<TEvent>,
  ) =>
    createRenewAdapter(
      server,
      eventRenewAdapter as unknown as RenewFrameworkAdapter<[TEvent], TEvent, Response>,
      options,
    );
  factory.custom = <TArgs extends unknown[], TRequest, TReturn>(
    adapter: RenewFrameworkAdapter<TArgs, TRequest, TReturn>,
    options?: RenewHandlerOptions<TRequest>,
  ) => createRenewAdapter(server, adapter, options);

  return factory;
}
