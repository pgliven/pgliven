import { BRAND } from "./brand.js";
import { toWireEnvelope } from "./mapper.js";
import type { AnyLiveQueryEnvelope, RlsContext, TicketPayload, WireLiveQueryEnvelope } from "./protocol.js";
import { createRenewHandlers, type RenewHandlerFactory } from "./route.js";

function asciiBytes(s: string): Uint8Array {
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
}

const TICKET_VERSION = "v1";
const HKDF_INFO = asciiBytes("pgliven-ticket-v1");
const MASTER_HKDF_SALT = asciiBytes("pgliven-master-v1");
const MASTER_TICKET_INFO = asciiBytes("pgliven-ticket-master-v1");
const MASTER_ADMIN_INFO = asciiBytes("pgliven-admin-v1");
const SALT_LEN = 16;
const NONCE_LEN = 12;
const DEFAULT_TTL_SECS = 900;
const DEFAULT_MAX_TTL_SECS = 3600;
const DEFAULT_MAX_SESSION_AGE_SECS = 86_400;
const DEFAULT_RENEW_GRACE_SECS = 300;
/** Keep minted tickets safely under the Rust server's 64 KiB WebSocket frame cap. */
const MAX_TICKET_BYTES = 56 * 1024;

export interface DerivedMasterKeys {
  kid: string;
  ticketKey: Uint8Array;
  adminSecret: string;
}

export interface PGLivenServerConfig {
  /** Base URL of the PGLiven server used for `/poke` and `/revoke` (defaults to `process.env.PGLIVEN_URL` or `"http://127.0.0.1:4400"`). */
  url?: string;
  /**
   * Public browser-facing URL of the PGLiven server embedded in `LiveQueryEnvelope.url` so clients
   * can auto-connect without a build-time `NEXT_PUBLIC_PGLIVEN_URL` env var.
   * Defaults to `PGLIVEN_PUBLIC_URL`, then `NEXT_PUBLIC_PGLIVEN_URL`, then `url` / `PGLIVEN_URL`.
   */
  publicUrl?: string;
  /**
   * Single master secret (defaults to `process.env.PGLIVEN_SECRET`).
   * Derives cryptographically separated ticket & admin keys via HKDF-SHA256.
   */
  secret?: string;
  /**
   * Optional explicit ticket encryption keys for manual key rotation (`"kid:secret,oldKid:oldSecret"` or `{ [kid]: secret }`).
   * Overrides the ticket key derived from `secret` / `PGLIVEN_SECRET`.
   */
  ticketKeys?: string | Record<string, string>;
  /**
   * Optional explicit admin secret sent in `x-pgliven-secret`.
   * Overrides the admin secret derived from `secret` / `PGLIVEN_SECRET`.
   */
  adminSecret?: string;
  /** Default ticket lifetime in seconds (default 900 = 15 min). */
  defaultTtlSecs?: number;
  /** Hard upper bound on a single ticket lifetime in seconds (default 3600 = 1 hour). */
  maxTtlSecs?: number;
  /**
   * Hard upper bound on total renewal session age (`now - orig_iat`, default 86400 = 24 hours).
   * Matches the Rust server's `PGLIVEN_MAX_SESSION_AGE_SECS` so revocations can never be outlived.
   */
  maxSessionAgeSecs?: number;
  /** Maximum seconds past `exp` a ticket is still eligible for `renew()` (default 300 = 5 min). */
  maxRenewGraceSecs?: number;
  /** Optional custom `fetch` implementation. */
  fetch?: typeof globalThis.fetch;
}

export interface CreateTicketInput {
  sql: string;
  params: Array<string | null>;
  pk: string[];
  hash?: string;
  rls?: RlsContext;
  tags?: string[];
  /** Optional per-query row cap override (positive integer; clamped on the server to `PGLIVEN_MAX_QUERY_ROWS_HARD_LIMIT`). */
  maxRows?: number;
  ttlSecs?: number;
  origIat?: number;
}

export interface CreatedTicket {
  token: string;
  /** Expiry Unix timestamp in milliseconds. */
  expiresAt: number;
}

export interface PokeOptions {
  /** Serverless lifecycle hook (Next.js `after()`, Cloudflare `ctx.waitUntil()`, Vercel `waitUntil`). */
  waitUntil?: (promise: Promise<unknown>) => void;
  /** Request timeout in milliseconds (default 1500ms). */
  timeoutMs?: number;
}

export interface RenewAuthorizationOverride {
  allow?: boolean;
  rls?: RlsContext;
  tags?: string[];
  ttlSecs?: number;
}

export interface RenewOptions {
  ttlSecs?: number;
  tags?: string[];
  rls?: RlsContext;
  /**
   * Optional authorization guard invoked with the decrypted ticket payload before minting a renewal.
   * Return `false` (or throw) to reject renewal for a kicked/unauthorized user, or return an object
   * `{ allow?: boolean; rls?; tags?; ttlSecs? }` to refresh ticket metadata dynamically.
   */
  authorize?: (
    payload: TicketPayload,
  ) => boolean | RenewAuthorizationOverride | Promise<boolean | RenewAuthorizationOverride>;
  /** Override max seconds past expiry allowed for renewal (default 300s). */
  maxExpiredGraceSecs?: number;
}

function readEnv(name: string): string | undefined {
  const proc = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  return proc?.env?.[name]?.trim() || undefined;
}

function toBase64Url(bytes: Uint8Array): string {
  const CHUNK = 0x8000;
  let binary = "";
  for (let i = 0; i < bytes.length; i += CHUNK) {
    const slice = bytes.subarray(i, Math.min(i + CHUNK, bytes.length));
    binary += String.fromCharCode(...slice);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function fromBase64Url(str: string): Uint8Array {
  const padded =
    str.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (str.length % 4)) % 4);
  const binary = atob(padded);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

export function parseTicketKeys(
  spec: string | Record<string, string>,
  options?: { treatStringAsSingleSecret?: boolean },
): { primaryKid: string; keys: Map<string, Uint8Array> } {
  const keys = new Map<string, Uint8Array>();
  const enc = new TextEncoder();
  let primaryKid = "";

  if (typeof spec === "string") {
    const trimmed = spec.trim();
    if (!trimmed) {
      throw new Error("ticketKeys must not be empty");
    }
    if (!options?.treatStringAsSingleSecret && trimmed.includes(":")) {
      for (const entry of trimmed
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean)) {
        const colon = entry.indexOf(":");
        if (colon <= 0) {
          throw new Error(`Invalid ticket key entry '${entry}'; expected 'kid:secret'`);
        }
        const kid = entry.slice(0, colon).trim();
        const secret = entry.slice(colon + 1).trim();
        if (!kid || secret.length < 16) {
          throw new Error("Ticket key kid must be non-empty and secret at least 16 bytes");
        }
        if (keys.has(kid)) {
          throw new Error(`Duplicate ticket key id '${kid}'`);
        }
        if (!primaryKid) primaryKid = kid;
        keys.set(kid, enc.encode(secret));
      }
    } else {
      if (trimmed.length < 16) {
        throw new Error("Ticket secret must be at least 16 bytes");
      }
      primaryKid = "default";
      keys.set("default", enc.encode(trimmed));
    }
  } else {
    for (const [kid, secret] of Object.entries(spec)) {
      if (!kid || secret.length < 16) {
        throw new Error("Ticket key kid must be non-empty and secret at least 16 bytes");
      }
      if (!primaryKid) primaryKid = kid;
      keys.set(kid, enc.encode(secret));
    }
  }

  if (!primaryKid) {
    throw new Error("At least one ticket key is required");
  }
  return { primaryKid, keys };
}

/**
 * Derives cryptographically separated ticket encryption key (with deterministic `kid`)
 * and admin endpoint secret from a single `PGLIVEN_SECRET` via HKDF-SHA256.
 * Matches Rust's `ticket::derive_master_secret_keys` byte-for-byte.
 */
export async function deriveMasterSecretKeys(secret: string): Promise<DerivedMasterKeys> {
  const enc = new TextEncoder();
  const ikm = await crypto.subtle.importKey(
    "raw",
    enc.encode(secret) as BufferSource,
    "HKDF",
    false,
    ["deriveBits"],
  );
  const [ticketBits, adminBits] = await Promise.all([
    crypto.subtle.deriveBits(
      {
        name: "HKDF",
        hash: "SHA-256",
        salt: MASTER_HKDF_SALT as BufferSource,
        info: MASTER_TICKET_INFO as BufferSource,
      },
      ikm,
      256,
    ),
    crypto.subtle.deriveBits(
      {
        name: "HKDF",
        hash: "SHA-256",
        salt: MASTER_HKDF_SALT as BufferSource,
        info: MASTER_ADMIN_INFO as BufferSource,
      },
      ikm,
      256,
    ),
  ]);
  const ticketKey = new Uint8Array(ticketBits);
  const adminBytes = new Uint8Array(adminBits);
  const kidDigest = new Uint8Array(await crypto.subtle.digest("SHA-256", ticketKey as BufferSource));
  let kidHex = "";
  for (let i = 0; i < 4; i++) {
    kidHex += kidDigest[i]!.toString(16).padStart(2, "0");
  }
  return {
    kid: `s_${kidHex}`,
    ticketKey,
    adminSecret: toBase64Url(adminBytes),
  };
}

async function deriveAesKey(masterBytes: Uint8Array, salt: Uint8Array): Promise<CryptoKey> {
  const hkdfKey = await crypto.subtle.importKey(
    "raw",
    masterBytes as BufferSource,
    "HKDF",
    false,
    ["deriveKey"],
  );
  return crypto.subtle.deriveKey(
    {
      name: "HKDF",
      hash: "SHA-256",
      salt: salt as BufferSource,
      info: HKDF_INFO as BufferSource,
    },
    hkdfKey,
    { name: "AES-GCM", length: 256 },
    false,
    ["encrypt", "decrypt"],
  );
}

/**
 * Encrypts a `TicketPayload` using HKDF-SHA256 per-ticket subkey derivation + AES-256-GCM.
 * Format: `v1.<kid>.<salt_b64url>.<nonce_b64url>.<ciphertext_b64url>`
 */
export async function encryptTicket(
  payload: TicketPayload,
  primaryKid: string,
  masterBytes: Uint8Array,
): Promise<string> {
  const salt = crypto.getRandomValues(new Uint8Array(SALT_LEN));
  const nonce = crypto.getRandomValues(new Uint8Array(NONCE_LEN));
  const aesKey = await deriveAesKey(masterBytes, salt);
  const aad = new TextEncoder().encode(`${TICKET_VERSION}.${primaryKid}`);
  const plaintext = new TextEncoder().encode(JSON.stringify(payload));

  const ciphertextBuf = await crypto.subtle.encrypt(
    {
      name: "AES-GCM",
      iv: nonce as BufferSource,
      additionalData: aad as BufferSource,
    },
    aesKey,
    plaintext as BufferSource,
  );

  const token = [
    TICKET_VERSION,
    primaryKid,
    toBase64Url(salt),
    toBase64Url(nonce),
    toBase64Url(new Uint8Array(ciphertextBuf)),
  ].join(".");

  if (token.length > MAX_TICKET_BYTES) {
    throw new Error(
      `Minted live ticket (${token.length} bytes) exceeds maximum safe WebSocket frame size (${MAX_TICKET_BYTES} bytes). Reduce query/parameter size (e.g. avoid huge IN lists).`,
    );
  }
  return token;
}

/**
 * Decrypts and verifies a PGLiven ticket token (used by `renew()` and tests).
 */
export async function decryptTicket(
  token: string,
  keys: Map<string, Uint8Array>,
  opts?: {
    nowUnix?: number;
    maxTtlSecs?: number;
    maxSessionAgeSecs?: number;
    maxExpiredGraceSecs?: number;
  },
): Promise<TicketPayload> {
  const parts = token.split(".");
  if (parts.length !== 5) {
    throw new Error("Malformed ticket format");
  }
  const [ver, kid, saltB64, nonceB64, ctB64] = parts;
  if (ver !== TICKET_VERSION) {
    throw new Error(`Unsupported ticket version '${ver}'`);
  }
  const master = keys.get(kid);
  if (!master) {
    throw new Error(`Unknown ticket key id '${kid}'`);
  }
  const salt = fromBase64Url(saltB64);
  const nonce = fromBase64Url(nonceB64);
  const ciphertext = fromBase64Url(ctB64);
  if (salt.length !== SALT_LEN || nonce.length !== NONCE_LEN) {
    throw new Error("Malformed ticket salt or nonce");
  }

  const aesKey = await deriveAesKey(master, salt);
  const aad = new TextEncoder().encode(`${TICKET_VERSION}.${kid}`);
  const plaintextBuf = await crypto.subtle.decrypt(
    {
      name: "AES-GCM",
      iv: nonce as BufferSource,
      additionalData: aad as BufferSource,
    },
    aesKey,
    ciphertext as BufferSource,
  );

  const payload = JSON.parse(new TextDecoder().decode(plaintextBuf)) as TicketPayload;
  const now = opts?.nowUnix ?? Math.floor(Date.now() / 1000);
  const maxTtl = opts?.maxTtlSecs ?? DEFAULT_MAX_TTL_SECS;
  const maxSessionAge = Math.max(maxTtl, opts?.maxSessionAgeSecs ?? DEFAULT_MAX_SESSION_AGE_SECS);
  const grace = Math.max(0, Math.floor(opts?.maxExpiredGraceSecs ?? 0));

  if (payload.exp + grace <= now) {
    throw new Error("Ticket expired");
  }
  if (payload.iat > now + 60) {
    throw new Error("Ticket issued in the future");
  }
  if (payload.orig_iat !== undefined && payload.orig_iat > payload.iat + 60) {
    throw new Error("Ticket orig_iat is invalid");
  }
  if (payload.exp <= payload.iat || payload.exp - payload.iat > maxTtl) {
    throw new Error(`Ticket lifetime exceeds max allowed TTL (${maxTtl}s)`);
  }
  const effectiveIat =
    payload.orig_iat !== undefined ? Math.min(payload.orig_iat, payload.iat) : payload.iat;
  if (now - effectiveIat > maxSessionAge) {
    throw new Error(`Ticket session exceeded max age (${maxSessionAge}s)`);
  }
  return payload;
}

export interface PGLivenServerClient {
  readonly url: string;
  /** Public browser-facing URL embedded in `LiveQueryEnvelope.url` for zero-config client connection. */
  readonly publicUrl: string;
  createTicket(input: CreateTicketInput): Promise<string>;
  createTicketWithMeta(input: CreateTicketInput): Promise<CreatedTicket>;
  verifyTicket(token: string, opts?: { maxExpiredGraceSecs?: number }): Promise<TicketPayload>;
  /**
   * Re-mints a fresh ticket for the exact same SQL query & params without re-running the DB query.
   * Preserves `orig_iat`, enforces `maxSessionAgeSecs` (so revocations retained for at least
   * `maxSessionAgeSecs` can never be outlived), and runs optional `authorize(payload)`.
   */
  renew(oldToken: string, opts?: RenewOptions): Promise<string>;
  /** Same as `renew()`, returning `{ liveToken, expiresAt }` for accurate client scheduling. */
  renewWithMeta(oldToken: string, opts?: RenewOptions): Promise<{ liveToken: string; expiresAt: number }>;
  /**
   * Drop-in HTTP route helper for `POST /api/pgliven/renew`:
   * - `renewHandler(opts)` -> Web Fetch API (`Next.js App Router`, `Vite+`, `TanStack Start`, `Workers`, `Bun`, `Deno`)
   * - `renewHandler.hono(opts)` -> native Hono `(c) => Response`
   * - `renewHandler.node(opts)` -> native Node `http` / Express / Next.js Pages Router `(req, res) => void`
   * - `renewHandler.fastify(opts)` -> native Fastify `(request, reply) => ...`
   * - `renewHandler.event(opts)` -> SvelteKit / Astro / React Router / Remix `({ request }) => Response`
   * - `renewHandler.custom(adapter, opts)` -> plug in any custom `RenewFrameworkAdapter`
   */
  readonly renewHandler: RenewHandlerFactory;
  /**
   * Strips hydrated `data` from an envelope, returning the compact, JSON-safe `WireLiveQueryEnvelope<T>`.
   * Ideal for typed RPC frameworks like Hono (`c.header("Cache-Control", "no-store"); return c.json(pgliven.wire(env))`).
   */
  wire<T>(envelope: AnyLiveQueryEnvelope<T>): WireLiveQueryEnvelope<T>;
  /**
   * Non-blocking wake nudge (`POST /poke`). Safe to fire-and-forget; polling floor is always the backstop.
   */
  poke(opts?: PokeOptions): Promise<void>;
  /**
   * Durably revokes all active subscriptions matching any of `tags` (`POST /revoke`).
   */
  revoke(tags: string[], ttlSecs?: number): Promise<void>;
}

/**
 * Creates a PGLiven backend server client.
 * Reads `PGLIVEN_URL`, `PGLIVEN_PUBLIC_URL` (or `NEXT_PUBLIC_PGLIVEN_URL`), and `PGLIVEN_SECRET`
 * (or explicit `PGLIVEN_TICKET_KEYS` / `PGLIVEN_ADMIN_SECRET` overrides) automatically from `process.env`.
 */
export function createPGLivenServer(config: PGLivenServerConfig = {}): PGLivenServerClient {
  const resolveBaseUrl = (): string => {
    const rawUrl =
      config.url ?? readEnv(`${BRAND.envPrefix}_URL`) ?? `http://127.0.0.1:${BRAND.defaultPort}`;
    return rawUrl.replace(/\/+$/, "");
  };

  const resolvePublicUrl = (): string => {
    const rawPublicUrl =
      config.publicUrl ??
      readEnv(`${BRAND.envPrefix}_PUBLIC_URL`) ??
      readEnv(`NEXT_PUBLIC_${BRAND.envPrefix}_URL`) ??
      resolveBaseUrl();
    return rawPublicUrl.replace(/\/+$/, "");
  };

  // Resolve secrets lazily on first actual ticket/poke/revoke operation so top-level
  // `export const pgliven = createPGLiven(db)` never crashes builds, migrations, or `/health`
  // when runtime secrets are not yet loaded.
  let cachedExplicitTicketKeys: { primaryKid: string; keys: Map<string, Uint8Array> } | null = null;
  let cachedMasterSecret: string | null = null;
  let derivedPromise: Promise<DerivedMasterKeys> | null = null;

  function resolveMasterSecretOrThrow(missingMessage: string): string {
    const rawMasterSecret = config.secret ?? readEnv(`${BRAND.envPrefix}_SECRET`);
    const masterSecret = rawMasterSecret?.trim() || undefined;
    if (!masterSecret) {
      throw new Error(missingMessage);
    }
    if (masterSecret.length < 16) {
      throw new Error(
        `${BRAND.envPrefix}_SECRET must be at least 16 bytes (32+ bytes in production; run \`npx pgliven keygen\`)`,
      );
    }
    return masterSecret;
  }

  function getDerivedMaster(missingMessage: string): Promise<DerivedMasterKeys> {
    const masterSecret = resolveMasterSecretOrThrow(missingMessage);
    if (!derivedPromise || cachedMasterSecret !== masterSecret) {
      cachedMasterSecret = masterSecret;
      derivedPromise = deriveMasterSecretKeys(masterSecret);
    }
    return derivedPromise;
  }

  async function resolveTicketKeys(): Promise<{ primaryKid: string; keys: Map<string, Uint8Array> }> {
    const explicitTicketKeys = config.ticketKeys ?? readEnv(`${BRAND.envPrefix}_TICKET_KEYS`);
    if (explicitTicketKeys) {
      if (!cachedExplicitTicketKeys) {
        cachedExplicitTicketKeys = parseTicketKeys(explicitTicketKeys);
      }
      return cachedExplicitTicketKeys;
    }
    const derived = await getDerivedMaster(
      `Missing PGLiven secret: pass \`secret\` / \`ticketKeys\` or set ${BRAND.envPrefix}_SECRET (run \`npx pgliven keygen\`)`,
    );
    return {
      primaryKid: derived.kid,
      keys: new Map([[derived.kid, derived.ticketKey]]),
    };
  }

  async function resolveAdminSecret(): Promise<string> {
    const explicitAdminSecret = config.adminSecret ?? readEnv(`${BRAND.envPrefix}_ADMIN_SECRET`);
    if (explicitAdminSecret) {
      return explicitAdminSecret;
    }
    const derived = await getDerivedMaster(
      `Missing PGLiven admin secret: pass \`secret\` / \`adminSecret\` or set ${BRAND.envPrefix}_SECRET (or ${BRAND.envPrefix}_ADMIN_SECRET)`,
    );
    return derived.adminSecret;
  }

  const maxTtlSecs = Math.max(60, Math.floor(config.maxTtlSecs ?? DEFAULT_MAX_TTL_SECS));
  const maxSessionAgeSecs = Math.max(
    maxTtlSecs,
    Math.floor(config.maxSessionAgeSecs ?? DEFAULT_MAX_SESSION_AGE_SECS),
  );
  const defaultTtlSecs = Math.min(
    Math.max(10, Math.floor(config.defaultTtlSecs ?? DEFAULT_TTL_SECS)),
    maxTtlSecs,
  );
  const defaultRenewGraceSecs = Math.max(
    0,
    Math.floor(config.maxRenewGraceSecs ?? DEFAULT_RENEW_GRACE_SECS),
  );
  const fetchFn = config.fetch ?? globalThis.fetch;
  let warnedPokeError = false;

  async function createTicketWithMeta(input: CreateTicketInput): Promise<CreatedTicket> {
    const now = Math.floor(Date.now() / 1000);
    const rawTtl = input.ttlSecs ?? defaultTtlSecs;
    if (!Number.isFinite(rawTtl)) {
      throw new Error(`Invalid ttlSecs: ${String(rawTtl)}`);
    }
    const ttl = Math.max(10, Math.min(Math.floor(rawTtl), maxTtlSecs));
    const exp = now + ttl;
    if (input.maxRows !== undefined) {
      if (!Number.isFinite(input.maxRows) || Math.floor(input.maxRows) < 1) {
        throw new Error(`Invalid maxRows: ${String(input.maxRows)} (must be a positive integer)`);
      }
    }
    const payload: TicketPayload = {
      sql: input.sql,
      params: input.params,
      pk: input.pk,
      ...(input.hash !== undefined ? { hash: input.hash } : {}),
      ...(input.rls !== undefined ? { rls: input.rls } : {}),
      tags: input.tags ?? [],
      ...(input.maxRows !== undefined ? { max_rows: Math.floor(input.maxRows) } : {}),
      iat: now,
      ...(input.origIat !== undefined ? { orig_iat: Math.floor(input.origIat) } : {}),
      exp,
    };
    const { primaryKid, keys } = await resolveTicketKeys();
    const token = await encryptTicket(payload, primaryKid, keys.get(primaryKid)!);
    return { token, expiresAt: exp * 1000 };
  }

  async function createTicket(input: CreateTicketInput): Promise<string> {
    const { token } = await createTicketWithMeta(input);
    return token;
  }

  async function verifyTicket(
    token: string,
    opts?: { maxExpiredGraceSecs?: number },
  ): Promise<TicketPayload> {
    const { keys } = await resolveTicketKeys();
    return decryptTicket(token, keys, {
      maxTtlSecs,
      maxSessionAgeSecs,
      maxExpiredGraceSecs: opts?.maxExpiredGraceSecs ?? 0,
    });
  }

  async function renewWithMeta(
    oldToken: string,
    opts?: RenewOptions,
  ): Promise<{ liveToken: string; expiresAt: number }> {
    const grace = opts?.maxExpiredGraceSecs ?? defaultRenewGraceSecs;
    const existing = await verifyTicket(oldToken, { maxExpiredGraceSecs: grace });
    let effectiveRls = opts?.rls;
    let effectiveTags = opts?.tags;
    let effectiveTtlSecs = opts?.ttlSecs;
    if (opts?.authorize) {
      const decision = await opts.authorize(existing);
      if (decision === false) {
        throw new Error("Ticket renewal unauthorized");
      }
      if (decision && typeof decision === "object") {
        if (decision.allow === false) {
          throw new Error("Ticket renewal unauthorized");
        }
        if (decision.rls !== undefined) effectiveRls = decision.rls;
        if (decision.tags !== undefined) effectiveTags = decision.tags;
        if (decision.ttlSecs !== undefined) effectiveTtlSecs = decision.ttlSecs;
      }
    }
    const origIat =
      existing.orig_iat !== undefined ? Math.min(existing.orig_iat, existing.iat) : existing.iat;
    const now = Math.floor(Date.now() / 1000);
    if (now - origIat >= maxSessionAgeSecs) {
      throw new Error("Ticket session exceeded max age; refetch required");
    }
    const remainingSessionSecs = maxSessionAgeSecs - (now - origIat);
    const requestedTtl = effectiveTtlSecs ?? defaultTtlSecs;
    const boundedTtl = Math.max(10, Math.min(requestedTtl, remainingSessionSecs));
    const { token, expiresAt } = await createTicketWithMeta({
      sql: existing.sql,
      params: existing.params,
      pk: existing.pk,
      rls: effectiveRls ?? existing.rls,
      tags: effectiveTags ?? existing.tags,
      ...(existing.max_rows !== undefined ? { maxRows: existing.max_rows } : {}),
      ttlSecs: boundedTtl,
      origIat,
    });
    return { liveToken: token, expiresAt };
  }

  async function renew(oldToken: string, opts?: RenewOptions): Promise<string> {
    const { liveToken } = await renewWithMeta(oldToken, opts);
    return liveToken;
  }

  async function poke(opts?: PokeOptions): Promise<void> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), opts?.timeoutMs ?? 1500);
    if (typeof timer === "object" && "unref" in timer) {
      (timer as { unref?: () => void }).unref?.();
    }
    const promise = (async () => {
      const baseUrl = resolveBaseUrl();
      const secretHeader = await resolveAdminSecret();
      const res = await fetchFn(`${baseUrl}/poke`, {
        method: "POST",
        headers: {
          [BRAND.adminSecretHeader]: secretHeader,
        },
        signal: controller.signal,
      });
      if (res.ok) {
        warnedPokeError = false;
      } else if (!warnedPokeError) {
        warnedPokeError = true;
        const hint =
          res.status === 401 || res.status === 403
            ? "Check that PGLIVEN_SECRET (or PGLIVEN_ADMIN_SECRET) matches the PGLiven server."
            : `Check ${BRAND.envPrefix}_URL (${baseUrl}).`;
        console.warn(
          `[pgliven] POST ${baseUrl}/poke returned ${res.status}. ${hint} Falling back to polling until fixed.`,
        );
      }
    })()
      .catch((err) => {
        if (!warnedPokeError) {
          warnedPokeError = true;
          const detail = err instanceof Error ? err.message : String(err);
          console.warn(
            `[pgliven] POST ${resolveBaseUrl()}/poke failed (${detail}). Check ${BRAND.envPrefix}_URL — falling back to polling until reachable.`,
          );
        }
      })
      .finally(() => clearTimeout(timer));

    if (opts?.waitUntil) {
      try {
        opts.waitUntil(promise);
        return;
      } catch {
        // E.g. Next.js `after()` called outside a request scope — fall back cleanly.
      }
    }
    await promise;
  }

  async function revoke(tags: string[], ttlSecs?: number): Promise<void> {
    if (tags.length === 0) {
      throw new Error("revoke() requires at least one tag");
    }
    const baseUrl = resolveBaseUrl();
    const secretHeader = await resolveAdminSecret();
    const minRetention = Math.max(maxSessionAgeSecs, maxTtlSecs);
    const res = await fetchFn(`${baseUrl}/revoke`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        [BRAND.adminSecretHeader]: secretHeader,
      },
      body: JSON.stringify({
        tags,
        ttlSecs: Math.max(Math.floor(ttlSecs ?? minRetention), minRetention),
      }),
    });
    if (!res.ok) {
      const body = await res.text().catch(() => "");
      throw new Error(`PGLiven revoke failed (${res.status}): ${body}`);
    }
  }

  const renewHandler = createRenewHandlers({ renewWithMeta });

  return {
    get url() {
      return resolveBaseUrl();
    },
    get publicUrl() {
      return resolvePublicUrl();
    },
    createTicket,
    createTicketWithMeta,
    verifyTicket,
    renew,
    renewWithMeta,
    renewHandler,
    wire: (envelope) => toWireEnvelope(envelope),
    poke,
    revoke,
  };
}
