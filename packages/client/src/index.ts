import {
  applyPatchOpsToState,
  hydrateEnvelope,
  mapRowsToObjects,
  type AnyLiveQueryEnvelope,
  type ClientMessage,
  type ColumnDescriptor,
  type LiveQueryEnvelope,
  type ServerMessage,
  type WireLiveQueryEnvelope,
} from "@pgliven/core";

export type {
  AnyLiveQueryEnvelope,
  ColumnDescriptor,
  LiveQueryEnvelope,
  PatchOp,
  WireLiveQueryEnvelope,
} from "@pgliven/core";

export type RenewTokenResult = string | { liveToken: string; expiresAt?: number };
export type RenewTokenFn = (oldToken: string) => Promise<RenewTokenResult>;

export type SubscriptionStatus =
  | "connecting"
  | "live"
  | "reconnecting"
  | "paused"
  | "error"
  | "revoked";

export interface LiveError {
  code: string;
  message: string;
}

export interface PGLivenClientOptions {
  /** PGLiven WebSocket URL (e.g. `"ws://localhost:4400/ws"` or `"https://live.example.com"`). */
  url: string;
  /**
   * Optional renewal endpoint URL (e.g. `"/api/pgliven/renew"`).
   * When set, PGLiven automatically POSTs `{ token }` before expiry and expects `{ liveToken }`.
   */
  renewUrl?: string;
  /** Optional custom renewal callback called silently before tickets expire. */
  renewToken?: RenewTokenFn;
  /** Fallback renewal interval in ms when `envelope.expiresAt` is absent (default 10 min; 0 disables). */
  renewIntervalMs?: number;
  /**
   * Close WebSocket when the browser tab stays hidden for this many milliseconds
   * so idle servers can close their DB gate (default 60_000 ms; 0 disables).
   */
  visibilityPauseMs?: number;
  /** Delay before closing an idle socket with 0 subs (default 150ms — avoids React StrictMode churn). */
  closeLingerMs?: number;
  /** Optional WebSocket constructor override (defaults to `globalThis.WebSocket`). */
  WebSocket?: typeof globalThis.WebSocket;
}

export interface SubscribeOptions {
  renewToken?: RenewTokenFn;
  /** Called if the ticket expires and no `renewToken` / `renewUrl` is configured (e.g. to refetch). */
  onExpired?: () => void;
}

export interface LiveSubscription<T = unknown> {
  readonly subId: string;
  getData(): T[];
  getRows(): unknown[][];
  getStatus(): SubscriptionStatus;
  getVersion(): number | undefined;
  getError(): LiveError | undefined;
  onData(listener: (data: T[]) => void): () => void;
  onStatus(listener: (status: SubscriptionStatus, error?: LiveError) => void): () => void;
  unsubscribe(): void;
}

interface InternalSub<T = unknown> {
  subId: string;
  token: string;
  expiresAt: number;
  columns: ColumnDescriptor[];
  pk: number[];
  rows: unknown[][];
  data: T[];
  version: number | undefined;
  /** True once we have moved past initial SSR data — forces `fresh: true` if version is ever cleared! */
  hasAppliedLiveState: boolean;
  forceFresh: boolean;
  status: SubscriptionStatus;
  error: LiveError | undefined;
  dataListeners: Set<(data: T[]) => void>;
  statusListeners: Set<(status: SubscriptionStatus, error?: LiveError) => void>;
  renewToken?: RenewTokenFn;
  onExpired?: () => void;
  renewTimer?: ReturnType<typeof setTimeout>;
  renewInFlight: boolean;
  renewFailures: number;
}

export function normalizeWsUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim().replace(/\/+$/, "");
  let wsUrl = trimmed;
  if (wsUrl.startsWith("https://")) {
    wsUrl = `wss://${wsUrl.slice("https://".length)}`;
  } else if (wsUrl.startsWith("http://")) {
    wsUrl = `ws://${wsUrl.slice("http://".length)}`;
  }
  if (!wsUrl.endsWith("/ws")) {
    wsUrl = `${wsUrl}/ws`;
  }
  return wsUrl;
}

function createUrlRenewer(renewUrl: string): RenewTokenFn {
  return async (oldToken: string) => {
    const res = await fetch(renewUrl, {
      method: "POST",
      credentials: "same-origin",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ token: oldToken }),
    });
    if (!res.ok) {
      throw new Error(`Ticket renewal failed (${res.status})`);
    }
    const body = (await res.json()) as {
      liveToken?: string;
      token?: string;
      expiresAt?: number;
    };
    const next = body.liveToken ?? body.token;
    if (!next) {
      throw new Error("Renewal response missing `liveToken`");
    }
    return typeof body.expiresAt === "number"
      ? { liveToken: next, expiresAt: body.expiresAt }
      : { liveToken: next };
  };
}

function normalizeRenewResult(res: RenewTokenResult): { liveToken: string; expiresAt?: number } {
  if (typeof res === "string") return { liveToken: res };
  return res;
}

function unrefTimer(timer: ReturnType<typeof setTimeout>): void {
  if (typeof timer === "object" && "unref" in timer) {
    (timer as { unref?: () => void }).unref?.();
  }
}

/**
 * Shared, multiplexed WebSocket client for PGLiven.
 * - 1 WebSocket connection shared across all live queries on the page.
 * - Exact canonical row keys + in-place unordered updates + LIS ordered updates.
 * - Version-based reconnect + `fresh: true` recovery after server restarts (never stuck on stale A→B→A!).
 * - Adaptive proactive renewal at ~70% of ticket TTL + expired-ticket recovery.
 * - Automatic Page Visibility idle pause/resume in browsers.
 */
export class PGLivenClient {
  readonly wsUrl: string;
  private readonly wsCtor: typeof globalThis.WebSocket;
  private defaultRenewToken?: RenewTokenFn;
  private readonly fallbackRenewIntervalMs: number;
  private readonly visibilityPauseMs: number;
  private readonly closeLingerMs: number;

  private ws: WebSocket | null = null;
  private receivedHello = false;
  private bootId: string | null = null;
  private nextSubId = 1;
  private subs = new Map<string, InternalSub<unknown>>();
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private visibilityTimer: ReturnType<typeof setTimeout> | null = null;
  private closeLingerTimer: ReturnType<typeof setTimeout> | null = null;
  private pausedForVisibility = false;
  private closedPermanently = false;
  private visibilityHandler: (() => void) | null = null;

  constructor(options: PGLivenClientOptions) {
    this.wsUrl = normalizeWsUrl(options.url);
    this.wsCtor = options.WebSocket ?? globalThis.WebSocket;
    if (!this.wsCtor) {
      throw new Error("WebSocket is not available in this runtime; pass options.WebSocket");
    }
    this.defaultRenewToken =
      options.renewToken ?? (options.renewUrl ? createUrlRenewer(options.renewUrl) : undefined);
    this.fallbackRenewIntervalMs = options.renewIntervalMs ?? 10 * 60 * 1000;
    this.visibilityPauseMs = options.visibilityPauseMs ?? 60_000;
    this.closeLingerMs = options.closeLingerMs ?? 150;

    this.attachVisibilityListener();
  }

  /** Allows updating default renewal strategy on a shared client cleanly. */
  setDefaultRenewToken(fn: RenewTokenFn | undefined): void {
    this.defaultRenewToken = fn;
  }

  subscribe<T = unknown>(
    rawEnvelope: AnyLiveQueryEnvelope<T>,
    options?: SubscribeOptions,
  ): LiveSubscription<T> {
    if (this.closedPermanently) {
      throw new Error("Cannot subscribe on a closed PGLivenClient");
    }

    this.clearCloseLinger();
    const envelope = hydrateEnvelope<T>(rawEnvelope);

    const subId = `s${this.nextSubId++}`;
    const sub: InternalSub<T> = {
      subId,
      token: envelope.liveToken,
      expiresAt: envelope.expiresAt,
      columns: envelope.columns,
      pk: envelope.pk,
      rows: envelope.rows.slice(),
      data: envelope.data.slice(),
      version: undefined,
      hasAppliedLiveState: false,
      forceFresh: false,
      status: "connecting",
      error: undefined,
      dataListeners: new Set(),
      statusListeners: new Set(),
      renewToken: options?.renewToken ?? this.defaultRenewToken,
      onExpired: options?.onExpired,
      renewInFlight: false,
      renewFailures: 0,
    };

    this.subs.set(subId, sub as InternalSub<unknown>);
    this.scheduleRenewal(sub as InternalSub<unknown>);

    if (!this.pausedForVisibility) {
      // Only send subscribe immediately if `hello` was already received on this open socket;
      // otherwise `hello` handler will send it once (prevents duplicate subscribe between open & hello!).
      if (this.ws && this.ws.readyState === this.wsCtor.OPEN && this.receivedHello) {
        this.sendSubscribe(sub as InternalSub<unknown>);
      } else {
        this.ensureConnected();
      }
    }

    return {
      subId,
      getData: () => sub.data,
      getRows: () => sub.rows,
      getStatus: () => sub.status,
      getVersion: () => sub.version,
      getError: () => sub.error,
      onData: (listener) => {
        sub.dataListeners.add(listener);
        return () => {
          sub.dataListeners.delete(listener);
        };
      },
      onStatus: (listener) => {
        sub.statusListeners.add(listener);
        return () => {
          sub.statusListeners.delete(listener);
        };
      },
      unsubscribe: () => {
        this.unsubscribeById(subId);
      },
    };
  }

  /** Permanently closes the shared socket, removes it from the shared registry, and detaches listeners. */
  close(): void {
    this.closedPermanently = true;
    if (sharedClients.get(this.wsUrl) === this) {
      sharedClients.delete(this.wsUrl);
    }
    this.detachVisibilityListener();
    this.clearTimers();
    for (const sub of this.subs.values()) {
      if (sub.renewTimer) clearTimeout(sub.renewTimer);
    }
    this.subs.clear();
    if (this.ws) {
      try {
        this.ws.close(1000, "client closed");
      } catch {
        // ignore
      }
      this.ws = null;
      this.receivedHello = false;
    }
  }

  private unsubscribeById(subId: string): void {
    const sub = this.subs.get(subId);
    if (!sub) return;
    if (sub.renewTimer) clearTimeout(sub.renewTimer);
    this.subs.delete(subId);

    this.send({ type: "unsubscribe", subId });
    this.maybeScheduleIdleClose();
  }

  private maybeScheduleIdleClose(): void {
    if (this.subs.size > 0 || !this.ws) return;
    this.clearReconnectTimer();
    if (this.closeLingerMs <= 0) {
      this.closeSocketIfEmpty();
      return;
    }
    this.clearCloseLinger();
    this.closeLingerTimer = setTimeout(() => {
      this.closeLingerTimer = null;
      this.closeSocketIfEmpty();
    }, this.closeLingerMs);
    unrefTimer(this.closeLingerTimer);
  }

  private closeSocketIfEmpty(): void {
    if (this.subs.size === 0 && this.ws) {
      try {
        this.ws.close(1000, "no active subscriptions");
      } catch {
        // ignore
      }
      this.ws = null;
      this.receivedHello = false;
    }
  }

  private ensureConnected(): void {
    if (this.closedPermanently || this.pausedForVisibility || this.subs.size === 0) {
      return;
    }
    if (
      this.ws &&
      (this.ws.readyState === this.wsCtor.OPEN || this.ws.readyState === this.wsCtor.CONNECTING)
    ) {
      return;
    }

    const ws = new this.wsCtor(this.wsUrl);
    this.ws = ws;
    this.receivedHello = false;

    ws.addEventListener("message", (event) => {
      if (this.ws !== ws) return;
      const raw = typeof event.data === "string" ? event.data : String(event.data);
      let msg: ServerMessage;
      try {
        msg = JSON.parse(raw) as ServerMessage;
      } catch {
        return;
      }
      this.handleServerMessage(msg);
    });

    ws.addEventListener("close", (event) => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.receivedHello = false;

      if (this.closedPermanently || this.pausedForVisibility || this.subs.size === 0) {
        return;
      }

      for (const sub of this.subs.values()) {
        if (sub.status !== "revoked") {
          this.setStatus(sub, "reconnecting");
        }
      }

      // 1012 = rolling deploy leader handoff -> reconnect immediately!
      const isHandoff = event.code === 1012;
      this.scheduleReconnect(isHandoff ? 50 : undefined);
    });

    ws.addEventListener("error", () => {
      // `close` always follows `error` and schedules reconnect.
    });
  }

  private handleServerMessage(msg: ServerMessage): void {
    if (msg.type === "hello") {
      this.receivedHello = true;
      const serverChanged = this.bootId !== null && this.bootId !== msg.bootId;
      this.bootId = msg.bootId;
      for (const sub of this.subs.values()) {
        if (serverChanged) {
          sub.version = undefined;
          // Force a full fresh snapshot if we ever moved past SSR -> prevents A -> B -> A stale data!
          if (sub.hasAppliedLiveState) {
            sub.forceFresh = true;
          }
        }
        this.sendSubscribe(sub);
      }
      return;
    }

    const sub = msg.subId ? this.subs.get(msg.subId) : undefined;
    if (!sub) return;

    switch (msg.type) {
      case "subscribed": {
        this.reconnectAttempts = 0;
        sub.version = msg.version;
        sub.forceFresh = false;
        sub.error = undefined;
        this.setStatus(sub, "live");
        break;
      }
      case "snapshot": {
        this.reconnectAttempts = 0;
        sub.version = msg.version;
        sub.hasAppliedLiveState = true;
        sub.forceFresh = false;
        sub.error = undefined;
        sub.rows = msg.rows;
        sub.data = mapRowsToObjects(msg.rows, sub.columns);
        this.setStatus(sub, "live");
        this.emitData(sub);
        break;
      }
      case "patch": {
        this.reconnectAttempts = 0;
        sub.version = msg.version;
        sub.hasAppliedLiveState = true;
        sub.forceFresh = false;
        sub.error = undefined;
        const next = applyPatchOpsToState(
          { rows: sub.rows, data: sub.data },
          msg.ops,
          sub.columns,
          sub.pk,
        );
        sub.rows = next.rows;
        sub.data = next.data;
        this.setStatus(sub, "live");
        this.emitData(sub);
        break;
      }
      case "resync": {
        sub.version = undefined;
        sub.forceFresh = true;
        this.sendSubscribe(sub);
        break;
      }
      case "error": {
        const liveErr: LiveError = { code: msg.code, message: msg.message };
        if (msg.code === "EXPIRED") {
          if (sub.renewToken) {
            void this.attemptRenewAndResubscribe(sub);
            return;
          }
          if (sub.onExpired) {
            sub.onExpired();
            return;
          }
        }
        if (msg.code === "REVOKED") {
          if (sub.renewTimer) clearTimeout(sub.renewTimer);
          this.subs.delete(sub.subId);
          this.setStatus(sub, "revoked", liveErr);
          this.maybeScheduleIdleClose();
          return;
        }
        this.setStatus(sub, "error", liveErr);
        break;
      }
    }
  }

  private sendSubscribe(sub: InternalSub<unknown>): void {
    const mustForceFresh = sub.forceFresh || (sub.hasAppliedLiveState && sub.version === undefined);
    const msg: ClientMessage = {
      type: "subscribe",
      subId: sub.subId,
      token: sub.token,
      ...(sub.version !== undefined ? { version: sub.version } : {}),
      ...(mustForceFresh ? { fresh: true } : {}),
    };
    this.send(msg);
  }

  private send(msg: ClientMessage): void {
    if (this.ws && this.ws.readyState === this.wsCtor.OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }

  /**
   * Schedules proactive silent renewal at ~70% of remaining TTL (using `envelope.expiresAt`),
   * or falls back to `fallbackRenewIntervalMs`. Automatically retries with backoff on transient errors.
   */
  private scheduleRenewal(sub: InternalSub<unknown>, customDelayMs?: number): void {
    if (sub.renewTimer) {
      clearTimeout(sub.renewTimer);
      sub.renewTimer = undefined;
    }
    if (!sub.renewToken) return;

    let delayMs: number;
    if (customDelayMs !== undefined) {
      delayMs = customDelayMs;
    } else if (sub.expiresAt > 0) {
      const remaining = sub.expiresAt - Date.now();
      delayMs = Math.max(5_000, Math.floor(remaining * 0.7));
    } else if (this.fallbackRenewIntervalMs > 0) {
      delayMs = this.fallbackRenewIntervalMs;
    } else {
      return;
    }

    sub.renewTimer = setTimeout(() => {
      sub.renewTimer = undefined;
      void this.attemptSilentRenew(sub);
    }, delayMs);
    unrefTimer(sub.renewTimer);
  }

  private async attemptSilentRenew(sub: InternalSub<unknown>): Promise<void> {
    if (!sub.renewToken || !this.subs.has(sub.subId) || sub.renewInFlight) return;
    sub.renewInFlight = true;
    try {
      const { liveToken: freshToken, expiresAt } = normalizeRenewResult(
        await sub.renewToken(sub.token),
      );
      sub.renewInFlight = false;
      if (!this.subs.has(sub.subId)) return;
      sub.token = freshToken;
      sub.renewFailures = 0;
      if (typeof expiresAt === "number" && expiresAt > Date.now()) {
        sub.expiresAt = expiresAt;
      } else if (sub.expiresAt > 0 && this.fallbackRenewIntervalMs > 0) {
        sub.expiresAt = Date.now() + this.fallbackRenewIntervalMs / 0.7;
      }
      if (sub.status === "live") {
        this.send({ type: "renew", subId: sub.subId, token: freshToken });
      } else {
        sub.forceFresh = sub.hasAppliedLiveState;
        this.sendSubscribe(sub);
      }
      this.scheduleRenewal(sub);
    } catch {
      sub.renewInFlight = false;
      if (!this.subs.has(sub.subId)) return;
      sub.renewFailures++;
      const retryMs = Math.min(30_000, 1_000 * 2 ** Math.min(sub.renewFailures, 5));
      this.scheduleRenewal(sub, retryMs);
    }
  }

  private async attemptRenewAndResubscribe(sub: InternalSub<unknown>): Promise<void> {
    if (!sub.renewToken || !this.subs.has(sub.subId) || sub.renewInFlight) return;
    sub.renewInFlight = true;
    try {
      const { liveToken: freshToken, expiresAt } = normalizeRenewResult(
        await sub.renewToken(sub.token),
      );
      sub.renewInFlight = false;
      if (!this.subs.has(sub.subId)) return;
      sub.token = freshToken;
      sub.renewFailures = 0;
      if (typeof expiresAt === "number" && expiresAt > Date.now()) {
        sub.expiresAt = expiresAt;
      }
      sub.version = undefined;
      sub.forceFresh = sub.hasAppliedLiveState;
      this.sendSubscribe(sub);
      this.scheduleRenewal(sub);
    } catch (err) {
      sub.renewInFlight = false;
      if (!this.subs.has(sub.subId)) return;
      sub.renewFailures++;
      if (sub.renewFailures <= 4) {
        const retryMs = Math.min(15_000, 1_000 * 2 ** sub.renewFailures);
        this.setStatus(sub, "reconnecting");
        this.scheduleRenewal(sub, retryMs);
      } else {
        this.setStatus(sub, "error", {
          code: "RENEW_FAILED",
          message: err instanceof Error ? err.message : "Failed to renew ticket",
        });
      }
    }
  }

  private scheduleReconnect(overrideDelayMs?: number): void {
    this.clearReconnectTimer();
    const attempt = this.reconnectAttempts++;
    const base = overrideDelayMs ?? Math.min(10_000, 250 * 2 ** Math.min(attempt, 6));
    const jitter = overrideDelayMs !== undefined ? 0 : Math.floor(Math.random() * 150);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.ensureConnected();
    }, base + jitter);
    unrefTimer(this.reconnectTimer);
  }

  private attachVisibilityListener(): void {
    if (this.visibilityPauseMs <= 0 || typeof document === "undefined") return;
    this.visibilityHandler = () => {
      if (document.visibilityState === "hidden") {
        if (this.visibilityTimer) clearTimeout(this.visibilityTimer);
        this.visibilityTimer = setTimeout(() => {
          this.visibilityTimer = null;
          if (this.subs.size === 0) return;
          this.pausedForVisibility = true;
          this.clearReconnectTimer();
          if (this.ws) {
            try {
              this.ws.close(1000, "tab hidden idle pause");
            } catch {
              // ignore
            }
            this.ws = null;
            this.receivedHello = false;
          }
          for (const sub of this.subs.values()) {
            this.setStatus(sub, "paused");
          }
        }, this.visibilityPauseMs);
      } else {
        if (this.visibilityTimer) {
          clearTimeout(this.visibilityTimer);
          this.visibilityTimer = null;
        }
        if (this.pausedForVisibility) {
          this.pausedForVisibility = false;
          for (const sub of this.subs.values()) {
            this.setStatus(sub, "reconnecting");
          }
          this.ensureConnected();
        }
      }
    };
    document.addEventListener("visibilitychange", this.visibilityHandler);
  }

  private detachVisibilityListener(): void {
    if (this.visibilityHandler && typeof document !== "undefined") {
      document.removeEventListener("visibilitychange", this.visibilityHandler);
      this.visibilityHandler = null;
    }
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearCloseLinger(): void {
    if (this.closeLingerTimer) {
      clearTimeout(this.closeLingerTimer);
      this.closeLingerTimer = null;
    }
  }

  private clearTimers(): void {
    this.clearReconnectTimer();
    this.clearCloseLinger();
    if (this.visibilityTimer) {
      clearTimeout(this.visibilityTimer);
      this.visibilityTimer = null;
    }
  }

  private emitData(sub: InternalSub<unknown>): void {
    for (const listener of sub.dataListeners) {
      listener(sub.data);
    }
  }

  private setStatus(
    sub: InternalSub<unknown>,
    status: SubscriptionStatus,
    error?: LiveError,
  ): void {
    sub.status = status;
    sub.error = error;
    for (const listener of sub.statusListeners) {
      listener(status, error);
    }
  }
}

const sharedClients = new Map<string, PGLivenClient>();

export function createPGLivenClient(options: PGLivenClientOptions): PGLivenClient {
  return new PGLivenClient(options);
}

/**
 * Returns a page-wide shared `PGLivenClient` keyed by normalized WebSocket URL so
 * multiple components share a single WebSocket connection automatically.
 */
export function getSharedPGLivenClient(options: PGLivenClientOptions): PGLivenClient {
  const key = normalizeWsUrl(options.url);
  let client = sharedClients.get(key);
  if (!client) {
    client = new PGLivenClient(options);
    sharedClients.set(key, client);
  } else if (options.renewToken) {
    client.setDefaultRenewToken(options.renewToken);
  } else if (options.renewUrl) {
    client.setDefaultRenewToken(createUrlRenewer(options.renewUrl));
  }
  return client;
}
