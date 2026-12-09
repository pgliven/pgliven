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
import {
  executePGLivenFetch,
  PGLivenHttpError,
  resolveHttpUrl,
  type HeadersProvider,
  type PGLivenHttpOptions,
} from "./http-transport.js";
import {
  detectBrowserTabBridge,
  makeRemoteSubId,
  parseRemoteSubId,
  type BroadcastChannelLike,
  type LockManagerLike,
  type TabBridgePacket,
} from "./tab-bridge.js";

export type {
  AnyLiveQueryEnvelope,
  ColumnDescriptor,
  LiveQueryEnvelope,
  PatchOp,
  WireLiveQueryEnvelope,
} from "@pgliven/core";
export {
  executePGLivenFetch,
  PGLivenHttpError,
  resolveHttpUrl,
  type HeadersProvider,
  type PGLivenHttpOptions,
} from "./http-transport.js";
export type { BroadcastChannelLike, LockManagerLike } from "./tab-bridge.js";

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
  /** HTTP status code when the error originated from a fetch or token renewal (e.g. 401, 403). */
  status?: number;
}

export interface PGLivenClientOptions extends PGLivenHttpOptions {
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
  /**
   * Share a single WebSocket connection across same-origin browser tabs via
   * `BroadcastChannel` + Web Locks (`navigator.locks`) leader election.
   * Defaults to `true` in browsers when supported (disabled automatically when a custom
   * `WebSocket` constructor is provided unless explicitly set to `true`).
   */
  sharedTab?: boolean;
  /** Optional callback invoked when ticket renewal fails (especially on HTTP 401/403). */
  onRenewError?: (error: PGLivenHttpError | Error) => void;
  /** Optional WebSocket constructor override (defaults to `globalThis.WebSocket`). */
  WebSocket?: typeof globalThis.WebSocket;
  /** Optional `BroadcastChannel` override (mainly for testing multi-tab sharing). */
  BroadcastChannel?: new (name: string) => BroadcastChannelLike;
  /** Optional Web Locks override (mainly for testing multi-tab sharing). */
  locks?: LockManagerLike;
}

export interface PGLivenClientConfigurePatch extends PGLivenHttpOptions {
  renewUrl?: string;
  renewToken?: RenewTokenFn;
  onRenewError?: (error: PGLivenHttpError | Error) => void;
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
  expiredWhileRenewing: boolean;
  renewFailures: number;
}

export function normalizeWsUrl(rawUrl: string): string {
  let trimmed = rawUrl.trim();
  // Resolve relative `/ws` paths against `window.location` in browsers.
  if (trimmed.startsWith("/") && typeof window !== "undefined" && window.location?.host) {
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    trimmed = `${proto}//${window.location.host}${trimmed}`;
  }
  const qIdx = trimmed.indexOf("?");
  const query = qIdx >= 0 ? trimmed.slice(qIdx) : "";
  let base = (qIdx >= 0 ? trimmed.slice(0, qIdx) : trimmed).replace(/\/+$/, "");
  if (base.startsWith("https://")) {
    base = `wss://${base.slice("https://".length)}`;
  } else if (base.startsWith("http://")) {
    base = `ws://${base.slice("http://".length)}`;
  }
  if (!base.endsWith("/ws")) {
    base = `${base}/ws`;
  }
  return `${base}${query}`;
}

function createUrlRenewer(
  renewUrl: string,
  getHttpOptions: () => PGLivenHttpOptions,
): RenewTokenFn {
  return async (oldToken: string) => {
    const res = await executePGLivenFetch(renewUrl, getHttpOptions(), {
      method: "POST",
      defaultContentType: "application/json",
      body: JSON.stringify({ token: oldToken }),
    });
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
interface RemoteSub {
  wireSubId: string;
  tabId: string;
  localSubId: string;
  token: string;
  version: number | undefined;
  hasAppliedLiveState: boolean;
  forceFresh: boolean;
}

type TabRole = "direct" | "leader" | "follower";

function randomTabId(): string {
  return `t${Math.random().toString(36).slice(2, 10)}`;
}

export class PGLivenClient {
  readonly wsUrl: string;
  private readonly wsCtor: typeof globalThis.WebSocket;
  private httpOptions: PGLivenHttpOptions;
  private defaultRenewToken?: RenewTokenFn;
  private onRenewError?: (error: PGLivenHttpError | Error) => void;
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
  private pausedManually = false;
  private closedPermanently = false;
  private visibilityHandler: (() => void) | null = null;
  private onlineHandler: (() => void) | null = null;

  // Multi-tab WebSocket sharing (BroadcastChannel + Web Locks leader election)
  private readonly tabId = randomTabId();
  private tabRole: TabRole = "direct";
  private knownLeaderId: string | null = null;
  private tabChannel: BroadcastChannelLike | null = null;
  private tabMessageHandler: ((ev: { data: unknown }) => void) | null = null;
  private pageHideHandler: (() => void) | null = null;
  private releaseTabLock: (() => void) | null = null;
  private remoteSubs = new Map<string, RemoteSub>();
  private pingSeq = 0;
  private followerLastPingSeq = new Map<string, number>();
  private followerPingTimer: ReturnType<typeof setInterval> | null = null;

  constructor(options: PGLivenClientOptions) {
    this.wsUrl = normalizeWsUrl(options.url);
    this.wsCtor = options.WebSocket ?? globalThis.WebSocket;
    if (!this.wsCtor) {
      throw new Error("WebSocket is not available in this runtime; pass options.WebSocket");
    }
    this.httpOptions = {
      baseUrl: options.baseUrl,
      headers: options.headers,
      credentials: options.credentials,
      fetch: options.fetch,
    };
    this.onRenewError = options.onRenewError;
    this.defaultRenewToken =
      options.renewToken ??
      (options.renewUrl ? createUrlRenewer(options.renewUrl, () => this.httpOptions) : undefined);
    this.fallbackRenewIntervalMs = options.renewIntervalMs ?? 10 * 60 * 1000;
    this.visibilityPauseMs = options.visibilityPauseMs ?? 60_000;
    this.closeLingerMs = options.closeLingerMs ?? 150;

    const wantSharedTab = options.sharedTab ?? !options.WebSocket;
    if (wantSharedTab) {
      const bridge = detectBrowserTabBridge(options.BroadcastChannel, options.locks);
      if (bridge) {
        this.initTabBridge(bridge.ChannelCtor, bridge.locks);
      }
    }

    this.attachVisibilityListener();
  }

  /** Current multi-tab coordination role (`"leader"`, `"follower"`, or `"direct"`). */
  getTabRole(): TabRole {
    return this.tabRole;
  }

  /** Updates HTTP transport / renewal configuration dynamically (takes effect for existing subs). */
  configure(patch: PGLivenClientConfigurePatch): void {
    if ("baseUrl" in patch) this.httpOptions.baseUrl = patch.baseUrl;
    if ("headers" in patch) this.httpOptions.headers = patch.headers;
    if ("credentials" in patch) this.httpOptions.credentials = patch.credentials;
    if ("fetch" in patch) this.httpOptions.fetch = patch.fetch;
    if ("onRenewError" in patch) this.onRenewError = patch.onRenewError;

    if ("renewToken" in patch || "renewUrl" in patch) {
      const hadDefault = Boolean(this.defaultRenewToken);
      this.defaultRenewToken =
        patch.renewToken ??
        (patch.renewUrl ? createUrlRenewer(patch.renewUrl, () => this.httpOptions) : undefined);
      if (!hadDefault && this.defaultRenewToken && !this.isPaused()) {
        for (const sub of this.subs.values()) {
          if (!sub.renewTimer && !sub.renewInFlight) {
            this.scheduleRenewal(sub);
          }
        }
      }
    }
  }

  /** Allows updating default renewal strategy on a shared client cleanly. */
  setDefaultRenewToken(fn: RenewTokenFn | undefined): void {
    this.configure({ renewToken: fn });
  }

  /** Pauses live subscriptions & renewal timers (e.g. Expo/React Native `AppState` background). */
  pause(): void {
    if (this.pausedManually || this.closedPermanently) return;
    const wasPaused = this.isPaused();
    this.pausedManually = true;
    if (!wasPaused) {
      this.enterPausedState("client paused");
    }
  }

  /** Resumes live subscriptions after `pause()` (proactively renews expired tickets). */
  resume(): void {
    if (!this.pausedManually || this.closedPermanently) return;
    this.pausedManually = false;
    if (!this.isPaused()) {
      this.exitPausedState();
    }
  }

  /** Drops all active subscriptions and closes the socket without permanently killing the client (safe for logout/account switch). */
  reset(): void {
    if (this.closedPermanently) return;
    this.clearReconnectTimer();
    this.clearCloseLinger();
    for (const sub of this.subs.values()) {
      if (sub.renewTimer) clearTimeout(sub.renewTimer);
      this.send({ type: "unsubscribe", subId: sub.subId });
    }
    this.subs.clear();
    if (this.tabRole !== "follower" && this.remoteSubs.size === 0 && this.ws) {
      try {
        this.ws.close(1000, "client reset");
      } catch {
        // ignore
      }
      this.ws = null;
      this.receivedHello = false;
    }
  }

  private isPaused(): boolean {
    return this.pausedForVisibility || this.pausedManually;
  }

  private resolveRenewer(sub: InternalSub<unknown>): RenewTokenFn | undefined {
    return sub.renewToken ?? this.defaultRenewToken;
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
      status: this.isPaused() ? "paused" : "connecting",
      error: undefined,
      dataListeners: new Set(),
      statusListeners: new Set(),
      renewToken: options?.renewToken,
      onExpired: options?.onExpired,
      renewInFlight: false,
      expiredWhileRenewing: false,
      renewFailures: 0,
    };

    this.subs.set(subId, sub as InternalSub<unknown>);
    if (!this.isPaused()) {
      this.scheduleRenewal(sub as InternalSub<unknown>);
      if (this.tabRole === "follower") {
        this.sendSubscribe(sub as InternalSub<unknown>);
      } else if (this.ws && this.ws.readyState === this.wsCtor.OPEN && this.receivedHello) {
        // Only send subscribe immediately if `hello` was already received on this open socket;
        // otherwise `hello` handler will send it once (prevents duplicate subscribe between open & hello!).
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
    this.teardownTabBridge();
    this.clearTimers();
    for (const sub of this.subs.values()) {
      if (sub.renewTimer) clearTimeout(sub.renewTimer);
    }
    this.subs.clear();
    this.remoteSubs.clear();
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

  private totalActiveSubs(): number {
    const localActive = this.isPaused() ? 0 : this.subs.size;
    return localActive + this.remoteSubs.size;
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
    if (this.tabRole === "follower") return;
    if (this.totalActiveSubs() > 0 || !this.ws) return;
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
    if (this.totalActiveSubs() === 0 && this.ws) {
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
    if (this.closedPermanently || this.tabRole === "follower" || this.totalActiveSubs() === 0) {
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

      if (this.closedPermanently || this.totalActiveSubs() === 0) {
        return;
      }

      if (!this.isPaused()) {
        for (const sub of this.subs.values()) {
          if (sub.status !== "revoked") {
            this.setStatus(sub, "reconnecting");
          }
        }
      }
      if (this.tabRole === "leader") {
        this.postTabPacket({ type: "leader_ws_close", leaderId: this.tabId });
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
      if (!this.isPaused()) {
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
      }
      if (this.tabRole === "leader") {
        for (const remote of this.remoteSubs.values()) {
          if (serverChanged) {
            remote.version = undefined;
            if (remote.hasAppliedLiveState) {
              remote.forceFresh = true;
            }
          }
          this.sendRemoteSubscribe(remote);
        }
        this.postTabPacket({
          type: "leader_hello",
          leaderId: this.tabId,
          bootId: this.bootId,
        });
      }
      return;
    }

    if (this.tabRole === "leader" && msg.subId) {
      const parsed = parseRemoteSubId(msg.subId);
      if (parsed) {
        this.forwardServerMsgToFollower(msg.subId, parsed.tabId, parsed.localSubId, msg);
        return;
      }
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
        if (sub.version !== undefined && msg.version < sub.version) {
          break;
        }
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
        if (sub.version !== undefined && msg.version <= sub.version) {
          break;
        }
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
        if (!this.isPaused()) {
          this.sendSubscribe(sub);
        }
        break;
      }
      case "error": {
        const liveErr: LiveError = { code: msg.code, message: msg.message };
        if (msg.code === "EXPIRED") {
          if (sub.renewInFlight) {
            sub.expiredWhileRenewing = true;
            return;
          }
          if (this.resolveRenewer(sub)) {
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
    if (this.tabRole === "follower") {
      this.postTabPacket({ type: "client_msg", tabId: this.tabId, msg });
      return;
    }
    this.sendRawWs(msg);
  }

  private sendRawWs(msg: ClientMessage): void {
    if (this.ws && this.ws.readyState === this.wsCtor.OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }

  private sendRemoteSubscribe(remote: RemoteSub): void {
    const mustForceFresh =
      remote.forceFresh || (remote.hasAppliedLiveState && remote.version === undefined);
    this.sendRawWs({
      type: "subscribe",
      subId: remote.wireSubId,
      token: remote.token,
      ...(remote.version !== undefined ? { version: remote.version } : {}),
      ...(mustForceFresh ? { fresh: true } : {}),
    });
  }

  private initTabBridge(
    ChannelCtor: new (name: string) => BroadcastChannelLike,
    locks: LockManagerLike,
  ): void {
    this.tabRole = "follower";
    const channelName = `pgliven:v1:${this.wsUrl}`;
    const channel = new ChannelCtor(channelName);
    this.tabChannel = channel;

    this.tabMessageHandler = (ev: { data: unknown }) => {
      this.handleTabPacket(ev.data as TabBridgePacket);
    };
    channel.addEventListener("message", this.tabMessageHandler);

    if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
      this.pageHideHandler = () => {
        if (this.tabRole === "follower") {
          this.postTabPacket({ type: "follower_bye", tabId: this.tabId });
        }
      };
      window.addEventListener("pagehide", this.pageHideHandler);
    }

    this.postTabPacket({ type: "follower_hello", tabId: this.tabId });

    void locks
      .request(channelName, () => {
        if (this.closedPermanently) return;
        return new Promise<void>((resolve) => {
          this.releaseTabLock = resolve;
          this.promoteToLeader();
        });
      })
      .catch(() => {
        // Sandboxed iframe / opaque origin / aborted lock -> fall back cleanly to direct WS!
        if (this.closedPermanently || this.tabRole !== "follower") return;
        this.teardownTabBridge();
        this.tabRole = "direct";
        if (this.totalActiveSubs() > 0) {
          this.ensureConnected();
        }
      });
  }

  private promoteToLeader(): void {
    if (this.closedPermanently) return;
    this.tabRole = "leader";
    this.startFollowerHeartbeat();
    this.postTabPacket({
      type: "leader_hello",
      leaderId: this.tabId,
      bootId: this.bootId,
    });
    if (this.totalActiveSubs() > 0) {
      this.ensureConnected();
    }
  }

  private teardownTabBridge(): void {
    if (this.followerPingTimer) {
      clearInterval(this.followerPingTimer);
      this.followerPingTimer = null;
    }
    if (this.tabRole === "follower") {
      this.postTabPacket({ type: "follower_bye", tabId: this.tabId });
    }
    if (this.pageHideHandler && typeof window !== "undefined") {
      window.removeEventListener("pagehide", this.pageHideHandler);
      this.pageHideHandler = null;
    }
    if (this.tabChannel) {
      if (this.tabMessageHandler) {
        this.tabChannel.removeEventListener("message", this.tabMessageHandler);
        this.tabMessageHandler = null;
      }
      try {
        this.tabChannel.close();
      } catch {
        // ignore
      }
      this.tabChannel = null;
    }
    if (this.releaseTabLock) {
      const release = this.releaseTabLock;
      this.releaseTabLock = null;
      release();
    }
    this.followerLastPingSeq.clear();
  }

  private postTabPacket(packet: TabBridgePacket): void {
    try {
      this.tabChannel?.postMessage(packet);
    } catch {
      // ignore closed channel
    }
  }

  private startFollowerHeartbeat(): void {
    if (this.followerPingTimer) return;
    this.followerPingTimer = setInterval(() => {
      if (this.tabRole !== "leader" || this.remoteSubs.size === 0) return;
      for (const [tabId, seenSeq] of this.followerLastPingSeq.entries()) {
        if (seenSeq < this.pingSeq) {
          // Prune stale follower and post `resync` per pruned sub so any frozen/thawed tab
          // self-heals immediately when it resumes (0 new packet types, immune to timer throttling!).
          this.removeFollowerSubs(tabId, true);
        }
      }
      if (this.remoteSubs.size > 0) {
        this.pingSeq += 1;
        this.postTabPacket({ type: "ping", leaderId: this.tabId });
      }
    }, 30_000);
    unrefTimer(this.followerPingTimer as unknown as ReturnType<typeof setTimeout>);
  }

  private removeFollowerSubs(tabId: string, notifyResync = false): void {
    this.followerLastPingSeq.delete(tabId);
    let removed = false;
    for (const [wireSubId, remote] of this.remoteSubs.entries()) {
      if (remote.tabId === tabId) {
        this.remoteSubs.delete(wireSubId);
        this.sendRawWs({ type: "unsubscribe", subId: wireSubId });
        if (notifyResync) {
          this.postTabPacket({
            type: "server_msg",
            targetTabId: tabId,
            msg: { type: "resync", subId: remote.localSubId, reason: "tab_heartbeat_resync" },
          });
        }
        removed = true;
      }
    }
    if (removed) {
      this.maybeScheduleIdleClose();
    }
  }

  private forwardServerMsgToFollower(
    wireSubId: string,
    tabId: string,
    localSubId: string,
    msg: ServerMessage,
  ): void {
    const remote = this.remoteSubs.get(wireSubId);
    if (!remote) return;
    if (msg.type === "subscribed") {
      if (remote.version === undefined || msg.version > remote.version) {
        remote.version = msg.version;
      }
      remote.forceFresh = false;
    } else if (msg.type === "snapshot" || msg.type === "patch") {
      if (remote.version === undefined || msg.version > remote.version) {
        remote.version = msg.version;
      }
      remote.hasAppliedLiveState = true;
      remote.forceFresh = false;
    } else if (msg.type === "error" && (msg.code === "REVOKED" || msg.code === "EXPIRED")) {
      this.remoteSubs.delete(wireSubId);
      this.maybeScheduleIdleClose();
    }
    const localMsg = { ...msg, subId: localSubId } as ServerMessage;
    this.postTabPacket({ type: "server_msg", targetTabId: tabId, msg: localMsg });
  }

  private handleTabPacket(packet: TabBridgePacket): void {
    if (!packet || typeof packet !== "object" || this.closedPermanently) return;

    if (this.tabRole === "leader") {
      switch (packet.type) {
        case "follower_hello": {
          this.followerLastPingSeq.set(packet.tabId, this.pingSeq);
          this.postTabPacket({
            type: "leader_hello",
            leaderId: this.tabId,
            bootId: this.bootId,
          });
          break;
        }
        case "follower_bye": {
          this.removeFollowerSubs(packet.tabId, false);
          break;
        }
        case "pong": {
          this.followerLastPingSeq.set(packet.tabId, this.pingSeq);
          break;
        }
        case "client_msg": {
          this.followerLastPingSeq.set(packet.tabId, this.pingSeq);
          const m = packet.msg;
          const wireSubId = makeRemoteSubId(packet.tabId, m.subId);
          if (m.type === "subscribe") {
            this.clearCloseLinger();
            const existing = this.remoteSubs.get(wireSubId);
            const remote: RemoteSub = {
              wireSubId,
              tabId: packet.tabId,
              localSubId: m.subId,
              token: m.token,
              version: m.version,
              hasAppliedLiveState: existing?.hasAppliedLiveState ?? false,
              forceFresh: Boolean(m.fresh),
            };
            this.remoteSubs.set(wireSubId, remote);
            if (this.ws && this.ws.readyState === this.wsCtor.OPEN && this.receivedHello) {
              this.sendRemoteSubscribe(remote);
            } else {
              this.ensureConnected();
            }
          } else if (m.type === "renew") {
            const existing = this.remoteSubs.get(wireSubId);
            if (existing) {
              existing.token = m.token;
              this.sendRawWs({ type: "renew", subId: wireSubId, token: m.token });
            }
          } else if (m.type === "unsubscribe") {
            if (this.remoteSubs.delete(wireSubId)) {
              this.sendRawWs({ type: "unsubscribe", subId: wireSubId });
              this.maybeScheduleIdleClose();
            }
          }
          break;
        }
      }
      return;
    }

    if (this.tabRole === "follower") {
      switch (packet.type) {
        case "leader_hello": {
          const leaderChanged = this.knownLeaderId !== packet.leaderId;
          this.knownLeaderId = packet.leaderId;
          const serverChanged =
            packet.bootId !== null && this.bootId !== null && this.bootId !== packet.bootId;
          if (packet.bootId !== null) {
            this.bootId = packet.bootId;
          }
          if (serverChanged) {
            for (const sub of this.subs.values()) {
              sub.version = undefined;
              if (sub.hasAppliedLiveState) {
                sub.forceFresh = true;
              }
            }
          }
          // Only re-send subscriptions when attaching to a new leader (when the SAME leader
          // reconnects to the server, it already re-subscribes all known `remoteSubs` directly).
          if (leaderChanged && !this.isPaused()) {
            for (const sub of this.subs.values()) {
              this.sendSubscribe(sub);
            }
          }
          break;
        }
        case "leader_ws_close": {
          if (!this.isPaused()) {
            for (const sub of this.subs.values()) {
              if (sub.status !== "revoked") {
                this.setStatus(sub, "reconnecting");
              }
            }
          }
          break;
        }
        case "server_msg": {
          if (packet.targetTabId === this.tabId) {
            this.handleServerMessage(packet.msg);
          }
          break;
        }
        case "ping": {
          if (this.subs.size > 0 && !this.isPaused()) {
            this.postTabPacket({ type: "pong", tabId: this.tabId });
          }
          break;
        }
      }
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
    if (this.isPaused() || !this.resolveRenewer(sub)) return;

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

  private isAuthHttpError(err: unknown): err is PGLivenHttpError {
    return err instanceof PGLivenHttpError && (err.status === 401 || err.status === 403);
  }

  private handleTerminalRenewError(sub: InternalSub<unknown>, err: unknown): void {
    if (err instanceof Error) {
      this.onRenewError?.(err);
    }
    if (sub.onExpired) {
      sub.onExpired();
      return;
    }
    const status = err instanceof PGLivenHttpError ? err.status : undefined;
    const code =
      status === 401 ? "UNAUTHORIZED" : status === 403 ? "FORBIDDEN" : "RENEW_FAILED";
    this.setStatus(sub, "error", {
      code,
      message: err instanceof Error ? err.message : "Failed to renew ticket",
      ...(status !== undefined ? { status } : {}),
    });
  }

  private async attemptSilentRenew(sub: InternalSub<unknown>): Promise<void> {
    const renewer = this.resolveRenewer(sub);
    if (!renewer || !this.subs.has(sub.subId) || sub.renewInFlight || this.isPaused()) return;
    sub.renewInFlight = true;
    sub.expiredWhileRenewing = false;
    try {
      const { liveToken: freshToken, expiresAt } = normalizeRenewResult(
        await renewer(sub.token),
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
      const needResub = sub.expiredWhileRenewing || sub.status !== "live";
      sub.expiredWhileRenewing = false;
      if (!this.isPaused()) {
        if (!needResub) {
          this.send({ type: "renew", subId: sub.subId, token: freshToken });
        } else {
          sub.version = undefined;
          sub.forceFresh = sub.hasAppliedLiveState;
          this.sendSubscribe(sub);
        }
        this.scheduleRenewal(sub);
      }
    } catch (err) {
      sub.renewInFlight = false;
      const expiredDuring = sub.expiredWhileRenewing;
      sub.expiredWhileRenewing = false;
      if (!this.subs.has(sub.subId) || this.isPaused()) return;
      if (this.isAuthHttpError(err)) {
        this.handleTerminalRenewError(sub, err);
        return;
      }
      sub.renewFailures++;
      if (sub.renewFailures <= 5 && !expiredDuring) {
        const retryMs = Math.min(30_000, 1_000 * 2 ** Math.min(sub.renewFailures, 5));
        this.scheduleRenewal(sub, retryMs);
      } else {
        this.handleTerminalRenewError(sub, err);
      }
    }
  }

  private async attemptRenewAndResubscribe(sub: InternalSub<unknown>): Promise<void> {
    const renewer = this.resolveRenewer(sub);
    if (!renewer || !this.subs.has(sub.subId) || sub.renewInFlight || this.isPaused()) return;
    sub.renewInFlight = true;
    sub.expiredWhileRenewing = false;
    try {
      const { liveToken: freshToken, expiresAt } = normalizeRenewResult(
        await renewer(sub.token),
      );
      sub.renewInFlight = false;
      if (!this.subs.has(sub.subId)) return;
      sub.token = freshToken;
      sub.renewFailures = 0;
      if (typeof expiresAt === "number" && expiresAt > Date.now()) {
        sub.expiresAt = expiresAt;
      }
      if (!this.isPaused()) {
        sub.version = undefined;
        sub.forceFresh = sub.hasAppliedLiveState;
        this.sendSubscribe(sub);
        this.scheduleRenewal(sub);
      }
    } catch (err) {
      sub.renewInFlight = false;
      sub.expiredWhileRenewing = false;
      if (!this.subs.has(sub.subId) || this.isPaused()) return;
      if (this.isAuthHttpError(err)) {
        this.handleTerminalRenewError(sub, err);
        return;
      }
      sub.renewFailures++;
      if (sub.renewFailures <= 3) {
        const retryMs = Math.min(10_000, 1_000 * 2 ** sub.renewFailures);
        this.setStatus(sub, "reconnecting");
        this.scheduleRenewal(sub, retryMs);
      } else {
        this.handleTerminalRenewError(sub, err);
      }
    }
  }

  private enterPausedState(reason: string): void {
    for (const sub of this.subs.values()) {
      if (sub.renewTimer) {
        clearTimeout(sub.renewTimer);
        sub.renewTimer = undefined;
      }
      this.send({ type: "unsubscribe", subId: sub.subId });
      this.setStatus(sub, "paused");
    }
    if (this.tabRole !== "follower" && this.remoteSubs.size === 0) {
      this.clearReconnectTimer();
      if (this.ws) {
        try {
          this.ws.close(1000, reason);
        } catch {
          // ignore
        }
        this.ws = null;
        this.receivedHello = false;
      }
    }
  }

  private exitPausedState(): void {
    this.reconnectAttempts = 0;
    const now = Date.now();
    const readyToSubscribe: InternalSub<unknown>[] = [];

    for (const sub of this.subs.values()) {
      if (sub.status === "revoked") continue;
      this.setStatus(sub, "reconnecting");
      const nearExpiry = sub.expiresAt > 0 && sub.expiresAt <= now + 10_000;
      if (nearExpiry) {
        if (this.resolveRenewer(sub)) {
          void this.attemptRenewAndResubscribe(sub);
        } else if (sub.onExpired) {
          sub.onExpired();
        } else {
          readyToSubscribe.push(sub);
        }
      } else {
        this.scheduleRenewal(sub);
        readyToSubscribe.push(sub);
      }
    }

    if (readyToSubscribe.length === 0) return;

    if (this.tabRole === "follower") {
      for (const sub of readyToSubscribe) {
        this.sendSubscribe(sub);
      }
    } else if (this.ws && this.ws.readyState === this.wsCtor.OPEN && this.receivedHello) {
      for (const sub of readyToSubscribe) {
        this.sendSubscribe(sub);
      }
    } else {
      this.ensureConnected();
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
    if (
      this.visibilityPauseMs > 0 &&
      typeof document !== "undefined" &&
      typeof document.addEventListener === "function"
    ) {
      this.visibilityHandler = () => {
        if (document.visibilityState === "hidden") {
          if (this.visibilityTimer) clearTimeout(this.visibilityTimer);
          this.visibilityTimer = setTimeout(() => {
            this.visibilityTimer = null;
            if (this.subs.size === 0 || this.pausedForVisibility) return;
            const wasPaused = this.isPaused();
            this.pausedForVisibility = true;
            if (!wasPaused) {
              this.enterPausedState("tab hidden idle pause");
            }
          }, this.visibilityPauseMs);
        } else {
          if (this.visibilityTimer) {
            clearTimeout(this.visibilityTimer);
            this.visibilityTimer = null;
          }
          if (this.pausedForVisibility) {
            this.pausedForVisibility = false;
            if (!this.isPaused()) {
              this.exitPausedState();
            }
          }
        }
      };
      document.addEventListener("visibilitychange", this.visibilityHandler);
    }

    if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
      this.onlineHandler = () => {
        if (this.closedPermanently || this.isPaused() || this.tabRole === "follower") return;
        if (this.totalActiveSubs() > 0 && !this.ws) {
          this.reconnectAttempts = 0;
          this.clearReconnectTimer();
          this.ensureConnected();
        }
      };
      window.addEventListener("online", this.onlineHandler);
    }
  }

  private detachVisibilityListener(): void {
    if (
      this.visibilityHandler &&
      typeof document !== "undefined" &&
      typeof document.removeEventListener === "function"
    ) {
      document.removeEventListener("visibilitychange", this.visibilityHandler);
      this.visibilityHandler = null;
    }
    if (
      this.onlineHandler &&
      typeof window !== "undefined" &&
      typeof window.removeEventListener === "function"
    ) {
      window.removeEventListener("online", this.onlineHandler);
      this.onlineHandler = null;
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
  } else {
    client.configure({
      baseUrl: options.baseUrl,
      headers: options.headers,
      credentials: options.credentials,
      fetch: options.fetch,
      renewUrl: options.renewUrl,
      renewToken: options.renewToken,
      onRenewError: options.onRenewError,
    });
  }
  return client;
}
