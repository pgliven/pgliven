"use client";

import {
  createPGLivenClient,
  executePGLivenFetch,
  getSharedPGLivenClient,
  PGLivenHttpError,
  type HeadersProvider,
  type LiveError,
  type PGLivenClient,
  type PGLivenClientOptions,
  type PGLivenHttpOptions,
  type RenewTokenFn,
  type RenewTokenResult,
  type SubscriptionStatus,
} from "@pgliven/client";
import {
  hydrateEnvelope,
  type AnyLiveQueryEnvelope,
  type LiveQueryEnvelope,
} from "@pgliven/core";
import {
  createContext,
  createElement,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";

function isClientRuntime(): boolean {
  if (typeof window !== "undefined") return true;
  return typeof navigator !== "undefined" && navigator.product === "ReactNative";
}

function serializeKey(values: readonly unknown[]): string {
  return JSON.stringify(values, (_k, v) => {
    if (typeof v === "bigint") return `__bigint:${v.toString()}`;
    if (v === undefined) return "__undefined__";
    return v;
  });
}

function toLiveError(err: unknown, fallbackCode: string, fallbackMessage: string): LiveError {
  if (err instanceof PGLivenHttpError) {
    const code =
      err.status === 401 ? "UNAUTHORIZED" : err.status === 403 ? "FORBIDDEN" : fallbackCode;
    return { code, message: err.message, status: err.status };
  }
  return {
    code: fallbackCode,
    message: err instanceof Error ? err.message : fallbackMessage,
  };
}

interface PGLivenProviderDefaults extends PGLivenHttpOptions {
  renewUrl?: string;
  renewToken?: RenewTokenFn;
  renewIntervalMs?: number;
  visibilityPauseMs?: number;
  sharedTab?: boolean;
  onRenewError?: (error: PGLivenHttpError | Error) => void;
}

interface PGLivenContextValue {
  client: PGLivenClient | null;
  defaults: PGLivenProviderDefaults;
  /** Registers any active client (including lazy `envelope.url` clients) with provider-level pause/resume. */
  registerClient: (client: PGLivenClient) => () => void;
}

const NOOP_UNREGISTER = () => {};
const DEFAULT_CONTEXT: PGLivenContextValue = {
  client: null,
  defaults: {},
  registerClient: () => NOOP_UNREGISTER,
};
const PGLivenContext = createContext<PGLivenContextValue>(DEFAULT_CONTEXT);

/**
 * Tracks all active `PGLivenClient` instances under a `<PGLivenProvider>` (both explicit `url`
 * clients and lazy `envelope.url` / `wsUrl` clients resolved inside hooks) so declarative
 * `paused` toggles pause and resume every client without refetching or churning React context.
 * @internal
 */
export function createClientPauseController() {
  let paused = false;
  const refCounts = new Map<PGLivenClient, number>();
  const pausedByController = new WeakSet<PGLivenClient>();

  function applyPause(c: PGLivenClient) {
    c.pause();
    pausedByController.add(c);
  }

  function applyResumeIfOwned(c: PGLivenClient) {
    if (pausedByController.has(c)) {
      pausedByController.delete(c);
      c.resume();
    }
  }

  function setPaused(nextPaused: boolean, primaryClient?: PGLivenClient | null) {
    paused = nextPaused;
    const targets = new Set<PGLivenClient>(refCounts.keys());
    if (primaryClient) targets.add(primaryClient);
    for (const c of targets) {
      if (paused) {
        applyPause(c);
      } else {
        applyResumeIfOwned(c);
      }
    }
  }

  function registerClient(c: PGLivenClient): () => void {
    const prev = refCounts.get(c) ?? 0;
    refCounts.set(c, prev + 1);
    if (paused) {
      applyPause(c);
    } else {
      applyResumeIfOwned(c);
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const cur = refCounts.get(c) ?? 0;
      if (cur <= 1) {
        refCounts.delete(c);
      } else {
        refCounts.set(c, cur - 1);
      }
    };
  }

  return { setPaused, registerClient };
}

export interface PGLivenProviderProps extends PGLivenHttpOptions {
  /** Pre-constructed client OR options to create/share a browser `PGLivenClient`. */
  client?: PGLivenClient;
  /**
   * Optional explicit PGLiven WebSocket URL. When omitted, `useLiveQuery` / `useLiveTanStackQuery`
   * automatically connect using the `url` embedded in each server `LiveQueryEnvelope`
   * (no build-time `NEXT_PUBLIC_PGLIVEN_URL` required!).
   */
  url?: string;
  /** Optional renewal endpoint URL (e.g. `"/api/pgliven/renew"`). Zero fetch boilerplate! */
  renewUrl?: string;
  renewToken?: RenewTokenFn;
  renewIntervalMs?: number;
  visibilityPauseMs?: number;
  /** Share 1 WebSocket across same-origin browser tabs (default `true`). */
  sharedTab?: boolean;
  /** Optional callback when ticket renewal fails (especially on HTTP 401/403). */
  onRenewError?: (error: PGLivenHttpError | Error) => void;
  /** Declarative pause/resume for live subscriptions (e.g. Expo `AppState !== "active"`). */
  paused?: boolean;
  children: ReactNode;
}

/**
 * Provides a shared `PGLivenClient` WebSocket connection (and default HTTP/auth/renewal options)
 * to all `useLiveQuery()` hooks below it.
 * SSR-safe: never instantiates a WebSocket during server rendering!
 * Works seamlessly across Next.js, cross-origin Vite+ SPAs (`baseUrl`, `credentials: "include"`),
 * and Expo / React Native (`baseUrl`, async `headers` for Bearer tokens, `paused`).
 */
export function PGLivenProvider(props: PGLivenProviderProps) {
  const {
    client,
    url,
    baseUrl,
    headers,
    credentials,
    fetch: customFetch,
    renewUrl,
    renewToken,
    renewIntervalMs,
    visibilityPauseMs,
    sharedTab,
    onRenewError,
    paused = false,
    children,
  } = props;

  // Store dynamic callbacks in refs so inline arrows NEVER recreate context or churn subscriptions!
  const headersRef = useRef(headers);
  headersRef.current = headers;
  const fetchRef = useRef(customFetch);
  fetchRef.current = customFetch;
  const renewTokenRef = useRef(renewToken);
  renewTokenRef.current = renewToken;
  const onRenewErrorRef = useRef(onRenewError);
  onRenewErrorRef.current = onRenewError;

  const hasHeaders = headers !== undefined;
  const hasCustomFetch = customFetch !== undefined;
  const hasRenewToken = renewToken !== undefined;
  const hasOnRenewError = onRenewError !== undefined;

  const stableHeaders = useMemo<HeadersProvider | undefined>(
    () =>
      hasHeaders
        ? async () => {
            const current = headersRef.current;
            if (!current) return {};
            return typeof current === "function" ? await current() : current;
          }
        : undefined,
    [hasHeaders],
  );
  const stableFetch = useMemo<typeof globalThis.fetch | undefined>(
    () =>
      hasCustomFetch
        ? (input, init) => (fetchRef.current ?? globalThis.fetch)(input, init)
        : undefined,
    [hasCustomFetch],
  );
  const stableRenewToken = useMemo<RenewTokenFn | undefined>(
    () => (hasRenewToken ? (oldTok) => renewTokenRef.current!(oldTok) : undefined),
    [hasRenewToken],
  );
  const stableOnRenewError = useMemo<((err: PGLivenHttpError | Error) => void) | undefined>(
    () => (hasOnRenewError ? (err) => onRenewErrorRef.current?.(err) : undefined),
    [hasOnRenewError],
  );

  const pauseControllerRef = useRef<ReturnType<typeof createClientPauseController> | null>(null);
  if (!pauseControllerRef.current) {
    pauseControllerRef.current = createClientPauseController();
  }
  const registerClient = useCallback(
    (target: PGLivenClient) => pauseControllerRef.current!.registerClient(target),
    [],
  );

  const contextValue = useMemo<PGLivenContextValue>(() => {
    const defaults: PGLivenProviderDefaults = {
      baseUrl,
      headers: stableHeaders,
      credentials,
      fetch: stableFetch,
      renewUrl,
      renewToken: stableRenewToken,
      renewIntervalMs,
      visibilityPauseMs,
      sharedTab,
      onRenewError: stableOnRenewError,
    };
    if (client) {
      return { client, defaults, registerClient };
    }
    // Never open or cache a global WebSocket client on the Node SSR server!
    if (!isClientRuntime() || !url) {
      return { client: null, defaults, registerClient };
    }
    return {
      client: getSharedPGLivenClient({
        url,
        ...defaults,
      }),
      defaults,
      registerClient,
    };
  }, [
    client,
    url,
    baseUrl,
    stableHeaders,
    credentials,
    stableFetch,
    renewUrl,
    stableRenewToken,
    renewIntervalMs,
    visibilityPauseMs,
    sharedTab,
    stableOnRenewError,
    registerClient,
  ]);

  // Keep declarative `paused` synced with BOTH explicit provider clients and lazy `envelope.url`
  // clients registered by child hooks (e.g. Expo AppState backgrounding without explicit `url`).
  useEffect(() => {
    pauseControllerRef.current!.setPaused(paused, contextValue.client);
  }, [contextValue.client, paused]);

  return createElement(PGLivenContext.Provider, { value: contextValue }, children);
}

export function usePGLivenClient(): PGLivenClient | null {
  return useContext(PGLivenContext).client;
}

export type LiveQueryLoader<T> = (signal: AbortSignal) => Promise<AnyLiveQueryEnvelope<T>>;

export interface UseLiveQueryOptions<T> {
  /** Initial SSR envelope returned by your Server Component or loader (zero-flash hydration). */
  initial?: AnyLiveQueryEnvelope<T>;
  /** Override PGLiven client (otherwise uses `<PGLivenProvider>`, `wsUrl`, or `envelope.url`). */
  client?: PGLivenClient;
  /** Direct WebSocket URL if not using `<PGLivenProvider>` or `envelope.url`. */
  wsUrl?: string;
  /** Set `false` to pause fetching & subscribing (default `true`). */
  enabled?: boolean;
  /** Optional custom HTTP fetcher when first argument is a URL string (defaults to JSON `fetch(url)`). */
  fetcher?: (url: string, signal: AbortSignal) => Promise<AnyLiveQueryEnvelope<T>>;
  /** Optional per-query token renewal callback. */
  renewToken?: RenewTokenFn;
  /** Dependency list that triggers a reload when using a loader function (e.g. `deps: [orgId]`). */
  deps?: readonly unknown[];
  /**
   * Optional callback invoked when a Server Component envelope's token expires and no URL/loader
   * was provided (e.g. `() => router.refresh()` or a Server Action returning a fresh envelope).
   */
  refresh?: () => Promise<AnyLiveQueryEnvelope<T> | void> | void;
}

export type OptimisticUpdater<T> = (rows: T[]) => T[];

export interface OptimisticMutateOptions {
  /**
   * Max ms to keep a settled optimistic patch if the server mutation produced no row diff
   * (default 1500ms). Normally cleared immediately when the live Postgres patch arrives.
   */
  reconcileTimeoutMs?: number;
}

export interface OptimisticPatch<T> {
  id: number;
  updater: OptimisticUpdater<T>;
  settled: boolean;
}

/** Purely folds active optimistic layers on top of the latest authoritative Postgres rows. */
export function foldOptimisticData<T>(base: T[], patches: readonly OptimisticPatch<T>[]): T[] {
  if (patches.length === 0) return base;
  let current = base;
  for (const patch of patches) {
    current = patch.updater(current);
  }
  return current;
}

export interface UseLiveQueryResult<T> {
  data: T[];
  isLoading: boolean;
  status: SubscriptionStatus;
  error: LiveError | undefined;
  /** Manually re-fetches the query envelope (e.g. Expo pull-to-refresh or retry after 401/offline). */
  refetch: () => void;
  /**
   * Applies a 0ms optimistic update on top of the live query data.
   * Returns a `rollback()` callback to revert it manually; also clears automatically on the next
   * authoritative live update from Postgres.
   */
  optimistic: (updater: OptimisticUpdater<T>) => () => void;
  /**
   * Runs an async mutation with a 0ms optimistic UI update:
   * - Applies `updater` immediately on top of live data (survives concurrent unrelated patches).
   * - Rolls back automatically if `action()` throws or rejects.
   * - Reconciles cleanly without flicker once the real Postgres patch arrives.
   */
  mutate: <R>(
    updater: OptimisticUpdater<T>,
    action: () => Promise<R>,
    options?: OptimisticMutateOptions,
  ) => Promise<R>;
}

function isEnvelopeInput<T>(val: unknown): val is AnyLiveQueryEnvelope<T> {
  return (
    val !== null &&
    typeof val === "object" &&
    "liveToken" in val &&
    typeof (val as { liveToken?: unknown }).liveToken === "string" &&
    "columns" in val &&
    Array.isArray((val as { columns?: unknown }).columns)
  );
}

async function defaultFetchEnvelope<T>(
  url: string,
  signal: AbortSignal,
  httpOptions: PGLivenHttpOptions,
): Promise<LiveQueryEnvelope<T>> {
  const res = await executePGLivenFetch(url, httpOptions, { signal });
  const raw = (await res.json()) as LiveQueryEnvelope<T>;
  return hydrateEnvelope<T>(raw);
}

/**
 * Subscribes a React component to a live Postgres query. Supports 3 zero-boilerplate forms:
 *
 * 1. **Server Component envelope (zero API routes):**
 *    `const { data } = useLiveQuery(initialEnvelope);`
 * 2. **Server Action / tRPC / TanStack Start loader (zero API routes):**
 *    `const { data } = useLiveQuery(() => getTasks(orgId), { deps: [orgId] });`
 * 3. **REST API endpoint:**
 *    `const { data } = useLiveQuery("/api/tasks", { initial });`
 */
export function useLiveQuery<T = unknown>(
  envelope: AnyLiveQueryEnvelope<T> | null | undefined,
  options?: Omit<UseLiveQueryOptions<T>, "initial">,
): UseLiveQueryResult<T>;
export function useLiveQuery<T = unknown>(
  loader: LiveQueryLoader<T> | null | undefined,
  options?: UseLiveQueryOptions<T>,
): UseLiveQueryResult<T>;
export function useLiveQuery<T = unknown>(
  url: string | null | undefined,
  options?: UseLiveQueryOptions<T>,
): UseLiveQueryResult<T>;
export function useLiveQuery<T = unknown>(
  source: string | AnyLiveQueryEnvelope<T> | LiveQueryLoader<T> | null | undefined,
  options?: UseLiveQueryOptions<T>,
): UseLiveQueryResult<T> {
  const ctx = useContext(PGLivenContext);
  const ctxClient = ctx.client;
  const ctxRegisterClient = ctx.registerClient;
  const ctxDefaultsRef = useRef(ctx.defaults);
  ctxDefaultsRef.current = ctx.defaults;
  const enabled = options?.enabled ?? true;

  const sourceIsEnvelope = isEnvelopeInput<T>(source);
  const sourceIsLoader = typeof source === "function";
  const url = typeof source === "string" ? source : null;
  const initial = sourceIsEnvelope ? source : options?.initial;

  // Stable key representing the logical query source identity (URL string, loader deps, or direct envelope).
  const depsKey = sourceIsLoader ? serializeKey(options?.deps ?? []) : undefined;
  const sourceKey = sourceIsEnvelope
    ? "__envelope__"
    : sourceIsLoader
      ? `__loader__:${depsKey}`
      : (url ?? "__none__");

  // Keep callbacks in refs so inline arrows NEVER trigger effect teardown/resubscribe loops!
  const renewTokenRef = useRef(options?.renewToken);
  renewTokenRef.current = options?.renewToken;
  const customFetcherRef = useRef(options?.fetcher);
  customFetcherRef.current = options?.fetcher;
  const loaderRef = useRef<LiveQueryLoader<T> | null>(sourceIsLoader ? source : null);
  loaderRef.current = sourceIsLoader ? source : null;
  const refreshRef = useRef(options?.refresh);
  refreshRef.current = options?.refresh;

  const initialHydrated = useMemo(
    () => (initial ? hydrateEnvelope<T>(initial) : undefined),
    [initial],
  );

  const hasRemoteSource = Boolean(url) || sourceIsLoader;
  const [serverData, setServerData] = useState<T[]>(() => initialHydrated?.data ?? []);
  const [patches, setPatches] = useState<OptimisticPatch<T>[]>([]);
  const [isLoading, setIsLoading] = useState<boolean>(
    () => !initialHydrated && hasRemoteSource && enabled,
  );
  const [status, setStatus] = useState<SubscriptionStatus>(() =>
    enabled ? "connecting" : "paused",
  );
  const [error, setError] = useState<LiveError | undefined>(undefined);
  const [refetchNonce, setRefetchNonce] = useState(0);

  const loadedSourceKeyRef = useRef<string | null>(initialHydrated ? sourceKey : null);
  const nextPatchIdRef = useRef(1);
  const patchTimersRef = useRef<Map<number, ReturnType<typeof setTimeout>>>(new Map());
  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    const timers = patchTimersRef.current;
    return () => {
      mountedRef.current = false;
      for (const t of timers.values()) clearTimeout(t);
      timers.clear();
    };
  }, []);

  // Clean up optimistic timers cleanly inside an effect whenever `sourceKey` changes (render-pure!).
  useEffect(() => {
    return () => {
      for (const t of patchTimersRef.current.values()) clearTimeout(t);
      patchTimersRef.current.clear();
    };
  }, [sourceKey]);

  const removePatch = useCallback((id: number) => {
    const timer = patchTimersRef.current.get(id);
    if (timer) {
      clearTimeout(timer);
      patchTimersRef.current.delete(id);
    }
    if (!mountedRef.current) return;
    setPatches((prev) => (prev.some((p) => p.id === id) ? prev.filter((p) => p.id !== id) : prev));
  }, []);

  const optimistic = useCallback(
    (updater: OptimisticUpdater<T>) => {
      const id = nextPatchIdRef.current++;
      setPatches((prev) => [...prev, { id, updater, settled: true }]);
      return () => removePatch(id);
    },
    [removePatch],
  );

  const mutate = useCallback(
    async <R,>(
      updater: OptimisticUpdater<T>,
      action: () => Promise<R>,
      mutateOptions?: OptimisticMutateOptions,
    ): Promise<R> => {
      const id = nextPatchIdRef.current++;
      setPatches((prev) => [...prev, { id, updater, settled: false }]);
      try {
        const result = await action();
        if (mountedRef.current) {
          // Mark settled so the next authoritative Postgres patch clears it (never drop prematurely
          // on an unrelated concurrent user's patch that arrived mid-flight!).
          setPatches((prev) => prev.map((p) => (p.id === id ? { ...p, settled: true } : p)));
          const timeoutMs = mutateOptions?.reconcileTimeoutMs ?? 1500;
          if (timeoutMs > 0) {
            const timer = setTimeout(() => {
              patchTimersRef.current.delete(id);
              removePatch(id);
            }, timeoutMs);
            patchTimersRef.current.set(id, timer);
          }
        }
        return result;
      } catch (err) {
        removePatch(id);
        throw err;
      }
    },
    [removePatch],
  );

  const refetch = useCallback(() => {
    setRefetchNonce((n) => n + 1);
  }, []);

  // Track which `initial.liveToken` + `sourceKey` pair we've already consumed so switching orgs/URLs
  // fetches cleanly without painting 1 stale frame of the previous tenant's rows, and resets
  // `refetchNonce` so later `router.refresh()` updates are never ignored!
  const [tracked, setTracked] = useState<{
    token: string | undefined;
    sourceKey: string;
    initialSourceKey: string;
  }>(() => ({ token: initialHydrated?.liveToken, sourceKey, initialSourceKey: sourceKey }));
  const initialToken = initialHydrated?.liveToken;
  if (tracked.token !== initialToken || tracked.sourceKey !== sourceKey) {
    const tokenChanged = tracked.token !== initialToken;
    const sourceChanged = tracked.sourceKey !== sourceKey;
    setTracked({
      token: initialToken,
      sourceKey,
      initialSourceKey: tokenChanged ? sourceKey : tracked.initialSourceKey,
    });
    setRefetchNonce(0);
    setError(undefined);
    if (sourceChanged) {
      setPatches([]);
    }
    if (initialHydrated && tokenChanged) {
      setServerData(initialHydrated.data);
      setIsLoading(false);
    } else if (sourceChanged) {
      setServerData([]);
      setIsLoading(hasRemoteSource && enabled);
    }
  }

  const explicitClient = useMemo<PGLivenClient | null>(() => {
    if (options?.client) return options.client;
    if (ctxClient) return ctxClient;
    if (options?.wsUrl && isClientRuntime()) {
      return getSharedPGLivenClient({ ...ctxDefaultsRef.current, url: options.wsUrl });
    }
    return null;
  }, [options?.client, ctxClient, options?.wsUrl]);

  useEffect(() => {
    if (!enabled) {
      setStatus("paused");
      return;
    }

    let cancelled = false;
    const abort = new AbortController();
    let activeUnsub: (() => void) | null = null;

    function attach(env: AnyLiveQueryEnvelope<T>) {
      if (cancelled) return;
      const hydrated = hydrateEnvelope<T>(env);
      loadedSourceKeyRef.current = sourceKey;
      setServerData(hydrated.data);
      setIsLoading(false);

      const targetClient =
        explicitClient ??
        (hydrated.url && isClientRuntime()
          ? getSharedPGLivenClient({ ...ctxDefaultsRef.current, url: hydrated.url })
          : null);

      if (!targetClient) {
        if (isClientRuntime()) {
          setStatus("error");
          setError({
            code: "NO_CLIENT",
            message:
              "Wrap your app in <PGLivenProvider url={...}>, pass `wsUrl` / `client`, or include `url` in the server envelope (PGLIVEN_PUBLIC_URL / PGLIVEN_URL)",
          });
        }
        return;
      }

      const unregisterClient = ctxRegisterClient(targetClient);

      const renewFn = renewTokenRef.current
        ? (oldTok: string) => renewTokenRef.current!(oldTok)
        : undefined;

      const handleExpired = hasRemoteSource
        ? () => {
            if (!cancelled) setRefetchNonce((n) => n + 1);
          }
        : refreshRef.current
          ? () => {
              if (cancelled) return;
              void Promise.resolve(refreshRef.current?.())
                .then((nextEnv) => {
                  if (!cancelled && nextEnv && isEnvelopeInput<T>(nextEnv)) {
                    activeUnsub?.();
                    activeUnsub = null;
                    attach(nextEnv);
                  }
                })
                .catch((err) => {
                  if (!cancelled) {
                    setStatus("error");
                    setError(toLiveError(err, "REFRESH_ERROR", "Failed to refresh query"));
                  }
                });
            }
          : undefined;

      const sub = targetClient.subscribe<T>(hydrated, {
        renewToken: renewFn,
        onExpired: handleExpired,
      });

      const offData = sub.onData((nextRows) => {
        if (!cancelled) {
          setServerData(nextRows);
          setPatches((prev) => {
            if (!prev.some((p) => p.settled)) return prev;
            const remaining: OptimisticPatch<T>[] = [];
            for (const p of prev) {
              if (p.settled) {
                const timer = patchTimersRef.current.get(p.id);
                if (timer) {
                  clearTimeout(timer);
                  patchTimersRef.current.delete(p.id);
                }
              } else {
                remaining.push(p);
              }
            }
            return remaining;
          });
        }
      });
      const offStatus = sub.onStatus((nextStatus, nextErr) => {
        if (!cancelled) {
          setStatus(nextStatus);
          setError(nextErr);
        }
      });

      activeUnsub = () => {
        offData();
        offStatus();
        sub.unsubscribe();
        unregisterClient();
      };
    }

    const useInitial =
      refetchNonce === 0 &&
      initialHydrated !== undefined &&
      tracked.initialSourceKey === sourceKey;
    const isInitialLoadForSource = loadedSourceKeyRef.current !== sourceKey;

    if (useInitial) {
      attach(initialHydrated);
    } else if (url) {
      // Only show loading spinner on first load for this source (no 15-min flash on expiry refetch!).
      if (isInitialLoadForSource) setIsLoading(true);
      setError(undefined);
      const req = customFetcherRef.current
        ? customFetcherRef.current(url, abort.signal)
        : defaultFetchEnvelope<T>(url, abort.signal, ctxDefaultsRef.current);
      req
        .then((env) => attach(env))
        .catch((err) => {
          if (cancelled || abort.signal.aborted) return;
          setIsLoading(false);
          setStatus("error");
          setError(toLiveError(err, "FETCH_ERROR", "Failed to fetch query"));
        });
    } else if (sourceIsLoader && loaderRef.current) {
      if (isInitialLoadForSource) setIsLoading(true);
      setError(undefined);
      Promise.resolve(loaderRef.current(abort.signal))
        .then((env) => attach(env))
        .catch((err) => {
          if (cancelled || abort.signal.aborted) return;
          setIsLoading(false);
          setStatus("error");
          setError(toLiveError(err, "FETCH_ERROR", "Failed to load query"));
        });
    }

    return () => {
      cancelled = true;
      abort.abort();
      activeUnsub?.();
    };
  }, [sourceKey, enabled, explicitClient, initialToken, refetchNonce, ctxRegisterClient]);

  const data = useMemo(() => foldOptimisticData(serverData, patches), [serverData, patches]);

  return { data, isLoading, status, error, refetch, optimistic, mutate };
}

/** Minimal duck-typed interface matching `@tanstack/react-query`'s `QueryClient` (zero hard dependency!). */
export interface TanStackQueryClientLike {
  setQueryData<T>(queryKey: readonly unknown[], updater: T | ((prev: T | undefined) => T)): unknown;
}

export interface UseLiveTanStackOptions<T> {
  envelope: AnyLiveQueryEnvelope<T> | undefined;
  queryClient: TanStackQueryClientLike;
  queryKey: readonly unknown[];
  client?: PGLivenClient;
  wsUrl?: string;
  enabled?: boolean;
  /**
   * Optional boolean OR callback returning `true` while an optimistic mutation is in flight.
   * Incoming live server updates are **buffered** (never dropped!) and flushed into
   * `queryClient` the moment the mutation settles.
   */
  isMutating?: boolean | (() => boolean);
  renewToken?: RenewTokenFn;
  /** Called if the ticket expires and cannot be renewed (e.g. `() => queryClient.invalidateQueries({ queryKey })`). */
  onExpired?: () => void;
}

/**
 * First-class TanStack Query bridge: feeds live PGLiven snapshots & patches directly into
 * `queryClient.setQueryData(queryKey, nextRows)` with zero extra HTTP refetches and
 * safe optimistic-mutation buffering.
 */
export function useLiveTanStackQuery<T = unknown>(
  options: UseLiveTanStackOptions<T>,
): { status: SubscriptionStatus; error: LiveError | undefined } {
  const ctx = useContext(PGLivenContext);
  const ctxClient = ctx.client;
  const ctxRegisterClient = ctx.registerClient;
  const ctxDefaultsRef = useRef(ctx.defaults);
  ctxDefaultsRef.current = ctx.defaults;
  const [status, setStatus] = useState<SubscriptionStatus>("connecting");
  const [error, setError] = useState<LiveError | undefined>(undefined);

  const isMutatingRef = useRef(options.isMutating);
  isMutatingRef.current = options.isMutating;
  const renewTokenRef = useRef(options.renewToken);
  renewTokenRef.current = options.renewToken;
  const onExpiredRef = useRef(options.onExpired);
  onExpiredRef.current = options.onExpired;
  const queryClientRef = useRef(options.queryClient);
  queryClientRef.current = options.queryClient;
  const queryKeyRef = useRef(options.queryKey);
  queryKeyRef.current = options.queryKey;

  const pendingRowsRef = useRef<T[] | null>(null);
  const flushTimerRef = useRef<ReturnType<typeof setInterval> | null>(null);

  const checkMutating = () => {
    const m = isMutatingRef.current;
    return typeof m === "function" ? m() : Boolean(m);
  };

  const flushIfSettled = () => {
    if (pendingRowsRef.current !== null && !checkMutating()) {
      const toFlush = pendingRowsRef.current;
      pendingRowsRef.current = null;
      if (flushTimerRef.current) {
        clearInterval(flushTimerRef.current);
        flushTimerRef.current = null;
      }
      queryClientRef.current.setQueryData<T[]>(queryKeyRef.current, toFlush);
    }
  };

  // Flush immediately on render/effect when caller's boolean `isMutating` flips false!
  useEffect(() => {
    flushIfSettled();
  });

  const envelopeUrl = options.envelope?.url;
  const resolvedClient = useMemo<PGLivenClient | null>(() => {
    if (options.client) return options.client;
    if (ctxClient) return ctxClient;
    const targetUrl = options.wsUrl ?? envelopeUrl;
    if (targetUrl && isClientRuntime()) {
      return getSharedPGLivenClient({ ...ctxDefaultsRef.current, url: targetUrl });
    }
    return null;
  }, [options.client, ctxClient, options.wsUrl, envelopeUrl]);

  const queryKeyHash = serializeKey(options.queryKey);
  const envelopeToken = options.envelope?.liveToken;

  useEffect(() => {
    const env = options.envelope;
    if ((options.enabled ?? true) === false || !env || !resolvedClient) return;

    const unregisterClient = ctxRegisterClient(resolvedClient);

    const renewFn = renewTokenRef.current
      ? (oldTok: string) => renewTokenRef.current!(oldTok)
      : undefined;
    const onExpiredFn = onExpiredRef.current ? () => onExpiredRef.current?.() : undefined;

    const sub = resolvedClient.subscribe<T>(env, {
      renewToken: renewFn,
      onExpired: onExpiredFn,
    });

    const offData = sub.onData((nextRows) => {
      if (checkMutating()) {
        // Buffer latest server truth until optimistic mutation settles (never drop!).
        pendingRowsRef.current = nextRows;
        if (!flushTimerRef.current) {
          flushTimerRef.current = setInterval(flushIfSettled, 25);
        }
        return;
      }
      pendingRowsRef.current = null;
      queryClientRef.current.setQueryData<T[]>(queryKeyRef.current, nextRows);
    });
    const offStatus = sub.onStatus((nextStatus, nextErr) => {
      setStatus(nextStatus);
      setError(nextErr);
    });

    return () => {
      offData();
      offStatus();
      sub.unsubscribe();
      unregisterClient();
      pendingRowsRef.current = null;
      if (flushTimerRef.current) {
        clearInterval(flushTimerRef.current);
        flushTimerRef.current = null;
      }
    };
  }, [envelopeToken, options.enabled, resolvedClient, queryKeyHash, ctxRegisterClient]);

  return { status, error };
}

export { createPGLivenClient, getSharedPGLivenClient, PGLivenHttpError };
export type {
  HeadersProvider,
  LiveError,
  PGLivenClient,
  PGLivenClientOptions,
  PGLivenHttpOptions,
  RenewTokenFn,
  RenewTokenResult,
  SubscriptionStatus,
};
export type {
  AnyLiveQueryEnvelope,
  ColumnDescriptor,
  LiveQueryEnvelope,
  WireLiveQueryEnvelope,
} from "@pgliven/core";
