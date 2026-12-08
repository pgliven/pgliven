"use client";

import {
  createPGLivenClient,
  getSharedPGLivenClient,
  type LiveError,
  type PGLivenClient,
  type PGLivenClientOptions,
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

interface PGLivenProviderDefaults {
  renewUrl?: string;
  renewToken?: RenewTokenFn;
  renewIntervalMs?: number;
  visibilityPauseMs?: number;
  sharedTab?: boolean;
}

interface PGLivenContextValue {
  client: PGLivenClient | null;
  defaults: PGLivenProviderDefaults;
}

const DEFAULT_CONTEXT: PGLivenContextValue = { client: null, defaults: {} };
const PGLivenContext = createContext<PGLivenContextValue>(DEFAULT_CONTEXT);

export interface PGLivenProviderProps {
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
  children: ReactNode;
}

/**
 * Provides a shared `PGLivenClient` WebSocket connection (and default renewal options)
 * to all `useLiveQuery()` hooks below it.
 * SSR-safe: never instantiates a WebSocket during server rendering!
 */
export function PGLivenProvider(props: PGLivenProviderProps) {
  const {
    client,
    url,
    renewUrl,
    renewToken,
    renewIntervalMs,
    visibilityPauseMs,
    sharedTab,
    children,
  } = props;

  const contextValue = useMemo<PGLivenContextValue>(() => {
    const defaults: PGLivenProviderDefaults = {
      renewUrl,
      renewToken,
      renewIntervalMs,
      visibilityPauseMs,
      sharedTab,
    };
    if (client) {
      return { client, defaults };
    }
    // Never open or cache a global WebSocket client on the Node SSR server!
    if (typeof window === "undefined" || !url) {
      return { client: null, defaults };
    }
    return {
      client: getSharedPGLivenClient({
        url,
        renewUrl,
        renewToken,
        renewIntervalMs,
        visibilityPauseMs,
        sharedTab,
      }),
      defaults,
    };
  }, [client, url, renewUrl, renewToken, renewIntervalMs, visibilityPauseMs, sharedTab]);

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
): Promise<LiveQueryEnvelope<T>> {
  const res = await fetch(url, { signal, credentials: "same-origin" });
  if (!res.ok) {
    throw new Error(`Failed to fetch live query (${res.status})`);
  }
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
  loader: LiveQueryLoader<T>,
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
  const ctxDefaultsRef = useRef(ctx.defaults);
  ctxDefaultsRef.current = ctx.defaults;
  const enabled = options?.enabled ?? true;

  const sourceIsEnvelope = isEnvelopeInput<T>(source);
  const sourceIsLoader = typeof source === "function";
  const url = typeof source === "string" ? source : null;
  const initial = sourceIsEnvelope ? source : options?.initial;

  // Stable key representing the logical query source identity (URL string, loader deps, or direct envelope).
  const depsKey = sourceIsLoader ? JSON.stringify(options?.deps ?? []) : undefined;
  const sourceKey = sourceIsEnvelope
    ? "__envelope__"
    : sourceIsLoader
      ? `__loader__:${depsKey}`
      : (url ?? "__none__");

  // Keep callbacks in refs so inline arrows NEVER trigger effect teardown/resubscribe loops!
  const renewTokenRef = useRef(options?.renewToken);
  renewTokenRef.current = options?.renewToken;
  const fetcherRef = useRef(options?.fetcher ?? defaultFetchEnvelope);
  fetcherRef.current = options?.fetcher ?? defaultFetchEnvelope;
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
  const [status, setStatus] = useState<SubscriptionStatus>("connecting");
  const [error, setError] = useState<LiveError | undefined>(undefined);
  const [refetchNonce, setRefetchNonce] = useState(0);

  const serverSeqRef = useRef(0);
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
      const startSeq = serverSeqRef.current;
      setPatches((prev) => [...prev, { id, updater, settled: false }]);
      try {
        const result = await action();
        if (serverSeqRef.current > startSeq) {
          removePatch(id);
        } else if (mountedRef.current) {
          setPatches((prev) =>
            prev.map((p) => (p.id === id ? { ...p, settled: true } : p)),
          );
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

  // Track which `initial.liveToken` + `sourceKey` pair we've already consumed so switching orgs/URLs
  // fetches cleanly without painting 1 stale frame of the previous tenant's rows, and resets
  // `refetchNonce` so later `router.refresh()` updates are never ignored!
  const [tracked, setTracked] = useState<{ token: string | undefined; sourceKey: string }>(
    () => ({ token: initialHydrated?.liveToken, sourceKey }),
  );
  const initialToken = initialHydrated?.liveToken;
  if (tracked.token !== initialToken || tracked.sourceKey !== sourceKey) {
    setTracked({ token: initialToken, sourceKey });
    setRefetchNonce(0);
    setError(undefined);
    if (sourceKey !== tracked.sourceKey) {
      for (const t of patchTimersRef.current.values()) clearTimeout(t);
      patchTimersRef.current.clear();
      setPatches([]);
    }
    if (initialHydrated && initialToken !== tracked.token) {
      setServerData(initialHydrated.data);
      setIsLoading(false);
    } else if (sourceKey !== tracked.sourceKey) {
      setServerData([]);
      setIsLoading(hasRemoteSource && enabled);
    }
  }

  const initialSourceKeyOnTokenRef = useRef<{ token: string | undefined; sourceKey: string }>({
    token: initialToken,
    sourceKey,
  });
  if (initialToken !== initialSourceKeyOnTokenRef.current.token) {
    initialSourceKeyOnTokenRef.current = { token: initialToken, sourceKey };
  }

  const explicitClient = useMemo<PGLivenClient | null>(() => {
    if (options?.client) return options.client;
    if (ctxClient) return ctxClient;
    if (options?.wsUrl && typeof window !== "undefined") {
      return getSharedPGLivenClient({ ...ctxDefaultsRef.current, url: options.wsUrl });
    }
    return null;
  }, [options?.client, ctxClient, options?.wsUrl]);

  useEffect(() => {
    if (!enabled) return;

    let cancelled = false;
    const abort = new AbortController();
    let activeUnsub: (() => void) | null = null;

    function attach(env: AnyLiveQueryEnvelope<T>) {
      if (cancelled) return;
      const hydrated = hydrateEnvelope<T>(env);
      setServerData(hydrated.data);
      setIsLoading(false);

      const targetClient =
        explicitClient ??
        (hydrated.url && typeof window !== "undefined"
          ? getSharedPGLivenClient({ ...ctxDefaultsRef.current, url: hydrated.url })
          : null);

      if (!targetClient) {
        if (typeof window !== "undefined") {
          setStatus("error");
          setError({
            code: "NO_CLIENT",
            message:
              "Wrap your app in <PGLivenProvider url={...}>, pass `wsUrl` / `client`, or include `url` in the server envelope (PGLIVEN_PUBLIC_URL / PGLIVEN_URL)",
          });
        }
        return;
      }

      const renewFn = renewTokenRef.current
        ? (oldTok: string) => renewTokenRef.current!(oldTok)
        : undefined;

      const handleExpired =
        hasRemoteSource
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
                      setError({
                        code: "REFRESH_ERROR",
                        message: err instanceof Error ? err.message : "Failed to refresh query",
                      });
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
          serverSeqRef.current += 1;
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
      };
    }

    const useInitial =
      refetchNonce === 0 &&
      initialHydrated !== undefined &&
      initialSourceKeyOnTokenRef.current.sourceKey === sourceKey;

    if (useInitial) {
      attach(initialHydrated);
    } else if (url) {
      setIsLoading(true);
      setError(undefined);
      fetcherRef
        .current(url, abort.signal)
        .then((env) => attach(env))
        .catch((err) => {
          if (cancelled || abort.signal.aborted) return;
          setIsLoading(false);
          setStatus("error");
          setError({
            code: "FETCH_ERROR",
            message: err instanceof Error ? err.message : "Failed to fetch query",
          });
        });
    } else if (sourceIsLoader && loaderRef.current) {
      setIsLoading(true);
      setError(undefined);
      Promise.resolve(loaderRef.current(abort.signal))
        .then((env) => attach(env))
        .catch((err) => {
          if (cancelled || abort.signal.aborted) return;
          setIsLoading(false);
          setStatus("error");
          setError({
            code: "FETCH_ERROR",
            message: err instanceof Error ? err.message : "Failed to load query",
          });
        });
    }

    return () => {
      cancelled = true;
      abort.abort();
      activeUnsub?.();
    };
  }, [sourceKey, enabled, explicitClient, initialToken, refetchNonce]);

  const data = useMemo(() => foldOptimisticData(serverData, patches), [serverData, patches]);

  return { data, isLoading, status, error, optimistic, mutate };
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
  const ctxDefaultsRef = useRef(ctx.defaults);
  ctxDefaultsRef.current = ctx.defaults;
  const [status, setStatus] = useState<SubscriptionStatus>("connecting");
  const [error, setError] = useState<LiveError | undefined>(undefined);

  const isMutatingRef = useRef(options.isMutating);
  isMutatingRef.current = options.isMutating;
  const renewTokenRef = useRef(options.renewToken);
  renewTokenRef.current = options.renewToken;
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
    if (targetUrl && typeof window !== "undefined") {
      return getSharedPGLivenClient({ ...ctxDefaultsRef.current, url: targetUrl });
    }
    return null;
  }, [options.client, ctxClient, options.wsUrl, envelopeUrl]);

  const queryKeyHash = JSON.stringify(options.queryKey);
  const envelopeToken = options.envelope?.liveToken;

  useEffect(() => {
    const env = options.envelope;
    if ((options.enabled ?? true) === false || !env || !resolvedClient) return;

    const renewFn = renewTokenRef.current
      ? (oldTok: string) => renewTokenRef.current!(oldTok)
      : undefined;

    const sub = resolvedClient.subscribe<T>(env, { renewToken: renewFn });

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
      pendingRowsRef.current = null;
      if (flushTimerRef.current) {
        clearInterval(flushTimerRef.current);
        flushTimerRef.current = null;
      }
    };
  }, [envelopeToken, options.enabled, resolvedClient, queryKeyHash]);

  return { status, error };
}

export { createPGLivenClient, getSharedPGLivenClient };
export type {
  LiveError,
  PGLivenClient,
  PGLivenClientOptions,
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
