import type { ClientMessage, ServerMessage } from "@pgliven/core";

export interface BroadcastChannelLike {
  postMessage(message: unknown): void;
  addEventListener(type: "message", listener: (ev: { data: unknown }) => void): void;
  removeEventListener(type: "message", listener: (ev: { data: unknown }) => void): void;
  close(): void;
}

export interface LockManagerLike {
  request(name: string, callback: () => Promise<void> | void): Promise<unknown>;
}

export type TabBridgePacket =
  | { type: "follower_hello"; tabId: string }
  | { type: "follower_bye"; tabId: string }
  | { type: "leader_hello"; leaderId: string; bootId: string | null }
  | { type: "leader_ws_close"; leaderId: string }
  | { type: "client_msg"; tabId: string; msg: ClientMessage }
  | { type: "server_msg"; targetTabId: string; msg: ServerMessage }
  | { type: "ping"; leaderId: string }
  | { type: "pong"; tabId: string };

export function detectBrowserTabBridge(
  customChannelCtor?: new (name: string) => BroadcastChannelLike,
  customLocks?: LockManagerLike,
): {
  ChannelCtor: new (name: string) => BroadcastChannelLike;
  locks: LockManagerLike;
} | null {
  const ChannelCtor =
    customChannelCtor ??
    (typeof globalThis !== "undefined" &&
    typeof (globalThis as { BroadcastChannel?: unknown }).BroadcastChannel === "function"
      ? (globalThis as unknown as { BroadcastChannel: new (name: string) => BroadcastChannelLike })
          .BroadcastChannel
      : undefined);

  const locks =
    customLocks ??
    (typeof navigator !== "undefined" &&
    navigator &&
    typeof (navigator as { locks?: LockManagerLike }).locks?.request === "function"
      ? (navigator as unknown as { locks: LockManagerLike }).locks
      : undefined);

  if (!ChannelCtor || !locks) return null;
  return { ChannelCtor, locks };
}

export function makeRemoteSubId(tabId: string, localSubId: string): string {
  return `r:${tabId}:${localSubId}`;
}

export function parseRemoteSubId(
  wireSubId: string,
): { tabId: string; localSubId: string } | null {
  if (!wireSubId.startsWith("r:")) return null;
  const secondColon = wireSubId.indexOf(":", 2);
  if (secondColon === -1) return null;
  return {
    tabId: wireSubId.slice(2, secondColon),
    localSubId: wireSubId.slice(secondColon + 1),
  };
}
