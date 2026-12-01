import { normalizeMemberId, parseOrgId, type OrgId } from "./queries";

export interface DemoSession {
  orgId: OrgId;
  memberId: string;
}

/**
 * Auth seam for the demo API routes.
 *
 * In this local demo, org & member come from the route/query string so you can easily
 * open multiple org tabs side by side. In a real app, replace this with your session/JWT
 * check (e.g. Clerk, Auth.js, Better Auth) and verify the user belongs to `orgId`.
 */
export function requireOrgAccess(
  req: Request,
  rawOrgId: string,
): DemoSession | Response {
  const orgId = parseOrgId(rawOrgId);
  if (!orgId) {
    return Response.json({ error: `Unknown organization '${rawOrgId}'` }, { status: 404 });
  }
  const memberId = normalizeMemberId(
    new URL(req.url).searchParams.get("member") ?? undefined,
  );
  return { orgId, memberId };
}

/** Safely parses a JSON object body, returning `null` on malformed or non-object payloads. */
export async function parseJsonObject(
  req: Request,
): Promise<Record<string, unknown> | null> {
  try {
    const parsed: unknown = await req.json();
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return null;
    }
    return parsed as Record<string, unknown>;
  } catch {
    return null;
  }
}

/** Strictly parses a positive 32-bit Postgres `SERIAL` integer ID (rejects `"12abc"` & overflows). */
export function parsePositiveInt32(raw: string): number | null {
  if (!/^\d+$/.test(raw)) return null;
  const n = Number(raw);
  if (!Number.isSafeInteger(n) || n <= 0 || n > 2_147_483_647) return null;
  return n;
}
