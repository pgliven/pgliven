import { asc, eq, sql } from "drizzle-orm";

import { ensureDemoSchema, getDb, getPGLiven } from "./db";
import { demoOrgs, demoTasks } from "./schema";

export const VALID_ORGS = ["acme", "beta", "gamma"] as const;
export type OrgId = (typeof VALID_ORGS)[number];

/** Strictly validates an org slug; returns `null` for unknown orgs (used by API routes). */
export function parseOrgId(raw: string | undefined): OrgId | null {
  if (raw === "acme" || raw === "beta" || raw === "gamma") return raw;
  return null;
}

/** Default-falling org normalizer for the landing page search param only. */
export function normalizeOrgId(raw: string | undefined): OrgId {
  return parseOrgId(raw) ?? "acme";
}

export function normalizeMemberId(raw: string | undefined): string {
  const clean = (raw ?? "alice").replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 24);
  return clean || "alice";
}

export async function queryOrgSettings(orgId: OrgId, memberId: string) {
  await ensureDemoSchema();
  return getPGLiven().query(getDb().select().from(demoOrgs).where(eq(demoOrgs.id, orgId)), {
    tags: [`org:${orgId}`, `org:${orgId}:member:${memberId}`],
  });
}

export async function queryOrgTasks(orgId: OrgId, memberId: string) {
  await ensureDemoSchema();
  return getPGLiven().query(
    getDb().select().from(demoTasks).where(eq(demoTasks.orgId, orgId)).orderBy(asc(demoTasks.id)),
    {
      tags: [`org:${orgId}`, `org:${orgId}:member:${memberId}`],
    },
  );
}

export async function queryOrgStats(orgId: OrgId, memberId: string) {
  await ensureDemoSchema();
  return getPGLiven().query(
    getDb()
      .select({
        done: demoTasks.done,
        count: sql<number>`count(*)`.mapWith(Number),
      })
      .from(demoTasks)
      .where(eq(demoTasks.orgId, orgId))
      .groupBy(demoTasks.done)
      .orderBy(asc(demoTasks.done)),
    {
      pk: ["done"],
      tags: [`org:${orgId}`, `org:${orgId}:member:${memberId}`],
    },
  );
}
