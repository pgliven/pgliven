import { eq } from "drizzle-orm";

import { parseJsonObject, requireOrgAccess } from "@/lib/auth";
import { ensureDemoSchema, getDb, getPGLiven } from "@/lib/db";
import { queryOrgSettings } from "@/lib/queries";
import { demoOrgs } from "@/lib/schema";

export async function GET(
  req: Request,
  ctx: { params: Promise<{ orgId: string }> },
) {
  const { orgId } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const env = await queryOrgSettings(auth.orgId, auth.memberId);
  return getPGLiven().json(env);
}

export async function PATCH(
  req: Request,
  ctx: { params: Promise<{ orgId: string }> },
) {
  const { orgId } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const body = await parseJsonObject(req);
  if (!body) {
    return Response.json({ error: "invalid JSON body" }, { status: 400 });
  }

  await ensureDemoSchema();
  const patch: Partial<typeof demoOrgs.$inferInsert> = {};
  if (typeof body.darkMode === "boolean") patch.darkMode = body.darkMode;
  if (typeof body.emailAlerts === "boolean") patch.emailAlerts = body.emailAlerts;
  if (typeof body.autoAssign === "boolean") patch.autoAssign = body.autoAssign;

  if (Object.keys(patch).length > 0) {
    await getDb().update(demoOrgs).set(patch).where(eq(demoOrgs.id, auth.orgId));
  }
  return Response.json({ ok: true });
}
