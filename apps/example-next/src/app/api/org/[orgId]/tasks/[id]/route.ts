import { and, eq } from "drizzle-orm";

import { parseJsonObject, parsePositiveInt32, requireOrgAccess } from "@/lib/auth";
import { ensureDemoSchema, getDb } from "@/lib/db";
import { parseOrgId } from "@/lib/queries";
import { demoTasks } from "@/lib/schema";

export async function PATCH(
  req: Request,
  ctx: { params: Promise<{ orgId: string; id: string }> },
) {
  const { orgId, id } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const taskId = parsePositiveInt32(id);
  if (taskId === null) {
    return Response.json({ error: "invalid id" }, { status: 400 });
  }

  const body = await parseJsonObject(req);
  if (!body) {
    return Response.json({ error: "invalid JSON body" }, { status: 400 });
  }

  const patch: Partial<typeof demoTasks.$inferInsert> = {};
  if (typeof body.done === "boolean") patch.done = body.done;
  if (typeof body.title === "string" && body.title.trim()) {
    patch.title = body.title.trim().slice(0, 200);
  }
  if (body.moveToOrgId !== undefined) {
    const targetOrg =
      typeof body.moveToOrgId === "string" ? parseOrgId(body.moveToOrgId) : null;
    if (!targetOrg) {
      return Response.json({ error: "unknown moveToOrgId" }, { status: 400 });
    }
    patch.orgId = targetOrg;
  }

  await ensureDemoSchema();
  if (Object.keys(patch).length > 0) {
    await getDb()
      .update(demoTasks)
      .set(patch)
      .where(and(eq(demoTasks.id, taskId), eq(demoTasks.orgId, auth.orgId)));
  }
  return Response.json({ ok: true });
}

export async function DELETE(
  req: Request,
  ctx: { params: Promise<{ orgId: string; id: string }> },
) {
  const { orgId, id } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const taskId = parsePositiveInt32(id);
  if (taskId === null) {
    return Response.json({ error: "invalid id" }, { status: 400 });
  }

  await ensureDemoSchema();
  await getDb()
    .delete(demoTasks)
    .where(and(eq(demoTasks.id, taskId), eq(demoTasks.orgId, auth.orgId)));
  return Response.json({ ok: true });
}
