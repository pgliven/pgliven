import { parseJsonObject, requireOrgAccess } from "@/lib/auth";
import { ensureDemoSchema, getDb, getPGLiven } from "@/lib/db";
import { queryOrgTasks } from "@/lib/queries";
import { demoTasks } from "@/lib/schema";

export async function GET(
  req: Request,
  ctx: { params: Promise<{ orgId: string }> },
) {
  const { orgId } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const env = await queryOrgTasks(auth.orgId, auth.memberId);
  return getPGLiven().json(env);
}

export async function POST(
  req: Request,
  ctx: { params: Promise<{ orgId: string }> },
) {
  const { orgId } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const body = await parseJsonObject(req);
  const title = typeof body?.title === "string" ? body.title.trim() : "";
  if (!title) {
    return Response.json({ error: "title is required" }, { status: 400 });
  }

  await ensureDemoSchema();
  const [created] = await getDb()
    .insert(demoTasks)
    .values({ orgId: auth.orgId, title: title.slice(0, 200) })
    .returning();

  return Response.json({ task: created }, { status: 201 });
}
