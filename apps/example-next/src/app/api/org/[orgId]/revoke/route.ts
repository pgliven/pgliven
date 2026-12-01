import { parseJsonObject, requireOrgAccess } from "@/lib/auth";
import { getPGLiven } from "@/lib/db";
import { normalizeMemberId } from "@/lib/queries";

export async function POST(
  req: Request,
  ctx: { params: Promise<{ orgId: string }> },
) {
  const { orgId } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const body = await parseJsonObject(req);
  const member = normalizeMemberId(typeof body?.member === "string" ? body.member : undefined);

  await getPGLiven().revoke([`org:${auth.orgId}:member:${member}`]);
  return Response.json({ ok: true, revokedTag: `org:${auth.orgId}:member:${member}` });
}
