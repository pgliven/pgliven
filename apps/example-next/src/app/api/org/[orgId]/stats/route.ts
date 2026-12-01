import { requireOrgAccess } from "@/lib/auth";
import { getPGLiven } from "@/lib/db";
import { queryOrgStats } from "@/lib/queries";

export async function GET(
  req: Request,
  ctx: { params: Promise<{ orgId: string }> },
) {
  const { orgId } = await ctx.params;
  const auth = requireOrgAccess(req, orgId);
  if (auth instanceof Response) return auth;

  const env = await queryOrgStats(auth.orgId, auth.memberId);
  return getPGLiven().json(env);
}
