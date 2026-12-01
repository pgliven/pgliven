import { parseJsonObject } from "@/lib/auth";
import { getPGLiven } from "@/lib/db";
import { VALID_ORGS } from "@/lib/queries";

export async function POST(req: Request) {
  const body = await parseJsonObject(req);
  const token = typeof body?.token === "string" ? body.token : "";
  if (!token) {
    return Response.json({ error: "missing token" }, { status: 400 });
  }

  try {
    const result = await getPGLiven().renewWithMeta(token, {
      authorize: async (payload) => {
        // In a real app, verify the caller's session cookie/JWT and check that the user
        // still belongs to the org/member tags embedded in `payload.tags`!
        return payload.tags.some((t) =>
          VALID_ORGS.some((org) => t === `org:${org}`),
        );
      },
    });
    return Response.json(result, {
      headers: { "cache-control": "no-store" },
    });
  } catch {
    return Response.json(
      { error: "renewal failed" },
      { status: 401, headers: { "cache-control": "no-store" } },
    );
  }
}
