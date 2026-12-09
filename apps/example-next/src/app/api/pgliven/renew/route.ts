import { getPGLiven } from "@/lib/db";
import { VALID_ORGS } from "@/lib/queries";

export async function POST(req: Request) {
  return getPGLiven().renewHandler({
    authorize: ({ ticket }) =>
      // In a real app, verify the caller's session cookie/JWT from `request` and check
      // that the user still belongs to the org/member tags embedded in `ticket.tags`!
      ticket.tags.some((t) => VALID_ORGS.some((org) => t === `org:${org}`)),
  })(req);
}
