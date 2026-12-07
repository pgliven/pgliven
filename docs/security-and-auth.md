# Security, Auth & Permissions

Your backend stays 100% in charge of authentication and authorization — PGLiven never invents its own auth system.

## How query authorization works

1. Your backend authenticates the user (Better Auth, Clerk, Auth.js, custom cookies, etc.) and executes the initial SQL query via `pgliven.query(...)`.
2. `@pgliven/core` encrypts `{ sql, params, pk, hash, rls, tags, iat, exp }` with **HKDF-SHA256 + AES-256-GCM** using your `PGLIVEN_SECRET`.
3. The browser receives this opaque token (it cannot read or alter the SQL) and sends it to PGLiven over WebSocket.
4. PGLiven parses the SQL with Postgres's own parser (`pg_query`), validates it against a strict read-only allowlist, and runs it exclusively inside `BEGIN TRANSACTION READ ONLY ... ROLLBACK`.

---

## Handling Roles, Permissions & Bans

You have **three** ways to enforce live permission changes (pick whichever fits your app):

### Option 1: Put the check in SQL (zero extra PGLiven code)
Include your membership/ban check right inside the query:

```ts
const env = await pgliven.query(
  db
    .select({ id: tasks.id, title: tasks.title })
    .from(tasks)
    .innerJoin(orgMembers, and(
      eq(orgMembers.orgId, tasks.orgId),
      eq(orgMembers.userId, session.user.id),
      eq(orgMembers.banned, false),
    ))
    .where(eq(tasks.orgId, orgId)),
);
```

Because `org_members` is part of the query, setting `banned = true` or deleting the membership row immediately empties the user's live results automatically.

### Option 2: Postgres Row-Level Security (RLS)
Allowlist your runtime role on the server (`PGLIVEN_ALLOWED_RLS_ROLES=authenticated`) and pass `rls` to `pgliven.query(...)`:

```ts
const env = await pgliven.query(
  db.select().from(tasks),
  {
    rls: {
      role: "authenticated",
      claims: { "request.jwt.claim.sub": session.user.id },
    },
  },
);
```

PGLiven switches to `SET LOCAL ROLE` + `set_config(...)` inside the read-only transaction before running the query.

### Option 3: Instant WebSocket eviction (`pgliven.revoke`) — optional
If you prefer keeping queries simple (`WHERE org_id = $1`) without joining `org_members` into every query, attach opaque tags when creating the query:

```ts
const env = await pgliven.query(
  db.select().from(tasks).where(eq(tasks.orgId, orgId)),
  { tags: [`org:${orgId}:member:${userId}`] },
);
```

When you kick or ban that user, call:

```ts
await pgliven.revoke([`org:${orgId}:member:${userId}`]);
```

PGLiven persists the revocation in Postgres (`pgliven.revocations`) and evicts all matching open browser subscriptions within ~5 ms.

---

## Token expiration & optional `/renew` endpoint

Query tokens expire after **15 minutes** by default so your backend auth check periodically re-runs even if you don't use `revoke()`.

- **Zero-config default:** `useLiveQuery("/api/tasks")` and `useLiveQuery(() => getTasks())` automatically re-call your route / Server Action when a token expires. For pure Server Component envelopes, pass `useLiveQuery(initial, { refresh: () => router.refresh() })`.
- **Optional seamless renewal (`/api/pgliven/renew`):** If you want in-place token renewal without re-running SQL on your app server, mount a tiny POST route:

```ts
// app/api/pgliven/renew/route.ts
import { pgliven } from "@/lib/db";

export async function POST(req: Request) {
  const { token } = await req.json();
  const session = await getSession(req);
  if (!session) return Response.json({ error: "unauthorized" }, { status: 401 });

  const renewed = await pgliven.renewWithMeta(token, {
    authorize: (payload) => payload.tags.includes(`user:${session.user.id}`),
  });
  return Response.json(renewed, { headers: { "cache-control": "no-store" } });
}
```

And wrap your layout in `<PGLivenProvider renewUrl="/api/pgliven/renew">{children}</PGLivenProvider>`.
