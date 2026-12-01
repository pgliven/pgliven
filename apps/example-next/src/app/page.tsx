import { Dashboard } from "@/components/dashboard";
import {
  normalizeMemberId,
  normalizeOrgId,
  queryOrgSettings,
  queryOrgStats,
  queryOrgTasks,
} from "@/lib/queries";

export const dynamic = "force-dynamic";

export default async function HomePage(props: {
  searchParams: Promise<{ org?: string; member?: string }>;
}) {
  const sp = await props.searchParams;
  const orgId = normalizeOrgId(sp.org);
  const memberId = normalizeMemberId(sp.member);

  const [initialSettings, initialTasks, initialStats] = await Promise.all([
    queryOrgSettings(orgId, memberId),
    queryOrgTasks(orgId, memberId),
    queryOrgStats(orgId, memberId),
  ]);

  return (
    <Dashboard
      key={`${orgId}:${memberId}`}
      orgId={orgId}
      memberId={memberId}
      initialSettings={initialSettings}
      initialTasks={initialTasks}
      initialStats={initialStats}
    />
  );
}
