"use client";

import { useLiveQuery, type LiveQueryEnvelope } from "@pgliven/react";
import Link from "next/link";
import { useEffect, useState, type FormEvent } from "react";

import type { DemoOrg, DemoTask } from "@/lib/schema";

interface StatRow {
  done: boolean;
  count: number;
}

const ORGS = [
  { id: "acme", label: "Acme Corp" },
  { id: "beta", label: "Beta Labs" },
  { id: "gamma", label: "Gamma Studio" },
] as const;

const MEMBERS = ["alice", "bob"] as const;

export interface DashboardProps {
  orgId: string;
  memberId: string;
  initialSettings: LiveQueryEnvelope<DemoOrg>;
  initialTasks: LiveQueryEnvelope<DemoTask>;
  initialStats: LiveQueryEnvelope<StatRow>;
}

export function Dashboard({
  orgId,
  memberId,
  initialSettings,
  initialTasks,
  initialStats,
}: DashboardProps) {
  const qs = `?member=${encodeURIComponent(memberId)}`;

  const settingsQ = useLiveQuery<DemoOrg>(`/api/org/${orgId}/settings${qs}`, {
    initial: initialSettings,
  });
  const tasksQ = useLiveQuery<DemoTask>(`/api/org/${orgId}/tasks${qs}`, {
    initial: initialTasks,
  });
  const statsQ = useLiveQuery<StatRow>(`/api/org/${orgId}/stats${qs}`, {
    initial: initialStats,
  });

  const [newTitle, setNewTitle] = useState("");
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const [optimisticOrg, setOptimisticOrg] = useState<
    Partial<Pick<DemoOrg, "darkMode" | "emailAlerts" | "autoAssign">>
  >({});
  const [optimisticDone, setOptimisticDone] = useState<Record<number, boolean>>({});

  // Clear optimistic overrides as soon as fresh live truth arrives from Postgres.
  useEffect(() => {
    setOptimisticOrg({});
  }, [settingsQ.data]);

  useEffect(() => {
    setOptimisticDone({});
  }, [tasksQ.data]);

  const serverOrg = settingsQ.data[0];
  const org = serverOrg ? { ...serverOrg, ...optimisticOrg } : undefined;
  const darkMode = org?.darkMode ?? false;
  const tasks = tasksQ.data.map((t) =>
    t.id in optimisticDone ? { ...t, done: optimisticDone[t.id] } : t,
  );
  const openCount = statsQ.data.find((r) => !r.done)?.count ?? 0;
  const doneCount = statsQ.data.find((r) => r.done)?.count ?? 0;
  const totalCount = openCount + doneCount;

  const isRevoked =
    tasksQ.status === "revoked" ||
    settingsQ.status === "revoked" ||
    statsQ.status === "revoked";
  const liveError = tasksQ.error ?? settingsQ.error ?? statsQ.error;

  const statusDot = isRevoked
    ? "dot-danger"
    : tasksQ.status === "live"
      ? "dot-live"
      : "dot-warn";

  async function apiCall(input: string, init: RequestInit): Promise<boolean> {
    setActionError(null);
    try {
      const res = await fetch(input, init);
      if (!res.ok) {
        const body = (await res.json().catch(() => null)) as { error?: string } | null;
        setActionError(body?.error ?? `Request failed (${res.status})`);
        return false;
      }
      return true;
    } catch (err) {
      setActionError(err instanceof Error ? err.message : "Network error");
      return false;
    }
  }

  async function toggleSetting(field: "darkMode" | "emailAlerts" | "autoAssign") {
    if (!org) return;
    const nextVal = !org[field];
    setOptimisticOrg((prev) => ({ ...prev, [field]: nextVal }));
    const ok = await apiCall(`/api/org/${orgId}/settings`, {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ [field]: nextVal }),
    });
    if (!ok) {
      setOptimisticOrg((prev) => {
        const copy = { ...prev };
        delete copy[field];
        return copy;
      });
    }
  }

  async function handleAddTask(e: FormEvent) {
    e.preventDefault();
    const title = newTitle.trim();
    if (!title || busy) return;
    setBusy(true);
    try {
      const ok = await apiCall(`/api/org/${orgId}/tasks`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ title }),
      });
      if (ok) setNewTitle("");
    } finally {
      setBusy(false);
    }
  }

  async function toggleTask(task: DemoTask) {
    const nextDone = !task.done;
    setOptimisticDone((prev) => ({ ...prev, [task.id]: nextDone }));
    const ok = await apiCall(`/api/org/${orgId}/tasks/${task.id}`, {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ done: nextDone }),
    });
    if (!ok) {
      setOptimisticDone((prev) => {
        const copy = { ...prev };
        delete copy[task.id];
        return copy;
      });
    }
  }

  async function moveTask(task: DemoTask, targetOrgId: string) {
    if (targetOrgId === orgId) return;
    await apiCall(`/api/org/${orgId}/tasks/${task.id}`, {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ moveToOrgId: targetOrgId }),
    });
  }

  async function deleteTask(taskId: number) {
    await apiCall(`/api/org/${orgId}/tasks/${taskId}`, { method: "DELETE" });
  }

  async function kickMember(targetMember: string) {
    await apiCall(`/api/org/${orgId}/revoke`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ member: targetMember }),
    });
  }

  return (
    <div className="page" data-theme={darkMode ? "dark" : "light"}>
      <div className="container">
        <header className="header">
          <div className="brand">
            <h1>PGLiven Live Dashboard</h1>
            <span className="badge">
              <span className={`dot ${statusDot}`} />
              {isRevoked ? "REVOKED" : tasksQ.status.toUpperCase()}
            </span>
          </div>

          <div className="toolbar">
            {ORGS.map((o) => (
              <Link
                key={o.id}
                href={`/?org=${o.id}&member=${memberId}`}
                className={`pill-btn ${o.id === orgId ? "active" : ""}`}
              >
                {o.label}
              </Link>
            ))}
            <span className="muted">|</span>
            {MEMBERS.map((m) => (
              <Link
                key={m}
                href={`/?org=${orgId}&member=${m}`}
                className={`pill-btn ${m === memberId ? "active" : ""}`}
              >
                @{m}
              </Link>
            ))}
          </div>
        </header>

        {(actionError || (!isRevoked && liveError)) && (
          <div className="banner-revoked">
            <span>{actionError ?? `${liveError?.code}: ${liveError?.message}`}</span>
            {actionError && (
              <button className="btn" onClick={() => setActionError(null)}>
                Dismiss
              </button>
            )}
          </div>
        )}

        {isRevoked && (
          <div className="banner-revoked">
            <span>
              Live access for <strong>@{memberId}</strong> in <strong>{org?.name ?? orgId}</strong>{" "}
              was revoked via <code>POST /revoke</code>. Updates have stopped immediately.
            </span>
            <button className="btn" onClick={() => window.location.reload()}>
              Re-authenticate
            </button>
          </div>
        )}

        <section className="grid-3">
          <div className="card">
            <div className="stat-label">Total Tasks</div>
            <div className="stat-val">{totalCount}</div>
          </div>
          <div className="card">
            <div className="stat-label">Open</div>
            <div className="stat-val">{openCount}</div>
          </div>
          <div className="card">
            <div className="stat-label">Completed</div>
            <div className="stat-val">{doneCount}</div>
          </div>
        </section>

        <section className="card">
          <h2 className="section-title">
            <span>Live Organization Settings ({org?.name ?? orgId})</span>
            <span className="muted">Syncs across all {orgId} tabs in ~5ms</span>
          </h2>
          <div className="settings-row">
            <button className="toggle" onClick={() => toggleSetting("darkMode")}>
              <input type="checkbox" readOnly checked={org?.darkMode ?? false} />
              Dark Mode
            </button>
            <button className="toggle" onClick={() => toggleSetting("emailAlerts")}>
              <input type="checkbox" readOnly checked={org?.emailAlerts ?? false} />
              Email Alerts
            </button>
            <button className="toggle" onClick={() => toggleSetting("autoAssign")}>
              <input type="checkbox" readOnly checked={org?.autoAssign ?? false} />
              Auto-Assign Tasks
            </button>
          </div>
        </section>

        <section className="card">
          <h2 className="section-title">
            <span>Ordered Live Tasks</span>
            <span className="muted">ORDER BY id · LIS patched · tenant isolated</span>
          </h2>

          <form className="add-form" onSubmit={handleAddTask}>
            <input
              className="input"
              placeholder={`Add a live task to ${org?.name ?? orgId}...`}
              value={newTitle}
              onChange={(e) => setNewTitle(e.target.value)}
            />
            <button className="btn" type="submit" disabled={busy}>
              Add Task
            </button>
          </form>

          <ul className="task-list">
            {tasks.map((task) => (
              <li key={task.id} className="task-item">
                <input
                  type="checkbox"
                  checked={task.done}
                  onChange={() => toggleTask(task)}
                />
                <span className={`task-title ${task.done ? "done" : ""}`}>
                  {task.title}
                </span>
                <select
                  className="select"
                  aria-label="Move task to organization"
                  value={task.orgId}
                  onChange={(e) => moveTask(task, e.target.value)}
                >
                  {ORGS.map((o) => (
                    <option key={o.id} value={o.id}>
                      {o.label}
                    </option>
                  ))}
                </select>
                <button
                  className="btn btn-ghost"
                  onClick={() => deleteTask(task.id)}
                  aria-label="Delete task"
                >
                  Delete
                </button>
              </li>
            ))}
            {tasksQ.data.length === 0 && (
              <li className="muted">No tasks in {org?.name ?? orgId} yet.</li>
            )}
          </ul>
        </section>

        <section className="card">
          <h2 className="section-title">
            <span>Instant Revocation Demo</span>
            <span className="muted">Tag: org:{orgId}:member:{memberId}</span>
          </h2>
          <div className="toolbar">
            <button className="btn btn-danger" onClick={() => kickMember(memberId)}>
              Kick @{memberId} (Revoke Live Access)
            </button>
            <button
              className="btn"
              onClick={() => kickMember(memberId === "alice" ? "bob" : "alice")}
            >
              Kick @{memberId === "alice" ? "bob" : "alice"} in Another Tab
            </button>
          </div>
        </section>
      </div>
    </div>
  );
}
