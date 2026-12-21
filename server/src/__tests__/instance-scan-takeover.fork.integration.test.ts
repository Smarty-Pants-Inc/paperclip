import { beforeAll, expect, it } from "vitest";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, agentWakeupRequests, companies, createDb, executionWorkspaces, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

// test-budget:allow-standalone-db: two real controllers, one private database and a controller crash.
beforeAll(prepareMaintenanceRuntime, 180_000);

type Controller = Awaited<ReturnType<typeof startMaintenanceServer>>;

// Count executions at the PostgreSQL wire, not calls to the scheduler. The
// cursor deadline distinguishes a rotation from a targeted workspace read.
function passes(server: Controller) {
  const queries = server.proxy.queries;
  return {
    pages: queries.filter(({ sql }) => sql.includes('from "execution_workspaces"')
      && sql.includes('"execution_workspaces"."updated_at" <=') && sql.includes(" limit ")).length,
    report: server.output.includes("ownership reconciliation pass"),
  };
}

it("runs one workspace rotation and ownership report, then recovers both after a crash", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("scan-handover-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const controllers: Controller[] = [];
  const boot = async () => {
    const server = await startMaintenanceServer(pg.connectionString, { serverRole: "controller" });
    controllers.push(server);
    await expect.poll(() => server.output.includes("startup recovery passes complete"), { timeout: 60_000 }).toBe(true);
    return server;
  };
  try {
    const [company] = await db.insert(companies).values({ name: "Workspace recovery" }).returning();
    const rows = await db.insert(issues).values(Array.from({ length: 51 }, (_, i) =>
      ({ companyId: company!.id, title: `Review ${i}`, status: "todo" }))).returning();
    await db.insert(executionWorkspaces).values(rows.map(row => ({
      companyId: row.companyId, sourceIssueId: row.id, name: row.title, mode: "isolated", strategyType: "git_worktree",
    })));

    const owner = await boot();
    const complete = { pages: 2, report: true };
    await expect.poll(() => passes(owner), { timeout: 60_000 }).toEqual(complete);
    const peer = await boot();
    // Wait for the peer to finish its own startup attempts, including the
    // background report. A scoped issue change still reaches this process.
    await peer.api("PATCH", `/issues/${rows[0]!.id}`, { status: "in_review" });
    await expect.poll(() => peer.proxy.queries.some(({ sql }) => sql.includes('from "execution_workspaces"')
      && sql.includes("with recursive ancestry")), { timeout: 60_000 }).toBe(true);
    await expect.poll(() => passes(peer).report || peer.proxy.queries.filter(({ sql }) =>
      sql.includes("select holder_boot_id from instance_scan_leases")).length >= 4, { timeout: 60_000 }).toBe(true);
    expect(controllers.map(passes)).toEqual([complete, { pages: 0, report: false }]);

    const holders = async () => (await db.$client<{ pid: number }[]>`
      select c.pid from instance_scan_leases l join controller_instances c on c.boot_id = l.holder_boot_id
      where l.kind in ('terminal_workspaces', 'ownership_report')`).map(row => row.pid);
    expect(await holders()).toEqual([owner.pid, owner.pid]);
    expect(controllers.flatMap(server => server.proxy.errors)).toEqual([]);
    expect(owner.exitCode).toBeNull();
    expect(owner.signalCode).toBeNull();
    const stoppedAt = performance.now();
    process.kill(owner.pid!, "SIGKILL");
    await expect.poll(() => owner.signalCode, { timeout: 30_000 }).toBe("SIGKILL");
    // No more producer hints. The dispatch lease expires on the database clock.
    await expect.poll(holders, { timeout: 60_000 }).toEqual([peer.pid, peer.pid]);
    console.info("Both scan leases transferred after crash (ms)", Math.round(performance.now() - stoppedAt));
    await expect.poll(() => passes(peer), { timeout: 60_000 }).toEqual(complete);
    // The killed process resets its sockets. The surviving observer must
    // keep decoding the same connections through the handover.
    expect(peer.proxy.errors).toEqual([]);
  } finally {
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally { await pg.cleanup(); }
  }
}, 300_000);

// A live but suspended controller cannot renew either lease. Always resume it
// before asking the harness to shut down, including on assertion failures.
async function withControllers(run: (fixture: {
  db: ReturnType<typeof createDb>;
  boot: () => Promise<Controller>;
  holders: () => Promise<number[]>;
}) => Promise<void>) {
  const pg = await startEmbeddedPostgresTestDatabase("scan-overlap-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 3 });
  const controllers: Controller[] = [];
  const holders = async () => (await db.$client<{ pid: number }[]>`
    select c.pid from instance_scan_leases l join controller_instances c on c.boot_id = l.holder_boot_id
    where l.kind in ('ownership_report', 'terminal_workspaces') order by l.kind`).map(row => row.pid);
  const boot = async () => {
    const server = await startMaintenanceServer(pg.connectionString, { serverRole: "controller" });
    controllers.push(server);
    return server;
  };
  try {
    await run({ db, boot, holders });
    expect(controllers.flatMap(server => server.proxy.errors)).toEqual([]);
    for (const server of controllers) {
      expect(server.signalCode).toBeNull();
      expect(server.exitCode).toBeNull();
    }
  } finally {
    for (const server of controllers) {
      if (server.exitCode === null && server.signalCode === null) process.kill(server.pid!, "SIGCONT");
    }
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally { await db.$client.end({ timeout: 1 }); await pg.cleanup(); }
  }
}

async function seedClaim(db: ReturnType<typeof createDb>, status: "running" | "succeeded") {
  const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: status, issuePrefix: status.toUpperCase() });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "process" });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status, startedAt: new Date(),
    finishedAt: status === "succeeded" ? new Date() : null });
  await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, status: "claimed", source: "automation", claimedAt: new Date() });
  return { companyId, runId };
}

// The log is change-only. Count the report-only admission invariant on the
// wire even when the fingerprint is unchanged. A light watch also lists
// claimed wakes, but skips the restore-point kind before them.
function reportSteps(server: Controller, from = 0) {
  return server.proxy.queries.slice(from).flatMap(({ sql }) => {
    if (sql.includes('from "execution_workspace_restore_points"') && sql.includes('order by "execution_workspace_restore_points"."id"')) return ["restore"];
    if (sql.includes(`from "agent_wakeup_requests" where "agent_wakeup_requests"."status" = 'claimed' order by`)) return ["claims"];
    if (sql.includes("admissionBlockReason") && sql.includes("~*")) return ["invariants"];
    return [];
  });
}
const full = ["restore", "claims", "invariants"];
const deadline = { timeout: 90_000 };

it("hands over mid-report and settles the finished run's claim only once", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "scan-merged-"));
  try {
    execFileSync("git", ["init", "-q", "-b", "main"], { cwd });
    execFileSync("git", ["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-q", "--allow-empty", "-m", "Base"], { cwd });
    await withControllers(async ({ db, boot, holders }) => {
      const done = await seedClaim(db, "succeeded");
      const live = await seedClaim(db, "running");
      // Observe every settlement write (including repeated writes of the same
      // outcome), not just the final status. Private database, no production hook.
      await db.$client`create table settlements (run_id uuid, status text)`;
      await db.$client`create function count_settlement() returns trigger language plpgsql as $$
        begin insert into settlements values (new.run_id, new.status); return new; end $$`;
      await db.$client`create trigger observe_settlement after update of status on agent_wakeup_requests
        for each row execute function count_settlement()`;

      const waiting = async () => (await db.$client`
        select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'
          and query like '%from "heartbeat_runs"%finished_at%for update%'`).length;
      const [a, b] = await db.$client.begin(async lock => {
        await lock`select id from heartbeat_runs where id = ${done.runId} for update`;
        const a = await boot();
        await expect.poll(waiting, deadline).toBe(1);
        await expect.poll(holders, deadline).toEqual([a.pid, a.pid]);
        await expect.poll(() => passes(a).pages, deadline).toBe(1);
        expect(reportSteps(a)).toEqual(["restore", "claims"]);
        process.kill(a.pid!, "SIGSTOP");

        // Arrive after A's workspace page. Both trees are old and merged;
        // only the local active run can keep its workspace open.
        const old = new Date(Date.now() - 30 * 86_400_000);
        for (const { companyId } of [done, live]) {
          const id = randomUUID();
          await db.insert(executionWorkspaces).values({ id, companyId, name: companyId, cwd, baseRef: "main",
            mode: "shared_workspace", strategyType: "project_primary", providerType: "local_fs", status: "active", updatedAt: old });
          const [issue] = await db.insert(issues).values({ companyId, title: "Delivered", status: "done",
            executionWorkspaceId: id, checkoutRunId: live.runId, completedAt: old, updatedAt: old }).returning();
          await db.$client`update execution_workspaces set source_issue_id = ${issue!.id} where id = ${id}`;
        }
        const b = await boot();
        await expect.poll(holders, deadline).toEqual([b.pid, b.pid]);
        await expect.poll(waiting, deadline).toBe(2);
        expect(reportSteps(b)).toEqual(["restore", "claims"]);
        return [a, b] as const;
      });
      process.kill(a.pid!, "SIGCONT");
      for (const server of [a, b]) {
        await expect.poll(() => passes(server).report, deadline).toBe(true);
        expect(reportSteps(server)).toEqual(full);
      }
      await expect.poll(async () => (await db.$client`
        select name, status from execution_workspaces order by status`).map(row => ({ ...row })), deadline)
        .toEqual([{ name: live.companyId, status: "active" }, { name: done.companyId, status: "archived" }]);
      for (const { companyId } of [done, live]) {
        const rows = await b.api<{ companyId: string; name: string }[]>("GET", `/companies/${companyId}/execution-workspaces`);
        expect(rows.map(row => [row.companyId, row.name])).toEqual([[companyId, companyId]]);
      }
      expect([...(await db.$client`select * from settlements`)]).toEqual([{ run_id: done.runId, status: "completed" }]);
      expect([...(await db.$client`select r.id, r.status, w.status as wake from heartbeat_runs r
        join agent_wakeup_requests w on w.run_id = r.id and w.company_id = r.company_id order by r.status`)])
        .toEqual([{ id: live.runId, status: "running", wake: "claimed" }, { id: done.runId, status: "succeeded", wake: "completed" }]);
      expect(await holders()).toEqual([b.pid, b.pid]);
    });
  } finally { await rm(cwd, { recursive: true, force: true }); }
}, 300_000);

it("parks a returning holder behind its peer and replaces its old light watch with a full report", async () => {
  await withControllers(async ({ db, boot, holders }) => {
    await seedClaim(db, "running");
    const a = await boot();
    await expect.poll(holders, deadline).toEqual([a.pid, a.pid]);
    // The unchanged live claim takes A from two full reports to a settling-only watch.
    await expect.poll(() => reportSteps(a), { timeout: 150_000 }).toEqual([...full, ...full, "claims"]);
    const before = a.proxy.queries.length;
    const pages = passes(a).pages;
    process.kill(a.pid!, "SIGSTOP");
    const b = await boot();
    await expect.poll(holders, deadline).toEqual([b.pid, b.pid]);
    await expect.poll(() => passes(b), deadline).toEqual({ pages: 1, report: true });
    expect(reportSteps(b)).toEqual(full);

    process.kill(a.pid!, "SIGCONT");
    // Wait for A to actually see the other holder's live deadline. A negative
    // assertion immediately after SIGCONT could pass before A even ran.
    await expect.poll(() => a.proxy.queries.slice(before).some(({ sql }) =>
      sql.includes("ceil(extract(epoch") && sql.includes("instance_scan_leases")), deadline).toBe(true);
    // Keep B running through its next full report. This also gives A a
    // complete report interval, not just the time to send a lease query.
    await expect.poll(() => reportSteps(b), deadline).toEqual([...full, ...full]);
    expect(await holders()).toEqual([b.pid, b.pid]);
    expect(reportSteps(a, before)).toEqual([]);
    expect(passes(a).pages).toBe(pages);

    process.kill(b.pid!, "SIGSTOP");
    // Only the report is due; the completed workspace rotation has no pending page.
    await expect.poll(holders, deadline).toEqual([a.pid, b.pid]);
    await expect.poll(() => reportSteps(a, before), deadline).toEqual(full);
    expect(passes(a).pages).toBe(pages);
  });
}, 420_000);
