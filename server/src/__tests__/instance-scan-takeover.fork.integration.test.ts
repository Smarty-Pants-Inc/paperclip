import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, chatActions, chatEndpoints, companies, createDb, executionWorkspaces, issues, toolApplications, toolConnections } from "@paperclipai/db";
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
    expect(await db.$client`select kind from instance_scan_leases where kind = 'github_review_checks'`).toHaveLength(0);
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

it("recovers review check deadlines without another hint when the scanner dies", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("review-check-takeover-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const controllers: Controller[] = [];
  const boot = async () => {
    const server = await startMaintenanceServer(pg.connectionString, {
      serverRole: "controller",
      childEntry: new URL("./helpers/maintenance/review-check-controller.fork.ts", import.meta.url),
    });
    controllers.push(server);
    await expect.poll(() => server.output.includes("startup recovery passes complete"), { timeout: 60_000 }).toBe(true);
    return server;
  };
  const holder = async () => (await db.$client<{ pid: number }[]>`
    select c.pid from instance_scan_leases s join controller_instances c on c.boot_id = s.holder_boot_id
    where s.kind = 'github_review_checks'`)[0]?.pid;
  const reads = (server: Controller) => server.proxy.queries.filter(({ sql }) =>
    sql.includes("github_review_check") && sql.includes('from "chat_actions"') && sql.includes('order by "chat_actions"."id"')).length;
  try {
    const [company] = await db.insert(companies).values({ name: "Review check handoff" }).returning();
    const companyId = company!.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Reviewer", status: "paused" }).returning();
    const [app] = await db.insert(toolApplications).values({ companyId, name: "Chat", type: "chat" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id,
      name: "Offline", uid: randomUUID(), transport: "chat_sdk", connectionPurpose: "channel" }).returning();
    // A revoked endpoint exercises the real dispatch and publication lease without any provider traffic.
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id,
      assignedAgentId: agent!.id, provider: "github", publicId: randomUUID(), status: "revoked" }).returning();
    const first = await boot();
    await expect.poll(holder, { timeout: 30_000 }).toBe(first.pid);
    const peer = await boot();
    // Wait until the peer has attempted admission for all shared scans.
    await expect.poll(() => peer.proxy.queries.filter(({ sql }) =>
      sql.includes("select holder_boot_id from instance_scan_leases")).length,
      { timeout: 60_000 }).toBeGreaterThanOrEqual(5);
    expect(reads(first)).toBeGreaterThan(0);
    expect(reads(peer)).toBe(0);

    // A lost notification after startup. One check is due by the clock; one would wait
    // for a much later poll if the successor did not reconstruct the current state.
    const rows = await db.insert(chatActions).values(["failed", "received"].map((status, i) => ({
      companyId, endpointId: endpoint!.id, kind: "github_review_check", providerActionId: randomUUID(), status,
      result: { retryable: true, retryAt: new Date(Date.now() + (i ? 300_000 : 0)).toISOString() },
      payload: { runtimeGeneration: 0, event: { repositoryId: "123", repository: "example/repo",
        pullNumber: i + 1, headSha: "a".repeat(40) } },
    }))).returning({ id: chatActions.id });
    process.kill(first.pid!, "SIGKILL");
    await expect.poll(() => first.signalCode, { timeout: 30_000 }).toBe("SIGKILL");
    await expect.poll(holder, { timeout: 60_000 }).toBe(peer.pid);
    await expect.poll(async () => (await db.select().from(chatActions).where(eq(chatActions.companyId, companyId)))
      .filter(row => row.status === "cancelled" && row.result?.code === "connection_changed")
      .map(row => row.id).sort(), { timeout: 30_000 }).toEqual(rows.map(row => row.id).sort());
    expect(reads(peer)).toBeGreaterThan(0);
    expect(peer.proxy.errors).toEqual([]);
  } finally {
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally { await pg.cleanup(); }
  }
}, 240_000);
