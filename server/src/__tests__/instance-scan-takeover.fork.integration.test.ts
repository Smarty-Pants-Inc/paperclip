import { beforeAll, expect, it } from "vitest";
import { companies, createDb, executionWorkspaces, issues } from "@paperclipai/db";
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
