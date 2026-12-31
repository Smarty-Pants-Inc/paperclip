import { beforeAll, expect, it } from "vitest";
import { agents, companies, createDb, executionWorkspaces, issues } from "@paperclipai/db";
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
    const afterTransfer = peer.proxy.queries.length;
    await expect.poll(() => peer.proxy.queries.slice(afterTransfer).filter(q =>
      q.sql.includes("insert into controller_instances") && q.sql.includes("dispatch_lease_expires_at")).length,
    { timeout: 30_000 }).toBeGreaterThanOrEqual(2);
    // Renewals after an ordinary takeover must not restart the rotation.
    expect(passes(peer)).toEqual(complete);
    expect(peer.proxy.errors).toEqual([]);
  } finally {
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally { await pg.cleanup(); }
  }
}, 300_000);

// An empty company has no item deadline to rescue an idle scan. Count the
// actual discovery queries, not just transfers of the four lease rows.
function inventory(server: Controller, start = 0) {
  const sql = server.proxy.queries.slice(start).map(query => query.sql);
  return {
    accounting: sql.filter(q => q.includes("running_service_invocations")).length,
    environment_cleanup: sql.filter(q => q.includes('from "environment_leases"')
      && q.includes("pendingCleanupController,nextStopCheck") && q.includes("order by")).length,
    ownership_report: sql.filter(q => q.includes("hard-stop|no reliable price")).length,
    terminal_workspaces: sql.filter(q => q.includes('from "execution_workspaces"')
      && q.includes('"execution_workspaces"."updated_at" <=') && q.includes(" limit ")).length,
  };
}

it("rebuilds each idle scan once after an unseen controller has come and gone", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("scan-unseen-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const controllers: Controller[] = [];
  let frozen: Controller | undefined;
  const once = { accounting: 1, environment_cleanup: 1, ownership_report: 1, terminal_workspaces: 1 };
  const kinds = Object.keys(once).sort();
  const boot = async () => {
    const s = await startMaintenanceServer(pg.connectionString, { serverRole: "controller" });
    controllers.push(s);
    await expect.poll(() => s.output.includes("startup recovery passes complete"), { timeout: 60_000 }).toBe(true);
    return s;
  };
  const terms = async (pid: number, generation: number, expired = false) => {
    const rows = await db.$client<{ kind: string }[]>`
      select l.kind from instance_scan_leases l join controller_instances c on c.boot_id = l.holder_boot_id
      join instance_scan_leases term on term.kind = 'generation:' || l.kind
      where c.pid = ${pid} and term.holder_boot_id = ${String(generation)}
        and (greatest(l.expires_at, c.dispatch_lease_expires_at) <= clock_timestamp()) = ${expired}
      order by l.kind`;
    return rows.map(row => row.kind).filter(kind => kinds.includes(kind));
  };
  try {
    // The table an earlier build made. Its controllers keep running beside this
    // build, so starting must not alter it.
    await db.$client`create table instance_scan_leases (kind text primary key, holder_boot_id text, expires_at timestamptz)`;
    const a = await boot();
    await expect.poll(() => terms(a.pid!, 1), { timeout: 60_000 }).toEqual(kinds);
    expect((await db.$client`select attname from pg_attribute where attrelid = 'instance_scan_leases'::regclass
      and attnum > 0 order by attnum`).map(column => column.attname)).toEqual(["kind", "holder_boot_id", "expires_at"]);
    await expect.poll(() => inventory(a), { timeout: 60_000 }).toEqual(once);
    process.kill(a.pid!, "SIGSTOP");
    frozen = a;
    const start = a.proxy.queries.length;
    // B did not exist when A stopped, and disappears before A resumes.
    const b = await boot();
    await expect.poll(() => terms(b.pid!, 2), { timeout: 75_000 }).toEqual(kinds);
    await expect.poll(() => inventory(b), { timeout: 60_000 }).toEqual(once);
    process.kill(b.pid!, "SIGKILL");
    await expect.poll(() => b.signalCode, { timeout: 30_000 }).toBe("SIGKILL");
    await expect.poll(() => terms(b.pid!, 2, true), { timeout: 75_000 }).toEqual(kinds);
    process.kill(a.pid!, "SIGCONT");
    frozen = undefined;
    await expect.poll(() => terms(a.pid!, 3), { timeout: 60_000 }).toEqual(kinds);
    await expect.poll(() => inventory(a, start), { timeout: 60_000 }).toEqual(once);
    // A subsequent renewal must not count as a second handoff.
    const returned = a.proxy.queries.length;
    await expect.poll(() => a.proxy.queries.slice(returned).filter(q =>
      q.sql.includes("insert into controller_instances") && q.sql.includes("dispatch_lease_expires_at")).length,
    { timeout: 30_000 }).toBeGreaterThanOrEqual(2);
    expect(inventory(a, start)).toEqual(once);
    expect(await terms(a.pid!, 3)).toEqual(kinds);
    expect(a.proxy.errors).toEqual([]);
  } finally {
    if (frozen?.pid && frozen.signalCode === null) process.kill(frozen.pid, "SIGCONT");
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally { await pg.cleanup(); }
  }
}, 360_000);

it("recovers silent attention items even if the returning scanner had no timers", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("attention-handoff-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const controllers: Controller[] = [];
  let frozen: Controller | undefined;
  const boot = async () => {
    const server = await startMaintenanceServer(pg.connectionString, {
      serverRole: "controller",
      childEntry: new URL("./helpers/maintenance/attention-controller.fork.ts", import.meta.url),
    });
    controllers.push(server);
    await expect.poll(() => server.output.includes("startup recovery passes complete"), { timeout: 60_000 }).toBe(true);
    return server;
  };
  const holds = async (pid: number, expired = false) => (await db.$client`
    select term.holder_boot_id as generation from instance_scan_leases l
    join controller_instances c on c.boot_id = l.holder_boot_id
    join instance_scan_leases term on term.kind = 'generation:' || l.kind
    where l.kind = 'attention_retention' and c.pid = ${pid}
      and (greatest(l.expires_at, c.dispatch_lease_expires_at) <= clock_timestamp()) = ${expired}`)
    .map(row => Number(row.generation));
  try {
    const [company] = await db.insert(companies).values({ name: "Silent deadlines" }).returning();
    const companyId = company!.id;
    const a = await boot();
    await expect.poll(() => holds(a.pid!), { timeout: 60_000 }).toEqual([1]);
    process.kill(a.pid!, "SIGSTOP");
    frozen = a;
    const rows = await db.insert(agents).values(Array.from({ length: 101 }, (_, i) =>
      ({ companyId, name: `Fixture ${i}`, status: "error" }))).returning({ id: agents.id });
    const b = await boot();
    await expect.poll(() => holds(b.pid!), { timeout: 75_000 }).toEqual([2]);
    await expect.poll(() => b.proxy.queries.filter(q => q.sql.includes("with source_candidates(")).length,
      { timeout: 60_000 }).toBeGreaterThanOrEqual(2);
    process.kill(b.pid!, "SIGKILL");
    await expect.poll(() => b.signalCode, { timeout: 30_000 }).toBe("SIGKILL");
    // Age the sources without a notification. The most recent item must stay visible.
    const keep = rows[0]!.id;
    await db.$client`update agents set updated_at = now() - interval '91 days'
      where company_id = ${companyId} and id <> ${keep}`;
    await expect.poll(() => holds(b.pid!, true), { timeout: 75_000 }).toEqual([2]);
    process.kill(a.pid!, "SIGCONT");
    frozen = undefined;
    await expect.poll(() => holds(a.pid!), { timeout: 60_000 }).toEqual([3]);
    await expect.poll(async () => (await db.$client`select source_id from decision_retention
      where company_id = ${companyId} and source_kind = 'agent_error_alert'
        and archived_reason = 'idle_ttl' and archive_version = 1`).map(r => r.source_id).sort(),
    { timeout: 60_000 }).toEqual(rows.slice(1).map(row => row.id).sort());
    expect(await db.$client`select id from decision_retention where company_id = ${companyId}
      and source_id = ${keep} and archived_at is not null`).toHaveLength(0);
  } finally {
    if (frozen?.pid && frozen.signalCode === null) process.kill(frozen.pid, "SIGCONT");
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally { await pg.cleanup(); }
  }
}, 360_000);
