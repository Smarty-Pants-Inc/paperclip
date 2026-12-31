import { execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { createConnection, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { expect, it } from "vitest";
import { agents, companies, createDb, executionWorkspaces, issues } from "@paperclipai/db";
import { enableDatabaseWorkNotifications } from "@paperclipai/db/work-signals";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createPostgresProtocolObserver } from "./helpers/maintenance/postgres-proxy.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";
import { notifyTerminalWorkspaceWork } from "../services/terminal-workspace-work.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";

// test-budget:allow-standalone-db: suspend real controllers with a PostgreSQL response outstanding.
// Pause just one response, by default the first page's issue tree. The dispatch connection keeps working.
async function pageGate(connectionString: string,
  holds = (sql: string) => sql.includes("WITH RECURSIVE issue_tree(company_id, id)")) {
  const upstream = new URL(connectionString);
  const sockets = new Set<Socket>();
  let held: Socket | undefined, released = false;
  const listener = createServer(client => {
    const target = createConnection({ host: upstream.hostname, port: Number(upstream.port) });
    const close = () => { client.destroy(); target.destroy(); };
    for (const socket of [client, target]) {
      sockets.add(socket);
      socket.on("error", close);
      socket.on("close", () => { sockets.delete(socket); close(); });
    }
    const observer = createPostgresProtocolObserver(({ sql }) => {
      if (!held && !released && holds(sql)) {
        held = target;
        target.pause();
      }
    });
    client.on("data", chunk => observer.frontend(chunk));
    client.pipe(target);
    target.pipe(client);
  });
  await new Promise<void>((ok, fail) => {
    listener.once("error", fail);
    listener.listen(0, "127.0.0.1", ok);
  });
  const address = listener.address();
  if (!address || typeof address === "string") throw new Error("Missing database gate address");
  const url = new URL(connectionString);
  url.hostname = "127.0.0.1";
  url.port = String(address.port);
  return {
    url: url.toString(),
    paused: () => !!held,
    release() { released = true; held?.resume(); },
    async close() {
      for (const s of sockets) s.destroy();
      await new Promise<void>(resolve => listener.close(() => resolve()));
    },
  };
}

type Controller = Awaited<ReturnType<typeof startMaintenanceServer>>;
const pages = (s: Controller) => s.proxy.queries.filter(({ sql }) =>
  sql.includes('from "execution_workspaces"') && sql.includes('"execution_workspaces"."updated_at" <=')).length;
const renewals = (s: Controller) => s.proxy.queries.filter(({ sql }) =>
  sql.includes("insert into controller_instances") && sql.includes("dispatch_lease_expires_at")).length;

it.each(["gone", "live"])("does not lose the handoff behind a final page (successor %s)", async successor => {
  await prepareMaintenanceRuntime();
  const pg = await startEmbeddedPostgresTestDatabase(`last-page-${successor}-`, { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const gates: Awaited<ReturnType<typeof pageGate>>[] = [];
  const controllers: Controller[] = [];
  let frozen: Controller | undefined;
  const boot = async () => {
    const gate = await pageGate(pg.connectionString);
    gates.push(gate);
    const server = await startMaintenanceServer(gate.url, { serverRole: "controller" });
    controllers.push(server);
    await expect.poll(gate.paused, { timeout: 75_000 }).toBe(true);
    expect(pages(server)).toBe(1);
    return { server, gate };
  };
  const owner = async (expired = false) => (await db.$client`
    select c.pid from instance_scan_leases l join controller_instances c on c.boot_id = l.holder_boot_id
    where l.kind = 'terminal_workspaces'
      and (greatest(l.expires_at, c.dispatch_lease_expires_at) <= clock_timestamp()) = ${expired}`)[0]?.pid;
  try {
    const [company] = await db.insert(companies).values({ name: "Final page handoff" }).returning();
    const companyId = company!.id;
    async function addWorkspace(title: string, pending: boolean) {
      const [issue] = await db.insert(issues).values({ companyId, title, status: "todo" }).returning();
      const [workspace] = await db.insert(executionWorkspaces).values({ companyId, name: title,
        sourceIssueId: issue!.id, strategyType: "git_worktree", mode: "isolated",
        metadata: pending ? { reopenPendingConsumption: true } : {} }).returning();
      return workspace!.id;
    }
    const first = await addWorkspace("Original", successor === "live");
    const a = await boot();
    expect(await owner()).toBe(a.server.pid);
    process.kill(a.server.pid!, "SIGSTOP");
    frozen = a.server;
    const target = successor === "live" ? first : await addWorkspace("Unannounced", true);
    const pending = async () => (await db.$client`
      select coalesce((metadata->>'reopenPendingConsumption')::boolean, false) as pending
      from execution_workspaces where company_id = ${companyId} and id = ${target}`)[0]?.pending;
    const b = await boot();
    expect(await owner()).toBe(b.server.pid);
    if (successor === "gone") {
      process.kill(b.server.pid!, "SIGKILL");
      await expect.poll(() => b.server.signalCode, { timeout: 30_000 }).toBe("SIGKILL");
      await expect.poll(() => owner(true), { timeout: 75_000 }).toBe(b.server.pid);
    }
    const at = renewals(a.server);
    process.kill(a.server.pid!, "SIGCONT");
    frozen = undefined;
    await expect.poll(() => renewals(a.server), { timeout: 30_000 }).toBeGreaterThanOrEqual(at + 2);
    expect(await pending()).toBe(true);
    a.gate.release();
    if (successor === "gone") {
      await expect.poll(() => pages(a.server), { timeout: 35_000 }).toBe(2);
      await expect.poll(pending, { timeout: 30_000 }).toBe(false);
      expect(await owner()).toBe(a.server.pid);
      const after = renewals(a.server);
      await expect.poll(() => renewals(a.server), { timeout: 30_000 }).toBeGreaterThanOrEqual(after + 2);
      expect(pages(a.server)).toBe(2);
    } else {
      await expect.poll(() => a.server.output.includes("terminal issue workspace reaper skipped all candidates"),
        { timeout: 30_000 }).toBe(true);
      expect(await owner()).toBe(b.server.pid);
      expect(await pending()).toBe(true);
      b.gate.release();
      await expect.poll(pending, { timeout: 30_000 }).toBe(false);
    }
  } finally {
    if (frozen?.pid && !frozen.signalCode) process.kill(frozen.pid, "SIGCONT");
    for (const gate of gates) gate.release();
    try { await Promise.all(controllers.map(s => s.stop())); }
    finally {
      await Promise.all(gates.map(g => g.close()));
      await pg.cleanup();
    }
  }
}, 420_000);

type Database = ReturnType<typeof createDb>;
const old = new Date(Date.now() - 100 * 86_400_000);
const ownerPid = async (db: Database) => (await db.$client`select c.pid from instance_scan_leases l
  join controller_instances c on c.boot_id = l.holder_boot_id where l.kind = 'terminal_workspaces'`)[0]?.pid;

// One company with a finished workspace to archive or an old flag to clear, and others whose flag is waiting, at
// chosen places in the sweep's order.
async function cleanupFixture(db: Database, kind: "flag" | "archive", directory: string) {
  const [company] = await db.insert(companies).values({ name: "Paused cleanup" }).returning();
  const companyId = company!.id;
  if (kind === "archive") {
    const git = (...args: string[]) => execFileSync("git", args, { cwd: directory });
    git("init", "-q", "-b", "main");
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-q", "--allow-empty", "-m", "Initial");
  }
  const [issue] = await db.insert(issues).values({ companyId, title: "First", updatedAt: old,
    ...(kind === "archive" ? { status: "done", completedAt: old } : { status: "todo" }) }).returning();
  const [first] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issue!.id,
    name: "First", mode: "shared_workspace", strategyType: "project_primary", providerType: "local_fs", updatedAt: old,
    ...(kind === "archive" ? { cwd: directory, baseRef: "main" } : { metadata: { reopenPendingConsumption: true } }),
  }).returning();
  return {
    companyId, first: first!.id,
    async waiting(name: string, minutesAfter: number) {
      const [other] = await db.insert(issues).values({ companyId, title: name, status: "todo" }).returning();
      const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: other!.id, name,
        strategyType: "git_worktree", mode: "isolated", updatedAt: new Date(old.getTime() + minutesAfter * 60_000),
        metadata: { reopenPendingConsumption: true } }).returning();
      return workspace!.id;
    },
    async done(id: string) {
      const [row] = await db.$client`select status, coalesce(metadata->>'reopenPendingConsumption', 'false') as pending
        from execution_workspaces where company_id = ${companyId} and id = ${id}`;
      return kind === "archive" && id === first!.id ? row!.status !== "active" : row!.pending !== "true";
    },
    archived: async () => (await db.$client`select entity_id from activity_log where company_id = ${companyId}
      and action = 'execution_workspace.issue_terminal_archived'`).map(row => row.entity_id),
    // Keep the first workspace's row, as another writer would.
    async holdRow() {
      const other = createDb(pgUrl(db), { maxConnections: 1 });
      let letGo = () => {};
      let writer: Promise<unknown> | undefined;
      await new Promise<void>((locked, fail) => {
        writer = other.$client.begin(async tx => {
          await tx`select id from execution_workspaces where company_id = ${companyId} and id = ${first!.id} for update`;
          const done = new Promise<void>(resolve => { letGo = resolve; });
          locked();
          await done;
        });
        writer.catch(fail);
      });
      return async () => { letGo(); await writer; await other.$client.end(); };
    },
  };
}
const urls = new WeakMap<Database, string>();
const pgUrl = (db: Database) => urls.get(db)!;

// A lapsed lease does not release a PostgreSQL lock. Stop the owner inside its write: when it has locked the scan for
// the flag or the archive and not committed, or while it waits for a workspace's row.
it.each(["flag", "archive", "waiting"] as const)("hands the scan on when its owner stops inside a guarded write (%s)", async kind => {
  await prepareMaintenanceRuntime();
  const pg = await startEmbeddedPostgresTestDatabase(`paused-write-${kind}-`, { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  urls.set(db, pg.connectionString);
  enableDatabaseWorkNotifications(db);
  const controllers: Controller[] = [];
  const directory = await mkdtemp(join(tmpdir(), "scan-paused-write-"));
  const gate = await pageGate(pg.connectionString, kind === "waiting" ? sql => sql.includes('update "execution_workspaces"')
    : sql => sql.includes("instance_scan_leases scan") && sql.includes("for share"));
  let release = async () => {};
  try {
    const work = await cleanupFixture(db, kind === "archive" ? "archive" : "flag", directory);
    if (kind === "waiting") release = await work.holdRow();
    const a = await startMaintenanceServer(gate.url, { serverRole: "controller" });
    controllers.push(a);
    await expect.poll(gate.paused, { timeout: 75_000 }).toBe(true);
    // The response is held, not the request: PostgreSQL has locked the scan's rows, or has the write waiting.
    const text = kind === "waiting" ? '%update "execution_workspaces"%' : "%instance_scan_leases scan%for share%";
    await expect.poll(async () => (await db.$client`select state from pg_stat_activity where datname = current_database()
      and query like ${text} and pid <> pg_backend_pid()`).map(row => row.state),
    { timeout: 10_000, interval: 20 }).toEqual([kind === "waiting" ? "active" : "idle in transaction"]);
    process.kill(a.pid!, "SIGSTOP");
    // One comes before the workspace A was working on, and one after it.
    const others = [await work.waiting("Before", -1), await work.waiting("After", 1)];
    const b = await startMaintenanceServer(pg.connectionString, { serverRole: "controller" });
    controllers.push(b);
    // No hint, and nothing touches A.
    for (const id of others) await expect.poll(() => work.done(id), { timeout: 75_000 }).toBe(true);
    expect(await ownerPid(db)).toBe(b.pid);
    expect(pages(b)).toBe(1);
    expect(await work.done(work.first)).toBe(false);

    // A wakes up in a transaction that PostgreSQL has ended. It carries on, and does not write for the scan again.
    await release();
    gate.release();
    process.kill(a.pid!, "SIGCONT");
    const at = renewals(a);
    await expect.poll(() => renewals(a), { timeout: 30_000 }).toBeGreaterThanOrEqual(at + 2);
    expect(await ownerPid(db)).toBe(b.pid);
    // The workspace is free again. An ordinary notice need not wait for the five minutes.
    await db.transaction(tx => notifyTerminalWorkspaceWork(tx, `workspace:${work.first}`));
    await expect.poll(() => work.done(work.first), { timeout: 30_000 }).toBe(true);
    if (kind === "archive") await expect.poll(work.archived, { timeout: 10_000 }).toEqual([work.first]);
    expect(controllers.map(server => [server.exitCode, server.signalCode])).toEqual([[null, null], [null, null]]);
  } finally {
    await release();
    gate.release();
    const a = controllers[0];
    if (a?.pid && a.exitCode === null && !a.signalCode) process.kill(a.pid, "SIGCONT");
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally {
      await gate.close();
      await pg.cleanup();
      await rm(directory, { recursive: true, force: true });
    }
  }
}, 420_000);

it("finishes a slow archive and the workspaces after it in one page", async () => {
  await prepareMaintenanceRuntime();
  const pg = await startEmbeddedPostgresTestDatabase("slow-archive-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const directory = await mkdtemp(join(tmpdir(), "scan-slow-archive-"));
  let server: Controller | undefined;
  try {
    const work = await cleanupFixture(db, "archive", directory);
    const after = await work.waiting("After", 1);
    // Database time inside the archive itself, longer than the scan's row may be held. The sequence counts attempts.
    await db.$client.unsafe(`create sequence attempts; create function slow_archive() returns trigger language plpgsql as $$
      begin if old.status <> 'archived' and new.status = 'archived' then perform nextval('attempts'); perform pg_sleep(11); end if; return new; end $$;
      create trigger slow_archive before update on execution_workspaces for each row execute function slow_archive()`);
    server = await startMaintenanceServer(pg.connectionString, { serverRole: "controller" });
    await expect.poll(() => work.done(after), { timeout: 75_000 }).toBe(true);
    expect(await work.done(work.first)).toBe(true);
    await expect.poll(work.archived, { timeout: 10_000 }).toEqual([work.first]);
    expect(pages(server)).toBe(1);
    expect((await db.$client`select last_value::int as n from attempts`)[0]!.n).toBe(1);
  } finally {
    try { await server?.stop(); }
    finally { await pg.cleanup(); await rm(directory, { recursive: true, force: true }); }
  }
}, 240_000);

it("goes on past a busy workspace and comes back to it after five minutes without a notice", async () => {
  await prepareMaintenanceRuntime();
  const pg = await startEmbeddedPostgresTestDatabase("busy-workspace-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  urls.set(db, pg.connectionString);
  let server: Controller | undefined;
  let release = async () => {};
  try {
    const work = await cleanupFixture(db, "flag", "");
    const after = await work.waiting("After", 1);
    release = await work.holdRow();
    server = await startMaintenanceServer(pg.connectionString, { serverRole: "controller", clock: true });
    // The test clock moves only when told to, PostgreSQL's runs on. Leave it time to answer, or the next jump ends the
    // connections it is still opening. A jump also closes connections that were about to end, which the harness
    // reports as a reset. Nothing else may go wrong.
    const forward = async (ms: number): Promise<void> => {
      try { await server!.advance(ms); await delay(400); }
      catch (error) {
        if (!(error instanceof AggregateError) || error.errors.some(item => item.code !== "ECONNRESET")) throw error;
        server!.proxy.errors.length = 0;
        await forward(ms);
      }
    };
    for (let i = 0; i < 60 && !await work.done(after); i++) await forward(1_000);
    expect(await work.done(after)).toBe(true);
    expect(await work.done(work.first)).toBe(false);
    await release();
    release = async () => {};
    for (let i = 0; i < 8; i++) await forward(30_000);
    expect(await work.done(work.first)).toBe(false);
    for (let i = 0; i < 4 && !await work.done(work.first); i++) await forward(30_000);
    await expect.poll(() => work.done(work.first), { timeout: 20_000 }).toBe(true);
    expect(pages(server)).toBe(1);
  } finally {
    await release();
    try { await server?.stop(); }
    finally { await pg.cleanup(); }
  }
}, 240_000);

it("archives finished workspaces that fall due while the same server prepares a run", async () => {
  await prepareMaintenanceRuntime();
  const pg = await startEmbeddedPostgresTestDatabase("due-while-preparing-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  enableDatabaseWorkNotifications(db);
  const directory = await mkdtemp(join(tmpdir(), "scan-due-while-preparing-"));
  // The run's environment starts slowly. Its preparation keeps the source lock for that long.
  const gate = await pageGate(pg.connectionString, sql => sql.includes('insert into "environment_leases"'));
  let server: Controller | undefined;
  try {
    const git = (...args: string[]) => execFileSync("git", args, { cwd: directory });
    git("init", "-q", "-b", "main");
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-q", "--allow-empty", "-m", "Initial");
    server = await startMaintenanceServer(gate.url, { serverRole: "controller" });
    await expect.poll(() => server!.output.includes("startup recovery passes complete"), { timeout: 60_000 }).toBe(true);
    const [company] = await db.insert(companies).values({ name: "Due together" }).returning();
    const companyId = company!.id;
    // Finished almost a day ago: their cooldown of one day ends in 25 seconds, for all three.
    const dueAt = Date.now() + 25_000;
    const completedAt = new Date(dueAt - 86_400_000);
    for (const name of ["One", "Two", "Three"]) {
      const [issue] = await db.insert(issues).values({ companyId, title: name, status: "done", completedAt, updatedAt: completedAt }).returning();
      const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issue!.id, name, mode: "shared_workspace",
        strategyType: "project_primary", providerType: "local_fs", cwd: directory, baseRef: "main", updatedAt: completedAt }).returning();
      await db.transaction(tx => notifyTerminalWorkspaceWork(tx, `workspace:${workspace!.id}`));
    }
    const states = async () => (await db.$client`select status from execution_workspaces
      where company_id = ${companyId} and name in ('One', 'Two', 'Three')`).map(row => row.status);
    const agent = await server.api<{ id: string }>("POST", `/companies/${companyId}/agents`, { name: "Worker", role: "general", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('ok')"], cwd: server.directory },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } });
    await server.api("POST", `/companies/${companyId}/issues`, { title: "New work", status: "todo", assigneeAgentId: agent.id });
    await expect.poll(gate.paused, { timeout: 20_000, interval: 50 }).toBe(true);
    expect(Date.now()).toBeLessThan(dueAt);
    expect(await states()).toEqual(["active", "active", "active"]);
    // The run is still being prepared, and there is no further notice.
    await expect.poll(states, { timeout: dueAt - Date.now() + 15_000 }).toEqual(["archived", "archived", "archived"]);
  } finally {
    gate.release();
    try { await server?.stop(); }
    finally { await gate.close(); await pg.cleanup(); await rm(directory, { recursive: true, force: true }); }
  }
}, 240_000);

// The old owner's page is on its way while the scan changes hands, or its archive has locked the scan and not committed.
it.each(["page", "archive"])("leaves overdue attention items to the successor when the old owner's %s is late", async late => {
  await prepareMaintenanceRuntime();
  const pg = await startEmbeddedPostgresTestDatabase(`attention-late-${late}-`, { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const gates: Awaited<ReturnType<typeof pageGate>>[] = [];
  const controllers: Controller[] = [];
  const boot = async (holds: (sql: string) => boolean) => {
    const gate = await pageGate(pg.connectionString, holds);
    gates.push(gate);
    const server = await startMaintenanceServer(gate.url, { serverRole: "controller",
      childEntry: new URL("./helpers/maintenance/attention-controller.fork.ts", import.meta.url) });
    controllers.push(server);
    return { server, gate };
  };
  const page = (sql: string) => sql.includes("with source_candidates(");
  const owner = async () => (await db.$client`select c.pid from instance_scan_leases l
    join controller_instances c on c.boot_id = l.holder_boot_id where l.kind = 'attention_retention'
      and greatest(l.expires_at, c.dispatch_lease_expires_at) > clock_timestamp()`)[0]?.pid;
  const archives = (server: Controller) => server.proxy.queries.filter(({ sql }) =>
    sql.includes('update "decision_retention"') && sql.includes("archive_version")).length;
  try {
    const [company] = await db.insert(companies).values({ name: "Late attention page" }).returning();
    const companyId = company!.id;
    const old = new Date(Date.now() - 91 * 86_400_000);
    await db.insert(agents).values(Array.from({ length: 4 }, (_, i) =>
      ({ companyId, name: `Fixture ${i}`, status: "error", createdAt: old, updatedAt: old })));
    const versions = async () => (await db.$client`select archive_version from decision_retention
      where company_id = ${companyId} and archived_reason = 'idle_ttl'`).map(row => row.archive_version);
    const a = await boot(late === "page" ? page : sql => sql.includes("instance_scan_leases") && sql.includes(" as held"));
    await expect.poll(a.gate.paused, { timeout: 75_000 }).toBe(true);
    expect(await owner()).toBe(a.server.pid);
    process.kill(a.server.pid!, "SIGSTOP");
    // Hold the successor's first page as well, so only the old owner could put anything away.
    const b = await boot(page);
    await expect.poll(b.gate.paused, { timeout: 90_000 }).toBe(true);
    expect(await owner()).toBe(b.server.pid);
    const at = renewals(a.server);
    process.kill(a.server.pid!, "SIGCONT");
    a.gate.release();
    await expect.poll(() => renewals(a.server), { timeout: 30_000 }).toBeGreaterThanOrEqual(at + 3);
    expect(await versions()).toEqual([]);
    b.gate.release();
    await expect.poll(versions, { timeout: 30_000 }).toEqual([1, 1, 1, 1]);
    // The old owner may still try one before it notices. PostgreSQL undid that, so the successor made all four.
    expect(archives(b.server)).toBe(4);
    expect(controllers.map(server => [server.exitCode, server.signalCode])).toEqual([[null, null], [null, null]]);
  } finally {
    for (const gate of gates) gate.release();
    const a = controllers[0];
    if (a?.pid && a.exitCode === null && !a.signalCode) process.kill(a.pid, "SIGCONT");
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally {
      await Promise.all(gates.map(gate => gate.close()));
      await pg.cleanup();
    }
  }
}, 420_000);
