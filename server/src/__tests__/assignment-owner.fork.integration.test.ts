import { randomBytes, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { beforeAll, expect, it, vi } from "vitest";
import { sql as statement } from "drizzle-orm";
import { agents, authUsers, companyMemberships, companies, createDb, issues, issueRelations } from "@paperclipai/db";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres-fixture.js";

// test-budget:allow-standalone-db: isolated controller leases, process death and a broken database connection.
beforeAll(prepareMaintenanceRuntime, 180_000);

it("recovers an unseen successor's deadline, a released blocker and an abandoned claim", async () => {
  const pg = await startRecoveryPostgres("assignment-owner-", {
    dedicatedDatabaseUrl: process.env.PAPERCLIP_TEST_ASSIGNMENT_OWNER_DATABASE_URL,
  });
  const companyId = randomUUID(), agentId = randomUUID();
  vi.stubEnv("PAPERCLIP_ASSIGNED_RECOVERY_AGENTS", agentId);
  const db = createDb(pg.connectionString, { maxConnections: 3 });
  const sql = db.$client;
  type Server = Awaited<ReturnType<typeof startMaintenanceServer>>;
  const servers: Server[] = [];
  const runtimeSecrets = {
    PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
    PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
    PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
  };
  const boot = async (enabled = true) => {
    const server = await startMaintenanceServer(pg.connectionString, {
      serverRole: "controller", runtimeSecrets, assignedRecoveryAgents: enabled ? [agentId] : undefined,
    });
    servers.push(server);
    await expect.poll(() => server.output.includes("startup recovery passes complete"), { timeout: 60_000 }).toBe(true);
    return server;
  };
  const starts: string[] = [];
  const provider = createServer(async (req, res) => {
    const run = req.url!.slice(1);
    starts.push(run);
    try {
      await sql`update issues set status = 'done', completed_at = now(), updated_at = now()
        where company_id = ${companyId} and id = (select (context_snapshot->>'issueId')::uuid
          from heartbeat_runs where company_id = ${companyId} and id = ${run})`;
      res.end("ok");
    } catch { res.writeHead(500).end(); }
  });
  const owner = async () => (await sql`
    select c.pid, a.generation::int from assignment_owner a join controller_instances c on c.boot_id = a.holder::text
    where a.name = 'tasks' and a.expires_at > clock_timestamp()`)[0];
  const state = async (id: string) => (await sql`select state from assignment_recovery where issue_id = ${id}`)[0]?.state;
  const finished = async (id: string) => {
    await expect.poll(async () => (await sql`select status from heartbeat_runs where company_id = ${companyId}
      and context_snapshot->>'issueId' = ${id} and started_at is not null`).map(r => r.status),
      { timeout: 60_000 }).toEqual(["succeeded"]);
  };
  const task = async (age: number, status = "todo") => {
    const id = randomUUID();
    await db.insert(issues).values({ id, companyId, assigneeAgentId: agentId, status, title: "Compile report",
      createdAt: new Date(Date.now() - age), updatedAt: new Date(Date.now() - age) });
    return id;
  };
  try {
    await new Promise<void>(resolve => provider.listen(0, "127.0.0.1", resolve));
    const address = provider.address();
    if (!address || typeof address === "string") throw new Error("No test listener");
    const code = `fetch("http://127.0.0.1:${address.port}/"+process.env.PAPERCLIP_RUN_ID,{method:"POST"})
      .then(r=>{if(!r.ok)process.exitCode=1;console.log("finished")})`;
    const user = randomUUID();
    await db.insert(authUsers).values({ id: user, name: "Operator", email: "operator@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: "RPT",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalId: user, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ companyId, id: agentId, name: "Compiler", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", code], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
    });
    await sql`insert into issue_recovery_full_passes (company_id, queue, started_at)
      values (${companyId}, 'assigned-work-invariant', now()), (${companyId}, 'stale-issue-locks', now())`;
    const a = await boot();
    await expect.poll(owner, { timeout: 30_000 }).toEqual({ pid: a.pid, generation: 1 });
    const frozen = performance.now();
    process.kill(a.pid!, "SIGSTOP");
    let missed: string;
    try {
      const b = await boot();
      await expect.poll(owner, { timeout: 35_000 }).toEqual({ pid: b.pid, generation: 2 });
      // No recovery notification. Only the commit and B's saved grace deadline survive.
      missed = await task(50_000);
      await expect.poll(() => state(missed), { timeout: 20_000 }).toBe("due");
      process.kill(b.pid!, "SIGKILL");
      await expect.poll(() => b.signalCode, { timeout: 20_000 }).toBe("SIGKILL");
      // Fault duration, not a wait for the result.
      await delay(Math.max(0, 90_000 - (performance.now() - frozen)));
      expect(starts).toHaveLength(0);
    } finally { process.kill(a.pid!, "SIGCONT"); }
    await expect.poll(owner, { timeout: 45_000 }).toEqual({ pid: a.pid, generation: 3 });
    await finished(missed);

    const c = await boot();
    const blocked = randomUUID(), blocker = await task(600_000, "backlog");
    await db.transaction(async tx => {
      await tx.insert(issues).values({ id: blocked, companyId, assigneeAgentId: agentId, title: "Publish report",
        status: "todo", createdAt: new Date(Date.now() - 600_000), updatedAt: new Date(Date.now() - 600_000) });
      await tx.insert(issueRelations).values({ companyId, issueId: blocker, relatedIssueId: blocked, type: "blocks" });
      expect((await tx.execute(statement`select slot from assignment_changes where company_id = ${companyId}
        and hints @> jsonb_build_array(jsonb_build_object('issue_id', ${blocked}::uuid))`)).length).toBeGreaterThan(0);
    });
    await expect.poll(() => state(blocked), { timeout: 30_000 }).toBe("held");
    expect(starts).toHaveLength(1);
    // A local pacing deferral is transferable before the minute ends.
    // Seed just the durable offer, leaving a real dependency in place: a
    // change of checker cannot wave away the task's own reasons to wait.
    await sql`update assignment_recovery set state = 'paced', due_at = now() + interval '55 seconds'
      where issue_id = ${blocked}`;
    await expect.poll(owner, { timeout: 20_000 }).toEqual({ pid: c.pid, generation: 4 });
    await expect.poll(() => state(blocked), { timeout: 20_000 }).toBe("held");
    expect(starts).toHaveLength(1);
    await c.proxy.stop();
    await sql`delete from issue_relations where company_id = ${companyId} and related_issue_id = ${blocked}`;
    await expect.poll(owner, { timeout: 45_000 }).toEqual({ pid: a.pid, generation: 5 });
    await finished(blocked);
    const stale = await task(600_000, "done");
    await sql`update issues set checkout_run_id = ${starts[0]}, execution_run_id = ${starts[0]} where id = ${stale}`;
    const cleared = async () => (await sql`select checkout_run_id is null and execution_run_id is null as ok
      from issues where id = ${stale}`)[0]?.ok;
    await expect.poll(cleared, { timeout: 25_000 }).toBe(true);
    // The same hint page also carries an unswitched task. It must reach
    // the old queue, never the new inventory.
    const other = randomUUID(), outside = randomUUID();
    await db.insert(agents).values({ id: other, companyId, name: "Editor", adapterType: "process", status: "idle" });
    await db.insert(issues).values({ companyId, id: outside, assigneeAgentId: other, title: "Edit",
      status: "done", checkoutRunId: starts[0] });
    const notification = JSON.stringify({ version: 1, origin: "fixture", topic: "stale-issue-locks",
      hints: [stale, outside].map(issueId => JSON.stringify({ companyId, issueId })) });
    await sql`select pg_notify('paperclip_work_v1', ${notification})`;
    await expect.poll(async () => (await sql`select checkout_run_id from issues where id = ${outside}`)[0]?.checkout_run_id,
      { timeout: 30_000 }).toBeNull();
    expect(await state(outside)).toBeUndefined();
    // Hand back at an idle boundary. Even a recent full-pass watermark from
    // before the experiment must not hide an old task on the first reload.
    await a.stop();
    await sql`update issues set checkout_run_id = ${starts[0]}, updated_at = now() - interval '1 day' where id = ${stale}`;
    await boot(false);
    await expect.poll(cleared, { timeout: 30_000 }).toBe(true);
    expect(starts).toHaveLength(2);
    expect((await sql`select count(*)::int as n from heartbeat_runs where company_id = ${companyId} and started_at is not null`)[0]?.n).toBe(2);
  } finally {
    vi.unstubAllEnvs();
    await Promise.allSettled(servers.map(server => server.stop()));
    provider.close();
    await db.$client.end();
    await pg.cleanup();
  }
}, 480_000);
