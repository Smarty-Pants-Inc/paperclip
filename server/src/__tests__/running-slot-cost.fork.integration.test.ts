import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues,
  startEmbeddedPostgresTestDatabase, userCompanyPreferences } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";

// Two actual controller boots. The controller fixture holds execution at the
// post-claim boundary. Only the committed rows, not the order of winners, are observable here.
it.each(["auto", "force_generic_plan"])("fills exactly the free slots despite concurrent drains and old snapshots (%s)", async mode => {
  const pg = await startEmbeddedPostgresTestDatabase("running-slots-", { trackPlanning: true });
  const db = createDb(pg.connectionString);
  const children: ChildProcess[] = [];
  async function controller(ramp?: string) {
    const child = fork(fileURLToPath(new URL("./fixtures/running-slot-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller",
        PAPERCLIP_SERVER_START_RAMP: ramp,
        PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "101", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "4",
        HEARTBEAT_SCHEDULER_ENABLED: "true" },
    });
    children.push(child);
    async function send(message: string | object) {
      const replies = on(child, "message", { close: ["exit"] });
      child.send(message);
      for await (const [reply] of replies) {
        if (reply.error) throw new Error(reply.error);
        return reply;
      }
      throw new Error("Controller exited before replying");
    }
    const { bootId } = await send(pg.connectionString);
    return {
      boot: String(bootId),
      async drain(batch: Array<{ companyId: string; agentId: string }>) {
        expect(await send(batch)).toEqual({ done: true });
      },
    };
  }
  async function team(issuePrefix: string) {
    const user = randomUUID(), companyId = randomUUID();
    await db.insert(authUsers).values({ id: user, email: `${user}@example.test`, name: "Member", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: issuePrefix, issuePrefix, defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
    async function queue(kind: "task" | "own" | "chat", binding: "typed" | "context" | "invalid" | "conflict" = "typed") {
      const agentId = randomUUID(), issueId = randomUUID(), id = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name: kind, status: "idle", adapterType: "process", adapterConfig: { command: "true" } });
      if (kind === "own") await db.insert(userCompanyPreferences).values({ companyId, userId: user, primaryAgentId: agentId, primaryAgentInitialized: true });
      await db.insert(issues).values({ companyId, id: issueId, title: kind, status: "in_progress", responsibleUserId: user,
        assigneeAgentId: agentId, ...(kind === "chat" ? { conversationAgentId: agentId, conversationUserId: user, conversationState: "active" } : {}) });
      const contextId = binding === "invalid" ? "not-a-uuid" : binding === "conflict" ? randomUUID() : issueId;
      await db.insert(heartbeatRuns).values({ companyId, agentId, id, status: "queued", responsibleUserId: user,
        issueId: binding === "context" || binding === "invalid" ? null : issueId,
        invocationSource: "on_demand", triggerDetail: "manual",
        contextSnapshot: { issueId: contextId, taskId: issueId, wakeReason: "issue_commented" } });
      return { companyId, agentId, runId: id };
    }
    return { companyId, queue };
  }
  try {
    await db.execute(sql`create extension pg_stat_statements`);
    if (mode === "force_generic_plan") {
      const [database] = await db.execute<{ name: string }>(sql`select current_database() as name`);
      await db.execute(sql`alter database ${sql.identifier(database!.name)} set plan_cache_mode = force_generic_plan`);
    }
    const [left, right] = await Promise.all([controller(), controller()]);
    expect(left.boot).not.toBe(right.boot);
    const [a, b] = await Promise.all([team("RED"), team("BLUE")]);
    const busy = await team("GREEN");
    await db.execute(sql`insert into agents(company_id, name)
      select ${busy.companyId}, 'Busy ' || n from generate_series(1,95) n`);
    await db.execute(sql`insert into heartbeat_runs(company_id, agent_id, status, started_at, context_snapshot)
      select company_id, id, 'running', now(), jsonb_build_object('note', repeat('w', 1460))
      from agents where company_id = ${busy.companyId}`);
    await db.execute(sql`insert into heartbeat_runs(company_id, agent_id, status, finished_at)
      select company_id, id, 'succeeded', now() from agents cross join generate_series(1,50)
      where company_id = ${busy.companyId}`);
    const tasks = await Promise.all(Array.from({ length: 24 }, (_, n) => (n % 2 ? b : a).queue("task")));
    // Four native runs belong to the left process. They include a missing
    // finalization, a null owner, and an owner overriding the run's boot.
    // A fifth has moved to the right process despite its old boot on the run.
    const native: string[] = [];
    for (let n = 0; n < 5; n++) {
      const companyId = busy.companyId, issueId = randomUUID(), agentId = randomUUID(), id = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name: "Native" });
      await db.insert(issues).values({ id: issueId, companyId, title: "Native task", assigneeAgentId: agentId });
      await db.insert(heartbeatRuns).values({ companyId, agentId, id, nativeIssueId: issueId, runtimeMode: "native",
        status: "running", startedAt: new Date(), controllerProcess: { bootId: n === 2 ? right.boot : left.boot } });
      if (n !== 0) await db.execute(sql`insert into native_run_finalizations
        (company_id, issue_id, run_id, phase, controller_boot_id)
        values (${companyId}, ${issueId}, ${id}, 'running', ${n === 1 ? null : n === 4 ? right.boot : left.boot})`);
      native.push(id);
    }
    await db.execute(sql`analyze heartbeat_runs`);
    const drain = (batch: typeof tasks) => Promise.all([
      left.drain(batch.filter(t => t.companyId === a.companyId)),
      right.drain(batch.filter(t => t.companyId === b.companyId)),
    ]);
    const claims = () => db.execute<{ id: string; owner: string; status: string }>(sql`
      select id, controller_boot_id as owner, status from heartbeat_runs where company_id <> ${busy.companyId}`);
    await left.drain([tasks[0]!]);
    expect((await claims()).every(row => row.status === "queued")).toBe(true);
    await db.execute(sql`update heartbeat_runs set status = 'succeeded', finished_at = now() where id = ${native[3]}`);
    // Leave old non-HOT versions visible to another transaction, as during a long read.
    const firstStartReads = await db.transaction(async snapshot => {
      await snapshot.execute(sql`set transaction isolation level repeatable read`);
      await snapshot.execute(sql`select count(*) from heartbeat_runs`);
      for (let i = 0; i < 24; i++) await db.execute(sql`update heartbeat_runs set last_output_at = clock_timestamp() where status = 'running'`);
      await db.execute(sql`select pg_stat_statements_reset()`);
      // First an uncontended start, then all remaining contenders at once.
      const calls = async () => {
        const [row] = await db.execute<{ n: number }>(sql`select sum(calls)::int as n from pg_stat_statements
          where query like '%user_company_preferences%' and query like '%heartbeat_runs%' and query not like '%pg_stat_statements%'`);
        return row!.n;
      };
      await left.drain([tasks[0]!]);
      expect((await claims()).filter(r => r.status === "running").map(r => r.id)).toEqual([tasks[0]!.runId]);
      const first = await calls();
      await db.execute(sql`update heartbeat_runs set status = 'succeeded', finished_at = now()
        where company_id = ${busy.companyId} and runtime_mode = 'native' and status = 'running'`);
      await drain(tasks.slice(1));
      const rows = await claims();
      const running = rows.filter(r => r.status === "running");
      expect(running).toHaveLength(6);
      expect(rows.filter(r => r.status === "queued")).toHaveLength(18);
      for (const r of running) expect([left.boot, right.boot]).toContain(r.owner);
      for (const c of [left, right]) expect(running.filter(r => r.owner === c.boot).length).toBeLessThanOrEqual(4);
      const reserved = await Promise.all([a.queue("own"), b.queue("chat", "context")]);
      const invalid = await Promise.all([a.queue("chat", "invalid"), b.queue("chat", "conflict")]);
      await drain([...reserved, ...invalid, ...tasks]);
      expect((await claims()).filter(r => r.status === "running").map(r => r.id).sort())
        .toEqual([...running.map(r => r.id), ...reserved.map(r => r.runId)].sort());
      const [reads] = await db.execute<{ calls: number; pages: number }>(sql`
        select sum(calls)::int as calls, ceil(sum(shared_blks_hit + shared_blks_read) / sum(calls))::int as pages
        from pg_stat_statements where query like 'select not % as at_capacity'`);
      console.info("admission", mode, { first, total: await calls(), server: reads });
      // The pinned snapshot deliberately keeps old versions alive. Page counts are
      // diagnostic; the regression is avoidable round trips, independent of vacuum.
      expect(reads!.calls).toBeGreaterThan(1);
      expect(first).toBeGreaterThan(0);
      return first;
    });

    // A fresh boot gets one start in its first step. A conversation consumes
    // that start. The primary agent cannot pass until its deadline, even on
    // another drain. A second conversation can still pass the full ramp.
    const fresh = await controller("1/1/3600");
    const group = await team("GOLD");
    const chat = await group.queue("chat"), own = await group.queue("own"), another = await group.queue("chat");
    await fresh.drain([chat]);
    await fresh.drain([own]);
    const rows = async () => db.execute<{ id: string; status: string }>(sql`
      select id, status from heartbeat_runs where company_id = ${group.companyId}`);
    expect((await rows()).filter(r => r.status === "running").map(r => r.id)).toEqual([chat.runId]);
    await fresh.drain([own, another]);
    expect((await rows()).filter(r => r.status === "running").map(r => r.id).sort())
      .toEqual([chat.runId, another.runId].sort());
    expect((await rows()).find(r => r.id === own.runId)?.status).toBe("queued");
    expect(firstStartReads).toBeLessThanOrEqual(5);
  } finally {
    await Promise.all(children.map(async child => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const stopped = once(child, "exit");
      child.kill();
      await stopped;
    }));
    await db.$client.end();
    await pg.cleanup();
  }
}, 180_000);
