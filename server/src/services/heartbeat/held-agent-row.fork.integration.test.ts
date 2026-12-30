import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";

// Somebody changes or reads one agent's files, and the agent's row is held meanwhile. A claim that waited for that row held
// the lock that every server's claims share, and its place in its own server's line of claims: nobody's turn began.
// Real server processes on one PostgreSQL; a claimed run stays running, because nothing executes it.
it.each([["a task, with two servers", 2], ["a person's comment, with one server", 1]])(
  "starts everybody else's turn while one agent's row is held, and that agent's own right after (%s)", async (first, servers) => {
    const pg = await startEmbeddedPostgresTestDatabase("held-agent-row-"), db = createDb(pg.connectionString, { maxConnections: 4 });
    const children: ChildProcess[] = [], user = randomUUID(), companyId = randomUUID();
    let minutes = 60, letGo = async () => {};
    async function waits(comment = false) {
      const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), wakeId = randomUUID(), commentId = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name: agentId, status: "idle", adapterType: "process", adapterConfig: { command: "true" } });
      await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "todo", assigneeAgentId: agentId, responsibleUserId: user });
      if (comment) {
        await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: user, authorType: "user", body: "Go on" });
        await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", triggerDetail: "manual", status: "queued",
          reason: "issue_commented", requestedByActorType: "user", requestedByActorId: user, runId,
          payload: withQueuedCommentIdsInWakePayload({ issueId, commentId }, [commentId]) });
      }
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, status: "queued", responsibleUserId: user,
        invocationSource: comment ? "on_demand" : "automation", triggerDetail: comment ? "manual" : "system", wakeupRequestId: comment ? wakeId : null,
        createdAt: new Date(Date.now() - 60_000 * minutes--), contextSnapshot: { issueId, taskId: issueId,
          ...(comment ? { wakeReason: "issue_commented", wakeCommentId: commentId, wakeCommentIds: [commentId] } : { wakeReason: "issue_assigned" }) } });
      return { agentId, runId };
    }
    async function server() {
      const child = fork(fileURLToPath(new URL("../../__tests__/fixtures/running-slot-controller.ts", import.meta.url)), [], {
        execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
        env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
          PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "7", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "7", PAPERCLIP_SERVER_START_RAMP: undefined } });
      children.push(child);
      child.send(pg.connectionString);
      const [ready] = await once(child, "message");
      expect(ready.bootId).toBeTruthy();
      return child;
    }
    const running = async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running")))
      .map(run => run.id).sort();
    try {
      await db.insert(authUsers).values({ id: user, name: "Member", email: `${user}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: "TEAM", defaultResponsibleUserId: user });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
      // The held agent's run has waited longest, so every server asks for it first.
      const held = await waits(first.includes("comment")), others: string[] = [];
      for (let n = 0; n < 6; n++) others.push((await waits()).runId);
      const looks = await Promise.all(Array.from({ length: servers }, server));
      let release!: () => void, locked!: () => void;
      const released = new Promise<void>(resolve => { release = resolve; }), holds = new Promise<void>(resolve => { locked = resolve; });
      const change = db.transaction(async tx => {
        await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, held.agentId)).for("update");
        locked();
        await released;
      });
      letGo = async () => { release(); await change; };
      await holds;
      for (const child of looks) child.send([{ companyId }]);
      await expect.poll(running, { timeout: 5_000, interval: 50 }).toEqual([...others].sort());
      await letGo();
      // Nobody tells the servers that the row is free.
      await expect.poll(running, { timeout: 5_000, interval: 50 }).toEqual([...others, held.runId].sort());
      const [stood] = await db.execute<{ deadlocks: number }>(sql`select deadlocks::int from pg_stat_database where datname = current_database()`);
      expect(stood!.deadlocks).toBe(0);
    } finally {
      await letGo();
      await Promise.all(children.map(async child => { const gone = once(child, "exit"); child.kill(); await gone; }));
      await db.$client.end();
      await pg.cleanup();
    }
  }, 180_000);
