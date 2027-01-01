// Fork: a person's comment is written under the lock of its task. The end of the run before writes there as well, and can hold what the
// comment waits for while it waits for the task. PostgreSQL then ends one of the two. It used to end as "Internal server error", and the
// person had to send the message again. Real comment route and PostgreSQL; the other side of the deadlock is played by the test.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, issueComments, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

describeEmbeddedPostgres("a person's message when the database ends one of two writers", () => {
  const fixture = nativeRestartFixture();

  it.each([
    ["a task without an agent", "issue_comments", "true", false], ["a task with an agent", "issue_comments", "true", false],
    ["a task with an agent, on servers that share their work", "issue_comments", "true", true], ["a chat", "issue_comments", "true", false],
    ["a task, after the message was saved", "activity_log", "new.action = 'issue.comment_added'", false],
  ] as const)("is taken once, in %s", async (where, table, when, shared) => {
    const { db } = await fixture.seedRun(`LOCK${Math.floor(Math.random() * 1e6)}`), { companyId, agentId, runtimeRoot } = fixture.current;
    const own = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    if (shared) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; else delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    const userId = `person-${randomUUID()}`, issueId = randomUUID(), chat = where === "a chat";
    await db.insert(authUsers).values({ id: userId, name: "A person", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    // The agent doesn't start: only the message is asked about here.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium", responsibleUserId: userId, createdByUserId: userId,
      ...(where === "a task without an agent" ? {} : { assigneeAgentId: agentId }), ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false, memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "deadlock")))), errorHandler);

    // The message's write waits in its middle for what the other writer holds. That one then asks for the task.
    await db.execute(sql.raw(`create or replace function wait_for_other() returns trigger as $$ begin perform pg_advisory_xact_lock(421); return new; end $$ language plpgsql`));
    await db.execute(sql.raw(`create trigger wait_for_other before insert on ${table} for each row when (${when}) execute function wait_for_other()`));
    const other = await (db as unknown as { $client: { reserve(): Promise<{ unsafe(query: string): Promise<unknown>; release(): void }> } }).$client.reserve();
    try {
      await other.unsafe("begin");
      await other.unsafe("select pg_advisory_xact_lock(421)");
      const answer = request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Only April, please.", clientRequestId: randomUUID() }).then(response => response);
      await expect.poll(async () => (await db.execute(sql`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype = 'advisory' and objid = 421 and not granted`)).length, { timeout: 20_000, interval: 20 }).toBe(1);
      await other.unsafe(`select id from issues where id = '${issueId}' for update`);
      await other.unsafe("commit");
      const response = await answer;
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      const saved = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorUserId, userId)));
      expect(saved).toEqual([{ id: response.body.id }]);
      expect(await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.comment_added")))).toHaveLength(1);
    } finally {
      await other.unsafe("rollback").catch(() => undefined);
      other.release();
      await db.execute(sql.raw(`drop trigger wait_for_other on ${table}`));
      if (own === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = own;
    }
  }, 120_000);
});
