// Fork-only: a comment skipped by the rewake cooldown must be delivered once the cooldown ends.
// test-budget:allow-standalone-db: exercises the real comment route and maintenance wake path with an isolated embedded Postgres.
import { createHash, randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agentApiKeys,
  agentWakeupRequests,
  agents,
  authUsers,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const databaseSupport = await maintenanceDatabaseSupport(undefined);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping rewake cooldown tests: ${databaseSupport.reason ?? "unsupported environment"}`);
const rewakeTest = it.extend<{ databaseUrl: string }>({
  databaseUrl: async ({}, use) => {
    const temporary = await startEmbeddedPostgresTestDatabase("rewake-cooldown-");
    try { await use(temporary.connectionString); } finally { await temporary.cleanup(); }
  },
});

const ASSIGNEE_NAME = "Rewake Assignee";
const COMMENT_BODY = "Please check the latest reproduction output.";

async function settleClock(server: Awaited<ReturnType<typeof startMaintenanceServer>>) {
  await server.realtime();
  await server.settled();
  await server.freeze();
}

async function seedCompany(server: Awaited<ReturnType<typeof startMaintenanceServer>>, fixture: ReturnType<typeof createDb>) {
  const company = await server.api<{ id: string }>("POST", "/companies", { name: `Rewake cooldown ${randomUUID().slice(0, 8)}` });
  await fixture.insert(authUsers).values({
    id: "local-board",
    name: "Local Board",
    email: "local-board@paperclip.test",
    emailVerified: true,
    createdAt: new Date(),
    updatedAt: new Date(),
  }).onConflictDoNothing();
  await fixture.insert(companyMemberships).values({
    companyId: company.id,
    principalType: "user",
    principalId: "local-board",
    membershipRole: "owner",
    status: "active",
  }).onConflictDoNothing();
  return company;
}

async function seedAgentsAndTask(
  server: Awaited<ReturnType<typeof startMaintenanceServer>>,
  fixture: ReturnType<typeof createDb>,
  companyId: string,
) {
  const [assignee] = await fixture.insert(agents).values({
    companyId,
    name: ASSIGNEE_NAME,
    adapterType: "process",
    status: "idle",
    lifecycleState: "ready",
    adapterConfig: {
      command: process.execPath,
      args: ["-e", "console.log('rewake-assignee-ran')"],
      cwd: process.cwd(),
    },
    runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
  }).returning();
  const [commenter] = await fixture.insert(agents).values({
    companyId,
    name: "Rewake Commenter",
    adapterType: "process",
    status: "idle",
    lifecycleState: "ready",
    adapterConfig: {},
    runtimeConfig: { heartbeat: { enabled: false } },
  }).returning();
  const [task] = await fixture.insert(issues).values({
    companyId,
    title: "Comment during cooldown",
    status: "in_progress",
    assigneeAgentId: assignee!.id,
    responsibleUserId: "local-board",
    monitorNextCheckAt: new Date(Date.now() + 86_400_000),
  }).returning();
  const [commenterRun] = await fixture.insert(heartbeatRuns).values({
    companyId,
    agentId: commenter!.id,
    issueId: task!.id,
    status: "succeeded",
    runtimeMode: "legacy",
    invocationSource: "assignment",
    triggerDetail: "system",
    contextSnapshot: { issueId: task!.id },
    startedAt: new Date(Date.now() - 5_000),
    finishedAt: new Date(Date.now() - 4_000),
    responsibleUserId: "local-board",
  }).returning();
  const token = `pcp_${randomUUID()}`;
  await fixture.insert(agentApiKeys).values({
    companyId,
    agentId: commenter!.id,
    name: "Commenter key",
    responsibleUserId: "local-board",
    keyHash: createHash("sha256").update(token).digest("hex"),
    scopeConfig: { kind: "standard" },
  });
  return { assignee: assignee!, commenter: commenter!, task: task!, token, commenterRunId: commenterRun!.id };
}

async function seedNoProgressRuns(
  server: Awaited<ReturnType<typeof startMaintenanceServer>>,
  fixture: ReturnType<typeof createDb>,
  companyId: string,
  agentId: string,
  issueId: string,
) {
  const snapshot = await server.snapshot();
  const base = new Date(snapshot.now);
  // Leave 15 s of the real 120 s cooldown. Advancing the app clock by
  // more than 60 s would also expire a new lease stamped by PostgreSQL.
  const rows = [105_000, 115_000].map((offset, index) => ({
    companyId,
    agentId,
    issueId,
    status: "succeeded",
    runtimeMode: "legacy",
    invocationSource: "assignment",
    triggerDetail: "system",
    contextSnapshot: { issueId },
    startedAt: new Date(base.getTime() - offset - 1_000),
    finishedAt: new Date(base.getTime() - offset),
    responsibleUserId: "local-board",
    resultJson: { outcome: "completed", noProgress: index === 0 },
  }));
  await fixture.insert(heartbeatRuns).values(rows);
}

async function postAgentComment(
  server: Awaited<ReturnType<typeof startMaintenanceServer>>,
  token: string,
  runId: string,
  issueId: string,
  body = COMMENT_BODY,
  resume?: boolean,
) {
  return server.api<{ id: string }>("POST", `/issues/${issueId}/comments`, { body, resume }, {
    Authorization: `Bearer ${token}`,
    "X-Paperclip-Run-Id": runId,
  });
}

async function waitForWake(
  fixture: ReturnType<typeof createDb>,
  agentId: string,
  commentId: string,
) {
  return vi.waitFor(async () => {
    const rows = await fixture.select({
      id: agentWakeupRequests.id,
      status: agentWakeupRequests.status,
      reason: agentWakeupRequests.reason,
      payload: agentWakeupRequests.payload,
    }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}::text like ${`%${commentId}%`}`));
    expect(rows.length).toBeGreaterThan(0);
    return rows[0]!;
  }, { timeout: 5_000 });
}

async function waitForDisposition(fixture: ReturnType<typeof createDb>, wakeId: string) {
  return vi.waitFor(async () => {
    const [receipt] = await fixture.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(receipt.status).not.toBe("deferred_issue_execution");
    return receipt;
  }, { timeout: 15_000 });
}

function wakeCommentIdsOf(contextSnapshot: unknown): string[] {
  if (!contextSnapshot || typeof contextSnapshot !== "object" || Array.isArray(contextSnapshot)) return [];
  const context = contextSnapshot as Record<string, unknown>;
  const nested = context._paperclipWakeContext;
  if (Array.isArray(context.wakeCommentIds)) return context.wakeCommentIds.filter((id): id is string => typeof id === "string");
  if (nested && typeof nested === "object" && !Array.isArray(nested)) {
    const nestedIds = (nested as Record<string, unknown>).wakeCommentIds;
    if (Array.isArray(nestedIds)) return nestedIds.filter((id): id is string => typeof id === "string");
  }
  return [];
}

async function runsCarryingComment(
  fixture: ReturnType<typeof createDb>,
  companyId: string,
  agentId: string,
  commentIds: string[],
) {
  const rows = await fixture.select({
    id: heartbeatRuns.id,
    status: heartbeatRuns.status,
    contextSnapshot: heartbeatRuns.contextSnapshot,
  }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
  return rows.filter((row) => {
    const wakeIds = wakeCommentIdsOf(row.contextSnapshot);
    return commentIds.some((id) => wakeIds.includes(id));
  });
}

async function reachDeadline(server: Awaited<ReturnType<typeof startMaintenanceServer>>, due: number) {
  let remaining = due - (await server.snapshot()).now;
  while (remaining > 0) remaining = due - (await server.advance(Math.min(remaining, 10_000))).now;
}

function cooldownEnd(wake: Awaited<ReturnType<typeof waitForWake>>) {
  const deadline = Date.parse((wake.payload!.heartbeatSkip as { nextAllowedAt: string }).nextAllowedAt);
  expect(Number.isFinite(deadline)).toBe(true);
  return deadline;
}

describeDatabase("issue comment rewake cooldown delivery", () => {
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    await prepareMaintenanceRuntime();
  }, 180_000);
  afterAll(() => { home?.cleanup(); vi.unstubAllEnvs(); });

  rewakeTest("delivers an agent comment skipped by the rewake cooldown exactly once after the cooldown ends", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);

      const comment = await postAgentComment(server, token, commenterRunId, task.id);
      expect(comment.id).toBeTruthy();
      const wake = await waitForWake(fixture, assignee.id, comment.id);
      const nextAllowedAt = cooldownEnd(wake);
      await reachDeadline(server, nextAllowedAt - 2_000);
      expect(await runsCarryingComment(fixture, company.id, assignee.id, [comment.id])).toHaveLength(0);

      await reachDeadline(server, nextAllowedAt);
      await server.realtime();
      await vi.waitFor(async () => {
        const runs = await runsCarryingComment(fixture, company.id, assignee.id, [comment.id]);
        expect(runs[0]?.status).toBe("succeeded");
      }, { timeout: 15_000 });
      await server.freeze();
      for (let step = 0; step < 60; step += 1) await server.advance(1_000);
      const runs = await runsCarryingComment(fixture, company.id, assignee.id, [comment.id]);
      expect(runs).toHaveLength(1);
      expect(wakeCommentIdsOf(runs[0]!.contextSnapshot)).toContain(comment.id);
    } finally {
      await fixture.$client.end({ timeout: 5 }).catch(() => undefined);
      await server.stop();
    }
  }, 240_000);

  rewakeTest("delivers two throttled agent comments together in one run once the cooldown ends", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);

      const first = await postAgentComment(server, token, commenterRunId, task.id, "First comment while cooled.");
      const second = await postAgentComment(server, token, commenterRunId, task.id, "Second comment while cooled.");
      const firstWake = await waitForWake(fixture, assignee.id, first.id);
      const secondWake = await waitForWake(fixture, assignee.id, second.id);
      expect(cooldownEnd(firstWake)).toBe(cooldownEnd(secondWake));
      await reachDeadline(server, cooldownEnd(firstWake));
      await server.realtime();
      await vi.waitFor(async () => {
        const runs = await runsCarryingComment(fixture, company.id, assignee.id, [first.id, second.id]);
        expect(runs[0]?.status).toBe("succeeded");
      }, { timeout: 15_000 });
      await server.freeze();
      for (let step = 0; step < 60; step += 1) await server.advance(1_000);
      const runs = await runsCarryingComment(fixture, company.id, assignee.id, [first.id, second.id]);
      expect(runs).toHaveLength(1);
      const wakeIds = wakeCommentIdsOf(runs[0]!.contextSnapshot);
      expect(wakeIds).toEqual([first.id, second.id]);
    } finally {
      await fixture.$client.end({ timeout: 5 }).catch(() => undefined);
      await server.stop();
    }
  }, 240_000);

  rewakeTest("does not throttle an agent comment while the assignee has an active run", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);
      const [activeRun] = await fixture.insert(heartbeatRuns).values({
        companyId: company.id,
        agentId: assignee.id,
        issueId: task.id,
        status: "running",
        runtimeMode: "legacy",
        invocationSource: "assignment",
        triggerDetail: "system",
        contextSnapshot: { issueId: task.id },
        startedAt: new Date(),
        responsibleUserId: "local-board",
      }).returning();
      await fixture.update(issues).set({
        executionRunId: activeRun!.id,
        executionAgentNameKey: ASSIGNEE_NAME.toLowerCase(),
        executionLockedAt: new Date(),
      }).where(eq(issues.id, task.id));

      const comment = await postAgentComment(server, token, commenterRunId, task.id);
      const wake = await waitForWake(fixture, assignee.id, comment.id);
      expect(wake).not.toBeNull();
      expect(wake!.reason).not.toBe("issue_rewake_throttled");
      expect(wake!.status).not.toBe("skipped");
      expect(await runsCarryingComment(fixture, company.id, assignee.id, [comment.id])).toHaveLength(0);
    } finally {
      await fixture.$client.end({ timeout: 5 }).catch(() => undefined);
      await server.stop();
    }
  }, 240_000);

  rewakeTest("keeps a no-input request skipped and admits a person's later message without waiting", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);
      const key = randomUUID();
      await server.api("POST", `/agents/${assignee.id}/wakeup`, {
        source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
        idempotencyKey: key, payload: { issueId: task.id },
      });
      const [empty] = await fixture.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, key));
      expect(empty).toMatchObject({ reason: "issue_rewake_throttled", status: "skipped", runId: null });
      const held = await postAgentComment(server, token, commenterRunId, task.id);
      const receipt = await waitForWake(fixture, assignee.id, held.id);
      const due = cooldownEnd(receipt);
      const person = await server.api<{ id: string }>("POST", `/issues/${task.id}/comments`, { body: "Please reply now." });
      await server.realtime();
      const ids = [held.id, person.id];
      const carrying = () => runsCarryingComment(fixture, company.id, assignee.id, ids);
      const started = await vi.waitFor(async () => {
        const runs = await carrying();
        expect(runs).toHaveLength(1);
        expect(wakeCommentIdsOf(runs[0].contextSnapshot)).toEqual(ids);
        return runs[0].id;
      }, { timeout: 5_000 });
      expect((await server.freeze()).now).toBeLessThan(due);
      await reachDeadline(server, due);
      await server.realtime();
      await vi.waitFor(async () => expect(await carrying()).toMatchObject([{ id: started, status: "succeeded" }]), { timeout: 15_000 });
      expect(await waitForDisposition(fixture, receipt.id)).toEqual({ status: "coalesced", runId: started });
    } finally {
      await fixture.$client.end({ timeout: 5 });
      await server.stop();
    }
  }, 240_000);

  rewakeTest("retires a throttled resume for the idle former assignee when the new owner releases", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    const gate = join(home.home, randomUUID());
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);
      const comment = await postAgentComment(server, token, commenterRunId, task.id, COMMENT_BODY, true);
      const wake = await waitForWake(fixture, assignee.id, comment.id);
      expect(wake).toMatchObject({ status: "deferred_issue_execution", payload: { _paperclipWakeContext: { resumeIntent: true } } });
      const due = cooldownEnd(wake);
      const [owner] = await fixture.insert(agents).values({ companyId: company.id, name: "New owner", status: "idle",
        lifecycleState: "ready", adapterType: "process", runtimeConfig: { heartbeat: { wakeOnDemand: true } },
        adapterConfig: { command: process.execPath, cwd: home.home, timeoutSec: 60, args: ["-e", `
          const fs = require("node:fs");
          const gate = process.argv[1];
          const watch = fs.watch(".", () => { if (fs.existsSync(gate)) watch.close(); });
          fs.writeFileSync(gate + ".started", process.env.PAPERCLIP_RUN_ID);
          if (fs.existsSync(gate)) watch.close();
        `, gate] } }).returning();
      await server.api("PATCH", `/issues/${task.id}`, { assigneeAgentId: owner!.id });
      await server.realtime();
      const currentRunId = await vi.waitFor(async () => {
        const id = await readFile(`${gate}.started`, "utf8");
        expect(id).toBeTruthy();
        return id;
      }, { timeout: 15_000 });
      expect((await server.freeze()).now).toBeLessThan(due);
      await reachDeadline(server, due);
      const [current] = await fixture.select().from(issues).where(eq(issues.id, task.id));
      expect(current).toMatchObject({ assigneeAgentId: owner!.id, executionRunId: currentRunId });
      await writeFile(gate, "finish");
      await server.realtime();
      expect(await waitForDisposition(fixture, wake.id)).toEqual({ status: "cancelled", runId: null });
      expect(await runsCarryingComment(fixture, company.id, assignee.id, [comment.id])).toEqual([]);
    } finally {
      await writeFile(gate, "finish");
      await fixture.$client.end({ timeout: 5 });
      await server.stop();
    }
  }, 240_000);

  for (const closer of ["user", "agent"] as const) {
    rewakeTest(`checks who marked the task Done during a throttled resume: ${closer}`, async ({ databaseUrl }) => {
      const server = await startMaintenanceServer(databaseUrl, { clock: true });
      const fixture = createDb(databaseUrl, { maxConnections: 2 });
      try {
        await settleClock(server);
        const company = await seedCompany(server, fixture);
        const { assignee, task, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
        // Idle, person-created task: the commenter can edit it but isn't a watcher.
        await fixture.update(issues).set({ status: "todo", createdByUserId: "local-board" }).where(eq(issues.id, task.id));
        await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);
        const comment = await postAgentComment(server, token, commenterRunId, task.id, COMMENT_BODY, true);
        const wake = await waitForWake(fixture, assignee.id, comment.id);
        expect(wake).toMatchObject({ status: "deferred_issue_execution", payload: { _paperclipWakeContext: { resumeIntent: true } } });
        const due = cooldownEnd(wake);
        await server.api("PATCH", `/issues/${task.id}`, { status: "done" }, closer === "agent" ? {
          Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": commenterRunId,
        } : undefined);
        const [close] = await fixture.select({ actor: activityLog.actorType }).from(activityLog).where(and(
          eq(activityLog.companyId, company.id), eq(activityLog.entityId, task.id), eq(activityLog.action, "issue.updated"),
          sql`(${activityLog.details}->>'status' = 'done' OR ${activityLog.details}->>'toStatus' = 'done')`));
        expect(close.actor).toBe(closer);
        await reachDeadline(server, due);
        await server.realtime();
        const receipt = await waitForDisposition(fixture, wake.id);
        const [current] = await fixture.select().from(issues).where(eq(issues.id, task.id));
        if (closer === "agent") {
          expect(current.status).not.toBe("done");
          await vi.waitFor(async () => {
            expect(await runsCarryingComment(fixture, company.id, assignee.id, [comment.id]))
              .toMatchObject([{ id: receipt.runId, status: "succeeded" }]);
          }, { timeout: 15_000 });
        } else {
          expect(current.status).toBe("done");
          expect(await runsCarryingComment(fixture, company.id, assignee.id, [comment.id])).toEqual([]);
          expect(receipt).toEqual({ status: "cancelled", runId: null });
        }
      } finally {
        await fixture.$client.end({ timeout: 5 });
        await server.stop();
      }
    }, 240_000);
  }

  rewakeTest("keeps an earlier resume when the same agent adds a plain comment before expiry", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
      await fixture.update(issues).set({ status: "todo", createdByUserId: "local-board" }).where(eq(issues.id, task.id));
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);
      const first = await postAgentComment(server, token, commenterRunId, task.id, COMMENT_BODY, true);
      const saved = await waitForWake(fixture, assignee.id, first.id);
      const next = await postAgentComment(server, token, commenterRunId, task.id, "The second result is ready too.");
      const combined = await waitForWake(fixture, assignee.id, next.id);
      const ids = [first.id, next.id];
      expect(combined.id).toBe(saved.id);
      expect(wakeCommentIdsOf(combined.payload)).toEqual(ids);
      expect.soft(combined.payload?._paperclipWakeContext).toMatchObject({ resumeIntent: true, followUpRequested: true });
      await server.api("PATCH", `/issues/${task.id}`, { status: "done" }, {
        Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": commenterRunId,
      });
      await reachDeadline(server, cooldownEnd(combined));
      await server.realtime();
      const receipt = await waitForDisposition(fixture, saved.id);
      expect(receipt.runId).not.toBeNull();
      await vi.waitFor(async () => {
        const runs = await runsCarryingComment(fixture, company.id, assignee.id, ids);
        expect(runs).toMatchObject([{ id: receipt.runId, status: "succeeded" }]);
        expect(wakeCommentIdsOf(runs[0].contextSnapshot)).toEqual(ids);
      }, { timeout: 15_000 });
    } finally {
      await fixture.$client.end({ timeout: 5 });
      await server.stop();
    }
  }, 240_000);

  rewakeTest("does not take an earlier agent close for a person's new Done while logging it", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task, commenter, token, commenterRunId } = await seedAgentsAndTask(server, fixture, company.id);
      // A reopened task whose earlier Done was the agent's, before the two quiet runs.
      const now = (await server.snapshot()).now;
      await fixture.update(issues).set({ status: "todo", createdByUserId: "local-board", createdAt: new Date(now - 600_000) })
        .where(eq(issues.id, task.id));
      await fixture.insert(activityLog).values([
        { companyId: company.id, actorType: "agent", actorId: commenter.id, agentId: commenter.id, entityType: "issue",
          entityId: task.id, action: "issue.updated", details: { status: "done" }, createdAt: new Date(now - 400_000) },
        { companyId: company.id, actorType: "user", actorId: "local-board", entityType: "issue",
          entityId: task.id, action: "issue.updated", details: { status: "todo", reopened: true }, createdAt: new Date(now - 300_000) },
      ]);
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);
      const comment = await postAgentComment(server, token, commenterRunId, task.id, COMMENT_BODY, true);
      const wake = await waitForWake(fixture, assignee.id, comment.id);
      const due = cooldownEnd(wake);
      await fixture.execute(sql`create function hold_done_activity() returns trigger language plpgsql as $$begin
        perform pg_advisory_xact_lock(452198); return new; end$$`);
      await fixture.execute(sql`create trigger hold_done_activity before insert on activity_log for each row
        when (new.action = 'issue.updated' and new.actor_type = 'user' and new.details->>'status' = 'done')
        execute function hold_done_activity()`);
      let close: Promise<unknown> | undefined;
      try {
        await fixture.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(452198)`);
          close = server.api("PATCH", `/issues/${task.id}`, { status: "done" });
          await vi.waitFor(async () => {
            const waiting = await tx.execute(sql`select 1 from pg_locks where locktype = 'advisory'
              and objid = 452198 and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`);
            expect(waiting).toHaveLength(1);
          }, { timeout: 5_000 });
          const [visible] = await tx.select({ status: issues.status }).from(issues).where(eq(issues.id, task.id));
          expect.soft(visible.status).toBe("todo");
          if (visible.status === "done") {
            await server.freeze();
            await reachDeadline(server, due);
            await server.realtime();
            expect.soft(await waitForDisposition(fixture, wake.id)).toEqual({ status: "cancelled", runId: null });
          }
        });
      } finally {
        await close;
      }
      await reachDeadline(server, due);
      await server.realtime();
      expect(await waitForDisposition(fixture, wake.id)).toEqual({ status: "cancelled", runId: null });
      const [closed] = await fixture.select({ status: issues.status }).from(issues).where(eq(issues.id, task.id));
      expect(closed.status).toBe("done");
      expect(await runsCarryingComment(fixture, company.id, assignee.id, [comment.id])).toEqual([]);
    } finally {
      await fixture.$client.end({ timeout: 5 });
      await server.stop();
    }
  }, 240_000);

  rewakeTest("never throttles a person's comment", async ({ databaseUrl }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await seedCompany(server, fixture);
      const { assignee, task } = await seedAgentsAndTask(server, fixture, company.id);
      await seedNoProgressRuns(server, fixture, company.id, assignee.id, task.id);

      const comment = await server.api<{ id: string }>("POST", `/issues/${task.id}/comments`, {
        body: "A person asked for this.",
      });
      expect(comment.id).toBeTruthy();
      await server.realtime();
      await vi.waitFor(async () => expect(await runsCarryingComment(fixture, company.id, assignee.id, [comment.id]))
        .toHaveLength(1), { timeout: 5_000 });
      await server.freeze();
      const wake = await waitForWake(fixture, assignee.id, comment.id);
      expect(wake?.reason).not.toBe("issue_rewake_throttled");
      expect(wake?.status).not.toBe("skipped");
    } finally {
      await fixture.$client.end({ timeout: 5 }).catch(() => undefined);
      await server.stop();
    }
  }, 240_000);
});
