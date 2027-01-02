// Fork: somebody changes an agent's settings while its start is being prepared. The server prepares the same start again.
// If every place is taken just then, the start waits in line for as long as it takes, and then does its work.
// Real queue, sweeps and PostgreSQL; only the agent's program is a stand-in.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq, ne } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentRoutes } from "../../routes/agents.js";
import { completingBackend } from "../../__tests__/helpers/completing-native-backend.js";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart-fixture.js";
import { closeIdleWarmNativeSessionsForRestart } from "../native-runtime/native-session-executor.js";
import { instanceSettingsService } from "../instance-settings.js";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, projects } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../../adapters/index.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { heartbeatService } from "../heartbeat.js";

// The moment in which somebody else's change lands: every start passes here after it has read its settings and before its last look at them.
const moment = vi.hoisted(() => ({ next: null as null | (() => Promise<void>) }));
vi.mock("../budget-reservations.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../budget-reservations.js")>();
  return { ...actual, reserveRunBudget: async (...args: Parameters<typeof actual.reserveRunBudget>) => {
    const reservation = await actual.reserveRunBudget(...args);
    const change = moment.next;
    moment.next = null;
    await change?.();
    return reservation;
  } };
});

// A parked start clears away what it had prepared. That can take a while, and a person can press Stop meanwhile.
const clearing = vi.hoisted(() => ({ wait: null as null | Promise<void> }));
vi.mock("../run-scratch.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../run-scratch.js")>();
  return { ...actual, cleanupHeartbeatRunScratch: async (...args: Parameters<typeof actual.cleanupHeartbeatRunScratch>) => {
    await clearing.wait;
    return actual.cleanupHeartbeatRunScratch(...args);
  } };
});

describe.skipIf(!recoveryPostgresSupport.supported)("an agent's settings change while its start is being prepared", () => {
  const adapterType = "codex_local", oldHome = process.env.PAPERCLIP_HOME;
  const launches: AdapterExecutionContext[] = [];
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>, db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>, home: string;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("changed-settings-wait-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-changed-settings-"));
    process.env.PAPERCLIP_HOME = home;
    heartbeat = heartbeatService(db);
    registerServerAdapter({ type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        launches.push(input);
        await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, String(input.context.issueId)));
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }) });
  }, 60_000);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  const settings = (region: string) => ({ model: "agent-model", env: { REGION: region } });
  /** May's agent has one place and two tasks. She has written on the first. */
  async function scene() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID(), userId = `user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "May", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `C${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Ledger" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Clerk", adapterType, status: "idle", adapterConfig: settings("north"),
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values([1, 2].map(issueNumber => ({ id: issueNumber === 1 ? issueId : randomUUID(), companyId, projectId, title: `Check month ${issueNumber}`,
      status: "todo" as const, assigneeAgentId: agentId, responsibleUserId: userId, issueNumber })));
    const [other] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), ne(issues.id, issueId)));
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Please check May." }).returning();
    const wake = (commentId: string) => heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId, commentId }, contextSnapshot: { issueId, wakeCommentId: commentId } });
    const read = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
    return { companyId, agentId, issueId, userId, other: other!, message: message!, wake, read };
  }

  it("the start waits in line past the old deadline, then works with the new settings and the same message", async () => {
    launches.length = 0;
    const { companyId, agentId, other, message, wake, read } = await scene();

    // While the start is being prepared, somebody changes a setting, and the agent's only place goes to its other task.
    const busyRunId = randomUUID();
    moment.next = async () => {
      await db.update(agents).set({ adapterConfig: settings("south"), updatedAt: new Date() }).where(eq(agents.id, agentId));
      await db.insert(heartbeatRuns).values({ id: busyRunId, companyId, agentId, issueId: other.id, status: "running", startedAt: new Date(),
        contextSnapshot: { issueId: other.id } });
    };
    const woken = await wake(message.id), run = () => read(woken!.id);
    await heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await run()).resultJson?.configurationSupersession, { timeout: 30_000 }).toMatchObject({ attempt: 1, state: "ready" });
    expect(launches, "nothing was launched with the old settings").toEqual([]);
    expect((await run()).status).toBe("queued");

    // More than 60 seconds later the place is still taken. The server's regular look for abandoned runs passes by.
    await reconcileAbandonedExecutionControl(db, new Date(Date.now() + 61_000));
    expect(await run(), "a start that waits in line isn't abandoned").toMatchObject({ status: "queued", errorCode: null });

    // The other task is done. Now this start gets its turn.
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, other.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busyRunId));
    await heartbeat.resumeQueuedRuns();
    await expect.poll(async () => { await heartbeat.drainActiveRunExecutions(); return (await run()).status; }, { timeout: 30_000 }).toBe("succeeded");
    expect(launches.map(input => [input.runId, input.config.env, input.context.wakeCommentId])).toEqual([
      [woken!.id, expect.objectContaining({ REGION: "south" }), message.id]]);
  }, 120_000);
});

describe.skipIf(!recoveryPostgresSupport.supported)("a person stops a start whose settings changed, while it clears away what it had prepared", () => {
  const fixture = nativeRestartFixture({});
  it("the start ends and never works", async () => {
    const { companyId, agentId } = fixture.current, userId = randomUUID();
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 8 });
    const worked: string[] = [], completing = completingBackend(db, { finishesTask: true });
    type Factory = NonNullable<NonNullable<Parameters<typeof heartbeatService>[1]>["nativeSessionBackendFactory"]>;
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: ((execution, context) => {
      worked.push(execution.binding.runId);
      return completing(execution, context);
    }) as Factory });
    const settings = (region: string) => ({ provider: "codex", env: { REGION: { type: "plain", value: region } } });
    await db.insert(authUsers).values({ id: userId, name: "May", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(agents).set({ status: "idle", adapterConfig: settings("north"), runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } }).where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const [task] = await db.insert(issues).values({ companyId, title: "Check May", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    const say = async (body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: task!.id, authorType: "user", authorUserId: userId, body }).returning();
      return heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
        manualUserWake: true, payload: { issueId: task!.id, commentId: comment!.id },
        contextSnapshot: { issueId: task!.id, taskKey: task!.id, wakeCommentId: comment!.id, wakeReason: "issue_commented" } });
    };
    const read = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
    let cleared!: () => void;
    try {
      clearing.wait = new Promise(resolve => { cleared = resolve; });
      moment.next = async () => { await db.update(agents).set({ adapterConfig: settings("south"), updatedAt: new Date() }).where(eq(agents.id, agentId)); };
      const stopped = (await say("Please check May."))!;
      await expect.poll(async () => (await read(stopped.id)).status, { timeout: 30_000 }).toBe("scheduled_retry");
      const app = express().use(express.json(), (req, _res, next) => {
        Object.assign(req, { actor: { type: "board", source: "local_implicit", userId, isInstanceAdmin: true, companyIds: [companyId] } });
        next();
      });
      app.use("/api", agentRoutes(db));
      await request(app).post(`/api/heartbeat-runs/${stopped.id}/cancel`).send({});
      clearing.wait = null;
      cleared();
      await heartbeat.drainActiveRunExecutions();

      // The server's regular looks, once the 60 seconds are over.
      await expect.poll(async () => {
        await reconcileAbandonedExecutionControl(db, new Date(Date.now() + 61_000));
        await heartbeat.reapOrphanedRuns();
        return (await read(stopped.id)).status;
      }, { timeout: 20_000, message: "the stopped start doesn't stay parked" }).not.toBe("scheduled_retry");
      expect(worked, "and it never works").toEqual([]);
    } finally {
      clearing.wait = null;
      cleared?.();
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }, 180_000);
});
