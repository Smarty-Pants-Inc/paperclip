// Fork: somebody changes an agent's settings while its start is being prepared. The server prepares the same start again.
// If every place is taken just then, the start waits in line for as long as it takes, and then does its work.
// Real queue, sweeps and PostgreSQL; only the agent's program is a stand-in.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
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

  it("the start waits in line past the old deadline, then works with the new settings and the same message", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID(), userId = `user-${companyId}`;
    const settings = (region: string) => ({ model: "agent-model", env: { REGION: region } });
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

    // While the start is being prepared, somebody changes a setting, and the agent's only place goes to its other task.
    const busyRunId = randomUUID();
    moment.next = async () => {
      await db.update(agents).set({ adapterConfig: settings("south"), updatedAt: new Date() }).where(eq(agents.id, agentId));
      await db.insert(heartbeatRuns).values({ id: busyRunId, companyId, agentId, issueId: other!.id, status: "running", startedAt: new Date(),
        contextSnapshot: { issueId: other!.id } });
    };
    const woken = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId, commentId: message!.id }, contextSnapshot: { issueId, wakeCommentId: message!.id } });
    const run = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, woken!.id)))[0]!;
    await heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await run()).resultJson?.configurationSupersession, { timeout: 30_000 }).toMatchObject({ attempt: 1, state: "ready" });
    expect(launches, "nothing was launched with the old settings").toEqual([]);
    expect((await run()).status).toBe("queued");

    // More than 60 seconds later the place is still taken. The server's regular look for abandoned runs passes by.
    await reconcileAbandonedExecutionControl(db, new Date(Date.now() + 61_000));
    expect(await run(), "a start that waits in line isn't abandoned").toMatchObject({ status: "queued", errorCode: null });

    // The other task is done. Now this start gets its turn.
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, other!.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busyRunId));
    await heartbeat.resumeQueuedRuns();
    await expect.poll(async () => { await heartbeat.drainActiveRunExecutions(); return (await run()).status; }, { timeout: 30_000 }).toBe("succeeded");
    expect(launches.map(input => [input.runId, input.config.env, input.context.wakeCommentId])).toEqual([
      [woken!.id, expect.objectContaining({ REGION: "south" }), message!.id]]);
  }, 120_000);
});
