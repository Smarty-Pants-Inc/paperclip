// test-budget:allow-standalone-db: the deferred-receipt work's own pass over every waiting receipt of the database,
// so this case has a database of its own; it needs a person's session (the switch) and real agent credentials.
//
// Fork suite: the deferred-receipt order (a scheduling order, not authority). A press of P's main agent for P and P's
// own press wait on one queue behind the builder's pause; when the hold clears, the server's deferred-receipt work
// (registerDeferredReceiptWork, the same registration the server makes at start) resumes P's own press first and SP's
// with the ordinary priority. Black box through the real app over HTTP, the real work registration and a real process
// agent, with made-up people.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRuns,
  issues,
  principalPermissionGrants,
  userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { grantsForHumanRole } from "../services/company-member-roles.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("the deferred-receipt order of a person's own press and his main agent's press (fork)", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 120_000);
  afterAll(async () => {
    await server?.close();
    vi.unstubAllEnvs();
  });

  async function call(method: string, path: string, headers: Record<string, string>, body?: unknown) {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { "Content-Type": "application/json",
      Origin: server.apiUrl, ...headers }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const text = await response.text();
    return { status: response.status, body: text ? JSON.parse(text) as Record<string, unknown> : {} };
  }

  it("T17's deferred-receipt order: when the hold clears, P's own press is resumed first; SP's takes the ordinary priority", async () => {
    // Predicted from the code (deferred-receipt-work.ts, the operatorRetry priority): P's own press keeps priority 2;
    // SP's press for P has the ordinary priority 0, so after the builder's pause clears P's receipt is resumed and its run
    // made first, though SP's receipt sorts first by its id (the order among equal priorities). On the predecessor the
    // step fails at its set-up one step before any press: the switch request with `confirmMeaning` gets 400 there (it
    // has only the older page). A grant agent's press as P there is user-shaped and takes priority 2 like P's own.
    const { db } = server;
    const P = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: P, name: "Pat Example", email: `${P}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    const person = { Cookie: await server.humanSession(P) };
    // One try of the set-up, in a fresh company that P owns. P's receipt id is random, so 12 of SP's presses leave none
    // sorting before it 1 time in 13; such a try is given up (below) and the set-up starts again in another fresh company.
    const setUp = async () => {
      const companyId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "OT", issuePrefix: `D${companyId.replaceAll("-", "").slice(0, 8)}` });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: P, status: "active",
        membershipRole: "owner", updatedAt: new Date() });
      await db.insert(principalPermissionGrants).values(grantsForHumanRole("owner").map(grant => ({ companyId,
        principalType: "user", principalId: P, permissionKey: grant.permissionKey, scope: grant.scope })));
      const agent = async (name: string, script: string) => {
        const [row] = await db.insert(agents).values({ companyId, name, role: "general", status: "idle", adapterType: "process",
          adapterConfig: { command: process.execPath, args: ["-e", script], cwd: process.cwd() },
          runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
        await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: row!.id, status: "active",
          membershipRole: "member", updatedAt: new Date() });
        return row!.id;
      };
      const SP = await agent("Pat's agent", "console.log('row31-retry-proof')");
      const B = await agent("Builder", "setTimeout(() => console.log('row31-retry-proof'), 4000)"); // test-budget:allow-sleep: the builder's own process, not a wait of the test
      await db.insert(userCompanyPreferences).values({ companyId, userId: P, primaryAgentId: SP, primaryAgentInitialized: true });
      const switched = await call("PUT", `/companies/${companyId}/primary-agent/me/answers`, person,
        { enabled: true, confirmMeaning: "acts_with_my_authority" });
      expect(switched.status, JSON.stringify(switched.body)).toBe(200);
      const [own] = await db.insert(issues).values({ companyId, title: "Watch the build", status: "in_progress",
        assigneeAgentId: SP, responsibleUserId: P }).returning();
      const [spRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: SP, status: "running", invocationSource: "automation",
        triggerDetail: "system", responsibleUserId: P, issueId: own!.id, startedAt: new Date(),
        contextSnapshot: { issueId: own!.id, wakeReason: "issue_monitor_due" } }).returning();
      const sp = { Authorization: `Bearer ${createLocalAgentJwt(SP, companyId, "process", spRun!.id, P)}` };
      const stoppedTask = async () => {
        const [task] = await db.insert(issues).values({ companyId, title: "Build the page", status: "in_progress",
          assigneeAgentId: B, responsibleUserId: P }).returning();
        const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: B, issueId: task!.id, status: "failed",
          finishedAt: new Date(), responsibleUserId: P, invocationSource: "assignment", contextSnapshot: { issueId: task!.id },
          resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
        return { issueId: task!.id, runId: run!.id };
      };
      const receiptOf = async (issueId: string) => (await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "task_retry"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.idempotencyKey} like 'task-retry:%'`)))[0]!;

      // The hold: the board's own Pause of the builder, settled before any press (its own stop cancels queued work).
      expect((await call("POST", `/agents/${B}/pause`, person, {})).status).toBeLessThan(300);
      let settled = false;
      for (let step = 0; step < 300 && !settled; step++) {
        const [builder] = await db.select({ state: agents.lifecycleState }).from(agents).where(eq(agents.id, B));
        settled = builder?.state !== "pausing";
        if (!settled) await delay(100);
      }
      expect(settled, "the builder's pause settled").toBe(true);
      // P's own press; then SP's presses on other tasks until one of SP's receipts sorts before P's by the work's own
      // order among equal priorities (the receipt id), so that without the priority SP's press would be resumed first.
      const pTask = await stoppedTask();
      const pPress = await call("POST", `/issues/${pTask.issueId}/retry`, person,
        { idempotencyKey: randomUUID(), observedRunId: pTask.runId });
      expect(pPress.status, JSON.stringify(pPress.body)).toBe(202);
      const pReceipt = await receiptOf(pTask.issueId);
      const spReceipts: Array<typeof pReceipt> = [];
      const sortsFirst = () => spReceipts.some(receipt => receipt.id.localeCompare(pReceipt.id) < 0);
      for (let attempt = 0; attempt < 12 && !sortsFirst(); attempt++) {
        const task = await stoppedTask();
        const pressed = await call("POST", `/issues/${task.issueId}/retry`, sp,
          { idempotencyKey: randomUUID(), observedRunId: task.runId });
        expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
        spReceipts.push(await receiptOf(task.issueId));
      }
      return { companyId, B, pReceipt, spReceipts, sortsFirst: sortsFirst() };
    };
    // A try given up leaves nothing a later step reads: the board archives its company, which cancels its held
    // receipts, so the deferred-receipt work below loads none of them. Five tries all fail 1 time in 13^5 (371,293).
    let tried = await setUp();
    for (let tries = 1; tries < 5 && !tried.sortsFirst; tries++) {
      const archived = await call("POST", `/companies/${tried.companyId}/archive`, person, {});
      expect(archived.status, JSON.stringify(archived.body)).toBe(200);
      const left = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, tried.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      expect(left, "a given-up try leaves no held receipt").toEqual([]);
      tried = await setUp();
    }
    const { companyId, B, pReceipt, spReceipts } = tried;
    expect(tried.sortsFirst, `one of SP's receipts sorts before P's: ${pReceipt.id} ${
      spReceipts.map(receipt => receipt.id).join(" ")}`).toBe(true);
    const waiting = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status,
      reason: sql<string | null>`${agentWakeupRequests.payload}#>>'{executionWait,reason}'`,
      presser: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,pressedBy,kind}'` }).from(agentWakeupRequests)
      .where(inArray(agentWakeupRequests.id, [pReceipt.id, ...spReceipts.map(receipt => receipt.id)]));
    expect(waiting.every(row => row.status === "deferred_issue_execution" && row.reason === "agent.not_invokable"),
      JSON.stringify(waiting)).toBe(true);
    // The board resumes the builder. The receipts have waited past the work's 30-second spacing for a held receipt
    // (their update time is set back 60 seconds, as if that time had passed), so one pass finds them all due.
    expect((await call("POST", `/agents/${B}/resume`, person, {})).status).toBeLessThan(300);
    await db.update(agentWakeupRequests).set({ updatedAt: sql`now() - interval '60 seconds'` })
      .where(inArray(agentWakeupRequests.id, [pReceipt.id, ...spReceipts.map(receipt => receipt.id)]));
    // The server's own deferred-receipt work, registered as the server registers it at start.
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true,
      onError: error => { errors.push(error); } });
    const work = heartbeatService(db).registerDeferredReceiptWork(coordinator, () => true);
    try {
      await work.ready;
      const receiptIds = [pReceipt.id, ...spReceipts.map(receipt => receipt.id)];
      let made: Array<{ id: string; receipt: string; createdAt: Date }> = [];
      for (let step = 0; step < 300 && made.length < receiptIds.length; step++) {
        made = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt,
          receipt: sql<string>`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'` }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, companyId),
            inArray(sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'`, receiptIds)))
          .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
        if (made.length < receiptIds.length) await delay(100);
      }
      expect(made.map(run => run.receipt).sort(), `every held press was resumed; errors: ${errors.length}`).toEqual([...receiptIds].sort());
      expect(made[0]!.receipt, "P's own press is resumed first").toBe(pReceipt.id);
      expect(made[0]!.createdAt.getTime()).toBeLessThan(made[1]!.createdAt.getTime());
    } finally {
      await work.stop();
      await coordinator.stop();
    }
  }, 240_000);
});
