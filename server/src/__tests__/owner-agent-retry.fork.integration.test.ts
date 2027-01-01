// test-budget:allow-standalone-db: a person's own main agent pressing Retry needs a real person's session (the switch),
// real agent credentials with their runs, and the Retry's dispatch through the real app.
//
// Fork suite: on a person P's current main agent, P's own switch lets that agent press Retry for P; a tasks:retry grant
// counts while its agent is nobody's main agent, and on P's own only if P saved it and never set the switch. Black box through the real app over HTTP on a real
// database, with made-up people: P and K (owners), SP and SK their main agents, SP2 P's later main agent, X a lead that
// is nobody's main agent, and B the builder whose run stopped on a task that answers to P. Each step's pass line is the
// route's real status and what it saved, read back.
import { randomUUID } from "node:crypto";
import { rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  authUsers,
  automaticRunBrakes,
  channelAccessMembers,
  channels,
  chatConversations,
  chatEndpoints,
  chatExternalPrincipals,
  chatIdentityLinks,
  companies,
  companyMemberships,
  completionContracts,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  instanceUserRoles,
  issueComments,
  issueQuestionResponseDeliveries,
  issueRecoveryActions,
  issueThreadInteractions,
  nativeRunFinalizations,
  personStopReceipts,
  principalPermissionGrants,
  projects,
  toolApplications,
  toolConnections,
  userCompanyPreferences,
  workspaceOperations,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createChatInboundAuthority } from "../services/chat-channels/inbound/authorization.js";
import { stopActiveConversationWork } from "../services/chat-channels/inbound/stop.js";
import { grantsForHumanRole } from "../services/company-member-roles.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recordAntigravitySwarmRequest, resolveAntigravitySwarmRun } from "../services/antigravity-swarm.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { FRESH_CONTINUATION_MAX_CONSECUTIVE } from "../services/fresh-continuation-fallback.js";
import { interruptionEligibility } from "../services/fresh-continuation-eligibility.js";
import { setCloudRuntimeConfigSnapshot } from "../services/cloud-runtime-config-snapshot.js";
import { isPersonOwnWakeSql } from "../services/person-own-wake.js";
import { consecutiveFreshContinuationCount, FRESH_CONTINUATION_SCHEMA } from "../services/recovery/continuation-ledger.js";
import { createAutomaticRunBrake } from "../services/recovery/automatic-run-brake.js";
import { agentQueuedRunLine } from "../services/heartbeat/queued-run-line.js";
import { issueService } from "../services/issues.js";
import { recordCardOwner } from "../services/owner-answer-record.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { explicitRetryAt } from "../services/saved-receipt-authority.js";
import { reconcileNativeFinalizations } from "../services/native-runtime/native-finalization-reconciler.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import {
  CONTROL_PLANE_CONFORMANCE_OPEN,
  CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../vendor/paperclip-runner/testing.js";

describe("a person's own main agent presses Retry for that person (fork)", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 120_000);
  afterAll(async () => {
    await server?.close();
    vi.unstubAllEnvs();
  });

  type Answer = { status: number; body: Record<string, unknown> };
  async function call(method: string, path: string, headers: Record<string, string>, body?: unknown): Promise<Answer> {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { "Content-Type": "application/json",
      Origin: server.apiUrl, ...headers }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const text = await response.text();
    return { status: response.status, body: text ? JSON.parse(text) as Record<string, unknown> : {} };
  }

  const people = new Map<string, string>();
  /** The org OT, every membership and binding written and read back. */
  async function world() {
    const { db } = server;
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "OT", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 8)}` });
    const person = async (name: string) => {
      // One person per name for the whole suite (a sign-in per person), a membership in each new company.
      const id = people.get(name) ?? `user-${randomUUID()}`;
      if (!people.has(name)) {
        await db.insert(authUsers).values({ id, name, email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
        people.set(name, id);
      }
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active",
        membershipRole: "owner", updatedAt: new Date() });
      // An owner's grants, as joining the company as an owner writes them.
      await db.insert(principalPermissionGrants).values(grantsForHumanRole("owner").map(grant => ({ companyId,
        principalType: "user", principalId: id, permissionKey: grant.permissionKey, scope: grant.scope })));
      return id;
    };
    const P = await person("Pat Example"), K = await person("Kim Example");
    const agent = async (name: string, script = "console.log('row31-retry-proof')") => {
      const [row] = await db.insert(agents).values({ companyId, name, role: "general", status: "idle", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e", script], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: row!.id, status: "active",
        membershipRole: "member", updatedAt: new Date() });
      return row!.id;
    };
    const SP = await agent("Pat's agent"), SK = await agent("Kim's agent"), SP2 = await agent("Pat's new agent");
    const X = await agent("Lead"), B = await agent("Builder", "setTimeout(() => console.log('row31-retry-proof'), 4000)"); // test-budget:allow-sleep: the builder's own process, not a wait of the test
    await db.insert(userCompanyPreferences).values([
      { companyId, userId: P, primaryAgentId: SP, primaryAgentInitialized: true },
      { companyId, userId: K, primaryAgentId: SK, primaryAgentInitialized: true },
    ]);
    // A run of `agentId` for `userId` that a monitor woke on its own task: the run an agent presses from.
    const pressingRun = async (agentId: string, userId: string, context: Record<string, unknown> = {}) => {
      const [own] = await db.insert(issues).values({ companyId, title: "Watch the build", status: "in_progress",
        assigneeAgentId: agentId, responsibleUserId: userId }).returning();
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "automation",
        triggerDetail: "system", responsibleUserId: userId, issueId: own!.id, startedAt: new Date(),
        contextSnapshot: { issueId: own!.id, wakeReason: "issue_monitor_due", ...context } }).returning();
      return run!.id;
    };
    return { companyId, P, K, SP, SK, SP2, X, B, pressingRun };
  }
  type World = Awaited<ReturnType<typeof world>>;

  /** A task assigned to the builder, answering to `owner` (its responsible member), with the builder's stopped run. */
  async function stoppedTask(w: World, owner: string | null = w.P, attempt: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const { db } = server;
    const agentId = attempt.agentId ?? w.B;
    const [task] = await db.insert(issues).values({ companyId: w.companyId, title: "Build the page", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: owner }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId, issueId: task!.id, status: "failed",
      finishedAt: new Date(), responsibleUserId: w.P, invocationSource: "assignment", contextSnapshot: { issueId: task!.id },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }, ...attempt }).returning();
    return { issueId: task!.id, runId: run!.id };
  }

  const asAgent = (w: World, agentId: string, runId: string, userId: string | null) =>
    ({ Authorization: `Bearer ${createLocalAgentJwt(agentId, w.companyId, "process", runId, userId)}` });
  const asPerson = async (userId: string) => ({ Cookie: await server.humanSession(userId) });
  const press = (headers: Record<string, string>, issueId: string, observedRunId: string | null, key = randomUUID(), extra = {}) =>
    call("POST", `/issues/${issueId}/retry`, headers, { idempotencyKey: key, observedRunId, ...extra });
  /** P's switch from the page with the wider label (it names the meaning it confirms), or from an older page. */
  const switchTo = async (w: World, userId: string, enabled: boolean, page: "new" | "old" = "new") => {
    const headers = await asPerson(userId);
    const path = `/companies/${w.companyId}/primary-agent/me/answers`;
    const answer = await call("PUT", path, headers, enabled && page === "new" ? { enabled, confirmMeaning: "acts_with_my_authority" } : { enabled });
    // A predecessor without the wider label has only the older page: the same person's own turn-on, so each step's set-up
    // is reachable on the predecessor too, and the step fails there on its own assertion.
    return answer.status === 400 && page === "new" ? call("PUT", path, headers, { enabled }) : answer;
  };
  const grant = async (w: World, userId: string, agentId: string, enabled = true) =>
    call("PATCH", `/agents/${agentId}/permission-grants`, await asPerson(userId), { permissionKey: "tasks:retry", enabled });

  const rows = async (w: World, issueId: string) => {
    const { db } = server;
    const activity = await db.select().from(activityLog).where(and(eq(activityLog.companyId, w.companyId),
      eq(activityLog.entityId, issueId))).orderBy(asc(activityLog.createdAt));
    const receipts = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.companyId),
      eq(agentWakeupRequests.reason, "task_retry"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))
      .orderBy(asc(agentWakeupRequests.requestedAt));
    return {
      counts: activity.filter(row => row.action === "issue.retry_requested_by_agent"),
      outcomes: activity.filter(row => row.action === "issue.retry_press_outcome"),
      requested: activity.filter(row => row.action === "issue.retry_requested"),
      receipts: receipts.filter(row => row.idempotencyKey?.startsWith("task-retry:")),
      dispatches: receipts.filter(row => row.idempotencyKey?.startsWith("task-retry-dispatch:")),
    };
  };
  const nothingWritten = async (w: World, issueId: string) => {
    const read = await rows(w, issueId);
    expect({ counts: read.counts.length, outcomes: read.outcomes.length, requested: read.requested.length,
      receipts: read.receipts.length }).toEqual({ counts: 0, outcomes: 0, requested: 0, receipts: 0 });
  };
  /** The run a receipt's dispatch started, once it is seen to start. */
  async function startedRun(w: World, receiptId: string) {
    for (let step = 0; step < 200; step++) {
      const [run] = await server.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
        sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${receiptId}`));
      if (run?.startedAt) return run;
      await delay(100);
    }
    return null;
  }
  const readBack = async (w: World) => {
    const { db } = server;
    return {
      bindings: await db.select({ userId: userCompanyPreferences.userId, agentId: userCompanyPreferences.primaryAgentId,
        on: userCompanyPreferences.primaryAgentAnswersEnabled }).from(userCompanyPreferences)
        .where(eq(userCompanyPreferences.companyId, w.companyId)).orderBy(asc(userCompanyPreferences.userId)),
      grants: await db.select({ agentId: principalPermissionGrants.principalId, by: principalPermissionGrants.grantedByUserId,
        key: principalPermissionGrants.permissionKey, scope: principalPermissionGrants.scope }).from(principalPermissionGrants)
        .where(and(eq(principalPermissionGrants.companyId, w.companyId), eq(principalPermissionGrants.principalType, "agent"))),
    };
  };

  it("T2 and T1: with no opt-in the main agent is refused and nothing is written; with P's switch on it presses for P", async () => {
    const w = await world();
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    expect((await readBack(w)).bindings).toEqual(expect.arrayContaining([
      { userId: w.P, agentId: w.SP, on: false }, { userId: w.K, agentId: w.SK, on: false }]));
    expect((await readBack(w)).grants).toEqual([]);

    // T2: the switch never set, no grant.
    const refused = await press(asAgent(w, w.SP, spRun, w.P), task.issueId, task.runId);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body).toMatchObject({ details: { code: "delegation_not_enabled" } });
    await nothingWritten(w, task.issueId);

    // T1: P turns the switch on, signed in. No grant exists.
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const accepted = await press(asAgent(w, w.SP, spRun, w.P), task.issueId, task.runId);
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(202);
    expect(accepted.body).toMatchObject({ accepted: true });
    const read = await rows(w, task.issueId);
    const presser = { kind: "agent", agentId: w.SP, runId: spRun, forUserId: w.P, basis: "switch" };
    expect(read.counts).toHaveLength(1);
    expect(read.counts[0]).toMatchObject({ actorType: "agent", actorId: w.SP,
      details: { forUserId: w.P, basis: "switch" } });
    expect(read.counts[0]!.details).not.toHaveProperty("grantedByUserId");
    expect(read.outcomes.map(row => row.details)).toEqual([expect.objectContaining({ outcome: "accepted", pressedBy: presser })]);
    expect(read.receipts).toHaveLength(1);
    expect(read.receipts[0]).toMatchObject({ requestedByActorType: "user", requestedByActorId: w.P,
      payload: { taskRetry: { actorId: w.P, pressedBy: presser } } });
    expect(read.requested).toHaveLength(1);
    expect(read.requested[0]).toMatchObject({ actorType: "agent", actorId: w.SP,
      details: { onBehalfOfUserId: w.P, pressedBy: presser } });
    // Started, read apart from accepted: the dispatch's run is seen to start, for P.
    const run = await startedRun(w, read.receipts[0]!.id);
    expect(run, "the Retry's run started").not.toBeNull();
    expect(run!.responsibleUserId).toBe(w.P);
    expect(run!.retryOfRunId).toBeNull();
    const [dispatch] = await server.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, run!.wakeupRequestId!));
    expect(dispatch).toMatchObject({ idempotencyKey: `task-retry-dispatch:${read.receipts[0]!.id}`, runId: run!.id,
      payload: expect.objectContaining({ taskRetryPressedBy: presser }) });
    expect(run!.contextSnapshot).toMatchObject({ taskRetryRequestId: read.receipts[0]!.id, taskRetryPressedBy: presser });
    // The run view says the agent pressed, for P.
    const view = await call("GET", `/issues/${task.issueId}/runs`, await asPerson(w.P));
    const shown = (view.body as unknown as Array<Record<string, unknown>>).find(item => item.runId === run!.id);
    expect(shown?.retriedBy).toEqual({ kind: "agent", agentName: "Pat's agent", personName: "Pat Example",
      summary: "Pat's agent pressed Retry on the failed run, for Pat Example. Paperclip did not retry it automatically." });
  }, 90_000);

  it("T1b and T4g: a grant he saved for his own main agent counts until he first sets the switch, then only the switch decides", async () => {
    const w = await world();
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    const pressOn = async (on: { issueId: string; runId: string }) => press(asAgent(w, w.SP, spRun, w.P), on.issueId, on.runId);
    // What P's own page reads: whether they ever set the switch, so it can show what a grant is still worth.
    const everSet = async () => (await call("GET", `/companies/${w.companyId}/primary-agent/me`, await asPerson(w.P))).body.answersEverSet;
    expect(await everSet()).toBeUndefined();
    // P saves tasks:retry on SP, signed in. The switch was never set.
    const saved = await grant(w, w.P, w.SP);
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);
    const before = (await readBack(w)).grants;
    expect(before).toEqual([{ agentId: w.SP, by: w.P, key: "tasks:retry", scope: null }]);
    const first = await stoppedTask(w);
    const served = await pressOn(first);
    expect(served.status, JSON.stringify(served.body)).toBe(202);
    const servedRows = await rows(w, first.issueId);
    expect(servedRows.counts[0]).toMatchObject({ actorId: w.SP, details: { forUserId: w.P, basis: "grant", grantedByUserId: w.P } });
    expect(servedRows.receipts[0]!.payload).toMatchObject({ taskRetry: { pressedBy: { kind: "agent", agentId: w.SP, basis: "grant",
      forUserId: w.P, grantId: expect.any(String) } } });
    expect(await startedRun(w, servedRows.receipts[0]!.id), "it starts").toBeTruthy();
    // The switch on: it decides, and the press names it.
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    expect(await everSet()).toBe(true);
    const second = await stoppedTask(w);
    expect((await pressOn(second)).status).toBe(202);
    expect((await rows(w, second.issueId)).counts[0]).toMatchObject({ details: { basis: "switch" } });
    // And off: the grant is still saved and no longer counts.
    expect((await switchTo(w, w.P, false)).status).toBe(200);
    expect(await everSet()).toBe(true);
    const refused = await pressOn(task);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body).toMatchObject({ details: { code: "delegation_not_enabled" } });
    await nothingWritten(w, task.issueId);
    expect((await readBack(w)).grants).toEqual(before);

    // T4g: the switch on, P's main agent becomes SP2; old SP, now nobody's main agent, presses by its grant.
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    await server.db.update(userCompanyPreferences).set({ primaryAgentId: w.SP2 })
      .where(and(eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    expect((await readBack(w)).bindings).toEqual(expect.arrayContaining([{ userId: w.P, agentId: w.SP2, on: true }]));
    const byGrant = await press(asAgent(w, w.SP, spRun, w.P), task.issueId, task.runId);
    expect(byGrant.status, JSON.stringify(byGrant.body)).toBe(202);
    const read = await rows(w, task.issueId);
    expect(read.counts[0]).toMatchObject({ actorId: w.SP, details: { forUserId: w.P, basis: "grant", grantedByUserId: w.P } });
    expect(read.receipts[0]!.payload).toMatchObject({ taskRetry: { pressedBy: { kind: "agent", agentId: w.SP, basis: "grant",
      forUserId: w.P, grantId: expect.any(String) } } });
  }, 90_000);

  it("T25: whose name a Retry's run works in when somebody else writes before it starts is the same for both presses", async () => {
    const { db } = server; const seen: Record<string, unknown> = {};
    for (const who of ["P's main agent", "P"]) {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, maxConcurrentRuns: 1 } } })
        .where(eq(agents.id, w.B));
      const busy = await w.pressingRun(w.B, w.P), task = await stoppedTask(w);
      const answer = await press(who === "P" ? await asPerson(w.P) : asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task.issueId, task.runId);
      expect(answer.status, JSON.stringify(answer.body)).toBe(202);
      const receipt = (await rows(w, task.issueId)).receipts[0]!.id;
      const until = async (done: (run: typeof heartbeatRuns.$inferSelect) => boolean) => {
        for (let step = 0; step < 300; step++) {
          const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
            sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${receipt}`));
          if (run && done(run)) return run;
          await delay(50);
        }
        throw new Error(`${who}: the Retry's run did not get there`);
      };
      // The dispatch has made the run, and it waits: the builder works on another task.
      expect(await until(run => run.status === "queued")).toMatchObject({ responsibleUserId: w.P });
      const said = await call("POST", `/issues/${task.issueId}/comments`, await asPerson(w.K), { body: "Please look at the footer too." });
      expect(said.status, JSON.stringify(said.body)).toBe(201);
      await until(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.length === 1);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy));
      await heartbeatService(db).resumeQueuedRuns();
      const ended = await until(run => !["queued", "running"].includes(run.status));
      const read = await rows(w, task.issueId);
      seen[who] = { status: ended.status, worksFor: ended.responsibleUserId === w.P ? "P" : ended.responsibleUserId === w.K ? "K" : "?", receiptFor: read.receipts[0]!.requestedByActorId === w.P };
      if (who !== "P") expect(read.counts[0]).toMatchObject({ actorId: w.SP, details: { forUserId: w.P, basis: "switch" } });
    }
    expect(seen["P's main agent"]).toEqual(seen.P);
    expect(seen.P).toMatchObject({ status: "succeeded", worksFor: expect.stringMatching(/^[PK]$/), receiptFor: true });
  }, 120_000);

  it("T25b: somebody else's message that is saved before the Retry's dispatch goes along, and the run works for its writer, for both presses", async () => {
    const { db } = server; const seen: Record<string, unknown> = {};
    for (const who of ["P's main agent", "P"]) for (const order of ["written before the press", "written after it"]) {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const task = await stoppedTask(w), byP = await asPerson(w.P);
      expect((await call("POST", `/agents/${w.B}/pause`, byP, {})).status).toBe(200);
      const saved = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.companyId),
        eq(agentWakeupRequests.requestedByActorId, w.K), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.issueId}`));
      const until = async <T>(read: () => Promise<T | undefined>, what: string) => {
        for (let step = 0; step < 600; step++) { const found = await read(); if (found) return found; await delay(50); }
        throw new Error(`${who}, ${order}: ${what}`);
      };
      const write = async () => {
        expect((await call("POST", `/issues/${task.issueId}/comments`, await asPerson(w.K), { body: "Please look at the footer too." })).status).toBe(201);
        await until(async () => (await saved())[0], "the message was not saved");
      };
      const pressIt = async () => {
        const answer = await press(who === "P" ? byP : asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task.issueId, task.runId);
        expect(answer.status, JSON.stringify(answer.body)).toBe(202);
      };
      // A pause that still settles cancels a Retry that waits (a known limit, older than this change), so wait until it has.
      await until(async () => (await db.select({ state: agents.lifecycleState }).from(agents).where(eq(agents.id, w.B)))[0]?.state === "paused" || undefined,
        "the builder's pause did not settle");
      if (order === "written before the press") { await write(); await pressIt(); } else { await pressIt(); await write(); }
      const receipt = (await rows(w, task.issueId)).receipts[0]!.id;
      expect((await call("POST", `/agents/${w.B}/resume`, byP, {})).status).toBe(200);
      // This test server starts no scheduler: the test makes the sweep's two calls once, as the sweep would.
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: w.companyId, requestId: receipt });
      const retryRun = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
        sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${receipt}`)))[0];
      await until(retryRun, "the Retry made no run");
      await heartbeatService(db).resumeQueuedRuns();
      const run = await until(async () => { const row = await retryRun(); return row && !["queued", "running"].includes(row.status) ? row : undefined; }, "the Retry's run did not end");
      seen[`${who}, ${order}`] = [run.status, run.responsibleUserId === w.K ? "K" : run.responsibleUserId === w.P ? "P" : run.responsibleUserId, (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.length ?? 0];
    }
    expect(seen).toEqual(Object.fromEntries(Object.keys(seen).map(key => [key, ["succeeded", "K", 1]])));
    expect(Object.keys(seen)).toHaveLength(4);
  }, 240_000);

  it("T1d: his first setting ends the grant on his own main agent, also when it is off and the switch was off already", async () => {
    const w = await world();
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    expect((await grant(w, w.P, w.SP)).status).toBe(200);
    const settings = async () => (await server.db.select({ details: activityLog.details }).from(activityLog).where(and(
      eq(activityLog.companyId, w.companyId), eq(activityLog.action, "primary_agent.answers_updated")))).map(row => row.details);
    // Another person's setting is not his.
    expect((await switchTo(w, w.K, false)).status).toBe(200);
    expect((await call("GET", `/companies/${w.companyId}/primary-agent/me`, await asPerson(w.P))).body).not.toHaveProperty("answersEverSet");
    const counted = await stoppedTask(w);
    expect((await press(asAgent(w, w.SP, spRun, w.P), counted.issueId, counted.runId)).status).toBe(202);
    expect((await switchTo(w, w.P, false)).body).toMatchObject({ answersEnabled: false, answersEverSet: true });
    expect((await switchTo(w, w.P, false)).status).toBe(200);
    expect(await settings(), "K's and P's first off, each once").toEqual([{ enabled: false }, { enabled: false }]);
    await refusedWith(w, asAgent(w, w.SP, spRun, w.P), task, "delegation_not_enabled");
    // Saving the grant again changes nothing: the switch decides from now on.
    expect((await grant(w, w.P, w.SP)).status).toBe(200);
    await refusedWith(w, asAgent(w, w.SP, spRun, w.P), task, "delegation_not_enabled");
  }, 90_000);

  it("T1e: a grant that anybody else saved for his main agent does not count, nor his own on an agent that is also another's", async () => {
    const w = await world();
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    // K, an instance admin, saves it for P's main agent.
    await server.db.insert(instanceUserRoles).values({ userId: w.K, role: "instance_admin" }).onConflictDoNothing();
    try {
      const byAdmin = await grant(w, w.K, w.SP);
      expect(byAdmin.status, JSON.stringify(byAdmin.body)).toBe(200);
    } finally {
      await server.db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, w.K));
    }
    expect((await readBack(w)).grants).toEqual([{ agentId: w.SP, by: w.K, key: "tasks:retry", scope: null }]);
    await refusedWith(w, asAgent(w, w.SP, spRun, w.P), task, "delegation_not_enabled");
    // P's own grant, while SP is K's main agent too.
    expect((await grant(w, w.P, w.SP)).status).toBe(200);
    await setMain(w, w.K, w.SP);
    await refusedWith(w, asAgent(w, w.SP, spRun, w.P), task, "delegation_not_enabled");
    await setMain(w, w.K, w.SK);
    const own = await press(asAgent(w, w.SP, spRun, w.P), task.issueId, task.runId);
    expect(own.status, JSON.stringify(own.body)).toBe(202);
  }, 90_000);

  it("T1f: a press by that grant that waits, or is on its way, ends when he sets the switch", async () => {
    // Waiting for the builder's pause.
    for (const [setting, expected] of [[null, "starts"], [true, "retry_delegation_ended"], [false, "retry_delegation_ended"]] as const) {
      const w = await world();
      expect((await grant(w, w.P, w.SP)).status).toBe(200);
      const task = await stoppedTask(w);
      const hold = await heldPress(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task);
      if (setting !== null) expect((await switchTo(w, w.P, setting)).status).toBe(200);
      expect((await hold.resume()).status).toBeLessThan(300);
      const outcome = await settled(w, hold.receipt.id);
      if (expected === "starts") expect(outcome.run?.startedAt, "nothing set: it starts by the grant").toBeTruthy();
      else expect(outcome, `set to ${setting}: declined, no run`).toEqual({ run: null, reason: expected });
    }
    // On its way: it passed the door, and he sets the switch before the server accepts it.
    const w = await world();
    expect((await grant(w, w.P, w.SP)).status).toBe(200);
    const task = await stoppedTask(w), headers = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    const { pending } = await server.db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, task.issueId)).for("update");
      const pending = press(headers, task.issueId, task.runId);
      await vi.waitFor(async () => expect((await rows(w, task.issueId)).counts).toHaveLength(1), 10_000);
      expect((await switchTo(w, w.P, false)).status).toBe(200);
      return { pending };
    });
    const answer = await pending;
    expect(answer.status, JSON.stringify(answer.body)).toBe(403);
    expect(answer.body).toMatchObject({ details: { code: "retry_grant_on_main_agent" } });
    expect((await rows(w, task.issueId)).receipts).toEqual([]);
  }, 240_000);

  it("T4: a replaced main agent loses the owner pass at once; the new one has it while P's switch is on", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const first = await stoppedTask(w), second = await stoppedTask(w), third = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P), sp2Run = await w.pressingRun(w.SP2, w.P);
    expect((await press(asAgent(w, w.SP, spRun, w.P), first.issueId, first.runId)).status).toBe(202);
    await server.db.update(userCompanyPreferences).set({ primaryAgentId: w.SP2 })
      .where(and(eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    expect((await readBack(w)).bindings).toEqual(expect.arrayContaining([{ userId: w.P, agentId: w.SP2, on: true }]));
    const old = await press(asAgent(w, w.SP, spRun, w.P), second.issueId, second.runId);
    expect(old.status, JSON.stringify(old.body)).toBe(403);
    await nothingWritten(w, second.issueId);
    const replaced = await press(asAgent(w, w.SP2, sp2Run, w.P), third.issueId, third.runId);
    expect(replaced.status, JSON.stringify(replaced.body)).toBe(202);
  }, 90_000);

  it("T6: a grant on an agent that is nobody's main agent counts, does nothing while it is someone's, and counts again after", async () => {
    const w = await world();
    const task = await stoppedTask(w), second = await stoppedTask(w), third = await stoppedTask(w);
    const xRun = await w.pressingRun(w.X, w.P);
    const saved = await grant(w, w.P, w.X);
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);
    const first = await press(asAgent(w, w.X, xRun, w.P), task.issueId, task.runId);
    expect(first.status, JSON.stringify(first.body)).toBe(202);
    expect((await rows(w, task.issueId)).counts[0]).toMatchObject({ actorId: w.X,
      details: { forUserId: w.P, basis: "grant", grantedByUserId: w.P } });
    // X becomes K's main agent; K's switch is off.
    await server.db.update(userCompanyPreferences).set({ primaryAgentId: w.X })
      .where(and(eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.K)));
    const whileMain = await press(asAgent(w, w.X, xRun, w.P), second.issueId, second.runId);
    expect(whileMain.status, JSON.stringify(whileMain.body)).toBe(403);
    await nothingWritten(w, second.issueId);
    await server.db.update(userCompanyPreferences).set({ primaryAgentId: w.SK })
      .where(and(eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.K)));
    const again = await press(asAgent(w, w.X, xRun, w.P), third.issueId, third.runId);
    expect(again.status, JSON.stringify(again.body)).toBe(202);
  }, 90_000);

  it("T8: pressed, accepted and started stay apart; the count is the committed count row", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    const sp = asAgent(w, w.SP, spRun, w.P);
    const key1 = randomUUID();
    const press1 = await press(sp, task.issueId, task.runId, key1);
    expect(press1.status, JSON.stringify(press1.body)).toBe(202);
    const receipt1 = (await rows(w, task.issueId)).receipts[0]!;
    const run1 = await startedRun(w, receipt1.id);
    expect(run1).not.toBeNull();
    // Press 2 names the stopped run, no longer the latest attempt: stale, counted, no receipt.
    const press2 = await press(sp, task.issueId, task.runId);
    expect(press2.status, JSON.stringify(press2.body)).toBe(200);
    expect(press2.body).toMatchObject({ accepted: false, stale: true });
    // Press 1's key again: the first answer, nothing written.
    const replay = await press(sp, task.issueId, task.runId, key1);
    expect(replay.status, JSON.stringify(replay.body)).toBe(202);
    expect(replay.body).toMatchObject({ replayed: true, outcome: "accepted", requestId: receipt1.id });
    // Press 3, a new key while press 1's run is still busy: joined, starts nothing of its own.
    const press3 = await press(sp, task.issueId, run1!.id);
    expect(press3.status, JSON.stringify(press3.body)).toBe(202);
    // Press 4: the cap.
    const press4 = await press(sp, task.issueId, run1!.id);
    expect(press4.status, JSON.stringify(press4.body)).toBe(429);
    expect(press4.body).toMatchObject({ details: { code: "agent_task_retry_cap_reached" } });
    const read = await rows(w, task.issueId);
    expect(read.counts).toHaveLength(3);
    expect(read.outcomes.map(row => (row.details as Record<string, unknown>).outcome)).toEqual(["accepted", "stale", "joined"]);
    expect(read.receipts).toHaveLength(2);
    const runs = await server.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
      eq(heartbeatRuns.issueId, task.issueId), sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' is not null`));
    expect(runs).toHaveLength(1);
    // The door refusal: a fresh task with P's switch off writes nothing at all.
    expect((await switchTo(w, w.P, false)).status).toBe(200);
    const fresh = await stoppedTask(w);
    const door = await press(sp, fresh.issueId, fresh.runId);
    expect(door.status).toBe(403);
    await nothingWritten(w, fresh.issueId);
  }, 120_000);

  it("T13, T11(3a), T16(a, b, i): a plain Retry only, no scheduled advance, and only on a task that answers to P", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const spRun = await w.pressingRun(w.SP, w.P);
    const sp = asAgent(w, w.SP, spRun, w.P);
    const plain = await stoppedTask(w);
    const model = await press(sp, plain.issueId, plain.runId, randomUUID(), { retryAction: "move_forward" });
    expect(model.status, JSON.stringify(model.body)).toBe(403);
    expect(model.body).toMatchObject({ details: { code: "retry_plain_only" } });
    // Going on without the saved files is a person's own choice: refused on the switch and on a grant, and nothing is saved.
    expect((await grant(w, w.P, w.X)).status).toBe(200);
    for (const [who, headers] of Object.entries({ switch: sp, grant: asAgent(w, w.X, await w.pressingRun(w.X, w.P), w.P) })) {
      const without = await press(headers, plain.issueId, plain.runId, randomUUID(), { withoutSavedFiles: true });
      expect(without.status, `${who}: ${JSON.stringify(without.body)}`).toBe(403);
      expect(without.body).toMatchObject({ details: { code: "retry_plain_only" } });
    }
    const noRun = await press(sp, plain.issueId, null);
    expect(noRun.status, JSON.stringify(noRun.body)).toBe(403);
    expect(noRun.body).toMatchObject({ details: { code: "retry_plain_only" } });
    await nothingWritten(w, plain.issueId);
    const scheduled = await stoppedTask(w, w.P, { status: "scheduled_retry", finishedAt: null, scheduledRetryAt: new Date(Date.now() + 3_600_000),
      scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" });
    const advance = await press(sp, scheduled.issueId, scheduled.runId);
    expect(advance.status, JSON.stringify(advance.body)).toBe(403);
    expect(advance.body).toMatchObject({ details: { code: "retry_scheduled_not_delegable" } });
    const [unchanged] = await server.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, scheduled.runId));
    expect(unchanged!.status).toBe("scheduled_retry");
    await nothingWritten(w, scheduled.issueId);
    const kims = await stoppedTask(w, w.K);
    const toK = await press(sp, kims.issueId, kims.runId);
    expect(toK.status, JSON.stringify(toK.body)).toBe(403);
    expect(toK.body).toMatchObject({ details: { code: "task_answers_to_another_person" } });
    const noOwner = await stoppedTask(w, null);
    await server.db.update(issues).set({ createdByUserId: w.P }).where(eq(issues.id, noOwner.issueId));
    const unowned = await press(sp, noOwner.issueId, noOwner.runId);
    expect(unowned.status, JSON.stringify(unowned.body)).toBe(403);
    expect(unowned.body).toMatchObject({ details: { code: "task_owner_not_shown" } });
    await nothingWritten(w, kims.issueId);
    await nothingWritten(w, noOwner.issueId);
  }, 90_000);

  it("finding 6: a switch turned on from the older page keeps its card meaning; one confirmation on the new page opens Retry; off ends it", async () => {
    const w = await world();
    const first = await stoppedTask(w), second = await stoppedTask(w), third = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    const sp = asAgent(w, w.SP, spRun, w.P);
    // Turned on from the older page: the boolean is set, nothing is confirmed.
    const old = await switchTo(w, w.P, true, "old");
    expect(old.status, JSON.stringify(old.body)).toBe(200);
    expect(old.body).toMatchObject({ answersEnabled: true });
    expect(old.body).not.toHaveProperty("authorityConfirmedAt");
    const refused = await press(sp, first.issueId, first.runId);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body).toMatchObject({ details: { code: "delegation_not_confirmed" } });
    // The refusal says where the person confirms, and that only they can, so the agent can tell them.
    expect(refused.body.error).toContain("Only the person can confirm it: signed in, on their main agent's page, under \"My Smarty acts with my authority here\".");
    await nothingWritten(w, first.issueId);
    // Another write from the older page with the boolean already true is still no confirmation.
    expect((await switchTo(w, w.P, true, "old")).body).not.toHaveProperty("authorityConfirmedAt");
    // P confirms on the new page while the boolean is already true: one activity record, then Retry passes.
    const confirmed = await switchTo(w, w.P, true, "new");
    expect(confirmed.status).toBe(200);
    expect(confirmed.body).toMatchObject({ answersEnabled: true, authorityConfirmedAt: expect.any(String) });
    const records = await server.db.select({ action: activityLog.action, actorId: activityLog.actorId }).from(activityLog)
      .where(and(eq(activityLog.companyId, w.companyId), eq(activityLog.action, "primary_agent.authority_confirmed")));
    expect(records).toEqual([{ action: "primary_agent.authority_confirmed", actorId: w.P }]);
    expect((await press(sp, second.issueId, second.runId)).status).toBe(202);
    // Off: refused again, and nothing is written.
    expect((await switchTo(w, w.P, false)).status).toBe(200);
    const off = await press(sp, third.issueId, third.runId);
    expect(off.status, JSON.stringify(off.body)).toBe(403);
    expect(off.body).toMatchObject({ details: { code: "delegation_not_enabled" } });
    await nothingWritten(w, third.issueId);
  }, 90_000);

  it("T8b and T8d: a replay needs the same request, and nobody inherits the answer of a receipt whose presser is not recorded", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    const sp = asAgent(w, w.SP, spRun, w.P);
    const key = randomUUID();
    expect((await press(sp, task.issueId, task.runId, key)).status).toBe(202);
    // T8b: the same key with another request (another observed run) is a conflict, and nothing more is written.
    const other = await stoppedTask(w);
    const before = await rows(w, task.issueId);
    const mismatch = await press(sp, task.issueId, other.runId, key);
    expect(mismatch.status, JSON.stringify(mismatch.body)).toBe(409);
    const after = await rows(w, task.issueId);
    expect([after.counts.length, after.outcomes.length, after.receipts.length])
      .toEqual([before.counts.length, before.outcomes.length, before.receipts.length]);
    // T8d: a receipt from before the presser was recorded (as the predecessor writes it) answers nobody, P included.
    const legacy = await stoppedTask(w);
    const legacyKey = randomUUID();
    const [legacyReceipt] = await server.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.B,
      source: "on_demand", triggerDetail: "manual", reason: "task_retry", idempotencyKey: `task-retry:${legacyKey}`,
      requestedByActorType: "user", requestedByActorId: w.P, status: "deferred_issue_execution",
      payload: { issueId: legacy.issueId } }).returning();
    await server.db.update(agentWakeupRequests).set({ payload: { issueId: legacy.issueId, taskRetry: {
      schema: "paperclip.task-retry.v1", generationId: legacyReceipt!.id, sourceRunId: legacy.runId, actorId: w.P,
      actorSource: "session", strategy: "evaluate" } } }).where(eq(agentWakeupRequests.id, legacyReceipt!.id));
    const byPerson = await call("POST", `/issues/${legacy.issueId}/retry`, await asPerson(w.P),
      { idempotencyKey: legacyKey, observedRunId: legacy.runId });
    expect(byPerson.status, JSON.stringify(byPerson.body)).toBe(409);
    expect(byPerson.body.error, "P is told what it is, not that it is somebody else's").toMatch(/^This Retry was recorded before an update\. /);
    const byK = await call("POST", `/issues/${legacy.issueId}/retry`, await asPerson(w.K), { idempotencyKey: legacyKey, observedRunId: legacy.runId });
    expect([byK.status, byK.body.error]).toEqual([409, "This retry request belongs to a different task or user."]);
  }, 90_000);

  /** The builder is paused by the board's own Pause, and the pause has settled: nothing starts for it until the board resumes it. */
  async function pauseBuilder(w: World) {
    const board = await asPerson(w.P);
    const paused = await call("POST", `/agents/${w.B}/pause`, board, {});
    expect(paused.status, JSON.stringify(paused.body)).toBeLessThan(300);
    // The pause's own stop settles before the press: while the builder is still "pausing", its lifecycle stop cancels
    // the agent's queued work, a press made meanwhile included.
    let settledPause = false;
    for (let step = 0; step < 300 && !settledPause; step++) {
      const [builder] = await server.db.select({ state: agents.lifecycleState }).from(agents).where(eq(agents.id, w.B));
      const live = await server.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, w.B),
        sql`${heartbeatRuns.status} in ('queued', 'running')`));
      settledPause = builder?.state !== "pausing" && !live.length;
      if (!settledPause) await delay(100);
    }
    expect(settledPause, "the builder's pause settled").toBe(true);
  }
  /** With the builder paused, an accepted Retry's dispatch waits until the board resumes it. */
  async function heldPress(w: World, headers: Record<string, string>, task: { issueId: string; runId: string }, key = randomUUID()) {
    const board = await asPerson(w.P);
    await pauseBuilder(w);
    const pressed = await press(headers, task.issueId, task.runId, key);
    expect([200, 202], JSON.stringify(pressed.body)).toContain(pressed.status);
    const [receipt] = (await rows(w, task.issueId)).receipts;
    expect(receipt, "the press was accepted with a receipt").toBeDefined();
    const started = await server.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${receipt!.id}`));
    expect(started, "nothing started while the builder is paused").toEqual([]);
    // The board resumes the builder; the server's deferred-receipt sweep then makes its own call for the receipt (this
    // test server starts no scheduler, so the test makes the sweep's call once, as the sweep would).
    return { receipt: receipt!, resume: async (by = board) => {
      const resumed = await call("POST", `/agents/${w.B}/resume`, by, {});
      await heartbeatService(server.db).resumeDeferredExecutionReceipts({ companyId: w.companyId, requestId: receipt!.id });
      return resumed;
    } };
  }
  async function settled(w: World, receiptId: string) {
    for (let step = 0; step < 300; step++) {
      const [receipt] = await server.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receiptId));
      const wait = (receipt?.payload as Record<string, unknown> | null)?.executionWait as Record<string, unknown> | undefined;
      const [run] = await server.db.select({ id: heartbeatRuns.id, startedAt: heartbeatRuns.startedAt }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, w.companyId), sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${receiptId}`));
      if (run?.startedAt || ["retry_delegation_ended", "retry_authority_denied"].includes(String(wait?.reason))) return { run: run ?? null, reason: (wait?.reason as string | undefined) ?? null };
      await delay(100);
    }
    return { run: null, reason: null };
  }

  it("T4b and T19: an accepted press waits behind a real hold; the dispatch rereads the original basis only", async () => {
    // Each case has its own company, so the builder's pause holds nothing but that case's press.
    const held = async (change: (w: World) => Promise<unknown>) => {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const task = await stoppedTask(w);
      const spRun = await w.pressingRun(w.SP, w.P);
      const hold = await heldPress(w, asAgent(w, w.SP, spRun, w.P), task);
      await change(w);
      // The pressing run ends before the dispatch; its end is read back.
      await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, spRun));
      const [ended] = await server.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, spRun));
      expect(ended!.status).toBe("succeeded");
      expect((await hold.resume()).status).toBeLessThan(300);
      const outcome = await settled(w, hold.receipt.id);
      return { w, task, outcome, read: await rows(w, task.issueId) };
    };
    // Control: nothing changes while the builder is paused; the dispatch starts the run after the pressing run ended.
    const control = await held(async () => undefined);
    expect(control.outcome.run?.startedAt, "the control's run started").toBeTruthy();
    expect(control.outcome.reason, "the held wait was the pause, not a decline").toBe("agent.not_invokable");
    // T4b: P's main agent changes while the dispatch waits; every other condition still holds.
    const replaced = await held(w => server.db.update(userCompanyPreferences).set({ primaryAgentId: w.SP2 })
      .where(and(eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P))));
    expect(replaced.outcome, "declined, no run").toEqual({ run: null, reason: "retry_delegation_ended" });
    expect(replaced.read.counts, "counted once, at the press").toHaveLength(1);
    // T19: P turns the switch off while the dispatch waits.
    const off = await held(async w => expect((await switchTo(w, w.P, false)).status).toBe(200));
    expect(off.outcome, "declined, no run").toEqual({ run: null, reason: "retry_delegation_ended" });
    expect(off.read.counts, "counted once, at the press").toHaveLength(1);
    // T19, then: X presses by its grant, unchanged by P's off.
    expect((await grant(off.w, off.w.P, off.w.X)).status).toBe(200);
    const xTask = await stoppedTask(off.w);
    const byX = await press(asAgent(off.w, off.w.X, await off.w.pressingRun(off.w.X, off.w.P), off.w.P), xTask.issueId, xTask.runId);
    expect(byX.status, JSON.stringify(byX.body)).toBe(202);
    expect((await rows(off.w, xTask.issueId)).counts[0]).toMatchObject({ actorId: off.w.X, details: { basis: "grant" } });
  }, 240_000);

  it("T8e: a Retry that was declined while it waited reads as declined, and the same key again says no, for his agent's press and for P's own", async () => {
    const { db } = server;
    const shown = async (w: World, task: { issueId: string; runId: string }) => ((await call("GET", `/issues/${task.issueId}/runs`, await asPerson(w.K)))
      .body as unknown as Array<{ runId: string; pendingRetry: unknown }>).find(item => item.runId === task.runId)?.pendingRetry;
    for (const who of ["SP", "P"] as const) {
      const w = await world(), key = randomUUID();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const task = await stoppedTask(w);
      const headers = who === "SP" ? asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P) : await asPerson(w.P);
      const membership = (status: string) => db.update(companyMemberships).set({ status, updatedAt: new Date() }).where(and(
        eq(companyMemberships.companyId, w.companyId), eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, w.P)));
      const hold = await heldPress(w, headers, task, key);
      const first = await press(headers, task.issueId, task.runId, key);
      expect([first.status, first.body.accepted], "the same key while it waits").toEqual([202, true]);
      expect(await shown(w, task)).toMatchObject({ kind: "accepted_not_started" });
      // While it waits, what it was pressed by goes away; then the builder goes on, and the dispatch declines it.
      if (who === "SP") expect((await switchTo(w, w.P, false)).status).toBe(200); else await membership("suspended");
      expect((await hold.resume(await asPerson(w.K))).status).toBeLessThan(300);
      const reason = who === "SP" ? "retry_delegation_ended" : "retry_authority_denied";
      expect(await settled(w, hold.receipt.id)).toEqual({ run: null, reason });
      if (who === "SP") expect((await switchTo(w, w.P, true)).status).toBe(200); else await membership("active");
      expect(await shown(w, task)).toEqual({ kind: "declined", summary: who === "SP"
        ? "Pat's agent pressed Retry for Pat Example. It was declined and started nothing. The agent that pressed this Retry no longer presses it for the person (its switch or grant changed, the task no longer answers to them, or a person stopped the work or set it to Blocked). The person can press Retry."
        : "Pat Example pressed Retry. It was declined and started nothing. Retry could not start with the requesting user's access. Press Retry to start it with yours." });
      const again = await press(headers, task.issueId, task.runId, key);
      expect(again.status, JSON.stringify(again.body)).toBe(200);
      expect(again.body).toMatchObject({ accepted: false, replayed: true, refused: { reason } });
      expect((await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
        sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${hold.receipt.id}`))), "nothing started").toEqual([]);
    }
  }, 180_000);

  /** A low-trust review agent whose boundary is a task tree none of these tasks belongs to. */
  const lowTrust = (w: World) => ({ trustPreset: "low_trust_review", authorizationPolicy: {
    trustBoundary: { mode: "low_trust_review", companyId: w.companyId, rootIssueId: randomUUID() } } });
  const setMain = (w: World, userId: string, agentId: string) => server.db.update(userCompanyPreferences)
    .set({ primaryAgentId: agentId }).where(and(eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, userId)));
  const refusedWith = async (w: World, headers: Record<string, string>, task: { issueId: string; runId: string }, code: string) => {
    const answer = await press(headers, task.issueId, task.runId);
    expect(answer.status, JSON.stringify(answer.body)).toBe(403);
    expect(answer.body).toMatchObject({ details: { code } });
    await nothingWritten(w, task.issueId);
  };

  it("T5: the wrong run's person, a person by the company's default, and the shared agent: each refused by its own code", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    expect((await switchTo(w, w.K, true)).status).toBe(200);
    const task = await stoppedTask(w);
    await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.K), w.K), task, "retry_not_persons_main_agent");
    await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P, { executionIdentityCause: "company_default" }), w.P), task,
      "retry_run_person_by_default");
    // S2 (here SP2) becomes the main agent of both P and K; S2, in a run for K, presses on P's task.
    await setMain(w, w.P, w.SP2);
    await setMain(w, w.K, w.SP2);
    await refusedWith(w, asAgent(w, w.SP2, await w.pressingRun(w.SP2, w.K), w.K), task, "task_answers_to_another_person");
    // SP is P's main agent again; S2 stays K's. SP presses on P's task whose agent is S2.
    await setMain(w, w.P, w.SP);
    const onShared = await stoppedTask(w, w.P, { agentId: w.SP2 });
    await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), onShared, "retry_target_is_another_persons_agent");
    // Every other condition read back as passing: SP in its own run for P presses on the first task.
    const control = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task.issueId, task.runId);
    expect(control.status, JSON.stringify(control.body)).toBe(202);
  }, 90_000);

  it("T5e: a run that was stopped or paused presses no Retry in the moment it still runs", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const task = await stoppedTask(w), run = await w.pressingRun(w.SP, w.P), sp = asAgent(w, w.SP, run, w.P);
    // Each mark that a Stop or a Pause leaves on the run while it is still running.
    for (const mark of ["personStop", "personStopHeld", "pauseTurnStop", "pauseStop", "treeHoldTurnStop", "personStopPresses"]) {
      await server.db.update(heartbeatRuns).set({ resultJson: { [mark]: { at: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, run));
      await refusedWith(w, sp, task, "retry_run_not_running");
    }
    await server.db.update(heartbeatRuns).set({ resultJson: {} }).where(eq(heartbeatRuns.id, run));
    const control = await press(sp, task.issueId, task.runId);
    expect(control.status, JSON.stringify(control.body)).toBe(202);
  }, 90_000);

  it("T5f: P's Stop ends the run's Retry also when it finds no turn, so that the run goes on and its mark goes away again", async () => {
    // One server process, and a worker of its own: each keeps another trace of such a Stop.
    for (const cross of [false, true]) {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      // A run that a monitor woke, so no message of P's that could lose its right. Fixture: a Pi run between two turns.
      const task = await stoppedTask(w), run = await w.pressingRun(w.SP, w.P), sp = asAgent(w, w.SP, run, w.P);
      await server.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: sql`${heartbeatRuns.issueId}`,
        runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(eq(heartbeatRuns.id, run));
      await server.db.insert(heartbeatRunEvents).values(["turn.started", "turn.completed"].map((eventType, at) => ({ companyId: w.companyId,
        runId: run, agentId: w.SP, seq: at + 1, eventType, payload: { turnId: "turn-1" } })));
      if (cross) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      try {
        const stopped = await call("POST", `/heartbeat-runs/${run}/cancel`, await asPerson(w.P), {});
        expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300);
      } finally {
        if (cross) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
      }
      const [after] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run));
      expect([after!.status, "personStop" in (after!.resultJson ?? {})]).toEqual(["running", false]);
      await refusedWith(w, sp, task, "retry_run_not_running");
      // SP's next run is not stopped.
      const next = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task.issueId, task.runId);
      expect(next.status, JSON.stringify(next.body)).toBe(202);
    }
  }, 120_000);

  /** SP's turn on P's own new message in their chat, over the real routes: P writes, the server starts the run. It goes on until `end`. */
  async function chatTurn(w: World, body: string) {
    const { db } = server, over = join(tmpdir(), `row31-turn-${randomUUID()}`);
    onTestFinished(() => writeFile(over, "").then(() => delay(500)).then(() => rm(over, { force: true })));
    await db.update(agents).set({ adapterConfig: { command: process.execPath, cwd: process.cwd(),
      args: ["-e", `setInterval(() => { if (require("node:fs").existsSync(${JSON.stringify(over)})) process.exit(0); }, 100)`] } }) // test-budget:allow-sleep: the agent's own process, ended below
      .where(eq(agents.id, w.SP));
    const [known] = await db.select().from(issues).where(and(eq(issues.companyId, w.companyId), eq(issues.conversationAgentId, w.SP)));
    const chat = known ?? (await db.insert(issues).values({ companyId: w.companyId, title: "Chat", status: "in_progress", assigneeAgentId: w.SP,
      conversationAgentId: w.SP, conversationUserId: w.P, conversationState: "active" }).returning())[0]!;
    const sent = await call("POST", `/issues/${chat.id}/comments`, await asPerson(w.P), { body, clientRequestId: randomUUID() });
    expect(sent.status, JSON.stringify(sent.body)).toBe(201);
    let run: typeof heartbeatRuns.$inferSelect | undefined;
    for (let step = 0; step < 300 && !(run?.status === "running" && run.activeIdentityContextId && run.processPid); step++) {
      [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.agentId, w.SP),
        sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${sent.body.id as string}`));
      await delay(100);
    }
    expect(run?.status, "P's message started a turn").toBe("running");
    const end = async () => {
      await writeFile(over, "");
      expect((await untilEnded(run!.id)).status).toBe("succeeded");
    };
    return { headers: asAgent(w, w.SP, run!.id, w.P), end };
  }
  async function untilEnded(runId: string) {
    for (let step = 0; step < 300; step++) {
      const [run] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      if (run && !["queued", "running"].includes(run.status)) return run;
      await delay(100);
    }
    throw new Error(`run ${runId} did not end`);
  }
  /** A task of P's whose builder really works on it until somebody ends that. `endOther` ends a run that the server started
   * meanwhile on an earlier task (its own follow-up): it would keep the builder's only place. */
  async function workingTask(w: World, script = "setTimeout(() => {}, 120000)", title = "Build the page", endOther?: (runId: string) => Promise<void>) { // test-budget:allow-sleep: the builder's own process, stopped or ended by the test
    const { db } = server;
    await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", script], cwd: process.cwd() } })
      .where(eq(agents.id, w.B));
    const made = await call("POST", `/companies/${w.companyId}/issues`, await asPerson(w.P), { title, status: "todo", assigneeAgentId: w.B });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    const issueId = made.body.id as string;
    let run: typeof heartbeatRuns.$inferSelect | undefined;
    for (let step = 0; step < 300 && !(run?.status === "running" && run.processPid); step++) {
      [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.agentId, w.B),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
      for (const other of endOther ? await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
        eq(heartbeatRuns.agentId, w.B), eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.contextSnapshot}->>'issueId' <> ${issueId}`)) : [])
        await endOther!(other.id);
      await delay(100);
    }
    expect(run?.status, "the builder works on it").toBe("running");
    await db.update(issues).set({ responsibleUserId: w.P }).where(eq(issues.id, issueId));
    return { issueId, runId: run!.id };
  }

  it("T20: work that a person stopped is not started again without P's newer message, whichever person stopped it", async () => {
    for (const stopper of ["P", "K"] as const) {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const task = await workingTask(w);
      const early = await chatTurn(w, "How is the page coming along?");
      const stopped = await call("POST", `/heartbeat-runs/${task.runId}/cancel`, await asPerson(w[stopper]), {});
      expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300);
      expect((await untilEnded(task.runId)).status).toBe("cancelled");
      // A monitor's run has no word of P's, and the turn's message is older than the Stop.
      await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task, "retry_stopped_by_person");
      await refusedWith(w, early.headers, task, "retry_stopped_by_person");
      await early.end();
      const later = await chatTurn(w, "Please go on with the page.");
      const pressed = await press(later.headers, task.issueId, task.runId);
      expect(pressed.status, `${stopper}: ${JSON.stringify(pressed.body)}`).toBe(202);
      const [receipt] = (await rows(w, task.issueId)).receipts;
      expect(receipt!.payload).toMatchObject({ taskRetry: { sourceRunId: task.runId, pressedBy: { kind: "agent", agentId: w.SP, forUserId: w.P, basis: "switch" } } });
      // Somebody started the work again, and that attempt broke off by itself: the old Stop says nothing about it.
      await server.db.update(agentWakeupRequests).set({ status: "cancelled" }).where(eq(agentWakeupRequests.id, receipt!.id));
      const [again] = await server.db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.B, issueId: task.issueId, status: "failed",
        finishedAt: new Date(), responsibleUserId: w.P, invocationSource: "assignment", contextSnapshot: { issueId: task.issueId },
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
      const byMonitor = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task.issueId, again!.id);
      expect(byMonitor.status, JSON.stringify(byMonitor.body)).toBe(202);
      await later.end();
    }
  }, 240_000);

  /** P's task waits in line behind the builder's other work, and P sets it to Blocked. `free` ends the other work. */
  async function blockedInLine(w: World) {
    const { db } = server, board = await asPerson(w.P), over = join(tmpdir(), `row31-blocked-${randomUUID()}-`);
    const waits = `setInterval(() => { if (require("node:fs").existsSync(${JSON.stringify(over)} + process.env.PAPERCLIP_RUN_ID)) process.exit(0); }, 100)`; // test-budget:allow-sleep: the builder's own process, ended by the test
    await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, w.B));
    const other = await workingTask(w, waits, "Something else");
    const made = await call("POST", `/companies/${w.companyId}/issues`, board, { title: "Build the page", status: "todo", assigneeAgentId: w.B });
    const issueId = made.body.id as string;
    let line: typeof heartbeatRuns.$inferSelect | undefined;
    for (let step = 0; step < 300 && !line; step++) {
      [line] = await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, eq(heartbeatRuns.status, "queued")));
      if (!line) await delay(100);
    }
    await db.update(issues).set({ responsibleUserId: w.P }).where(eq(issues.id, issueId));
    await setBlocked(w, issueId);
    return { issueId, runId: line!.id, free: async () => {
      await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", "console.log('row31-retry-proof')"], cwd: process.cwd() } }).where(eq(agents.id, w.B));
      await writeFile(over + other.runId, "");
      await untilEnded(other.runId);
      await rm(over + other.runId, { force: true });
      await heartbeatService(db).resumeQueuedRuns();
      const run = await untilEnded(line!.id);
      const [task] = await db.select({ status: issues.status, words: issues.unblockDescriptor }).from(issues).where(eq(issues.id, issueId));
      return { run: run.status, code: run.errorCode, blocked: task!.status === "blocked", words: (task!.words as { action?: string } | null)?.action ?? null };
    } };
  }
  async function setBlocked(w: World, issueId: string) {
    const blocked = await call("PATCH", `/issues/${issueId}`, await asPerson(w.P), { status: "blocked", unblockDescriptor: { owner: { userId: w.P }, action: "Wait for my answer." } });
    expect([blocked.status, blocked.body.status], JSON.stringify(blocked.body)).toEqual([200, "blocked"]);
  }
  const HELD = { run: "cancelled", code: "issue_blocked", blocked: true, words: "Wait for my answer." };

  it("T26: a run that waits on a task which P set to Blocked: his agent's press starts it only after P's newer message; P's own click does; a grant's press doesn't", async () => {
    for (const who of ["SP from a monitor's run", "SP in a turn on an older message", "SP in a turn on a newer message", "P", "X by a grant"] as const) {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const older = who === "SP in a turn on an older message" ? await chatTurn(w, "How is the page coming along?") : null;
      const task = await blockedInLine(w);
      if (who === "P") expect((await press(await asPerson(w.P), task.issueId, task.runId)).status).toBe(202);
      else if (who === "X by a grant") await refusedByGrant(w, await byGrant(w), task, "retry_blocked_by_person");
      else if (who === "SP in a turn on a newer message") {
        const turn = await chatTurn(w, "Please go on with the page.");
        const pressed = await press(turn.headers, task.issueId, task.runId);
        expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
        await turn.end();
      } else {
        await refusedWith(w, older?.headers ?? asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task, "retry_blocked_by_person");
        await older?.end();
      }
      const after = await task.free();
      if (who === "P" || who === "SP in a turn on a newer message") expect(after, who).toMatchObject({ run: "succeeded", code: null, blocked: false });
      else expect(after, who).toEqual(HELD);
    }
  }, 360_000);

  it("T26b: a stopped run on a task which a person then set to Blocked counts like a Stop, also while an accepted press waits", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const older = await chatTurn(w, "How is the page coming along?");
    const task = await stoppedTask(w);
    await setBlocked(w, task.issueId);
    await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task, "retry_blocked_by_person");
    await refusedWith(w, older.headers, task, "retry_blocked_by_person");
    await older.end();
    const newer = await chatTurn(w, "Please go on with the page.");
    const pressed = await press(newer.headers, task.issueId, task.runId);
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
    await newer.end();
    // An accepted press that waits ends when a person then sets the task to Blocked.
    const later = await world();
    expect((await switchTo(later, later.P, true)).status).toBe(200);
    const waiting = await stoppedTask(later);
    const hold = await heldPress(later, asAgent(later, later.SP, await later.pressingRun(later.SP, later.P), later.P), waiting);
    await setBlocked(later, waiting.issueId);
    expect((await hold.resume()).status).toBeLessThan(300);
    expect(await settled(later, hold.receipt.id)).toEqual({ run: null, reason: "retry_delegation_ended" });
  }, 240_000);

  /** X, nobody's main agent, in a run of its own, with a grant that `grantor` saved. */
  async function byGrant(w: World, grantor = w.P) {
    expect((await grant(w, grantor, w.X)).status).toBe(200);
    return asAgent(w, w.X, await w.pressingRun(w.X, grantor), grantor);
  }
  /** What a person sees of a task besides its activity list. */
  async function shownOn(issueId: string) {
    const { db } = server;
    return { runs: (await runsOf(issueId)).length,
      comments: (await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, issueId))).length,
      cards: (await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId))).length };
  }
  /** Refused in plain words: no card, no message, no start, nothing counted. The activity list names the press. */
  async function refusedByGrant(w: World, x: Record<string, string>, task: { issueId: string; runId: string }, code: string) {
    const before = { rows: await rows(w, task.issueId), shown: await shownOn(task.issueId) };
    const answer = await press(x, task.issueId, task.runId);
    expect([answer.status, answer.body.error, (answer.body.details as { code?: string } | undefined)?.code], JSON.stringify(answer.body))
      .toEqual([403, "A person stopped this. Only a person can start it again.", code]);
    const after = await rows(w, task.issueId);
    expect([after.counts.length, after.requested.length, after.receipts.length])
      .toEqual([before.rows.counts.length, before.rows.requested.length, before.rows.receipts.length]);
    expect(after.outcomes.slice(before.rows.outcomes.length)).toMatchObject([{ actorType: "agent", actorId: w.X, details: { outcome: "refused", code } }]);
    expect(await shownOn(task.issueId)).toEqual(before.shown);
  }
  /** The press is accepted, and it starts the builder once. */
  async function startsOnce(w: World, x: Record<string, string>, task: { issueId: string; runId: string }) {
    const before = await runsOf(task.issueId);
    const pressed = await press(x, task.issueId, task.runId);
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
    const run = await startedRun(w, (await rows(w, task.issueId)).receipts.at(-1)!.id);
    expect(run, "it starts").not.toBeNull();
    await untilEnded(run!.id);
    expect(await runsOf(task.issueId)).toHaveLength(before.length + 1);
  }
  const builderEndsAtOnce = (w: World) => server.db.update(agents).set({ adapterConfig: { command: process.execPath,
    args: ["-e", "console.log('row31-retry-proof')"], cwd: process.cwd() } }).where(eq(agents.id, w.B));

  const personStop = (w: World) => ({ personStop: { requestedAt: new Date().toISOString(), userId: w.P },
    executionRecovery: { kind: "bootstrap", providerWorkStarted: false } });
  async function stoppedByPerson(w: World) {
    const task = await workingTask(w);
    expect((await call("POST", `/heartbeat-runs/${task.runId}/cancel`, await asPerson(w.P), {})).status).toBeLessThan(300);
    await untilEnded(task.runId);
    return task;
  }

  it.each(["P", "K"] as const)("T28: an agent's press by a grant that %s saved doesn't start again what P stopped", async (grantor) => {
    const w = await world(), x = await byGrant(w, w[grantor]);
    await refusedByGrant(w, x, await stoppedByPerson(w), "retry_stopped_by_person");
    // A turn that a person stopped can also end as succeeded, and only its mark says so.
    await refusedByGrant(w, x, await stoppedTask(w, w.P, { status: "succeeded", resultJson: personStop(w) }), "retry_stopped_by_person");
  }, 90_000);

  it.each(["P", "K"] as const)("T28b: nor what P set to Blocked, by a grant that %s saved, also when P's comment came in the same save", async (grantor) => {
    const w = await world(), x = await byGrant(w, w[grantor]);
    const task = await stoppedTask(w), why = await stoppedTask(w);
    await setBlocked(w, task.issueId);
    await refusedByGrant(w, x, task, "retry_blocked_by_person");
    // The comment says why; it doesn't open the task again. The builder is paused, so that the comment starts nothing either.
    await pauseBuilder(w);
    const said = await call("PATCH", `/issues/${why.issueId}`, await asPerson(w.P), { status: "blocked",
      unblockDescriptor: { owner: { userId: w.P }, action: "Wait for my answer." }, comment: "Hold this until I have read it." });
    expect([said.status, said.body.status], JSON.stringify(said.body)).toEqual([200, "blocked"]);
    await refusedByGrant(w, x, why, "retry_blocked_by_person");
  }, 90_000);

  it("T28a: as before: P's own click starts both again; a grant's press starts a failed turn once, and work that an agent set to Blocked or that P lets wait for other tasks", async () => {
    const w = await world(), x = await byGrant(w), board = await asPerson(w.P), stopped = await stoppedByPerson(w);
    expect((await press(board, stopped.issueId, stopped.runId)).body).toMatchObject({ accepted: true });
    await builderEndsAtOnce(w);
    // Nothing of this stopped turn is left to clear away, so the click starts it here, where no scheduler runs.
    await startsOnce(w, board, await stoppedTask(w, w.P, { status: "succeeded", resultJson: personStop(w) }));
    const blocked = await stoppedTask(w);
    await setBlocked(w, blocked.issueId);
    await startsOnce(w, board, blocked);
    await startsOnce(w, x, await stoppedTask(w));
    const first = await stoppedTask(w), waits = await stoppedTask(w);
    const named = await call("PATCH", `/issues/${waits.issueId}`, board, { status: "blocked", blockedByIssueIds: [first.issueId] });
    expect([named.status, named.body.status], JSON.stringify(named.body)).toEqual([200, "blocked"]);
    const answer = await press(x, waits.issueId, waits.runId);
    expect([answer.status, (await rows(w, waits.issueId)).receipts.length], JSON.stringify(answer.body)).toEqual([202, 1]);
    // An agent can name only itself as the one who unblocks, and that wakes it: paused, it doesn't get ahead of the press.
    await pauseBuilder(w);
    const byAgent = await stoppedTask(w);
    const set = await call("PATCH", `/issues/${byAgent.issueId}`, asAgent(w, w.B, await w.pressingRun(w.B, w.P), w.P),
      { status: "blocked", unblockDescriptor: { owner: { agentId: w.B }, action: "Look at the log." } });
    expect([set.status, set.body.status], JSON.stringify(set.body)).toEqual([200, "blocked"]);
    const taken = await press(x, byAgent.issueId, byAgent.runId);
    expect(taken.status, JSON.stringify(taken.body)).toBe(202);
    expect((await call("POST", `/agents/${w.B}/resume`, board, {})).status).toBeLessThan(300);
    const requestId = (await rows(w, byAgent.issueId)).receipts[0]!.id;
    await heartbeatService(server.db).resumeDeferredExecutionReceipts({ companyId: w.companyId, requestId });
    expect(await startedRun(w, requestId), "the press starts it").not.toBeNull();
  }, 180_000);

  it.each((["a Stop", "a Blocked"] as const).flatMap(held => (["a message", "a Retry", "a status"] as const).map(act => [held, act] as const)))(
    "T28c: after %s, a grant's press counts again once a person has done something there: %s", async (held, act) => {
      // The builder is paused while the person acts, so that X presses on the attempt which the person stopped.
      const w = await world(), x = await byGrant(w), task = held === "a Stop" ? await stoppedByPerson(w) : await stoppedTask(w);
      if (held === "a Blocked") await setBlocked(w, task.issueId);
      await pauseBuilder(w);
      // An agent's own message and its own change of the status open nothing.
      const agent = asAgent(w, w.B, await w.pressingRun(w.B, w.P), w.P);
      expect((await call("POST", `/issues/${task.issueId}/comments`, agent, { body: "I can go on." })).status).toBe(201);
      if (held === "a Stop") expect((await call("PATCH", `/issues/${task.issueId}`, agent, { status: "todo" })).body.status).toBe("todo");
      await refusedByGrant(w, x, task, held === "a Stop" ? "retry_stopped_by_person" : "retry_blocked_by_person");
      const did = act === "a message" ? await call("POST", `/issues/${task.issueId}/comments`, await asPerson(w.K), { body: "Please go on." })
        : act === "a Retry" ? await press(await asPerson(w.P), task.issueId, task.runId)
          : await call("PATCH", `/issues/${task.issueId}`, await asPerson(w.P), { status: held === "a Stop" ? "in_progress" : "todo" });
      expect(did.status, JSON.stringify(did.body)).toBeLessThan(300);
      const pressed = await press(x, task.issueId, task.runId);
      expect([pressed.status, pressed.body.accepted], JSON.stringify(pressed.body)).toEqual([202, true]);
      expect((await rows(w, task.issueId)).counts, "only the press that passed the door is counted").toHaveLength(1);
    }, 90_000);

  it("T28d: neither the status that the Stop itself leaves nor a move to the backlog opens a stopped task for a grant", async () => {
    const w = await world(), x = await byGrant(w), { db } = server;
    // P stops a run that still waits in line behind the builder's other work: the server puts the task back to do, in P's name.
    await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, w.B));
    await workingTask(w, undefined, "Something else");
    const made = await call("POST", `/companies/${w.companyId}/issues`, await asPerson(w.P), { title: "Build the page", status: "in_progress", assigneeAgentId: w.B });
    const issueId = made.body.id as string;
    let line: { id: string; status: string } | undefined;
    for (let step = 0; step < 300 && !line; step++) {
      [line] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
        .where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, eq(heartbeatRuns.status, "queued")));
      if (!line) await delay(100);
    }
    expect((await call("POST", `/heartbeat-runs/${line!.id}/cancel`, await asPerson(w.P), {})).status).toBeLessThan(300);
    await untilEnded(line!.id);
    const left = await db.select({ actor: activityLog.actorType, details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.updated")));
    expect(left, "the Stop's own change of the status is there").toMatchObject([{ actor: "user", details: { reason: "stopped_while_waiting" } }]);
    await refusedByGrant(w, x, { issueId, runId: line!.id }, "retry_stopped_by_person");
    expect((await call("PATCH", `/issues/${issueId}`, await asPerson(w.P), { status: "backlog" })).status).toBe(200);
    await refusedByGrant(w, x, { issueId, runId: line!.id }, "retry_stopped_by_person");
  }, 120_000);

  it("T28e: a Stop or a Blocked after the door counts as well: under the task's lock, and while a grant's accepted press waits", async () => {
    const stop = (w: World, runId: string) => server.db.update(heartbeatRuns).set({ resultJson: personStop(w) }).where(eq(heartbeatRuns.id, runId));
    const w = await world(), x = await byGrant(w), task = await stoppedTask(w);
    const late = await whileTaskHeld(task.issueId, () => press(x, task.issueId, task.runId), () => stop(w, task.runId));
    expect([late.status, late.body.error], JSON.stringify(late.body)).toEqual([403, "A person stopped this. Only a person can start it again."]);
    const read = await rows(w, task.issueId);
    expect([read.counts.length, read.receipts.length], "counted, as every refusal at admission").toEqual([1, 0]);
    expect(read.outcomes.map(row => row.details)).toMatchObject([{ outcome: "refused", code: "retry_stopped_by_person" }]);
    for (const then of ["a Stop", "a Blocked", "a Blocked and a message after it"] as const) {
      const at = await world(), waiting = await stoppedTask(at);
      await builderEndsAtOnce(at);
      const hold = await heldPress(at, await byGrant(at), waiting);
      if (then === "a Stop") await stop(at, waiting.runId);
      else await setBlocked(at, waiting.issueId);
      if (then === "a Blocked and a message after it")
        expect((await call("POST", `/issues/${waiting.issueId}/comments`, await asPerson(at.P), { body: "Go on after all." })).status).toBe(201);
      expect((await hold.resume()).status).toBeLessThan(300);
      if (then !== "a Blocked and a message after it") expect(await settled(at, hold.receipt.id), then).toEqual({ run: null, reason: "retry_delegation_ended" });
      else {
        let runs = await runsOf(waiting.issueId);
        for (let step = 0; step < 100 && runs.length < 2; step++) { await delay(100); runs = await runsOf(waiting.issueId); }
        expect(runs.length, "the builder goes on").toBeGreaterThan(1);
      }
    }
  }, 360_000);

  /** The builder asks on a card and ends. P answers while the builder works on something else, so the answer's run waits in
   * line, and P stops that run: the builder has not read the answer, and it is P's again. The builder stays busy until freed. */
  async function answerGivenBack(w: World) {
    const { db } = server, board = await asPerson(w.P), word = `WORD-${randomUUID()}`;
    const over = join(tmpdir(), `row31-builder-${randomUUID()}-`), finish = (runId: string) => writeFile(over + runId, "");
    const waits = `setInterval(() => { if (require("node:fs").existsSync(${JSON.stringify(over)} + process.env.PAPERCLIP_RUN_ID)) process.exit(0); }, 100)`; // test-budget:allow-sleep: the builder's own process, ended by its file
    await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, w.B));
    const asking = await workingTask(w, waits), { issueId } = asking;
    const card = await call("POST", `/issues/${issueId}/interactions`, asAgent(w, w.B, asking.runId, w.P), { kind: "ask_user_questions",
      continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", required: true,
        options: [{ id: "a", label: word }, { id: "b", label: "Another one" }] }] } });
    expect(card.status, JSON.stringify(card.body)).toBeLessThan(300);
    const cardId = card.body.id as string;
    await finish(asking.runId);
    expect((await untilEnded(asking.runId)).status).toBe("succeeded");
    const other = await workingTask(w, waits, "Something else", finish);
    const answered = await call("POST", `/issues/${issueId}/interactions/${cardId}/respond`, board, { answers: [{ questionId: "q", optionIds: ["a"] }] });
    expect(answered.status, JSON.stringify(answered.body)).toBeLessThan(300);
    let line: typeof heartbeatRuns.$inferSelect | undefined;
    for (let step = 0; step < 100 && !line; step++) {
      [line] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
      await delay(100);
    }
    expect(line, "the answer's run waits in line").toBeDefined();
    const stopped = await call("POST", `/heartbeat-runs/${line!.id}/cancel`, board, {});
    expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300);
    const answer = async () => (await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, cardId)))[0];
    expect(await answer(), "the Stop gave the answer back to P").toMatchObject({ status: "held", answeringUserId: w.P, authorizingReceiptId: null });
    return { issueId, runId: line!.id, cardId, word, answer, freeBuilder: async () => {
      await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", "console.log('row31-retry-proof')"], cwd: process.cwd() } })
        .where(eq(agents.id, w.B));
      await finish(other.runId);
      await untilEnded(other.runId);
    } };
  }

  it("T24: an answer that P's Stop gave back stays with P when SP presses; the press says that it waits, and P's own message or click sends it", async () => {
    for (const own of ["message", "click"] as const) {
      const w = await world(), { db } = server, board = await asPerson(w.P);
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const task = await answerGivenBack(w), { answer, cardId, word } = task;
      await task.freeBuilder();

      // SP presses on P's newer word. The press is accepted, says that one answer waits, and names no word of it.
      const turn = await chatTurn(w, "Please go on with the page."), key = randomUUID();
      const pressed = await press(turn.headers, task.issueId, task.runId, key);
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
      const waiting = { count: 1, message: expect.stringContaining("The person's own next message on the task, or their own Retry, sends it.") };
      expect(pressed.body.answersWaiting).toEqual(waiting);
      expect(JSON.stringify(pressed.body.answersWaiting)).not.toContain(word);
      const [receipt] = (await rows(w, task.issueId)).receipts;
      const retried = await untilEnded((await startedRun(w, receipt!.id))!.id);
      expect(retried.contextSnapshot).not.toHaveProperty("stopHeldAnswerIds");
      expect(await answer(), "SP's press did not take it").toMatchObject({ status: "held", targetRunId: null, authorizingReceiptId: null });
      const again = await press(turn.headers, task.issueId, task.runId, key);
      expect([again.status, again.body.replayed, again.body.answersWaiting]).toEqual([202, true, waiting]);
      await turn.end();

      // P's own act takes it along, and nothing waits after that.
      if (own === "message") {
        const sent = await call("POST", `/issues/${task.issueId}/comments`, board, { body: "Go on with my answer.", clientRequestId: randomUUID() });
        expect(sent.status, JSON.stringify(sent.body)).toBe(201);
      } else {
        const clicked = await press(board, task.issueId, retried.id);
        expect(clicked.status, JSON.stringify(clicked.body)).toBe(202);
        expect(clicked.body, "P's own click has no such note").not.toHaveProperty("answersWaiting");
      }
      let took: typeof heartbeatRuns.$inferSelect | undefined;
      for (let step = 0; step < 300 && !took; step++) {
        [took] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.agentId, w.B),
          sql`${heartbeatRuns.contextSnapshot}->'stopHeldAnswerIds' ? ${cardId}`));
        await delay(100);
      }
      expect(took, `P's own ${own} took the answer`).toBeDefined();
      await untilEnded(took!.id);
    }
  }, 240_000);

  it("T24b: an answer that P's Stop gave back is not put on a run that waits in line because SP presses; P's own click puts it there", async () => {
    const w = await world(), { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const task = await answerGivenBack(w);
    // The server's own second try of the task stands in line behind the builder's other work.
    const [second] = await db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.B, issueId: task.issueId, status: "queued",
      responsibleUserId: w.P, invocationSource: "automation", retryOfRunId: task.runId, contextSnapshot: { issueId: task.issueId } }).returning();
    await db.update(issues).set({ executionRunId: second!.id, status: "in_progress" }).where(eq(issues.id, task.issueId));
    const pressed = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task.issueId, second!.id);
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
    expect(pressed.body.answersWaiting).toMatchObject({ count: 1 });
    expect(await task.answer(), "SP's press left it with P").toMatchObject({ status: "held", targetRunId: null });
    const clicked = await press(await asPerson(w.P), task.issueId, second!.id);
    expect(clicked.status, JSON.stringify(clicked.body)).toBe(202);
    expect(await task.answer(), "P's click put it on that run").toMatchObject({ status: "reserved", targetRunId: second!.id });
    // It goes with that run now, so nothing waits for P any more, although the answer's saved request still stands.
    const later = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task.issueId, second!.id);
    expect(later.status, JSON.stringify(later.body)).toBe(202);
    expect(later.body).not.toHaveProperty("answersWaiting");
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, second!.id));
    await task.freeBuilder();
  }, 120_000);

  it("T20b: a Pause is no Stop: refused while it holds, and pressed as ever once it is lifted; P's own click goes past a Stop, and a grant doesn't", async () => {
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const board = await asPerson(w.P), sp = async () => asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    // The Pause of the task cancels the builder's run in P's name, as a Stop does, and says so in its reason.
    const task = await workingTask(w);
    const held = await call("POST", `/issues/${task.issueId}/tree-holds`, board, { mode: "pause", reason: "Not now" });
    expect(held.status, JSON.stringify(held.body)).toBeLessThan(300);
    const paused = await untilEnded(task.runId);
    expect(paused.resultJson).toMatchObject({ cancelledByActorType: "user", cancelledByUserId: w.P });
    const during = await press(await sp(), task.issueId, task.runId);
    expect([during.status, during.body.error], "the hold refuses it, whoever presses").toEqual([409, expect.stringContaining("on hold")]);
    const released = await call("POST", `/issues/${task.issueId}/tree-holds/${(held.body.hold as { id: string }).id}/release`, board, { reason: "Go on" });
    expect(released.status, JSON.stringify(released.body)).toBeLessThan(300);
    const lifted = await press(await sp(), task.issueId, task.runId);
    expect(lifted.status, JSON.stringify(lifted.body)).toBe(202);
    // Stopped by P: P's own click and an agent's press by a grant.
    const cancelled = () => ({ status: "cancelled" as const, resultJson: { cancelledByActorType: "user", cancelledByUserId: w.P,
      cancellation: { source: "operator", expected: true, initiator: { type: "user", id: w.P }, reason: "Cancelled by a user", recordedAt: new Date().toISOString() } } });
    const own = await stoppedTask(w, w.P, cancelled());
    expect((await press(board, own.issueId, own.runId)).status).toBe(202);
    await refusedByGrant(w, await byGrant(w), await stoppedTask(w, w.P, cancelled()), "retry_stopped_by_person");
  }, 180_000);

  it("T20c: each trace that a person's Stop leaves counts, also one that found nothing to stop; those of a Pause, an agent and the server don't", async () => {
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const at = new Date().toISOString(), sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    const by = (type: string, reason: string) => ({ source: type === "user" ? "operator" : "control_plane", expected: true, initiator: { type }, reason, recordedAt: at });
    const stops: Record<string, Record<string, unknown>> = {
      personStop: { personStop: { requestedAt: at, userId: w.P } },
      personStopHeld: { personStopHeld: { pressedAt: at, userId: w.K } },
      "a press that found no turn": { personStopPresses: [{ pressId: randomUUID(), userId: w.P, pressedAt: at, target: "turn", attemptId: null }] },
      retirementRetryStop: { retirementRetryStop: { requestedAt: at, userId: w.P } },
      "a cancelled run": { cancelledByActorType: "user", cancelledByUserId: w.K, cancellation: by("user", "Cancelled by a user") },
      "a run stopped and then paused": { personStop: { requestedAt: at, userId: w.P }, pauseTurnStop: { requestedAt: at }, cancelledByActorType: "user",
        cancellation: by("user", "Cancelled by a user's subtree pause") },
      "a Stop without a readable time": { personStop: { requestedAt: "soon" } },
    };
    for (const [name, resultJson] of Object.entries(stops)) {
      const task = await stoppedTask(w, w.P, { resultJson });
      const answer = await press(sp, task.issueId, task.runId);
      expect([name, answer.status, (answer.body.details as { code?: string } | undefined)?.code]).toEqual([name, 403, "retry_stopped_by_person"]);
      await nothingWritten(w, task.issueId);
    }
    // One server process keeps only a receipt when a Stop finds no turn.
    const missed = await stoppedTask(w);
    await db.insert(personStopReceipts).values({ runId: missed.runId });
    await refusedWith(w, sp, missed, "retry_stopped_by_person");
    const others: Record<string, Record<string, unknown>> = {
      pauseTurnStop: { pauseTurnStop: { requestedAt: at } }, pauseStop: { pauseStop: { holds: ["manual"], companyPauseReason: null } },
      treeHoldTurnStop: { treeHoldTurnStop: { holdId: randomUUID(), stoppedAt: at } },
      "an agent's Stop": { cancelledByActorType: "agent", cancelledByAgentId: w.X, cancellation: by("agent", "Cancelled by its manager") },
      "the server's": { cancellation: by("system", "Server shutdown interrupted execution") },
    };
    for (const [name, resultJson] of Object.entries(others)) {
      const task = await stoppedTask(w, w.P, { resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false }, ...resultJson } });
      const answer = await press(sp, task.issueId, task.runId);
      expect([name, answer.status], JSON.stringify(answer.body)).toEqual([name, 202]);
    }
  }, 180_000);

  it("T20e: /stop in a connected chat is that person's Stop: his agent's press waits for his newer message, and the server starts nothing by itself", async () => {
    const w = await world(), { db } = server, { companyId } = w;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const task = await workingTask(w), tag = randomUUID().slice(0, 8);
    // P is known in a Telegram chat that belongs to the task.
    const [application] = await db.insert(toolApplications).values({ companyId, name: `Chat ${tag}`, type: "rest_api" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: `Chat ${tag}`, uid: `chat-${tag}`,
      connectionPurpose: "channel", transport: "chat_sdk" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, assignedAgentId: w.B, provider: "telegram",
      publicId: `pub-${tag}`, providerAccountId: "T1", status: "active", allowDirectMessages: true }).returning();
    const [conversation] = await db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id, issueId: task.issueId, externalConversationId: tag,
      externalThreadId: `telegram:${tag}`, externalLabel: "Pat", isDirectMessage: true, state: "active" }).returning();
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider: "telegram", providerAccountId: "T1", externalId: `U${tag}` }).returning();
    await db.insert(chatIdentityLinks).values({ companyId, endpointId: endpoint!.id, principalId: principal!.id, paperclipUserId: w.P, status: "linked", confirmedAt: new Date() });
    const { lockCurrentPrincipalAuthorization } = createChatInboundAuthority(db, {} as never), heartbeat = heartbeatService(db);
    expect(await stopActiveConversationWork(db, { endpoint: endpoint!, conversationId: conversation!.id, issueId: task.issueId, principalId: principal!.id,
      lockCurrentPrincipalAuthorization, heartbeat })).toMatchObject({ authorized: true, stoppedRuns: 1 });
    expect(await untilEnded(task.runId)).toMatchObject({ status: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: w.P } });
    await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task, "retry_stopped_by_person");
    expect((await grant(w, w.P, w.X)).status).toBe(200);
    const byGrant = await press(asAgent(w, w.X, await w.pressingRun(w.X, w.P), w.P), task.issueId, task.runId);
    expect([byGrant.status, (byGrant.body.details as { code?: string } | undefined)?.code], "the press by a grant").toEqual([403, "retry_stopped_by_person"]);
    // The server's own passes leave it alone, too.
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.reconcileStrandedAssignedIssues();
    await heartbeat.resumeQueuedRuns();
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${task.issueId}`)).toEqual([{ id: task.runId }]);
    const turn = await chatTurn(w, "Please go on with the page.");
    const pressed = await press(turn.headers, task.issueId, task.runId);
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
    await turn.end();
  }, 120_000);

  it("T20d: a Stop after an accepted press ends the press while it waits; one from before it, which P's message had answered, doesn't", async () => {
    for (const stop of ["after", "before"] as const) {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const mark = () => ({ personStop: { requestedAt: new Date().toISOString(), userId: w.P }, executionRecovery: { kind: "bootstrap", providerWorkStarted: false } });
      const task = await stoppedTask(w, w.P, stop === "before" ? { resultJson: mark() } : {});
      const turn = stop === "before" ? await chatTurn(w, "Please go on with it.") : null;
      const hold = await heldPress(w, turn?.headers ?? asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task);
      if (stop === "after") await server.db.update(heartbeatRuns).set({ resultJson: mark() }).where(eq(heartbeatRuns.id, task.runId));
      // P goes on writing while it waits, and that turn is over: neither takes the accepted press back.
      else await turn!.end();
      expect((await hold.resume()).status).toBeLessThan(300);
      const outcome = await settled(w, hold.receipt.id);
      if (stop === "after") expect(outcome).toEqual({ run: null, reason: "retry_delegation_ended" });
      else expect(outcome.run?.startedAt, JSON.stringify(outcome)).toBeTruthy();
    }
  }, 240_000);

  it("T21: after eight automatic tries SP's press starts the count anew, as P's own does; for the waiting line and the brake its run isn't P's work", async () => {
    // The two rules read the same request, so one press answers both.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const pressedBy = { SP: async () => asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), P: () => asPerson(w.P) };
    const pressed: Record<string, { issueId: string; runId: string }> = {};
    for (const [who, headers] of Object.entries(pressedBy)) {
      const task = await stoppedTask(w);
      await db.insert(issueRecoveryActions).values(Array.from({ length: FRESH_CONTINUATION_MAX_CONSECUTIVE }, (_, n) => ({ companyId: w.companyId,
        sourceIssueId: task.issueId, kind: "active_run_watchdog" as const, status: "resolved" as const, outcome: "restored" as const, ownerType: "system" as const,
        cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`, nextAction: "continued", evidence: { freshContinuation: {
          schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: task.runId, trigger: "held_recovery", recordedAt: new Date(Date.now() - (n + 1) * 60_000).toISOString() } } })));
      const count = () => consecutiveFreshContinuationCount(db, w.companyId, task.issueId, FRESH_CONTINUATION_MAX_CONSECUTIVE);
      expect(await count(), `${who}: the server has stopped by itself`).toBe(FRESH_CONTINUATION_MAX_CONSECUTIVE);
      const answer = await press(await headers(), task.issueId, task.runId);
      expect(answer.status, JSON.stringify(answer.body)).toBe(202);
      expect(await count(), `${who}: the count starts anew`).toBe(0);
      const run = await startedRun(w, (await rows(w, task.issueId)).receipts[0]!.id);
      expect(run, "the pressed Retry started").not.toBeNull();
      pressed[who] = { issueId: task.issueId, runId: (await untilEnded(run!.id)).id };
    }
    // The brake is on: only P's work goes on at once.
    await db.insert(automaticRunBrakes).values({ companyId: w.companyId, state: "open", openedAt: new Date(), stateChangedAt: new Date(),
      nextCreationAt: new Date(Date.now() + 300_000) });
    const brake = createAutomaticRunBrake(), held = async (who: string) =>
      await brake.creationHeldUntil(db, w.companyId, { issueId: pressed[who]!.issueId, sourceRunId: pressed[who]!.runId });
    expect({ SP: await held("SP"), P: await held("P") }).toEqual({ SP: expect.any(Date), P: null });
    // What follows SP's run waits longer than what follows P's, and still goes behind it.
    const [bySp, byP] = await db.insert(heartbeatRuns).values(["SP", "P"].map((who, n) => ({ companyId: w.companyId, agentId: w.B,
      issueId: pressed[who]!.issueId, status: "queued" as const, invocationSource: "automation" as const, responsibleUserId: w.P, createdAt: new Date(Date.now() - 60_000 + n * 1_000),
      contextSnapshot: { issueId: pressed[who]!.issueId, wakeReason: "issue_continuation_needed", previousRunId: pressed[who]!.runId } }))).returning();
    const [builder] = await db.select().from(agents).where(eq(agents.id, w.B));
    // The server may have queued a follow-up of its own beside them; what counts is the order of these two.
    expect((await agentQueuedRunLine(db, issueService(db), builder!, new Date())).filter(id => [byP!.id, bySp!.id].includes(id))).toEqual([byP!.id, bySp!.id]);
  }, 120_000);

  it("T23: in one turn SP presses Retry on a task and answers the card that waits on it; P's own click on Retry keeps that card P's", async () => {
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const waiting = async () => {
      const task = await stoppedTask(w);
      const at = new Date(Date.now() - 60_000);
      const [card] = await db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: task.issueId, kind: "request_confirmation", status: "pending",
        continuationPolicy: "none", createdByAgentId: w.B, sourceRunId: task.runId, requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
        resolverPolicyProvenance: "explicit", effectiveResolverPolicySource: "requested", addresseeUserId: w.P, title: "Ship the page?",
        payload: { version: 1, prompt: "Ship the page?" }, createdAt: at, updatedAt: at } as typeof issueThreadInteractions.$inferInsert).returning();
      // The record of whose card it is, as the interaction route writes it in the same step.
      await recordCardOwner(db, card!);
      return { ...task, cardId: card!.id };
    };
    const byAgent = await waiting(), byPerson = await waiting();
    const turn = await chatTurn(w, "Please get both pages going again, and yes, ship them.");
    expect((await press(turn.headers, byAgent.issueId, byAgent.runId)).status).toBe(202);
    expect((await press(await asPerson(w.P), byPerson.issueId, byPerson.runId)).status).toBe(202);
    const accept = async (task: { issueId: string; cardId: string }) => {
      const answer = await call("POST", `/issues/${task.issueId}/interactions/${task.cardId}/accept`, turn.headers, {});
      return [answer.status, (answer.body.details as { code?: string } | undefined)?.code ?? answer.body.code ?? null];
    };
    expect({ "SP pressed": await accept(byAgent), "P clicked": await accept(byPerson) })
      .toEqual({ "SP pressed": [200, null], "P clicked": [403, "person_wrote_on_it"] });
    await turn.end();
  }, 120_000);

  it("T3 and T7: an admin's grant save and an agent with no grant give no press; another person's main agent needs that person's switch", async () => {
    const w = await world();
    const { db } = server;
    const A = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: A, name: "Alex Example", email: `${A}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: w.companyId, principalType: "user", principalId: A, status: "active",
      membershipRole: "member", updatedAt: new Date() });
    await db.insert(instanceUserRoles).values({ userId: A, role: "instance_admin" });
    // T3: A's save on SK is accepted by the grant route; SK, in a run for K, presses.
    const onSK = await grant(w, A, w.SK);
    expect(onSK.status, JSON.stringify(onSK.body)).toBe(200);
    const task = await stoppedTask(w);
    await refusedWith(w, asAgent(w, w.SK, await w.pressingRun(w.SK, w.K), w.K), task, "delegation_not_enabled");
    // Then P's grant on SP, and A saves over it; SP presses.
    expect((await grant(w, w.P, w.SP)).status).toBe(200);
    expect((await grant(w, A, w.SP)).status).toBe(200);
    await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task, "delegation_not_enabled");
    const named = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, w.companyId),
      sql`${activityLog.action} like 'issue.retry%'`));
    expect(named, "no Retry row at all, so none names A").toEqual([]);
    // T7: W, an agent that is nobody's main agent with no grant, presses; refused as before this build.
    const byW = await press(asAgent(w, w.X, await w.pressingRun(w.X, w.P), w.P), task.issueId, task.runId);
    expect(byW.status, JSON.stringify(byW.body)).toBe(403);
    expect(byW.body).toMatchObject({ error: "User access required" });
    await nothingWritten(w, task.issueId);
  }, 90_000);

  it("T12 and T14: another person's chat, a narrowed key, a low-trust agent and an unreadable task are refused", async () => {
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    // T12: K's chat with SK, with its stopped turn.
    const [chat] = await db.insert(issues).values({ companyId: w.companyId, title: "Kim's chat", status: "in_progress",
      assigneeAgentId: w.SK, conversationAgentId: w.SK, conversationUserId: w.K, conversationState: "active" }).returning();
    const [turn] = await db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.SK, issueId: chat!.id, status: "failed",
      finishedAt: new Date(), responsibleUserId: w.K, invocationSource: "on_demand", contextSnapshot: { issueId: chat!.id } }).returning();
    const bySP = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), chat!.id, turn!.id);
    expect([403, 404], JSON.stringify(bySP.body)).toContain(bySP.status);
    const byP = await press(await asPerson(w.P), chat!.id, turn!.id);
    expect([403, 404], JSON.stringify(byP.body)).toContain(byP.status);
    await nothingWritten(w, chat!.id);
    // T14: the agent's own limits come first.
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    const narrowed = { Authorization: `Bearer ${createLocalAgentJwt(w.SP, w.companyId, "process", spRun, w.P,
      { kind: "skill_test", issueId: task.issueId })}` };
    const scoped = await press(narrowed, task.issueId, task.runId);
    expect(scoped.status, JSON.stringify(scoped.body)).toBe(403);
    expect(scoped.body).toMatchObject({ error: "Scoped credentials cannot press Retry for a person" });
    const other = await world();
    const elsewhere = await stoppedTask(other);
    const unreadable = await press(asAgent(w, w.SP, spRun, w.P), elsewhere.issueId, elsewhere.runId);
    expect(unreadable.status, JSON.stringify(unreadable.body)).toBe(404);
    await db.update(agents).set({ permissions: lowTrust(w) }).where(eq(agents.id, w.SP));
    const lowTrustPress = await press(asAgent(w, w.SP, spRun, w.P), task.issueId, task.runId);
    expect(lowTrustPress.status, JSON.stringify(lowTrustPress.body)).toBe(403);
    expect(lowTrustPress.body).toMatchObject({ details: { code: "retry_run_low_trust" } });
    await nothingWritten(w, task.issueId);
    await nothingWritten(other, elsewhere.issueId);
    // Control: the same agent, standard again, presses the same task.
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, w.SP));
    const control = await press(asAgent(w, w.SP, spRun, w.P), task.issueId, task.runId);
    expect(control.status, JSON.stringify(control.body)).toBe(202);
  }, 120_000);

  it("T14b: an agent with a grant keeps its own boundary: on a task outside it, it may not press Retry", async () => {
    const w = await world(), { db } = server;
    expect((await grant(w, w.P, w.X)).status).toBe(200);
    const task = await stoppedTask(w), run = await w.pressingRun(w.X, w.P);
    await db.update(agents).set({ permissions: lowTrust(w) }).where(eq(agents.id, w.X));
    const refused = await press(asAgent(w, w.X, run, w.P), task.issueId, task.runId);
    expect(refused.status, JSON.stringify(refused.body)).toBe(404);
    await nothingWritten(w, task.issueId);
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, w.X));
    expect((await press(asAgent(w, w.X, run, w.P), task.issueId, task.runId)).status).toBe(202);
  }, 90_000);

  it("T16(c to h) and X on (a): whose task it is, each case by its own code; a grant agent on a task that answers to K", async () => {
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    // (c) columns that name P and K.
    const both = await stoppedTask(w);
    await db.update(issues).set({ assigneeUserId: w.K }).where(eq(issues.id, both.issueId));
    await refusedWith(w, sp, both, "task_answers_to_another_person");
    // (d) P's task whose last attempt ran for K.
    await refusedWith(w, sp, await stoppedTask(w, w.P, { responsibleUserId: w.K }), "retry_attempt_not_eligible");
    // (e) P's only as the project's decision owner.
    const [project] = await db.insert(projects).values({ companyId: w.companyId, name: "Site", decisionOwnerUserId: w.P }).returning();
    const byProject = await stoppedTask(w, null);
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.id, byProject.issueId));
    await refusedWith(w, sp, byProject, "task_owner_not_shown");
    // (f) the assignee changed since the stopped run: Retry's own stale answer, no receipt.
    const moved = await stoppedTask(w);
    await db.update(issues).set({ assigneeAgentId: w.X }).where(eq(issues.id, moved.issueId));
    const stale = await press(sp, moved.issueId, moved.runId);
    expect(stale.status, JSON.stringify(stale.body)).toBe(200);
    expect(stale.body).toMatchObject({ accepted: false, stale: true });
    expect((await rows(w, moved.issueId)).receipts).toEqual([]);
    // (h) responsible K, K's membership not active, assignee P.
    const inactive = await stoppedTask(w, w.K);
    await db.update(issues).set({ assigneeUserId: w.P }).where(eq(issues.id, inactive.issueId));
    await db.update(companyMemberships).set({ status: "suspended" }).where(and(eq(companyMemberships.companyId, w.companyId),
      eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, w.K)));
    await refusedWith(w, sp, inactive, "task_answers_to_another_person");
    await db.update(companyMemberships).set({ status: "active" }).where(and(eq(companyMemberships.companyId, w.companyId),
      eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, w.K)));
    // X, nobody's main agent, with P's grant, on (a): a task that answers to K.
    expect((await grant(w, w.P, w.X)).status).toBe(200);
    const kims = await stoppedTask(w, w.K);
    const byX = await press(asAgent(w, w.X, await w.pressingRun(w.X, w.P), w.P), kims.issueId, kims.runId);
    expect(byX.status, JSON.stringify(byX.body)).toBe(202);
    expect((await rows(w, kims.issueId)).counts[0]).toMatchObject({ actorId: w.X, details: { basis: "grant", forUserId: w.P } });
  }, 120_000);

  it("E19: the count of automatic continuations starts anew with every Retry that is saved as the person's request, the main agent's press included", async () => {
    const w = await world(), at = (offset: number) => new Date(Date.now() + offset * 60_000);
    const actor = { requestedByActorType: "user", requestedByActorId: w.P, status: "completed", source: "on_demand", reason: "task_retry" };
    const agentPress = { kind: "agent", agentId: w.SP, runId: randomUUID(), forUserId: w.P, basis: "switch" };
    // [what the receipt says, the Retry's run]. Each came after the task had gone on by itself twice.
    const ways: Record<string, [Record<string, unknown>, Partial<typeof heartbeatRuns.$inferInsert> | null, number]> = {
      "nothing": [{}, null, 2],
      "P's own press, its request": [{ pressedBy: { kind: "person", forUserId: w.P } }, null, 0],
      "SP's press, its request": [{ pressedBy: agentPress }, null, 0],
      "SP's press, its run": [{ pressedBy: agentPress }, { contextSnapshot: { wakeReason: "task_retry", taskRetryPressedBy: agentPress } }, 0],
      "the server's Retry after a restart, its request": [{ initiatedBy: "restart_recovery" }, null, 0],
    };
    const counted: Record<string, number> = {};
    for (const [name, [says, more]] of Object.entries(ways)) {
      const task = await stoppedTask(w);
      await server.db.insert(issueRecoveryActions).values([-50, -40].map(offset => ({ companyId: w.companyId, sourceIssueId: task.issueId, kind: "active_run_watchdog",
        status: "resolved", outcome: "restored", ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`, nextAction: "continued",
        evidence: { freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: task.runId, trigger: "held_recovery", recordedAt: at(offset).toISOString() } } })));
      if (name !== "nothing") {
        // Its request is older than the continuations where the run is asked about, so that only the run can answer.
        const [wake] = await server.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.B, ...actor, requestedAt: at(more ? -90 : -30),
          payload: { issueId: task.issueId, taskRetry: { actorId: w.P, ...says } } }).returning();
        if (more) await server.db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.B, issueId: task.issueId, status: "failed", invocationSource: "on_demand",
          wakeupRequestId: wake!.id, createdAt: at(-30), finishedAt: at(-29), ...more,
          contextSnapshot: { issueId: task.issueId, ...more.contextSnapshot } });
      }
      counted[name] = await consecutiveFreshContinuationCount(server.db, w.companyId, task.issueId, 8);
    }
    expect(counted).toEqual(Object.fromEntries(Object.entries(ways).map(([name, [, , count]]) => [name, count])));
  }, 90_000);

  it("T17: the run view answers each case, an old receipt reads unknown, and P's own Stop works on a turn SP's press started", async () => {
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const shown = async (issueId: string, runId: string) => {
      const view = await call("GET", `/issues/${issueId}/runs`, await asPerson(w.P));
      expect(view.status).toBe(200);
      return (view.body as unknown as Array<Record<string, unknown>>).find(item => item.runId === runId);
    };
    // Accepted, not started: SP's press and P's own press, both held by the builder's pause.
    const bySP = await stoppedTask(w), byP = await stoppedTask(w);
    const spHold = await heldPress(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), bySP);
    const pPressed = await press(await asPerson(w.P), byP.issueId, byP.runId);
    expect([200, 202], JSON.stringify(pPressed.body)).toContain(pPressed.status);
    const [pReceipt] = (await rows(w, byP.issueId)).receipts;
    expect((await shown(bySP.issueId, bySP.runId))?.pendingRetry).toEqual({ kind: "accepted_not_started",
      summary: "Pat's agent pressed Retry for Pat Example. It is accepted, not started yet." });
    expect((await shown(byP.issueId, byP.runId))?.pendingRetry).toEqual({ kind: "accepted_not_started",
      summary: "Pat Example pressed Retry. It is accepted, not started yet." });
    // The hold clears; both start.
    expect((await spHold.resume()).status).toBeLessThan(300);
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: w.companyId, requestId: pReceipt!.id });
    const spRun = (await settled(w, spHold.receipt.id)).run, pRun = (await settled(w, pReceipt!.id)).run;
    expect(spRun && pRun, "both Retries started").toBeTruthy();
    // P's own Stop of the turn SP's press started: it works, and the run's record names the presser.
    const stopped = await call("POST", `/heartbeat-runs/${spRun!.id}/cancel`, await asPerson(w.P), {});
    expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300);
    const [afterStop] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, spRun!.id));
    expect(afterStop!.status).toBe("cancelled");
    expect(afterStop!.contextSnapshot).toMatchObject({ taskRetryPressedBy: { kind: "agent", agentId: w.SP, forUserId: w.P } });
    expect((await shown(bySP.issueId, spRun!.id))?.retriedBy).toMatchObject({ kind: "agent", agentName: "Pat's agent" });
    expect((await shown(byP.issueId, pRun!.id))?.retriedBy).toEqual({ kind: "person", personName: "Pat Example",
      summary: "Pat Example pressed Retry on the failed run. Paperclip did not retry it automatically." });
    // An automatic retry of the run SP's press started (the run automatic recovery writes: an automation run that
    // retries it and keeps the copied context).
    const [automatic] = await db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.B, issueId: bySP.issueId,
      status: "failed", finishedAt: new Date(), invocationSource: "automation", triggerDetail: "system", responsibleUserId: w.P,
      retryOfRunId: spRun!.id, contextSnapshot: { ...(afterStop!.contextSnapshot as Record<string, unknown>) } }).returning();
    expect((await shown(bySP.issueId, automatic!.id))?.retriedBy).toEqual({ kind: "automatic",
      summary: "Paperclip retried the failed run automatically; no person pressed Retry." });
    // The old receipt: P's started Retry as the earlier build wrote it (no presser on the receipt, the dispatch or the run).
    await db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry}', (payload->'taskRetry') - 'pressedBy')
      where id = ${pReceipt!.id}`);
    await db.execute(sql`update agent_wakeup_requests set payload = payload - 'taskRetryPressedBy' where id = (select wakeup_request_id from heartbeat_runs where id = ${pRun!.id})`);
    await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot - 'taskRetryPressedBy' where id = ${pRun!.id}`);
    expect((await shown(byP.issueId, pRun!.id))?.retriedBy).toEqual({ kind: "unknown", personName: "Pat Example",
      summary: "Retry was pressed for Pat Example. The record does not show who pressed it." });
  }, 180_000);

  it("person-directed work after a delegated Retry: the low-trust run keeps its task, is refused on another and for an own-message act", async () => {
    // Predicted before the run, from the code: on the predecessor SP's press is refused (no switch Retry there), so the
    // step fails at its set-up. On this build the run SP's press started keeps the exact-task authority that P's
    // assignment gave (human-directed-work.ts, unchanged), is refused on another task (not shown: 404), and is
    // refused an instruction edit, which needs P's own new message (authorization.ts, the full origin test).
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    await db.update(agents).set({ permissions: lowTrust(w),
      adapterConfig: { command: process.execPath, args: ["-e", "setTimeout(() => console.log('row31-retry-proof'), 20000)"], cwd: process.cwd() } }) // test-budget:allow-sleep: the builder's own process
      .where(eq(agents.id, w.B));
    // P assigns the task to the builder, signed in (backlog: the assignment is kept as P's direction).
    const created = await call("POST", `/companies/${w.companyId}/issues`, await asPerson(w.P),
      { title: "Fix the form", status: "backlog", assigneeAgentId: w.B });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const taskId = created.body.id as string;
    const [direction] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.companyId),
      eq(agentWakeupRequests.reason, "issue_human_assignment")));
    expect(direction).toMatchObject({ status: "completed", requestedByActorType: "user", requestedByActorId: w.P, runId: null });
    await db.update(issues).set({ status: "in_progress", responsibleUserId: w.P }).where(eq(issues.id, taskId));
    const [stopped] = await db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.B, issueId: taskId, status: "failed",
      finishedAt: new Date(), responsibleUserId: w.P, invocationSource: "assignment", contextSnapshot: { issueId: taskId },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
    const other = await stoppedTask(w);
    const pressed = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), taskId, stopped!.id);
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
    const run = await startedRun(w, (await rows(w, taskId)).receipts[0]!.id);
    expect(run?.status).toBe("running");
    const asRun = asAgent(w, w.B, run!.id, w.P);
    const onTask = await call("POST", `/issues/${taskId}/comments`, asRun, { body: "Progress on the form." });
    expect(onTask.status, JSON.stringify(onTask.body)).toBe(201);
    const onOther = await call("POST", `/issues/${other.issueId}/comments`, asRun, { body: "Progress elsewhere." });
    expect(onOther.status, "refused: the other task is not even shown to this run").toBe(404);
    const edit = await call("PUT", `/agents/${w.B}/instructions-bundle/file`, asRun, { path: "AGENTS.md", content: "# Builder\n", baseRevisionId: null });
    expect(edit.status, JSON.stringify(edit.body)).toBe(403);
    expect(JSON.stringify(edit.body)).toContain("Self-edits require a direct message");
    expect((await call("POST", `/heartbeat-runs/${run!.id}/cancel`, await asPerson(w.P), {})).status).toBeLessThan(300);
    // The old-receipt control for an instruction edit: P's own Retry, its records then made as the earlier build wrote
    // them (no presser). Its run is refused the edit too: no Retry makes his own new message, whoever pressed.
    const again = await stoppedTask(w);
    const own = await press(await asPerson(w.P), again.issueId, again.runId);
    expect([200, 202], JSON.stringify(own.body)).toContain(own.status);
    const [ownReceipt] = (await rows(w, again.issueId)).receipts;
    const ownRun = await startedRun(w, ownReceipt!.id);
    expect(ownRun?.status).toBe("running");
    await db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry}', (payload->'taskRetry') - 'pressedBy')
      where id = ${ownReceipt!.id}`);
    await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot - 'taskRetryPressedBy' where id = ${ownRun!.id}`);
    const oldEdit = await call("PUT", `/agents/${w.B}/instructions-bundle/file`, asAgent(w, w.B, ownRun!.id, w.P),
      { path: "AGENTS.md", content: "# Builder\n", baseRevisionId: null });
    expect(oldEdit.status, JSON.stringify(oldEdit.body)).toBe(403);
    expect(JSON.stringify(oldEdit.body)).toContain("Self-edits require a direct message");
    await call("POST", `/heartbeat-runs/${ownRun!.id}/cancel`, await asPerson(w.P), {});
  }, 150_000);

  it("a low-trust agent's instruction edit in the person's chat turn asks how his message was sent, and one from before that was recorded still counts", async () => {
    const w = await world();
    const { db } = server;
    await db.update(agents).set({ adapterConfig: { command: process.execPath,
      args: ["-e", "setTimeout(() => console.log('row31-retry-proof'), 60000)"], cwd: process.cwd() } }) // test-budget:allow-sleep: the agent's own process
      .where(eq(agents.id, w.B));
    const [chat] = await db.insert(issues).values({ companyId: w.companyId, title: "Chat", status: "in_progress",
      assigneeAgentId: w.B, conversationAgentId: w.B, conversationUserId: w.P, conversationState: "active" }).returning();
    const sent = await call("POST", `/issues/${chat!.id}/comments`, await asPerson(w.P),
      { body: "Update your AGENTS.md, please.", clientRequestId: randomUUID() });
    expect(sent.status, JSON.stringify(sent.body)).toBe(201);
    let run: typeof heartbeatRuns.$inferSelect | undefined;
    for (let step = 0; step < 300 && !(run?.startedAt && run.activeIdentityContextId && run.processPid); step++) {
      [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.agentId, w.B)));
      await delay(100);
    }
    expect(run?.status).toBe("running");
    // Only now: this box starts no low-trust run, and the edit's check reads the agent as it is at the edit.
    await db.update(agents).set({ permissions: lowTrust(w) }).where(eq(agents.id, w.B));
    const messageId = sent.body.id as string;
    const [saved] = await db.select({ mark: issueComments.senderCredential }).from(issueComments).where(eq(issueComments.id, messageId));
    expect(saved?.mark).toBe("session");
    let base: string | null = null;
    const edits: Array<[string | null, number]> = [];
    // The person's own session comes last again: what refused the edits in between was the mark, not the run.
    for (const credential of ["session", null, "cloud_support", "mcp_oauth", "board_key_limited", "session:changed", "session:stopped", "session"]) {
      await db.update(issueComments).set({ senderCredential: credential }).where(eq(issueComments.id, messageId));
      const edit = await call("PUT", `/agents/${w.B}/instructions-bundle/file`, asAgent(w, w.B, run!.id, w.P),
        { path: "AGENTS.md", content: `# Builder ${credential}\n`, baseRevisionId: base });
      edits.push([credential, edit.status]);
      if (edit.status === 200) base = (edit.body.revisionId ?? (edit.body.revision as { id?: string } | undefined)?.id ?? null) as string | null;
      else expect(JSON.stringify(edit.body)).toContain("Self-edits require a direct message");
    }
    expect(edits).toEqual([["session", 200], [null, 200], ["cloud_support", 403], ["mcp_oauth", 403], ["board_key_limited", 403],
      ["session:changed", 403], ["session:stopped", 403], ["session", 200]]);
    await call("POST", `/heartbeat-runs/${run!.id}/cancel`, await asPerson(w.P), {});
  }, 150_000);

  it("a scheduled retry is the latest attempt also when it has the same time as the run it repeats, whichever id is greater", async () => {
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const at = new Date();
    for (const retryIsGreater of [true, false]) {
      const [low, high] = [randomUUID(), randomUUID()].sort() as [string, string];
      const [runId, retryId] = retryIsGreater ? [low, high] : [high, low];
      const task = await stoppedTask(w, w.P, { id: runId, createdAt: at });
      await db.insert(heartbeatRuns).values({ id: retryId, companyId: w.companyId, agentId: w.B, issueId: task.issueId, status: "scheduled_retry",
        createdAt: at, retryOfRunId: runId, responsibleUserId: w.P, invocationSource: "automation", contextSnapshot: { issueId: task.issueId },
        scheduledRetryAt: new Date(Date.now() + 3_600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" });
      const old = await press(await asPerson(w.P), task.issueId, runId);
      expect(old.body, `the run before it, retry greater: ${retryIsGreater}`).toMatchObject({ stale: true, observedRunId: retryId });
      await refusedWith(w, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), { issueId: task.issueId, runId: retryId }, "retry_scheduled_not_delegable");
    }
  }, 120_000);

  it("T11(3a, 3b) on the grant path: a grant's press brings a scheduled retry forward as P's own does, and the record names the agent", async () => {
    // By the switch it is refused (T13, T11(3a)). A replay of the same request answers the first answer and brings nothing
    // forward again.
    const w = await world();
    const { db } = server;
    expect((await grant(w, w.P, w.X)).status).toBe(200);
    const scheduled = await stoppedTask(w, w.P, { status: "scheduled_retry", finishedAt: null,
      scheduledRetryAt: new Date(Date.now() + 3_600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" });
    const planned = await stoppedTask(w, w.P, { status: "scheduled_retry", finishedAt: null,
      scheduledRetryAt: new Date(Date.now() + 3_600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" });
    const [before] = await db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.B, status: "failed", responsibleUserId: w.P,
      contextSnapshot: { issueId: planned.issueId }, createdAt: new Date(Date.now() - 600_000), finishedAt: new Date(Date.now() - 500_000) }).returning();
    await db.update(heartbeatRuns).set({ retryOfRunId: before!.id }).where(eq(heartbeatRuns.id, planned.runId));
    const byGrant = await press(asAgent(w, w.X, await w.pressingRun(w.X, w.P), w.P), planned.issueId, planned.runId);
    expect(byGrant.status, JSON.stringify(byGrant.body)).toBe(202);
    const [brought] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, planned.runId));
    const [note] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, w.companyId),
      eq(activityLog.entityId, planned.issueId), eq(activityLog.action, "issue.scheduled_retry_retry_now")));
    expect(brought!.status).not.toBe("scheduled_retry");
    expect(brought!.contextSnapshot).toMatchObject({ retryNowRequestedByActorType: "agent", retryNowRequestedByActorId: w.X });
    expect(note!.details).toMatchObject({ source: "task_retry", pressedBy: { kind: "agent", agentId: w.X, forUserId: w.P, basis: "grant" } });
    const key = randomUUID();
    const own = await press(await asPerson(w.P), scheduled.issueId, scheduled.runId, key);
    expect([200, 202], JSON.stringify(own.body)).toContain(own.status);
    const advanced = async () => db.select().from(activityLog).where(and(eq(activityLog.companyId, w.companyId),
      eq(activityLog.entityId, scheduled.issueId), eq(activityLog.action, "issue.scheduled_retry_retry_now")));
    const first = await advanced();
    expect(first).toHaveLength(1);
    expect(first[0]).toMatchObject({ actorType: "user", actorId: w.P, details: { source: "task_retry", pressedBy: { kind: "person" } } });
    const replay = await press(await asPerson(w.P), scheduled.issueId, scheduled.runId, key);
    expect(replay.body.requestId).toBe(own.body.requestId);
    expect(await advanced(), "the replay brings nothing forward again").toHaveLength(1);
  }, 90_000);

  it("a stopped swarm: P's own recorded press starts it again; an old receipt and his agent's press do not", async () => {
    // Predicted from the code: the swarm counts only the run's own dispatch of a receipt that records the person's own
    // press. On the predecessor an old receipt (no presser) and a grant agent's press as P both start it again.
    const w = await world();
    const { db } = server;
    await instanceSettingsService(db).updateExperimental({ enableAntigravitySwarm: true });
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const [builder] = await db.select().from(agents).where(eq(agents.id, w.B));
    const swarmAgent = { ...builder!, adapterType: "paperclip_runner",
      adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-3.8-flash-low" } };
    const swarmTask = async () => {
      const task = await stoppedTask(w);
      const [comment] = await db.insert(issueComments).values({ companyId: w.companyId, issueId: task.issueId, authorType: "user",
        authorUserId: w.P, body: "two helpers" }).returning();
      await recordAntigravitySwarmRequest(db, { companyId: w.companyId, issueId: task.issueId, commentId: comment!.id, userId: w.P });
      const resolve = (runId: string, wakeReason: string) => resolveAntigravitySwarmRun(db, { companyId: w.companyId,
        issueId: task.issueId, runId, agent: swarmAgent, context: { issueId: task.issueId, wakeReason }, remote: false, planning: false });
      // The swarm ran once on the stopped run and the route failed it.
      expect(await resolve(task.runId, "issue_assigned")).toMatchObject({ request: expect.any(String) });
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "antigravity_swarm_unavailable" }).where(eq(heartbeatRuns.id, task.runId));
      return { ...task, resolve };
    };
    const pressed = async (task: { issueId: string; runId: string }, headers: Record<string, string>) => {
      const answer = await press(headers, task.issueId, task.runId);
      expect([200, 202], JSON.stringify(answer.body)).toContain(answer.status);
      const run = await startedRun(w, (await rows(w, task.issueId)).receipts[0]!.id);
      expect(run, "the Retry's run started").not.toBeNull();
      return run!;
    };
    // P's own press, as this build records it: the swarm starts again.
    const own = await swarmTask();
    const ownRun = await pressed(own, await asPerson(w.P));
    expect(await own.resolve(ownRun.id, "task_retry")).toMatchObject({ request: expect.any(String) });
    // The same press with its receipt as the earlier build wrote it (no presser): not a person's press here.
    const old = await swarmTask();
    const oldRun = await pressed(old, await asPerson(w.P));
    const [oldReceipt] = (await rows(w, old.issueId)).receipts;
    await db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry}', (payload->'taskRetry') - 'pressedBy')
      where id = ${oldReceipt!.id}`);
    await expect(old.resolve(oldRun.id, "task_retry")).rejects.toMatchObject({ code: "antigravity_swarm_unavailable" });
    // His main agent's press for him: not his own press either.
    const byAgent = await swarmTask();
    const agentRun = await pressed(byAgent, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P));
    await expect(byAgent.resolve(agentRun.id, "task_retry")).rejects.toMatchObject({ code: "antigravity_swarm_unavailable" });
    await instanceSettingsService(db).updateExperimental({ enableAntigravitySwarm: false });
  }, 120_000);

  it("a held task's waiting Retry: P's own recorded press is a person asking; an old receipt and his agent's press are not", async () => {
    // Predicted from the code: the fresh-continuation pass treats a waiting Retry as a person's request only when its
    // receipt records the person's own press. On the predecessor an old receipt (no presser) and a grant agent's press as P
    // both count as the person asking.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const asked = async (task: { issueId: string; runId: string }) => {
      const { personAsked } = interruptionEligibility({ now: new Date(), companyId: sql`${w.companyId}::uuid`,
        issueId: sql`${task.issueId}::uuid`, sourceRunId: sql`${task.runId}::uuid` });
      const [row] = await db.execute<{ person: boolean }>(sql`select ${personAsked} as person`);
      return row!.person;
    };
    // Both Retries wait behind the builder's pause (a real hold), so each stays a waiting receipt.
    const own = await stoppedTask(w), old = await stoppedTask(w), byAgent = await stoppedTask(w);
    const hold = await heldPress(w, await asPerson(w.P), own);
    const oldPress = await press(await asPerson(w.P), old.issueId, old.runId);
    expect([200, 202], JSON.stringify(oldPress.body)).toContain(oldPress.status);
    for (const task of [own, old]) {
      const [receipt] = (await rows(w, task.issueId)).receipts;
      expect(receipt).toMatchObject({ status: "deferred_issue_execution", runId: null });
    }
    expect(hold.receipt.payload).toMatchObject({ taskRetry: { pressedBy: { kind: "person" } } });
    expect(await asked(own), "P's own recorded press").toBe(true);
    const [oldReceipt] = (await rows(w, old.issueId)).receipts;
    await db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry}', (payload->'taskRetry') - 'pressedBy')
      where id = ${oldReceipt!.id}`);
    expect(await asked(old), "the same press as the earlier build wrote it").toBe(false);
    const agentPress = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), byAgent.issueId, byAgent.runId);
    expect([200, 202], JSON.stringify(agentPress.body)).toContain(agentPress.status);
    expect((await rows(w, byAgent.issueId)).receipts[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await asked(byAgent), "his agent's press for him").toBe(false);
    await call("POST", `/agents/${w.B}/resume`, await asPerson(w.P), {});
  }, 120_000);

  it("T17's pause rule and T11(7): a waiting press of his agent is not his own message; a task from a connected chat takes the press", async () => {
    // Predicted from the code: the pause keeps a person's own wake as his message (isPersonOwnWakeSql). P's own recorded
    // press waiting behind the builder's pause is his; SP's press for him is not, and neither is P's press as the earlier
    // build recorded it. On the predecessor SP's press is refused (set-up). A task bound to a connected chat: SP's press
    // is refused before anything is written (on the predecessor a grant agent is refused there too, by its own rule).
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const own = await stoppedTask(w), old = await stoppedTask(w), byAgent = await stoppedTask(w);
    const hold = await heldPress(w, await asPerson(w.P), own);
    const oldPress = await press(await asPerson(w.P), old.issueId, old.runId);
    expect([200, 202], JSON.stringify(oldPress.body)).toContain(oldPress.status);
    const [oldReceipt] = (await rows(w, old.issueId)).receipts;
    await db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry}', (payload->'taskRetry') - 'pressedBy')
      where id = ${oldReceipt!.id}`);
    const personsOwn = async (receiptId: string) => {
      const [row] = await db.select({ own: sql<boolean>`${isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`,
        companyId: sql`${agentWakeupRequests.companyId}`, requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`,
        requestedByActorId: sql`${agentWakeupRequests.requestedByActorId}`, payload: sql`${agentWakeupRequests.payload}`,
        idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` })}` }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receiptId));
      return row!.own;
    };
    expect(await personsOwn(hold.receipt.id), "P's own recorded press").toBe(true);
    expect(await personsOwn(oldReceipt!.id), "the same press as the earlier build recorded it").toBe(false);
    const agentPress = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), byAgent.issueId, byAgent.runId);
    expect([200, 202], JSON.stringify(agentPress.body)).toContain(agentPress.status);
    expect(await personsOwn((await rows(w, byAgent.issueId)).receipts[0]!.id), "his agent's press for him").toBe(false);
    await call("POST", `/agents/${w.B}/resume`, await asPerson(w.P), {});
    // T11(7): a task from a connected chat is a task like any other, by the switch and by a grant.
    for (const by of ["switch", "grant"] as const) {
      const connected = await stoppedTask(w);
      await db.update(issues).set({ originKind: "chat_channel" }).where(eq(issues.id, connected.issueId));
      if (by === "grant") expect((await grant(w, w.P, w.X)).status).toBe(200);
      const presser = by === "switch" ? w.SP : w.X;
      const pressed = await press(asAgent(w, presser, await w.pressingRun(presser, w.P), w.P), connected.issueId, connected.runId);
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
      const [receipt] = (await rows(w, connected.issueId)).receipts;
      expect(receipt!.payload).toMatchObject({ taskRetry: { pressedBy: { kind: "agent", agentId: presser, forUserId: w.P, basis: by } } });
      const { run } = await settled(w, receipt!.id);
      expect(run?.startedAt, by).toBeTruthy();
      expect((await untilEnded(run!.id)).responsibleUserId, by).toBe(w.P);
    }
  }, 120_000);

  /** A receipt's status and its wait's reason, once `done` holds for them (each step's own signal, one deadline). */
  async function receiptWhen(receiptId: string, done: (read: { status: string; reason: string | null }) => boolean) {
    let read = { status: "none", reason: null as string | null };
    for (let step = 0; step < 300; step++) {
      const [receipt] = await server.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receiptId));
      const wait = (receipt?.payload as Record<string, unknown> | null)?.executionWait as Record<string, unknown> | undefined;
      read = { status: receipt?.status ?? "none", reason: (wait?.reason as string | undefined) ?? null };
      if (done(read)) return read;
      await delay(100);
    }
    return read;
  }
  const runsFor = (w: World, receiptIds: string[]) => server.db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt,
    receipt: sql<string>`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, w.companyId),
      inArray(sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'`, receiptIds.length ? receiptIds : [randomUUID()])));

  it("T11(2d): an agent's press never replaces a person's declined request; it replaces only its own declined press", async () => {
    // Predicted from the code: on the predecessor SP's press is refused (no switch Retry there), and X, pressing by P's
    // grant as P, replaces P's declined request (a user-shaped new click). On this build X and SP each join P's request:
    // it stays, with its decline, and nothing of theirs starts. The control: SP's own declined press is replaced by SP's
    // next press, which starts.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    expect((await grant(w, w.P, w.X)).status).toBe(200);
    const membership = (status: string) => db.update(companyMemberships).set({ status, updatedAt: new Date() }).where(and(
      eq(companyMemberships.companyId, w.companyId), eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, w.P)));
    // P's own press waits behind the builder's pause. While P's membership is suspended the board (K) resumes the
    // builder, so the dispatch declines P's request for its requester's access; then P is active again.
    const task = await stoppedTask(w);
    const hold = await heldPress(w, await asPerson(w.P), task);
    expect(hold.receipt.payload).toMatchObject({ taskRetry: { pressedBy: { kind: "person", forUserId: w.P } } });
    await membership("suspended");
    expect((await call("POST", `/agents/${w.B}/resume`, await asPerson(w.K), {})).status).toBeLessThan(300);
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: w.companyId, requestId: hold.receipt.id });
    const declined = { status: "deferred_issue_execution", reason: "retry_authority_denied" };
    expect(await receiptWhen(hold.receipt.id, read => read.reason !== "agent.not_invokable"), "P's request declined").toEqual(declined);
    await membership("active");
    // X by P's grant, then SP by P's switch: each joins P's request and replaces nothing.
    for (const [agentId, label] of [[w.X, "X by the grant"], [w.SP, "SP by the switch"]] as const) {
      const answer = await press(asAgent(w, agentId, await w.pressingRun(agentId, w.P), w.P), task.issueId, task.runId);
      expect(answer.status, `${label}: ${JSON.stringify(answer.body)}`).toBe(202);
      expect(answer.body, label).toMatchObject({ requestId: hold.receipt.id, joined: true });
      expect(await receiptWhen(hold.receipt.id, () => true), `${label}: P's request is not replaced`).toEqual(declined);
    }
    const read = await rows(w, task.issueId);
    expect(read.outcomes.map(row => (row.details as Record<string, unknown>).outcome)).toEqual(["joined", "joined"]);
    expect(read.receipts.filter(row => row.id !== hold.receipt.id).map(row => row.status)).toEqual(["coalesced", "coalesced"]);
    expect(await runsFor(w, read.receipts.map(row => row.id)), "nothing started").toEqual([]);
    // The control: SP's own press, declined when P turned the switch off before its dispatch, is replaced by SP's next
    // press after P turned it on again; that press starts.
    const own = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    const spHold = await heldPress(w, asAgent(w, w.SP, spRun, w.P), own);
    expect((await switchTo(w, w.P, false)).status).toBe(200);
    expect((await spHold.resume()).status).toBeLessThan(300);
    expect(await receiptWhen(spHold.receipt.id, read => read.reason !== "agent.not_invokable"), "SP's press declined")
      .toEqual({ status: "deferred_issue_execution", reason: "retry_delegation_ended" });
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const again = await press(asAgent(w, w.SP, spRun, w.P), own.issueId, own.runId);
    expect(again.status, JSON.stringify(again.body)).toBe(202);
    expect(again.body.requestId).not.toBe(spHold.receipt.id);
    const [replaced] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, spHold.receipt.id));
    expect(replaced).toMatchObject({ status: "skipped", error: "task_retry_replaced" });
    expect(await startedRun(w, again.body.requestId as string), "SP's new press started").not.toBeNull();
  }, 180_000);

  it("T11(5b): a press keeps P's input as P gave it: a stranded accepted card restarts as P accepted it", async () => {
    // Predicted from the code: on the predecessor SP's press is refused (set-up). On this build SP's press on a turn
    // stopped after P accepted a card carries the card as P resolved it (task-retry.ts, the stranded card), and the
    // restarted run gets the card's own fields; the card row is unchanged. P's saved input on a connected chat: SP's
    // press is refused at the door and the saved input is left as it was (row 31 opens no chat).
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const [task] = await db.insert(issues).values({ companyId: w.companyId, title: "Ship the page", status: "in_progress",
      assigneeAgentId: w.B, responsibleUserId: w.P }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: task!.id,
      kind: "request_confirmation", status: "accepted", continuationPolicy: "wake_assignee", createdByAgentId: w.B,
      payload: { version: 1, prompt: "Ship the page?" }, result: { version: 1, outcome: "accepted" },
      resolvedByUserId: w.P, resolvedAt: new Date() } as typeof issueThreadInteractions.$inferInsert).returning();
    const [stopped] = await db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.B, issueId: task!.id,
      status: "cancelled", finishedAt: new Date(), responsibleUserId: w.P, invocationSource: "assignment",
      contextSnapshot: { issueId: task!.id, interactionId: card!.id, interactionStatus: "accepted" } }).returning();
    const pressed = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task!.id, stopped!.id);
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
    const [receipt] = (await rows(w, task!.id)).receipts;
    expect(receipt!.payload).toMatchObject({ taskRetry: { pressedBy: { kind: "agent", agentId: w.SP, forUserId: w.P },
      acceptedConfirmationOrigin: { interactionId: card!.id, interactionKind: "request_confirmation", interactionStatus: "accepted",
        resolvedByUserId: w.P } } });
    const run = await startedRun(w, receipt!.id);
    expect(run, "the restarted turn started").not.toBeNull();
    expect(run!.contextSnapshot).toMatchObject({ interactionId: card!.id, interactionStatus: "accepted",
      taskRetryPressedBy: { kind: "agent", agentId: w.SP, forUserId: w.P } });
    const [cardAfter] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card!.id));
    expect(cardAfter).toMatchObject({ status: "accepted", resolvedByUserId: w.P, resolvedByAgentId: null, resolvedForUserId: null });
  }, 120_000);

  it("T11(6): a saved result only is applied again with no run; a refused admission says refused; neither row says success", async () => {
    // Predicted from the code: on the predecessor SP's press is refused (set-up). On this build SP's press on a run whose
    // saved result ran out of finalization attempts applies that result again: 202, outcome "saved_result", no new run.
    // On a task on hold the press is counted and refused at admission: outcome "refused", no receipt, no run.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    // A native run of the builder for P whose accepted result could not be applied (as the finalization tests make it).
    const [task] = await db.insert(issues).values({ companyId: w.companyId, title: "Apply the result", status: "in_progress",
      assigneeAgentId: w.B, responsibleUserId: w.P, workMode: "standard" }).returning();
    const contractId = randomUUID(), runId = randomUUID(), sha = `row31-contract-${runId}`;
    await db.insert(completionContracts).values({ id: contractId, companyId: w.companyId, issueId: task!.id, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "phase6-v1", objective: "Apply the result", criteria: [{ id: "objective", requirement: "Applied" }] },
      canonicalSha256: sha, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.B, status: "running", runtimeMode: "native",
      runtimeModeReason: "persisted_before_kill_switch", nativeIssueId: task!.id, nativeSessionId: runId, runnerInstanceId: contractId,
      completionContractId: contractId, completionContractSha256: sha, responsibleUserId: w.P, contextSnapshot: { issueId: task!.id } });
    const port = new PaperclipControlPlanePort(db, { companyId: w.companyId, issueId: task!.id, runId, agentId: w.B, sessionId: runId,
      completionContractId: contractId, completionContractSha256: sha, sourceInstanceId: contractId,
      controlPlaneSourceInstanceId: `row31-control-${runId}` });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: { companyId: w.companyId, issueId: task!.id, runId,
      agentId: w.B, sessionId: runId }, sourceInstanceId: contractId });
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: `row31-result-${runId}` });
    // The cause that keeps it from being applied: the saved result's terminal state is unknown (as those tests break it).
    await db.execute(sql`update native_run_results set result_json = jsonb_set(result_json, '{terminal,runTerminalState}', '"unknown"')
      where run_id = ${runId}`);
    await db.insert(workspaceOperations).values({ companyId: w.companyId, heartbeatRunId: runId, issueId: task!.id,
      phase: "workspace_finalize", status: "succeeded" });
    for (let attempt = 0; attempt < 3; attempt += 1) {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      await reconcileNativeFinalizations(db, [runId]);
    }
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(coordinator, "the saved result ran out of attempts").toMatchObject({ phase: "terminal_failure",
      failureCode: "native_finalization_retry_exhausted" });
    const [finished] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(finished!.status).toBe("succeeded");
    const runCount = async (issueId: string) => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, w.companyId), sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.nativeIssueId} = ${issueId})`))).length;
    const before = await runCount(task!.id);
    const saved = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), task!.id, runId);
    expect(saved.status, JSON.stringify(saved.body)).toBe(202);
    expect(saved.body).toMatchObject({ savedResult: true });
    const savedRows = await rows(w, task!.id);
    expect(savedRows.outcomes.map(row => (row.details as Record<string, unknown>).outcome)).toEqual(["saved_result"]);
    expect(savedRows.receipts.map(row => ({ status: row.status, runId: row.runId,
      strategy: (row.payload as { taskRetry?: { strategy?: string } }).taskRetry?.strategy })))
      .toEqual([{ status: "coalesced", runId, strategy: "finalize_result" }]);
    expect(await runCount(task!.id), "no run is made up").toBe(before);
    // A refused admission: the task is on hold (P's own pause of it).
    const held = await stoppedTask(w);
    const hold = await call("POST", `/issues/${held.issueId}/tree-holds`, await asPerson(w.P), { mode: "pause", reason: "Wait for me" });
    expect(hold.status, JSON.stringify(hold.body)).toBeLessThan(300);
    const refused = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), held.issueId, held.runId);
    expect(refused.status, JSON.stringify(refused.body)).toBe(409);
    const refusedRows = await rows(w, held.issueId);
    expect(refusedRows.counts, "counted").toHaveLength(1);
    expect(refusedRows.outcomes.map(row => (row.details as Record<string, unknown>).outcome)).toEqual(["refused"]);
    expect([refusedRows.receipts.length, refusedRows.requested.length], "no receipt, no request row").toEqual([0, 0]);
    expect(await runCount(held.issueId), "no run").toBe(1);
  }, 150_000);

  it("T16(g): P is responsible but cannot read the task, and nothing else is wrong: refused, nothing written", async () => {
    // Predicted from the code: under the issue privacy mode "enforce", a task in a private channel that SP made and P is
    // not a member of is not shown to P (authorization.ts, the channel's privacy gate), though P is its responsible
    // member; SP reads it. SP's press for P is refused and nothing is written. The control: the same press on a task
    // outside the channel is 202. On the predecessor SP's press is refused (set-up).
    const before = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    try {
      const w = await world();
      const { db } = server;
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const [channel] = await db.insert(channels).values({ companyId: w.companyId, path: `private-${randomUUID().slice(0, 8)}`,
        visibility: "private", createdByAgentId: w.SP }).returning();
      const task = await stoppedTask(w);
      await db.update(issues).set({ channelId: channel!.id }).where(eq(issues.id, task.issueId));
      const spRun = await w.pressingRun(w.SP, w.P);
      const sp = asAgent(w, w.SP, spRun, w.P);
      // Read back: the columns name P only; P cannot read the task; SP can.
      const [columns] = await db.select({ responsible: issues.responsibleUserId, assigneeUser: issues.assigneeUserId,
        conversationUser: issues.conversationUserId }).from(issues).where(eq(issues.id, task.issueId));
      expect(columns).toEqual({ responsible: w.P, assigneeUser: null, conversationUser: null });
      expect((await call("GET", `/issues/${task.issueId}`, await asPerson(w.P))).status, "P cannot read the task").toBe(404);
      expect((await call("GET", `/issues/${task.issueId}`, asAgent(w, w.SP, spRun, null))).status, "SP reads it").toBe(200);
      const answer = await press(sp, task.issueId, task.runId);
      // P's own read, run for P at the door, refuses first: the task is not shown to P, so it is not shown for P.
      expect(answer.status, JSON.stringify(answer.body)).toBe(404);
      expect(answer.body).toEqual({ error: "Issue not found" });
      await nothingWritten(w, task.issueId);
      const control = await stoppedTask(w);
      const allowed = await press(sp, control.issueId, control.runId);
      expect(allowed.status, JSON.stringify(allowed.body)).toBe(202);
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
      else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = before;
    }
  }, 90_000);

  /** A stopped run for P on a task that names P as its responsible member, in a private channel that K and P may read. */
  async function taskInChannel(w: World) {
    const { db } = server;
    const [channel] = await db.insert(channels).values({ companyId: w.companyId, path: `private-${randomUUID().slice(0, 8)}`,
      visibility: "private", createdByUserId: w.K }).returning();
    const member = { companyId: w.companyId, channelId: channel!.id, subjectType: "user" };
    await db.insert(channelAccessMembers).values([{ ...member, subjectId: w.K }, { ...member, subjectId: w.P }]);
    const task = await stoppedTask(w);
    await db.update(issues).set({ channelId: channel!.id }).where(eq(issues.id, task.issueId));
    const loses = () => db.delete(channelAccessMembers).where(and(eq(channelAccessMembers.channelId, channel!.id), eq(channelAccessMembers.subjectId, w.P)));
    const regains = () => db.insert(channelAccessMembers).values({ ...member, subjectId: w.P });
    // What P and SP each get when they read the task, by its documents.
    const opens = async (sp: Record<string, string>) => ({
      person: (await call("GET", `/issues/${task.issueId}/documents`, await asPerson(w.P))).status,
      agent: (await call("GET", `/issues/${task.issueId}/documents`, sp)).status });
    return { task, loses, regains, opens };
  }
  /** Holds the task's row while `step` runs: the press passes the door, and its admission waits for the row. */
  async function whileTaskHeld(issueId: string, request: () => Promise<Answer>, step: () => Promise<unknown>) {
    let pending: Promise<Answer> | null = null;
    await server.db.transaction(async (tx) => {
      await tx.execute(sql`select id from issues where id = ${issueId} for update`);
      const [{ pid }] = await tx.execute(sql`select pg_backend_pid() as pid`) as unknown as Array<{ pid: number }>;
      let early: Answer | null = null;
      pending = request().then(answer => (early = answer));
      // Wait on the event itself: the admission is blocked on this row's lock (one deadline, far above the normal wait).
      const deadline = Date.now() + 30_000;
      for (;;) {
        const [blocked] = await server.db.execute(sql`select count(*)::int as n from pg_stat_activity
          where wait_event_type = 'Lock' and ${pid}::int = any(pg_blocking_pids(pid))`) as unknown as Array<{ n: number }>;
        if (blocked!.n > 0) break;
        if (early) throw new Error(`the press answered before its admission reached the task's row: ${JSON.stringify(early)}`);
        if (Date.now() > deadline) throw new Error("the press's admission never reached the task's row");
        await delay(50);
      }
      await step();
    });
    return pending!;
  }
  const runsOf = (issueId: string) => server.db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.issueId, issueId)).orderBy(asc(heartbeatRuns.id));

  it("a stopped run on a task that is P's and that P cannot open, but SP can: refused at the door, and again when P loses the read before admission", async () => {
    // Expected (written before the first run): the task names P as its responsible member, whatever P may read. At the door P's own read refuses, with nothing written. When P loses the channel after the door, the
    // admission reads it again under the task's lock: 403 `retry_person_cannot_open_task`, one count row, its outcome
    // "refused", no receipt, no `issue.retry_requested` and no run.
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    const { task, loses, regains, opens } = await taskInChannel(w);
    expect(await opens(sp)).toEqual({ person: 200, agent: 200 });
    await loses();
    expect(await opens(sp)).toEqual({ person: 404, agent: 200 });
    const door = await press(sp, task.issueId, task.runId);
    expect([door.status, door.body]).toEqual([404, { error: "Issue not found" }]);
    await nothingWritten(w, task.issueId);

    // Between the door and the admission.
    await regains();
    const late = await whileTaskHeld(task.issueId, () => press(sp, task.issueId, task.runId), loses);
    expect(late.status, JSON.stringify(late.body)).toBe(403);
    expect(late.body).toMatchObject({ details: { code: "retry_person_cannot_open_task", forUserId: w.P } });
    const read = await rows(w, task.issueId);
    expect(read.counts, "the press is counted, as every refusal at admission").toHaveLength(1);
    expect(read.outcomes.map(row => row.details)).toMatchObject([{ outcome: "refused", code: "retry_person_cannot_open_task" }]);
    expect({ requested: read.requested, receipts: read.receipts, dispatches: read.dispatches }).toEqual({ requested: [], receipts: [], dispatches: [] });
    expect(await runsOf(task.issueId)).toEqual([{ id: task.runId, status: "failed" }]);

    // The control: the same hold with the read back.
    await regains();
    const kept = await whileTaskHeld(task.issueId, () => press(sp, task.issueId, task.runId), async () => {});
    expect(kept.status, JSON.stringify(kept.body)).toBe(202);
    expect((await rows(w, task.issueId)).receipts).toHaveLength(1);
  }, 120_000);

  const CLOUD_TOKEN = "fixture-tenant-token";
  /** Runs `step` while the database holds an instance admin row for P, as on a cloud-managed server or as on any other. */
  async function withStoredAdminRole(w: World, cloudManaged: boolean, step: () => Promise<void>) {
    const before = process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN;
    if (cloudManaged) {
      process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN = CLOUD_TOKEN;
      // What such a server saves at its start, with nothing configured.
      setCloudRuntimeConfigSnapshot({ version: 1, revision: 0, config: null });
    }
    await server.db.insert(instanceUserRoles).values({ userId: w.P, role: "instance_admin" });
    try {
      await step();
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN;
      else process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN = before;
      if (cloudManaged) setCloudRuntimeConfigSnapshot(null);
      await server.db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, w.P));
    }
  }
  const storedAdminRoles = (w: World) => server.db.select({ role: instanceUserRoles.role }).from(instanceUserRoles)
    .where(eq(instanceUserRoles.userId, w.P));

  it.each([["any other server", false], ["a cloud-managed server", true]] as const)(
    "P's reach as an instance admin does not open a task for SP's press, on %s", async (_server, cloudManaged) => {
    // Expected (written before the first run): P is no member of the task's channel, and the database holds an instance
    // admin row for P. SP presses by P's own access in the company, so P's read at the door refuses as for a task that
    // does not exist: 404, with nothing written. Signed in, P opens the task as an instance admin; on a cloud-managed
    // server, where such a row is a leftover that counts for nothing, P's own sign-in gets a 404 and removes the row.
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    const { task, loses, regains, opens } = await taskInChannel(w);
    await loses();
    await withStoredAdminRole(w, cloudManaged, async () => {
      const refused = await press(sp, task.issueId, task.runId);
      expect([refused.status, refused.body]).toEqual([404, { error: "Issue not found" }]);
      await nothingWritten(w, task.issueId);
      expect(await storedAdminRoles(w)).toEqual([{ role: "instance_admin" }]);
      if (!cloudManaged) expect(await opens(sp)).toEqual({ person: 200, agent: 200 });
      else {
        const own = await call("GET", `/issues/${task.issueId}/documents`, { "x-paperclip-cloud-tenant-token": CLOUD_TOKEN,
          "x-paperclip-cloud-user-id": w.P, "x-paperclip-cloud-user-email": `${w.P}@example.test`,
          "x-paperclip-cloud-stack-id": "fixture-stack", "x-paperclip-cloud-stack-role": "member" });
        expect(own.status, JSON.stringify(own.body)).toBe(404);
        expect(await storedAdminRoles(w)).toEqual([]);
      }
      // The control: P a member of the channel.
      await regains();
      expect((await press(sp, task.issueId, task.runId)).status).toBe(202);
    });
  }, 120_000);

  it.each([["any other server", false], ["a cloud-managed server", true]] as const)(
    "P's stored instance admin role is no right to change the task for SP's waiting press, on %s", async (_server, cloudManaged) => {
    // Expected (written before the first run): a press is accepted while P is an owner and waits behind the builder's
    // pause; P is lowered to viewer meanwhile, and the database holds an instance admin row for P. Before the start P's
    // right to change the task is read first. For SP's press the row does not count: declined with
    // `retry_authority_denied`, no run, one count. Where P's own sign-in has that role, P's own press starts, as before.
    const waiting = async (by: "SP" | "P") => {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const task = await stoppedTask(w);
      const hold = await heldPress(w, by === "SP" ? asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P) : await asPerson(w.P), task);
      await server.db.update(companyMemberships).set({ membershipRole: "viewer" }).where(and(
        eq(companyMemberships.companyId, w.companyId), eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, w.P)));
      let outcome: Awaited<ReturnType<typeof settled>> | null = null;
      const byK = await asPerson(w.K);
      await withStoredAdminRole(w, cloudManaged, async () => {
        const resumed = await hold.resume(byK);
        expect(resumed.status, JSON.stringify(resumed.body)).toBeLessThan(300);
        outcome = await settled(w, hold.receipt.id);
        expect(await storedAdminRoles(w)).toEqual([{ role: "instance_admin" }]);
      });
      return { outcome: outcome as Awaited<ReturnType<typeof settled>> | null, counts: (await rows(w, task.issueId)).counts,
        runs: await runsOf(task.issueId), runId: task.runId };
    };
    const bySP = await waiting("SP");
    expect(bySP.outcome, "declined, no run").toEqual({ run: null, reason: "retry_authority_denied" });
    expect(bySP.counts, "counted once, at the press").toHaveLength(1);
    expect(bySP.runs).toEqual([{ id: bySP.runId, status: "failed" }]);
    if (cloudManaged) return;
    const byP = await waiting("P");
    expect(byP.outcome?.run?.startedAt, "P's own press started").toBeTruthy();
  }, 180_000);

  it("a waiting press on a task that P can no longer open does not start", async () => {
    // Expected (written before the first run): the press is accepted while P can open the task, and waits behind the
    // builder's pause. P loses the channel meanwhile; after the resume the press is declined, with no run and one count.
    const held = async (change: (at: Awaited<ReturnType<typeof taskInChannel>>) => Promise<unknown>) => {
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const at = await taskInChannel(w);
      const sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
      const hold = await heldPress(w, sp, at.task);
      await change(at);
      expect(await at.opens(sp)).toMatchObject({ agent: 200 });
      expect((await hold.resume()).status).toBeLessThan(300);
      const outcome = await settled(w, hold.receipt.id);
      return { outcome, counts: (await rows(w, at.task.issueId)).counts, runs: await runsOf(at.task.issueId), runId: at.task.runId };
    };
    const lost = await held(at => at.loses());
    expect(lost.outcome, "declined, no run").toEqual({ run: null, reason: "retry_delegation_ended" });
    expect(lost.counts, "counted once, at the press").toHaveLength(1);
    expect(lost.runs).toEqual([{ id: lost.runId, status: "failed" }]);
    // The control: P still reads it, and the same press starts.
    const control = await held(async () => undefined);
    expect(control.outcome.run?.startedAt, "the control's run started").toBeTruthy();
  }, 180_000);

  it("T17's returned person Retry: only P's own recorded press is his successful Retry; SP's press and an old receipt are not", async () => {
    // Predicted from the code: the returned-input reader (saved-receipt-authority.ts, explicitRetryAt, which
    // returnedPersonRetry and the saved cutoffs use) names a Retry's run "the person's successful Retry" only when the
    // run's own dispatch carries a receipt of the person's own recorded press. On the predecessor SP's press is refused
    // (set-up) and an old receipt (no presser) counts.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const started = async (task: { issueId: string; runId: string }, headers: Record<string, string>) => {
      const answer = await press(headers, task.issueId, task.runId);
      expect([200, 202], JSON.stringify(answer.body)).toContain(answer.status);
      const [receipt] = (await rows(w, task.issueId)).receipts;
      const run = await startedRun(w, receipt!.id);
      expect(run, "the Retry's run started").not.toBeNull();
      return { receipt: receipt!, run: run! };
    };
    const own = await stoppedTask(w), old = await stoppedTask(w), byAgent = await stoppedTask(w);
    const ownPress = await started(own, await asPerson(w.P));
    const oldPress = await started(old, await asPerson(w.P));
    const agentPress = await started(byAgent, asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P));
    // The old receipt: P's own started Retry as the earlier build wrote it (no presser on the receipt, the dispatch or the run).
    await db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry}', (payload->'taskRetry') - 'pressedBy')
      where id = ${oldPress.receipt.id}`);
    await db.execute(sql`update agent_wakeup_requests set payload = payload - 'taskRetryPressedBy' where id = ${oldPress.run.wakeupRequestId}`);
    await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot - 'taskRetryPressedBy' where id = ${oldPress.run.id}`);
    const reread = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const at = async (press: { run: { id: string } }, issueId: string) => explicitRetryAt(db, await reread(press.run.id), issueId);
    expect(await at(ownPress, own.issueId), "P's own recorded press").toBe(ownPress.receipt.requestedAt.toISOString());
    expect(await at(agentPress, byAgent.issueId), "SP's press for P").toBeUndefined();
    expect(await at(oldPress, old.issueId), "the old receipt").toBeUndefined();
  }, 120_000);

  it("T12b: P's own chat stays closed to his main agent's press; P's own press on the same turn is accepted", async () => {
    // Expected: SP, from its own running run for P with P's switch on and confirmed, presses Retry on P's own chat with
    // SP: 403 "Only the conversation owner can retry a chat run" (the route's chat refusal), and nothing is written (no
    // count, outcome, receipt or `issue.retry_requested`; no run). Control: P's own press on the same turn: 202.
    // Predecessor 54f04b96: SP's press is 403 there too, since no agent's press on a chat is accepted; there it is the
    // board-only refusal (no owner pass, and SP holds no grant), so the case fails there on the message only.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    // P's own chat with SP, with SP's stopped turn that ran for P.
    const chat = await stoppedTask(w, w.P, { agentId: w.SP, invocationSource: "on_demand" });
    await db.update(issues).set({ conversationAgentId: w.SP, conversationUserId: w.P, conversationState: "active" })
      .where(eq(issues.id, chat.issueId));
    const [read] = await db.select({ agentId: issues.conversationAgentId, userId: issues.conversationUserId,
      assignee: issues.assigneeAgentId }).from(issues).where(eq(issues.id, chat.issueId));
    expect(read).toEqual({ agentId: w.SP, userId: w.P, assignee: w.SP });
    const runsBefore = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, chat.issueId));
    const bySP = await press(asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P), chat.issueId, chat.runId);
    expect(bySP.status, JSON.stringify(bySP.body)).toBe(403);
    expect(bySP.body).toMatchObject({ error: "Only the conversation owner can retry a chat run" });
    await nothingWritten(w, chat.issueId);
    const runsAfter = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, chat.issueId));
    expect(runsAfter).toEqual(runsBefore);
    // Control: P's own press on the same turn.
    const byP = await press(await asPerson(w.P), chat.issueId, chat.runId);
    expect(byP.status, JSON.stringify(byP.body)).toBe(202);
    expect((await rows(w, chat.issueId)).counts).toEqual([]);
  }, 90_000);

  it("P a viewer: his main agent's press is refused even when company access only logs denials, and a held press does not start", async () => {
    // Expected (written before the first run): P's switch on and confirmed, then P lowered to viewer, with the company
    // access gate only logging denials (PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE=shadow, restored after the case). SP presses
    // from its own running run for P: 403 `retry_person_viewer_or_inactive`, and nothing is written (no count, outcome,
    // `issue.retry_requested` or receipt; the task's runs read back unchanged). Control: P an owner again, the same press
    // is 202. After a hold: SP's press is accepted while P is an owner and waits behind the builder's pause; P is lowered
    // to viewer during the hold; after the resume the dispatch declines it with no run and one count. The dispatch reads
    // P's own change right first (task-retry.ts, taskRetryMutationAllowed), which refuses a viewer whatever that mode
    // says, so the decline names `retry_authority_denied`.
    const before = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
    process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = "shadow";
    try {
      const { db } = server;
      const lower = async (w: World, membershipRole: "viewer" | "owner") => {
        const membership = and(eq(companyMemberships.companyId, w.companyId), eq(companyMemberships.principalType, "user"),
          eq(companyMemberships.principalId, w.P));
        await db.update(companyMemberships).set({ membershipRole }).where(membership);
        expect(await db.select({ role: companyMemberships.membershipRole, status: companyMemberships.status })
          .from(companyMemberships).where(membership)).toEqual([{ role: membershipRole, status: "active" }]);
      };
      const taskRuns = (issueId: string) => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
        .from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(asc(heartbeatRuns.id));

      // At the door.
      const w = await world();
      expect((await switchTo(w, w.P, true)).status).toBe(200);
      const task = await stoppedTask(w);
      const sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
      await lower(w, "viewer");
      const runsBefore = await taskRuns(task.issueId);
      expect(runsBefore).toEqual([{ id: task.runId, status: "failed" }]);
      const refused = await press(sp, task.issueId, task.runId);
      expect(refused.status, JSON.stringify(refused.body)).toBe(403);
      expect(refused.body).toMatchObject({ details: { code: "retry_person_viewer_or_inactive", forUserId: w.P } });
      await nothingWritten(w, task.issueId);
      expect(await taskRuns(task.issueId)).toEqual(runsBefore);
      // Control: P an owner again.
      await lower(w, "owner");
      const accepted = await press(sp, task.issueId, task.runId);
      expect(accepted.status, JSON.stringify(accepted.body)).toBe(202);

      // After a hold: accepted while P is an owner, P lowered to viewer before the dispatch.
      const h = await world();
      expect((await switchTo(h, h.P, true)).status).toBe(200);
      const held = await stoppedTask(h);
      const spRun = await h.pressingRun(h.SP, h.P);
      const hold = await heldPress(h, asAgent(h, h.SP, spRun, h.P), held);
      await lower(h, "viewer");
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, spRun));
      // K, an owner, resumes the builder (a viewer cannot), then the sweep's own call for the receipt.
      const resumed = await call("POST", `/agents/${h.B}/resume`, await asPerson(h.K), {});
      expect(resumed.status, JSON.stringify(resumed.body)).toBeLessThan(300);
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: h.companyId, requestId: hold.receipt.id });
      let outcome: { run: unknown; reason: string | null } = { run: null, reason: null };
      for (let step = 0; step < 300; step++) {
        const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, hold.receipt.id));
        const wait = (receipt?.payload as Record<string, unknown> | null)?.executionWait as Record<string, unknown> | undefined;
        const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, h.companyId),
          sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${hold.receipt.id}`));
        const reason = (wait?.reason as string | undefined) ?? null;
        if (run || (reason && reason !== "agent.not_invokable")) {
          outcome = { run: run ?? null, reason };
          break;
        }
        await delay(100);
      }
      expect(outcome, "declined, no run").toEqual({ run: null, reason: "retry_authority_denied" });
      const read = await rows(h, held.issueId);
      expect(read.counts, "counted once, at the press").toHaveLength(1);
      expect(await taskRuns(held.issueId)).toEqual([{ id: held.runId, status: "failed" }]);
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
      else process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = before;
    }
  }, 240_000);

  it("a stored API key of P's main agent that names the agent's live run presses nothing; the run's own token does", async () => {
    // Expected (written before the first run): P makes the key on the agent's page, so it acts for P. With no run it is
    // refused as before. With the id of SP's live run in the header, every other condition holds, but a key only names the
    // run: 403 `retry_run_not_running`, nothing written. The control is the same run's own token: 202.
    const w = await world();
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const keyOf = async (agentId: string) => {
      const made = await call("POST", `/agents/${agentId}/keys`, await asPerson(w.P), { name: "A stored key" });
      expect(made.status, JSON.stringify(Object.keys(made.body))).toBe(201);
      return { Authorization: `Bearer ${String(made.body.token)}` };
    };
    const naming = (key: Record<string, string>, runId: string) => ({ ...key, "X-Paperclip-Run-Id": runId });
    const task = await stoppedTask(w);
    const spRun = await w.pressingRun(w.SP, w.P);
    const key = await keyOf(w.SP);
    const noRun = await press(key, task.issueId, task.runId);
    expect([noRun.status, noRun.body]).toEqual([401, { error: "Agent run id required" }]);
    await refusedWith(w, naming(key, spRun), task, "retry_run_not_running");
    expect(await runsOf(task.issueId)).toEqual([{ id: task.runId, status: "failed" }]);
    const control = await press(asAgent(w, w.SP, spRun, w.P), task.issueId, task.runId);
    expect(control.status, JSON.stringify(control.body)).toBe(202);
    // The grant path is as before: a stored key of an agent that is nobody's main agent still presses by P's grant.
    expect((await grant(w, w.P, w.X)).status).toBe(200);
    const byGrant = await stoppedTask(w);
    const byX = await press(naming(await keyOf(w.X), await w.pressingRun(w.X, w.P)), byGrant.issueId, byGrant.runId);
    expect(byX.status, JSON.stringify(byX.body)).toBe(202);
    expect((await rows(w, byGrant.issueId)).counts[0]).toMatchObject({ actorId: w.X, details: { basis: "grant", forUserId: w.P } });
  }, 120_000);

  it("whose task: an assignment to P alone does not make it P's; the responsible member does, unless the task also names K", async () => {
    // Expected (written before the first run): a task that is only assigned to P, with no responsible member, is refused
    // with `task_owner_not_shown` and nothing written. Named as its responsible member, P's agent presses it, assigned to P
    // too or not. A task that names P as responsible and K as its assignee is refused as another person's.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    const naming = async (columns: { responsibleUserId: string | null; assigneeUserId: string | null }) => {
      const task = await stoppedTask(w, null);
      await db.update(issues).set(columns).where(eq(issues.id, task.issueId));
      return task;
    };
    await refusedWith(w, sp, await naming({ responsibleUserId: null, assigneeUserId: w.P }), "task_owner_not_shown");
    await refusedWith(w, sp, await naming({ responsibleUserId: null, assigneeUserId: w.K }), "task_answers_to_another_person");
    await refusedWith(w, sp, await naming({ responsibleUserId: w.P, assigneeUserId: w.K }), "task_answers_to_another_person");
    for (const assigneeUserId of [null, w.P]) {
      const own = await naming({ responsibleUserId: w.P, assigneeUserId });
      const accepted = await press(sp, own.issueId, own.runId);
      expect(accepted.status, JSON.stringify(accepted.body)).toBe(202);
    }
  }, 90_000);

  it("P's main agent presses from a native run through its own API tool, with that run's token", async () => {
    // Expected (written before the first run): a native run gets no key of its own; its API tool signs each call with a
    // token made for that run. So the rule that only the run's own token counts leaves this road open: 202, a receipt that
    // names the native run as the press's own, and the Retry's run starts for P.
    const w = await world();
    const { db } = server;
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const task = await stoppedTask(w);
    const runId = await w.pressingRun(w.SP, w.P);
    const [run] = await db.select({ issueId: heartbeatRuns.issueId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const issueId = run!.issueId!;
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).where(eq(agents.id, w.SP));
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await initializeRunIdentity(db, { companyId: w.companyId, runId, issueId, responsibleUserId: w.P, cause: "instruction" });
    const tools = new PaperclipRunnerToolAuthority(db, { companyId: w.companyId, agentId: w.SP, issueId, runId,
      apiUrl: server.apiUrl, storage: server.storage, apiToolsEnabled: true });
    const answer = await tools.execute({ tool: "call_api", callId: randomUUID(), arguments: { operationId: "POST /api/issues/{id}/retry",
      pathParams: { id: task.issueId }, body: { idempotencyKey: randomUUID(), observedRunId: task.runId } } });
    expect(answer, JSON.stringify(answer)).toMatchObject({ ok: true, status: 202, data: { accepted: true } });
    const read = await rows(w, task.issueId);
    expect(read.counts).toHaveLength(1);
    expect(read.receipts).toHaveLength(1);
    expect(read.receipts[0]).toMatchObject({ requestedByActorId: w.P,
      payload: { taskRetry: { pressedBy: { kind: "agent", agentId: w.SP, runId, forUserId: w.P, basis: "switch" } } } });
    expect((await startedRun(w, read.receipts[0]!.id))?.responsibleUserId).toBe(w.P);
  }, 90_000);

  /**
   * The two Known limits: a task that was K's and names P by the time SP presses. The set-up is the real road: SP gives
   * the task to the builder in its own run for P, and the server runs the builder, whose process fails.
   */
  async function handedToBuilder(columns: (w: World) => Partial<typeof issues.$inferInsert>, give: (at: { w: World;
    sp: Record<string, string>; issueId: string }) => Promise<void>) {
    const { db } = server;
    const w = await world();
    // P is the company's default person: the one a run works for when nothing else names one.
    await db.update(companies).set({ defaultResponsibleUserId: w.P }).where(eq(companies.id, w.companyId));
    await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", "process.exit(1)"], cwd: process.cwd() } })
      .where(eq(agents.id, w.B));
    expect((await switchTo(w, w.P, true)).status).toBe(200);
    const [task] = await db.insert(issues).values({ companyId: w.companyId, title: "Kim's page", status: "todo",
      assigneeUserId: w.K, createdByUserId: w.K, ...columns(w) }).returning();
    const issueId = task!.id;
    const sp = asAgent(w, w.SP, await w.pressingRun(w.SP, w.P), w.P);
    /** The builder's next stopped run on the task after `seen`, with the person it ran for and why. */
    const stoppedAfter = async (seen: string[]) => {
      for (let step = 0; step < 400; step++) {
        const [run] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, agentId: heartbeatRuns.agentId,
          forUserId: heartbeatRuns.responsibleUserId, startedAt: heartbeatRuns.startedAt,
          cause: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'executionIdentityCause'` }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.issueId, issueId)).orderBy(sql`${heartbeatRuns.createdAt} desc`).limit(1);
        if (run && !seen.includes(run.id) && run.status === "failed") return run;
        await delay(100);
      }
      throw new Error("the builder's run did not stop");
    };
    const named = async () => (await db.select({ responsible: issues.responsibleUserId, assigneeUser: issues.assigneeUserId,
      assigneeAgent: issues.assigneeAgentId }).from(issues).where(eq(issues.id, issueId)))[0];
    await give({ w, sp, issueId });
    return { w, sp, issueId, stoppedAfter, named };
  }
  /** SP's press on `runId` is refused while P cannot open the task and while P cannot change it; else it is taken, and the
   * run it starts works for the stopped run's own person. */
  async function pressedForItsPerson(at: Awaited<ReturnType<typeof handedToBuilder>>, stopped: { id: string; forUserId: string | null }) {
    const { db } = server;
    const { w, sp, issueId } = at;
    const [channel] = await db.insert(channels).values({ companyId: w.companyId, path: `private-${randomUUID().slice(0, 8)}`,
      visibility: "private", createdByUserId: w.K }).returning();
    await db.update(issues).set({ channelId: channel!.id }).where(eq(issues.id, issueId));
    const unopened = await press(sp, issueId, stopped.id);
    expect([unopened.status, unopened.body], "P cannot open it").toEqual([404, { error: "Issue not found" }]);
    await db.update(issues).set({ channelId: null }).where(eq(issues.id, issueId));
    const role = (membershipRole: string) => db.update(companyMemberships).set({ membershipRole }).where(and(
      eq(companyMemberships.companyId, w.companyId), eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, w.P)));
    await role("viewer");
    await refusedWith(w, sp, { issueId, runId: stopped.id }, "retry_person_viewer_or_inactive");
    await role("owner");
    const taken = await press(sp, issueId, stopped.id);
    expect(taken.status, JSON.stringify(taken.body)).toBe(202);
    const [receipt] = (await rows(w, issueId)).receipts;
    const retried = await startedRun(w, receipt!.id);
    expect({ stoppedRanFor: stopped.forUserId, retriedRunsFor: retried?.responsibleUserId }).toEqual({ stoppedRanFor: w.P, retriedRunsFor: w.P });
  }

  it("Known limit: K's task that a run filled in with the company's default person; its first run is not retried, a later one is", async () => {
    // Expected (written before the first run): K's task has no responsible member. SP gives it to the builder; the
    // builder's first run works for P only as the company's default person, and writes P in as the responsible member. SP's
    // press on that run is refused with `retry_attempt_not_eligible`, nothing written. SP's comment starts a second run,
    // for P as the responsible member; SP's press on that one is taken, and its run works for P too.
    const at = await handedToBuilder(() => ({}), async ({ w, sp, issueId }) => {
      const given = await call("PATCH", `/issues/${issueId}`, sp, { assigneeUserId: null, assigneeAgentId: w.B });
      expect(given.status, JSON.stringify(given.body)).toBe(200);
    });
    const { w, sp, issueId } = at;
    const first = await at.stoppedAfter([]);
    expect(first).toMatchObject({ agentId: w.B, forUserId: w.P, cause: "company_default" });
    expect(await at.named()).toEqual({ responsible: w.P, assigneeUser: null, assigneeAgent: w.B });
    await refusedWith(w, sp, { issueId, runId: first.id }, "retry_attempt_not_eligible");
    const comment = await call("POST", `/issues/${issueId}/comments`, sp, { body: "Please try again." });
    expect(comment.status, JSON.stringify(comment.body)).toBe(201);
    const second = await at.stoppedAfter([first.id]);
    expect(second).toMatchObject({ agentId: w.B, forUserId: w.P, cause: null });
    await pressedForItsPerson(at, second);
  }, 180_000);

  it("Known limit: P's task that K was assigned to; after SP clears K's assignment, the builder's new stopped run is retried", async () => {
    // Expected (written before the first run): the task names P as responsible and K as its assignee. SP clears K's
    // assignment and gives the task to the builder. No column names K any more, so SP's press on the builder's new stopped
    // run is taken, and its run works for P, as the stopped one did.
    const at = await handedToBuilder(w => ({ responsibleUserId: w.P }), async ({ w, sp, issueId }) => {
      for (const change of [{ assigneeUserId: null }, { assigneeAgentId: w.B }]) {
        const changed = await call("PATCH", `/issues/${issueId}`, sp, change);
        expect(changed.status, JSON.stringify(changed.body)).toBe(200);
      }
    });
    const stopped = await at.stoppedAfter([]);
    expect(stopped).toMatchObject({ agentId: at.w.B, forUserId: at.w.P, cause: null });
    expect(await at.named()).toEqual({ responsible: at.w.P, assigneeUser: null, assigneeAgent: at.w.B });
    await pressedForItsPerson(at, stopped);
  }, 180_000);

  /** The task's runs that a Retry's own dispatch started, and those started straight from its receipt by any other road. */
  async function startedBy(issueId: string, receiptId: string) {
    const runs = await server.db.select({ id: heartbeatRuns.id, wake: heartbeatRuns.wakeupRequestId, forUserId: heartbeatRuns.responsibleUserId,
      context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    return { dispatched: runs.filter(run => run.context?.taskRetryRequestId === receiptId), promoted: runs.filter(run => run.wake === receiptId) };
  }
  /** No run is live on the task and none holds it, for a while. */
  async function atRest(issueId: string) {
    let still = 0;
    for (let step = 0; step < 600 && still < 15; step++) {
      const [task] = await server.db.select({ held: issues.executionRunId }).from(issues).where(eq(issues.id, issueId));
      const live = await runsOf(issueId);
      still = !task?.held && !live.some(run => ["queued", "running"].includes(run.status)) ? still + 1 : 0;
      await delay(100);
    }
    expect(still, "the task came to rest").toBe(15);
  }
  const builderRuns = (w: World, script: string) => server.db.update(agents).set({ adapterConfig: { command: process.execPath,
    args: ["-e", script], cwd: process.cwd() } }).where(eq(agents.id, w.B));
  /** The builder's next process stays until the test ends it, then exits with `code`. */
  async function builderRunsUntilEnded(w: World, code: number) {
    const file = join(tmpdir(), `builder-${randomUUID()}`);
    onTestFinished(() => rm(file, { force: true }));
    await builderRuns(w, `const fs = require("node:fs"); setInterval(() => fs.existsSync(${JSON.stringify(file)}) && process.exit(${code}), 25)`);
    return () => writeFile(file, "");
  }

  /**
   * A press on a run that has stopped and still holds its task: the receipt waits for the run's release, and the release
   * hands the task's next saved request on. The finishing run is held at the event it writes just before it releases.
   */
  async function pressWhileRunReleases(basis: "switch" | "grant", change: (w: World) => Promise<unknown>) {
    const { db } = server;
    let end = async () => {};
    const at = await handedToBuilder(w => ({ responsibleUserId: w.P, assigneeUserId: null }), async ({ w, sp, issueId }) => {
      end = await builderRunsUntilEnded(w, 1);
      const given = await call("PATCH", `/issues/${issueId}`, sp, { assigneeAgentId: w.B });
      expect(given.status, JSON.stringify(given.body)).toBe(200);
    });
    const { w, issueId } = at;
    if (basis === "grant") expect((await grant(w, w.P, w.X)).status).toBe(200);
    const presser = basis === "switch" ? at.sp : asAgent(w, w.X, await w.pressingRun(w.X, w.P), w.P);
    const hold = 1905;
    await db.execute(sql.raw(`create or replace function hold_finishing_run() returns trigger language plpgsql as
      $$ begin perform pg_advisory_xact_lock_shared(${hold}); return new; end $$`));
    await db.execute(sql`create or replace trigger hold_finishing_run before insert on heartbeat_run_events for each row
      when (new.event_type = 'run.presentation.resolved') execute function hold_finishing_run()`);
    const receiptId = await db.transaction(async (tx) => {
      await tx.execute(sql`select pg_advisory_xact_lock(${hold})`);
      await end();
      const stopped = await at.stoppedAfter([]);
      const [task] = await db.select({ held: issues.executionRunId }).from(issues).where(eq(issues.id, issueId));
      expect(task!.held, "the stopped run still holds the task").toBe(stopped.id);
      // Not invokable for the moment of the press only, so that its first dispatch leaves the receipt waiting.
      const [builder] = await db.select({ status: agents.status }).from(agents).where(eq(agents.id, w.B));
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, w.B));
      const pressed = await press(presser, issueId, stopped.id);
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
      const [receipt] = (await rows(w, issueId)).receipts;
      expect(receipt).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await db.update(agents).set({ status: builder!.status }).where(eq(agents.id, w.B));
      await builderRuns(w, "process.exit(0)");
      await change(w);
      return receipt!.id;
    }).finally(() => db.execute(sql`drop trigger hold_finishing_run on heartbeat_run_events`));
    await atRest(issueId);
    // The server's deferred-receipt sweep, as in `heldPress`.
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: w.companyId, requestId: receiptId });
    const outcome = await settled(w, receiptId);
    await atRest(issueId);
    return { w, issueId, outcome, ...await startedBy(issueId, receiptId) };
  }

  it("a press on a run that still releases its task starts by the Retry's own dispatch, which reads the basis again", async () => {
    // Expected (written before the first run): with nothing changed the Retry starts once, by its own dispatch, for P, and
    // the run view names the agent. With P's switch off, or the grant gone, before the release, no road starts it.
    for (const basis of ["switch", "grant"] as const) {
      const control = await pressWhileRunReleases(basis, async () => undefined);
      expect.soft(control.promoted.length, `${basis}: no run straight from the receipt`).toBe(0);
      expect.soft(control.dispatched, basis).toMatchObject([{ forUserId: control.w.P }]);
      const view = await call("GET", `/issues/${control.issueId}/runs`, await asPerson(control.w.P));
      const shown = view.body as unknown as Array<Record<string, unknown>>;
      const started = (control.dispatched[0] ?? control.promoted[0])!.id;
      expect.soft(shown.find(run => run.runId === started)?.retriedBy, `${basis}: the run view`).toMatchObject({ kind: "agent" });
      const ended = await pressWhileRunReleases(basis, w => basis === "switch" ? switchTo(w, w.P, false)
        : server.db.delete(principalPermissionGrants).where(and(eq(principalPermissionGrants.companyId, w.companyId),
          eq(principalPermissionGrants.principalId, w.X), eq(principalPermissionGrants.permissionKey, "tasks:retry"))));
      expect.soft([ended.promoted.length, ended.dispatched.length], `${basis}: ended, no run`).toEqual([0, 0]);
      expect.soft(ended.outcome, `${basis}: ended`).toEqual({ run: null, reason: "retry_delegation_ended" });
    }
  }, 300_000);

  it("a press that waits is ended by a newer run; a message that comes meanwhile gets its own run, and the server's follow-up comes", async () => {
    // Expected (written before the first run): the press waits behind the builder's pause (with P's switch on, or off by
    // then, or by a grant), or was declined already because the switch is off. Another owner's message starts a run; P
    // writes while it is live. When that run ends, the press is not the latest attempt any more: it ends as superseded and
    // starts nothing. P's message was saved on its own, not inside the press, and gets one run. The server's follow-up on
    // a run that left the task open comes too: nothing is counted as still waiting.
    const { db } = server;
    for (const input of [{ label: "switch on" }, { label: "switch off", off: true }, { label: "declined before", off: true, declined: true },
      { label: "grant", grant: true }, { label: "swept while the newer run is live", swept: true }]) {
      const { label } = input;
      const at = await handedToBuilder(w => ({ responsibleUserId: w.P, assigneeUserId: null }), async ({ w, sp, issueId }) => {
        const given = await call("PATCH", `/issues/${issueId}`, sp, { assigneeAgentId: w.B });
        expect(given.status, JSON.stringify(given.body)).toBe(200);
      });
      const { w, issueId } = at;
      const stopped = await at.stoppedAfter([]);
      await atRest(issueId);
      if (input.grant) expect((await grant(w, w.P, w.X)).status).toBe(200);
      const presser = input.grant ? asAgent(w, w.X, await w.pressingRun(w.X, w.P), w.P) : at.sp;
      const end = await builderRunsUntilEnded(w, 0);
      const hold = await heldPress(w, presser, { issueId, runId: stopped.id });
      const receipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, hold.receipt.id)))[0]!;
      // The server's deferred-receipt sweep, as in `heldPress`.
      const sweep = () => heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: w.companyId, requestId: hold.receipt.id });
      const ended = { status: "skipped", error: "task_retry_superseded", runId: null, requestedByActorId: w.P };
      const byK = await asPerson(w.K);
      if (input.off) expect((await switchTo(w, w.P, false)).status).toBe(200);
      if (input.declined) {
        await hold.resume(byK);
        expect(await settled(w, hold.receipt.id)).toEqual({ run: null, reason: "retry_delegation_ended" });
      } else expect((await call("POST", `/agents/${w.B}/resume`, byK, {})).status).toBeLessThan(300);
      const say = async (headers: Record<string, string>, body: string) => {
        const said = await call("POST", `/issues/${issueId}/comments`, headers, { body });
        expect(said.status, JSON.stringify(said.body)).toBe(201);
        return String((said.body as Record<string, unknown>).id);
      };
      const reading = async (commentId: string) => (await db.select({ status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot })
        .from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)))
        .filter(run => (run.context?.wakeCommentIds as string[] | undefined)?.includes(commentId));
      const kims = await say(byK, "Please look at the page.");
      for (let step = 0; step < 300 && (await reading(kims))[0]?.status !== "running"; step++) await delay(50);
      expect((await reading(kims)).map(run => run.status), `${label}: the other owner's message started a run`).toEqual(["running"]);
      if (input.swept) {
        await sweep();
        expect.soft(await receipt(), `${label}: ended by its own dispatch, not declined as if the switch had changed`).toMatchObject(ended);
      }
      const own = await say(await asPerson(w.P), "And the footer, please.");
      await end();
      await atRest(issueId);
      expect.soft(JSON.stringify((await receipt()).payload), `${label}: P's message is not inside the press`).not.toContain(own);
      await sweep();
      await atRest(issueId);
      expect.soft(await receipt(), label).toMatchObject(ended);
      const started = await startedBy(issueId, hold.receipt.id);
      expect.soft([started.promoted.length, started.dispatched.length], `${label}: no road started the press`).toEqual([0, 0]);
      expect.soft(await reading(own), `${label}: P's message got its run`).toHaveLength(1);
      const followUps = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId),
        sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'issue_disposition_repair'`));
      expect.soft(followUps.length, `${label}: the server's follow-up came`).toBeGreaterThan(0);
    }
  }, 300_000);

  it("the server's own Retry after a restart reads as automatic, with its mark that no input was saved", async () => {
    // Expected (written before the first run): the Retry that the server asks for after a restart, for P, on a task with no
    // saved input. Its receipt keeps both marks, that the server began it and that no input was saved, and names no
    // presser. No reader takes it for a press: the activity row is the server's, nothing is shown as pressed while it is
    // waiting, the started run reads "automatic", and neither the receipt nor its dispatch is P's own wake.
    const w = await world();
    const { db } = server;
    const task = await stoppedTask(w);
    const heartbeat = heartbeatService(db);
    const asked = await requestTaskRetry({ db, companyId: w.companyId, issueId: task.issueId, actorId: w.P, actorSource: "session",
      idempotencyKey: `restart-recovery:${task.runId}`, observedRunId: task.runId, initiatedBy: "restart_recovery" });
    expect(asked).toMatchObject({ accepted: true, requestId: expect.any(String) });
    const read = await rows(w, task.issueId);
    expect(read.receipts).toHaveLength(1);
    const intent = (read.receipts[0]!.payload as { taskRetry: Record<string, unknown> }).taskRetry;
    expect(intent).toMatchObject({ initiatedBy: "restart_recovery", restartWithoutSavedInput: true, actorId: w.P });
    expect(intent).not.toHaveProperty("pressedBy");
    expect(read.requested).toMatchObject([{ actorType: "system", actorId: "restart-recovery", details: { onBehalfOfUserId: w.P } }]);
    const shown = async (runId: string) => {
      const view = await call("GET", `/issues/${task.issueId}/runs`, await asPerson(w.P));
      return (view.body as unknown as Array<Record<string, unknown>>).find(item => item.runId === runId);
    };
    expect(await shown(task.runId)).toMatchObject({ pendingRetry: null });
    await heartbeat.resumeTaskRetry(w.companyId, asked.requestId!);
    const run = await startedRun(w, asked.requestId!);
    expect(run, "the Retry's run started").not.toBeNull();
    expect(run!.contextSnapshot).toMatchObject({ taskRetryInitiatedBy: "restart_recovery" });
    expect(run!.contextSnapshot).not.toHaveProperty("taskRetryPressedBy");
    expect((await shown(run!.id))?.retriedBy).toEqual({ kind: "automatic",
      summary: "Paperclip retried the failed run automatically; no person pressed Retry." });
    const own = await db.select({ id: agentWakeupRequests.id, own: isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`,
      companyId: sql`${agentWakeupRequests.companyId}`, requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`,
      payload: sql`${agentWakeupRequests.payload}`, idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}`,
      requestedByActorId: sql`${agentWakeupRequests.requestedByActorId}` }) }).from(agentWakeupRequests)
      .where(inArray(agentWakeupRequests.id, [asked.requestId!, run!.wakeupRequestId!]));
    expect(own.map(row => row.own)).toEqual([false, false]);
    expect(await explicitRetryAt(db, run!, task.issueId), "not P's successful Retry").toBeUndefined();
  }, 90_000);
});
