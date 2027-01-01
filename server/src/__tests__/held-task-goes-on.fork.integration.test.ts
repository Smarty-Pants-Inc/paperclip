// test-budget:allow-standalone-db: fork-only caught RED for holds that the assigned-work sweep never continued; the owning sweep suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, completionContracts, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { nativeStatusReassessmentWork } from "../services/native-runtime/native-status-reassessment-work.js";
import { PROVIDER_INPUT_ID_HOLDS_VALUE } from "../services/provider-input-redaction.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { ASSIGNED_WORK_CONTINUED_ACTION, assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { AUTOMATIC_FOLLOW_UPS_PER_MINUTE, createAutomaticFollowUpPacing } from "../services/recovery/automatic-follow-up-pacing.js";
import { recoveryService } from "../services/recovery/service.js";
import { buildNoRunningExecutionNoticeSeed } from "../services/recovery/stranded-notice.js";
import { currentAiBlockedTaskRecovery } from "../services/satisfied-connection-intents.js";
import { sidebarBadgeService } from "../services/sidebar-badges.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import type { PrpStructuredRunResult } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { holdAgentStarts } from "./helpers/hold-agent-starts.fork.js";

// A run that cannot be set up puts its task on hold, and the assigned-work sweep continues the task later. An earlier
// finished run of the same task is then assessed again because the task's status changed. That assessment keeps the
// status, and its record names Blocked a second time.
describe("a task on hold after a failed setup", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const userId = "task-owner";
  let companyCount = 0;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("held-task-goes-on-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: "owner@example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID(), issueId = randomUUID(), parentId = randomUUID(), blockedId = randomUUID();
    const prefix = `HL${String.fromCharCode(65 + companyCount++)}`;
    await db.insert(companies).values({ id: companyId, name: "Held task", issuePrefix: prefix, defaultResponsibleUserId: userId,
      defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values([agentId, otherAgentId].map((id, index) => ({ id, companyId, name: index ? "Second worker" : "Worker",
      status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('task-turn')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } })));
    // The person looks after the task's parent, and after another task that waits for it.
    await db.insert(issues).values([{ id: parentId, title: "April release" }, { id: blockedId, title: "Tell the customers" }].map((issue, index) => ({
      ...issue, companyId, identifier: `${prefix}-${index + 2}`, issueNumber: index + 2, status: "todo", assigneeUserId: userId, responsibleUserId: userId })));
    await db.insert(issues).values({ id: issueId, companyId, parentId, identifier: `${prefix}-1`, issueNumber: 1, title: "Ship the notes",
      status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: blockedId, type: "blocks" });

    let contracts = 0;
    // The machine provider: it has none to give until the test says so.
    const machines = { available: false, workspace: true };
    const local = environmentRuntimeService(db).getDriver("local")!;
    const heartbeat = heartbeatService(db, { environmentRuntime: environmentRuntimeService(db, { drivers: [{ ...local,
      async acquireRunLease(input) {
        if (!machines.available) throw new Error("No machine of the requested size is available");
        return local.acquireRunLease(input);
      }, async realizeWorkspace(input) {
        if (!machines.workspace) throw new Error("mount: /srv/internal: wrong fs type");
        return local.realizeWorkspace!(input);
      } }] }) });
    const app = (runId?: string, actorId = agentId, database = db) => {
      const server = express();
      server.use(express.json());
      server.use((req, _res, next) => {
        req.actor = runId ? { type: "agent", source: "agent_jwt", companyId, agentId: actorId, runId }
          : { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
            memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      server.use("/api", issueRoutes(database, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      server.use(errorHandler);
      return server;
    };
    const patch = async (body: Record<string, unknown>, runId?: string) => {
      const response = await request(app(runId)).patch(`/api/issues/${issueId}`).send(body);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    };
    /** The agent writes to the held task from a run of its own that has no task. */
    const patchAsAgent = (body: Record<string, unknown>) => asAgent(runId => patch(body, runId));
    const asAgent = async (act: (runId: string) => Promise<void>, actorId = agentId) => {
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: actorId, status: "running", startedAt: new Date(),
        responsibleUserId: userId }).returning();
      await act(run!.id);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    };

    /** The held task's recovery action is closed as blocked, as the command line does it: the status stays. */
    const closeHoldAsBlocked = async (runId?: string, actorId = agentId, database = db) => {
      const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.status, "active")));
      const response = await request(app(runId, actorId, database)).post(`/api/issues/${issueId}/recovery-actions/resolve`)
        .send({ outcome: "blocked", sourceIssueStatus: "blocked", resolutionNote: "Leave it blocked." });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))
        .toMatchObject([{ status: "resolved", outcome: "blocked" }]);
    };
    /** The same by the lead whom the task's agent reports to, from a run of the lead's own. */
    const closeHoldAsManager = async (database = db) => {
      await db.update(agents).set({ reportsTo: otherAgentId }).where(eq(agents.id, agentId));
      await asAgent(runId => closeHoldAsBlocked(runId, otherAgentId, database), otherAgentId);
    };

    /** A run of the task that reports it done, or blocked for a reason, through the real control-plane port and finalizer. */
    const finishedRun = async (report: "done" | "blocked" = "done") => {
      const runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID(), contractId = randomUUID();
      const contractSha256 = `contract-${contractId}`, claim = CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim;
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: ++contracts,
        schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
        incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: { revision: claim.contractRevision, objective: "Ship the notes", criteria: [{ id: "objective", requirement: "Complete the task" }] },
        canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, completionContractId: contractId,
        completionContractSha256: contractSha256, contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_assigned" } });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId, completionContractId: contractId,
        completionContractSha256: contractSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "held-task-test" });
      await port.openRun({ identity: { companyId, agentId, issueId, runId, sessionId }, backendKind: "mock", sourceInstanceId: runnerInstanceId });
      const result: PrpStructuredRunResult = report === "done" ? CONTROL_PLANE_CONFORMANCE_RESULT
        : { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "blocked", summary: "The price list is missing.",
          completionClaim: { ...claim, objectiveSatisfied: false, criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
            remainingWork: [{ description: "Add the prices", blocksCompletion: true }] }, evidence: [], verification: [],
          blocker: { owner: { kind: "agent", name: "Worker" }, scope: "current_track", reasonCode: "price_list_missing",
            unblockAction: "Wait for the new price list." } };
      await port.completeRun({ result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: report }, turnId: `turn-${runId}`,
        callerResultId: `${runId}:result` });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
      expect((await task()).status).toBe(report);
    };
    /** The server's own worker that assesses finished runs again when the task's status changed. */
    const reassess = async () => {
      const work = nativeStatusReassessmentWork(db);
      const due = await work.load({ companyId, issueId });
      for (const entry of due) await work.check(entry);
      return due.length;
    };
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    /** The runs the sweep started: the first directly, one after a failed continuation from its record. */
    const continuations = async () => (await runs()).filter(run =>
      ["issue_continuation_needed", "issue_recovery_action_restored"].includes(String(run.contextSnapshot?.wakeReason)));
    /** The task's next run cannot get a machine. A finished task is first sent back to work by its person. The agent's
     * only slot is taken meanwhile, so that the queued run starts on the server that has no machines. */
    const failSetup = async (message?: string) => {
      const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
      if ((await task()).status === "done") {
        await patch({ status: "todo" });
        await expect.poll(async () => (await runs()).at(-1)?.status).toBe("queued");
        await reassess();
      } else if (message) {
        // A busy agent doesn't keep a person's message waiting: it starts beyond the limit.
        const start = await holdAgentStarts(db, agentId);
        const response = await request(app()).post(`/api/issues/${issueId}/comments`).send({ body: message });
        expect(response.status, JSON.stringify(response.body)).toBe(201);
        await expect.poll(async () => (await runs()).at(-1)?.status).toBe("queued");
        // A server looks once and leaves a held start to the next look. This one waits for the look of the request's own server.
        await heartbeat.resumeQueuedRuns();
        await start();
      } else {
        await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
          payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      }
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const failed = (await runs()).at(-1)!;
      expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
      if ((await task()).status !== "blocked") await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
      expect((await task()).status).toBe("blocked");
      expect(await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
        eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "active")))).toMatchObject([{ kind: "stranded_assigned_issue", status: "active", ownerType: "board" }]);
      return failed;
    };
    /** One pass of the real sweep for this task, `minutes` from now. */
    const sweep = async (minutes = 20, pacing = createAutomaticFollowUpPacing(), database = db, beforeWake?: () => Promise<unknown>) => {
      const pass = assignedWorkSweep(database, { enqueueWakeup: async (...wake) => { await beforeWake?.(); return heartbeat.wakeup(...wake); }, pacing, now: () => new Date(Date.now() + minutes * 60_000) });
      const check = await pass.checkIssue({ companyId, issueId });
      // A continuation after a failed continuation is recorded first; the server's delivery worker then starts it.
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      return check;
    };
    /** The hold is `minutes` old: its times and those of every record so far move back. */
    const age = async (minutes: number) => {
      const back = sql`- make_interval(mins => ${minutes})`;
      await db.update(issues).set({ blockedTransitionAt: sql`${issues.blockedTransitionAt} ${back}` }).where(eq(issues.id, issueId));
      await db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} ${back}` }).where(eq(activityLog.companyId, companyId));
      await db.update(heartbeatRuns).set({ createdAt: sql`${heartbeatRuns.createdAt} ${back}`, finishedAt: sql`${heartbeatRuns.finishedAt} ${back}` })
        .where(eq(heartbeatRuns.companyId, companyId));
    };
    /** The next try is `minutes` away, so the runs so far move back. Without this a day of failed runs would lie in the
     * same real minutes, and the company-wide brake for runs that fail before they start would pause the sweep. */
    const later = async (minutes: number) => {
      const back = sql`- make_interval(mins => ${minutes})`;
      await db.update(heartbeatRuns).set({ createdAt: sql`${heartbeatRuns.createdAt} ${back}`, startedAt: sql`${heartbeatRuns.startedAt} ${back}`,
        finishedAt: sql`${heartbeatRuns.finishedAt} ${back}` }).where(eq(heartbeatRuns.companyId, companyId));
    };
    /** Who named Blocked since the hold, in order. */
    const blockedRecords = async () => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityId, issueId))).orderBy(asc(activityLog.createdAt)))
      .filter(row => (row.details?.status ?? row.details?.toStatus) === "blocked").map(row => `${row.actorType}:${row.action}`);
    /** What the person sees: the task's card, the hold's text and the entries that ask somebody to act. */
    const shown = async () => {
      const card = await taskInterruptionPresentation(db, await task());
      const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.status, "active")));
      const feed = await attentionService(db).list(companyId, { userId, view: "all" });
      const counts = await attentionService(db).list(companyId, { userId, view: "all", all: true, allowUnscopedAll: true, summaryOnly: true });
      return { state: card?.state, canRetry: card?.canRetry, setupWait: card?.setupWait, holdText: hold?.nextAction,
        asks: feed.items.filter(item => item.sourceKind === "recovery_action").length,
        askedFor: feed.items.filter(item => item.sourceKind === "recovery_action").map(item => item.subject.title),
        counted: counts.countsBySourceKind.recovery_action + counts.countsBySourceKind.agent_error_alert,
        agentErrors: feed.items.filter(item => item.sourceKind === "agent_error_alert").length };
    };
    /** What Classic shows: the sidebar's count of failed runs, and the texts on the task's page and on the page of a task that waits for it. */
    const classic = async () => {
      const page = async (id: string) => {
        const response = await request(app()).get(`/api/issues/${id}`);
        expect(response.status, JSON.stringify(response.body)).toBe(200);
        return response.body;
      };
      const [own, parent, blocked] = [await page(issueId), await page(parentId), await page(blockedId)];
      const { failedRuns } = await sidebarBadgeService(db).get(companyId, { currentUserId: userId });
      const notices = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system")));
      return { failedRuns, nextAction: own.activeRecoveryAction?.nextAction,
        parentAsks: parent.stalledDependencies.map((entry: { recoveryAction: { nextAction: string } }) => entry.recoveryAction.nextAction),
        blockerNeedsRecovery: blocked.blockedBy.filter((blocker: { activeRecoveryAction: unknown }) => blocker.activeRecoveryAction).length,
        // Everything that was written down once and is read later.
        saved: JSON.stringify([notices, (await db.select({ nextAction: issueRecoveryActions.nextAction }).from(issueRecoveryActions)
          .where(eq(issueRecoveryActions.sourceIssueId, issueId)))]) };
    };
    /** A person presses the card's button, and the run starts on the server that knows the machines. */
    const retry = async () => {
      const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session", idempotencyKey: randomUUID(),
        observedRunId: (await runs()).at(-1)!.id });
      expect(receipt).toMatchObject({ accepted: true });
      await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    };
    return { shown, classic, retry, companyId, agentId, otherAgentId, issueId, machines, heartbeat, patch, patchAsAgent, finishedRun, reassess, task, runs, continuations,
      failSetup, sweep, age, later, blockedRecords, asAgent, closeHoldAsBlocked, closeHoldAsManager };
  }
  const HOLD = "system:issue.updated", REPEAT = "system:issue.status_decision_recorded";

  type Held = Awaited<ReturnType<typeof fixture>>;
  /** A held task whose earlier finished run was assessed again right after the hold. */
  async function heldTask() {
    const f = await fixture();
    await f.finishedRun();
    await f.failSetup();
    expect(await f.reassess()).toBe(1);
    expect(await f.blockedRecords()).toEqual([HOLD, REPEAT]);
    return f;
  }

  it.each([{ earlier: false }, { earlier: true }])("goes on once when machines are back (an earlier run finished: $earlier)", async ({ earlier }) => {
    const f = earlier ? await heldTask() : await fixture();
    if (!earlier) await f.failSetup();
    f.machines.available = true;
    // Two servers sweep at the same time.
    const checks = await Promise.all([f.sweep(), f.sweep()]);
    expect.soft(checks.map(check => check?.outcome)).toContain("repaired");
    expect.soft((await f.continuations()).map(run => run.status)).toEqual(["succeeded"]);
    // It goes back to the status the hold replaced.
    const [record] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION)));
    expect(record?.details).toMatchObject({ outcome: "queued", status: "in_progress", previousStatus: "blocked" });
  }, 120_000);

  it.each([
    { who: "a person", close: (f: Held, database: typeof db) => f.closeHoldAsBlocked(undefined, undefined, database) },
    { who: "the agent's manager", close: (f: Held, database: typeof db) => f.closeHoldAsManager(database) },
  ])("is left alone when the sweep comes just as $who closes the hold as blocked", async ({ close }) => {
    const f = await heldTask();
    await f.age(20);
    f.machines.available = true;
    let swept = false;
    // The sweep looks right after each commit of the request, before the server does anything else for it.
    const transaction = db.transaction.bind(db);
    const watched = new Proxy(db, { get: (target, key, receiver) => key !== "transaction" ? Reflect.get(target, key, receiver)
      : async (...args: Parameters<typeof transaction>) => {
        const result = await transaction(...args);
        const open = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
          .where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.status, "active")));
        if (!swept && !open.length) {
          swept = true;
          await f.sweep(0);
        }
        return result;
      } });
    await close(f, watched);
    expect(swept).toBe(true);
    expect((await f.continuations()).map(run => run.status)).toEqual([]);
    expect((await f.task()).status).toBe("blocked");
  }, 120_000);

  it("goes on although an agent repeats the status without a word", async () => {
    const f = await heldTask();
    await f.patchAsAgent({ status: "blocked" });
    expect(await f.blockedRecords()).toEqual([HOLD, REPEAT, "agent:issue.updated"]);
    f.machines.available = true;
    await f.sweep();
    expect((await f.continuations()).map(run => run.status)).toEqual(["succeeded"]);
  }, 120_000);

  it.each([
    { who: "a person says blocked", act: (f: Held) => f.patch({ status: "blocked" }) },
    { who: "a person says blocked minutes later", earlier: false, minutes: 5, act: (f: Held) => f.patch({ status: "blocked" }) },
    { who: "a person says blocked, and the earlier run is assessed after that", assessedLast: true, act: (f: Held) => f.patch({ status: "blocked" }) },
    { who: "a person sends it back to work and then blocks it", act: async (f: Held) => {
      await f.patch({ status: "in_progress" });
      await f.patch({ status: "blocked", unblockDescriptor: { owner: { userId }, action: "Choose the price list." } });
    } },
    { who: "the agent closes the hold as blocked", minutes: 5, act: (f: Held) => f.asAgent(runId => f.closeHoldAsBlocked(runId)) },
    { who: "the agent blocks it with a comment", act: (f: Held) => f.patchAsAgent({ status: "blocked", comment: "Waiting for the new price list." }) },
    { who: "the agent blocks it with a comment minutes later", minutes: 5, act: (f: Held) => f.patchAsAgent({ status: "blocked", comment: "Waiting for the new price list." }) },
    { who: "the agent's manager closes the hold as blocked", act: (f: Held) => f.closeHoldAsManager() },
    { who: "the agent's manager closes the hold as blocked minutes later", minutes: 5, act: (f: Held) => f.closeHoldAsManager() },
    { who: "a person closes the hold as blocked", act: (f: Held) => f.closeHoldAsBlocked() },
    { who: "a person closes the hold as blocked minutes later", minutes: 5, act: (f: Held) => f.closeHoldAsBlocked() },
    { who: "a person closes the hold as blocked, and no earlier run finished", earlier: false, act: (f: Held) => f.closeHoldAsBlocked() },
    { who: "another run of the agent reports a reason", act: (f: Held) => f.finishedRun("blocked") },
    { who: "a person parks it", act: (f: Held) => f.patch({ status: "backlog" }) },
    { who: "a person closes it", act: (f: Held) => f.patch({ status: "cancelled" }) },
    { who: "a person gives it to another agent", goesOn: true, act: (f: Held) => f.patch({ assigneeAgentId: f.otherAgentId }) },
    { who: "a person takes it over", act: (f: Held) => f.patch({ assigneeAgentId: null, assigneeUserId: userId }) },
  ])("is left alone when $who", async ({ act, minutes = 0, earlier = true, assessedLast = false, goesOn = false }) => {
    const f = await fixture();
    if (earlier) await f.finishedRun();
    await f.failSetup();
    if (!assessedLast) await f.reassess();
    await f.age(minutes);
    await act(f);
    if (assessedLast) await f.reassess();
    const before = await f.task();
    f.machines.available = true;
    await f.sweep();
    expect((await f.continuations()).map(run => run.status)).toEqual([]);
    // A new agent starts the task by its own assignment, never by the sweep.
    if (!goesOn) expect((await f.task()).status).toBe(before.status);
  }, 120_000);

  it("keeps the sweep's spacing while there are still no machines", async () => {
    const f = await heldTask();
    // Past the settling time of the failed run, within the spacing of the next continuation.
    await f.sweep(1.75);
    expect((await f.continuations()).map(run => run.errorCode)).toEqual(["setup_failed"]);
    expect((await f.task()).status).toBe("blocked");
    await f.reassess();
    expect(await f.sweep(1.75)).toMatchObject({ outcome: "deferred_rate_limit", retryAt: expect.any(Date) });
    expect(await f.continuations()).toHaveLength(1);
    f.machines.available = true;
    expect(await f.sweep()).toMatchObject({ outcome: "repaired" });
    expect((await f.continuations()).map(run => run.status)).toEqual(["failed", "succeeded"]);
  }, 120_000);

  it("says that it waits for a computer, and that a person's Try now changes nothing about it", async () => {
    const f = await fixture();
    await f.failSetup("Please add the April prices.");
    const message = "This run couldn’t get a computer yet. Your message is saved, and the agent starts automatically as soon as there is one.";
    const waiting = { state: "failed", canRetry: true, setupWait: { state: "waiting", title: "Waiting for a computer", message },
      holdText: "This run couldn’t get a computer, so no agent work started. Your message is saved.", asks: 0, askedFor: [], counted: 0, agentErrors: 0 };
    expect.soft(await f.shown()).toEqual(waiting);
    await f.retry();
    expect((await f.runs()).map(run => run.errorCode)).toEqual(["setup_failed", "setup_failed"]);
    expect.soft(await f.shown()).toEqual(waiting);
    f.machines.available = true;
    expect.soft(await f.sweep()).toMatchObject({ outcome: "repaired" });
    expect((await f.continuations()).map(run => run.status)).toEqual(["succeeded"]);
  }, 120_000);

  it("stays the same quiet wait when the stranded sweep looks just before the next try starts", async () => {
    const f = await fixture();
    await f.failSetup("Please add the April prices.");
    const before = await f.shown();
    // The assigned-work sweep has lifted the block and is about to start the next run.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    expect((await f.task()).status).toBe("blocked");
    expect.soft(await f.shown()).toEqual(before);
    expect.soft(await f.classic()).toMatchObject({ failedRuns: 0, parentAsks: [], blockerNeedsRecovery: 0 });
    expect.soft((await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system")))).map(notice => notice.presentation?.title))
      .toEqual(["No computer for this run"]);
    // The next run gets a computer and fails at its work. The hold is still open, and nothing of the wait is left on it.
    const [lost] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, status: "failed",
      errorCode: "process_lost", error: "The agent's process ended", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId, taskId: f.issueId },
      resultJson: { executionRecovery: { kind: "provider_turn", providerWorkStarted: true } } }).returning();
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await recoveryService(db, { enqueueWakeup: f.heartbeat.wakeup }).escalateStrandedAssignedIssue({ issue: await f.task(),
      previousStatus: "in_progress", latestRun: lost!, notice: buildNoRunningExecutionNoticeSeed({ status: "in_progress" }) });
    expect(await f.shown()).toMatchObject({ setupWait: undefined, asks: 1, holdText: "This attempt could not be finished. Press Retry to start it again from the saved work." });
  }, 120_000);

  it("says that it waits to start when the workspace could not be set up", async () => {
    const f = await fixture();
    Object.assign(f.machines, { available: true, workspace: false });
    await f.failSetup("Please add the April prices.");
    const message = "This task’s workspace couldn’t be set up yet, so no work has started. Your message is saved, and Paperclip tries again automatically.";
    expect.soft(await f.shown()).toEqual({ state: "failed", canRetry: true, setupWait: { state: "waiting", title: "Waiting to start", message },
      holdText: "This task’s workspace couldn’t be set up for this run, so no agent work started. Your message is saved.", asks: 0, askedFor: [], counted: 0, agentErrors: 0 });
    // Another failure of the same agent still asks for a person.
    await db.update(agents).set({ status: "error", errorReason: "The agent's own command was not found" }).where(eq(agents.id, f.agentId));
    expect.soft((await f.shown()).agentErrors).toBe(1);
    f.machines.workspace = true;
    expect.soft(await f.sweep()).toMatchObject({ outcome: "repaired" });
    expect((await f.continuations()).map(run => run.status)).toEqual(["succeeded"]);
  }, 120_000);

  it("says that nothing starts by itself after a person blocked the task", async () => {
    const f = await heldTask();
    expect((await f.shown()).setupWait?.message).toBe("This run couldn’t get a computer yet. The agent starts automatically as soon as there is one.");
    await f.patch({ status: "blocked" });
    expect(await f.shown()).toMatchObject({ asks: 1, counted: 1, agentErrors: 0 });
    expect((await f.shown()).setupWait).toEqual({ state: "blocked", title: "This task is blocked", message: "Nothing starts until it’s unblocked." });
    // Unlike the sweep, the person's own Retry starts the work: so the card keeps its button.
    f.machines.available = true;
    expect(await f.sweep()).toMatchObject({ outcome: "ok" });
    expect(await f.continuations()).toEqual([]);
    expect((await f.shown()).canRetry).toBe(true);
    await f.retry();
    expect((await f.runs()).at(-1)?.status).toBe("succeeded");
  }, 120_000);

  const LEFT = "This run couldn’t get a computer, and Paperclip isn’t trying again by itself. Your message is saved. Look at the task to decide how it goes on.";

  // The agent records the same error as its failed run. A different message would be an independent alert.
  async function providerRefusal(f: Held, reason: string) {
    const error = `Reusable sandbox lease "box-1" could not be resumed (cause=${reason}); the lease was preserved and no replacement was created.`;
    await db.update(heartbeatRuns).set({ errorCode: "reusable_sandbox_resume_failed", error })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.errorCode, "setup_failed")));
    await db.update(agents).set({ errorReason: error }).where(eq(agents.id, f.agentId));
  }

  it.each([
    { who: "its agent is paused", act: (f: Held) => db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId)),
      undo: (f: Held) => db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId)) },
    { who: "its agent is terminated", counts: 0, // The sidebar never counts the runs of a terminated agent.
      act: (f: Held) => db.update(agents).set({ status: "terminated" }).where(eq(agents.id, f.agentId)) },
    { who: "the block is older than a week", act: (f: Held) => f.age(8 * 24 * 60) },
    { who: "the agent blocked it with a reason", counts: 0, // The agent's newest run, which wrote the reason, did not fail.
      act: (f: Held) => f.patchAsAgent({ status: "blocked", comment: "Waiting for the new price list." }) },
    { who: "the provider answers with a plain 403", act: (f: Held) => providerRefusal(f, "provider_error status=403") },
  ] as Array<{ who: string; act: (f: Held) => Promise<unknown>; undo?: (f: Held) => Promise<unknown>; counts?: number }>)(
    "asks a person, in the list and in the counts, when nobody tries again because $who", async ({ act, undo, counts = 1 }) => {
    const f = await fixture();
    await f.failSetup("Please add the April prices.");
    expect.soft(await f.shown()).toMatchObject({ asks: 0, counted: 0, setupWait: { state: "waiting" } });
    const quiet = await f.classic();
    expect.soft(quiet).toMatchObject({ failedRuns: 0, parentAsks: [], blockerNeedsRecovery: 0 });
    // Nothing that was written down promises a start: it is still there when the agent is paused.
    expect.soft(quiet.saved).toContain("couldn’t get a computer");
    expect.soft(quiet.saved).not.toMatch(/automatically|by itself|as soon as|waiting for/i);
    await act(f);
    const left = await f.shown(), asked = await f.classic();
    expect.soft(asked).toMatchObject({ failedRuns: counts, nextAction: LEFT, parentAsks: [LEFT], blockerNeedsRecovery: 1 });
    expect.soft(left).toMatchObject({ asks: 1, counted: 1, agentErrors: 0 });
    expect.soft(left.askedFor).toEqual([LEFT]);
    // Nor does the task itself promise that it goes on.
    expect.soft(left.setupWait?.state).not.toBe("waiting");
    f.machines.available = true;
    await f.sweep();
    expect(await f.continuations()).toEqual([]);
    if (!undo) return;
    await undo(f);
    expect.soft(await f.shown()).toMatchObject({ asks: 0, counted: 0, setupWait: { state: "waiting" } });
    expect.soft(await f.classic()).toMatchObject({ failedRuns: 0, parentAsks: [], blockerNeedsRecovery: 0 });
    await f.sweep();
    expect((await f.continuations()).map(run => run.status)).toEqual(["succeeded"]);
  }, 120_000);

  it("keeps waiting after a temporary 503 rather than a plain 403 from the provider", async () => {
    const f = await fixture();
    await f.failSetup();
    await providerRefusal(f, "provider_unavailable status=503");
    expect(await f.shown()).toMatchObject({ asks: 0, counted: 0, setupWait: { state: "waiting" } });
    f.machines.available = true;
    await f.sweep();
    expect((await f.continuations()).map(item => item.status)).toEqual(["succeeded"]);
  }, 120_000);

  it("still shows the agent's error when another run failed with the same words", async () => {
    const f = await fixture();
    const waiting = await f.failSetup();
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    expect(agent).toMatchObject({ status: "error", errorReason: waiting.error });
    expect((await f.shown()).agentErrors).toBe(0);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed", errorCode: "adapter_failed",
      error: waiting.error, startedAt: new Date(), finishedAt: new Date() });
    expect(await f.shown()).toMatchObject({ asks: 0, agentErrors: 1, counted: 1 });
  }, 120_000);

  it("leaves a block that a person makes between the sweep's decision and the start of the run", async () => {
    const f = await fixture();
    await f.failSetup();
    f.machines.available = true;
    await f.sweep(20, undefined, undefined, () => f.patch({ status: "blocked", unblockDescriptor: { owner: { userId }, action: "Choose the price list." } }));
    expect(await f.continuations()).toEqual([]);
    expect((await f.task()).status).toBe("blocked");
  }, 120_000);

  it("shows elapsed hours and days from the stopped hold on the task", async () => {
    const f = await fixture();
    await f.failSetup();
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.status, "active")));
    const since = new Date("2026-12-01T00:00:00Z");
    for (const [hours, words] of [[1, "an hour"], [23, "23 hours"], [24, "24 hours"], [30, "30 hours"],
      [47, "47 hours"], [48, "2 days"], [71, "2 days"], [72, "3 days"]] as const) {
      const stoppedAt = new Date(since.getTime() + hours * 60 * 60_000).toISOString();
      await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
        setupWait: { missing: "computer", since: since.toISOString(), personMessage: false, stoppedAt } } }).where(eq(issueRecoveryActions.id, hold!.id));
      expect((await f.shown()).setupWait?.title).toBe(`Still no computer after ${words}`);
    }
  }, 120_000);

  it("outlasts a long shortage of machines", async () => {
    const f = await heldTask();
    // Twelve tries over eighteen hours, all without a machine.
    for (let attempt = 1; attempt <= 12; attempt += 1) {
      await f.sweep(attempt * 90);
      await f.reassess();
      await f.later(90);
    }
    expect((await f.continuations()).map(run => run.errorCode)).toEqual(Array(12).fill("setup_failed"));
    // One notice for the whole wait. It says what happened, stays true whatever comes next, and names the latest try.
    const notices = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(notices[0]!.authorType).toBe("system");
    expect(notices.map(notice => notice.presentation?.title)).toEqual(["No computer for this run"]);
    expect(notices[0]!.body).toBe("This run couldn’t get a computer, so no agent work started.");
    expect(notices[0]!.metadata?.sourceRunId).toBe((await f.runs()).at(-1)!.id);
    expect(notices[0]!.updatedAt.getTime()).toBeGreaterThan(notices[0]!.createdAt.getTime());
    f.machines.available = true;
    expect(await f.sweep(13 * 90)).toMatchObject({ outcome: "repaired" });
    expect((await f.continuations()).at(-1)).toMatchObject({ status: "succeeded" });
  }, 180_000);

  it("asks a person once when the setup stays broken for longer than a day", async () => {
    const f = await heldTask();
    const activeHolds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.status, "active")));
    let hours = 0;
    while ((await activeHolds())[0]?.cause !== "fresh_continuation_limit_reached" && hours < 80) {
      hours += 4;
      await f.sweep(hours * 60);
      await f.later(4 * 60);
    }
    expect(hours).toBeGreaterThan(24);
    expect(await activeHolds()).toMatchObject([{ cause: "fresh_continuation_limit_reached", ownerType: "board" }]);
    expect.soft(await f.shown()).toMatchObject({ asks: 1, counted: 1, agentErrors: 0, canRetry: true, setupWait: { state: "stopped", title: "Still no computer after 2 days",
      message: "Paperclip has stopped trying. Nothing starts until you press Retry.",
      readerMessage: "Paperclip has stopped trying. Nothing starts until someone who may retry this task does." } });
    const count = (await f.continuations()).length;
    f.machines.available = true;
    expect(await f.sweep((hours + 4) * 60)).toMatchObject({ outcome: "ok", verdict: { reason: "board_confirmation" } });
    expect(await f.continuations()).toHaveLength(count);
    expect((await f.task()).status).toBe("blocked");
  }, 180_000);

  it("asks a person after eight tries, not after a day, when the server refuses to send the task's input", async () => {
    const f = await fixture();
    f.machines.available = true;
    // A protected value of the task holds the task's own id, which is never rewritten: the real input builder refuses every try.
    const [earlier] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, status: "cancelled",
      finishedAt: new Date(), contextSnapshot: { issueId: f.issueId } }).returning();
    await createRunOutputSecretStore(db).registerAll(f.companyId, earlier!.id, [f.issueId]);
    expect((await f.failSetup()).error).toBe(PROVIDER_INPUT_ID_HOLDS_VALUE);
    expect.soft(await f.shown()).toMatchObject({ state: "failed", canRetry: true, setupWait: undefined, asks: 1 });
    const limit = async () => (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.cause, "fresh_continuation_limit_reached")))).length;
    let tries = 0;
    while (!await limit() && tries < 14) {
      tries += 1;
      await f.sweep(tries * 90);
      await f.later(90);
    }
    expect(await limit(), `a person was asked after ${tries} tries`).toBe(1);
    expect(tries).toBeLessThanOrEqual(10);
  }, 180_000);

  it("leaves a block that a person makes just before the task is handed over", async () => {
    const f = await heldTask();
    let atLimit = false, blocked = false;
    // The sweep gives its place back when it hands a task over. The person's request arrives before its next transaction.
    const pacing = createAutomaticFollowUpPacing();
    const watched = { ...pacing, reserve: (at: Date) => {
      const place = pacing.reserve(at);
      return place.heldUntil ? place : { ...place, release: () => { atLimit = true; place.release(); } };
    } };
    const transaction = db.transaction.bind(db);
    const raced = new Proxy(db, { get: (target, key, receiver) => key !== "transaction" ? Reflect.get(target, key, receiver)
      : async (...args: Parameters<typeof transaction>) => {
        if (atLimit && !blocked && (await f.task()).status !== "blocked") {
          blocked = true;
          await f.patch({ status: "blocked", unblockDescriptor: { owner: { userId }, action: "Choose the price list." } });
        }
        return transaction(...args);
      } });
    let hours = 0;
    while (!blocked && hours < 80) {
      hours += 4;
      await f.sweep(hours * 60, watched, raced);
      await f.later(4 * 60);
    }
    expect(blocked).toBe(true);
    // The person's own block needs no card that asks a person to look at it.
    expect(await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.status, "active")))).toEqual([]);
    const count = (await f.runs()).length;
    f.machines.available = true;
    expect(await f.sweep((hours + 4) * 60)).toMatchObject({ outcome: "ok", verdict: { reason: "user_stop" } });
    expect(await f.runs()).toHaveLength(count);
  }, 180_000);

  it("keeps the notice of an earlier failure of another kind", async () => {
    const f = await fixture();
    // A run whose agent was already at work: the task waits for nothing, so this failure keeps its own notice.
    const [lost] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, status: "failed",
      errorCode: "process_lost", error: "The agent's process ended", startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_continuation_needed", retryReason: "issue_continuation_needed" },
      resultJson: { executionRecovery: { kind: "provider_turn", providerWorkStarted: true } } }).returning();
    await recoveryService(db, { enqueueWakeup: f.heartbeat.wakeup }).escalateStrandedAssignedIssue({ issue: await f.task(),
      previousStatus: "in_progress", latestRun: lost!, notice: buildNoRunningExecutionNoticeSeed({ status: "in_progress" }) });
    const notices = async () => (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))
      .orderBy(asc(issueComments.createdAt))).map(notice => notice.metadata?.sourceRunId);
    expect(await notices()).toEqual([lost!.id]);
    await f.sweep();
    const next = (await f.runs()).at(-1)!;
    expect(next).toMatchObject({ errorCode: "setup_failed" });
    expect(await notices()).toEqual([lost!.id, next.id]);
  }, 120_000);

  it("starts no second run beside a queued one", async () => {
    const f = await heldTask();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running", startedAt: new Date() }).returning();
    const queued = await f.heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, taskId: f.issueId } });
    expect(queued).toMatchObject({ status: "queued" });
    const count = (await f.runs()).length;
    await f.sweep();
    expect((await f.continuations()).map(run => run.status)).toEqual([]);
    expect(await f.runs()).toHaveLength(count);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
  }, 120_000);

  it("is found when the agent's AI account is repaired", async () => {
    const f = await heldTask();
    // The hold's run failed because the account was signed out.
    const failed = (await f.runs()).at(-1)!;
    await db.update(heartbeatRuns).set({ errorCode: "authentication_required" }).where(eq(heartbeatRuns.id, failed.id));
    expect(await currentAiBlockedTaskRecovery(db, await f.task(), failed.id)).toMatchObject({ runId: failed.id });
    await f.patch({ status: "blocked" });
    expect(await currentAiBlockedTaskRecovery(db, await f.task(), failed.id)).toBeNull();
    // Nor when the agent's lead has closed the hold as blocked.
    const other = await heldTask();
    const signedOut = (await other.runs()).at(-1)!;
    await db.update(heartbeatRuns).set({ errorCode: "authentication_required" }).where(eq(heartbeatRuns.id, signedOut.id));
    expect(await currentAiBlockedTaskRecovery(db, await other.task(), signedOut.id)).toMatchObject({ runId: signedOut.id });
    await other.closeHoldAsManager();
    expect(await currentAiBlockedTaskRecovery(db, await other.task(), signedOut.id)).toBeNull();
  }, 120_000);

  it("takes tasks that were already held in turn, not all at once", async () => {
    const held = [await heldTask(), await heldTask()];
    const pacing = createAutomaticFollowUpPacing();
    for (let start = 1; start < AUTOMATIC_FOLLOW_UPS_PER_MINUTE; start += 1) pacing.record(new Date(Date.now() + 20 * 60_000));
    for (const f of held) f.machines.available = true;
    expect(await held[0]!.sweep(20, pacing)).toMatchObject({ outcome: "repaired" });
    expect(await held[1]!.sweep(20, pacing)).toMatchObject({ outcome: "deferred_rate_limit", retryAt: expect.any(Date) });
    expect((await held[1]!.continuations()).map(run => run.status)).toEqual([]);
    expect(await held[1]!.sweep(22, pacing)).toMatchObject({ outcome: "repaired" });
    for (const f of held) expect((await f.continuations()).map(run => run.status)).toEqual(["succeeded"]);
  }, 120_000);
});
