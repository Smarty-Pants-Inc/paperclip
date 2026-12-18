import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, completionContracts, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { hasCommittedNativeResponseWakeWait } from "../services/native-runtime/native-response-wake-wait.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS } from "../services/heartbeat/retries.js";
import { recoveryService } from "../services/recovery/service.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("a stranded task waiting for a shared workspace", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const app = express();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("stranded-workspace-wait-");
    db = createDb(temporary.connectionString);
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board" }; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seed(scenario: "live" | "no retry" | "earlier row" | "own stale" | "other stale" | "not stale" | "secret" | "retry" | "spent" | "refused" | "stopped") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const holderId = randomUUID(), retryId = randomUUID();
    const holderIssueId = scenario === "other stale" ? randomUUID() : issueId;
    const checkAt = ["retry", "spent", "refused", "stopped"].includes(scenario) ? null : new Date(Date.now() + 60 * 60_000);
    await db.insert(companies).values({ id: companyId, name: "Shared workspace", defaultResponsibleUserId: "board", issuePrefix: `SW${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, adapterConfig: scenario === "refused" ? { provider: "openai_dot" } : {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check progress", status: "in_progress", assigneeAgentId: agentId,
      monitorNextCheckAt: checkAt, executionPolicy: checkAt ? { mode: "normal", commentRequired: true, stages: [],
        monitor: { nextCheckAt: checkAt.toISOString(), notes: "check" } } : null });
    if (holderIssueId !== issueId) await db.insert(issues).values({ id: holderIssueId, companyId, title: "Other task", status: "done" });
    const at = (time: string) => new Date(`2026-12-17T${time}Z`);
    const run = { companyId, agentId, runtimeMode: "native", invocationSource: "automation", scopeKind: "issue" as const };
    await db.insert(heartbeatRuns).values({ ...run, id: holderId, issueId: holderIssueId, nativeIssueId: holderIssueId,
      contextSnapshot: { issueId: holderIssueId }, status: "succeeded", createdAt: at("05:42:31"), startedAt: at("05:42:32"),
      finishedAt: at("06:55:30"), resultJson: { stopReason: "completed" } });
    if (scenario !== "no retry") {
      const configurationIncomplete = scenario === "secret" ? { reason: "secret_binding_missing" }
        : { reason: "shared_realization_unsupported", issueId,
          ...(scenario === "not stale" ? {} : { holderStale: true, holderRunId: holderId }) };
      const later = !checkAt || ["own stale", "not stale", "secret"].includes(scenario);
      await db.insert(heartbeatRuns).values({ ...run, id: retryId, issueId, nativeIssueId: issueId, status: "failed",
        scheduledRetryReason: "workspace_busy", contextSnapshot: { issueId, retryReason: "workspace_busy",
          ...(scenario === "spent" ? { executionRetryAccounting: { version: 1, failureRetries: BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS,
            maxTurnContinuations: 0 } } : {}) },
        createdAt: at(scenario === "earlier row" ? "05:42:30" : "05:43:30"), startedAt: at("06:54:20"),
        finishedAt: at(later ? "06:55:31" : "06:54:21"), errorCode: "configuration_incomplete", resultJson: { configurationIncomplete,
          ...(scenario === "stopped" ? { personStop: { userId: "board", requestedAt: at("06:55:31").toISOString() } } : {}) } });
    }
    return { companyId, agentId, issueId, holderId, retryId, checkAt };
  }

  async function sweep(scenario: Parameters<typeof seed>[0]) {
    const { companyId, issueId, holderId, retryId, checkAt } = await seed(scenario);
    let selected: string | null = null;
    const heartbeat = heartbeatService(db);
    if (checkAt) {
      await recoveryService(db, { enqueueWakeup: heartbeat.wakeup, afterStrandedLatestRunRead: async ({ runId }) => { selected = runId; } })
        .reconcileStrandedAssignedIssues({ companyId, issueId });
    } else {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    }
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return { issue, actions, selected, holderId, retryId, checkAt };
  }

  it.each(["live", "no retry", "earlier row"] as const)("keeps the last finisher's monitor: %s", async scenario => {
    const f = await sweep(scenario);
    expect(f.actions.map(a => [a.ownerType, a.cause, a.nextAction])).toEqual([]);
    expect(f.selected).toBe(f.holderId);
    expect(f.issue).toMatchObject({ status: "in_progress", monitorNextCheckAt: f.checkAt });
  });

  it("does not ask the board to configure a task that waited for its own stale holder", async () => {
    const f = await sweep("own stale");
    expect(f.selected).toBe(f.retryId);
    expect(f.actions).toHaveLength(0);
    expect(f.issue).toMatchObject({ status: "in_progress", monitorNextCheckAt: f.checkAt });
  });

  it("keeps one bounded system retry when the same-task holder left no monitor", async () => {
    const f = await sweep("retry");
    const retries = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(retries).toHaveLength(1);
    expect(retries[0]).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "transient_failure" });
    expect(f.actions).toHaveLength(0);
  });

  it.each(["holder read", "scheduler lock"] as const)("honors a monitor committed after the %s", async point => {
    const f = await seed("retry");
    const heartbeat = heartbeatService(db);
    const monitor = new Date(Date.now() + 60 * 60_000);
    if (point === "holder read") {
      await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, f.holderId));
    }
    let pass: Promise<unknown> | undefined;
    try {
      await db.transaction(async tx => {
        // Pause the real sweep at the agent read after it saw the live holder,
        // or at the scheduler's issue lock after all initial wait checks.
        if (point === "holder read") await tx.execute(sql`lock table agents in access exclusive mode`);
        else await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
        const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        pass = heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
        await expect.poll(async () => {
          const [waiting] = await db.execute<{ query: string }>(sql`select query from pg_stat_activity
            where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`);
          return waiting?.query;
        }, { timeout: 5_000 }).toMatch(point === "holder read" ? /lifecycle_holds.*from "agents"/i : /from issues .*for update/i);
        await tx.update(issues).set({ monitorNextCheckAt: monitor, updatedAt: new Date() }).where(eq(issues.id, f.issueId));
        await tx.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
      });
    } finally { await pass; }
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId))).toHaveLength(0);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
    const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(current).toMatchObject({ status: "in_progress", monitorNextCheckAt: monitor });
  }, 15_000);

  // The worker can queue a real successor but cannot dispatch a provider turn.
  async function occupyAgent(f: Awaited<ReturnType<typeof seed>>) {
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running", startedAt: new Date() });
  }

  async function atIssueLock<T>(issueId: string, start: () => Promise<T>, update: Partial<typeof issues.$inferInsert>) {
    let pass: Promise<T> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
        const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        pass = start();
        await expect.poll(async () => {
          const [waiting] = await db.execute<{ query: string }>(sql`select query from pg_stat_activity
            where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`);
          return waiting?.query;
        }, { timeout: 5_000 }).toMatch(/from "?issues"?.*for (no key )?update/is);
        await tx.update(issues).set(update).where(eq(issues.id, issueId));
      });
    } catch (error) {
      await pass;
      throw error;
    }
    return await pass!;
  }

  it.each([false, true])("checks a productive holder's monitor under the enqueue lock (monitor: %s)", async monitored => {
    const f = await seed("retry");
    await occupyAgent(f);
    await db.update(heartbeatRuns).set({ livenessState: "advanced", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
    const heartbeat = heartbeatService(db);
    const run = () => heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    const result = monitored ? await atIssueLock(f.issueId, run, { monitorNextCheckAt: new Date(Date.now() + 60_000) }) : await run();
    expect(result.continuationRequeued).toBe(monitored ? 0 : 1);
    const runs = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.holderId));
    expect(runs).toEqual(monitored ? [] : [{ status: "queued" }]);
  }, 15_000);

  async function responseWait(newInput: boolean) {
    const f = await seed("retry");
    const { companyId, agentId, issueId, holderId: runId } = f;
    const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID(), decisionId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "fixture", risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "fixture" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId, completionContractSha256: contractId }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId,
      triggerKind: "native_result", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 1,
      policyVersion: "fixture", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId, assessmentId, decisionVersion: 1,
      policyVersion: "fixture", fromStatus: "in_progress", toStatus: "in_progress", reasonCode: "response_wake_waiting_for_input",
      decisionJson: {}, decisionDigest: decisionId, applicationState: "applied" });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", resultId, assessmentId, decisionId });
    await db.update(issues).set({ lastStatusDecisionId: decisionId }).where(eq(issues.id, issueId));
    if (newInput) await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board", body: "Continue" });
    expect(await hasCommittedNativeResponseWakeWait(db, { companyId, issueId, runId, agentId })).toBe(!newInput);
    return { ...f, decisionId };
  }

  it.each([false, true])("checks the holder's committed response wait even if the retry failed last (new input: %s)", async newInput => {
    const { companyId, issueId, retryId } = await responseWait(newInput);
    await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId, issueId });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, retryId))).toHaveLength(newInput ? 1 : 0);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).toHaveLength(0);
  });

  it.each(["current", "during claim", "new input"] as const)("assigned work honors the holder's response wait: %s", async scenario => {
    const f = await responseWait(scenario === "new input");
    await occupyAgent(f);
    const heartbeat = heartbeatService(db);
    const check = () => heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueId });
    if (scenario === "during claim") await db.update(issues).set({ lastStatusDecisionId: null }).where(eq(issues.id, f.issueId));
    const result = scenario === "during claim" ? await atIssueLock(f.issueId, check, { lastStatusDecisionId: f.decisionId }) : await check();
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    expect(wakes.map(w => w.reason)).toEqual(scenario === "new input" ? ["issue_continuation_needed"] : []);
    if (scenario === "current") expect(result).toMatchObject({ outcome: "ok", verdict: { reason: "board_response" } });
    if (scenario === "during claim") expect(result?.outcome).toBe("changed");
  }, 15_000);

  it.each(["refused", "stopped"] as const)("does not strand a refused retry or override a person's Stop: %s", async scenario => {
    const f = await sweep(scenario);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId))).toHaveLength(0);
    if (scenario === "stopped") {
      expect(f.actions).toHaveLength(0);
      return;
    }
    expect(f.actions).toMatchObject([{ ownerType: "board", cause: "configuration_incomplete", nextAction: expect.stringContaining("Stop the other run") }]);
    expect(f.issue.status).toBe("blocked");
  });

  it.each([["other stale", "Stop the other run"], ["spent", "Stop the other run"], ["not stale", "Select an isolated task workspace"],
    ["secret", "A secret this agent needs is not set"]] as const)("gives the board the right step: %s", async (scenario, step) => {
    const f = await sweep(scenario);
    expect(f.actions).toHaveLength(1);
    expect(f.actions[0]).toMatchObject({ ownerType: "board", cause: "configuration_incomplete", evidence: { latestRunId: f.retryId } });
    expect(f.actions[0].nextAction).toContain(step);
    if (scenario !== "secret") expect(f.actions[0].nextAction).not.toMatch(/secret/i);
  });

  it("reads the stranded action by the run it names, with or without an action ID", async () => {
    const f = await sweep("other stale");
    const url = `/api/issues/${f.issue.id}/recovery-actions`;
    const inspect = (runId: string) => request(app).get(url).query({ inspectSourceRunId: runId });
    const [action] = f.actions;
    expect((await inspect(f.retryId).expect(200)).body.active?.id).toBe(action.id);
    const detail = await inspect(f.retryId).query({ inspectSourceActionId: action.id }).expect(200);
    expect(detail.body.actions).toHaveLength(1);
    expect(detail.body.sourceInspection).toBeUndefined();
    expect((await inspect(f.holderId).expect(200)).body.actions).toEqual([]);
    await inspect(f.retryId).query({ inspectSourceActionId: randomUUID() }).expect(404);
    // A recorded file source remains authoritative, even with a different latest execution.
    await db.update(issueRecoveryActions).set({ evidence: { ...action.evidence, runId: f.holderId } })
      .where(eq(issueRecoveryActions.id, action.id));
    expect((await inspect(f.retryId).expect(200)).body.actions).toEqual([]);
    const source = await inspect(f.holderId).query({ inspectSourceActionId: action.id }).expect(200);
    expect(source.body.sourceInspection).toMatchObject({ runId: f.holderId, actionId: action.id });
  });
});
