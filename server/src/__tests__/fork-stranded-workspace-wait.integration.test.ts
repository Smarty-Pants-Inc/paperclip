import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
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

  async function sweep(scenario: "live" | "no retry" | "earlier row" | "own stale" | "other stale" | "not stale" | "secret" | "retry" | "spent" | "refused" | "stopped") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const holderId = randomUUID(), retryId = randomUUID();
    const holderIssueId = scenario === "other stale" ? randomUUID() : issueId;
    const checkAt = ["retry", "spent", "refused", "stopped"].includes(scenario) ? null : new Date(Date.now() + 60 * 60_000);
    await db.insert(companies).values({ id: companyId, name: "Shared workspace", defaultResponsibleUserId: "board", issuePrefix: `SW${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: scenario === "refused" ? { provider: "openai_dot" } : {} });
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
