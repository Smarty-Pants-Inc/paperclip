import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  completionContracts,
  createDb,
  heartbeatRuns,
  issueComments,
  issues,
  type Db,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { nativeRunSavedSucceeded } from "../services/native-runtime/native-accepted-outcome.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import {
  CONTROL_PLANE_CONFORMANCE_OPEN,
  CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../vendor/paperclip-runner/testing.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: Db;

beforeAll(async () => {
  // Persist real wakes without starting a controller to dispatch them.
  vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
  vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
  pg = await startEmbeddedPostgresTestDatabase("issue-comment-interrupt-audit-", { localOnly: true });
  db = createDb(pg.connectionString);
}, 90_000);

afterAll(async () => {
  try {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
  } finally {
    try {
      await pg?.cleanup();
    } finally {
      vi.unstubAllEnvs();
    }
  }
});

async function fixture(runtimeMode: "legacy" | "native") {
  const companyId = randomUUID();
  const responsibleUserId = randomUUID();
  const managerId = randomUUID();
  const managerRunId = randomUUID();
  const hireId = randomUUID();
  const issueId = randomUUID();
  const runId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Interrupt audit", issuePrefix: `I${companyId.slice(0, 7)}` });
  await db.insert(authUsers).values({
    id: responsibleUserId, name: "Task owner", email: `${responsibleUserId}@example.test`,
    createdAt: new Date(), updatedAt: new Date(),
  });
  await db.insert(companyMemberships).values({
    companyId, principalType: "user", principalId: responsibleUserId, status: "active", membershipRole: "owner",
  });
  const runtimeConfig = { heartbeat: { enabled: false } };
  await db.insert(agents).values({
    id: managerId, companyId, name: "Hiring manager", status: "running", lifecycleState: "ready", adapterType: "process", runtimeConfig,
  });
  await db.insert(agents).values({
    id: hireId, companyId, name: "Hire", status: "running", lifecycleState: "ready", reportsTo: managerId, runtimeConfig,
    adapterType: runtimeMode === "native" ? "paperclip_runner" : "process",
    adapterConfig: runtimeMode === "native" ? { provider: "pi_rpc" } : {},
  });
  await db.insert(companyMemberships).values([managerId, hireId].map(principalId => ({
    companyId, principalType: "agent", principalId, status: "active", membershipRole: "member",
  })));
  await db.insert(activityLog).values({
    companyId, actorType: "agent", actorId: managerId, agentId: managerId,
    action: "agent.hire_created", entityType: "agent", entityId: hireId,
  });
  await db.insert(heartbeatRuns).values({
    id: managerRunId, companyId, agentId: managerId, responsibleUserId, status: "running", scopeKind: "company",
  });
  await db.insert(issues).values({
    id: issueId, companyId, title: "Review a draft", status: "in_progress", assigneeAgentId: hireId,
    createdByAgentId: managerId, responsibleUserId,
  });
  await db.insert(heartbeatRuns).values({
    id: runId, companyId, agentId: hireId, responsibleUserId, status: "running", runtimeMode, runtimeModeResolvedAt: new Date(),
    startedAt: new Date(), scopeKind: "issue", issueId, contextSnapshot: { issueId },
    ...(runtimeMode === "native" ? { nativeIssueId: issueId } : {
      // A claimed legacy run still in preparation has no provider work to recover.
      executionStage: "preparing",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    }),
  });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "agent", source: "agent_jwt", agentId: managerId, runId: managerRunId, companyId };
    next();
  });
  const storage = createStorageService(createLocalDiskStorageProvider(join(tmpdir(), `interrupt-audit-${companyId}`)));
  app.use("/api", issueRoutes(db, storage));
  app.use(errorHandler);
  return { app, companyId, managerId, hireId, issueId, runId };
}

type Fixture = Awaited<ReturnType<typeof fixture>>;

async function saveNativeSuccess({ companyId, hireId: agentId, issueId, runId }: Fixture) {
  const completionContractId = randomUUID();
  const completionContractSha256 = "interrupt-audit-contract";
  const identity = { companyId, issueId, runId, agentId, sessionId: runId };
  await db.insert(completionContracts).values({
    id: completionContractId, companyId, issueId, revision: 1,
    schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "standard",
    completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
    canonicalSha256: completionContractSha256,
    contractJson: { revision: "phase6-v1", objective: "Review a draft", criteria: [{ id: "objective", requirement: "Review the draft" }] },
    createdByActorType: "system", createdByActorId: "test",
  });
  await db.update(heartbeatRuns).set({
    completionContractId, completionContractSha256, nativeSessionId: runId, runnerInstanceId: completionContractId,
  }).where(eq(heartbeatRuns.id, runId));
  const port = new PaperclipControlPlanePort(db, {
    ...identity, completionContractId, completionContractSha256,
    sourceInstanceId: completionContractId, controlPlaneSourceInstanceId: "interrupt-audit-control",
  });
  await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: completionContractId });
  // Accept a real native result, but deliberately leave finalization unstarted so lookup still sees a live run.
  await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL });
}

async function interruptWithComment({ app, companyId, issueId, managerId }: Fixture) {
  const body = "Please revise the draft before sending it.";
  const response = await request(app).post(`/api/issues/${issueId}/comments`).send({ body, interrupt: true });
  expect(response.status, String(response.body.code ?? response.body.error ?? "")).toBe(201);
  const [comment] = await db.select().from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
  ));
  expect(comment).toMatchObject({ id: response.body.id, authorAgentId: managerId, body });
  return comment.id;
}

async function readRun({ companyId, runId }: Fixture) {
  const [run] = await db.select({
    status: heartbeatRuns.status,
    runtimeMode: heartbeatRuns.runtimeMode,
    nativePhase: heartbeatRuns.nativePhase,
    errorCode: heartbeatRuns.errorCode,
    resultJson: heartbeatRuns.resultJson,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
  ));
  return run;
}

async function cancellationAudits({ companyId, runId }: Fixture) {
  return db.select({ actorType: activityLog.actorType, actorId: activityLog.actorId,
    entityType: activityLog.entityType, details: activityLog.details,
  }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityId, runId), eq(activityLog.action, "heartbeat.cancelled"),
  ));
}

async function commentActivityDetails({ companyId, issueId, managerId }: Fixture, commentId: string) {
  const rows = await db.select({ actorType: activityLog.actorType, actorId: activityLog.actorId, details: activityLog.details })
    .from(activityLog).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.comment_added"), sql`${activityLog.details} ->> 'commentId' = ${commentId}`,
    ));
  expect(rows).toEqual([{ actorType: "agent", actorId: managerId, details: expect.objectContaining({ commentId }) }]);
  return rows[0]!.details;
}

async function waitForCommentWakeup({ companyId, hireId, managerId, issueId }: Fixture, commentId: string) {
  // The route enqueues off-response. Find the exact receipt before asserting whether it queued or deferred.
  return vi.waitUntil(async () => {
    const [wake] = await db.select({ reason: agentWakeupRequests.reason, status: agentWakeupRequests.status,
      runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload,
    }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, hireId),
      eq(agentWakeupRequests.requestedByActorType, "agent"),
      eq(agentWakeupRequests.requestedByActorId, managerId),
      sql`${agentWakeupRequests.payload} ->> 'issueId' = ${issueId}`,
      sql`${agentWakeupRequests.payload} ->> 'commentId' = ${commentId}`,
    ));
    return wake;
  }, { timeout: 5_000 });
}

describe("POST /api/issues/:id/comments with interrupt:true", () => {
  it("cancels an ordinary live run, audits it once, and records the interrupted run on the comment wake", async () => {
    const f = await fixture("legacy");
    expect(await readRun(f)).toMatchObject({ status: "running", runtimeMode: "legacy" });
    const commentId = await interruptWithComment(f);
    expect(await readRun(f)).toMatchObject({ status: "cancelled", errorCode: "operator_interrupted" });
    expect(await cancellationAudits(f)).toEqual([{
      actorType: "agent", actorId: f.managerId, entityType: "heartbeat_run",
      details: expect.objectContaining({ source: "issue_comment_interrupt", agentId: f.hireId, issueId: f.issueId }),
    }]);

    expect(await commentActivityDetails(f, commentId)).toHaveProperty("interruptedRunId", f.runId);
    const wake = await waitForCommentWakeup(f, commentId);
    expect(wake).toMatchObject({ reason: "issue_commented", status: "queued", payload: { interruptedRunId: f.runId } });
  });

  it("saves the comment without a cancellation audit when native success already won", async () => {
    const f = await fixture("native");
    await saveNativeSuccess(f);
    const before = await readRun(f);
    expect(before).toMatchObject({ status: "running", runtimeMode: "native", nativePhase: "workspace_finalizing" });
    expect(nativeRunSavedSucceeded(before.resultJson)).toBe(true);

    const commentId = await interruptWithComment(f);
    expect(await readRun(f)).toEqual(before);
    expect(await cancellationAudits(f), "heartbeat.cancelled rows for the already-completed native run").toHaveLength(0);
    expect(await commentActivityDetails(f, commentId)).not.toHaveProperty("interruptedRunId");

    // Finalization still owns the issue lock, so the ordinary comment wake waits behind it.
    const wake = await waitForCommentWakeup(f, commentId);
    expect(wake).toMatchObject({
      reason: "issue_execution_deferred", status: "deferred_issue_execution", runId: null,
      payload: { _paperclipWakeContext: { wakeReason: "issue_commented", wakeCommentId: commentId } },
    });
    expect(wake.payload).not.toHaveProperty("interruptedRunId");
    expect(wake.payload).not.toHaveProperty("_paperclipWakeContext.interruptedRunId");
  });
});
