import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, companies, completionContracts, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueExecutionDecisions, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { heartbeatService } from "../heartbeat.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

const support = await getEmbeddedPostgresTestSupport();

/** A native reviewer requests changes on the task it reviews: its run sends the decision through the real issue route,
 * then reports with paperclip_finish. Real embedded PostgreSQL, the real route, port and finalizer. */
describe.skipIf(!support.supported)("a native reviewer's request for changes", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("native-reviewer-changes-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end();
    await database?.cleanup();
  });

  it("returns the task to the writer and wakes the writer with execution_changes_requested", async () => {
    const companyId = randomUUID(), writerId = randomUUID(), reviewerId = randomUUID(), issueId = randomUUID();
    const runId = randomUUID(), stageId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Review changes", issuePrefix: `C${companyId.slice(0, 7)}` });
    await db.insert(agents).values([{ id: writerId, companyId, name: "Writer", adapterType: "paperclip_runner", status: "active" },
      { id: reviewerId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "active" }]);
    // The writer finished; the configured review stage handed the task to the reviewer.
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the launch page", status: "in_review",
      assigneeAgentId: reviewerId, executionPolicy: { mode: "normal", commentRequired: true,
        stages: [{ id: stageId, type: "review", approvalsNeeded: 1, participants: [{ id: randomUUID(), type: "agent", agentId: reviewerId }] }] },
      executionState: { status: "pending", currentStageId: stageId, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: { type: "agent", agentId: reviewerId }, returnAssignee: { type: "agent", agentId: writerId },
        completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null } });
    const contractId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID(), contractSha256 = `contract-${runId}`;
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Review the launch page", criteria: [{ id: "objective", requirement: "Review it" }] },
      canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
    // The reviewer's native run holds the task.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: reviewerId, nativeIssueId: issueId, status: "running",
      runtimeMode: "native", contextSnapshot: { issueId }, completionContractId: contractId, completionContractSha256: contractSha256,
      nativeSessionId: sessionId, runnerInstanceId: runnerId });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "agent", agentId: reviewerId, companyId, runId, source: "agent_jwt" };
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const changes = "The hero copy must state the signup deadline.";
    const res = await request(app).patch(`/api/issues/${issueId}`).send({ status: "in_progress", comment: changes });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    const [decision] = await db.select().from(issueExecutionDecisions).where(eq(issueExecutionDecisions.issueId, issueId));
    expect(decision).toMatchObject({ outcome: "changes_requested", actorAgentId: reviewerId, createdByRunId: runId });

    // The reviewer's run reports with paperclip_finish; its recorded decision sets where the task goes.
    const identity = { companyId, agentId: reviewerId, issueId, runId };
    const port = new PaperclipControlPlanePort(db, { ...identity, sessionId, completionContractId: contractId,
      completionContractSha256: contractSha256, sourceInstanceId: runnerId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ identity: { ...identity, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, callerResultId: randomUUID() });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });

    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(task).toMatchObject({ status: "in_progress", assigneeAgentId: writerId, assigneeUserId: null });
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wakes.filter(wake => wake.reason === "execution_changes_requested"))
      .toEqual([expect.objectContaining({ agentId: writerId, status: "queued" })]);
  }, 60_000);
});
