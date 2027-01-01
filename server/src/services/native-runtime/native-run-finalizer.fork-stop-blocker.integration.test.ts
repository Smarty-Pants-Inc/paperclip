// test-budget:allow-standalone-db: isolate the Stop and attention feed from other finalization and recovery cases.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, completionContracts, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import {
  CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../../vendor/paperclip-runner/testing.js";
import { attentionService } from "../attention.js";
import { issueService } from "../issues.js";
import { admitPersonStop } from "./native-person-stop-delivery.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

describe("Stop while a native result is waiting to be applied", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-stop-blocker-", { localOnly: true });
    db = createDb(temporary.connectionString);
  });
  afterAll(async () => {
    await db?.$client.end();
    await temporary?.cleanup();
  });

  async function task() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), blockerId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stop", issuePrefix: `S${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "codex_local", status: "running" });
    await db.insert(issues).values([
      { id: issueId, companyId, title: "Work", status: "todo", assigneeAgentId: agentId },
      { id: blockerId, companyId, title: "Dependency", status: "todo", assigneeAgentId: agentId },
    ]);
    return { companyId, agentId, issueId, blockerId };
  }

  it.each([false, true])("commits the stopped run without a recovery card (blocker added mid-run: %s)", async (blocked) => {
    const { companyId, agentId, issueId, blockerId } = await task();
    const svc = issueService(db);
    const runId = randomUUID(), contractId = randomUUID(), contractHash = randomUUID();
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "standalone-v1", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", canonicalSha256: contractHash,
      contractJson: { revision: "standalone-v1", objective: "Work", criteria: [{ id: "objective", requirement: "Work" }] },
      createdByActorType: "system", createdByActorId: "test",
    });
    const [run] = await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, issueId, status: "running", runtimeMode: "native", startedAt: new Date(),
      nativeIssueId: issueId, nativeSessionId: runId, runnerInstanceId: contractId, completionContractId: contractId,
      completionContractSha256: contractHash, contextSnapshot: { issueId },
    }).returning();
    await svc.checkout(issueId, agentId, ["todo"], runId);
    const identity = { companyId, issueId, runId, agentId, sessionId: runId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId,
      completionContractSha256: contractHash, sourceInstanceId: contractId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: contractId });
    const blockers = blocked ? [blockerId] : [];
    if (blocked) await new PaperclipRunnerToolAuthority(db, { companyId, issueId, agentId, runId }).execute({
      tool: "set_dependencies", callId: randomUUID(),
      arguments: { idempotencyKey: randomUUID(), blockedByTaskIds: blockers },
    });
    expect((await svc.getDependencyReadiness(issueId)).unresolvedBlockerIssueIds).toEqual(blockers);
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: randomUUID() });
    const userId = "board-user";
    await expect(admitPersonStop(db, run!, { pressedAt: new Date().toISOString(), userId, requestId: null }))
      .resolves.toMatchObject({ kind: "finalization" });

    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [saved] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(saved).toMatchObject({ phase: "committed", failureCode: null, failureDetail: null, decisionId: expect.any(String) });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue).toMatchObject({ status: "in_progress", lastStatusDecisionId: saved!.decisionId, checkoutRunId: null });
    expect((await svc.getDependencyReadiness(issueId)).unresolvedBlockerIssueIds).toEqual(blockers);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);
    const feed = await attentionService(db).list(companyId, { userId, view: "company" });
    expect(feed.items.filter(item => item.sourceKind === "recovery_action")).toEqual([]);
    if (blocked) await expect(svc.checkout(issueId, agentId, ["in_progress"], randomUUID()))
      .rejects.toThrow("Issue is blocked by unresolved blockers");
  });

  it("still rejects a blocked start by update or checkout", async () => {
    const { issueId, agentId, blockerId } = await task();
    const svc = issueService(db);
    await svc.update(issueId, { blockedByIssueIds: [blockerId] });
    await expect(svc.update(issueId, { status: "in_progress" })).rejects.toThrow("Issue is blocked by unresolved blockers");
    await expect(svc.checkout(issueId, agentId, ["todo"], randomUUID())).rejects.toThrow("Issue is blocked by unresolved blockers");
  });
});
