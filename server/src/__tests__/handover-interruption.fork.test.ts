// test-budget:allow-standalone-db: isolate this fork regression from upstream interruption suites and the dispatch suite's process-wide admission lock.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { writeDeferredExecutionWait } from "../services/deferred-execution-wait.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("handover while the sender's files are being saved", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("handover-interruption-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });

  it("keeps a deferred assignment pending until dispatch without hiding an exhausted or unrelated hold", async () => {
    const companyId = randomUUID(), sender = randomUUID(), receiver = randomUUID(), interruptedRunId = randomUUID();
    const requestedAt = new Date(Date.now() - 14_000);
    await db.insert(companies).values({ id: companyId, name: "Handover", issuePrefix: `H${companyId.slice(0, 7)}` });
    await db.insert(agents).values([sender, receiver].map(id => ({ id, companyId, name: id, adapterType: "paperclip_runner" })));
    const [issue] = await db.insert(issues).values({ companyId, title: "Continue the file edits", status: "todo",
      assigneeAgentId: receiver }).returning();
    const issueId = issue!.id;
    await db.insert(heartbeatRuns).values({ id: interruptedRunId, companyId, agentId: sender, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", errorCode: "issue_reassigned", createdAt: requestedAt, finishedAt: requestedAt });
    const recovery = createSystemRecovery(interruptedRunId);
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: "resolved", outcome: "blocked", ownerType: "system",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${interruptedRunId}`,
      evidence: { runId: interruptedRunId, systemRecovery: recovery }, nextAction: "Save previous files." }).returning();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board",
      body: "Continue the file edits.", createdAt: requestedAt }).returning();
    const assignment = { issueId, interruptedRunId, executionWait: { reason: "execution_recovery", recoveryActionId: hold!.id } };
    const payload = { ...assignment, commentId: comment!.id,
      _paperclipWakeContext: { wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] } };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId: receiver, source: "assignment",
      reason: "issue_assigned", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "board",
      requestedAt, payload }).returning();
    const read = () => taskInterruptionPresentation(db, issue!);
    const saving = { state: "working", canRetry: false, recoveryStep: "saving_previous_files" };
    expect(await read()).toMatchObject(saving);
    await db.insert(heartbeatRuns).values({ companyId, agentId: receiver, issueId, wakeupRequestId: wake!.id,
      status: "cancelled", errorCode: "execution_reconciliation_required", finishedAt: new Date() });
    expect(await read()).toMatchObject(saving);
    const transition = (state: "complete" | "exhausted", updatedAt = new Date()) => db.update(issueRecoveryActions)
      .set({ updatedAt, evidence: { runId: interruptedRunId, systemRecovery: { ...recovery, state } } })
      .where(eq(issueRecoveryActions.id, hold!.id));
    await transition("complete");
    expect(await read()).toMatchObject({ state: "working", canRetry: false, recoveryStep: "finishing_recovery" });
    const setPayload = (value: Record<string, unknown>) => db.update(agentWakeupRequests).set({ payload: value })
      .where(eq(agentWakeupRequests.id, wake!.id));
    await setPayload(assignment);
    const noNote = await read();
    await setPayload(payload);
    await writeDeferredExecutionWait(db, { companyId, requestId: wake!.id }, { reason: "heartbeat.wakeOnDemand.disabled" });
    const refused = await read();
    expect([noNote, refused]).toMatchObject([{ state: "failed", canRetry: true }, { state: "failed", canRetry: true }]);
    await setPayload({ ...payload, interruptedRunId: randomUUID() });
    expect(await read()).toMatchObject({ state: "failed", canRetry: true });
    await setPayload(payload);
    await transition("complete", new Date(Date.now() - 180_000));
    expect(await read()).toMatchObject({ state: "failed", canRetry: true });
    await transition("exhausted");
    expect(await read()).toMatchObject({ state: "failed", canRetry: true });
  });
});
