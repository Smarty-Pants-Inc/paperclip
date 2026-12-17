import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { nativeSha256 } from "./canonical.js";

// A native run that FAILS (a provider process killed under it) is finished by the native finalizer, which projects its failed status and promotes the next deferred work itself: the run's
// end never goes through the wake queue's release. A person's message steered into its turn (acknowledged, its own wake cancelled) must still get its wake back there: real PostgreSQL,
// the real finalizer and projection. The server's own failure notice, saved for the failed run, does not answer the message.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a failed native run's end releases its steered messages", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("failed-native-release-"); db = createDb(temporary.connectionString); }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function failedRun(terminal: "failed" | "succeeded") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), turnId = randomUUID(), sessionId = randomUUID();
    const userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Failed", issuePrefix: `F${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active", conversationSessionGeneration: 1 });
    const t0 = Date.now() - 600_000;
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "KIWI", createdAt: new Date(t0 + 30_000), updatedAt: new Date(t0 + 30_000) }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented", status: "cancelled", requestedByActorType: "user",
      requestedByActorId: userId, idempotencyKey: `conversation-comment:${message!.id}`, finishedAt: new Date(t0 + 60_000),
      payload: { issueId, commentId: message!.id, _paperclipWakeContext: { issueId, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } } }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, nativeSessionId: sessionId, runtimeMode: "native", status: "running", responsibleUserId: userId,
      startedAt: new Date(t0), contextSnapshot: { issueId, conversationSessionGeneration: 1 },
      resultJson: { queuedSteeringAcknowledgements: { [message!.id]: { status: "acknowledged", queueId: wake!.id, turnId, afterEventSeq: 2, acknowledgedAt: new Date(t0 + 60_000).toISOString() } } } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    // The turn started and the message entered it: the provider process was killed before any final.
    const event = (seq: number, eventType: string, itemId: string, payload: Record<string, unknown>) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType,
      stream: "system", level: "info", sourceEventId: `${runId}:${seq}`, protocolSchemaVersion: 1,
      payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId, itemId, payload } } });
    await event(1, "turn.started", turnId, {});
    await event(2, "item.started", `${turnId}:input:${message!.id}`, { kind: "userMessage" });
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    const resultJson = {
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: terminal === "failed" ? "blocked" : "done", summary: "The Pi run failed before it completed.",
        completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [], remainingWork: [] }, evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: terminal, turnTerminalState: terminal === "failed" ? "failed" : "completed",
        reportedWorkDisposition: terminal === "failed" ? "blocked" : "done" },
    };
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
    const canonicalSha256 = `sha256:${nativeSha256({ result: resultJson.result, terminal: resultJson.terminal, turnId })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, turnId, serverFingerprint, canonicalSha256, schemaStatus: "accepted",
      resultJson, createdAt: new Date(t0 + 120_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [run] = await db.select({ status: heartbeatRuns.status, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'commentId' = ${message!.id}`));
    const [afterWake] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    const notices = await db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId)));
    return { status: run!.status, wakeStatus: afterWake!.status, releases: (run!.resultJson as Record<string, unknown>).steeredWakeReleases, wakes, notices: notices.map(n => n.body), messageId: message!.id };
  }

  it("a run that ends failed gives the cancelled wake back to its steered message", async () => {
    const ended = await failedRun("failed");
    process.stdout.write(`FAILEDEND status=${ended.status} wake=${ended.wakeStatus} releases=${JSON.stringify(ended.releases)} notices=${JSON.stringify(ended.notices)}\n`);
    expect(ended.status).toBe("failed");
    expect(ended.wakeStatus).not.toBe("cancelled");
    expect(ended.releases).toHaveProperty(ended.messageId);
  }, 60_000);
});
