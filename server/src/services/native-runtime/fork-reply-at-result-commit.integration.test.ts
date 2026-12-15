// test-budget:allow-standalone-db: fork-only caught RED for the reply at result commit (#26984 A1)
import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { nativeSha256 } from "./canonical.js";
import { issueService } from "../issues.js";
import { createHeartbeatRunState } from "../heartbeat/run-state.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../heartbeat/run-lifecycle.js";
import { createHeartbeatRunCompletion, type HeartbeatRunCompletionDependencies } from "../heartbeat/run-completion.js";
import { resolveHeartbeatRunResponse } from "../heartbeat-run-summary.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The reply waited for the post-turn settle (the agent-file checkpoint, the warm release and the workspace save):
// up to 80 s after the answer was final. It is now posted as soon as the run's result is durable, and the
// completion (or, after a crash, the presenter) reuses it.
suite("a run's reply at its durable result", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-reply-at-result-commit-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await temporary?.cleanup(); });

  // Only the dependencies the publication uses; the completion's other work is not exercised here.
  function completion() {
    const state = createHeartbeatRunState(db);
    const lifecycle = createHeartbeatLifecycle(db, { ...state } as unknown as HeartbeatLifecycleDependencies);
    return createHeartbeatRunCompletion(db, {
      ...state,
      findRunIssueComment: lifecycle.findRunIssueComment,
      findLatestCompletedFinalAgentMessage: lifecycle.findLatestCompletedFinalAgentMessage,
      issuesSvc: issueService(db),
    } as unknown as HeartbeatRunCompletionDependencies);
  }

  async function runWithFinalAnswer(finalAnswer: string, options: { durable?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), turnId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Answers", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Receiver", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Count to fifty", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", contextSnapshot: { issueId },
      // The accepted result's terminal state, written with the result (paperclip-control-plane-port).
      ...(options.durable === false ? {} : { resultJson: { prpRunTerminalState: "succeeded" } }) });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "item.completed", stream: "system",
      level: "info", sourceEventId: `${runId}:final`, protocolSchemaVersion: 1,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", sourceKind: "runner",
        sourceEventId: `${runId}:final`, runId, turnId, itemId: `${turnId}:m2:b1`,
        payload: { kind: "agentMessage", channel: "final", text: finalAnswer,
          item: { id: `${turnId}:m2:b1`, type: "agentMessage", status: "completed", channel: "final", phase: "final_answer" } } } } });
    return { companyId, agentId, issueId, runId, turnId };
  }

  // The run's settle ends and its result is finalized and presented, as the presenter does after a crash.
  async function settle(run: Awaited<ReturnType<typeof runWithFinalAnswer>>, finalAnswer: string) {
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId: run.companyId, issueId: run.issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    const resultJson = {
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: finalAnswer,
        completionClaim: { contractRevision: "test", objectiveSatisfied: true, criteria: [], remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "done" },
    };
    await db.update(heartbeatRuns).set({ status: "succeeded", completionContractId: contractId, finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, run.runId));
    const canonicalSha256 = `sha256:${nativeSha256({ result: resultJson.result, terminal: resultJson.terminal, turnId: run.turnId })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId: run.runId, completionContractSha256: null, canonicalSha256 })}`;
    await db.insert(nativeRunResults).values({ id: resultId, companyId: run.companyId, issueId: run.issueId, runId: run.runId,
      completionContractId: contractId, turnId: run.turnId, serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson,
      createdAt: new Date(Date.now() - 5_000) });
    await db.insert(nativeRunFinalizations).values({ companyId: run.companyId, issueId: run.issueId, runId: run.runId, phase: "observed", resultId });
    await finalizeNativeRun({ db, runId: run.runId, workspaceFinalizeStatus: "succeeded" });
    await recoverCommittedNativeChatResponse(db, { companyId: run.companyId, issueId: run.issueId, runId: run.runId });
  }

  const comments = (issueId: string) => db.select().from(issueComments).where(eq(issueComments.issueId, issueId))
    .orderBy(asc(issueComments.createdAt));

  it("posts the run's reply as soon as its result is durable, before the settle and the completion", async () => {
    const run = await runWithFinalAnswer("41 42 43 44 45 46 47 48 49 50");
    const commentId = await completion().publishReplyAtResultCommit({ runId: run.runId, agent: { id: run.agentId },
      issueId: run.issueId, issueContext: null });
    expect(commentId).not.toBeNull();
    const posted = await comments(run.issueId);
    expect(posted.map(comment => ({ body: comment.body, createdByRunId: comment.createdByRunId, authorAgentId: comment.authorAgentId })))
      .toEqual([{ body: "41 42 43 44 45 46 47 48 49 50", createdByRunId: run.runId, authorAgentId: run.agentId }]);
    const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    expect(current!.status).toBe("running");
  }, 60_000);

  // Never-OK: one reply, whichever path presents the run afterwards (here the presenter, as after a crash between
  // the early reply and the completion), and a second early publication reuses it too.
  it("leaves exactly one reply when the presenter later settles the run, and when the publication runs again", async () => {
    const run = await runWithFinalAnswer("41 42 43 44 45 46 47 48 49 50");
    const first = await completion().publishReplyAtResultCommit({ runId: run.runId, agent: { id: run.agentId },
      issueId: run.issueId, issueContext: null });
    const again = await completion().publishReplyAtResultCommit({ runId: run.runId, agent: { id: run.agentId },
      issueId: run.issueId, issueContext: null });
    expect(again === null || again === first).toBe(true);
    await settle(run, "41 42 43 44 45 46 47 48 49 50");
    const posted = await comments(run.issueId);
    expect(posted.map(comment => comment.id)).toEqual([first]);
    const [settled] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    expect((settled!.resultJson as Record<string, unknown>).presentationDecision).toMatchObject({ commentAction: "reuse", commentId: first });
    // The run still completes: its finalization commits.
    const [finalization] = await db.select({ phase: nativeRunFinalizations.phase }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, run.runId));
    expect(finalization!.phase).toBe("committed");
  }, 60_000);

  // Completion selects the reply exactly as the presenter does (the run's comment found by the final message's reply
  // key, then the same resolver): with the early reply in place it reuses it, for a task and for a conversation.
  it.each([false, true])("lets completion's own selection reuse the early reply (conversation: %s)", async conversation => {
    const run = await runWithFinalAnswer("41 42 43 44 45 46 47 48 49 50");
    const published = await completion().publishReplyAtResultCommit({ runId: run.runId, agent: { id: run.agentId },
      issueId: run.issueId, issueContext: conversation ? { conversationAgentId: run.agentId, conversationUserId: "local-board" } as never : null });
    const state = createHeartbeatRunState(db);
    const lifecycle = createHeartbeatLifecycle(db, { ...state } as unknown as HeartbeatLifecycleDependencies);
    const finalAgentMessage = await lifecycle.findLatestCompletedFinalAgentMessage(run.runId, run.companyId);
    const existingComment = await lifecycle.findRunIssueComment(run.runId, run.companyId, run.issueId, {}, finalAgentMessage?.replyKey);
    const resolved = resolveHeartbeatRunResponse({ resultJson: {}, existingComment, finalAgentMessage,
      nativeConversationFinalResponse: conversation, nativeFinalAnswer: true });
    expect(resolved.decision).toMatchObject({ commentAction: "reuse", commentId: published });
  }, 60_000);

  // The early reply changes nothing about the person's next message: the run still holds the task until its settle
  // ends, as before, and the person's message is saved as usual.
  it("leaves the person's next message to the task as before", async () => {
    const run = await runWithFinalAnswer("41 42 43");
    await completion().publishReplyAtResultCommit({ runId: run.runId, agent: { id: run.agentId },
      issueId: run.issueId, issueContext: null });
    const next = await issueService(db).addComment(run.issueId, "Thanks, now count to sixty.", { userId: "local-board" });
    expect(next.authorAgentId).toBeNull();
    const [issue] = await db.select({ executionRunId: issues.executionRunId }).from(issues).where(eq(issues.id, run.issueId));
    expect(issue!.executionRunId).toBe(run.runId);
    expect((await comments(run.issueId)).map(comment => comment.body)).toEqual(["41 42 43", "Thanks, now count to sixty."]);
  }, 60_000);

  // Never-OK: no reply without a durable result.
  it("posts nothing before the run's result is durable", async () => {
    const run = await runWithFinalAnswer("41 42 43", { durable: false });
    expect(await completion().publishReplyAtResultCommit({ runId: run.runId, agent: { id: run.agentId },
      issueId: run.issueId, issueContext: null })).toBeNull();
    expect(await comments(run.issueId)).toEqual([]);
  }, 60_000);
});
