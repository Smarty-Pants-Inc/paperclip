import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { nativeSha256 } from "./canonical.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// An agent posts a progress comment while it works, then ends its turn with a
// different final answer. The final answer is the run's answer: it must be saved,
// not replaced by the earlier comment.
suite("a task's final answer after the agent's earlier comment", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-final-after-comment-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function finishedRun(earlierComments: string | string[], finalAnswer: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), turnId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Answers", issuePrefix: `A${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Receiver", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Count to fifty", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    // The agent's comments, oldest first, saved while the run worked.
    const earlier = [earlierComments].flat();
    await db.insert(issueComments).values(earlier.map((body, index) => ({ companyId, issueId, authorAgentId: agentId,
      authorType: "agent" as const, createdByRunId: runId, body, createdAt: new Date(Date.now() - 60_000 + index * 1_000) })));
    // The turn's completed final answer.
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "item.completed", stream: "system",
      level: "info", sourceEventId: `${runId}:final`, protocolSchemaVersion: 1,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", sourceKind: "runner",
        sourceEventId: `${runId}:final`, runId, turnId, itemId: `${turnId}:m2:b1`,
        payload: { kind: "agentMessage", channel: "final", text: finalAnswer,
          item: { id: `${turnId}:m2:b1`, type: "agentMessage", status: "completed", channel: "final", phase: "final_answer" } } } } });
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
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
      .where(eq(heartbeatRuns.id, runId));
    const canonicalSha256 = `sha256:${nativeSha256({ result: resultJson.result, terminal: resultJson.terminal, turnId })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, turnId,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson, createdAt: new Date(Date.now() - 5_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
    await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))
      .orderBy(asc(issueComments.createdAt));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return { bodies: comments.map(comment => comment.body), ids: comments.map(comment => comment.id),
      decision: (run!.resultJson as Record<string, unknown> | null)?.presentationDecision };
  }

  it.each([
    { earlier: "Checking invoice 142 now.", final: "42" },
    { earlier: "Not finished checking yet.", final: "No" },
  ])("saves a short final answer that only appears inside a word of the earlier comment: $final", async ({ earlier, final }) => {
    const settled = await finishedRun(earlier, final);
    expect(settled.bodies).toEqual([earlier, final]);
    expect(settled.decision).toMatchObject({ chosenSource: "final_agent_message", commentAction: "create" });
  }, 60_000);

  it("saves a final answer that differs from the earlier comment as its own reply", async () => {
    const settled = await finishedRun("I received the hand-over. I'll create count.md now.", "41 42 43 44 45 46 47 48 49 50");
    expect(settled.bodies).toEqual(["I received the hand-over. I'll create count.md now.", "41 42 43 44 45 46 47 48 49 50"]);
    expect(settled.decision).toMatchObject({ chosenSource: "final_agent_message", commentAction: "create" });
  }, 60_000);

  it("keeps the earlier comment as the answer when it already holds the final text", async () => {
    const settled = await finishedRun("Done. The count is:\n\n41 42 43 44 45 46 47 48 49 50", "41 42 43 44 45 46 47 48 49 50");
    expect(settled.bodies).toEqual(["Done. The count is:\n\n41 42 43 44 45 46 47 48 49 50"]);
    expect(settled.decision).toMatchObject({ chosenSource: "existing_issue_comment", commentAction: "reuse" });
  }, 60_000);

  it.each([
    { shape: "the same text", answer: "41 42 43 44 45 46 47 48 49 50", note: "Checking the file once more before I finish.",
      final: "41 42 43 44 45 46 47 48 49 50" },
    { shape: "whole lines in longer prose", answer: "Here is the count you asked for:\n\n41 42 43 44 45 46 47 48 49 50\n\nIt is also in count.md.",
      note: "Checking the file once more before I finish.", final: "41 42 43 44 45 46 47 48 49 50" },
    { shape: "a labelled line", answer: "Done. The count is:\n41 42 43", note: "I saved count.md.", final: "41 42 43" },
  ])("keeps an earlier comment holding the final answer ($shape) when a later note follows it", async ({ answer, note, final }) => {
    const settled = await finishedRun([answer, note], final);
    expect(settled.bodies).toEqual([answer, note]);
    expect(settled.decision).toMatchObject({ chosenSource: "existing_issue_comment", commentAction: "reuse", commentId: settled.ids[0] });
  }, 60_000);
});
