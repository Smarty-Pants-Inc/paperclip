// test-budget:allow-standalone-db: a stalled turn's saved result, finalized later by the reconciler. Its cases on an external chat may not extend that chat's upstream suites.
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agentWakeupRequests, approvals, heartbeatRuns, issueApprovals, issues, statusDecisions, workspaceOperations } from "@paperclipai/db";
import { seedInterruptedTurn } from "../../__tests__/helpers/stalled-turn-replay.js";
import type { PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import { db, seedWaitTurn, useExternalChatWaitHarness } from "./__tests__/external-chat-wait-harness.js";
import { reconcileNativeFinalizations } from "./native-finalization-reconciler.js";

// Fork suite. The server went after it had saved the result of a turn that the watchdog interrupted. The next server's
// reconciler finalizes it. Real port, finalizer, committer and PostgreSQL; the turn's own events are written, not lived.
describe("the saved result of a stalled turn (fork)", () => {
  useExternalChatWaitHarness();

  type Fixture = Awaited<ReturnType<typeof seedWaitTurn>>;
  const ofRun = ({ companyId, runId }: Fixture) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
  const ofTask = ({ companyId, issueId }: Fixture) => and(eq(issues.companyId, companyId), eq(issues.id, issueId));

  async function finalize(fixture: Fixture, result: Fixture["result"], terminal: Partial<PrpTerminalState> = {}, meanwhile?: () => Promise<unknown>) {
    const { companyId, issueId, runId, agentId, port } = fixture;
    await port.completeRun({ result, terminal: { ...fixture.terminal, ...terminal }, callerResultId: `stalled-result-${runId}` });
    await meanwhile?.();
    await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize", status: "succeeded" });
    await reconcileNativeFinalizations(db, [runId]);
    return {
      decisions: (await db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions)
        .where(and(eq(statusDecisions.companyId, companyId), eq(statusDecisions.issueId, issueId), eq(statusDecisions.runId, runId)))).map(row => row.reason),
      run: (await db.select().from(heartbeatRuns).where(ofRun(fixture)))[0]!,
      issue: (await db.select().from(issues).where(ofTask(fixture)))[0]!,
      /** The runs that this decision owes the task. */
      owed: await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload} ? 'continuationIdempotencyKey'`)),
    };
  }

  it.each(["agent", "fallback"])("an external turn that waits for an answer: %s response wake", async source => {
    const fixture = await seedWaitTurn("github", [], {}, true);
    const fallback = await seedInterruptedTurn(db, fixture);
    const { decisions } = await finalize(fixture, source === "agent" ? fixture.result : fallback("external-chat-wait-v1", "response"));
    expect(decisions).toEqual([source === "agent" ? "external_chat_response_waiting" : "live_continuation_registered"]);
  });

  it.each([
    ["a first stall", "live_continuation_registered", "in_progress", 1],
    ["a second stall in a row", "stalled_conversation_kept", "blocked", 0],
    ["a task that someone moved on", "response_wake_waiting_for_input", "blocked", 0],
    ["a pending approval", "governed_response_waiting", "in_review", 0],
  ] as const)("a run that ends as cancelled gives up its process, whatever becomes of its task: %s", async (how, reason, status, owedRuns) => {
    const fixture = await seedWaitTurn("github", [], {}, true), { companyId, issueId, agentId } = fixture;
    const fallback = await seedInterruptedTurn(db, fixture, { secondInARow: how === "a second stall in a row" });
    await db.update(heartbeatRuns).set({ processPid: 4242, processGroupId: 4242, processStartedAt: new Date() }).where(ofRun(fixture));
    if (how === "a task that someone moved on") await db.update(issues).set({ status: "blocked" }).where(ofTask(fixture));
    if (how === "a pending approval") {
      const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", requestedByAgentId: agentId,
        payload: { title: "Send the photo" } }).returning();
      await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id, linkedByAgentId: agentId });
    }
    const { decisions, run, issue, owed } = await finalize(fixture, fallback("external-chat-wait-v1", "response"),
      { turnTerminalState: "interrupted", runTerminalState: "cancelled" });
    expect(decisions).toEqual([reason]);
    expect(run).toMatchObject({ status: "cancelled", processPid: null, processGroupId: null, processStartedAt: null,
      resultJson: { cancellation: { source: "control_plane", expected: true, reason: expect.stringContaining("watchdog interrupted this run") } } });
    expect(issue.status).toBe(status);
    expect(owed).toHaveLength(owedRuns);
  });

  it("a result that an earlier server had accepted for a run which the stop cancelled starts no run: the task has its hold", async () => {
    const fixture = await seedWaitTurn("github", [], {}, true), at = new Date().toISOString();
    const fallback = await seedInterruptedTurn(db, fixture);
    // The turn did not end in time after the interrupt, so the stop went on to cancel the run (stalled-turn.fork.ts). Today such
    // a result is refused.
    const cancel = () => db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "run_stalled", finishedAt: new Date(), resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
      '{stallTurnStop,cancelAttempts}', ${JSON.stringify([at])}::jsonb) || ${JSON.stringify({ startupCancellation: { requestedAt: at, errorCode: "run_stalled" } })}::jsonb` })
      .where(ofRun(fixture));
    const { decisions, run, issue, owed } = await finalize(fixture, fallback("external-chat-wait-v1", "response"),
      { turnTerminalState: "interrupted", runTerminalState: "cancelled" }, cancel);
    expect(decisions).toEqual(["response_wake_waiting_for_input"]);
    expect(run).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    expect(issue.status).toBe("in_progress");
    expect(owed).toEqual([]);
  });
});
