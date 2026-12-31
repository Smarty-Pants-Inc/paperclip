// Fork: two accepted review results, neither with a delivered turn. Writing the earlier coordinator last
// must not retire the later result when projecting its status fails once.
import { and, eq, inArray } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";
import { db, seedPriorCompletionReview, seedWaitTurn, useExternalChatWaitHarness } from "./__tests__/external-chat-wait-harness.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";

describeEmbeddedPostgres("review finalization without delivery records", () => {
  useExternalChatWaitHarness();

  it("retries the later review after a status write fails even when the prior claim was recorded last", async () => {
    const f = await seedWaitTurn("github", [{ kind: "review", ownerClass: "human", summary: "Review the revised answer." }], {
      reportedWorkDisposition: "needs_review", continuation: undefined,
    });
    await db.update(issues).set({ responsibleUserId: f.userId }).where(eq(issues.id, f.issueId));
    const prior = await seedPriorCompletionReview(f);
    const ids = [prior.sourceRunId!, f.runId];
    const runs = await db.select({ id: heartbeatRuns.id, made: heartbeatRuns.createdAt, claim: nativeRunFinalizations.createdAt })
      .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
      .where(and(eq(heartbeatRuns.companyId, f.companyId), inArray(heartbeatRuns.id, ids))).orderBy(heartbeatRuns.createdAt);
    expect(runs.map(run => run.id)).toEqual(ids);
    expect(runs[0]!.claim.getTime()).toBeGreaterThan(runs[1]!.claim.getTime());
    expect(await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, f.companyId), inArray(heartbeatRunEvents.runId, ids),
      inArray(heartbeatRunEvents.eventType, ["turn.started", "turn.accepted"]),
    ))).toHaveLength(0);
    const input = { db, runId: f.runId, workspaceFinalizeStatus: "succeeded" as const, projectRunStatus: true };
    expect(await finalizeNativeRun({ ...input, failpoint: "status_projection" })).toMatchObject({ phase: "retryable_failure" });
    expect(await finalizeNativeRun(input)).toMatchObject({ phase: "committed" });
    const [decision] = await db.select({ runId: statusDecisions.runId }).from(issues)
      .innerJoin(statusDecisions, eq(statusDecisions.id, issues.lastStatusDecisionId)).where(eq(issues.id, f.issueId));
    expect(decision?.runId).toBe(f.runId);
  });
});
