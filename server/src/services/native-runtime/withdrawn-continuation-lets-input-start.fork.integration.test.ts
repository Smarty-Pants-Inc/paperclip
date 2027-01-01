import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { afterEach, expect, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agentWakeupRequests, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";

// The continuation has opened its Runner and resumed the conversation, and no turn is reserved yet. Input that comes now
// takes its place: that input's own run must be able to start, with the real Runner and its clean-up.
describeEmbeddedPostgres("a continuation withdrawn while it opens", () => {
  const open = piConversationFixture();
  let leave: (() => Promise<void>) | undefined;
  afterEach(async () => { await leave?.(); leave = undefined; vi.unstubAllEnvs(); });

  // Servers that share their work ask who still owns a run before they settle its Stop. A start that is over has no owner.
  realProcessIt.each(["one server", "shared work"].flatMap(servers => ["a sub-task's report", "a person's comment"].map(kind => [kind, servers] as const)))(
    "lets the run of %s start: %s", async (kind, servers) => {
    const t = await open();
    if (servers === "shared work" && !crossProcessWorkEnabled()) {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      const { host, port, user, pass, database } = (t.db as unknown as { $client: { options: { host: string[]; port: number[]; user: string; pass: string; database: string } } }).$client.options;
      leave = await joinSplitServers(t.db, `postgres://${user}:${pass}@${host[0]}:${port[0]}/${database}`);
    }
    await writeFile(t.mode, "cap");
    await t.wake();
    await writeFile(t.mode, "ok");
    const next = (await t.runs()).find(run => run.status === "scheduled_retry");
    expect(next).toMatchObject({ scheduledRetryReason: "pi_tool_call_limit_reached" });
    let sent: Promise<unknown> | undefined;
    t.edits.duringSetup = async () => {
      t.edits.duringSetup = undefined;
      if (kind === "a person's comment") {
        const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user",
          authorUserId: t.owner, body: "Check the violet ledger" }).returning();
        // Its admission waits for the opening run to stop, so the opening goes on as soon as the comment is saved for the agent.
        sent = t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
        await waitForCondition("the comment is saved for the agent", async () => (await t.db.select().from(agentWakeupRequests)
          .where(eq(agentWakeupRequests.agentId, t.agentId))).some(wake => JSON.stringify(wake.payload).includes(comment!.id)));
        return;
      }
      const child = randomUUID();
      await t.db.insert(issues).values({ id: child, companyId: t.companyId, parentId: t.issueId, status: "done", title: "Check April" });
      await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_children_completed", status: "queued", requestedByActorType: "system", requestedByActorId: "native-status-committer",
        payload: { issueId: t.issueId, completedChildIssueId: child, _paperclipWakeContext: { issueId: t.issueId, wakeReason: "issue_children_completed",
          nativeChildCompletionDecisionId: randomUUID(), completedChildIssueId: child,
          childIssueSummaries: [{ id: child, title: "Check April", status: "done", summary: "April is in." }] } } });
    };
    await t.heartbeat.promoteDueScheduledRetries(next!.scheduledRetryAt!);
    await t.drain();
    await sent;
    expect(t.edits.duringSetup, "the input came while it opened").toBeUndefined();
    const status = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
    expect.soft((await t.runs()).find(run => run.id === next!.id)).toMatchObject({ status: "cancelled", errorCode: "pi_tool_call_limit_start_refused" });
    expect.soft(await status(), "the task waits for nobody").not.toBe("blocked");
    const [finalization] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, next!.id));
    expect.soft(finalization, "nobody holds the withdrawn run any more").toMatchObject({ phase: "terminal_failure", leaseOwner: null });
    await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
    // One round hands the input over, the next one starts its run.
    await t.drain();
    const last = (await t.drain()).at(-1)!;
    expect(await t.runs(), "one run goes on, the input's own").toHaveLength(4);
    expect(last.contextSnapshot).toMatchObject({ wakeReason: kind === "a person's comment" ? "issue_commented" : "issue_children_completed" });
    expect(last.status, last.error ?? "went on").toBe("succeeded");
    expect(new Set((await t.opens()).slice(1))).toEqual(new Set([t.resume]));
  }, 90_000);
});
