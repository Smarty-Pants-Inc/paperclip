// Fork integration test (real Postgres and the real heartbeat; see helpers/settings-change-conversation.fork.ts for the provider).
// A run stopped at the tool-call limit is continued by the server. When input waits for the task at that moment, the input's own run is
// that continuation: it is told where the stopped turn stood, and the task never reads blocked in between.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { activityLog, agentWakeupRequests, heartbeatRuns, issues, issueThreadInteractions } from "@paperclipai/db";
import { issueService } from "../services/issues.js";
import { settingsChangeFixture, support, type Ran, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const LIMIT = "pi_tool_call_limit_reached";

describe.skipIf(!support.supported)("input that waits at the tool-call limit is the continuation (fork)", () => {
  const { seed, expectStarted } = settingsChangeFixture();

  const statuses = async (t: Seeded) => {
    const changes = await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.updated")));
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    return [...changes.map(change => (change.details as { toStatus?: string; status?: string })?.toStatus ?? (change.details as { status?: string })?.status), task!.status];
  };
  /** A person's comment, sent as the board sends it, without waiting for its run. */
  async function comment(t: Seeded, text: string) {
    const saved = await issueService(t.db).addComment(t.issueId, text, { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: t.issueId, commentId: saved.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: t.owner,
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, commentId: saved.id, wakeCommentId: saved.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }
  /** Everything due by now or within the continuation's short delay, to its end. */
  async function settle(t: Seeded) {
    for (let i = 0; i < 4; i++) {
      await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 10_000));
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
    }
  }
  const after = async (t: Seeded, first: Ran) => {
    const rows = (await t.runs()).filter(row => row.id !== first.row.id);
    return rows.map(row => ({ row, turn: t.turns.find(turn => turn.runId === row.id) ?? null }));
  };
  const HINT = /The previous run stopped because it reached the per-run tool-call limit/;

  it("control: with nothing waiting the server's own continuation says where the turn stood", async () => {
    const t = await seed();
    t.gate.accepts = true;
    t.gate.stopsAtToolLimit = true;
    const first = await t.run();
    expectStarted(first, t.first);
    await settle(t);
    const next = (await after(t, first)).filter(run => run.turn);
    expect(next).toHaveLength(1);
    expect(next[0]!.row).toMatchObject({ status: "succeeded", scheduledRetryReason: LIMIT, nativeSessionId: first.row.nativeSessionId });
    expect(next[0]!.turn!.message).toMatch(HINT);
    expect(await statuses(t)).not.toContain("blocked");
  }, 120_000);

  it.each(["while it works", "right after it ended", "long before the continuation is due", "while the continuation opens"])("a person's comment sent %s", async when => {
    const t = await seed();
    t.gate.accepts = true;
    t.gate.stopsAtToolLimit = true;
    let sent: Promise<void> | undefined;
    if (when === "while it works") t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await comment(t, "Use the short form."); };
    const first = await t.run();
    expectStarted(first, t.first);
    if (when.startsWith("long before")) await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() + 600_000) })
      .where(and(eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.status, "scheduled_retry")));
    if (when === "while the continuation opens") t.gate.whileOpening = async () => {
      t.gate.whileOpening = undefined;
      // Its admission waits for the opening run to stop, so the opening goes on as soon as the comment is saved for the agent.
      sent = comment(t, "Use the short form.");
      await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, t.companyId)))
        .some(wake => wake.reason !== "manual" && JSON.stringify(wake.payload).includes("commentId"))).toBe(true);
    };
    else if (when !== "while it works") await comment(t, "Use the short form.");
    await settle(t);
    await sent;
    await settle(t);
    const next = (await after(t, first)).filter(run => run.turn);
    expect(next.map(run => run.turn!.message).join("\n")).toContain("Use the short form.");
    expect.soft(await statuses(t)).not.toContain("blocked");
    expect.soft(next[0]!.row).toMatchObject({ status: "succeeded", nativeSessionId: first.row.nativeSessionId });
    expect.soft(next[0]!.turn!.message).toContain("Use the short form.");
    expect.soft(next[0]!.turn!.message).toMatch(HINT);
    expect.soft(next).toHaveLength(1);
    // Said once.
    const later = await t.message("Thank you.");
    expect(later!.row).toMatchObject({ status: "succeeded", nativeSessionId: first.row.nativeSessionId });
    expect(later!.turn!.message).not.toMatch(HINT);
  }, 120_000);

  it("an open question wins over a waiting comment: the task waits for the person, and the comment's run is told too", async () => {
    const t = await seed();
    t.gate.accepts = true;
    t.gate.stopsAtToolLimit = true;
    const first = await t.run();
    expectStarted(first, t.first);
    await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, createdByAgentId: t.agentId, kind: "ask_user_questions",
      status: "pending", effectiveResolverPolicy: "human_only", title: "Choose format", payload: { version: 1, supersedeOnUserComment: false,
        questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true, options: [{ id: "text", label: "Text" }] }] } });
    await comment(t, "Use the short form.");
    expect(await statuses(t)).toContain("blocked");
    await settle(t);
    const next = (await after(t, first)).filter(run => run.turn);
    expect(next[0]!.turn!.message).toContain("Use the short form.");
    expect(next[0]!.turn!.message).toMatch(HINT);
  }, 120_000);

  it.each(["after the limit was judged", "before the limit is judged", "while the continuation opens"])("a sub-task's report that waits is the continuation too: %s", async when => {
    const t = await seed();
    t.gate.accepts = true;
    t.gate.stopsAtToolLimit = true;
    const child = randomUUID();
    const report = async () => {
      await t.db.insert(issues).values({ id: child, companyId: t.companyId, parentId: t.issueId, status: "done", title: "Collect the numbers" });
      await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_children_completed", status: "queued", requestedByActorType: "system", requestedByActorId: "native-status-committer", payload: { issueId: t.issueId,
          completedChildIssueId: child, _paperclipWakeContext: { issueId: t.issueId, wakeReason: "issue_children_completed", nativeChildCompletionDecisionId: randomUUID(),
            completedChildIssueId: child, childIssueSummaries: [{ id: child, title: "Collect the numbers", status: "done", summary: "The numbers are in." }] } } });
    };
    if (when.startsWith("before")) t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await report(); };
    const first = await t.run();
    expectStarted(first, t.first);
    if (when.startsWith("after")) await report();
    if (when.startsWith("while")) t.gate.whileOpening = async () => { t.gate.whileOpening = undefined; await report(); };
    await settle(t);
    expect(await statuses(t)).not.toContain("blocked");
    await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
    await settle(t);
    const next = (await after(t, first)).filter(run => run.turn);
    expect(next).toHaveLength(1);
    expect(next[0]!.row).toMatchObject({ status: "succeeded", nativeSessionId: first.row.nativeSessionId });
    expect(next[0]!.turn!.message).toContain("The numbers are in.");
    expect(next[0]!.turn!.message).toMatch(HINT);
    expect(await statuses(t)).not.toContain("blocked");
  }, 120_000);
});
