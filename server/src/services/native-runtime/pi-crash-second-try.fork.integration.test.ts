// Fork: after a failed turn the server tries once more by itself, in the same conversation. When Pi crashed at the start of
// that second try, the one resume counted as used, although Pi never opened the conversation, and a person had to press
// Retry. Real queue, worker, PostgreSQL, executor and Runner; only the provider behind the Pi command is a stand-in.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, issueComments, issues } from "@paperclipai/db";
import { join } from "node:path";
import { requestTaskRetry } from "../task-retry.js";
import { readFile, writeFile } from "node:fs/promises";
import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { freshAfterReset, resetBeforeTurn } from "../../__tests__/helpers/reset-before-turn.fork.js";
import { attentionService } from "../attention.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

describeEmbeddedPostgres("a Pi crash in the automatic second try after a failed turn", () => {
  const open = piConversationFixture();

  /** A turn that is accepted and then fails, and the server's own second try, in which Pi doesn't open the conversation. */
  async function crashedSecondTry(fault: "timeout" | "exit") {
    const t = await open();
    await writeFile(t.mode, "accepted-then-failed");
    // The second try starts as soon as the failed turn is settled.
    t.edits.beforeCheckout = async () => { if ((await t.runs()).length > 2) { delete t.edits.beforeCheckout; await writeFile(t.mode, fault); } };
    await t.wake();
    await expect.poll(async () => {
      await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
      return (await t.drain()).length;
    }, { timeout: 30_000 }).toBe(3);
    const failed = (await t.runs())[1]!;
    expect(failed.status).toBe("failed");
    expect(failed.errorCode).not.toBe("native_provider_process_crashed");
    const crashed = (await t.runs())[2]!;
    expect(crashed, crashed.error ?? "second try").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed",
      nativeSessionId: t.first.nativeSessionId });
    const pass = async (minutes = 0) => {
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      return t.drain();
    };
    const cards = async () => (await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "all" })).items
      .filter(item => item.subject.kind === "recovery_action" && item.subject.metadata?.sourceIssueId === t.issueId);
    return { ...t, pass, cards, turnCount: async () => (await readFile(t.turns, "utf8")).split("\n").length - 1 };
  }

  realProcessIt.each(["timeout", "exit"] as const)("goes on by itself in the same conversation: %s", async fault => {
    const t = await crashedSecondTry(fault);
    const turns = await t.turnCount();
    await writeFile(t.mode, "ok");
    const runs = await t.pass();
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "failed", "succeeded"]);
    expect(runs[3]!.nativeSessionId).toBe(t.first.nativeSessionId);
    expect((await t.opens()).slice(1)).toEqual([t.resume, t.resume, t.resume]);
    expect(await t.turnCount()).toBe(turns + 1);
    expect(await t.cards()).toEqual([]);
    for (const minutes of [0, 5, 65]) await t.pass(minutes);
    expect(await t.runs(), "once").toHaveLength(4);
  }, 180_000);

  realProcessIt.each(["beforeResume", "afterResume"] as const)("Reset Sessions on a second connection: %s", async phase => {
    const t = await crashedSecondTry("exit"), other = t.otherHeartbeat();
    await writeFile(t.mode, "ok");
    let opening = "";
    t.edits[phase] = async () => {
      delete t.edits[phase];
      if (phase === "afterResume") {
        const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
          authorType: "user", authorUserId: t.owner, body: "Check the violet ledger" }).returning();
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      }
      opening = await resetBeforeTurn(t, other, phase === "afterResume");
    };
    await t.pass();
    expect(opening).toBeTruthy();
    expect(await t.turnCount()).toBe(2);
    await freshAfterReset(t, opening);
    await t.pass(65);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume, "thread/start:-"]);
    expect(await t.turnCount()).toBe(3);
    if (phase === "afterResume") {
      // The completion contract can repeat its criterion, not a second request.
      expect((await t.inputs()).map(text => text.split(/\\*"criteria\\*":/)[0]!.split("Check the violet ledger").length - 1)).toEqual([0, 0, 1]);
    }
    expect(await t.cards()).toEqual([]);
  }, 180_000);

  realProcessIt("a task reset leaves the other task's restore alone", async () => {
    const t = await crashedSecondTry("exit"), taskKey = randomUUID();
    await t.db.insert(agentTaskSessions).values({ companyId: t.companyId, agentId: t.agentId, adapterType: "paperclip_runner", taskKey });
    await writeFile(t.mode, "ok");
    let cleared = 0;
    t.edits.afterResume = async () => { cleared = (await t.otherHeartbeat().resetRuntimeSession(t.agentId, { taskKey }))!.clearedTaskSessions; };
    expect((await t.pass()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(cleared).toBe(1);
    expect(await t.turnCount()).toBe(3);
    expect((await t.opens()).at(-1)).toBe(t.resume);
  }, 180_000);

  realProcessIt.each(["first", "second"] as const)("hears her once when the queued restore of the %s try is cancelled", async which => {
    const t = which === "second" ? await crashedSecondTry("exit") : await open();
    if (which === "first") {
      await writeFile(t.mode, "exit");
      await t.wake();
    }
    const before = await t.runs();
    expect(before.at(-1)).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    await writeFile(t.mode, "ok");
    t.edits.holdClaim = true;
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const restore = (await t.runs()).at(-1)!;
    expect(restore).toMatchObject({ status: "queued", startedAt: null, retryOfRunId: before.at(-1)!.id,
      contextSnapshot: { wakeReason: "issue_recovery_action_restored", requireSameSession: true } });

    // Her message and the move back to To do both land before claim. Either can reach the queue first.
    const toDo = () => t.db.update(issues).set({ status: "todo" }).where(eq(issues.id, t.issueId));
    if (which === "second") await toDo();
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
      authorType: "user", authorUserId: t.owner, body: "Check the violet ledger" }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    if (which === "first") await toDo();
    const receipts = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
      eq(agentWakeupRequests.agentId, t.agentId)))).filter(w => w.payload?.commentId === comment!.id);
    const [saved] = await receipts();
    expect(saved).toMatchObject({ status: "coalesced", runId: restore.id, requestedByActorType: "user", requestedByActorId: t.owner });
    expect((await t.runs()).at(-1)).toMatchObject({ id: restore.id, status: "queued", startedAt: null });

    t.edits.holdClaim = false;
    await t.drain();
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const after = (await t.drain()).slice(before.length);
    expect(after[0]).toMatchObject({ id: restore.id, status: "cancelled", startedAt: null, errorCode: "issue_not_in_progress" });
    expect(after.slice(1)).toMatchObject([{ status: "succeeded", wakeupRequestId: saved!.id, responsibleUserId: t.owner,
      contextSnapshot: { wakeReason: "issue_commented", wakeCommentIds: [comment!.id] } }]);
    expect(await receipts()).toMatchObject([{ id: saved!.id, status: "completed", runId: after[1]!.id }]);
    expect(await readFile(join(t.root, "deliveries"), "utf8")).toBe(which === "second" ? "0\n0\n1\n" : "0\n1\n");
  }, 180_000);

  realProcessIt("the failed turn after the crash exhausts the one second try", async () => {
    const t = await crashedSecondTry("exit");
    await writeFile(t.mode, "accepted-then-failed");
    await t.pass();
    await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
    const runs = await t.drain();
    const [, , crashed, restored] = runs;
    expect(restored).toMatchObject({ status: "failed", errorCode: "adapter_failed", nativeSessionId: t.first.nativeSessionId,
      retryOfRunId: crashed!.id });
    const [hold] = await t.holds();
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored", cause: "native_provider_process_crashed",
      evidence: { continuationDelivery: "delivered", continuationRunId: restored!.id, freshContinuation: { sourceRunId: crashed!.id, session: "kept" } } });
    const [receipt] = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
      eq(agentWakeupRequests.id, restored!.wakeupRequestId!)));
    expect(receipt).toMatchObject({ runId: restored!.id, requestedByActorId: "execution-recovery",
      idempotencyKey: `execution-reconciliation:${hold!.id}`, payload: { recoveryActionId: hold!.id, issueId: t.issueId } });
    expect(restored!.resultJson?.finalizationReasonCode).toBe("native_run_failed_continuation_exhausted");
    expect(runs).toHaveLength(4);
    expect(await t.turnCount()).toBe(3);
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]?.status).toBe("blocked");
    const feed = await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "all" });
    expect(feed.items.some(item => item.subject.id === t.issueId || item.subject.metadata?.sourceIssueId === t.issueId)).toBe(true);
  }, 180_000);

  realProcessIt("does not keep again when the failed parent was a person's same-session Retry", async () => {
    const t = await open(undefined, true);
    await writeFile(t.mode, "policy");
    const [, refusal] = await t.wake();
    expect(refusal!.resultJson?.finalizationReasonCode).toBe("provider_policy_refusal");
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: refusal!.id, idempotencyKey: randomUUID() });
    expect(retry.accepted).toBe(true);
    await writeFile(t.mode, "accepted-then-failed");
    t.edits.beforeCheckout = async () => {
      if ((await t.runs()).length === 4) { delete t.edits.beforeCheckout; await writeFile(t.mode, "exit"); }
    };
    await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    await expect.poll(async () => {
      await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
      return (await t.drain())[3]?.status;
    }, { timeout: 30_000 }).toBe("failed");
    const [, , parent, child] = await t.runs();
    expect(parent).toMatchObject({ status: "failed", nativeSessionId: t.first.nativeSessionId,
      contextSnapshot: { taskRetryRequestId: retry.requestId }, resultJson: { finalizationReasonCode: "run_failed_partial_evidence_preserved" } });
    expect(child).toMatchObject({ errorCode: "native_provider_process_crashed", nativeSessionId: parent!.nativeSessionId });
    await writeFile(t.mode, "ok");
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    expect(await t.drain()).toHaveLength(4);
    expect(await t.holds()).toContainEqual(expect.objectContaining({ ownerType: "board", status: "active",
      cause: "native_provider_process_crashed" }));
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume]);
  }, 180_000);

  realProcessIt("goes to a person, with a card, when Pi crashes a second time in a row", async () => {
    const t = await crashedSecondTry("exit");
    expect((await t.pass()).at(-1)).toMatchObject({ errorCode: "native_provider_process_crashed" });
    expect(await t.runs()).toHaveLength(4);
    await writeFile(t.mode, "ok");
    for (const minutes of [0, 5, 65]) await t.pass(minutes);
    expect(await t.runs(), "nothing starts by itself").toHaveLength(4);
    expect((await t.holds()).filter(hold => hold.status === "active")).toMatchObject([{ ownerType: "board" }]);
    expect(await t.cards()).toHaveLength(1);
  }, 180_000);
});
