import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests, issueComments, issues, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { ManagedProjectAuthCheckUnavailableError } from "../managed-project-auth-check-unavailable-error.js";
import { requestTaskRetry } from "../task-retry.js";
import { issueService } from "../issues.js";
import { contextCompactionService } from "../context-compaction.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("Pi provider crash at run.attach", () => {
  const task = piCrashFixture();

  realProcessIt.each(["system", "move_forward", "run-detail Retry", "message", "/new"])("%s takes the recorded crash continuation once", async carrier => {
    const t = await task();
    expect(await t.status()).toBe("in_progress");
    expect(await t.cards()).toHaveLength(0);
    expect(await t.holds()).toMatchObject([{ cause: "native_provider_process_crashed", ownerType: "system", status: "active" }]);
    await t.settle();
    if (carrier === "run-detail Retry") {
      await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
        failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId, taskId: t.issueId }, contextSnapshot: { actorId: t.owner, responsibleUserId: t.owner,
          triggeredBy: "board", forceFreshSession: false } });
    } else if (carrier === "move_forward") {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
        actorSource: "local_implicit", observedRunId: t.crashed.id, retryAction: "move_forward", idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    } else if (carrier !== "system") {
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
        authorType: "user", authorUserId: t.owner, body: carrier === "/new" ? "/new" : "Check April too." }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment",
          wakeReason: "issue_commented", ...(carrier === "/new" ? { forceFreshSession: true } : {}) } });
    }
    const runs = await t.recover("ok");
    expect(runs).toHaveLength(3);
    const next = runs[2]!;
    if (carrier === "run-detail Retry") expect(next).toMatchObject({ retryOfRunId: t.crashed.id,
      contextSnapshot: { wakeReason: "retry_failed_run", requireSameSession: true } });
    expect(next.contextSnapshot?.forceFreshSession === true).toBe(carrier === "/new");
    if (carrier === "move_forward") {
      // Retry on this projectless task selects an isolated workspace. With the implicit reset
      // cleared, the workspace check still refuses the rebind; it must not start a fresh thread.
      expect(next.contextSnapshot?.taskRetryRequestId).toBeTruthy();
      expect(next.errorCode).toBe("native_checkpoint_resume_refused");
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
      return;
    }
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, carrier === "/new" ? "thread/start:-" : t.resume]);
    expect(next.status, next.error ?? "reply").toBe("succeeded");
    const [reply] = await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, next.id));
    expect(reply).toMatchObject({ schemaStatus: "accepted", resultJson: { result: { summary: "March checked." } } });
    if (carrier === "/new") expect(next.nativeSessionId).not.toBe(t.first.nativeSessionId);
    else expect(next).toMatchObject({ nativeSessionId: t.first.nativeSessionId, runnerProfileJson: { sessionCheckpoint: {
      sessionId: t.checkpoint.sessionId, providerSessionId: t.checkpoint.providerSessionId } } });
  }, 120_000);

  realProcessIt.each([
    ["cap", "pi_tool_call_limit_reached"],
    ["environment blocker", "native_environment_blocker"],
    ["agent blocker", "native_agent_blocker_continuation"],
  ] as const)("%s: %s resumes the recovered turn's session without its crash receipt", async (mode, reason) => {
    const t = await task();
    const [, , recovered, planned] = await t.recover(mode);
    const [hold] = await t.holds();
    expect(hold).toMatchObject({ evidence: { continuationRunId: recovered!.id } });
    expect(recovered).toMatchObject({ status: "succeeded", retryOfRunId: t.crashed.id, nativeSessionId: t.first.nativeSessionId,
      contextSnapshot: { requireSameSession: true, recoveryActionId: hold!.id } });
    expect(planned).toMatchObject({ status: "scheduled_retry", retryOfRunId: recovered!.id, scheduledRetryReason: reason });
    const [wake] = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, planned!.wakeupRequestId!));
    expect(wake).toMatchObject({ runId: planned!.id, reason });
    for (const context of [planned!.contextSnapshot, wake!.payload]) {
      expect(context).toMatchObject({ wakeReason: reason, livenessContinuationSourceRunId: recovered!.id });
      expect.soft(context).not.toHaveProperty("requireSameSession");
      expect.soft(context).not.toHaveProperty("recoveryActionId");
      expect(context).not.toHaveProperty("forceFreshSession");
    }
    await writeFile(t.mode, "ok");
    await t.heartbeat.promoteDueScheduledRetries(planned!.scheduledRetryAt!);
    const next = (await t.drain()).find(run => run.id === planned!.id);
    expect(next, next?.error ?? "planned follow-up").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\nturn\n");
    expect(await t.status()).not.toBe("blocked");
  }, 120_000);

  realProcessIt("a recovery that fails before its turn retries on the same saved conversation", async () => {
    const t = await task();
    const [hold] = await t.holds();
    t.edits.beforeDispatch = async () => {
      delete t.edits.beforeDispatch;
      throw new ManagedProjectAuthCheckUnavailableError("timeout");
    };
    const [, , failed, retry] = await t.recover("ok");
    const receipt = { requireSameSession: true, recoveryActionId: hold!.id };
    expect(failed).toMatchObject({ status: "failed", contextSnapshot: receipt,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    // This preparation failure retries immediately, using the pre-turn writer pin.
    expect(retry).toMatchObject({ status: "succeeded", retryOfRunId: failed!.id, nativeSessionId: t.first.nativeSessionId,
      contextSnapshot: { preTurnRetrySession: { receivingRunId: retry!.id, lastRunId: t.crashed.id } } });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt("Agent Chat with unchanged ownership still resumes the task conversation", async () => {
    const t = await task("exit", "chat");
    const runs = await t.recover("ok");
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId,
      contextSnapshot: { conversationMode: true, requireSameSession: true } });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt("Agent Chat keeps a board block committed after automatic claim", async () => {
    const t = await task("exit", "chat");
    await t.settle();
    const unblockDescriptor = { owner: { userId: t.owner }, action: "Wait for the April report." };
    t.edits.beforeCheckout = async () => {
      delete t.edits.beforeCheckout;
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
    };
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ status: issue!.status, unblockDescriptor: issue!.unblockDescriptor, run: runs[2]?.status, calls: await t.opens() })
      .toEqual({ status: "blocked", unblockDescriptor, run: "cancelled", calls: ["thread/start:-", t.resume] });
  }, 120_000);

  realProcessIt("Compact now cannot take a pending task recovery or its saved Retry", async () => {
    const t = await task("exit", "compact-ready");
    await t.settle();
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: t.crashed.id, retryAction: "move_forward", idempotencyKey: randomUUID() });
    expect(retry.accepted).toBe(true);
    const receipt = async () => (await t.db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId!)))[0];
    expect(await receipt()).toEqual({ status: "deferred_issue_execution", runId: null });
    const compact = await contextCompactionService(t.db, { wakeup: t.heartbeat.wakeup }).request({ companyId: t.companyId,
      issue: { id: t.issueId, assigneeAgentId: t.agentId, status: "in_progress" }, userId: t.owner }).catch(error => error.code);
    // Inspect the committed admission before resumeQueuedRuns can independently
    // promote the person's Retry. Only the task wake may absorb that receipt.
    expect({ compact, receipt: await receipt(), delivery: (await t.holds())[0]!.evidence.continuationDelivery })
      .toEqual({ compact: "agent_busy", receipt: { status: "deferred_issue_execution", runId: null }, delivery: "pending" });
    const runs = await t.recover("ok");
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(runs[2]!.contextSnapshot?.contextCompactionRequestId).toBeUndefined();
    expect(await receipt()).toEqual({ status: "coalesced", runId: runs[2]!.id });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt("Compact now cannot turn into task work after a Pi crash", async () => {
    const t = await task("exit", "compact");
    const runs = await t.recover("ok");
    expect({ calls: await t.opens(), runs: runs.length }).toEqual({ calls: ["thread/start:-", t.resume], runs: 2 });
    expect(await t.holds()).toMatchObject([{ status: "active", ownerType: "board" }]);
  }, 120_000);
});
