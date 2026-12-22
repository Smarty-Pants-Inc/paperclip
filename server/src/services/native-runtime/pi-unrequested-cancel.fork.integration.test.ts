// Fork: run a real Runner against Pi's cancelled terminal frame; no controller requested a Stop.
import { randomUUID } from "node:crypto";
import express from "express";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { readFile } from "node:fs/promises";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { activityLog, agentTaskSessions, agentWakeupRequests, agents, approvals, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issues, nativeRunFinalizations, nativeRunResults, personStopReceipts, statusDecisions } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { conversationOwedInputs } from "../conversation-owed-input.js";
import { issueApprovalService } from "../issue-approvals.js";
import { approvalService } from "../approvals.js";
import { prepareIssueMonitorUpdate } from "../issue-monitors.js";
import { wakeWaitersOfStalledIssues } from "../recovery/blocker-stall-wakeups.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { findNativeSessionResumeRun, rebindNativeSessionCheckpoint } from "./native-session-resume.js";

describeEmbeddedPostgres("Pi cancelled the turn without a Stop", () => {
  beforeEach(() => { vi.stubEnv("PAPERCLIP_PI_CUT_CONTINUATION", "on"); });
  afterEach(() => { vi.unstubAllEnvs(); });
  const task = piCrashFixture();
  type Task = Awaited<ReturnType<typeof task>>;
  const pass = async (t: Task) => {
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
  };
  const board = async (t: Task) => (await t.holds()).filter(h => h.ownerType === "board").map(h => h.cause);
  const decision = async (t: Task) => {
    const [row] = await t.db.select({ phase: nativeRunFinalizations.phase, reason: statusDecisions.reasonCode,
      applied: statusDecisions.applicationState, result: nativeRunFinalizations.resultId }).from(nativeRunFinalizations).innerJoin(statusDecisions,
      and(eq(statusDecisions.companyId, t.companyId), eq(statusDecisions.issueId, t.issueId),
        eq(statusDecisions.runId, t.crashed.id), eq(statusDecisions.id, nativeRunFinalizations.decisionId)))
      .where(and(eq(nativeRunFinalizations.companyId, t.companyId), eq(nativeRunFinalizations.runId, t.crashed.id)));
    expect(row).toMatchObject({ phase: "committed", reason: "cancellation_run_only", applied: "applied", result: expect.any(String) });
    return row;
  };
  const exact = async (t: Task) => {
    t.edits.holdClaim = false;
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    await pass(t);
    expect(await t.runs()).toHaveLength(3);
  };
  realProcessIt("the default during a rolling update remains the original board wait", async () => {
    vi.stubEnv("PAPERCLIP_PI_CUT_CONTINUATION", undefined);
    const t = await task("cut");
    await decision(t);
    await pass(t);
    expect(await board(t)).toEqual(["native_continuation_requires_reconciliation"]);
    expect(await t.status()).toBe("blocked");
    expect(await t.runs()).toHaveLength(2);
  }, 120_000);

  realProcessIt.each(["blocked", "in_review"] as const)("a typed chat message cut after its first tool on %s", async status => {
    const t = await task("cut", "chat", undefined, status);
    await decision(t);
    expect(t.crashed.resultJson?.issueStatusAfter).toBe("in_progress");
    expect(t.crashed.resultJson?.piDispatchStatusVersion).toBe(t.crashed.resultJson?.statusVersionAfter);
    expect(t.crashed.contextSnapshot?.wakeCommentId).toEqual(expect.any(String));
    const reads = await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, t.crashed.id),
      eq(heartbeatRunEvents.eventType, "tool.execution.completed")));
    expect(reads).toHaveLength(1);
    const [pointer] = await t.db.select({ last: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)));
    expect.soft(pointer?.last).toBe(t.crashed.id);
    await exact(t);
    expect(await readFile(`${t.root}/deliveries`, "utf8")).toBe("other\nmessage\ncontinue\n");
    const reply = (await t.runs())[2]!;
    expect(reply.contextSnapshot?.wakeCommentId).toBe(t.crashed.contextSnapshot?.wakeCommentId);
    expect(await t.db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, t.companyId),
      eq(issueComments.issueId, t.issueId), eq(issueComments.authorAgentId, t.agentId), eq(issueComments.createdByRunId, reply.id)))).toHaveLength(1);
    expect((await conversationOwedInputs(t.db, t.companyId, [t.issueId])).has(t.issueId)).toBe(false);
    expect(await t.status()).toBe("in_review");
  }, 120_000);

  realProcessIt.each(["before", "after"] as const)("a second chat message %s settlement continues the interrupted thread once", async order => {
    const t = await task("cut", "chat", undefined, "in_review");
    const { result } = (await decision(t))!;
    const readResult = async () => (await t.db.select().from(nativeRunResults).where(and(
      eq(nativeRunResults.companyId, t.companyId), eq(nativeRunResults.issueId, t.issueId),
      eq(nativeRunResults.runId, t.crashed.id), eq(nativeRunResults.id, result!))))[0]!;
    const original = await readResult();
    expect(original.canonicalSha256).toBeTruthy();
    const readRun = async () => (await t.db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, t.crashed.id))))[0]!.result!;
    const prior = await readRun();
    t.edits.holdClaim = true;
    if (order === "after") await t.settle();
    const note = await issueService(t.db).addComment(t.issueId, "Check the green ledger.", { userId: t.owner },
      { authorType: "user", clientRequestId: randomUUID() });
    await deliverConversationComments(t.db, { companyId: t.companyId, id: t.issueId, conversationAgentId: t.agentId }, t.heartbeat.wakeup);
    await pass(t);
    const queued = (await t.runs()).filter(r => r.status === "queued");
    expect.soft(queued).toMatchObject([{ contextSnapshot: { source: "issue.comment", wakeCommentId: note.id, requireSameSession: true } }]);
    expect.soft(queued[0]?.contextSnapshot?.forceFreshSession).not.toBe(true);
    await exact(t);
    const reply = (await t.runs())[2]!;
    expect(t.checkpoint.providerSessionId).toBeTruthy();
    for (const run of [t.crashed, reply]) expect(run.runnerProfileJson?.sessionCheckpoint).toMatchObject({
      sessionId: t.checkpoint.sessionId, providerSessionId: t.checkpoint.providerSessionId,
    });
    expect(await t.db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, t.companyId),
      eq(issueComments.issueId, t.issueId), eq(issueComments.authorAgentId, t.agentId), eq(issueComments.createdByRunId, reply.id)))).toHaveLength(1);
    expect(await readFile(`${t.root}/deliveries`, "utf8")).toBe("other\nmessage\nedit\n");
    expect((await conversationOwedInputs(t.db, t.companyId, [t.issueId])).has(t.issueId)).toBe(false);
    expect(await readResult()).toEqual(original);
    expect(await readRun()).toEqual(prior);
  }, 120_000);

  realProcessIt.each(["unlinked", "writer changed", "rejected"] as const)("a second chat message waits for an approval: %s", async outcome => {
    const t = await task("cut", "chat", undefined, "in_review");
    t.edits.holdClaim = true;
    const [approval] = await t.db.insert(approvals).values({ companyId: t.companyId, type: "request_board_approval",
      status: "pending", requestedByAgentId: t.agentId, payload: { title: "Proceed?" } }).returning();
    const links = issueApprovalService(t.db);
    await links.link(t.issueId, approval!.id, { userId: t.owner });
    await issueService(t.db).addComment(t.issueId, "Check the green ledger.", { userId: t.owner },
      { authorType: "user", clientRequestId: randomUUID() });
    await deliverConversationComments(t.db, { companyId: t.companyId, id: t.issueId, conversationAgentId: t.agentId }, t.heartbeat.wakeup);
    expect(await t.runs()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")))).toHaveLength(1);
    if (outcome === "writer changed") {
      // A different successful writer, even of this same provider thread, wins over the saved request.
      await t.db.update(agentTaskSessions).set({ lastRunId: t.first.id }).where(and(eq(agentTaskSessions.companyId, t.companyId),
        eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId), eq(agentTaskSessions.lastRunId, t.crashed.id)));
    }
    if (outcome === "rejected") expect((await approvalService(t.db).reject(approval!.id, t.owner)).applied).toBe(true);
    else await links.unlink(t.issueId, approval!.id);
    await pass(t);
    const resume = () => t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await Promise.all([resume(), resume()]);
    if (outcome !== "unlinked") {
      await pass(t);
      expect(await t.drain()).toHaveLength(2);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      if (outcome === "writer changed") expect(await t.holds()).toMatchObject([
        { ownerType: "board", status: "active", evidence: { continuationInvalidatedReason: "session_changed" } },
      ]);
      return;
    }
    const queued = (await t.runs()).filter(r => r.status === "queued");
    expect.soft(queued).toMatchObject([{ retryOfRunId: t.crashed.id, contextSnapshot: { requireSameSession: true } }]);
    expect.soft(await t.holds()).toMatchObject([{ evidence: { continuationDelivery: "delivered", continuationRunId: queued[0]?.id } }]);
    await exact(t);
    const reply = (await t.runs())[2]!;
    expect(reply.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: t.checkpoint.providerSessionId });
    expect(await t.db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, t.companyId),
      eq(issueComments.issueId, t.issueId), eq(issueComments.authorAgentId, t.agentId), eq(issueComments.createdByRunId, reply.id)))).toHaveLength(1);
    expect(await readFile(`${t.root}/deliveries`, "utf8")).toBe("other\nmessage\nedit\n");
  }, 120_000);

  realProcessIt.each(["pending Send", "rejected automatic", "rejected Send", "rejected after resume"] as const)(
    "an approval linked after settlement holds the cut chat: %s", async order => {
      const t = await task("cut", "chat", undefined, "in_review");
      t.edits.holdClaim = true;
      await settleUnrecoverableExecutions(t.db, new Date());
      const decisions = approvalService(t.db);
      const links = issueApprovalService(t.db);
      const link = async () => {
        const approval = await decisions.create(t.companyId, { type: "request_board_approval", status: "pending",
          requestedByAgentId: t.agentId, payload: { title: "Proceed?" } });
        await links.link(t.issueId, approval!.id, { userId: t.owner });
        if (order !== "pending Send") expect((await decisions.reject(approval!.id, t.owner)).applied).toBe(true);
      };
      if (order === "rejected after resume") t.edits.afterResume = link;
      else await link();
      if (order !== "rejected automatic") {
        await issueService(t.db).addComment(t.issueId, "Check the green ledger.", { userId: t.owner },
          { authorType: "user", clientRequestId: randomUUID() });
        await deliverConversationComments(t.db, { companyId: t.companyId, id: t.issueId, conversationAgentId: t.agentId }, t.heartbeat.wakeup);
      }
      await pass(t);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      t.edits.holdClaim = false;
      await t.recover("ok");
      expect((await links.listApprovalsForIssue(t.issueId)).map(a => a.status)).toEqual([order === "pending Send" ? "pending" : "rejected"]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
      if (order !== "rejected after resume") {
        expect(await t.runs()).toHaveLength(2);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      }
      if (order === "pending Send" || order === "rejected Send") {
        expect(await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId),
          eq(agentWakeupRequests.status, "deferred_issue_execution")))).toHaveLength(1);
      }
      if (order === "pending Send") {
        const [approval] = await links.listApprovalsForIssue(t.issueId);
        await links.unlink(t.issueId, approval!.id);
        await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
        await exact(t);
        expect(await readFile(`${t.root}/deliveries`, "utf8")).toBe("other\nmessage\nedit\n");
      }
    }, 120_000);

  realProcessIt.each(["old", "relinked"] as const)("a refusal before the cut: %s", async order => {
    let approvalId: string;
    const t = await task("cut", "chat", async ({ db, companyId, issueId, agentId, owner }) => {
      const decisions = approvalService(db);
      const approval = await decisions.create(companyId, { type: "request_board_approval", status: "pending",
        requestedByAgentId: agentId, payload: { title: "Proceed?" } });
      approvalId = approval!.id;
      await issueApprovalService(db).link(issueId, approvalId, { userId: owner });
      expect((await decisions.reject(approvalId, owner)).applied).toBe(true);
    }, "in_review");
    await t.settle();
    if (order === "old") return exact(t);
    const links = issueApprovalService(t.db);
    await links.unlink(t.issueId, approvalId!);
    await links.link(t.issueId, approvalId!, { userId: t.owner });
    expect(await t.recover("ok")).toHaveLength(2);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 120_000);

  realProcessIt("the settled cut fences a stale checkpoint claim but not its one delivered successor", async () => {
    const t = await task("cut");
    await t.settle();
    const stale = randomUUID();
    const source = await findNativeSessionResumeRun(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId,
      normalizedSessionId: t.crashed.nativeSessionId!, currentRunId: stale, beforeCreatedAt: new Date() });
    expect(source).toMatchObject({ id: t.crashed.id, supersededByFreshContinuation: true });
    const execution = parseNativeExecutionInput(source!.runnerProfileJson.nativeExecutionInput);
    expect(rebindNativeSessionCheckpoint({ previousRun: source!, currentExecution: {
      ...execution, binding: { ...execution.binding, runId: stale },
    } })).toBeNull();
    await exact(t);
  }, 120_000);

  realProcessIt("a changed message is still owed on the retained chat", async () => {
    const t = await task("cut", "chat", undefined, "in_review");
    await t.db.update(issueComments).set({ body: "Check the green ledger.", updatedAt: new Date() }).where(and(
      eq(issueComments.companyId, t.companyId), eq(issueComments.issueId, t.issueId), eq(issueComments.authorUserId, t.owner),
      eq(issueComments.id, String(t.crashed.contextSnapshot?.wakeCommentId))));
    await exact(t);
    expect(await readFile(`${t.root}/deliveries`, "utf8")).toBe("other\nmessage\nedit\n");
  }, 120_000);

  realProcessIt.each(["stop", "reset"] as const)("a chat %s before the cut never republishes the old session", async change => {
    const t = await task("cut", "chat", async ({ db, agentId, issueId, runId, heartbeat }) => {
      if (change === "reset") expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
      else await db.insert(personStopReceipts).values({ runId });
    }, "in_review");
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    const [pointer] = await t.db.select({ last: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)));
    expect(pointer?.last ?? null).toBe(change === "reset" ? null : t.first.id);
  }, 120_000);

  realProcessIt("a second cut in chat leaves one visible hold", async () => {
    const t = await task("cut", "chat", undefined, "in_review");
    const runs = await t.recover("cut");
    await pass(t);
    expect(runs[2]?.status).toBe("cancelled");
    expect(await t.runs()).toHaveLength(3);
    expect(await board(t)).toHaveLength(1);
    expect((await t.cards()).map(c => c.sourceKind)).toContain("recovery_action");
  }, 120_000);

  realProcessIt.each(["blocked", "in_review", "todo"] as const)("an ordinary cut begun and ended on %s never goes silent", async status => {
    const t = await task("cut", undefined, undefined, status);
    await decision(t);
    expect(t.crashed.resultJson?.issueStatusAfter).toBe(status);
    expect(t.crashed.resultJson?.piDispatchStatusVersion).toBe(t.crashed.resultJson?.statusVersionAfter);
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    expect(await board(t)).toHaveLength(1);
    expect((await t.cards()).map(c => c.sourceKind)).toContain("recovery_action");
  }, 120_000);

  realProcessIt.each(["checkout", "review", "person", "unknown"] as const)("a decision after turn acceptance: %s", async change => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    const review = change === "review";
    const t = await task("cut", review ? "chat" : undefined, undefined, review ? undefined : "todo",
      async ({ db, companyId, agentId, issueId, runId, apiUrl, server, root }) => {
        if (change === "unknown") {
          // A transition with neither a status decision nor a route's activity.
          await issueService(db).update(issueId, { status: "in_progress" });
          return;
        }
        const app = express();
        app.use(express.json());
        app.use(actorMiddleware(db, { deploymentMode: change === "person" ? "local_trusted" : "authenticated" }));
        app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${root}/assets`))));
        app.use(errorHandler);
        server.on("request", app);
        try {
          if (change === "person") {
            const reply = await fetch(`${apiUrl}/api/issues/${issueId}`, { method: "PATCH", headers: { "content-type": "application/json" },
              body: JSON.stringify({ status: "in_progress" }) });
            expect(reply.status).toBe(200);
          } else {
            const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId, apiUrl, apiToolsEnabled: true });
            if (review) await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
              idempotencyKey: "wait-for-review", monitor: { nextCheckAt: new Date(Date.now() + 600_000).toISOString(), notes: "Review on Friday." },
            } });
            const reply = await authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
              operationId: review ? "PATCH /api/issues/{id}" : "POST /api/issues/{id}/checkout", pathParams: { id: issueId },
              body: review ? { status: "in_review" } : { agentId, expectedStatuses: ["todo"] },
            } });
            // Entering review releases the execution lock, so verify the committed
            // mutation, not the tool's permission to read back its HTTP response.
            if (!review) expect(reply).toMatchObject({ status: 200, data: { status: "in_progress" } });
            const [activity] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
              eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
              eq(activityLog.agentId, agentId), eq(activityLog.runId, runId), eq(activityLog.action, review ? "issue.updated" : "issue.checked_out")));
            expect(activity?.details).toMatchObject({ status: review ? "in_review" : "in_progress",
              _previous: { status: review ? "in_progress" : "todo" } });
          }
        } finally { server.off("request", app); }
      });
    await decision(t);
    expect(Number(t.crashed.resultJson?.statusVersionAfter)).toBeGreaterThan(Number(t.crashed.resultJson?.piDispatchStatusVersion));
    if (change === "checkout") {
      expect(await board(t)).toHaveLength(0);
      await exact(t);
    } else {
      await pass(t);
      expect(await t.runs()).toHaveLength(2);
      expect(await board(t)).toHaveLength(change === "unknown" ? 1 : 0);
      expect(await t.status()).toBe(review ? "in_review" : change === "person" ? "in_progress" : "blocked");
      // The scheduler cases share this DB and advance its clock. Retire only this
      // case's review monitor after proving the disposition stands.
      if (review) await t.db.transaction(async tx => {
        const scope = and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId));
        const [task] = await tx.select().from(issues).where(scope).for("update");
        expect(task?.monitorNextCheckAt).toBeInstanceOf(Date);
        await tx.update(issues).set(prepareIssueMonitorUpdate(task!, null, { type: "board", userId: t.owner })).where(scope);
      });
    }
  }, 120_000);

  realProcessIt("an older cancellation without statusVersionAfter stays visible", async () => {
    const t = await task("cut", undefined, async ({ db, companyId, runId }) => {
      // Replay the older controller's terminal shape only for this disposable run.
      await db.execute(sql`create function omit_cut_version() returns trigger language plpgsql as $$begin
        if new.id = tg_argv[0]::uuid and new.company_id = tg_argv[1]::uuid then
          new.result_json := new.result_json - 'statusVersionAfter';
        end if; return new; end$$`);
      await db.execute(sql.raw(`create trigger omit_cut_version before update of result_json on heartbeat_runs
        for each row when (new.result_json->>'finalizationReasonCode' = 'cancellation_run_only') execute function omit_cut_version('${runId}', '${companyId}')`));
    });
    await decision(t);
    expect(t.crashed.resultJson).not.toHaveProperty("statusVersionAfter");
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    expect(await board(t)).toHaveLength(1);
    expect((await t.cards()).map(c => c.sourceKind)).toContain("recovery_action");
  }, 120_000);

  realProcessIt("a committed run-only decision leaves the system one continuation on the same thread", async () => {
    const t = await task("cut");
    const committed = await decision(t);
    expect(t.crashed.resultJson?.cancellation).toMatchObject({ source: "unknown", expected: false, initiator: { type: "system" } });
    expect.soft((await t.holds()).map(h => h.ownerType)).toEqual(["system"]);
    expect.soft((await t.cards()).map(c => c.sourceKind)).not.toContain("recovery_action");
    t.edits.holdClaim = true;
    await pass(t);
    await pass(t);
    expect.soft((await t.runs()).map(r => r.status)).toEqual(["succeeded", "cancelled", "queued"]);
    await exact(t);
    expect(await decision(t)).toEqual(committed);
  }, 120_000);

  realProcessIt("keeps a pre-existing Block without giving the cancellation to the board", async () => {
    const t = await task("cut", undefined, async ({ db, issueId, owner }) => {
      await issueService(db).update(issueId, { actorUserId: owner, status: "blocked",
        unblockDescriptor: { owner: { userId: owner }, action: "Wait for April." } });
    });
    await decision(t);
    expect.soft(await board(t)).toEqual([]);
    await pass(t);
    expect(await t.status()).toBe("blocked");
    expect(await t.runs()).toHaveLength(2);
  }, 120_000);

  realProcessIt.each(["due during recovery", "already armed", "set by the cut run"] as const)(
    "the monitor is independent of the immediate follow-up: %s", async mode => {
      const at = new Date(Date.now() + 12 * 60 * 60_000);
      const due = new Date(at.getTime() + 1);
      const waiter = randomUUID();
      const t = await task("cut", undefined, async ({ db, companyId, issueId, agentId, runId, owner }) => {
        await db.insert(issues).values({ id: waiter, companyId, title: "Wait for March", status: "blocked", responsibleUserId: owner });
        await db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: waiter, type: "blocks" });
        if (mode === "set by the cut run") {
          const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
          await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
            idempotencyKey: "check-april", monitor: { nextCheckAt: at.toISOString(), notes: "Check April." },
          } });
        }
      }, undefined, undefined, mode === "set by the cut run" ? undefined : at);
      const monitor = async () => (await t.db.select({ at: issues.monitorNextCheckAt, attempts: issues.monitorAttemptCount })
        .from(issues).where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId))))[0];
      const armed = await monitor();
      expect(armed?.at).toEqual(at);
      await t.settle();
      const service = issueService(t.db);
      const roots = await service.listBlockerAttentionRoots(t.companyId, { status: "blocked" });
      expect((await service.listBlockerAttention(t.companyId, roots)).get(waiter)?.state).toBe("covered");
      expect((await t.cards()).map(card => card.sourceKind)).not.toContain("blocker_attention");
      t.edits.holdClaim = true;
      t.edits.awaitReview = true; // Leave the task open so its check remains meaningful.
      if (mode === "due during recovery") {
        expect((await t.heartbeat.tickIssueMonitors(due)).triggered).toBe(0);
        expect(await t.runs()).toHaveLength(2);
        expect(await monitor()).toEqual(armed);
      }
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      expect((await t.runs())[2]).toMatchObject({ status: "queued", retryOfRunId: t.crashed.id,
        contextSnapshot: { wakeReason: "issue_recovery_action_restored" } });
      expect(await monitor()).toEqual(armed);
      if (mode === "due during recovery") {
        expect((await t.heartbeat.tickIssueMonitors(due)).triggered).toBe(0);
        expect(await monitor()).toEqual(armed);
      }
      await exact(t);
      expect(await monitor()).toEqual(armed);
      t.edits.holdClaim = true;
      expect((await t.heartbeat.tickIssueMonitors(new Date(due.getTime() + 60_000))).triggered).toBe(1);
      expect((await t.runs())[3]).toMatchObject({ status: "queued", contextSnapshot: { wakeReason: "issue_monitor_due" } });
      t.edits.holdClaim = false;
      await t.drain();
    }, 120_000);

  realProcessIt("one more cut on the automatic turn reaches the board once", async () => {
    const t = await task("cut");
    const runs = await t.recover("cut");
    expect(runs[2]?.status).toBe("cancelled");
    await pass(t);
    await pass(t);
    expect((await t.holds()).filter(h => h.ownerType === "board")).toMatchObject([
      { status: "active", nextAction: expect.stringContaining("automatic follow-up") },
    ]);
    expect(await t.runs()).toHaveLength(3);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt.each(["person", "control"] as const)("a %s stop still vetoes an otherwise unknown cut", async who => {
    const t = await task("cut", undefined, async ({ db, companyId, agentId, runId }) => {
      if (who === "person") await db.insert(personStopReceipts).values({ runId });
      else await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
        '{"executionCancellation":{"state":"requested"}}'::jsonb` }).where(and(eq(heartbeatRuns.companyId, companyId),
          eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId)));
    });
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    if (who === "person") {
      await decision(t);
      expect(await board(t)).toEqual(["native_continuation_requires_reconciliation"]);
      expect((await t.cards()).map(c => c.sourceKind)).toContain("recovery_action");
    } else {
      // The request stops this run before it can produce a turn result.
      expect(t.crashed.resultJson).toHaveProperty("executionCancellation");
      expect((await t.holds()).some(h => h.evidence.piCutDecisionId)).toBe(false);
    }
  }, 120_000);

  realProcessIt("two waiting tasks stay covered until the cut's one follow-up reaches the board", async () => {
    const dependents = [randomUUID(), randomUUID()];
    const t = await task("cut", undefined, async ({ db, companyId, issueId, owner }) => {
      await db.insert(issues).values(dependents.map(id => ({ id, companyId, title: "Wait for March",
        status: "blocked", responsibleUserId: owner })));
      await db.insert(issueRelations).values(dependents.map(relatedIssueId => ({ companyId, issueId, relatedIssueId, type: "blocks" as const })));
    });
    const service = issueService(t.db);
    const checkCovered = async () => {
      expect(await t.runs()).toHaveLength(2);
      const roots = await service.listBlockerAttentionRoots(t.companyId, { status: "blocked" });
      const attention = await service.listBlockerAttention(t.companyId, roots);
      for (const id of dependents) expect.soft(attention.get(id)).toMatchObject({ state: "covered", reason: "active_dependency" });
      expect.soft((await t.cards()).map(card => card.sourceKind)).not.toContain("blocker_attention");
    };
    await checkCovered();
    await t.settle();
    await checkCovered();
    // No delivery pass yet. Read again after the interval that exposed the false card.
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(Date.now() + 90_000);
      await checkCovered();
    } finally { vi.useRealTimers(); }
    expect(await t.recover("cut")).toHaveLength(3);
    expect(await board(t)).toHaveLength(1);
    expect((await t.cards()).map(card => card.sourceKind)).toContain("recovery_action");
  }, 120_000);

  realProcessIt("the cut does not wake the parent as blocker stalled", async () => {
    const parent = randomUUID(), assignee = randomUUID();
    const t = await task("cut", undefined, async ({ db, companyId, issueId, owner }) => {
      await db.insert(agents).values({ companyId, id: assignee, name: "Parent worker", status: "active" });
      await db.insert(issues).values({ companyId, id: parent, title: "Wait for March", status: "blocked",
        assigneeAgentId: assignee, responsibleUserId: owner });
      await issueService(db).update(issueId, { actorUserId: owner, parentId: parent });
    });
    await decision(t);
    t.edits.holdClaim = true;
    await wakeWaitersOfStalledIssues(t.db, t.heartbeat.wakeup, { companyId: t.companyId, issueId: parent });
    const stalls = await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, assignee),
      eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
    expect(stalls).toEqual([]);
    await pass(t);
    expect((await t.runs())[2]?.status).toBe("queued");
    await exact(t);
  }, 120_000);

  realProcessIt("a message before automatic delivery takes one turn on the same thread", async () => {
    const t = await task("cut");
    await t.settle();
    t.edits.holdClaim = true;
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
      authorType: "user", authorUserId: t.owner, body: "Also check April." }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { source: "issue.comment", issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id } });
    await pass(t);
    expect((await t.runs())[2]?.contextSnapshot?.wakeCommentId).toBe(comment!.id);
    await exact(t);
  }, 120_000);

  realProcessIt.each(["delivery", "afterResume"] as const)("a pending approval prevents a new provider turn at %s", async phase => {
    const t = await task("cut");
    await t.settle();
    const link = async () => {
      const [approval] = await t.db.insert(approvals).values({ companyId: t.companyId, type: "request_board_approval",
        status: "pending", requestedByAgentId: t.agentId, payload: { title: "Proceed?" } }).returning();
      await issueApprovalService(t.db).link(t.issueId, approval!.id, { userId: t.owner });
    };
    if (phase === "delivery") await link();
    else t.edits.afterResume = link;
    await t.recover("ok");
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 120_000);

  realProcessIt("a reset between release and settlement goes to the board, not a new thread", async () => {
    const t = await task("cut");
    expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    expect(await board(t)).toEqual(["native_continuation_requires_reconciliation"]);
  }, 120_000);

  realProcessIt("a new provider cannot inherit the automatic turn", async () => {
    const t = await task("cut");
    await t.settle();
    await t.db.update(agents).set({ adapterConfig: { provider: "codex", model: "example/model" } })
      .where(and(eq(agents.companyId, t.companyId), eq(agents.id, t.agentId)));
    await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await board(t)).toEqual(["native_continuation_requires_reconciliation"]);
  }, 120_000);

  realProcessIt.each(["blocked", "backlog", "reset"] as const)("a later %s wins before delivery", async change => {
    const t = await task("cut");
    t.edits.holdClaim = true;
    await settleUnrecoverableExecutions(t.db, new Date());
    if (change === "reset") expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    else await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: change,
      ...(change === "blocked" ? { unblockDescriptor: { owner: { userId: t.owner }, action: "Wait for April." } } : {}) });
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    if (change !== "reset") expect(await t.status()).toBe(change);
    else expect(await t.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)))).toEqual([]);
  }, 120_000);
});
