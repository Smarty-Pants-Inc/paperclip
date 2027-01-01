// Fork: a Stop while the Runner is taking over a saved conversation must leave that start
// as its last owner. Otherwise the next message tries the predecessor's checkpoint.
import { randomUUID } from "node:crypto";
import { and, eq, max } from "drizzle-orm";
import { afterEach, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, chatConversations, chatEndpoints, chatExternalPrincipals, chatIdentityLinks, companyMemberships, createDb,
  heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunnerCheckpoints, nativeRunFinalizations, toolApplications, toolConnections,
} from "@paperclipai/db";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createWakeQueue } from "../../modules/wake-queue/index.js";
import { hasAcknowledgedNativeRunStopReceipt } from "../acknowledged-native-stop.js";
import { createChatInboundAuthority } from "../chat-channels/inbound/authorization.js";
import { stopActiveConversationWork } from "../chat-channels/inbound/stop.js";
import { telegramInboundControls } from "../chat-channels/telegram/commands.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../heartbeat/queue.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../heartbeat/run-state.js";
import { recoveryService } from "../recovery/service.js";
import { buildImmediateExecutionPathRecoveryNoticeSeed } from "../recovery/stranded-notice.js";
import { recordedUserStop } from "../run-cancellation.js";
import { registerNativeCleanupReleaseWake } from "./native-cleanup-release-wake.js";
import { subscribeNativeCommandOwnerAttachment } from "./native-command-delivery.js";

const first = "Please check April.";
const next = "Only May, please.";
const reason = "A newer change replaced this run";

describe("messages after a stopped start in a kept conversation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
  let active: Task | undefined;
  afterEach(async () => {
    await active?.close();
    active = undefined;
  });

  async function status(t: Task) {
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    return task!.status;
  }

  /** A first turn is done and its conversation is kept. The next message is starting in it, and no turn has begun. */
  async function startingInKeptConversation(prepare?: (t: Task) => Promise<unknown>) {
    expect(boxSupported, "Run preflight and enable Linux sandbox support").toBe(true);
    const t = active = await refusingSandboxTask(fixture);
    await prepare?.(t);
    const [previous] = await t.wake();
    expect(previous!.status, previous!.error ?? "first turn").toBe("succeeded");
    // The journal of the kept Runner changes when this start asks it to attach.
    const checkpoint = async () => (await t.db.select({ at: max(nativeRunnerCheckpoints.updatedAt) }).from(nativeRunnerCheckpoints)
      .where(eq(nativeRunnerCheckpoints.runId, previous!.id)))[0]!.at;
    const before = await checkpoint();
    await t.say(first);
    await t.heartbeat.resumeQueuedRuns();
    await expect.poll(checkpoint, { timeout: 30_000, interval: 5 }).not.toEqual(before);
    const start = (await t.runs())[1]!;
    expect(start).toMatchObject({ status: "running", nativePhase: "observed" });
    expect(start.runnerProfileJson?.inheritedProcessIdentityRunId).toBeTruthy();
    return { t, start };
  }

  /** The server's own workers, which start what is due. */
  async function withWorkers(t: Task, go: () => Promise<unknown>) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: console.error });
    const unsubscribe = registerNativeCleanupReleaseWake(t.db, console.error);
    try {
      await Promise.all([
        t.heartbeat.registerRetainedNativeSessionCleanupWork(work, () => true).ready,
        t.heartbeat.registerRunDispatchWork(work, () => true).ready,
      ]);
      await go();
    } finally {
      unsubscribe();
      await work.stop();
    }
    await t.heartbeat.drainActiveRunExecutions();
  }

  it.each(["another message", "no more input", "immediate recovery suppressed", "question withdrawn", "session open, first turn not sent"])(
    "answers once without a hold: %s", async how => {
      const { t, start } = await startingInKeptConversation();
      const quiet = how === "immediate recovery suppressed", open = how === "session open, first turn not sent";
      if (open) {
        // Startup has handed the open session over. Only the Runner's journal shows now that no turn followed.
        await new Promise<void>((resolve, reject) => {
          const unsubscribe = subscribeNativeCommandOwnerAttachment(() => {
            unsubscribe?.();
            t.heartbeat.cancelRun(start.id, reason).then(() => resolve(), reject);
          });
        });
      } else if (how === "question withdrawn") {
        await t.heartbeat.cancelRun(start.id, "Question withdrawn while waiting for operator input", {
          resultJson: { withdrawnInteractionId: randomUUID(), withdrawnByActorType: "agent", withdrawnByActorId: t.agentId },
        });
      } else await t.heartbeat.cancelRun(start.id, reason, { suppressImmediateRecovery: quiet });
      await t.heartbeat.drainActiveRunExecutions();
      const runs = await t.runs();
      const stopped = runs[1]!;
      expect(stopped.status).toBe("cancelled");
      expect(hasAcknowledgedNativeRunStopReceipt(stopped)).toBe(true);
      expect((stopped.resultJson?.nativeCancellation as Record<string, unknown>).beforeProviderTurn).toBe(open ? undefined : true);
      expect(stopped.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
      expect(await t.heard(first)).toBe(0);
      if (quiet) expect(runs).toHaveLength(2);
      const holds = await t.holds();
      const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, start.id));
      expect.soft({ task: await status(t), holds: holds.map(h => h.cause), owner: owner?.failureCode })
        .toEqual({ task: "in_progress", holds: [], owner: "native_retry_cancelled" });

      const silent = how === "no more input";
      if (!silent) await t.say(next);
      // Dispatch can initially be gated by the stopped owner still settling locally.
      // Let the server's dispatch worker process that wake before draining the executor.
      await withWorkers(t, () => expect.poll(async () => {
        const answer = (await t.runs())[2];
        return answer ? !!answer.finishedAt : await status(t) === "blocked";
      }, { timeout: 45_000 }).toBe(true));
      const completed = await t.runs();
      const turns = await t.turns();
      const answers = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId),
        eq(issueComments.authorType, "agent")));
      expect({
        runs: completed.map(r => r.errorCode ?? r.status), deliveries: await t.heard(silent ? first : next),
        conversations: new Set(turns.map(turn => turn.thread)).size, turns: turns.length, answers: answers.length,
        holds: (await t.holds()).map(h => h.cause), blocked: (await status(t)) === "blocked",
      }).toEqual({ runs: ["succeeded", "cancelled", "succeeded"], deliveries: 1, conversations: 1,
        turns: 2, answers: 2, holds: [], blocked: false });
    }, 150_000);

  // A person's Stop also reaches the server as a cancellation of its own making: the chat's. It ends the request, it doesn't postpone it.
  it("starts nothing after a linked person typed /stop in a chat, and answers the next message in the same conversation", async () => {
    const chat = { endpointId: randomUUID(), conversationId: randomUUID(), principalId: randomUUID() };
    const { t, start } = await startingInKeptConversation(async ({ db, companyId, agentId, issueId, owner }) => {
      const applicationId = randomUUID(), connectionId = randomUUID(), { endpointId } = chat;
      await db.insert(toolApplications).values({ id: applicationId, companyId, name: "Telegram", type: "rest_api" });
      await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Telegram", uid: connectionId,
        connectionPurpose: "channel", transport: "chat_sdk" });
      await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, assignedAgentId: agentId, provider: "telegram",
        publicId: endpointId, status: "active" });
      await db.insert(chatConversations).values({ id: chat.conversationId, companyId, endpointId, issueId, externalConversationId: "1",
        externalThreadId: "telegram:1", externalLabel: "Direct message", isDirectMessage: true, state: "active" });
      await db.insert(chatExternalPrincipals).values({ id: chat.principalId, companyId, provider: "telegram", providerAccountId: "1", externalId: "1", kind: "user" });
      await db.insert(chatIdentityLinks).values({ companyId, endpointId, principalId: chat.principalId, paperclipUserId: owner, status: "linked" });
    });
    const [endpoint] = await t.db.select().from(chatEndpoints).where(eq(chatEndpoints.id, chat.endpointId));
    expect(telegramInboundControls("/stop", "direct_message").controlCommand).toBe("stop");
    const authority = createChatInboundAuthority(t.db, {
      voiceStore: { authorizePrincipal: async () => { throw new Error("Not a voice endpoint"); } },
      runtimeCallbackEndpoint: async () => { throw new Error("No provider calls back here"); },
    });
    await expect(stopActiveConversationWork(t.db, { endpoint: endpoint!, conversationId: chat.conversationId, issueId: t.issueId,
      principalId: chat.principalId, lockCurrentPrincipalAuthorization: authority.lockCurrentPrincipalAuthorization, heartbeat: t.heartbeat,
    })).resolves.toMatchObject({ authorized: true, stoppedRuns: 1 });
    await t.heartbeat.drainActiveRunExecutions();
    const stopped = (await t.runs())[1]!;
    expect(stopped).toMatchObject({ id: start.id, status: "cancelled" });
    expect(stopped.resultJson?.nativeCancellation).toMatchObject({ beforeProviderTurn: true, dispatched: true });

    // Everything that starts or repairs work by itself gets its turn, and leaves the stopped request alone.
    await withWorkers(t, async () => {
      for (let pass = 0; pass < 3; pass++) {
        await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
        await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId });
        await t.heartbeat.resumeQueuedRuns();
        await t.heartbeat.drainActiveRunExecutions();
      }
    });
    expect.soft({ runs: (await t.runs()).map(r => r.errorCode ?? r.status), heard: await t.heard(first), blocked: (await status(t)) === "blocked",
      holds: (await t.holds()).map(h => h.cause), stoppedBy: recordedUserStop(stopped)?.initiator })
      .toEqual({ runs: ["succeeded", "cancelled"], heard: 0, blocked: false, holds: [], stoppedBy: { type: "user", id: t.owner } });

    await t.say(next);
    await withWorkers(t, () => expect.poll(async () => !!(await t.runs()).at(-1)!.finishedAt && (await t.runs()).length > 2
      || await status(t) === "blocked", { timeout: 45_000 }).toBe(true));
    const turns = await t.turns();
    expect({ runs: (await t.runs()).map(r => r.errorCode ?? r.status), heard: await t.heard(next), turns: turns.length,
      conversations: new Set(turns.map(turn => turn.thread)).size, blocked: (await status(t)) === "blocked" })
      .toEqual({ runs: ["succeeded", "cancelled", "succeeded"], heard: 1, turns: 2, conversations: 1, blocked: false });
  }, 200_000);

  // Persisted release boundaries. A deferred wake makes a stale release that proceeds observable.
  it.each(["after dispatch", "no pre-turn proof", "unconfirmed", "not delivered", "unexpected", "person", "manager", "newer review", "pause", "reassignment",
    "blocked", "closed", "given away"])("keeps the release decision: %s", async how => {
    const { companyId, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), owner = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    const agent = { companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner" };
    await db.insert(agents).values({ ...agent, id: agentId });
    const assignee = how === "given away" ? randomUUID() : agentId;
    if (assignee !== agentId) await db.insert(agents).values({ ...agent, id: assignee, name: "Other" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the ledger", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const late = how === "after dispatch", pending = how === "unconfirmed";
    const actor = how === "person" ? "user" : how === "manager" ? "agent" : "system";
    const changed = ["blocked", "closed", "given away"].includes(how);
    const finishedAt = new Date();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      invocationSource: "automation", triggerDetail: "system", runtimeMode: "native", status: "cancelled",
      nativePhase: "terminal_failure", responsibleUserId: owner, startedAt: finishedAt, finishedAt,
      errorCode: how === "newer review" ? "github_review_superseded" : how === "reassignment" ? "issue_reassigned" : "cancelled",
      contextSnapshot: { issueId, taskId: issueId, ...(changed ? { requireSameSession: true, source: "execution.reconciled",
        crashStatusVersion: 1, crashStatusDecisionId: null } : {}) },
      resultJson: {
        cancellation: { reason: how === "pause" ? "Cancelled due to agent pause" : reason, recordedAt: finishedAt.toISOString(),
          source: actor === "user" ? "operator" : "control_plane", expected: how !== "unexpected", initiator: { type: actor } },
        ...(actor === "user" ? { cancelledByActorType: actor, cancelledByUserId: randomUUID() } : {}),
        ...(actor === "agent" ? { cancelledByActorType: actor, interruptedByActorType: actor, interruptionSource: "issue_comment_interrupt" } : {}),
        ...(how === "reassignment" ? { reassignmentStopRequested: true } : {}),
        firstTurnDispatchCommitted: late,
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId,
          scope: "run", reasonCode: "cancellation_run_only", beforeProviderTurn: how !== "no pre-turn proof", intentAuditId: randomUUID(),
          ...(pending ? { dispatchState: "pending", dispatched: false }
            : { dispatchState: "acknowledged", dispatched: how !== "not delivered", acknowledgementAuditId: randomUUID() }) },
      } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      failureCode: "native_retry_cancelled" });
    const status = how === "blocked" ? "blocked" : how === "closed" ? "done" : "in_progress";
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId, assigneeAgentId: assignee,
      status, statusVersion: changed ? 2 : 1 }).where(eq(issues.id, issueId));
    if (changed) await db.insert(agentWakeupRequests).values({ companyId, agentId: assignee, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId, _paperclipWakeContext: { taskId: issueId, issueId, wakeReason: "issue_assigned" } } });

    const prep = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    const recovery = recoveryService(db, { enqueueWakeup: heartbeatService(db).wakeup });
    const rows = async (latestRunId: string) => ({
      issue: (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!,
      latestRun: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, latestRunId)))[0]!,
    });
    const release = await createWakeQueue(db, {
      resolveResponsibleUserId: (input, reader) => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }, reader),
      getRoutineEnv: (input, reader) => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue, reader),
      resolveSessionBeforeForWakeup: async (input, reader) => {
        const [row] = await reader.select().from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
        return state.resolveSessionBeforeForWakeup(row!, input.taskKey, reader);
      },
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
        shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: {
        escalateStrandedAssignedIssue: async input => { await recovery.escalateStrandedAssignedIssue({ ...await rows(input.latestRun.id),
          previousStatus: input.previousStatus, notice: buildImmediateExecutionPathRecoveryNoticeSeed({ status: "in_progress" }) }); },
        escalateStrandedRecoveryIssueInPlace: async input => { await recovery.escalateStrandedRecoveryIssueInPlace({
          ...await rows(input.latestRun.id), previousStatus: input.previousStatus }); },
      },
    }).releaseIssueExecution({ companyId, runId, now: new Date() });
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const incident = late || pending || ["not delivered", "no pre-turn proof", "unexpected"].includes(how);
    expect(task).toMatchObject({ status: incident ? "blocked" : status, assigneeAgentId: assignee });
    expect(holds.map(h => [h.cause, h.ownerType])).toEqual(incident || how === "newer review"
      ? [["native_continuation_requires_reconciliation", "system"]] : []);
    if (how === "given away") {
      expect(release.outcome).toMatchObject({ kind: "promoted", run: { agentId: assignee } });
    } else {
      expect(release.outcome.kind).not.toBe("promoted");
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId))).toHaveLength(1);
    }
  });
});
