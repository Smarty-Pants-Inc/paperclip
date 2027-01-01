import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, chatActions, environmentLeases, heartbeatRuns, issueRecoveryActions, issues, principalPermissionGrants } from "@paperclipai/db";
import { activityService } from "../../services/activity.js";
import { listPersonOriginSourceRunIds } from "../../services/heartbeat/queued-run-line.js";
import { isPersonOwnWakeSql } from "../../services/person-own-wake.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";
import { createSystemRecovery } from "../../services/system-recovery-state.js";
import { readTaskRetryIntent, reconcileTaskChatRetryReceipts, requestTaskRetry, settleRefusedTaskChatRetry } from "../../services/task-retry.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createRetryFixtures } from "./retry-fixtures.js";

describeEmbeddedPostgres("an agent's Retry on a task from a connected chat", () => {
  const h = createChatChannelHarness();
  const fixtures = createRetryFixtures(h, createGitHubHarness(h));

  /** Another agent of the company, with a Retry grant that the person saved, and its press for that person. */
  async function pressedByGrant(companyId: string, forUserId: string) {
    const [agent] = await h.db.insert(agents).values({ companyId, name: "Helper", role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [grant] = await h.db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: agent!.id,
      permissionKey: "tasks:retry", grantedByUserId: forUserId }).returning();
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, status: "running", responsibleUserId: forUserId,
      startedAt: new Date(), contextSnapshot: {} }).returning();
    return { kind: "agent" as const, agentId: agent!.id, runId: run!.id, forUserId, basis: "grant" as const, grantId: grant!.id };
  }
  const takeBack = (grantId: string) => h.db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.id, grantId));
  const startedBy = (companyId: string, requestId: string) => h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${requestId}`));

  it.each([["stands", true], ["was taken back before the chat admitted it", false], ["stands and a person stopped the review since", false]] as const)(
    "a failed review starts again only while nothing holds it: the grant %s", async (what, stands) => {
      const f = await fixtures.currentGitHubTaskRetryFixture();
      try {
        const companyId = f.fixture.companyId, pressedBy = await pressedByGrant(companyId, "owner-user");
        const request = await requestTaskRetry({ db: h.db, companyId, issueId: f.issue.id, actorId: "owner-user", actorSource: "board_key",
          observedRunId: f.runId, idempotencyKey: randomUUID(), pressedBy, prepareChatRetry: f.service.prepareFailedChatRunRetry });
        expect(request).toMatchObject({ accepted: true, chatActionId: expect.any(String) });
        if (what.includes("stopped")) await h.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
          || ${JSON.stringify({ personStop: { requestedAt: new Date().toISOString(), userId: "owner-user" } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
        else if (!stands) await takeBack(pressedBy.grantId);
        expect(await f.service.processFailedChatRunRetry(request.chatActionId!)).toMatchObject({ status: stands ? "queued" : "failed" });
        await reconcileTaskChatRetryReceipts(h.db, { companyId });
        const runs = await startedBy(companyId, request.requestId!);
        expect(runs).toHaveLength(stands ? 1 : 0);
        if (stands) expect(runs[0]!.contextSnapshot).toMatchObject({ taskRetryPressedBy: { kind: "agent", agentId: pressedBy.agentId } });
      } finally { await f.service.shutdown(); }
    });

  // The chat starts the Retry from its own wake, in the name of the message's author: only the receipt says who pressed.
  it.each([["an agent, for the person", "agent"], ["the person", "person"]] as const)(
    "the run view, the line and the automatic brake say who pressed a connected chat's Retry: %s", async (_who, who) => {
      const f = await fixtures.currentGitHubTaskRetryFixture();
      try {
        const companyId = f.fixture.companyId;
        const pressedBy = who === "agent" ? await pressedByGrant(companyId, "owner-user") : { kind: "person" as const, forUserId: "owner-user" };
        const request = await requestTaskRetry({ db: h.db, companyId, issueId: f.issue.id, actorId: "owner-user", actorSource: "board_key",
          observedRunId: f.runId, idempotencyKey: randomUUID(), pressedBy, prepareChatRetry: f.service.prepareFailedChatRunRetry });
        await f.service.processFailedChatRunRetry(request.chatActionId!);
        await reconcileTaskChatRetryReceipts(h.db, { companyId });
        const [run] = await startedBy(companyId, request.requestId!);
        expect(run, "it started").toBeDefined();
        const wake = { id: sql`${agentWakeupRequests.id}`, companyId: sql`${agentWakeupRequests.companyId}`,
          requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`, requestedByActorId: sql`${agentWakeupRequests.requestedByActorId}`,
          payload: sql`${agentWakeupRequests.payload}`, idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` };
        const [start] = await h.db.select({ id: agentWakeupRequests.id, key: agentWakeupRequests.idempotencyKey, by: agentWakeupRequests.requestedByActorType,
          own: isPersonOwnWakeSql(wake) }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, run!.wakeupRequestId!));
        expect(start).toMatchObject({ key: expect.stringMatching(/^chat-inbound:/), by: "user", own: who === "person" });
        const shown = async () => (await activityService(h.db).runsForIssue(companyId, f.issue.id)).find(item => item.runId === run!.id)?.retriedBy;
        const person = { kind: "person", summary: expect.stringMatching(/ pressed Retry on the failed run\. Paperclip did not retry it automatically\.$/) };
        const agent = { kind: "agent", agentName: "Helper", summary: expect.stringMatching(/^Helper pressed Retry on the failed run, for /) };
        expect(await shown()).toMatchObject(who === "agent" ? agent : person);
        const personsWork = (options = {}) => listPersonOriginSourceRunIds(h.db, companyId, [run!.id], options);
        expect(await personsWork(), "its place in the line").toEqual(who === "person" ? [run!.id] : []);
        expect(await personsWork({ requirePersonProof: true }), "the brake's exemption").toEqual(who === "person" ? [run!.id] : []);
        const [asked] = await h.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, "chat.failed_run_retry_requested")));
        expect(asked).toMatchObject(pressedBy.kind === "agent" ? { actorType: "agent", actorId: pressedBy.agentId, details: { pressedBy, onBehalfOfUserId: "owner-user" } }
          : { actorType: "user", actorId: "owner-user" });
        // A guest wrote the message: the view still says who pressed.
        await h.db.update(agentWakeupRequests).set({ requestedByActorType: "system", requestedByActorId: "chat-guest" }).where(eq(agentWakeupRequests.id, start!.id));
        expect(await shown()).toMatchObject(who === "agent" ? agent : person);
      } finally { await f.service.shutdown(); }
    });

  it.each([["stands", true], ["was taken back before it was admitted", false]] as const)(
    "a message that was saved behind an ended review goes on when the grant %s", async (_what, stands) => {
      const f = await fixtures.successfulGitHubQueuedInputFixture();
      try {
        const companyId = f.fixture.companyId, pressedBy = await pressedByGrant(companyId, f.input.actorId);
        const request = await requestTaskRetry({ ...f.input, pressedBy });
        expect(request.accepted).toBe(true);
        if (!stands) await takeBack(pressedBy.grantId);
        await reconcileTaskChatRetryReceipts(h.db, { companyId });
        const [saved] = await h.readAgentWakeupRequestsById(f.pending!.id);
        expect(Boolean(saved!.runId)).toBe(stands);
        if (!stands) {
          const [receipt] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, request.requestId!));
          expect(receipt!.status).toBe("failed");
          expect(saved!.status, "the message itself goes on waiting").toBe("deferred_issue_execution");
        }
      } finally { await f.service.shutdown(); }
    });

  it.each([["stands", true], ["was taken back", false]] as const)(
    "the end of another run on the task doesn't start a chat's Retry that waited; the chat does, when the grant %s", async (_what, stands) => {
      const f = await fixtures.deferredFailedRetryNoticeFixture();
      try {
        const companyId = f.fixture.companyId, requestId = f.retry.requestId!, actionId = f.retry.chatActionId!;
        const pressedBy = await pressedByGrant(companyId, "owner-user");
        // The fixture presses as the person. The same accepted Retry as an agent's, which then waits for the old environment.
        await h.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,pressedBy}', ${JSON.stringify(pressedBy)}::jsonb)` })
          .where(eq(agentWakeupRequests.id, requestId));
        await f.admit();
        expect((await h.readAgentWakeupRequestsById(actionId))[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
        if (!stands) await takeBack(pressedBy.grantId);
        // The old environment is gone, and another run on the task ends: its end lets the task's queue go on.
        for (const lease of await h.db.select().from(environmentLeases).where(eq(environmentLeases.companyId, companyId)))
          await h.db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date(), metadata: { remoteExecutionTermination:
            remoteTerminationReceipt(lease as never, { providerLeaseId: lease.providerLeaseId!, state: "stopped" }) } }).where(eq(environmentLeases.id, lease.id));
        await h.db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, companyId));
        const [failed] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
        const [other] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: pressedBy.agentId, status: "queued", issueId: f.issue.id,
          createdAt: new Date(failed!.createdAt.getTime() - 60_000), contextSnapshot: { issueId: f.issue.id, wakeReason: "issue_comment_mentioned" } }).returning();
        await h.db.update(issues).set({ executionRunId: other!.id, status: "in_progress", responsibleUserId: "owner-user" }).where(eq(issues.id, f.issue.id));
        await heartbeatService(h.db).cancelRun(other!.id, "That run is over");
        await vi.waitFor(async () => expect((await h.readIssuesById(f.issue.id))[0]!.executionRunId).not.toBe(other!.id), { timeout: 20_000, interval: 100 });
        expect(await startedBy(companyId, requestId), "the task's queue leaves it to the chat").toHaveLength(0);
        // The chat's own way asks for the grant again.
        await reconcileTaskChatRetryReceipts(h.db, { companyId });
        await f.admit();
        await reconcileTaskChatRetryReceipts(h.db, { companyId });
        expect(await startedBy(companyId, requestId)).toHaveLength(stands ? 1 : 0);
        expect((await h.readAgentWakeupRequestsById(requestId))[0]!.status, "the Retry itself doesn't go on waiting").toBe(stands ? "coalesced" : "failed");
      } finally { await f.service.shutdown(); }
    });

  it.each([["stands", true], ["was taken back", false]] as const)(
    "a Retry that the chat refuses goes on from the saved work, and takes a waiting message along, only when the grant %s", async (_what, stands) => {
      const f = await fixtures.currentGitHubTaskRetryFixture(true);
      try {
        const companyId = f.fixture.companyId, issueId = f.issue.id;
        await h.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "resolved",
          ownerType: "system", outcome: "blocked", cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${f.runId}`,
          nextAction: "Recovered", evidence: { runId: f.runId,
            automaticRecovery: { runId: f.runId, policy: "preserve_without_replay_v1", replay: "blocked", actionOutcome: "unknown" },
            systemRecovery: { ...createSystemRecovery(f.runId), state: "complete", phase: "reconcile_effects", attempts: 1, preservationOperationIds: [randomUUID()] },
            workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: f.runId, status: "recovered", stage: "saving_receipts", attempt: 1, requestIds: [] } } });
        const pressedBy = await pressedByGrant(companyId, "owner-user");
        const request = await requestTaskRetry({ db: h.db, companyId, issueId, actorId: "owner-user", actorSource: "board_key",
          observedRunId: f.runId, idempotencyKey: randomUUID(), pressedBy, prepareChatRetry: f.service.prepareFailedChatRunRetry });
        const [refused] = await h.db.update(chatActions).set({ status: "failed", result: { code: "failed_chat_retry_not_authorized", attemptCount: 1 } })
          .where(eq(chatActions.id, request.chatActionId!)).returning();
        // The message was there before the run ended.
        await h.db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
        if (!stands) await takeBack(pressedBy.grantId);
        await settleRefusedTaskChatRetry(h.db, refused!);
        const [receipt] = await h.readAgentWakeupRequestsById(request.requestId!), [message] = await h.readAgentWakeupRequestsById(f.pending!.id);
        expect(receipt).toMatchObject({ status: stands ? "deferred_issue_execution" : "failed", runId: null });
        expect(Boolean(readTaskRetryIntent(receipt!.payload)?.chatActionId)).toBe(!stands);
        expect(message, stands ? "the message goes along" : "the message goes on waiting by itself").toMatchObject({ runId: null,
          status: stands ? "coalesced" : "deferred_issue_execution" });
      } finally { await f.service.shutdown(); }
    });
});
