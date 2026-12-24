// Fork: a newer push stops a running review. The files that the older review left are on its sandbox alone, until their rescue has saved them.
// The newer review used to start in a new workspace when it looked before that rescue was written down, and from then on nobody could save
// them any more. Real queue, worker, PostgreSQL, executor, Runner, recovery passes and file commands; the sandbox provider, the model and
// GitHub's answer are stand-ins.
import { randomUUID } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { agentWakeupRequests, agents, chatActions, chatConversations, chatDeliveries, chatEndpoints, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRuns, issueComments, toolApplications, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { createDurableChatWakeupRequest, registerDeferredChatWakeOwner } from "../durable-chat-wakeup.js";
import { settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";

// A server waits seven minutes for a Runner that went away with its sandbox.
vi.mock("./native-runner-recovery-contract.js", async original => ({ ...await original<typeof import("./native-runner-recovery-contract.js")>(), REMOTE_RUNNER_RECONNECT_GRACE_MS: 10_000 }));

const OLDER = "Review the pull request.", NEWER = "A newer version was pushed.", OLD_HEAD = "e".repeat(40), NEW_HEAD = "f".repeat(40);

describeEmbeddedPostgres("the files of a review that a newer push stopped", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, conversationId = "";

  async function onTask(shared: boolean, body: () => Promise<void>) {
    const mine = t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
    const leave = registerDeferredChatWakeOwner(t.db, async ({ requestId }) => {
      const [saved] = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId));
      if (saved?.status === "deferred_issue_execution" && !saved.runId) await comesIn(requestId, String(saved.payload!.wakeCommentId), true);
    }, async () => NEW_HEAD);
    // As index.ts, on servers that share their work.
    const stops = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    await registerNativeCancellationDelivery(t.db, stops, { personStopRunCancellation: t.heartbeat }).ready;
    if (shared) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    try { await body(); }
    finally {
      delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      leave();
      await Promise.race([stops.stop(), new Promise(resolve => setTimeout(resolve, 10_000))]);
      for (const box of mine.boxes.values()) box.halt();
      await mine.db.update(agents).set({ status: "paused" }).where(eq(agents.id, mine.agentId));
      await Promise.race([mine.close(), new Promise(resolve => setTimeout(resolve, 60_000))]);
    }
  }

  /** A request of the chat channel, as its own admission call makes it (issue-assignment-wakeup.ts); `again` when the server hands it back. */
  function comesIn(id: string, commentId: string, again = false, chatConversationId = conversationId) {
    const { companyId, agentId, issueId, owner } = t;
    const durableChatRequest = createDurableChatWakeupRequest({ id, companyId, agentId, issueId, commentId, requestedByActorType: "user", requestedByActorId: owner,
      requestedAt: new Date(), ...(again ? { resumeDeferred: true as const } : {}), authorize: async () => {} });
    return t.heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "External chat message received", requestedByActorType: "user",
      requestedByActorId: owner, payload: { issueId, mutation: "chat_message_received", wakeCommentId: commentId }, durableChatRequest,
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: commentId, commentId, source: "chat:github", chatConversationId, wakeReason: "External chat message received" } });
  }

  /** The older review works and has written a file. Then the push of a newer version comes in, as the chat channel saves it. */
  async function overtakenReview() {
    await t.writeMonthOnNextTurn();
    await t.holdNextTurn();
    void t.say(OLDER).catch(() => undefined);
    await expect.poll(() => t.heard(OLDER), { timeout: 60_000 }).toBe(1);
    const [run] = await t.runs(), { companyId, agentId, issueId, owner } = t;
    const [application] = await t.db.insert(toolApplications).values({ companyId, name: `GitHub ${issueId}`, applicationKey: issueId, type: "chat" }).returning();
    const [connection] = await t.db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "GitHub", uid: randomUUID(),
      transport: "chat_sdk", connectionPurpose: "channel", status: "active" }).returning();
    const [endpoint] = await t.db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, provider: "github", publicId: randomUUID(),
      assignedAgentId: agentId, status: "active" }).returning();
    const [conversation] = await t.db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id, issueId,
      externalConversationId: "github:example/first:418", externalLabel: "Pull request 418" }).returning();
    conversationId = conversation!.id;
    // The older review came from the same conversation.
    await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...run!.contextSnapshot, source: "chat:github", chatConversationId: conversationId } }).where(eq(heartbeatRuns.id, run!.id));
    const push = async (id: string, headSha: string, commentId: string, createdAt: Date) => {
      const [delivery] = await t.db.insert(chatDeliveries).values({ companyId, endpointId: endpoint!.id, conversationId: conversation!.id, providerEventId: randomUUID(),
        deduplicationKey: randomUUID(), eventKind: "message" as never, state: "processed", createdAt,
        normalizedEvent: { githubAutomatic: { context: { headSha, repositoryId: 97531, pullNumber: 418 } } } }).returning();
      await t.db.insert(chatActions).values({ id, companyId, endpointId: endpoint!.id, conversationId: conversation!.id, deliveryId: delivery!.id, kind: "inbound_wakeup",
        providerActionId: randomUUID(), status: "processed", payload: { agentId, issueId, commentId, requestedByActorType: "user", requestedByActorId: owner, sessionGeneration: "1" } });
    };
    await push(run!.wakeupRequestId!, OLD_HEAD, String(run!.contextSnapshot!.wakeCommentId), new Date(Date.now() - 60_000));
    const [comment] = await t.db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body: NEWER }).returning();
    const newer = randomUUID();
    await push(newer, NEW_HEAD, comment!.id, new Date());
    await comesIn(newer, comment!.id);
    expect((await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, newer)))[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
    // As app.ts stops a review for a newer version.
    await t.heartbeat.cancelRun(run!.id, "A replacement GitHub review is queued for the current head",
      { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });
    return { runId: run!.id, newer };
  }

  const seen = async () => [...(await t.runs()).map(run => `run ${run.id} ${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""} workspace=${JSON.stringify(run.runnerProfileJson?.remoteWorkspace)} `
    + `stop=${JSON.stringify(run.resultJson?.nativeCancellation)}`),
  ...(await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).map(wake => `wake ${wake.id} ${wake.status} ${wake.reason} run=${wake.runId} ${JSON.stringify(wake.payload?.executionWait ?? null)}`),
  ...(await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))).map(lease => `lease of ${lease.heartbeatRunId} ${lease.status} ${lease.leasePolicy} box=${lease.providerLeaseId} `
    + JSON.stringify(lease.metadata?.remoteExecutionTermination ?? null)),
  ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.fingerprint} ${hold.status} ${hold.outcome} ${hold.resolutionNote} ${JSON.stringify((hold.evidence as any)?.systemRecovery ?? null)} ${Object.keys(hold.evidence)} ${JSON.stringify((hold.evidence as any)?.freshContinuationCheck ?? null)}`),
  ...(await workspaces()).map(row => `workspace ${row.id} ${JSON.stringify([row.metadata?.remoteWorkspace, row.metadata?.remoteWorkspaceAbandonedEpochs])}`)].join("\n");
  const workspaces = () => t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId)).orderBy(asc(executionWorkspaces.createdAt));
  const savedOf = (runId: string) => t.db.select().from(executionWorkspaceSnapshots)
    .where(and(eq(executionWorkspaceSnapshots.sourceRunId, runId), eq(executionWorkspaceSnapshots.status, "committed")));

  /** The server's background work, with the pass that index.ts registers for the files of stopped runs besides. */
  async function serverWorks(done: () => Promise<boolean>, ms: number) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    await t.heartbeat.registerCancelledWorkspacePreservationWork(work, () => true).ready;
    try { await serverWorksUntil(t, done, ms, 0); } finally { await Promise.race([work.stop(), new Promise(resolve => setTimeout(resolve, 10_000))]); }
  }

  /** Until the answer is called, the rescue of any files can't be written down: a server that is busy comes to it later. */
  async function rescueComesLater() {
    await t.db.execute(sql.raw("create function rescue_later() returns trigger as $$ begin raise exception 'later'; end $$ language plpgsql"));
    await t.db.execute(sql.raw("create trigger rescue_later before insert on issue_recovery_actions for each row when (new.fingerprint like 'native-workspace:%') execute function rescue_later()"));
    return () => t.db.execute(sql.raw("drop trigger rescue_later on issue_recovery_actions; drop function rescue_later()"));
  }
  /** The passes for held tasks, until they have decided something about this one. */
  async function passesLook() {
    await expect.poll(async () => {
      await settleUnrecoverableExecutions(t.db);
      await continueHeldExecutions(t.db);
      return (await looked()).length + (await givenUp()).length;
    }, { timeout: 60_000, interval: 500 }).toBeGreaterThan(0);
  }
  /** Workspaces whose files nobody can save any more. */
  const givenUp = async () => (await workspaces()).flatMap(row => (row.metadata?.remoteWorkspaceAbandonedEpochs as unknown[] | undefined) ?? []);
  /** What the passes wrote down about it. */
  const looked = async () => (await t.holds()).map(hold => (hold.evidence as { freshContinuationCheck?: { kind: string; reason: string } }).freshContinuationCheck).filter(check => check !== undefined);

  const reviewOf = async (requestId: string) => (await t.runs()).find(run => run.wakeupRequestId === requestId);

  boxIt.each([["one server", false], ["servers that share their work", true]] as const)(
    "are saved, and the newer review finds them, when it looks before their rescue is written down (%s)", async (_where, shared) => {
    await onTask(shared, async () => {
      const { runId, newer } = await overtakenReview(), now = await rescueComesLater();
      let late = true;
      try {
        await passesLook();
        expect(await givenUp(), await seen()).toEqual([]);
        expect(await reviewOf(newer), "it waits").toBeUndefined();
        expect((await looked())[0], await seen()).toMatchObject({ kind: "exact_recovery_pending", reason: "stopped_writer_save_pending" });
        await now();
        late = false;
        await serverWorks(async () => (await reviewOf(newer))?.status === "succeeded", 300_000);
      } finally { if (late) await now(); }
      expect((await reviewOf(newer))?.status, await seen()).toBe("succeeded");
      expect(await t.heard(NEWER), "it runs once").toBe(1);
      expect((await savedOf(runId)).length, await seen()).toBeGreaterThan(0);
      expect(await givenUp()).toEqual([]);
      const box = [...t.boxes.values()].at(-1)!, files = box.outside("/box/.paperclip-workspaces");
      const written = (await readdir(files, { recursive: true })).filter(name => name.endsWith("month.txt"));
      expect(await Promise.all(written.map(name => readFile(join(files, name), "utf8"))), await seen()).toEqual(["March"]);
    });
  }, 600_000);

  boxIt("don't hold the newer review up for longer than any other rescue may when theirs is never written down", async () => {
    await onTask(false, async () => {
      const { newer } = await overtakenReview(), now = await rescueComesLater();
      try {
        await passesLook();
        expect((await looked())[0], await seen()).toMatchObject({ reason: "stopped_writer_save_pending" });
        const later = new Date(Date.now() + 16 * 60_000);
        for (let pass = 0; pass < 3; pass++) await continueHeldExecutions(t.db, later);
        await serverWorks(async () => await t.heard(NEWER) > 0, 200_000);
      } finally { await now(); }
      expect(await t.heard(NEWER), await seen()).toBe(1);
      expect((await reviewOf(newer))?.status, await seen()).toBe("succeeded");
    });
  }, 600_000);
});
