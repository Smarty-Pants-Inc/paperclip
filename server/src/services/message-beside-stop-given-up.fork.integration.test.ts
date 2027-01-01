import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, companies, companyMemberships, issueThreadInteractions, controllerInstances, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { capWakeRoutes } from "../__tests__/helpers/cap-wake-routes.fork.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./heartbeat/run-admission.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { heartbeatService } from "./heartbeat.js";
import { issueService } from "./issues.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";

// Fork: a person stops a run and writes on. The message waits until the run's sandbox is proved stopped. Meanwhile the run's files are given up, and the
// task goes back to its last saved files. A message from after the Stop is the person's word to go on: the queue starts it by itself, once. One from
// before the Stop stays quiet, and the task says how to go on.
// Real PostgreSQL; the production wake-up, the recovery's own pass with its ownership claim, and the queue's pass. No run executes here.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a message beside a Stop whose files are given up", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("message-beside-stop-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed(ownerBoot: "fenced" | "live", source: "failed" | "user_stop" = "failed", issueStatus: "blocked" | "todo" = "blocked") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), earlierRunId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), actionId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`, bootId = `boot-${randomUUID()}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-3-${leaseId}`;
    const finishedAt = new Date(Date.now() - 2 * 3_600_000);
    await db.insert(companies).values({ id: companyId, name: "Dead owner", issuePrefix: `D${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: "responsible-user" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the change", status: issueStatus, assigneeAgentId: agentId,
      ...(issueStatus === "blocked" ? { blockedTransitionAt: finishedAt } : {}) });
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    // The last committed save, written by an earlier run.
    await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      runtimeMode: "native", contextSnapshot: { issueId }, createdAt: new Date(finishedAt.getTime() - 3_600_000),
      finishedAt: new Date(finishedAt.getTime() - 3_000_000) });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 3, dirty: true, source: { kind: "empty" },
        location: { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id }, snapshotId, writerRunId: runId } } });
    const [save] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId,
      heartbeatRunId: earlierRunId, issueId, phase: "remote_workspace_snapshot", status: "succeeded",
      metadata: { boundary: "final", epoch: 2, snapshotId } }).returning();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: save!.id, sourceRunId: earlierRunId, generation: 2, epoch: 2, status: "committed",
      objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, sha256: "a".repeat(64), byteSize: 4096,
      key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
    // The source run: native, failed, its remote workspace still `prepared`. Its finalization owner was a
    // controller boot in a container that is gone.
    // A person's Stop button records the run as the board's Stop route does: cancelled with no error code, by a user, with
    // the native stop acknowledged by a receipt, and no structured `cancellation` object (acknowledged-native-stop.test.ts).
    const sourceStatus = source === "user_stop"
      ? { status: "cancelled" as const, errorCode: null,
        resultJson: { cancelledByActorType: "user", cancelledByUserId: "board-user",
          nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run",
            reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true,
            intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() } } }
      : { status: "failed" as const, errorCode: "native_provider_overloaded" };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, ...sourceStatus,
      runtimeMode: "native", contextSnapshot: { issueId },
      createdAt: new Date(finishedAt.getTime() - 600_000), startedAt: new Date(finishedAt.getTime() - 590_000), finishedAt,
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: 3, state: "prepared", snapshotId },
        nativeWorkspaceFinalizationOwner: { token: randomUUID(), controllerBootId: bootId, hostname: "container-that-is-gone",
          pid: 4242, processStartedAt: new Date(finishedAt.getTime() - 86_400_000).toISOString(), hostHash: "gone-process-space" } } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    await db.insert(controllerInstances).values({ bootId, processSpace: "gone-process-space", pid: 4242,
      startedAt: new Date(finishedAt.getTime() - 86_400_000),
      leaseExpiresAt: ownerBoot === "fenced" ? new Date(finishedAt.getTime() + 60_000) : new Date(Date.now() + 60_000),
      ...(ownerBoot === "fenced" ? { fencedAt: new Date(finishedAt.getTime() + 120_000), fencedByEpoch: 1 } : {}) });
    // The source sandbox is destroyed, with its provider receipt.
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
      environmentId: environment!.id, provider: "sandbox-test", providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment",
      releasedAt: finishedAt, cleanupStatus: "success",
      metadata: { remoteCwd, pendingCleanupInFlight: false, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
        companyId, runId, leaseId, provider: "sandbox-test", providerLeaseId, state: "destroyed", confirmedAt: finishedAt.toISOString() } } });
    // The retained-file hold: its source can never be verified, and saved-work recovery is exhausted.
    const system = { ...createSystemRecovery(runId), phase: "verify_execution", state: "exhausted", attempts: 6, retriesUsed: 5,
      failure: { code: "source_unavailable", retryClass: "service_required", evidenceFingerprint: "f".repeat(64) } };
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked",
      ownerType: "system", nextAction: "Recovering saved work…", resolvedAt: finishedAt, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: sourceStatus.errorCode ?? undefined, workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown",
          recordedAt: finishedAt.toISOString() },
        systemRecovery: system,
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "verifying_source",
          attempt: 6, attemptLimit: 6, retryable: false, requestIds: [] } } });
    return { companyId, issueId, runId, actionId, agentId, workspaceId, snapshotId, earlierRunId };
  }

  const readFacts = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    return { hold: hold!, task: task!, run: run! };
  };

  afterEach(() => { vi.unstubAllEnvs(); });

  /** What the end of the stopped run left. "open": the Stop was delivered in the turn, and the task stays as it is. "blocked": the Stop met the start before
   * any turn, and a server of an earlier version blocked the task and noted the block on the hold of the files. */
  type Left = "open" | "blocked";
  /** "saved late": written before the Stop, and its request was saved just after it. */
  type Written = "before" | "after" | "saved late";
  type Case = { chat: boolean; shared: string; left: Left; messages: Written[]; people?: number;
    /** An answered card beside the messages, answered before them. */ card?: boolean;
    /** What somebody does with the task before the files are given up. */ meanwhile?: (f: Awaited<ReturnType<typeof seed>>) => Promise<unknown>;
    /** The server ends right after the files are given up. The next one only makes its usual passes. */ dies?: boolean;
    beforeLook?: (f: Awaited<ReturnType<typeof seed>>, write: (body: string, user: string, between: () => Promise<void>) => Promise<unknown>) => Promise<void> };
  /** The person's Stop as the board's route records it, and messages around it, written while nothing proves yet that the sandbox has stopped. */
  async function stopped({ chat, shared, messages, people = 1, dies = false, left, card, meanwhile, beforeLook }: Case) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
    const f = await seed("fenced", "user_stop", left === "open" ? "todo" : "blocked"), early = left === "blocked";
    if (chat) await db.update(issues).set({ conversationAgentId: f.agentId, conversationUserId: "board-user", conversationState: "active" }).where(eq(issues.id, f.issueId));
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, f.runId));
    const { remoteExecutionTermination, ...unproved } = lease!.metadata!;
    await db.update(environmentLeases).set({ metadata: unproved }).where(eq(environmentLeases.id, lease!.id));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const comments: string[] = [];
    const write = async (body: string, userId: string, between?: () => Promise<void>) => {
      const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: userId, body }).returning();
      comments.push(comment!.id);
      await between?.();
      await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return comment!;
    };
    const press = async (at: Date) => { await db.update(heartbeatRuns).set({ finishedAt: at, resultJson: { ...run!.resultJson, ...(early ? { startupCancellation: { errorCode: "cancelled", requestedAt: at.toISOString() },
        executionCancellation: { state: "requested", requestedAt: at.toISOString() }, nativeCancellation: { ...run!.resultJson!.nativeCancellation as object, dispatched: false, beforeProviderTurn: true } } : {}), personStop: { requestedAt: at.toISOString(), userId: "board-user" },
      cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "board-user" }, reason: "Stopped", recordedAt: at.toISOString() } } }).where(eq(heartbeatRuns.id, f.runId));
      if (early) await db.update(issues).set({ blockedTransitionAt: at }).where(eq(issues.id, f.issueId));
      await db.update(issueRecoveryActions).set({ createdAt: at }).where(eq(issueRecoveryActions.id, f.actionId));
      if (early) {
        const { task, hold } = await readFacts(f);
        await db.update(issueRecoveryActions).set({ evidence: { ...hold.evidence, nativeFailureBlock: { runId: f.runId, statusVersion: Number(task.statusVersion) } } }).where(eq(issueRecoveryActions.id, f.actionId));
      } };
    await press(new Date(run!.finishedAt!));
    let last: Date | undefined;
    for (const [index, when] of messages.entries()) {
      if (when === "before") last = (await write(`Words ${index}`, people > 1 ? "second-person" : "board-user")).createdAt;
    }
    const pressNow = async () => {
      await press(new Date(Date.now() + 1));
      await new Promise<void>(resolve => { const past = Date.now() + 1; const look = () => Date.now() > past ? resolve() : setImmediate(look); look(); });
    };
    if (last) await pressNow();
    for (const [index, when] of messages.entries()) if (when === "saved late") await write(`Words ${index}`, "board-user", pressNow);
    if (card) {
      const [answered] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId, kind: "request_confirmation", status: "accepted",
        continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Go on?" }, result: { version: 1, outcome: "accepted" }, resolvedByUserId: "board-user",
        resolvedAt: new Date(), createdByAgentId: f.agentId, sourceRunId: f.earlierRunId }).returning();
      await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: "board-user",
        idempotencyKey: `interaction:${answered!.id}:accepted`,
        payload: { issueId: f.issueId, interactionId: answered!.id, interactionKind: "request_confirmation", interactionStatus: "accepted", mutation: "interaction" },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, interactionId: answered!.id, interactionKind: "request_confirmation", interactionStatus: "accepted",
          wakeReason: "issue_commented", source: "issue.interaction.accept" } });
    }
    for (const [index, when] of messages.entries()) if (when === "after") await write(`Words ${index}`, "board-user");
    const wakes = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId))).map(wake => [wake.status, (wake.payload?.executionWait as { reason?: string } | undefined)?.reason, Boolean((wake.payload?.executionWait as { recoveryActionId?: string } | undefined)?.recoveryActionId)]);
    const starts = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId))).filter(row => row.id !== f.runId && row.id !== f.earlierRunId).sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
    const waited = await wakes();
    expect(await starts(), `every message waits: ${JSON.stringify(waited)}`).toEqual([]);
    await meanwhile?.(f);
    // Now the sandbox is proved stopped, and the server gives the files up.
    await db.update(environmentLeases).set({ metadata: { ...unproved, remoteExecutionTermination } }).where(eq(environmentLeases.id, lease!.id));
    // The recovery's own pass, as the server runs it.
    await Promise.all(await reconcileRetainedWorkspaces(db, environmentRuntimeService(db, { drivers: [] }), dies ? async () => undefined : heartbeat.resumeRemoteStopComments, true) ?? []);
    const settled = await readFacts(f);
    expect(settled.hold, "the files are given up").toMatchObject({ status: "resolved", outcome: "restored", evidence: { retainedSourceFallback: { snapshotId: f.snapshotId } } });
    const look = async () => {
      // A server looks again at a message that waits after 30 seconds.
      await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 31_000) }).where(eq(agentWakeupRequests.agentId, f.agentId));
      for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    };
    await beforeLook?.(f, write);
    await look();
    const after = await readFacts(f);
    /** The runs that waited for a place end well, one after the other, and the server looks again after each. */
    const finish = async () => {
      for (let round = 0; round < 5; round++) {
        const [next] = (await starts()).filter(row => row.status === "queued");
        if (!next) return;
        await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.id));
        await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, next.id));
        await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
        await look();
      }
    };
    /** The run that started works in a sandbox of its own, the person writes on, and presses Stop on it as well. */
    const stopsAgain = async () => {
      const [next] = (await starts()).filter(row => row.status === "queued"), leaseId = randomUUID(), providerLeaseId = `bx_${next!.id.slice(0, 8)}`;
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native", nativeIssueId: f.issueId, issueId: f.issueId }).where(eq(heartbeatRuns.id, next!.id));
      await db.update(agentWakeupRequests).set({ status: "claimed" }).where(eq(agentWakeupRequests.runId, next!.id));
      await db.update(issues).set({ executionRunId: next!.id }).where(eq(issues.id, f.issueId));
      await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: next!.id, phase: "observed" });
      await db.insert(environmentLeases).values({ ...lease!, id: leaseId, heartbeatRunId: next!.id, metadata: unproved, providerLeaseId, releasedAt: null });
      const during = await write("While it works.", "board-user");
      const again = async () => { const [stoppedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next!.id)); await heartbeat.resumeRemoteStopComments(stoppedRun!); };
      const at = new Date(Date.now() + 1);
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: at, resultJson: { cancelledByActorType: "user", cancelledByUserId: "board-user",
        personStop: { requestedAt: at.toISOString(), userId: "board-user" },
        cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "board-user" }, reason: "Stopped", recordedAt: at.toISOString() },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId: next!.id, companyId: f.companyId, issueId: f.issueId, scope: "run", reasonCode: "cancellation_run_only",
          dispatchState: "acknowledged", dispatched: true, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() } } }).where(eq(heartbeatRuns.id, next!.id));
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure" }).where(eq(nativeRunFinalizations.runId, next!.id));
      await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: at }).where(eq(agentWakeupRequests.runId, next!.id));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
      await again();
      // Then its sandbox is proved stopped, too.
      await db.update(environmentLeases).set({ releasedAt: at, metadata: { ...unproved, remoteExecutionTermination: { ...remoteExecutionTermination as object, runId: next!.id, leaseId, providerLeaseId,
        confirmedAt: at.toISOString() } } }).where(eq(environmentLeases.id, leaseId));
      await again();
      return during;
    };
    const write1 = (body: string) => write(body, "board-user");
    return { f, comments, starts, after, finish, look, stopsAgain, write: write1 };
  }
  const ways = ["", "true"].flatMap(shared => [false, true].map(chat => ({ shared, chat, where: chat ? "chat" : "task", how: shared ? "several servers" : "one server" })))
    .flatMap(way => [false, true].map(dies => ({ ...way, dies, then: dies ? "the server ends in between" : "the server goes on" })))
    .flatMap(way => (["open", "blocked"] as const).map(left => ({ ...way, left })));
  const route = { status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringContaining("Send a message to continue") } };

  it.each(ways)("starts the message from after the Stop once: $where, $how, the task $left, $then", async ({ chat, shared, dies, left }) => {
    const { starts, comments, after, f } = await stopped({ chat, shared, dies, left, messages: ["after"] });
    expect((await starts()).map(row => [row.status, row.contextSnapshot?.wakeCommentId])).toEqual([["queued", comments[0]]]);
    expect((await starts())[0]!.retryOfRunId, "nothing of the stopped run is tried again").not.toBe(f.runId);
    expect(after.run.status).toBe("cancelled");
    expect(after.task).toMatchObject({ status: "todo", unblockDescriptor: null });
  }, 60_000);

  it.each(ways)("keeps the message from before the Stop quiet: $where, $how, the task $left, $then", async ({ chat, shared, dies, left }) => {
    const { starts, after } = await stopped({ chat, shared, dies, left, messages: ["before"] });
    expect(await starts()).toEqual([]);
    expect(after.task).toMatchObject(left === "blocked" ? route : { status: "todo", unblockDescriptor: null });
  }, 60_000);

  it.each(ways)("keeps a message quiet that was written before the Stop, when its request was saved after it: $where, $how, the task $left, $then", async ({ chat, shared, dies, left }) => {
    const { starts, after } = await stopped({ chat, shared, dies, left, messages: ["saved late"] });
    expect(await starts()).toEqual([]);
    expect(after.task).toMatchObject(left === "blocked" ? route : { status: "todo", unblockDescriptor: null });
  }, 60_000);

  /** What a run was started with. */
  const words = (row: typeof heartbeatRuns.$inferSelect) => [...new Set([row.contextSnapshot?.wakeCommentId, ...row.contextSnapshot?.wakeCommentIds as string[] ?? []])];
  /** Two messages wait, and only the second one is from after the Stop: it starts, once. In a chat the messages keep their order, as whenever a person
   * goes on there: the second one takes the first one along, each in a run of its own. */
  const goesOn = async ({ starts, comments, finish }: Awaited<ReturnType<typeof stopped>>, chat: boolean) => {
    expect((await starts()).map(row => [row.status, words(row).includes(comments[chat ? 0 : 1])])).toEqual([["queued", true]]);
    await finish();
    const heard = (await starts()).map(words);
    expect(heard, "none is started twice, and on a task the older one gets no run of its own").toHaveLength(chat ? 2 : 1);
    expect(heard.at(-1)).toContain(comments[1]);
  };
  it.each(ways.flatMap(way => (way.chat ? [1] : [1, 2]).map(people => ({ ...way, people }))))("goes on with the message from after the Stop when another came before it, of $people: $where, $how, the task $left, $then", async ({ chat, shared, people, dies, left }) => {
    await goesOn(await stopped({ chat, shared, dies, left, messages: ["before", "after"], people }), chat);
  }, 60_000);

  it.each(ways)("goes on with the later message when another was written before the Stop and saved after it: $where, $how, the task $left, $then", async ({ chat, shared, dies, left }) => {
    await goesOn(await stopped({ chat, shared, dies, left, messages: ["saved late", "after"] }), chat);
  }, 60_000);

  it.each(ways)("lets an answered card keep nothing back: $where, $how, the task $left, $then", async ({ chat, shared, dies, left }) => {
    const { starts, comments, finish } = await stopped({ chat, shared, dies, left, card: true, messages: ["after"] });
    expect((await starts()).map(row => [row.status, row.contextSnapshot?.wakeCommentId])).toEqual([["queued", comments[0]]]);
    await finish();
    expect((await starts()).map(row => [row.status, Boolean(row.contextSnapshot?.interactionId)]), "the card's answer comes after it").toEqual([["succeeded", false], ["succeeded", true]]);
  }, 60_000);

  const says = (hold: Awaited<ReturnType<typeof readFacts>>["hold"]) => hold.nextAction.includes("your message continues the task") ? "your message continues" : "you stopped it";
  it.each(["done", "cancelled"].flatMap(status => ["", "true"].map(shared => ({ status, shared }))))("starts the message as before, and promises nothing, when the task is $status before the files are given up, shared work \"$shared\"", async ({ status, shared }) => {
    const { starts, comments, after } = await stopped({ chat: false, shared, left: "open", messages: ["after"], meanwhile: f => issueService(db).update(f.issueId, { status, actorUserId: "board-user" }) });
    expect((await starts()).map(row => [row.status, row.contextSnapshot?.wakeCommentId])).toEqual([["queued", comments[0]]]);
    expect([after.task.status, says(after.hold)]).toEqual([status, "you stopped it"]);
  }, 60_000);

  // What a person does with the task after the message is the newer word.
  it.each(["", "true"])("keeps the message waiting in the backlog until the person takes the task out again, shared work \"%s\"", async shared => {
    const { f, starts, comments, after, look } = await stopped({ chat: false, shared, left: "open", messages: ["after"], meanwhile: t => issueService(db).update(t.issueId, { status: "backlog", actorUserId: "board-user" }) });
    expect(await starts()).toEqual([]);
    expect([after.task.status, says(after.hold)]).toEqual(["backlog", "you stopped it"]);
    await issueService(db).update(f.issueId, { status: "todo", actorUserId: "board-user" });
    await look();
    expect((await starts()).map(row => [row.status, row.contextSnapshot?.wakeCommentId])).toEqual([["queued", comments[0]]]);
  }, 60_000);

  it.each([
    ["a person", { actorUserId: "board-user" }], ["an agent", {}],
  ] as const)("keeps a block that %s has just set, without a word who lifts it", async (who, actor) => {
    const { after, starts } = await stopped({ chat: false, shared: "", left: "open", messages: ["after"], meanwhile: async f => {
      // The Stop came a moment ago: by the time alone the block could be the stopped run's.
      const now = new Date();
      await db.update(heartbeatRuns).set({ finishedAt: new Date(now.getTime() - 500) }).where(eq(heartbeatRuns.id, f.runId));
      await db.update(issueRecoveryActions).set({ createdAt: now }).where(eq(issueRecoveryActions.id, f.actionId));
      await issueService(db).update(f.issueId, { status: "blocked", ...actor, ...(who === "an agent" ? { actorAgentId: f.agentId } : {}) });
    } });
    expect([after.task.status, says(after.hold)]).toEqual(["blocked", "you stopped it"]);
    expect((await starts()).length).toBeLessThanOrEqual(1);
  }, 60_000);

  // The files of the first run are long given up. What the person wrote before they stopped the next run as well stays quiet, whoever looked first.
  it.each(["", "true"].flatMap(shared => [false, true].flatMap(chat => (["the run that the message started", "a later run"] as const).flatMap(which =>
    (["the server goes on", "the server ends in between", "the look is still owed"] as const).map(then => ({ shared, how: shared ? "several servers" : "one server", chat, where: chat ? "chat" : "task", which, then })))))
  )("keeps quiet what was written before a second Stop, of $which: $where, $how, $then", async ({ shared, chat, which, then }) => {
    const { f, starts, finish, look, stopsAgain, write } = await stopped({ chat, shared, left: "open", dies: then !== "the server goes on", messages: ["after"] });
    if (which === "a later run") { await finish(); await write("And this, please."); }
    // As when the server ended before its look, and the person's next words started the task before the next server looked.
    if (then === "the look is still owed") await db.update(issueRecoveryActions).set({ evidence: { ...(await readFacts(f)).hold.evidence, stoppedRunInputWaits: true } }).where(eq(issueRecoveryActions.id, f.actionId));
    const during = await stopsAgain(), before = (await starts()).length;
    await look();
    expect((await starts()).map(row => row.status), "nothing starts after the second Stop").toHaveLength(before);
    expect((await readFacts(f)).hold.evidence, "nobody owes a look any more").not.toHaveProperty("stoppedRunInputWaits");
    const next = await write("Now go on.");
    await look();
    expect((await starts()).slice(before).map(row => [row.status, words(row).includes(next.id) || words(row).includes(during.id)]), "the words after the second Stop start it, once").toEqual([["queued", true]]);
  }, 60_000);

  it("looks again when the next server's look fails on an error", async () => {
    const { starts, comments, look } = await stopped({ chat: false, shared: "", left: "open", dies: true, messages: ["after"], meanwhile: f => db.$client.unsafe(`
      create function refuse_test_run() returns trigger language plpgsql as $$ begin raise exception 'no new run now'; end $$;
      create trigger refuse_test_run before insert on heartbeat_runs for each row when (new.company_id = '${f.companyId}') execute function refuse_test_run()`) });
    expect(await starts()).toEqual([]);
    await db.$client.unsafe("drop trigger refuse_test_run on heartbeat_runs; drop function refuse_test_run()");
    await look();
    expect((await starts()).map(row => [row.status, row.contextSnapshot?.wakeCommentId])).toEqual([["queued", comments[0]]]);
  }, 60_000);

  async function boardMessage(f: Awaited<ReturnType<typeof seed>>, agentId: string) {
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalId: "board-user", principalType: "user", status: "active", membershipRole: "owner" });
    closeProcessRunAdmission();
    try {
      const board = capWakeRoutes(db, f.companyId, agentId, "board-user");
      const id = await board.boardInput(f.issueId, "POST");
      // The board answers before it finishes sending the wake.
      await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)))
        .map(wake => wake.payload?.commentId), { timeout: 15_000 }).toContain(id);
      await board.heartbeat.drainActiveRunExecutions();
      return id;
    } finally { resetProcessRunAdmissionForTests(); }
  }

  it("keeps the block without promising a start while on-demand wakes are off, then hears both messages", async () => {
    const setWakes = (id: string, wakeOnDemand: boolean) => db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand } } }).where(eq(agents.id, id));
    const { after, starts, f, comments, look } = await stopped({ chat: false, shared: process.env.PAPERCLIP_CROSS_PROCESS_WORK ?? "", left: "blocked",
      messages: ["after"], meanwhile: f => setWakes(f.agentId, false) });
    expect(await starts()).toEqual([]);
    expect([after.task.status, says(after.hold)]).toEqual(["blocked", "you stopped it"]);
    expect(after.task).toMatchObject(route);
    await setWakes(f.agentId, true);
    const next = await boardMessage(f, f.agentId);
    await look();
    expect((await starts()).map(words)).toEqual([expect.arrayContaining([comments[0], next])]);
  }, 60_000);

  it("retires the delayed look after reassignment and lets the new assignee's own message resume", async () => {
    const agentId = randomUUID();
    let next: string | undefined;
    const { f, after, starts, comments, look } = await stopped({ chat: false, shared: process.env.PAPERCLIP_CROSS_PROCESS_WORK ?? "", left: "open", dies: true,
      messages: ["after"], beforeLook: async (f, write) => {
        expect((await readFacts(f)).hold.evidence).toHaveProperty("stoppedRunInputWaits", true);
        await db.insert(agents).values({ id: agentId, companyId: f.companyId, name: "Editor", adapterType: "paperclip_runner", status: "paused" });
        // A comment already written can still have its start in flight while the task changes hands and the former agent is paused.
        await write("And the appendix.", "board-user", async () => {
          await issueService(db).update(f.issueId, { assigneeAgentId: agentId, actorUserId: "board-user" });
          await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
        });
        const old = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId));
        expect(old.map(wake => wake.status), "nothing stays with the former agent").toEqual(["cancelled", "cancelled"]);
        await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
        next = await boardMessage(f, agentId);
        const saved = await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 31_000) }).where(eq(agentWakeupRequests.agentId, agentId)).returning();
        const [earlier, late] = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId)).orderBy(issueComments.createdAt).limit(2);
        // Both messages from before the hand-over have gone along with the task. Each waits for a turn of its own.
        expect(saved.sort((a, b) => a.requestedAt.getTime() - b.requestedAt.getTime())).toMatchObject([
          { status: "deferred_issue_execution", runId: null, payload: { commentId: earlier!.id, handedOnFor: "board-user" } },
          { status: "deferred_issue_execution", runId: null, payload: { commentId: late!.id, handedOnFor: "board-user" } },
          { status: "deferred_issue_execution", runId: null, payload: { commentId: next, executionWait: { reason: "agent.not_invokable" } } }]);
        await db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
      } });
    expect(await starts()).toEqual([]);
    expect(after.hold.evidence).not.toHaveProperty("stoppedRunInputWaits");
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(heartbeatRuns.createdAt);
    expect((await runs()).map(words)).toEqual([[next]]);
    // Once that turn is over, the new assignee hears the two earlier messages as well, each once.
    for (const heard of [[[next], [comments[0]]], [[next], [comments[0]], [comments[1]]], [[next], [comments[0]], [comments[1]]]]) {
      const last = (await runs()).at(-1)!;
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, last.id));
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, last.id));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
      await look();
      expect((await runs()).map(words)).toEqual(heard);
    }
    expect(await starts()).toEqual([]);
  }, 60_000);

  it("keeps the block and the way on while the agent is paused", async () => {
    const { after, starts } = await stopped({ chat: false, shared: "", left: "blocked", messages: ["after"], meanwhile: f => db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId)) });
    expect(await starts()).toEqual([]);
    expect(after.task).toMatchObject(route);
  }, 60_000);
});
