// test-budget:allow-standalone-db: fork-only caught RED; the owning admission suites are upstream files that fork cases may not extend
// Fork-only. A task Pause stops A's live Pi turn on #1. The agent is paused too and the task is resumed first, so
// #1's restart waits for the agent. A restart acts for one person, its run's principal: it carries only that person's
// direct messages. Another person's message sent meanwhile must not join it, neither when the restart is admitted
// and takes in saved messages, nor when it arrives while the restart is queued, nor by a merge of saved messages while
// the restart waits behind a running turn. That message stays saved and runs on its own, under its author. Each
// message is the input of exactly one run.
//
// The hold, its release, the queue, the sweep and the admission are the production code on a real database.
// Pi and the runner are outside this process: each run's end is saved as the server stored it.
import { randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../../lib/queued-comment-context.js";
import { issueTreeControlService } from "../../../services/issue-tree-control.js";
import { deliverPendingPauseResumes, resumePauseInterruptedWork } from "../../../services/issue-tree-resume.js";
import { heartbeatService } from "../../../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../../../services/heartbeat/run-admission.js";
import { nativeFinalReplyKey } from "../../../services/heartbeat-run-summary.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a Resume's restart batches only its own person's messages", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("restart-batch-");
    db = createDb(database.connectionString);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** The production queue, as the comment route, the release route and the sweep use it. */
  const wakeup = (agentId: string, opts: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>[1]) =>
    heartbeatService(db).wakeup(agentId, opts);

  const event = (f: { companyId: string; agentId: string; runId: string; turnId: string }, seq: number, eventType: string,
    payload: Record<string, unknown>, createdAt: Date, itemId?: string) => {
    const sourceEventId = `runner-instance:${f.runId}:${seq}`;
    return { companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq, eventType, sourceInstanceId: "runner-instance",
      sourceEventId, sourceSeq: seq, protocolSchemaVersion: 1, createdAt,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType, sourceKind: "runner", sourceEventId,
        runId: f.runId, turnId: f.turnId, ...(itemId ? { itemId } : {}), payload } } };
  };

  /** A's #1 runs as a live Pi turn; A pauses the task, which stops the turn, and pauses the agent too. A resumes the
   * task first: #1's restart is refused by the paused agent and waits, pending. `other` is a second member. With
   * `heldOnly`, the turn was started with no message and #1 is A's steer that Pi handed back unused, so the restart
   * carries #1 but names no owed question. */
  async function seedWaitingRestart(options: { heldOnly?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const owner = `user-${randomUUID()}`, other = `user-${randomUUID()}`;
    const runId = randomUUID(), wakeId = randomUUID(), first = randomUUID(), turnId = randomUUID();
    const f = { companyId, agentId, runId, turnId };
    const t0 = new Date(Date.now() - 60_000), at = (ms: number) => new Date(t0.getTime() + ms);
    await db.insert(authUsers).values([owner, other].map(id => ({ id, name: id === owner ? "Task owner" : "Another person",
      email: `${id}@example.test`, createdAt: t0, updatedAt: t0 })));
    await db.insert(companies).values({ id: companyId, name: "Restart batch", issuePrefix: `B${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: owner, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: owner, status: "active", membershipRole: "owner" },
      { companyId, principalType: "user", principalId: other, status: "active", membershipRole: "member" },
    ]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "TEST a long command", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: owner });
    const sentAt = options.heldOnly ? at(20_000) : at(0);
    await db.insert(issueComments).values({ id: first, companyId, issueId, authorType: "user", authorUserId: owner,
      body: "#1: run sleep 45; echo ONE.", clientRequestId: randomUUID(), createdAt: sentAt, updatedAt: sentAt });
    const input = options.heldOnly ? {} : { wakeCommentId: first, wakeCommentIds: [first] };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "issue", triggerDetail: "comment",
      reason: options.heldOnly ? "issue_assigned" : "issue_commented", status: "completed", requestedByActorType: "user",
      requestedByActorId: owner, idempotencyKey: options.heldOnly ? null : `conversation-comment:${first}`,
      payload: { issueId, ...(options.heldOnly ? {} : { commentId: first }), _paperclipWakeContext: { issueId, ...input } },
      createdAt: at(50), updatedAt: at(50) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", invocationSource: "automation",
      runtimeMode: "native", runtimeModeResolvedAt: at(200), runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      nativeIssueId: issueId, wakeupRequestId: wakeId, responsibleUserId: owner,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: options.heldOnly ? "issue_assigned" : "issue_commented", ...input },
      createdAt: at(100), startedAt: at(200) });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: at(200) }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRunEvents).values(event(f, 1, "turn.started", { status: "inProgress" }, at(15_000)));

    // A's task Pause stops the turn; Pi's "Stopped." is saved as the run's reply.
    const tree = issueTreeControlService(db);
    const { hold } = await tree.createHold(companyId, issueId, {
      mode: "pause", expectedScope: "leaf", releasePolicy: { strategy: "manual", note: "leaf_pause" },
      actor: { actorType: "user", actorId: owner, userId: owner },
    });
    await tree.cancelUnclaimedWakeupsForTree(companyId, issueId, "Cancelled because an active subtree pause hold was created");
    const now = Date.now(), after = (ms: number) => new Date(now + ms), itemId = `${turnId}:stopped`;
    const stopEvent = event(f, 3, "item.completed", { item: { id: itemId, type: "agentMessage", phase: "final_answer",
      status: "completed", channel: "final" }, kind: "agentMessage", text: "Stopped.", channel: "final", providerPhase: "final_answer" },
    after(20), itemId);
    await db.insert(heartbeatRunEvents).values([
      event(f, 2, "item.completed", { kind: "interrupt_acknowledgement", reason: "person_stop", status: "acknowledged" },
        after(10), `${turnId}:interrupt:1`),
      stopEvent,
      event(f, 4, "turn.completed", { error: null, status: "completed" }, after(30)),
    ]);
    const [reply] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
      onBehalfOfUserId: owner, createdByRunId: runId, body: "Stopped.", clientRequestId: nativeFinalReplyKey(runId, itemId),
      createdAt: after(60), updatedAt: after(60) }).returning();
    const personStop = { requestedAt: after(0).toISOString(), userId: owner, interrupt: { state: "acknowledged", turnId,
      attemptId: randomUUID(), companyId, dispatchedAt: after(5).toISOString(), settledAt: after(10).toISOString() } };
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: after(50), livenessState: "advanced",
      issueCommentStatus: "satisfied", issueCommentSatisfiedByCommentId: reply!.id,
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ personStop,
        treeHoldTurnStop: { holdId: hold.id, stoppedAt: after(0).toISOString() }, stopReason: "completed",
        // Pi's unused steer, held for the Resume as the hand-back settle stores it.
        ...(options.heldOnly ? { treeHoldReturned: [first] } : {}),
        presentationDecision: { schema: "paperclip.run_presentation_decision.v1", commentId: reply!.id,
          reasonCodes: ["latest_non_empty_completed_final_agent_message", "resolved_response_materialized"],
          chosenSource: "final_agent_message", commentAction: "create", sourceEventId: stopEvent.sourceEventId,
          resolverVersion: "2", activityDisposition: "collapse" } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));

    // The agent is paused too; A resumes the task first. #1's restart is refused and waits, pending.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await tree.releaseHold(companyId, issueId, hold.id, { actor: { actorType: "user", actorId: owner, userId: owner } });
    await resumePauseInterruptedWork(db, { companyId, issueIds: [issueId], actor: { actorType: "user", actorId: owner },
      suppressedByHoldId: hold.id, rootIssueId: issueId, wakeup });
    return { companyId, agentId, issueId, owner, other, runId, first };
  }
  type Restart = Awaited<ReturnType<typeof seedWaitingRestart>>;

  /** `author`'s message on the task, with the comment route's wake. */
  async function send(f: Restart, author: string, body: string) {
    const id = randomUUID();
    await db.insert(issueComments).values({ id, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: author, body, clientRequestId: randomUUID() });
    await wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: author,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: id, wakeCommentId: id, source: "issue.comment",
        wakeReason: "issue_commented" } }).catch(() => null);
    return id;
  }

  /** The agent is resumed and the restart sweep admits #1's restart: its one live run. */
  async function admitRestart(f: Restart) {
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    const [restart] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${f.runId}`), eq(agentWakeupRequests.status, "queued")));
    expect(restart?.runId, "one live restart").toBeTruthy();
    return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, restart!.runId!)))[0]!;
  }

  const readRun = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  /** The saved receipts that hold this message: who each is for and every message it holds. */
  const savedHolding = async (f: Restart, commentId: string) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds' @> ${JSON.stringify([commentId])}::jsonb`)))
    .map(wake => ({ actor: wake.requestedByActorId, ids: queuedCommentIdsFromWakePayload(wake.payload) }));

  /** The restart's run ends, as the server stores a run that answered, and the saved-receipt sweep runs. */
  async function finishRun(f: Restart, runId: string) {
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null })
      .where(and(eq(issues.id, f.issueId), eq(issues.executionRunId, runId)));
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
  }

  /** Every run after the Pause, oldest first, with the messages it was given and the person it acts for. */
  async function laterRuns(f: Restart) {
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      ne(heartbeatRuns.id, f.runId), ne(heartbeatRuns.status, "cancelled"))).orderBy(asc(heartbeatRuns.createdAt));
    return runs.map(run => ({ ids: queuedCommentIdsFromRunContext(run.contextSnapshot ?? {}), responsibleUserId: run.responsibleUserId }));
  }

  /** A's own #2, sent while the agent was paused, is released first by the agent's resume, and its turn starts. */
  async function startOwnNewerTurn(f: Restart, second: string) {
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.status, "queued")));
    expect(queuedCommentIdsFromRunContext(run?.contextSnapshot ?? {})).toEqual([second]);
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    return run!;
  }

  const savedRestart = async (f: Restart) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${f.runId}`),
    eq(agentWakeupRequests.status, "deferred_issue_execution"))))[0];

  /** The running turn ends, then each queued run in turn, so every saved message gets its run. */
  async function drainRuns(f: Restart, runningId: string) {
    await finishRun(f, runningId);
    for (let turn = 0; turn < 3; turn += 1) {
      const [queued] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.status, "queued")));
      if (!queued) break;
      await finishRun(f, queued.id);
    }
  }

  it("admitted while another person's #2 waits, the restart takes only #1; #2 runs on its own, under its author", async () => {
    const f = await seedWaitingRestart();
    const second = await send(f, f.other, "#2: also reply TWO.");
    expect(await savedHolding(f, second), "#2 is saved behind the paused agent").toEqual([{ actor: f.other, ids: [second] }]);

    const restart = await admitRestart(f);
    expect(queuedCommentIdsFromRunContext(restart.contextSnapshot ?? {}), "the restart takes only #1").toEqual([f.first]);
    expect(restart.contextSnapshot?.carriedQuestionCommentIds, "#1 is still named as owed").toEqual([f.first]);
    expect(restart.responsibleUserId).toBe(f.owner);
    expect(await savedHolding(f, second), "#2 stays saved, apart").toEqual([{ actor: f.other, ids: [second] }]);

    await finishRun(f, restart.id);
    expect(await laterRuns(f), "each message is the input of exactly one run, under its own author").toEqual([
      { ids: [f.first], responsibleUserId: f.owner },
      { ids: [second], responsibleUserId: f.other },
    ]);
  }, 60_000);

  it("a restart that carries only a handed-back message also takes in no other person's waiting #2", async () => {
    const f = await seedWaitingRestart({ heldOnly: true });
    const second = await send(f, f.other, "#2: also reply TWO.");
    const restart = await admitRestart(f);
    expect(queuedCommentIdsFromRunContext(restart.contextSnapshot ?? {}), "the restart takes only #1").toEqual([f.first]);
    expect(restart.contextSnapshot?.carriedQuestionCommentIds, "#1 was never received, so it is not named as owed")
      .toBeUndefined();
    expect(await savedHolding(f, second), "#2 stays saved, apart").toEqual([{ actor: f.other, ids: [second] }]);
    await finishRun(f, restart.id);
    expect(await laterRuns(f), "each message is the input of exactly one run, under its own author").toEqual([
      { ids: [f.first], responsibleUserId: f.owner },
      { ids: [second], responsibleUserId: f.other },
    ]);
  }, 60_000);

  it("queued for #1, the restart does not take in another person's #2 sent then; #2 runs on its own, under its author", async () => {
    const f = await seedWaitingRestart();
    const restart = await admitRestart(f);
    const second = await send(f, f.other, "#2: also reply TWO.");
    expect(queuedCommentIdsFromRunContext((await readRun(restart.id)).contextSnapshot ?? {}), "the restart keeps only #1")
      .toEqual([f.first]);
    expect(await savedHolding(f, second), "#2 stays saved, apart").toEqual([{ actor: f.other, ids: [second] }]);

    await finishRun(f, restart.id);
    expect(await laterRuns(f), "each message is the input of exactly one run, under its own author").toEqual([
      { ids: [f.first], responsibleUserId: f.owner },
      { ids: [second], responsibleUserId: f.other },
    ]);
  }, 60_000);

  it("saved behind A's newer running turn, the restart takes in no message another person sends then", async () => {
    const f = await seedWaitingRestart();
    const second = await send(f, f.owner, "#2: also reply TWO.");
    const running = await startOwnNewerTurn(f, second);
    // The sweep sends #1's restart, which is saved behind the running turn. Then another person sends #3.
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    const saved = await savedRestart(f);
    expect(saved, "the restart waits, saved").toBeTruthy();
    const third = await send(f, f.other, "#3: and reply THREE.");
    expect(await savedHolding(f, third), "#3 is saved apart, not into the restart").toEqual([{ actor: f.other, ids: [third] }]);

    await drainRuns(f, running.id);
    const restartRun = await readRun((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, saved!.id)))[0]!.runId!);
    expect(queuedCommentIdsFromRunContext(restartRun.contextSnapshot ?? {}), "the restart runs #1 alone").toEqual([f.first]);
    expect(restartRun.responsibleUserId, "the restart acts for its own person").toBe(f.owner);
    expect((await laterRuns(f)).filter(run => run.ids.includes(third)), "#3 runs once, on its own, under its author")
      .toEqual([{ ids: [third], responsibleUserId: f.other }]);
  }, 60_000);

  it("saved behind A's newer running turn, the restart joins no message another person had saved there", async () => {
    const f = await seedWaitingRestart();
    const second = await send(f, f.owner, "#2: also reply TWO.");
    const running = await startOwnNewerTurn(f, second);
    // Another person's #3 is saved behind the running turn first; then the sweep sends #1's restart.
    const third = await send(f, f.other, "#3: and reply THREE.");
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    expect(await savedHolding(f, third), "#3's saved message holds only #3").toEqual([{ actor: f.other, ids: [third] }]);
    const saved = await savedRestart(f);
    expect(saved, "the restart is saved as its own receipt").toBeTruthy();

    await drainRuns(f, running.id);
    const restartRun = await readRun((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, saved!.id)))[0]!.runId!);
    expect(queuedCommentIdsFromRunContext(restartRun.contextSnapshot ?? {}), "the restart runs #1 alone").toEqual([f.first]);
    expect(restartRun.responsibleUserId, "the restart acts for its own person").toBe(f.owner);
    expect((await laterRuns(f)).filter(run => run.ids.includes(third)), "#3 runs once, on its own, under its author")
      .toEqual([{ ids: [third], responsibleUserId: f.other }]);
  }, 60_000);

  it("unchanged: the same person's #2 sent while the restart is queued joins it, after #1", async () => {
    const f = await seedWaitingRestart();
    const restart = await admitRestart(f);
    const second = await send(f, f.owner, "#2: also reply TWO.");
    const joined = await readRun(restart.id);
    expect(queuedCommentIdsFromRunContext(joined.contextSnapshot ?? {}), "#1, then #2, each once").toEqual([f.first, second]);
    expect(joined.contextSnapshot?.wakeCommentId, "the latest is #2").toBe(second);
    expect(joined.contextSnapshot?.carriedQuestionCommentIds, "#1 is still named as owed").toEqual([f.first]);
    expect(await laterRuns(f)).toEqual([{ ids: [f.first, second], responsibleUserId: f.owner }]);
  }, 60_000);
});
