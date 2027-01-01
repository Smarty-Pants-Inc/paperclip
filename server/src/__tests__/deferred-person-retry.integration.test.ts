// No provider: seed the failed turn, claim its successor through dispatch, and
// supply that turn's result and assessment to the status arbiter.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, inArray } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts,
  createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, workAssessments,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/error-handler.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService, startTaskDrain, stopTaskDrain } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createHeartbeatRunPreparation, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { settleConversationTurn } from "../services/agent-conversations.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { commitNativeStatusDecision } from "../services/native-runtime/status-decision-committer.js";
import { arbitrateNativeStatus } from "../services/native-runtime/status-arbiter.js";
import { agentRoutes } from "../routes/agents.js";
import { requestPersonCommentRetry, requestTaskRetry } from "../services/task-retry.js";

let db: ReturnType<typeof createDb>;
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
beforeAll(async () => {
  pg = await startEmbeddedPostgresTestDatabase("waiting-retry-");
  db = createDb(pg.connectionString);
  await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
  closeProcessRunAdmission(); // No provider launches: inspect the exact admitted work.
}, 120000);
afterAll(async () => {
  resetProcessRunAdmissionForTests();
  await db?.$client.end();
  await pg?.cleanup();
});

async function seed(chat: boolean, providerWorkStarted = false) {
  const companyId = randomUUID(), userId = randomUUID(), issueId = randomUUID(), agentId = randomUUID();
  const sourceRunId = randomUUID(), original = randomUUID(), old = randomUUID(), session = randomUUID();
  const task = { companyId, issueId }, scope = { ...task, agentId };
  const past = new Date(Date.now() - 60_000);
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: userId + "@example.test", createdAt: past, updatedAt: past });
  await db.insert(companies).values({ id: companyId, name: "Gardens", issuePrefix: "G" + companyId.slice(0, 6),
    defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
    status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ companyId, id: agentId, name: "Assistant", adapterType: "paperclip_runner",
    adapterConfig: { provider: "pi_rpc" }, status: "idle", lifecycleState: "ready",
    runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } });
  await db.insert(issues).values({ companyId, id: issueId, assigneeAgentId: agentId, title: "Orchard", status: "in_progress",
    createdByUserId: userId, responsibleUserId: userId,
    ...(chat ? { scope: "chat" as const, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active" as const, visibility: "private", privacyRootIssueId: issueId } : {}) });
  await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner",
    taskKey: issueId, sessionDisplayId: session });

  // An earlier turn asked about the tree. Its card is independent of the failed fence question.
  await db.insert(heartbeatRuns).values({ ...scope, id: old, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
    createdAt: past, startedAt: past, finishedAt: past, responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
  const askCard = () => issueThreadInteractionService(db).create({ id: issueId, companyId }, {
    kind: "ask_user_questions", sourceRunId: old, continuationPolicy: "wake_assignee",
    payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", required: true,
      options: [{ id: "pine", label: "Pine" }, { id: "cedar", label: "Cedar" }] }] },
  }, { agentId, runId: old });
  await db.insert(issueComments).values({ ...task, id: original, authorType: "user", authorUserId: userId,
    body: "How tall should the fence be?", createdAt: new Date(+past + 1000) });
  const failureCode = providerWorkStarted ? "provider_error" : "setup_failed";
  await db.insert(heartbeatRuns).values({
    ...scope, id: sourceRunId, status: "failed", runtimeMode: "native", nativeIssueId: issueId,
    invocationSource: "on_demand", responsibleUserId: userId, createdAt: new Date(+past + 2000),
    startedAt: new Date(+past + 3000), finishedAt: new Date(+past + 4000),
    contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
      wakeCommentId: original, wakeCommentIds: [original], ...(chat ? { conversationSessionGeneration: 0 } : {}) },
    errorCode: failureCode, executionStage: providerWorkStarted ? "executing" : "preparing", nativePhase: "terminal_failure",
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted } },
  });
  await db.insert(nativeRunFinalizations).values({ ...task, runId: sourceRunId, phase: "terminal_failure", failureCode });

  const app = express();
  app.use(express.json(), (req, _res, next) => {
    req.actor = {
      type: "board",
      source: "session",
      userId,
      companyIds: [companyId],
      isInstanceAdmin: false,
      memberships: [{ companyId, membershipRole: "owner", status: "active" }],
    };
    next();
  });
  app.use(
    "/api",
    issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))),
    agentRoutes(db, {}),
    errorHandler,
  );
  const api = request(app),
    url = "/api/issues/" + issueId;
  const status = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
  const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
  const live = () =>
    db
      .select()
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, ["queued", "running"])));
  const detail = async () => (await api.get(url).expect(200)).body.interruption;
  const retry = async (observedRunId: string = sourceRunId, idempotencyKey: string = randomUUID()) => {
    const r = await api.post(url + "/retry").send({ observedRunId, idempotencyKey });
    expect([200, 202], JSON.stringify(r.body)).toContain(r.status);
    if (r.body.accepted && observedRunId === sourceRunId) expect(r.status).toBe(202);
    return r.body;
  };
  const heartbeat = heartbeatService(db);
  async function answer(id: string) {
    const r = await api
      .post(url + "/interactions/" + id + "/respond")
      .send({ answers: [{ questionId: "tree", optionIds: ["pine"] }] });
    expect(r.status, JSON.stringify(r.body)).toBe(200);
  }
  const claim = async (id: string) => {
    const coordinator = createDeliveryWorkCoordinator({
      owner: db,
      canRun: () => true,
      onError: (e) => {
        throw e;
      },
    });
    const starts = createRunStartHandover({ db, coordinator, canDispatch: () => true, crossProcessWork: true });
    registerRunStartHandover(starts);
    let claimed: string | undefined;
    const worker = heartbeatService(db, {
      beforeRunAttempt: async (runId) => {
        claimed = runId;
        throw new Error("Test provider boundary after claim");
      },
    });
    try {
      await starts.ready;
      await starts.begin();
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
      expect(claimed).toBe(id);
      expect((await status()).executionRunId).toBe(id);
      expect((await live())[0]?.status).toBe("running");
    } finally {
      closeProcessRunAdmission();
      await starts.stop();
      registerRunStartHandover(null);
      await coordinator.stop();
    }
  };
  const cancel = async () => api.patch(url).send({ status: "cancelled" }).expect(200);
  const stop = (id: string) =>
    api
      .post("/api/heartbeat-runs/" + id + "/cancel")
      .send({})
      .expect(200);
  const recover = () =>
    heartbeat.resumeDeferredExecutionReceipts({
      companyId,
      onError: (e) => {
        throw e;
      },
    });
  const comment = async (id: string = randomUUID()) => {
    if (id !== original) await db.insert(issueComments).values({ ...task, id, authorType: "user", authorUserId: userId, body: "Which tree did we choose?" });
    await heartbeat.wakeup(agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
      requestedByActorId: userId, payload: { issueId, mutation: "comment", commentId: id },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: id, wakeReason: "issue_commented", source: "issue.comment" }
    });
    return id;
  };
  return { ...scope, userId, sourceRunId, original, askCard, status, wakes, live, detail, retry, recover,
    answer, chat, claim, cancel, stop, comment, session };
}

type Fixture = Awaited<ReturnType<typeof seed>>;
async function finish(f: Fixture, runId: string, answered?: string, sameWake = false) {
  const { companyId, issueId, agentId } = f;
  const task = { companyId, issueId }, contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
  const summary = sameWake || answered === f.original ? "Make the fence six feet high."
    : answered ? "The fence costs ten dollars." : "I recorded the tree choice.";
  const replyId = randomUUID();
  const prior = await f.status();
  expect(prior.executionRunId).toBe(runId);
  await db.insert(completionContracts).values({
    ...task, id: contractId, revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test",
    risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
    contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test",
  });
  const [run] = await db.update(heartbeatRuns).set({
    status: "succeeded", runtimeMode: "native", nativeIssueId: issueId, completionContractId: contractId,
    startedAt: new Date(), finishedAt: new Date(), nativePhase: "assessing",
    ...(answered ? { resultJson: { continuousReplies: { final: { commentId: replyId, questionCommentIds: [answered] } } } } : {}),
  }).where(eq(heartbeatRuns.id, runId)).returning();
  await db.insert(nativeRunResults).values({ ...task, id: resultId, runId, completionContractId: contractId,
    serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { result: { summary, reportedWorkDisposition: "done" } },
    canonicalSha256: resultId });
  await db.insert(workAssessments).values({ ...task, id: assessmentId, runId, contractId, resultId, triggerKind: "turn_finished",
    triggerActorCompanyId: companyId, priorIssueStatus: prior.status, priorStatusVersion: prior.statusVersion,
    policyVersion: "test", assessmentJson: {}, inputDigest: assessmentId });
  await db.insert(nativeRunFinalizations).values({ ...task, runId, phase: "assessing", resultId, assessmentId })
    .onConflictDoUpdate({ target: nativeRunFinalizations.runId, set: { phase: "assessing", resultId, assessmentId } });
  await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
    .where(and(eq(agentWakeupRequests.runId, runId), eq(agentWakeupRequests.status, "claimed")));

  const decision = arbitrateNativeStatus({
    agentId, priorIssueStatus: "in_progress", terminalState: "succeeded", workspaceFinalizeStatus: "succeeded",
    hasUnresolvedIssueBlockers: false,
    assessment: {
      objectiveClaimSatisfied: true, objectiveSatisfied: true, allCriteriaSatisfied: true, verificationPassed: true,
      hasFailedVerification: false, hasBlockingRemainingWork: false, reportedDisposition: "done", summary,
      contractRevisionMatches: true, criterionAssessments: [], verificationAssessments: [], verificationCaveats: [],
      acceptedEvidenceRefs: [], missingRequirements: [], rejectedEvidence: [], unverifiableEvidence: [],
      blocker: null, continuation: null, attentionRequests: [], ignoredAttentionRequests: [],
    },
  });
  expect(decision.statusAction).toBe("done");
  await commitNativeStatusDecision({
    db,
    ...task,
    runId,
    assessmentId,
    priorStatus: prior.status,
    priorStatusVersion: prior.statusVersion,
    priorDecisionId: null,
    decision,
  });
  await db
    .insert(issueComments)
    .values({ ...task, id: replyId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: summary });
  if (f.chat) await settleConversationTurn(db, run!);
  if (!f.chat) expect((await f.status()).status).toBe("done");
  const prep = createHeartbeatRunPreparation(db),
    state = createHeartbeatRunState(db);
  const release = createReleaseIssueExecution({
    issueLock: createPostgresWakeQueueAdapter(db, {
      getRoutineEnv: (i, reader) => prep.getRoutineEnvForExecutionIssue(i.companyId, i.issue, reader),
      resolveResponsibleUserId: (i, reader) =>
        prep.resolveResponsibleUserIdForRunSeed({
          ...i, issueContext: i.issue, reader, source: i.source as WakeupOptions["source"],
          triggerDetail: i.triggerDetail as WakeupOptions["triggerDetail"],
          routineEnvContext: i.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        }),
      resolveSessionBeforeForWakeup: async (i, reader) => {
        const [a] = await reader
          .select()
          .from(agents)
          .where(and(eq(agents.companyId, i.companyId), eq(agents.id, i.agentId)));
        return state.resolveSessionBeforeForWakeup(a!, i.taskKey, reader);
      },
    }),
    recovery: {
      escalateStrandedAssignedIssue: async () => {
        throw Error("unexpected stranded task");
      },
      escalateStrandedRecoveryIssueInPlace: async () => {
        throw Error("unexpected stranded recovery");
      },
    },
  });
  await release({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
  await f.recover();
}

async function park(f: Fixture) {
  expect(await f.detail()).toMatchObject({ canRetry: true, observedRunId: f.sourceRunId });
  startTaskDrain({ ttlMs: 600000 });
  try {
    const key = randomUUID();
    const receipt = await f.retry(f.sourceRunId, key);
    expect(receipt.accepted).toBe(true);
    expect((await f.retry(f.sourceRunId, key)).requestId).toBe(receipt.requestId);
    expect((await f.wakes()).find((w) => w.id === receipt.requestId)).toMatchObject({
      status: "deferred_issue_execution",
      runId: null,
    });
    return receipt.requestId as string;
  } finally {
    stopTaskDrain();
  }
}

async function cardTurn(f: Fixture, id: string, beforeClaim?: (ownerId: string) => Promise<void>) {
  await f.answer(id);
  const [owner] = await f.live();
  expect(owner?.contextSnapshot?.interactionId).toBe(id);
  if (beforeClaim) {
    expect(owner?.status).toBe("queued");
    expect((await f.status()).executionRunId).toBeNull();
    await beforeClaim(owner!.id);
  }
  await f.claim(owner!.id);
  expect(JSON.stringify((await f.live())[0]?.contextSnapshot)).not.toContain(f.original);
  return owner!.id;
}

async function expectOneRetry(f: Fixture, requestId: string) {
  const live = await f.live();
  expect(live, "one run must still ask the separate, unanswered question").toHaveLength(1);
  const retry = live[0]!;
  expect(retry).toMatchObject({
    wakeupRequestId: requestId,
    responsibleUserId: f.userId,
    sessionIdBefore: f.session,
    contextSnapshot: {
      issueId: f.issueId,
      wakeReason: "task_retry",
      wakeCommentIds: [f.original],
      wakeCommentId: f.original,
    },
  });
  expect(retry.contextSnapshot?.forceFreshSession).not.toBe(true);
  expect((await f.status()).status).not.toBe("done");
  if (f.chat) expect(retry.contextSnapshot?.conversationSessionGeneration).toBe(0);
  await f.claim(retry.id);
  expect((await f.live())[0]?.contextSnapshot?.wakeCommentIds).toEqual([f.original]);
  await f.recover();
  expect((await f.live()).map((run) => run.id)).toEqual([retry.id]);
}

for (const chat of [false, true]) {
  const where = chat ? "chat" : "task";
  it(where + " / keeps an accepted Retry behind a separate card answer", async () => {
    const f = await seed(chat);
    const card = await f.askCard();
    const requestId = await park(f);
    await finish(f, await cardTurn(f, card.id));
    await expectOneRetry(f, requestId);
  });
  it(where + " / does not repeat the question if the closing reply answered it", async () => {
    const f = await seed(chat);
    const card = await f.askCard();
    await park(f);
    await finish(f, await cardTurn(f, card.id), f.original);
    expect(await f.live()).toHaveLength(0);
    if (!chat) expect((await f.status()).status).toBe("done");
  });
  it.each([false, true])(where + " / recovery before claim keeps the first Retry (provider started: %s)", async (started) => {
    const f = await seed(chat, started);
    const card = await f.askCard();
    const requestId = await park(f);
    const owner = await cardTurn(f, card.id, async () => { await f.recover(); });
    await finish(f, owner);
    await expectOneRetry(f, requestId);
  });

  it.each(["queued", "running"])(where + " / clicking Retry on the %s reply does not spend the first click", async (when) => {
    const f = await seed(chat);
    const card = await f.askCard();
    const first = await park(f);
    const join = async (owner: string) => {
      const second = await f.retry(owner);
      expect(second.accepted).toBe(true);
      expect(second.requestId).not.toBe(first);
      expect((await f.wakes()).find(w => w.id === second.requestId)).toMatchObject({ status: "coalesced", runId: owner });
    };
    const owner = await cardTurn(f, card.id, when === "queued" ? join : undefined);
    if (when === "running") await join(owner);
    await finish(f, owner);
    await expectOneRetry(f, first);
  });

  it(where + " / recovery and another click still leave an answered question settled", async () => {
    const f = await seed(chat);
    const card = await f.askCard();
    const first = await park(f);
    const owner = await cardTurn(f, card.id, async () => { await f.recover(); });
    expect((await f.retry(owner)).accepted).toBe(true);
    expect((await f.wakes()).find(w => w.id === first)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await finish(f, owner, f.original);
    expect(await f.live()).toHaveLength(0);
    expect((await f.wakes()).find(w => w.id === first)?.status).not.toBe("deferred_issue_execution");
  });

  it(where + " / leaves the waiting question to release when receipt recovery races the running reply", async () => {
    const f = await seed(chat);
    const card = await f.askCard();
    const requestId = await park(f);
    const owner = await cardTurn(f, card.id);
    await f.recover();
    await finish(f, owner);
    await expectOneRetry(f, requestId);
  });
  it(where + " / retries only the unanswered part of a multi-message opening", async () => {
    const f = await seed(chat);
    const answered = randomUUID();
    await db.insert(issueComments).values({
      id: answered, companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: "What will the fence cost?", createdAt: new Date(Date.now() - 61000),
    });
    await db.update(heartbeatRuns).set({ contextSnapshot: {
      issueId: f.issueId, wakeCommentId: f.original, wakeCommentIds: [answered, f.original],
      ...(chat ? { conversationSessionGeneration: 0 } : {}),
    }}).where(eq(heartbeatRuns.id, f.sourceRunId));
    const card = await f.askCard();
    const requestId = await park(f);
    await finish(f, await cardTurn(f, card.id), answered);
    await expectOneRetry(f, requestId);
  });
  it(where + " / refuses the stale click and joins a click on the active reply", async () => {
    const f = await seed(chat);
    const owner = await cardTurn(f, (await f.askCard()).id);
    expect(await f.retry()).toMatchObject({ accepted: false, stale: true, requestId: null });
    const active = await f.retry(owner);
    expect((await f.wakes()).find((w) => w.id === active.requestId)).toMatchObject({ status: "coalesced", runId: owner });
    await finish(f, owner);
    expect(await f.live()).toHaveLength(0);
  });
}

it.each([false, true])("keeps the Retry behind a different message (chat: %s)", async (chat) => {
  const f = await seed(chat);
  const requestId = await park(f);
  const other = await f.comment();
  const [owner] = await f.live();
  expect(owner?.contextSnapshot?.wakeCommentId).toBe(other);
  await f.claim(owner!.id);
  await finish(f, owner!.id);
  await expectOneRetry(f, requestId);
});

it("does not reopen after a successful reply to the same input without a separate answer list", async () => {
  const f = await seed(false);
  await park(f);
  await f.comment(f.original);
  const [owner] = await f.live();
  expect(owner?.contextSnapshot?.wakeCommentId).toBe(f.original);
  await f.claim(owner!.id);
  await finish(f, owner!.id, undefined, true);
  expect(await f.live()).toHaveLength(0);
  expect((await f.status()).status).toBe("done");
});

it("keeps a Retry requested for the person by their comment", async () => {
  const f = await seed(false);
  const card = await f.askCard();
  startTaskDrain({ ttlMs: 600000 });
  let requestId;
  try {
    const receipt = await requestPersonCommentRetry({
      db,
      ...f,
      commentId: f.original,
      holdRunId: f.sourceRunId,
      resume: heartbeatService(db).resumeTaskRetry,
    });
    if (!receipt.requested) throw new Error(receipt.reason);
    requestId = receipt.requestId;
  } finally {
    stopTaskDrain();
  }
  await finish(f, await cardTurn(f, card.id));
  await expectOneRetry(f, requestId);
});

it.each(["restart_recovery", "provider_limit_reset"] as const)("does not reopen for %s", async (initiatedBy) => {
  const f = await seed(false);
  const card = await f.askCard();
  const receipt = await requestTaskRetry({
    db,
    ...f,
    actorId: f.userId,
    idempotencyKey: randomUUID(),
    observedRunId: f.sourceRunId,
    initiatedBy,
  });
  expect(receipt.accepted).toBe(true);
  await finish(f, await cardTurn(f, card.id));
  expect(await f.live()).toHaveLength(0);
  expect((await f.status()).status).toBe("done");
});

it("does not discard a person's click that joined a waiting automatic retry", async () => {
  const f = await seed(false);
  const card = await f.askCard();
  const automatic = await requestTaskRetry({ db, ...f, actorId: f.userId, idempotencyKey: randomUUID(),
    observedRunId: f.sourceRunId, initiatedBy: "restart_recovery" });
  expect(automatic.accepted).toBe(true);
  startTaskDrain({ ttlMs: 600000 });
  try {
    expect(await f.retry()).toMatchObject({ accepted: true, requestId: automatic.requestId });
  } finally {
    stopTaskDrain();
  }
  await finish(f, await cardTurn(f, card.id));
  await expectOneRetry(f, automatic.requestId!);
});

it("leaves a withdrawn question out of the next turn", async () => {
  const f = await seed(true);
  const card = await f.askCard();
  await park(f);
  const owner = await cardTurn(f, card.id);
  await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, f.original));
  await finish(f, owner);
  expect(await f.live()).toHaveLength(0);
});

it("does not restart on cancellation after acceptance", async () => {
  const f = await seed(false);
  await park(f);
  await f.cancel();
  await f.recover();
  expect(await f.live()).toHaveLength(0);
  expect((await f.status()).status).toBe("cancelled");
  expect((await f.detail()).canRetry).toBe(false);
});

it("respects Stop on the intervening turn", async () => {
  const f = await seed(false);
  const card = await f.askCard();
  await park(f);
  await f.answer(card.id);
  const [owner] = await f.live();
  await f.stop(owner!.id);
  await f.recover();
  expect(await f.live()).toHaveLength(0);
});

it.each([false, true])("does not start without the requester's current access (chat: %s)", async (chat) => {
  const f = await seed(chat);
  const card = await f.askCard();
  await park(f);
  const owner = await cardTurn(f, card.id);
  await db.delete(companyMemberships).where(eq(companyMemberships.companyId, f.companyId));
  await finish(f, owner);
  expect(await f.live()).toHaveLength(0);
  if (!chat) expect((await f.status()).status).toBe("done");
});
