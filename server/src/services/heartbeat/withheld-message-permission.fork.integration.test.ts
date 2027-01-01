// Fork: a person's message may go on after a run that ended badly. That permission names the run made for the message. When
// that run is withheld before it starts, the saved message makes another one, and the permission has to go with the message.
// Real PostgreSQL, wake admission, execution gate and dispatch; only the provider behind the adapter is a stand-in.
import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, notInArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions,
  issues } from "@paperclipai/db";
import type { AdapterExecutionContext } from "@paperclipai/adapter-utils";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { requestTaskRetry } from "../task-retry.js";

/** No Linux process has this number: they end at 4194304. */
const GONE_PID = 4_194_305;
const provider = vi.hoisted(() => ({ asked: [] as string[], finish: async (_issueId: string) => {} }));
vi.mock("../../adapters/index.ts", async importOriginal => ({
  ...await importOriginal<typeof import("../../adapters/index.ts")>(),
  getServerAdapter: () => ({ supportsLocalAgentJwt: false, execute: async (input: AdapterExecutionContext) => {
    provider.asked.push(input.runId);
    await provider.finish(String(input.context.issueId));
    return { exitCode: 0, signal: null, timedOut: false, errorMessage: null, summary: "Answered.", provider: "test", model: "test" };
  } }),
}));

describe("the permission of a message whose run was withheld before it started", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("withheld-message-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    provider.finish = async issueId => { await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, issueId)); };
  }, 60_000);
  afterEach(() => { vi.unstubAllEnvs(); });
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A task whose last run was ended before its Runner started, by the person's Stop or by the server itself. */
  async function endedRun(by: "a person's Stop" | "the server") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), userId = randomUUID();
    provider.asked.length = 0;
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Books", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 6)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "codex_local",
      adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the ledger", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const endedAt = new Date(Date.now() - 120_000), person = by === "a person's Stop";
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue", status: "cancelled",
      runtimeMode: "native", runtimeModeResolvedAt: endedAt, finishedAt: endedAt, createdAt: new Date(endedAt.getTime() - 1_000), errorCode: "cancelled",
      responsibleUserId: userId, processPid: GONE_PID, contextSnapshot: { issueId }, resultJson: {
        cancellation: { recordedAt: endedAt.toISOString(), reason: person ? "Cancelled by a user" : "A newer change replaced this run",
          initiator: person ? { type: "user", id: userId } : { type: "system", id: null }, source: person ? "operator" : "control_plane", expected: true } } });
    const hold = (values: Partial<typeof issueRecoveryActions.$inferInsert>) => db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "execution_reconciliation", cause: "native_continuation_requires_reconciliation", ownerType: "system", nextAction: "Verify the previous run",
      fingerprint: randomUUID(), evidence: { runId }, status: "active", ...values }).returning().then(rows => rows[0]!);
    await hold({});
    // The agent is at work on another task, so the run made for the message waits its turn.
    const others: string[] = [];
    const occupy = async () => { others.push((await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date(),
      contextSnapshot: {} }).returning())[0]!.id); };
    await occupy();
    const task = {
      companyId, agentId, issueId, userId, occupy,
      runs: () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), notInArray(heartbeatRuns.id, [runId, ...others])))
        .orderBy(asc(heartbeatRuns.createdAt)),
      /** The runs the person's permission names. */
      permitted: async () => (await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
        .where(eq(issueRecoveryActions.sourceIssueId, issueId))).flatMap(({ evidence }) =>
        evidence.explicitUserContinuation ? [(evidence.explicitUserContinuation as { runId: string }).runId] : []),
      async say(body: string, reason = "issue_commented") {
        const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body }).returning();
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason,
          requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: reason } });
        return comment!;
      },
      async retry(observedRunId: string = runId) {
        await requestTaskRetry({ db, companyId, issueId, observedRunId, idempotencyKey: randomUUID(), actorId: userId, actorSource: "session" });
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      },
      /** The folder of the ended run is only now found unsaved: the run made for the message is withheld. */
      async withhold() {
        const [made] = (await task.runs()).slice(-1);
        expect(made).toMatchObject({ status: "queued" });
        const folder = await hold({ status: "resolved", outcome: "blocked", resolvedAt: new Date(), fingerprint: `native-workspace:${runId}`,
          evidence: { runId, automaticRecovery: { replay: "blocked" } } });
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(inArray(heartbeatRuns.id, others));
        await heartbeat.resumeQueuedRuns();
        const refused = (await task.runs()).find(run => run.id === made!.id)!;
        expect(refused).toMatchObject({ status: "cancelled", errorCode: "execution_reconciliation_required" });
        return { refused, saved: () => db.update(issueRecoveryActions).set({ outcome: "restored", evidence: { runId } }).where(eq(issueRecoveryActions.id, folder.id)) };
      },
      async goOn() {
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
        return (await task.runs()).at(-1)!;
      },
    };
    return task;
  }

  const cases = [false, true].flatMap(crossProcess => (["the server", "a person's Stop"] as const).map(by => ({ by, crossProcess })));

  it.each(cases)("goes with the message to its next run after $by (cross-process work: $crossProcess)", async ({ by, crossProcess }) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(crossProcess));
    const t = await endedRun(by);
    await t.say("Only April, please.");
    expect(await t.permitted()).toEqual([(await t.runs())[0]!.id]);
    const { refused, saved } = await t.withhold();
    await saved();
    const next = await t.goOn();
    expect(next.id).not.toBe(refused.id);
    expect(next.status, next.error ?? "").toBe("succeeded");
    expect(provider.asked).toEqual([next.id]);
    expect(await t.permitted()).toEqual([next.id]);
  }, 60_000);

  // Such a message has a receipt beside its request, bound to the run as well. The rows are written here as that admission leaves them.
  it.each(cases)("goes with a message sent out of the queue after $by (cross-process work: $crossProcess)", async ({ by, crossProcess }) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(crossProcess));
    const t = await endedRun(by);
    const comment = await t.say("Only April, please.");
    const { refused, saved } = await t.withhold();
    const [permission] = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId)))
      .filter(({ evidence }) => evidence.explicitUserContinuation);
    const queuedCommentInterruptId = randomUUID(), named = { ...permission!.evidence.explicitUserContinuation as object, queuedCommentInterruptId };
    await db.update(issueRecoveryActions).set({ evidence: { ...permission!.evidence, explicitUserContinuation: named } }).where(eq(issueRecoveryActions.id, permission!.id));
    await db.insert(agentWakeupRequests).values({ id: queuedCommentInterruptId, companyId: t.companyId, agentId: t.agentId, source: "automation",
      status: "coalesced", runId: refused.id, requestedByActorType: "user", requestedByActorId: t.userId, payload: { issueId: t.issueId, commentId: comment.id,
        queuedCommentInterrupt: { actorId: t.userId, requestedAt: new Date().toISOString(), continuation: named },
        _paperclipWakeContext: { issueId: t.issueId, wakeCommentId: comment.id, wakeCommentIds: [comment.id] } } });
    await db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{_paperclipWakeContext,explicitUserContinuation,queuedCommentInterruptId}',
      ${JSON.stringify(queuedCommentInterruptId)}::jsonb)` }).where(eq(agentWakeupRequests.id, refused.wakeupRequestId!));
    await saved();
    const next = await t.goOn();
    expect(next.status, next.error ?? "").toBe("succeeded");
    expect(provider.asked).toEqual([next.id]);
    expect(await t.permitted()).toEqual([next.id]);
  }, 60_000);

  // A Retry that is withheld is refused, as before: the person sees that, and presses again.
  it.each(cases)("is not in the way of the person's own Retry after $by (cross-process work: $crossProcess)", async ({ by, crossProcess }) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(crossProcess));
    const t = await endedRun(by);
    await t.retry();
    const { refused, saved } = await t.withhold();
    await saved();
    expect((await t.goOn()).id).toBe(refused.id);
    await t.retry(refused.id);
    const next = await t.goOn();
    expect(next.status, next.error ?? "").toBe("succeeded");
    expect(provider.asked).toEqual([next.id]);
  }, 60_000);

  it("goes with a message that reopened the task to its next run", async () => {
    const t = await endedRun("the server");
    await t.say("Only April, please.", "issue_reopened_via_comment");
    await (await t.withhold()).saved();
    const next = await t.goOn();
    expect(next.status, next.error ?? "").toBe("succeeded");
    expect(provider.asked).toEqual([next.id]);
    expect(await t.permitted()).toEqual([next.id]);
  }, 60_000);

  it("goes with the message when the end of another run of the task takes it out of the queue", async () => {
    const t = await endedRun("the server");
    await t.say("Only April, please.");
    const { refused, saved } = await t.withhold();
    const [between] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, scopeKind: "issue", status: "queued",
      contextSnapshot: { issueId: t.issueId, wakeReason: "manual" } }).returning();
    await saved();
    await heartbeat.cancelRun(between!.id, "A newer change replaced this run");
    const made = (await t.runs()).at(-1)!;
    expect(made).toMatchObject({ wakeupRequestId: refused.wakeupRequestId });
    expect(await t.permitted()).toEqual([made.id]);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).at(-1)).toMatchObject({ id: made.id, status: "succeeded" });
    expect(provider.asked).toEqual([made.id]);
  }, 60_000);

  // The server that ended the first run is gone. All it leaves is in the database: the saved message, and the permission with the run that is over.
  // Two servers work on one database only with cross-process work.
  it.each([[1, false], [1, true], [2, true]])("is found by the next server and used once (servers at work: %s, cross-process work: %s)", async (servers, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(crossProcess));
    const t = await endedRun("the server");
    await t.say("Only April, please.");
    const { refused, saved } = await t.withhold();
    expect(await t.permitted()).toEqual([refused.id]);
    const others = Array.from({ length: servers }, () => createDb(database.connectionString));
    try {
      const next = others.map(own => heartbeatService(own));
      await saved();
      for (let pass = 0; pass < 2; pass++) await Promise.all(next.map(server => server.resumeDeferredExecutionReceipts({ companyId: t.companyId })));
      await Promise.all(next.map(server => server.drainActiveRunExecutions()));
    } finally { for (const own of others) await own.$client.end({ timeout: 5 }); }
    const made = (await t.runs()).filter(run => run.id !== refused.id);
    expect(made, "one run, whichever server made it").toHaveLength(1);
    expect(await t.permitted()).toEqual([made[0]!.id]);
    expect(await t.goOn()).toMatchObject({ id: made[0]!.id, status: "succeeded" });
    expect(provider.asked).toEqual([made[0]!.id]);
    expect(await t.permitted()).toEqual([made[0]!.id]);
  }, 60_000);

  it("moves on again when the second run is withheld as well", async () => {
    const t = await endedRun("the server");
    await t.say("Only April, please.");
    await (await t.withhold()).saved();
    await t.occupy();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await (await t.withhold()).saved();
    const next = await t.goOn();
    expect(await t.runs()).toHaveLength(3);
    expect(next.status, next.error ?? "").toBe("succeeded");
    expect(await t.permitted()).toEqual([next.id]);
  }, 60_000);

  it.each(["had begun its work", "was made for another request"])("stays where it is when the run it names %s", async how => {
    const t = await endedRun("the server");
    await t.say("Only April, please.");
    const { refused, saved } = await t.withhold();
    if (how === "had begun its work") await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: refused.id, seq: 900,
      eventType: "turn.started", stream: "system", level: "info", message: "The provider took the turn up" });
    else await db.update(heartbeatRuns).set({ wakeupRequestId: (await db.insert(agentWakeupRequests).values({ companyId: t.companyId,
      agentId: t.agentId, source: "automation", status: "skipped", payload: {} }).returning())[0]!.id }).where(eq(heartbeatRuns.id, refused.id));
    await saved();
    expect(await t.goOn()).toMatchObject({ status: "failed", error: "continuation_user_authorization_missing" });
    expect(provider.asked).toEqual([]);
    expect(await t.permitted()).toEqual([refused.id]);
  }, 60_000);
});
