import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, completionContracts, createDb, type Db,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { steerCommittedQueuedComment } from "../../modules/wake-queue/adapters/automatic-comment-steering.js";
import { createPostgresIssueWakeAdmission } from "../../modules/wake-queue/adapters/postgres.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { assertCurrentWakeCommentsRead, readCurrentWakeComments, resolveCurrentWakeCommentsBinding } from "./current-wake-comments.js";
import { nativePostResultFailureEventCodes } from "./native-post-result-failure.js";

// A steer admitted during a turn can reach the run lock after the turn has ended. The late
// refusal must leave the message queued without aborting the successful run's terminal check.
describe("current wake lock order", () => {
  let db: Db;
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  const previous = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(async () => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    pg = await startEmbeddedPostgresTestDatabase("current-wake-lock-");
    db = createDb(pg.connectionString, { maxConnections: 8 });
  });
  afterAll(async () => {
    if (previous === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previous;
    await db?.$client.end();
    await pg?.cleanup();
  });

  async function fixture(external = false) {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const completionContractId = randomUUID(), resultId = randomUUID(), commentId = randomUUID();
    const scope = { companyId, issueId, agentId }, binding = { ...scope, runId };
    const start = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Wake", issuePrefix: `W${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ companyId, id: agentId, name: "Responder", adapterType: "paperclip_runner", status: "running" });
    await db.insert(issues).values({ companyId, id: issueId, assigneeAgentId: agentId, title: "Reply", status: "in_progress" });
    await db.insert(completionContracts).values({ companyId, issueId, id: completionContractId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Reply", criteria: [{ id: "reply", requirement: "Answer" }] },
      canonicalSha256: "contract", createdByActorType: "system", createdByActorId: "test" });
    const context = { issueId, taskId: issueId, paperclipWake: { externalChatProvider: external ? "slack" : null,
      checkedOutByHarness: true, fallbackFetchNeeded: true, commentIds: [commentId], latestCommentId: commentId,
      commentWindow: { requestedCount: 1 } } };
    await db.insert(heartbeatRuns).values({ id: runId, ...scope, nativeIssueId: issueId, runtimeMode: "native",
      nativeSessionId: randomUUID(), completionContractId, completionContractSha256: "contract", status: "running",
      startedAt: start, createdAt: start, contextSnapshot: context, runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "executing", controllerBootId: currentControllerBootId(),
      controllerGeneration: 1, leaseOwner: "owner", leaseExpiresAt: new Date(Date.now() + 60_000) });
    const event = { companyId, runId, agentId, payload: { prpEvent: { turnId: "one" } } };
    await db.insert(heartbeatRunEvents).values({ ...event, seq: 1, eventType: "turn.started" });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "local-board",
      body: "One instruction", createdAt: new Date(start.getTime() + (external ? -1000 : 1000)) });
    async function accept(tx: Pick<Db, "insert" | "update">) {
      await tx.insert(heartbeatRunEvents).values({ ...event, seq: 2, eventType: "turn.completed" });
      await tx.insert(nativeRunResults).values({ id: resultId, runId, companyId, issueId, completionContractId,
        serverFingerprint: "accepted", schemaStatus: "accepted", resultJson: {}, canonicalSha256: "accepted" });
      await tx.update(nativeRunFinalizations).set({ phase: "workspace_finalizing", resultId }).where(eq(nativeRunFinalizations.runId, runId));
    }
    return { scope, binding, runId, resultId, commentId, context, accept };
  }

  // Synchronize on actual row-lock waits in this private database, not on scheduler timing.
  async function blockedBy(holder: number, relation?: string) {
    const deadline = Date.now() + 5000;
    do {
      const [row] = await db.execute<{ pid: number }>(sql`select pid from pg_stat_activity where datname=current_database()
        and wait_event_type='Lock' and ${holder}=any(pg_blocking_pids(pid)) and query like ${relation ? `%"${relation}"%` : "%"}`);
      if (row) return row.pid;
    } while (Date.now() < deadline);
    throw new Error(`did not observe ${relation ?? "wake reader"} contention`);
  }
  const capture = (work: Promise<unknown>) => work.then(() => null, (error: unknown) => error);

  it.each([false, true])("keeps the accepted result and the queued input when a steer arrives late (overlap=%s)", async overlap => {
    const { scope, binding, runId, resultId, commentId, accept } = await fixture();
    const { companyId, issueId, agentId } = scope;
    const queueId = randomUUID();
    await db.insert(agentWakeupRequests).values({ id: queueId, companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "local-board",
      payload: { issueId, commentId, _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented", wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
    const finish = () => capture(assertCurrentWakeCommentsRead(db, binding, null));
    let steer!: Promise<unknown>, fence: Promise<unknown> | undefined;
    let writer = 0, reader = 0;
    await db.transaction(async gate => {
      const [g] = await gate.execute<{ pid: number }>(sql`select pg_backend_pid() pid`);
      await db.transaction(async end => {
        const [e] = await end.execute<{ pid: number }>(sql`select pg_backend_pid() pid`);
        await end.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
        steer = capture(steerCommittedQueuedComment(db, scope));
        writer = await blockedBy(e!.pid, "native_run_finalizations");
        // Gate only the owner's second read of the wake, not the earlier admission check.
        await gate.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queueId)).for("update");
        await accept(end);
      });
      expect(await blockedBy(g!.pid, "agent_wakeup_requests")).toBe(writer);
      if (overlap) {
        fence = finish();
        reader = await blockedBy(writer);
      }
    });
    // On the bad order the second edge closes the cycle. On the good order the steer
    // takes the run immediately, sees turn.completed and leaves the message alone.
    let cycle = false, settled = false;
    void steer.then(() => { settled = true; });
    while (overlap && !settled && !cycle) {
      const [edge] = await db.execute<{ cycle: boolean }>(sql`select ${reader}::int = any(pg_blocking_pids(${writer}::int)) as cycle`);
      cycle = edge!.cycle;
    }
    expect(await steer).toMatchObject({ code: "steering_temporarily_unavailable" });
    const error = await (fence ?? finish());
    const [saved] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(saved!.resultId).toBe(resultId);
    expect(issue!.executionRunId).toBe(runId);
    expect(wakes).toMatchObject([{ id: queueId, status: "deferred_issue_execution", runId: null,
      payload: { _paperclipWakeContext: { wakeCommentIds: [commentId] } } }]);
    expect({ cycle, failure: error ? nativePostResultFailureEventCodes(error) : null })
      .toEqual({ cycle: false, failure: null });
  });

  it.each(["terminal", "page"])("the %s reader allows issue FK checks but still excludes writers", async kind => {
    const { binding, accept } = await fixture(kind === "page");
    if (kind === "terminal") await db.transaction(accept);
    const issue = eq(issues.id, binding.issueId);
    const run = eq(heartbeatRuns.id, binding.runId);
    await db.transaction(async tx => {
      // Keep the real reader's locks past its savepoint; NOWAIT probes use a different connection.
      const reader = tx as unknown as Db;
      if (kind === "page") await readCurrentWakeComments(reader, (await resolveCurrentWakeCommentsBinding(reader, binding))!, {});
      else await assertCurrentWakeCommentsRead(reader, binding, null);
      await expect(db.select({ id: issues.id }).from(issues).where(issue).for("key share", { noWait: true }))
        .resolves.toEqual([{ id: binding.issueId }]);
      await db.insert(issueComments).values({ companyId: binding.companyId, issueId: binding.issueId,
        authorType: "user", authorUserId: "local-board", body: "Later input" });
      await expect(db.select({ id: issues.id }).from(issues).where(issue).for("no key update", { noWait: true }))
        .rejects.toMatchObject({ cause: { code: "55P03" } });
      await expect(db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(run).for("key share", { noWait: true }))
        .rejects.toMatchObject({ cause: { code: "55P03" } });
    });
  });

  it.each(["terminal", "page"])("serializes the %s reader with a wake coalescing into the active run", async kind => {
    const { scope, binding, runId, context, accept } = await fixture(kind === "page");
    const { companyId, issueId, agentId } = scope;
    if (kind === "terminal") await db.transaction(accept);
    const page = await resolveCurrentWakeCommentsBinding(db, binding);
    expect(Boolean(page)).toBe(kind === "page");
    let read!: Promise<unknown>;
    await createPostgresIssueWakeAdmission(db)({ companyId, issueId }, async (tx, { writer }) => {
      const [owner] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() pid`);
      read = capture(page ? readCurrentWakeComments(db, page, {}) : assertCurrentWakeCommentsRead(db, binding, null));
      await blockedBy(owner!.pid);
      const merged = await writer.coalesceIntoActiveExecutionRun({ companyId, agentId, activeExecutionRunId: runId,
        activeExecutionRunStatus: "running", source: "automation", triggerDetail: "system", payload: { issueId },
        mergedContextSnapshot: context, requestedByActorType: "system", requestedByActorId: null, idempotencyKey: null });
      expect(merged?.id).toBe(runId);
      return { kind: "durable", receipt: { runId } };
    });
    expect(await read).toBeNull();
    if (page) await assertCurrentWakeCommentsRead(db, binding, page);
  });
});
