// test-budget:allow-standalone-db: run real queue admission and native finalization against the same PostgreSQL locks.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, statusDecisions } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { heartbeatService } from "../heartbeat.js";
import { settleAgentMessageRun } from "../agent-message-finish.js";
import { issueService } from "../issues.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("unread requests at the finish boundary", () => {
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const split = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(async () => {
    // Admit actual runs without a dispatcher taking them away from the fixture.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    temp = await startEmbeddedPostgresTestDatabase("message-boundary-");
    db = createDb(temp.connectionString);
  }, 90_000);
  afterAll(async () => {
    if (split === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = split;
    await temp?.cleanup();
  });

  async function pair(creator = false) {
    const companyId = randomUUID(), userId = randomUUID(), other = randomUUID();
    const a = { agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() };
    const b = { agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() };
    await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", membershipRole: "owner", status: "active" });
    await db.insert(agents).values([a.agentId, b.agentId, other].map((id, i) => ({ id, companyId, name: `Reader ${i}`,
      adapterType: "paperclip_runner", status: "active", runtimeConfig: { heartbeat: { wakeOnDemand: true } } })));
    await db.insert(issues).values([a, b].map(t => ({ companyId, id: t.issueId, title: "Keep completed work", status: "in_progress",
      assigneeAgentId: t.agentId, createdByAgentId: creator && t === b ? a.agentId : other })));
    async function working(t: typeof a) {
      await db.insert(heartbeatRuns).values({ id: t.runId, companyId, agentId: t.agentId, nativeIssueId: t.issueId,
        runtimeMode: "native", status: "running", invocationSource: "assignment", startedAt: new Date(Date.now() - 300_000),
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
      await db.update(issues).set({ executionRunId: t.runId }).where(eq(issues.id, t.issueId));
    }
    await working(a);
    const svc = issueService(db), heartbeat = heartbeatService(db);
    const task = async () => (await db.select().from(issues).where(eq(issues.id, b.issueId)))[0]!;
    const ask = async () => {
      const comment = await svc.addComment(b.issueId, "Please check the revised figures.", a);
      const run = await heartbeat.wakeup(b.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "agent", requestedByActorId: a.agentId, payload: { issueId: b.issueId, commentId: comment.id, mutation: "comment" },
        contextSnapshot: { issueId: b.issueId, taskId: b.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: comment.id, wakeCommentId: comment.id } });
      return { comment, run };
    };
    // No dependency on a new export when collecting the red suite.
    const receipts = async () => {
      const [schema] = await db.execute(sql`select to_regclass('agent_messages') is not null as present`);
      if (!schema?.present) return [];
      return Array.from(await db.execute(sql`select comment_id, state, kind, reason, run_id, due_at from agent_messages where issue_id = ${b.issueId}`));
    };
    return { a, b, companyId, userId, other, working, ask, task, svc, receipts };
  }
  type Pair = Awaited<ReturnType<typeof pair>>;

  // Use the real accepted-result transaction. Move the recorded instant, not the
  // system clock or the queue lease, to model the time spent saving files.
  async function accept(f: Pair, runId: string, seconds = 0) {
    const { companyId, b: { issueId, agentId } } = f;
    const contractId = randomUUID(), runner = randomUUID(), digest = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "low",
      completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision,
        objective: "Keep completed work", criteria: [{ id: "objective", requirement: "Keep completed work" }] },
      canonicalSha256: digest, createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ nativeIssueId: issueId, nativeSessionId: runId, runtimeMode: "native",
      status: "running", runnerInstanceId: runner, completionContractId: contractId, completionContractSha256: digest,
      startedAt: new Date(Date.now() - (seconds + 1) * 1000) }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const identity = { companyId, issueId, agentId, runId, sessionId: runId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId,
      completionContractSha256: digest, sourceInstanceId: runner, controlPlaneSourceInstanceId: `test-${runId}` });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: runner });
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: `result-${runId}` });
    if (seconds) await db.update(nativeRunResults).set({ createdAt: new Date(Date.now() - seconds * 1_000) })
      .where(eq(nativeRunResults.runId, runId));
  }
  async function finish(runId: string) {
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [final] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(final?.phase, final?.failureCode ?? "finalization").toBe("committed");
    return db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
  }

  it.each([3, 60, 200].flatMap(seconds => [true, false].map(creator => ({ seconds, creator }))))(
    "$seconds seconds after the last word, creator=$creator: decide in progress, do not exhaust retries", async ({ seconds, creator }) => {
      const f = await pair(creator);
      await f.working(f.b);
      await accept(f, f.b.runId, seconds);
      const { comment } = await f.ask();
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.b.agentId));
      expect(wakes.some(wake => wake.payload?.commentId === comment.id)).toBe(true);
      const decisions = await finish(f.b.runId);
      expect(decisions).toContainEqual(expect.objectContaining({ reasonCode: "unread_agent_request", applicationState: "applied" }));
      expect((await f.task()).status).toBe("in_progress");
      expect(await f.receipts()).toMatchObject([{ comment_id: comment.id, state: "waiting" }]);
    }, 30_000);

  it.each([true, false])("a request opens the run: model step before finish=%s", async stepped => {
    const f = await pair();
    const { run, comment } = await f.ask();
    expect(run?.contextSnapshot?.wakeCommentId).toBe(comment.id);
    if (stepped) await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: run!.id, agentId: f.b.agentId,
      seq: -1, sourceEventId: `${run!.id}:step`, eventType: "item.started",
      payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:assistant", payload: { kind: "agentMessage" } } } });
    await accept(f, run!.id);
    await finish(run!.id);
    expect((await f.task()).status).toBe(stepped ? "done" : "in_progress");
    expect(await f.receipts()).toMatchObject([{ comment_id: comment.id, ...(stepped ? { run_id: run!.id } : { state: "waiting" }) }]);
  }, 30_000);

  it.each([
    ["named input then a model step", true], ["acknowledgement then a completed turn", false],
    ["unnamed second input then a model step", false], ["input without a step", false],
    ["step before input", false], ["step in another turn", false], ["wrong message", false],
    ["input after acceptance", false], ["step after acceptance", false],
  ] as const)("handed into a running turn: %s, read=%s", async (sign, read) => {
    const f = await pair();
    await f.working(f.b);
    const { comment } = await f.ask();
    const { runId, agentId } = f.b;
    const event = async (seq: number, eventType: string, itemId: string, kind: string, turnId = "turn-1") => {
      await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId, agentId, seq,
        sourceEventId: `${runId}:${seq}`, eventType, payload: { prpEvent: { turnId, itemId, payload: { kind } } } });
    };
    const enter = (seq: number) => event(seq, "item.started", sign.startsWith("unnamed") ? "item-2" :
      `turn-1:input:${sign === "wrong message" ? randomUUID() : comment.id}`, "userMessage");
    const step = (seq: number) => event(seq, "item.started", "assistant", "agentMessage", sign === "step in another turn" ? "turn-2" : "turn-1");
    await event(-9, "item.started", "item-1", "userMessage");
    await event(-8, "item.completed", `turn-1:steer:${comment.id}`, "steering_acknowledgement");
    if (sign === "step before input") await step(-7);
    if (sign.startsWith("acknowledgement")) await event(-6, "turn.completed", "end", "turn");
    else if (sign !== "input after acceptance") {
      await enter(-5);
      if (!["step before input", "input without a step", "step after acceptance"].includes(sign)) await step(-4);
    }
    await accept(f, runId);
    if (sign === "input after acceptance") await enter(9_001);
    if (sign.endsWith("after acceptance")) await step(9_002);
    await finish(runId);
    expect((await f.task()).status).toBe(read ? "done" : "in_progress");
    await db.transaction(tx => settleAgentMessageRun(tx, { ...f.b, status: "succeeded" }));
    expect(await f.receipts()).toMatchObject([{ comment_id: comment.id, state: read ? "read" : "waiting",
      ...(read ? { run_id: runId, due_at: null } : { due_at: expect.anything() }) }]);
  }, 30_000);

  it("a turn's own last word on a task that was handed on asks nobody for anything", async () => {
    const f = await pair();
    await f.working(f.b);
    await db.update(issues).set({ assigneeAgentId: f.other }).where(eq(issues.id, f.b.issueId));
    await f.svc.addComment(f.b.issueId, "The figures are in the report.", f.b);
    expect(await f.receipts()).toMatchObject([{ kind: "note", state: "withdrawn", due_at: null }]);
  }, 30_000);

  it.each(["person", "cancel", "other", "sender"] as const)("%s closes over unread input", async who => {
    const f = await pair();
    await f.working(f.b);
    const { comment } = await f.ask();
    const status = who === "cancel" ? "cancelled" : "done";
    const change = f.svc.update(f.b.issueId, { status, ...(who === "person" ? { actorUserId: f.userId }
      : { actorAgentId: who === "sender" ? f.a.agentId : f.other }) });
    if (who === "other") {
      await expect(change).rejects.toMatchObject({ status: 409, details: { code: "unread_agent_requests", commentIds: [comment.id] } });
      expect((await f.task()).status).toBe("in_progress");
      return;
    }
    await change;
    expect((await f.task()).status).toBe(status);
    expect(await f.receipts()).toMatchObject([{ state: who === "sender" ? "withdrawn" : "returned",
      due_at: who === "sender" ? null : expect.anything() }]);
  }, 30_000);

  it("races the mark fifty times: the lock admits a note after, or stops the mark before", async () => {
    const f = await pair();
    const outcomes = [];
    for (let i = 0; i < 50; i++) {
      const [task] = await db.insert(issues).values({ companyId: f.companyId, title: `Race ${i}`,
        status: "in_progress", assigneeAgentId: f.b.agentId }).returning();
      const post = () => f.svc.addComment(task!.id, `Question ${i}`, f.a);
      const mark = () => f.svc.update(task!.id, { status: "done", actorAgentId: f.other });
      const [one, two] = await Promise.allSettled(i % 2 ? [post(), mark()] : [mark(), post()]);
      expect((i % 2 ? one : two).status).toBe("fulfilled");
      const close = i % 2 ? two : one;
      if (close.status === "rejected") expect(close.reason).toMatchObject({ details: { code: "unread_agent_requests" } });
      outcomes.push(task!.id);
    }
    expect(await db.select().from(issueComments).where(eq(issueComments.companyId, f.companyId))).toHaveLength(50);
    expect((await db.execute(sql`select to_regclass('agent_messages') is not null as present`))[0]?.present).toBe(true);
    const consistent = await db.execute(sql`select i.id from issues i join agent_messages m on m.issue_id = i.id
      where i.company_id = ${f.companyId} and ((i.status = 'done' and m.kind = 'note')
        or (i.status = 'in_progress' and m.kind = 'request' and m.state = 'waiting'))`);
    expect(consistent.map(row => row.id).sort()).toEqual(outcomes.sort());
  }, 120_000);

  it("two hundred crossing messages take no lock on the other task", async () => {
    const f = await pair();
    await f.working(f.b);
    for (let i = 0; i < 100; i++) await Promise.all([
      f.svc.addComment(f.b.issueId, `East ${i}`, f.a), f.svc.addComment(f.a.issueId, `West ${i}`, f.b),
    ]);
    expect(await db.select().from(issueComments).where(eq(issueComments.companyId, f.companyId))).toHaveLength(200);
    expect(await f.receipts()).toHaveLength(100);
    expect(await db.execute(sql`select comment_id from agent_messages where company_id = ${f.companyId}
      and sender_issue_id = ${f.b.issueId} and issue_id = ${f.a.issueId} and state = 'waiting'`)).toHaveLength(100);
  }, 120_000);
});
