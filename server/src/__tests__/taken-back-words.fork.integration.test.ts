// Fork: a Stop before the first turn gives a person's words back to them. The words stay in the thread, but no later turn may be
// told to do them: neither in the task's messages nor in the account a new conversation gets. Nothing that wasn't taken back may
// be missing. Real Stop route, queue, admission, Retry and PostgreSQL; both views are read where the next start chooses its
// runtime, before any provider call.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { readyController } from "./helpers/ready-controller.fork.js";

describeAttentionEmbeddedPostgres("words a person took back with a Stop", () => {
  const h = createAttentionServiceHarness();
  let leave: () => Promise<void>;
  beforeEach(async () => { leave = await readyController(h.db); });
  afterEach(() => leave());
  const april = "Check April.", may = "Check May.", invoices = "And the invoices.";

  /** She asks for April and stops the start while it's being prepared. A colleague's message may have come along in it. */
  async function stopped(options: { colleague?: boolean } = {}) {
    const { db } = h;
    const { companyId, workerId: agentId } = await h.seedCompany();
    const her = randomUUID(), colleague = randomUUID();
    for (const id of [her, colleague]) {
      await db.insert(authUsers).values({ id, name: "Member", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: her }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } }).where(eq(agents.id, agentId));
    const [task] = await db.insert(issues).values({ companyId, title: "Books", description: "Keep the books.", status: "in_progress",
      createdByUserId: her, responsibleUserId: her, assigneeAgentId: agentId }).returning();
    const issueId = task!.id;
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: her, companyIds: [companyId], isInstanceAdmin: true };
      next();
    }).use("/api", agentRoutes(db, {})).use(errorHandler);
    const stop = (id: string) => request(app).post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);

    /** What the start that is being prepared would tell the agent. */
    const views = async (runId: string) => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const task = await buildExecutionContinuation({ db, companyId, issueId, agentId, runId, context: run!.contextSnapshot!, summary: null, exposeLowTrustRaw: false });
      const account = await buildNativeSessionHandoff({ db, companyId, issueId, agentId, before: new Date() });
      const entries: Array<{ kind: string; body: string }> = account ? JSON.parse(account.split("\n").at(-1)!).entries : [];
      const messages = task.messages.filter(message => message.authorType === "user");
      return { ids: messages.map(message => message.id), told: messages.map(message => message.body), objective: task.objective,
        request: entries.find(entry => entry.kind === "original_request")?.body,
        account: entries.filter(entry => ["original_request", "message"].includes(entry.kind)).map(entry => entry.body).sort() };
    };
    const seen: Array<Awaited<ReturnType<typeof views>>> = [], ready = Promise.withResolvers<string>(), release = Promise.withResolvers<void>();
    let first: string | undefined, before: (() => Promise<unknown>) | undefined;
    const heartbeat = heartbeatService(db, { beforeNativeRuntimeSelection: async id => {
      if (!first) { first = id; ready.resolve(id); return release.promise; }
      await before?.();
      seen.push(await views(id));
      await stop(id);
    } });
    const settle = async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
    const add = async (body: string, userId = her) => (await issueService(db).addComment(issueId, body, { userId })).id;
    const send = async (ids: string[]) => { await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: her, payload: { issueId, commentId: ids.at(-1), mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, commentId: ids.at(-1), wakeCommentId: ids.at(-1), wakeCommentIds: ids,
        source: "issue.comment", wakeReason: "issue_commented" } }); };

    const others = options.colleague ? [await add(invoices, colleague)] : [], aprilId = await add(april);
    try {
      await send([...others, aprilId]);
      await heartbeat.resumeQueuedRuns();
      await Promise.race([ready.promise, heartbeat.drainActiveRunExecutions()]);
      expect(first).toBeTruthy();
      await stop(first!);
    } finally { release.resolve(); await heartbeat.drainActiveRunExecutions(); }
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first!));
    expect(run!.resultJson?.personStop, "the Stop's receipt names her words and nobody else's").toMatchObject({ returned: [aprilId] });
    return { db, companyId, agentId, issueId, runId: first!, aprilId, seen,
      write: async (body: string) => { const id = await add(body); await send([id]); await settle(); return id; },
      retry: async () => {
        const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: her, actorSource: "session", observedRunId: first!, idempotencyKey: randomUUID() });
        expect(receipt.accepted).toBe(true);
        await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
        await settle();
      },
      /** Something that happens before the next start is prepared. */
      meanwhile: (change: () => Promise<unknown>) => { before = change; } };
  }

  it.each([false, true])("aren't told to the next turn, and everything else is (a colleague's message came along: %s)", async colleague => {
    const t = await stopped({ colleague });
    await t.write(may);
    const all = colleague ? [invoices, may] : [may];
    expect(t.seen.at(-1)).toMatchObject({ told: all, objective: may, request: all[0], account: all });
    const [kept] = await t.db.select().from(issueComments).where(eq(issueComments.id, t.aprilId));
    expect(kept, "the thread keeps them").toMatchObject({ body: april, deletedAt: null });
  }, 60_000);

  it("count as new when they are sent again, letter for letter", async () => {
    const t = await stopped();
    const again = await t.write(april);
    expect(t.seen).toMatchObject([{ ids: [again], told: [april], objective: april, account: [april] }]);
  }, 60_000);

  it("come back with a Retry of the stopped start, and stay", async () => {
    const t = await stopped();
    await t.retry();
    await t.write(may);
    expect(t.seen).toMatchObject([{ told: [april], objective: april, request: april, account: [april] },
      { told: [april, may], objective: may, request: april, account: [april, may] }]);
  }, 60_000);

  it.each(["no receipt says so", "a Pause of the task gave them back, not a Stop", "she changed the text after the Stop"])("aren't left out when %s", async reason => {
    const t = await stopped();
    const result = heartbeatRuns.resultJson;
    t.meanwhile(() => reason === "she changed the text after the Stop"
      ? t.db.update(issueComments).set({ updatedAt: new Date() }).where(eq(issueComments.id, t.aprilId))
      : t.db.update(heartbeatRuns).set({ resultJson: reason === "no receipt says so" ? sql`${result} #- '{personStop,returned}'`
        : sql`${result} || ${JSON.stringify({ treeHoldTurnStop: { holdId: randomUUID(), stoppedAt: new Date().toISOString() } })}::jsonb` })
        .where(eq(heartbeatRuns.id, t.runId)));
    await t.write(may);
    expect(t.seen).toMatchObject([{ told: [april, may], objective: may, account: [april, may] }]);
  }, 60_000);

  it("stay in the account, marked, when an earlier turn had read them", async () => {
    const t = await stopped();
    t.meanwhile(async () => {
      const [earlier] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "failed",
        startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 50_000), createdAt: new Date(Date.now() - 60_000),
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: t.aprilId, wakeCommentIds: [t.aprilId] } }).returning();
      await appendHeartbeatRunEvent(t.db, { companyId: t.companyId, agentId: t.agentId, runId: earlier!.id, eventType: "turn.started", payload: {} });
    });
    await t.write(may);
    const marked = expect.stringMatching(/^\[Taken back by its sender with Stop: no longer a request\] Check April\.$/);
    expect(t.seen).toMatchObject([{ told: [marked, may], objective: may, request: may, account: [may, marked] }]);
  }, 60_000);
});
