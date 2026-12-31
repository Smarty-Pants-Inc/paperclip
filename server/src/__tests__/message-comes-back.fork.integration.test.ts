// test-budget:allow-standalone-db: check what a sender is told, from the saved comment, task and start.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// No provider runs here. What is handed into a running turn is caught; whether the model was given it is read from the turn's events.
const handedIn = vi.hoisted(() => vi.fn(async (_db: unknown, _input: { runId: string; messageId: string; message: string }) => ({ turnId: "turn-1" })));
vi.mock("../services/queued-comment-steering.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/queued-comment-steering.js")>(), deliverSteeredMessage: handedIn,
}));

// One agent asks another for something, and nobody ever reads it. The sender has to hear that, once.
// The letters go through the agent's real tool, a person's clicks through the real route. The regular check is called by
// hand, on two connections at once where two servers matter. Runs are admitted but don't start: they're read from their rows.
describe("a request that nobody read comes back to its sender", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let second: Db;
  const secret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const TEXT = "Please check the walrus figures.";
  // A server from before the regular check has no such file: then nobody tells the sender, and the cases fail on that.
  const checkFile = "../services/agent-message-check.js";
  const check = async (db: Db) => {
    const found = await import(/* @vite-ignore */ checkFile).catch(() => null) as
      { checkAgentMessages(db: Db, wake: ReturnType<typeof heartbeatService>["wakeup"]): Promise<void> } | null;
    if (found) await found.checkAgentMessages(db, heartbeatService(db).wakeup);
  };
  /** Makes each waiting row due, as 30 seconds do, and lets the regular check run. */
  const pass = async (...dbs: Db[]) => {
    if (await import(/* @vite-ignore */ checkFile).catch(() => null)) {
      await server.db.execute(sql`update agent_messages set due_at = now() - interval '1 second' where due_at is not null`);
    }
    await Promise.all((dbs.length ? dbs : [server.db]).map(check));
  };
  /** Two servers that both hold the same row, as when the first one's lease has run out. */
  const bothTell = async (commentId: string) => {
    const file = "../services/agent-message-notice.js";
    const found = await import(/* @vite-ignore */ file).catch(() => null) as
      { deliverAgentMessageNotice(db: Db, commentId: string, event: "returned" | "delayed"): Promise<void> } | null;
    if (found) await Promise.all([server.db, second].map(db => found.deliverAgentMessageNotice(db, commentId, "returned")));
  };

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    vi.stubEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    server = await startRunnerApiTestServer({ humanSessions: true });
    second = createDb(server.databaseUrl);
    closeProcessRunAdmission();
  }, 90_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    try { await second?.$client.end({ timeout: 5 }); await server?.close(); } finally {
      vi.unstubAllEnvs();
      if (secret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
      else process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    }
  });

  const paused = { status: "paused" as const, lifecycleState: "paused" as const, lifecycleHolds: ["manual" as const], pausedAt: new Date() };
  const awake = { status: "idle" as const, lifecycleState: "ready" as const, lifecycleHolds: [], pausedAt: null };

  /** A sender at work on a task of its own, and a paused agent who won't read what's sent. */
  async function setup() {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const receiver = randomUUID(), target = randomUUID(), identifier = `T${receiver.replaceAll("-", "").slice(0, 8).toUpperCase()}-7`;
    await db.insert(agents).values({ id: receiver, companyId: f.companyId, name: "Reviewer", adapterType: "process",
      adapterConfig: { command: "/usr/bin/true" }, ...paused });
    await db.insert(issues).values({ id: target, companyId: f.companyId, title: "The secret walrus plan", status: "todo", assigneeAgentId: receiver,
      responsibleUserId: f.userId, identifier });
    await db.update(issues).set({ responsibleUserId: f.userId }).where(eq(issues.id, f.issueId));
    const askAndRead = async (text = TEXT) => {
      const answer = await f.authority.execute({ tool: "comment_on_task", callId: randomUUID(), arguments: { taskId: target, body: text } });
      expect(answer).toMatchObject({ ok: true, status: 201 });
      return (answer as { data: { id: string; delivery: { message: string } } }).data;
    };
    const ask = async (text = TEXT) => (await askAndRead(text)).id;
    const click = async (status: string) => {
      const res = await fetch(`${server.apiUrl}/api/issues/${target}`, { method: "PATCH", body: JSON.stringify({ status }),
        headers: { cookie: await server.humanSession(f.userId!), origin: server.apiUrl, "content-type": "application/json" } });
      expect(res.status).toBe(200);
    };
    const endTurn = async (status: "in_progress" | "done" = "in_progress", outcome: "succeeded" | "failed" = "succeeded") => {
      await db.update(heartbeatRuns).set({ status: outcome, finishedAt: new Date(), runtimeMode: "legacy", nativeIssueId: null })
        .where(eq(heartbeatRuns.id, f.runId));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null, status, completedAt: status === "done" ? new Date() : null })
        .where(eq(issues.id, f.issueId));
    };
    /** The requests that the regular check still looks at. */
    const due = async () => Array.from(await db.execute(sql`select comment_id from agent_messages where issue_id = ${target}::uuid and due_at is not null`));
    /** What the sender's own task shows. */
    const words = async () => (await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.authorType, "system")))).filter(row => row.body.includes(`#comment-`));
    const tasksOf = async (agentId: string) => (await db.select().from(issues).where(and(eq(issues.companyId, f.companyId),
      eq(issues.assigneeAgentId, agentId)))).filter(row => row.description?.includes("#comment-"));
    /** The saved starts for this agent on this task. */
    const startsOn = async (agentId: string, issueId: string) => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "queued")))).filter(row => row.payload?.issueId === issueId);
    /** The runs they become. */
    const runsOn = async (agentId: string, issueId: string) => {
      await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
      return (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "queued"))))
        .filter(run => (run.contextSnapshot as { issueId?: string } | null)?.issueId === issueId);
    };
    return { ...f, db, receiver, target, identifier, ask, askAndRead, due, click, endTurn, words, tasksOf, startsOn, runsOn };
  }

  it.each([["cancelled", /cancelled/i], ["done", /person finished/i]] as const)(
    "a person sets the task to %s: the sender hears it once on the open task, also with two servers", async (status, why) => {
      const f = await setup();
      const comment = await f.ask();
      await f.click(status);
      await f.endTurn();
      await bothTell(comment);
      await pass(f.db, second);
      await pass(f.db, second);
      const told = await f.words();
      expect(told, "one word on the sender's own task").toHaveLength(1);
      expect(told[0]!.body).toMatch(why);
      expect(told[0]!.body).toContain(`/issues/${f.identifier}#comment-${comment}`);
      expect(told[0]!.body, "a link and the reason, not the text or the title").not.toMatch(/walrus/i);
      const runs = await f.runsOn(f.agentId, f.issueId);
      expect(runs, "and one start").toHaveLength(1);
      expect(runs[0]!.contextSnapshot).toMatchObject({ wakeCommentId: told[0]!.id });
      expect(await f.tasksOf(f.agentId)).toEqual([]);
      const [task] = await f.db.select().from(issues).where(eq(issues.id, f.target));
      expect(task!.status, "a person's click stays").toBe(status);
    }, 60_000);

  it("several requests on one task come back as one word", async () => {
    const f = await setup();
    const comments = [await f.ask("First walrus."), await f.ask("Second walrus.")];
    await f.click("cancelled");
    await f.endTurn();
    await pass(f.db, second);
    await pass();
    const told = await f.words();
    expect(told).toHaveLength(1);
    for (const id of comments) expect(told[0]!.body).toContain(`#comment-${id}`);
    expect(await f.startsOn(f.agentId, f.issueId)).toHaveLength(1);
  }, 60_000);

  it("a sender whose own task is finished gets a small task, not a reopened one", async () => {
    const f = await setup();
    await f.ask();
    await f.click("cancelled");
    await f.endTurn("done");
    await pass(f.db, second);
    await pass();
    const tasks = await f.tasksOf(f.agentId);
    expect(tasks).toHaveLength(1);
    expect(tasks[0]).toMatchObject({ status: "todo", scope: "agent", assigneeUserId: null });
    expect(`${tasks[0]!.title} ${tasks[0]!.description}`).not.toMatch(/walrus/i);
    expect(await f.startsOn(f.agentId, tasks[0]!.id)).toHaveLength(1);
    expect(await f.words()).toEqual([]);
    const [own] = await f.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(own!.status).toBe("done");
  }, 60_000);

  it("a sender at work, or paused, hears it afterwards", async () => {
    const f = await setup();
    await f.ask();
    await f.click("cancelled");
    await pass();
    expect(await f.words(), "at work: the turn could finish the task before reading it").toEqual([]);
    await f.endTurn();
    await f.db.update(agents).set(paused).where(eq(agents.id, f.agentId));
    await pass();
    expect(await f.words(), "paused").toEqual([]);
    await f.db.update(agents).set(awake).where(eq(agents.id, f.agentId));
    await pass();
    expect(await f.words()).toHaveLength(1);
    expect(await f.startsOn(f.agentId, f.issueId)).toHaveLength(1);
  }, 60_000);

  it("a sender who is switched off: the lead gets it, as a small task", async () => {
    const f = await setup();
    const lead = randomUUID();
    await f.db.insert(agents).values({ id: lead, companyId: f.companyId, name: "Lead", adapterType: "process",
      adapterConfig: { command: "/usr/bin/true" }, ...awake });
    await f.ask();
    await f.click("cancelled");
    await f.endTurn();
    await f.db.update(agents).set({ status: "terminated", reportsTo: lead }).where(eq(agents.id, f.agentId));
    await pass(f.db, second);
    await pass();
    expect(await f.tasksOf(lead)).toHaveLength(1);
    expect(await f.tasksOf(f.agentId)).toEqual([]);
    expect(await f.words()).toEqual([]);
  }, 60_000);

  it("the receiver is switched off while the request waits", async () => {
    const f = await setup();
    await f.ask();
    await f.endTurn();
    await f.db.update(agents).set({ status: "terminated" }).where(eq(agents.id, f.receiver));
    await pass();
    await pass();
    const told = await f.words();
    expect(told).toHaveLength(1);
    expect(told[0]!.body).toMatch(/switched off/i);
  }, 60_000);

  it("three turns that die with the request: it comes back, and isn't started a fourth time", async () => {
    const f = await setup();
    await f.db.update(agents).set(awake).where(eq(agents.id, f.receiver));
    await f.ask();
    await f.endTurn();
    const attempts = () => f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.receiver));
    for (let turn = 0; turn < 6; turn += 1) {
      // Each run ends as a server that died under it leaves it: failed, with nothing read.
      await expect.poll(async () => (await attempts()).length, { timeout: 5_000 }).toBeGreaterThan(0);
      await f.db.update(heartbeatRuns).set({ status: "failed", startedAt: new Date(), finishedAt: new Date(), error: "gone" })
        .where(and(eq(heartbeatRuns.agentId, f.receiver), eq(heartbeatRuns.status, "queued")));
      await f.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() })
        .where(and(eq(agentWakeupRequests.agentId, f.receiver), eq(agentWakeupRequests.status, "queued")));
      await f.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.target));
      await pass();
      await pass();
    }
    const told = await f.words();
    expect(told).toHaveLength(1);
    expect(told[0]!.body).toMatch(/three times/i);
    expect(await attempts()).toHaveLength(3);
  }, 90_000);

  it("a request that waits for an hour: the sender is told once, and it stays in line", async () => {
    const f = await setup();
    const comment = await f.ask();
    await f.endTurn();
    const old = async () => {
      if (await import(/* @vite-ignore */ checkFile).catch(() => null)) {
        await server.db.execute(sql`update agent_messages set created_at = now() - interval '61 minutes' where comment_id = ${comment}::uuid`);
      }
    };
    await old();
    await pass(f.db, second);
    await pass();
    const told = await f.words();
    expect(told).toHaveLength(1);
    expect(told[0]!.body).toMatch(/waited for an hour/i);
    // The pause ends: the request is read after all, so it isn't lost and doesn't come back.
    await f.db.update(agents).set(awake).where(eq(agents.id, f.receiver));
    await heartbeatService(f.db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await pass();
    const runs = (await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.receiver)))
      .filter(run => ((run.contextSnapshot as { wakeCommentIds?: string[] } | null)?.wakeCommentIds ?? []).includes(comment));
    expect(runs).toHaveLength(1);
    expect(await f.words()).toHaveLength(1);
  }, 60_000);

  // Of a refusal he reads in the answer to his call, he needs no second word, unless the turn that read it died.
  it.each([["switched off", "succeeded", 0], ["switched off", "failed", 1], ["quiet turns", "succeeded", 0], ["quiet turns", "failed", 1]] as const)(
    "refused at once (%s), and the turn that read it %s: told %i more times", async (why, outcome, times) => {
      const f = await setup();
      await f.db.update(agents).set(why === "switched off" ? { status: "terminated" } : awake).where(eq(agents.id, f.receiver));
      // Two turns on that task that changed nothing: the brake holds the next start back.
      if (why === "quiet turns") await f.db.insert(heartbeatRuns).values([2, 1].map(ago => ({ companyId: f.companyId, agentId: f.receiver, status: "succeeded",
        invocationSource: "automation", startedAt: new Date(Date.now() - ago * 10_000), finishedAt: new Date(Date.now() - ago * 5_000), contextSnapshot: { issueId: f.target } })));
      expect((await f.askAndRead()).delivery.message).toMatch(/not delivered/i);
      await pass();
      expect(await f.words(), "his turn is still open").toEqual([]);
      expect(await f.due(), "a turn that dies has read nothing").toHaveLength(1);
      await f.endTurn("in_progress", outcome);
      await pass(f.db, second);
      await pass();
      expect(await f.words()).toHaveLength(times);
      expect(await f.startsOn(f.agentId, f.issueId)).toHaveLength(times);
      if (!times) expect(await f.due()).toEqual([]);
    }, 60_000);

  async function finishEvidence(f: Awaited<ReturnType<typeof setup>>, runId: string, step: boolean) {
    if (step) await f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId, agentId: f.agentId,
      seq: -2, sourceEventId: `${runId}:assistant`, eventType: "item.started",
      payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:assistant", payload: { kind: "agentMessage" } } } });
    await f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId, agentId: f.agentId,
      seq: -1, sourceEventId: `${runId}:accepted`, eventType: "run.result.accepted" });
  }

  it.each([["succeeded", true], ["succeeded", false], ["failed", true]] as const)(
    "the turn that was started with the word %s, model step=%s: only then it's settled, and never a second word", async (outcome, step) => {
    const f = await setup();
    await f.ask();
    await f.click("cancelled");
    await f.endTurn();
    await pass();
    const [word] = await f.words();
    const [run] = await f.runsOn(f.agentId, f.issueId);
    expect(run!.contextSnapshot).toMatchObject({ wakeCommentId: word!.id });
    expect(await f.due(), "told isn't read").toHaveLength(1);
    await finishEvidence(f, run!.id, step);
    await f.db.update(heartbeatRuns).set({ status: outcome, startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    await f.db.update(agentWakeupRequests).set({ status: outcome === "succeeded" ? "completed" : "failed", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.agentId, f.agentId), eq(agentWakeupRequests.status, "queued")));
    await f.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
    await pass(f.db, second);
    const again = await f.startsOn(f.agentId, f.issueId);
    const owed = outcome === "failed" || !step;
    expect(again, "an unproven read is followed by another start").toHaveLength(owed ? 1 : 0);
    if (owed) expect(again[0]!.payload).toMatchObject({ commentId: word!.id });
    expect(await f.due()).toHaveLength(owed ? 1 : 0);
    expect(await f.words()).toHaveLength(1);
  }, 60_000);

  it.each([[true, true], [true, false], [false, true]] as const)(
    "a turn that has run for more than an hour gets the word too; own input=%s, model step=%s", async (entered, step) => {
    const f = await setup();
    handedIn.mockClear();
    await f.db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() - 61 * 60_000) }).where(eq(heartbeatRuns.id, f.runId));
    const comment = await f.ask();
    await f.click("cancelled");
    await pass(f.db, second);
    await pass();
    const told = await f.words();
    expect(told, "the word stands on his task while he works").toHaveLength(1);
    const calls = handedIn.mock.calls.filter(([, input]) => input.messageId === told[0]!.id);
    expect(calls, "handed in once").toHaveLength(1);
    expect(calls[0]![1]).toMatchObject({ runId: f.runId, message: expect.stringContaining(comment) });
    expect(await f.startsOn(f.agentId, f.issueId)).toEqual([]);
    expect(await f.due(), "the provider's receipt isn't a reading").toHaveLength(1);
    if (entered) await f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: -3, sourceEventId: `${f.runId}:word`,
      eventType: "item.started", payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${told[0]!.id}`, payload: { kind: "userMessage" } } } });
    await finishEvidence(f, f.runId, step);
    const given = entered && step;
    await f.endTurn();
    await pass(f.db, second);
    expect(await f.startsOn(f.agentId, f.issueId)).toHaveLength(given ? 0 : 1);
    expect(await f.due()).toHaveLength(given ? 0 : 1);
    expect(await f.words(), "never a second word").toHaveLength(1);
  }, 60_000);

  it("a pause is waited for, but for a day at most: then the lead gets it, and he doesn't any more", async () => {
    const f = await setup();
    const lead = randomUUID();
    await f.db.insert(agents).values({ id: lead, companyId: f.companyId, name: "Lead", adapterType: "process", adapterConfig: { command: "/usr/bin/true" }, ...awake });
    await f.ask();
    await f.click("cancelled");
    await f.endTurn();
    await f.db.update(agents).set({ ...paused, reportsTo: lead }).where(eq(agents.id, f.agentId));
    await pass();
    expect(await f.tasksOf(lead), "the first day").toEqual([]);
    await f.db.execute(sql`update agent_messages set previous = jsonb_set(previous, '{news,pausedSince}', to_jsonb(${new Date(Date.now() - 25 * 3_600_000).toISOString()}::text))
      where issue_id = ${f.target}::uuid`);
    await pass(f.db, second);
    expect(await f.tasksOf(lead)).toHaveLength(1);
    await f.db.update(agents).set(awake).where(eq(agents.id, f.agentId));
    await pass();
    expect(await f.words()).toEqual([]);
    expect(await f.tasksOf(f.agentId)).toEqual([]);
  }, 60_000);

  it("a request that somebody has been working on for an hour isn't reported as unread", async () => {
    const f = await setup();
    await f.db.update(agents).set(awake).where(eq(agents.id, f.receiver));
    const comment = await f.ask();
    await f.endTurn();
    await expect.poll(async () => (await f.runsOn(f.receiver, f.target)).length, { timeout: 5_000 }).toBe(1);
    await f.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(Date.now() - 61 * 60_000) }).where(eq(heartbeatRuns.agentId, f.receiver));
    await f.db.execute(sql`update agent_messages set created_at = now() - interval '61 minutes' where comment_id = ${comment}::uuid`);
    await pass();
    expect(await f.words()).toEqual([]);
  }, 60_000);
});
