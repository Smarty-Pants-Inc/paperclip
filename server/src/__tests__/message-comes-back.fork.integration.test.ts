// test-budget:allow-standalone-db: check what a sender is told, from the saved comment, task and start.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, createDb, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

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
    server = await startRunnerApiTestServer({ humanSessions: true });
    second = createDb(server.databaseUrl);
    closeProcessRunAdmission();
  }, 90_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    try { await second?.$client.end({ timeout: 5 }); await server?.close(); } finally {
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
    const ask = async (text = TEXT) => {
      const answer = await f.authority.execute({ tool: "comment_on_task", callId: randomUUID(), arguments: { taskId: target, body: text } });
      expect(answer).toMatchObject({ ok: true, status: 201 });
      return (answer as { data: { id: string } }).data.id;
    };
    const click = async (status: string) => {
      const res = await fetch(`${server.apiUrl}/api/issues/${target}`, { method: "PATCH", body: JSON.stringify({ status }),
        headers: { cookie: await server.humanSession(f.userId!), origin: server.apiUrl, "content-type": "application/json" } });
      expect(res.status).toBe(200);
    };
    const endTurn = async (status: "in_progress" | "done" = "in_progress") => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runtimeMode: "legacy", nativeIssueId: null })
        .where(eq(heartbeatRuns.id, f.runId));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null, status, completedAt: status === "done" ? new Date() : null })
        .where(eq(issues.id, f.issueId));
    };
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
    return { ...f, db, receiver, target, identifier, ask, click, endTurn, words, tasksOf, startsOn, runsOn };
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
});
