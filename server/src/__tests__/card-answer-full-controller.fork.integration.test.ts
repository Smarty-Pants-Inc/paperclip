import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  startEmbeddedPostgresTestDatabase, userCompanyPreferences, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";

// Fork. Which limits a run passes for a person's card answer, and which runs do not. Real server processes on a real database, each a controller
// with the real queue, dispatch and claim, that holds a claimed run open. Only the committed rows are looked at.
describe("a person's card answer and a controller that is full", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const children: ChildProcess[] = [];
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("card-answer-full-controller-");
    db = createDb(pg.connectionString);
    for (const id of ["person", "setup"]) await db.insert(authUsers).values({ id, name: id, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await Promise.all(children.splice(0).map(async child => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const stopped = once(child, "exit");
      child.kill();
      await stopped;
    }));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() });
  });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  /** A server process that gives the waiting runs of an agent their chance when asked, and answers when that is committed. */
  async function controller(env: Record<string, string>) {
    const child = fork(fileURLToPath(new URL("./fixtures/running-slot-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
        PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "50", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "50", ...env },
    });
    children.push(child);
    const send = async (message: string | object) => {
      const replies = on(child, "message", { close: ["exit"] });
      child.send(message);
      for await (const [reply] of replies) { if (reply.error) throw new Error(reply.error); return reply; }
      throw new Error("The controller ended before it answered");
    };
    await send(pg.connectionString);
    return async (agent: { companyId: string; id: string }) => expect(await send([{ companyId: agent.companyId, agentId: agent.id }])).toEqual({ done: true });
  }

  /** A company with the person, who has an agent of their own, an account that only sets things up, and a worker with tasks. */
  async function company() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: `C${companyId.slice(0, 6)}`, defaultResponsibleUserId: "person" });
    for (const principalId of ["person", "setup"])
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId, status: "active", membershipRole: "owner" });
    const agent = async (name: string, heartbeat: Record<string, unknown> = {}) => (await db.insert(agents).values({ companyId, name, status: "idle",
      adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat } }).returning())[0]!;
    const own = await agent("Person's own");
    await db.insert(userCompanyPreferences).values({ companyId, userId: "person", primaryAgentId: own.id, primaryAgentInitialized: true });
    /** A task with a run in the line, made for another reason. */
    const waiting = async (agentId: string) => {
      const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "todo", assigneeAgentId: agentId, responsibleUserId: "person" }).returning();
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", reason: "issue_assigned", status: "queued",
        requestedByActorType: "agent", requestedByActorId: own.id, payload: { issueId: task!.id } }).returning();
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued", issueId: task!.id, responsibleUserId: "person", wakeupRequestId: wake!.id,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeReason: "issue_assigned" } }).returning();
      await db.update(agentWakeupRequests).set({ runId: run!.id }).where(eq(agentWakeupRequests.id, wake!.id));
      return { agentId, taskId: task!.id, runId: run!.id };
    };
    /** The person's answer to a card of the task, saved behind that run. */
    const answered = async <T extends { agentId: string; taskId: string }>(run: T, values: Partial<typeof agentWakeupRequests.$inferInsert> = {}, status = "answered") => {
      await db.insert(agentWakeupRequests).values({ companyId, agentId: run.agentId, source: "automation", reason: "issue_execution_deferred", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: "person", payload: { issueId: run.taskId, mutation: "interaction", interactionId: randomUUID(), interactionStatus: status }, ...values });
      return run;
    };
    return { companyId, own, agent, waiting, answered };
  }
  const status = async (run: { runId: string }) => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId)))[0]!.status;

  it.each([["the limit of all servers", { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }], ["the limit of its own process", { PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" }],
    ["the slow start after a restart", { PAPERCLIP_SERVER_START_RAMP: "1/1/3600" }]])("the run passes %s, and only that run", async (_name, env) => {
    const drain = await controller(env), f = await company(), worker = await f.agent("Worker");
    const first = await f.waiting(worker.id);
    await drain(worker);
    expect(await status(first)).toBe("running");
    const before = await f.waiting(worker.id), asked = await f.waiting(worker.id), after = await f.waiting(worker.id);
    await drain(worker);
    expect(await Promise.all([before, asked, after].map(status))).toEqual(["queued", "queued", "queued"]);
    await f.answered(asked);
    await drain(worker);
    expect(await Promise.all([before, asked, after].map(status))).toEqual(["queued", "running", "queued"]);
  }, 180_000);

  it("the run waits when the answer is not a person's own, or is taken already", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }), f = await company(), worker = await f.agent("Worker"), other = await f.agent("Other");
    await f.waiting(worker.id);
    await drain(worker);
    const cases = {
      "an agent's answer": await f.answered(await f.waiting(worker.id), { requestedByActorType: "agent", requestedByActorId: f.own.id }),
      "one of an account without an own agent": await f.answered(await f.waiting(worker.id), { requestedByActorId: "setup" }),
      "one that a run has claimed": await f.answered(await f.waiting(worker.id), { status: "claimed" }),
      "a card that was withdrawn": await f.answered(await f.waiting(worker.id), {}, "cancelled"),
      "one that woke another agent": await f.answered(await f.waiting(worker.id), { agentId: other.id }),
      "a task that the person's agent made": await f.waiting(worker.id),
    };
    // An answer that stayed behind although a run of its task has begun since: it gives no pass for ever.
    const stuck = await f.waiting(worker.id);
    await f.answered(stuck, { requestedAt: new Date(Date.now() - 60_000) });
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: worker.id, status: "failed", issueId: stuck.taskId, startedAt: new Date(Date.now() - 30_000),
      finishedAt: new Date(), contextSnapshot: { issueId: stuck.taskId } });
    const all = { ...cases, "one that a run began after": stuck };
    const passes = await f.answered(await f.waiting(worker.id));
    await drain(worker);
    expect(await status(passes)).toBe("running");
    expect(Object.fromEntries(await Promise.all(Object.entries(all).map(async ([name, run]) => [name, await status(run)]))))
      .toEqual(Object.fromEntries(Object.keys(all).map(name => [name, "queued"])));
  }, 180_000);

  it("the run waits while its agent has as many at work as it may", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }), f = await company(), worker = await f.agent("Worker", { maxConcurrentRuns: 1 });
    const first = await f.waiting(worker.id);
    await drain(worker);
    expect(await status(first)).toBe("running");
    const asked = await f.answered(await f.waiting(worker.id));
    await drain(worker);
    expect(await status(asked)).toBe("queued");
  }, 180_000);
});
