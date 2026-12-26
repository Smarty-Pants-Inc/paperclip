import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { existsSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, issueThreadInteractions,
  startEmbeddedPostgresTestDatabase, userCompanyPreferences, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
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
    // The admission ceiling includes reservations in every company.
    await db.update(agents).set({ runtimeConfig: {} }).where(eq(agents.name, "Reserved"));
  });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  /** A server process that gives the waiting runs of an agent their chance when asked, and answers when that is committed. */
  function launch(path: string, env: Record<string, string>) {
    const child = fork(fileURLToPath(new URL(path, import.meta.url)), [], {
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
    return send;
  }

  async function controller(env: Record<string, string>) {
    const send = launch("./fixtures/running-slot-controller.ts", env);
    await send(pg.connectionString);
    return async (...batch: { companyId: string; id: string }[]) =>
      expect(await send(batch.map(agent => ({ companyId: agent.companyId, agentId: agent.id })))).toEqual({ done: true });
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
    const answered = async <T extends { agentId: string; taskId: string }>(run: T, values: Partial<typeof agentWakeupRequests.$inferInsert> = {},
      status = "answered", card: Partial<typeof issueThreadInteractions.$inferInsert> | null = {}) => {
      const interactionId = randomUUID();
      const decision = status === "accepted" || status === "rejected";
      const kind = card?.kind ?? (decision ? "request_confirmation" : "ask_user_questions");
      if (card) await db.insert(issueThreadInteractions).values({
        id: interactionId, companyId, issueId: run.taskId, kind, status,
        payload: decision ? { version: 1, prompt: "Continue?" }
          : { version: 1, questions: [{ id: "q", prompt: "Continue?", selectionMode: "single", options: [{ id: "ok", label: "OK" }] }] },
        result: status === "answered" ? { version: 1, answers: [{ questionId: "q", optionIds: ["ok"] }] } : null,
        resolvedByUserId: status === "pending" || values.requestedByActorType === "agent" ? null : values.requestedByActorId ?? "person",
        resolvedByAgentId: values.requestedByActorType === "agent" ? values.requestedByActorId : null,
        resolvedAt: status === "pending" ? null : new Date(), ...card,
      });
      await db.insert(agentWakeupRequests).values({ companyId, agentId: run.agentId, source: "automation", reason: "issue_execution_deferred", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: "person", payload: { issueId: run.taskId, mutation: "interaction", interactionId, interactionKind: kind,
          interactionStatus: status, ...(kind === "request_item_verdicts" ? { newlyResolvedItemIds: ["a"] } : {}) }, ...values });
      return run;
    };
    return { companyId, own, agent, waiting, answered };
  }
  const status = async (run: { runId: string }) => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId)))[0]!.status;

  // Store every answer and receipt at the same instant before releasing the controllers.
  async function burst(f: Awaited<ReturnType<typeof company>>, agentIds: string[]) {
    const runs = await Promise.all(agentIds.map(id => f.waiting(id)));
    const at = new Date();
    return Promise.all(runs.map(run => f.answered(run, { requestedAt: at }, "answered", { resolvedAt: at })));
  }

  it.each([
    ["the limit of all servers", { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }],
    ["the limit of its own process", { PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" }],
  ])("the run passes %s, and only that run", async (_name, env) => {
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

  it.each(["server", "process"])("two agents compete for the last %s place; the loser starts when a run ends", async limit => {
    const shared = limit === "server";
    const env: Record<string, string> = shared ? { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" } : { PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" };
    const left = await controller(env), right = shared ? await controller(env) : left;
    const f = await company(), busy = await f.agent("Busy");
    const first = await f.waiting(busy.id);
    await left(busy);
    expect(await status(first)).toBe("running");
    if (shared) {
      const reserved = await f.agent("Reserved", { reservedRuns: 1 });
      const extra = await f.waiting(reserved.id);
      await right(reserved);
      expect(await status(extra)).toBe("running");
    }
    const three = await Promise.all(Array.from({ length: 3 }, async () => f.answered(await f.waiting(busy.id))));
    await left(busy);
    expect(await Promise.all(three.map(status))).toEqual(["running", "running", "running"]);

    const a = await f.agent("Left"), b = await f.agent("Right");
    const finalists = [await f.answered(await f.waiting(a.id)), await f.answered(await f.waiting(b.id))];
    if (shared) {
      // Hold the same lock as admission until BOTH controllers have reached the last place.
      let drains: Promise<unknown> | undefined;
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
        let done = false;
        drains = Promise.all([left(a), right(b)]).then(() => { done = true; });
        await expect.poll(async () => {
          const [row] = await tx.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks held
            join pg_locks waiter using (locktype, database, classid, objid, objsubid)
            where held.pid = pg_backend_pid() and held.locktype = 'advisory' and held.granted and not waiter.granted`);
          return done || row!.waiting === 2;
        }, { timeout: 30_000 }).toBe(true);
        expect.soft(done, "both claims must wait for the admission lock").toBe(false);
      });
      await drains;
    } else {
      // One IPC batch runs the two drains concurrently in the same controller.
      await left(a, b);
    }
    const states = await Promise.all(finalists.map(status));
    expect([...states].sort()).toEqual(["queued", "running"]);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.runId));
    if (states[0] === "queued") await left(a);
    else await right(b);
    expect(await Promise.all(finalists.map(status))).toEqual(["running", "running"]);
  }, 180_000);

  it("shares four extra starts across two full controllers for twenty answers in the same second", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "2", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" };
    const left = await controller(env), right = await controller(env);
    const f = await company(), a = await f.agent("Left"), b = await f.agent("Right");
    const first = await f.waiting(a.id), second = await f.waiting(b.id);
    await Promise.all([left(a), right(b)]);
    expect(await Promise.all([first, second].map(status))).toEqual(["running", "running"]);
    await burst(f, Array.from({ length: 20 }, (_, n) => n % 2 ? a.id : b.id));
    await Promise.all([left(a), right(b)]);

    // Both controllers hold every claim open. Counts only increase, so these are the peaks, not a sample.
    const rows = await db.select({ owner: heartbeatRuns.controllerBootId, status: heartbeatRuns.status })
      .from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
    const live = rows.filter(r => r.status === "running");
    const byOwner = [...new Set(live.map(r => r.owner))].map(owner => live.filter(r => r.owner === owner).length - 1);
    console.info("20 simultaneous answers: peak above server cap", live.length - 2, "above each owned cap", byOwner);
    expect(byOwner).toHaveLength(2);
    expect(Math.max(...byOwner)).toBeLessThanOrEqual(4);
    expect(live.length - 2).toBe(4);
    expect(rows.filter(r => r.status === "queued")).toHaveLength(16);
  }, 180_000);

  it("automatically starts the fifth of five simultaneous answers across two controllers when the fourth ends", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" };
    const left = await controller(env), f = await company(), a = await f.agent("Left"), b = await f.agent("Right");
    const busy = await f.waiting(a.id);
    await left(a);
    const dir = mkdtempSync(join(tmpdir(), "answer-release-"));
    const command = `const fs = require("node:fs"), run = process.env.PAPERCLIP_RUN_ID;
      const check = () => { if (fs.existsSync("end-" + run) || fs.existsSync("stop")) process.exit(0); };
      fs.watch(".", check); fs.writeFileSync("started-" + run, ""); check();`;
    await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", command], cwd: dir } }).where(eq(agents.id, b.id));
    const answers = await burst(f, [a.id, a.id, a.id, b.id, b.id]);
    await left(a);
    expect(await Promise.all(answers.map(status))).toEqual(["running", "running", "running", "queued", "queued"]);

    // The second controller runs real process agents and the dispatch worker. Only a process exit frees the last place.
    const right = launch("./helpers/controller-start-ramp-worker.ts", env);
    try {
      expect((await right({ type: "start", databaseUrl: pg.connectionString, holdExecutions: false })).ok).toBe(true);
      const started = (run: typeof busy) => existsSync(join(dir, "started-" + run.runId));
      const pair = answers.slice(3);
      await expect.poll(() => pair.some(started), { timeout: 60_000 }).toBe(true);
      const fourth = pair.find(started)!, fifth = pair.find(run => run !== fourth)!;
      expect(await status(busy)).toBe("running");
      expect(await status(fifth)).toBe("queued");
      writeFileSync(join(dir, "end-" + fourth.runId), "");
      await expect.poll(() => started(fifth), { timeout: 60_000 }).toBe(true);
      expect(await status(fourth)).toBe("succeeded");
      expect(await status(fifth)).toBe("running");
      expect(await Promise.all(answers.slice(0, 3).map(status))).toEqual(["running", "running", "running"]);
    } finally {
      writeFileSync(join(dir, "stop"), "");
    }
  }, 180_000);

  it("holds answers at boot, then wakes them at the next step up to the owned ceiling", async () => {
    const f = await company(), worker = await f.agent("Worker");
    const runs = await Promise.all(Array.from({ length: 7 }, async () => f.answered(await f.waiting(worker.id))));
    // This controller registers the real dispatch worker. No manual drain after boot.
    const send = launch("./helpers/controller-start-ramp-worker.ts", {
      PAPERCLIP_SERVER_START_RAMP: "0/1/6", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "2",
    });
    const boot = await send({ type: "start", databaseUrl: pg.connectionString, holdExecutions: true });
    expect(boot.ok).toBe(true);
    // One regular start in step one. Refused answers have that step as their deadline, not an exemption from the cap.
    const started = async () => (await db.select({ at: heartbeatRuns.startedAt }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.companyId, f.companyId))).filter(row => row.at !== null);
    await expect.poll(async () => (await started()).length, { timeout: 60_000 }).toBeGreaterThanOrEqual(6);
    for (const { at } of await started()) {
      expect(at!.getTime() - boot.epoch).toBeGreaterThanOrEqual(6_000);
      expect(at!.getTime() - boot.epoch).toBeLessThan(12_000);
    }
    expect((await Promise.all(runs.map(status))).sort()).toEqual(["queued", ...Array(6).fill("running")]);
  }, 180_000);

  it.each(["server", "process"])("does not pass the %s limit on a wake without a matching decision", async limit => {
    const drain = await controller(limit === "server" ? { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" } : { PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" });
    const f = await company(), worker = await f.agent("Worker");
    const waiting = () => f.waiting(worker.id);
    const first = await waiting();
    await drain(worker);
    expect(await status(first)).toBe("running");
    const partial = async (id: string, resolvedByUserId: string) => f.answered(await waiting(), {}, "pending", {
      kind: "request_item_verdicts",
      payload: { version: 1, prompt: "Review", items: [{ id: "a", label: "A" }, { id: "b", label: "B" }] },
      result: { version: 1, outcome: "resolved", complete: false, items: [{ id, verdict: "approve", resolvedByUserId, resolvedAt: new Date() }] },
    });
    const cases = {
      missing: await f.answered(await waiting(), {}, "answered", null),
      wrongTask: await f.answered(await waiting(), {}, "answered", { issueId: first.taskId }),
      wrongStatus: await f.answered(await waiting(), {}, "answered", { status: "rejected" }),
      wrongPerson: await f.answered(await waiting(), {}, "answered", { resolvedByUserId: "setup" }),
      wrongItem: await partial("b", "person"),
      otherReviewer: await partial("a", "setup"),
    };
    const valid = await partial("a", "person");
    await drain(worker);
    for (const [name, run] of Object.entries(cases)) expect.soft(await status(run), name).toBe("queued");
    expect(await status(valid)).toBe("running");
  }, 180_000);

  it("checks every interaction status for each actor, including an unknown status", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }), f = await company(), worker = await f.agent("Worker");
    const busy = await f.waiting(worker.id);
    await drain(worker);
    expect(await status(busy)).toBe("running");
    const decisions = ["accepted", "answered", "rejected"];
    // Try non-answers before the three real answers, so the ceiling cannot hide a false positive.
    for (const actor of ["agent", "user"] as const) {
      for (const state of ["pending", "failed", "expired", "cancelled", "unknown", ...decisions]) {
        const run = await f.answered(await f.waiting(worker.id), {
          requestedByActorType: actor, requestedByActorId: actor === "user" ? "person" : f.own.id,
        }, state);
        await drain(worker);
        const observed = await status(run);
        console.info("card status", actor, state, observed);
        expect.soft(observed, actor + " " + state).toBe(actor === "user" && decisions.includes(state) ? "running" : "queued");
      }
    }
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
