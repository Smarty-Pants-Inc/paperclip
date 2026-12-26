import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, heartbeatRuns, issues, issueThreadInteractions, nativeRunFinalizations, nativeRunResults,
  startEmbeddedPostgresTestDatabase, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";

// Fork. PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: which runs start beside the run limits for a person's card answer, how many, and that they take
// nobody's place. Real server processes on a real database, each a controller with the real queue, dispatch and claim, that holds a claimed run
// open. Only the committed rows are looked at.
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
    // The server's ceiling includes the reserved places of every company.
    await db.update(agents).set({ runtimeConfig: {} });
  });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  /** A server process that gives the waiting runs of an agent their chance when asked, and answers when that is committed. */
  function launch(path: string, env: NodeJS.ProcessEnv) {
    const child = fork(fileURLToPath(new URL(path, import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
        PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "50", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "50", PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: "4", ...env },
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

  async function controller(env: NodeJS.ProcessEnv) {
    const send = launch("./fixtures/running-slot-controller.ts", env);
    const { bootId } = await send(pg.connectionString);
    const drain = async (...batch: { companyId: string; id: string }[]) =>
      expect(await send(batch.map(agent => ({ companyId: agent.companyId, agentId: agent.id })))).toEqual({ done: true });
    return Object.assign(drain, {
      bootId,
      recover: async () => expect(await send({ recover: true })).toEqual({ done: true }),
      extraRuns: async (value: string) => expect(await send({ env: { PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: value } })).toEqual({ done: true }),
    });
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
  const statuses = (...runs: { runId: string }[]) => Promise.all(runs.map(status));
  const end = (run: { runId: string }) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
  const times = <T>(count: number, make: () => Promise<T>) => Array.from({ length: count }).reduce<Promise<T[]>>(async all => [...await all, await make()], Promise.resolve([]));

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

  it.each(["server", "process"])("two agents compete for the last extra place on a full %s; the loser starts when such a run ends", async limit => {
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
    // The extra places stand beside the limits, so the one that ends has to be an extra one.
    await end(three[0]!);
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
      fs.watch(".", check); fs.appendFileSync("started-" + run, "x"); check();`;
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
      // None starts twice.
      expect([fourth, fifth].map(run => readFileSync(join(dir, "started-" + run.runId), "utf8"))).toEqual(["x", "x"]);
      expect(await Promise.all(answers.slice(0, 3).map(status))).toEqual(["running", "running", "running"]);
    } finally {
      writeFileSync(join(dir, "stop"), "");
    }
  }, 180_000);

  it.each(["50", undefined])("holds answers at boot and limits the next ramp step to the extra places (server limit %s)", async limit => {
    const f = await company(), worker = await f.agent("Worker");
    const runs = await times(7, async () => f.answered(await f.waiting(worker.id)));
    // This controller registers the real dispatch worker. No manual drain after boot.
    const send = launch("./helpers/controller-start-ramp-worker.ts", {
      PAPERCLIP_SERVER_START_RAMP: "0/1/6", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "2", PAPERCLIP_SERVER_MAX_RUNNING_RUNS: limit,
    });
    const boot = await send({ type: "start", databaseUrl: pg.connectionString, holdExecutions: true });
    expect(boot.ok).toBe(true);
    const started = async () => (await db.select({ at: heartbeatRuns.startedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
      .flatMap(row => row.at ? [row.at.getTime() - boot.epoch] : []).sort((a, b) => a - b);
    await expect.poll(async () => (await started()).length, { timeout: 60_000 }).toBeGreaterThanOrEqual(6);
    const at = await started();
    console.info("answers after a restart, ms after boot, steps of 6000", at);
    // No start in the first step, which allows none. The ramp ends when it reaches the process's limit of two, in the step from 12 s on.
    for (const ms of at.slice(0, 4)) { expect(ms).toBeGreaterThanOrEqual(6_000); expect(ms).toBeLessThan(12_000); }
    for (const ms of at.slice(4)) expect(ms).toBeGreaterThanOrEqual(12_000);
    expect((await statuses(...runs)).sort()).toEqual(["queued", ...Array(6).fill("running")]);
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
    // The person decided one item. Then somebody else decided the last one and so closed the card.
    const item = (id: string, resolvedByUserId: string) => ({ id, verdict: "approve" as const, resolvedByUserId, resolvedAt: new Date() });
    const closedByOther = await f.answered(await waiting(), {}, "pending", { kind: "request_item_verdicts", status: "answered", resolvedByUserId: "setup", resolvedAt: new Date(),
      payload: { version: 1, prompt: "Review", items: [{ id: "a", label: "A" }, { id: "b", label: "B" }] },
      result: { version: 1, outcome: "resolved", complete: true, items: [item("a", "person"), item("b", "setup")] } });
    await drain(worker);
    for (const [name, run] of Object.entries(cases)) expect.soft(await status(run), name).toBe("queued");
    expect(await statuses(valid, closedByOther)).toEqual(["running", "running"]);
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

  // A guaranteed place is one that a server admin has reserved for an agent (reservedRuns).
  it.each([["the answer comes first", true], ["the guaranteed run comes first", false]])("an answer takes no guaranteed place: %s", async (_name, answerFirst) => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }), f = await company(), worker = await f.agent("Worker"), sure = await f.agent("Sure", { reservedRuns: 1 });
    const busy = await f.waiting(worker.id);
    await drain(worker);
    const plain = await f.waiting(worker.id), asked = await f.answered(await f.waiting(worker.id));
    if (answerFirst) { await drain(worker); expect(await statuses(busy, asked)).toEqual(["running", "running"]); }
    const guaranteed = await f.waiting(sure.id);
    if (answerFirst) await drain(sure);
    else { await drain(sure); await drain(worker); }
    expect(await statuses(busy, asked, guaranteed, plain)).toEqual(["running", "running", "running", "queued"]);
  }, 180_000);

  it.each(["4", "0"])("leaves its own agent's guarantee free even with the setting now at %s", async places => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" });
    const f = await company(), worker = await f.agent("Worker"), sure = await f.agent("Sure", { reservedRuns: 1, maxConcurrentRuns: 2 });
    const busy = await f.waiting(worker.id), first = await f.waiting(sure.id);
    await drain(worker);
    await drain(sure);
    const next = await f.waiting(sure.id), asked = await f.answered(await f.waiting(sure.id));
    await db.update(heartbeatRuns).set({ createdAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, next.runId));
    await drain(sure);
    expect(await statuses(busy, first, next, asked)).toEqual(["running", "running", "queued", "running"]);
    await drain.extraRuns(places);
    await end(first);
    await drain(sure);
    expect(await statuses(busy, next, asked)).toEqual(["running", "running", "running"]);
  }, 180_000);

  it("leaves the process's first place free when no server limit is set", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: undefined, PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" });
    const f = await company(), worker = await f.agent("Worker");
    const asked = await f.answered(await f.waiting(worker.id));
    await drain(worker);
    const plain = await f.waiting(worker.id);
    await drain(worker);
    expect(await statuses(asked, plain)).toEqual(["running", "running"]);
  }, 180_000);

  it("leaves a place for ordinary work after a card answer in a non-primary chat", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" });
    const f = await company(), worker = await f.agent("Worker");
    const chat = await f.answered(await f.waiting(worker.id));
    await db.update(issues).set({ conversationUserId: "person", conversationAgentId: worker.id, conversationState: "active" })
      .where(eq(issues.id, chat.taskId));
    await drain(worker);
    const plain = await f.waiting(worker.id);
    await drain(worker);
    expect(await statuses(chat, plain)).toEqual(["running", "running"]);
  }, 180_000);

  it("does not take a saved answer from a different task than the one being dispatched", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" });
    const f = await company(), worker = await f.agent("Worker");
    const busy = await f.waiting(worker.id);
    await drain(worker);
    const asked = await f.answered(await f.waiting(worker.id));
    const other = await f.waiting(worker.id);
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: other.taskId, taskId: other.taskId, wakeReason: "issue_assigned" } })
      .where(eq(heartbeatRuns.id, asked.runId));
    await drain(worker);
    expect(await statuses(busy, asked, other)).toEqual(["running", "queued", "queued"]);
  }, 180_000);

  it("does not give a second answer the oldest run's turn when both saw one extra place", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1", PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: "1" });
    const f = await company(), worker = await f.agent("Worker");
    const oldest = await f.waiting(worker.id);
    await db.update(heartbeatRuns).set({ createdAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, oldest.runId));
    const answers = await burst(f, [worker.id, worker.id]);
    await drain(worker);
    expect(await status(oldest)).toBe("running");
    expect((await statuses(...answers)).sort()).toEqual(["queued", "running"]);
  }, 180_000);

  it("keeps the extra place when another controller takes over a portable preparation", async () => {
    const f = await company(), worker = await f.agent("Worker");
    const run = await f.answered(await f.waiting(worker.id));
    const first = await controller({});
    await first(worker);
    const environmentId = randomUUID();
    await db.update(agents).set({ adapterType: "paperclip_runner" }).where(eq(agents.id, worker.id));
    await db.update(issues).set({ status: "in_progress", executionRunId: run.runId }).where(eq(issues.id, run.taskId));
    await db.update(heartbeatRuns).set({ scopeKind: "issue", controllerLeaseExpiresAt: new Date(0) }).where(eq(heartbeatRuns.id, run.runId));
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "plugin", config: {} });
    await db.insert(environmentLeases).values({ companyId: f.companyId, environmentId, heartbeatRunId: run.runId, issueId: run.taskId,
      provider: "plugin:fixture:tasks", providerLeaseId: "portable-task", status: "active",
      metadata: { agentId: worker.id, driver: "plugin", runnerTaskLease: true, portableTaskPreviousLeaseId: randomUUID() } });
    const second = await controller({});
    await second.recover();
    const [live] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    expect(live).toMatchObject({ status: "running", controllerBootId: second.bootId, controllerProcess: { bootId: second.bootId, extraPlace: true } });
  }, 180_000);

  it("does not reclaim an old extra place when a finished native run reopens to save its result", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: "1" });
    const f = await company(), worker = await f.agent("Worker");
    const { runId, taskId: issueId } = await f.answered(await f.waiting(worker.id));
    await drain(worker);
    const companyId = f.companyId, completionContractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: completionContractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "v1", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {}, canonicalSha256: "a".repeat(64), createdByActorType: "user", createdByActorId: "person" });
    await db.update(issues).set({ status: "blocked", executionRunId: null }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, completionContractId, status: "failed",
      finishedAt: new Date(), nativePhase: "terminal_failure" }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId, schemaStatus: "accepted",
      serverFingerprint: runId, canonicalSha256: "b".repeat(64), resultJson: {} });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, resultId, phase: "terminal_failure",
      failureCode: "native_workspace_sync_out_unsafe_archive" });
    const next = await f.answered(await f.waiting(worker.id));
    await drain(worker);
    await drain.recover();
    expect(await statuses({ runId }, next)).toEqual(["running", "running"]);
    const marked = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(sql`company_id = ${companyId} and status = 'running' and controller_process ->> 'extraPlace' = 'true'`);
    expect(marked).toEqual([{ id: next.runId }]);
  }, 180_000);

  it("ten answers leave four guaranteed places free, on two servers", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }, left = await controller(env), right = await controller(env);
    const f = await company(), worker = await f.agent("Worker"), sure = await times(4, () => f.agent("Sure", { reservedRuns: 1 }));
    const busy = await f.waiting(worker.id);
    await left(worker);
    const answers = await burst(f, Array(10).fill(worker.id));
    await Promise.all([left(worker), right(worker)]);
    const guaranteed = await Promise.all(sure.map(agent => f.waiting(agent.id)));
    await Promise.all([left(...sure.slice(0, 2)), right(...sure.slice(2))]);
    const running = async (runs: { runId: string }[]) => (await statuses(...runs)).filter(state => state === "running").length;
    expect({ busy: await status(busy), answers: await running(answers), guaranteed: await running(guaranteed) }).toEqual({ busy: "running", answers: 4, guaranteed: 4 });
  }, 180_000);

  it.each([["server", { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }], ["process", { PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" }]])(
    "answers at work keep nobody in the line of the %s waiting longer", async (_name, env) => {
    const drain = await controller(env), f = await company(), worker = await f.agent("Worker"), other = await f.agent("Other");
    const busy = await f.waiting(worker.id);
    await drain(worker);
    const next = await f.waiting(other.id);
    const answers = await times(4, async () => f.answered(await f.waiting(worker.id)));
    await drain(worker);
    await drain(other);
    expect(await statuses(next, ...answers)).toEqual(["queued", ...Array(4).fill("running")]);
    // One ordinary run ends, as many as before the answers came: the next in line has its place.
    await end(busy);
    await drain(other);
    expect(await status(next)).toBe("running");
  }, 180_000);

  it.each(["", "0", "four", "-1"])("without extra places nothing passes: '%s'", async value => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1", PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: value });
    const f = await company(), worker = await f.agent("Worker");
    const busy = await f.waiting(worker.id);
    await drain(worker);
    const older = await f.waiting(worker.id), asked = await f.answered(await f.waiting(worker.id));
    await drain(worker);
    expect(await statuses(busy, older, asked)).toEqual(["running", "queued", "queued"]);
    // The answer keeps its turn in the line, behind the run that has waited longer.
    await db.update(heartbeatRuns).set({ createdAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, older.runId));
    await end(busy);
    await drain(worker);
    expect(await statuses(older, asked)).toEqual(["running", "queued"]);
  }, 180_000);

  it("follows the setting in a running server, from 0 to 4 and back to 0 while such runs are at work", async () => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1", PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: "0" });
    const f = await company(), worker = await f.agent("Worker"), sure = await f.agent("Sure", { reservedRuns: 1 });
    const busy = await f.waiting(worker.id);
    await drain(worker);
    const answers = await times(3, async () => f.answered(await f.waiting(worker.id)));
    await drain(worker);
    expect(await statuses(...answers)).toEqual(["queued", "queued", "queued"]);
    await drain.extraRuns("4");
    await drain(worker);
    expect(await statuses(...answers)).toEqual(["running", "running", "running"]);

    await drain.extraRuns("0");
    const late = await f.answered(await f.waiting(worker.id)), guaranteed = await f.waiting(sure.id), next = await f.waiting(worker.id);
    await db.update(heartbeatRuns).set({ createdAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, next.runId));
    await drain(worker, sure);
    // Those at work go on, still beside the limits: the guaranteed place is free. No new one starts, also with a place left of the four.
    expect(await statuses(...answers, late, guaranteed)).toEqual(["running", "running", "running", "queued", "running"]);
    // One of them ends: that frees no place. An ordinary one ends: the oldest in line has it.
    await end(answers[0]!);
    await end(guaranteed);
    await drain(worker);
    expect(await statuses(late, next)).toEqual(["queued", "queued"]);
    await end(busy);
    await drain(worker);
    expect(await statuses(late, next)).toEqual(["queued", "running"]);
  }, 180_000);

  it("holds while one server has 4 already and another still 0", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" };
    const on = await controller(env), off = await controller({ ...env, PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: "0" });
    const f = await company(), worker = await f.agent("Worker"), sure = await f.agent("Sure", { reservedRuns: 1 });
    const busy = await f.waiting(worker.id);
    await off(worker);
    const answers = await burst(f, Array(5).fill(worker.id));
    await off(worker);
    expect(await statuses(...answers)).toEqual(Array(5).fill("queued"));
    await Promise.all([on(worker), off(worker)]);
    expect((await statuses(...answers)).sort()).toEqual(["queued", ...Array(4).fill("running")]);
    // The server without extra places counts the others' runs beside the limits too.
    const guaranteed = await f.waiting(sure.id);
    await off(sure);
    expect(await statuses(busy, guaranteed)).toEqual(["running", "running"]);
  }, 180_000);

  it("shares the four among all servers also where only each process has a limit", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: undefined, PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" };
    const left = await controller(env), right = await controller(env);
    const f = await company(), a = await f.agent("Left"), b = await f.agent("Right");
    await f.waiting(a.id); await f.waiting(b.id);
    await left(a); await right(b);
    const answers = await burst(f, [a.id, a.id, a.id, a.id, b.id, b.id, b.id, b.id]);
    await Promise.all([left(a), right(b)]);
    expect((await statuses(...answers)).filter(state => state === "running")).toHaveLength(4);
  }, 180_000);

  // A native run keeps the controller stamp of its last start, a legacy one gets a new stamp with each.
  it.each(["legacy", "native"])("a %s run that starts again takes the kind of place that it gets now", async runtimeMode => {
    const drain = await controller({ PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1" }), f = await company(), worker = await f.agent("Worker");
    const stamp = (run: { runId: string }, controllerProcess: Record<string, unknown> | null) => db.update(heartbeatRuns)
      .set({ runtimeMode, controllerProcess, createdAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, run.runId));
    const busy = await f.waiting(worker.id);
    await stamp(busy, { bootId: randomUUID(), extraPlace: true });
    await drain(worker);
    const plain = await f.waiting(worker.id), asked = await f.answered(await f.waiting(worker.id));
    await stamp(asked, null);
    await drain(worker);
    // The first one holds the server's one place now, and the answer stands beside it.
    expect(await statuses(busy, asked, plain)).toEqual(["running", "running", "queued"]);
    await end(busy);
    await drain(worker);
    expect(await status(plain)).toBe("running");
  }, 180_000);
});
