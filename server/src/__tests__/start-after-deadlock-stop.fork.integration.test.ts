// Fork: PostgreSQL ends a start as a deadlock's victim, and the server starts the task again by itself. A person's Stop that still names
// the old start counts for the new one, whoever woke the agent and however far the new one is. Real queue, PostgreSQL, executor and
// routes; a stand-in answers as the model.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, it, vi } from "vitest";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { heartbeatService } from "../services/heartbeat.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { RepositoryCatalogUnavailableError } from "../services/repository-catalog-unavailable-error.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { settleStartupStop } from "../services/person-stop-before-turn.js";
import { crossProcessServer } from "./helpers/cross-process-server.fork.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// Holds a Stop back where the route begins to write it down, whichever way it takes.
const beforeStopIsWritten = vi.hoisted(() => ({ wait: async () => {} }));
vi.mock("../services/native-runtime/native-person-stop-delivery.js", async original => {
  const real = await original<typeof import("../services/native-runtime/native-person-stop-delivery.js")>();
  return { ...real, admitPersonStop: async (...args: Parameters<typeof real.admitPersonStop>) => { await beforeStopIsWritten.wait(); return real.admitPersonStop(...args); } };
});
vi.mock("../services/person-stop-before-turn.js", async original => {
  const real = await original<typeof import("../services/person-stop-before-turn.js")>();
  return { ...real, settleStartupStop: async (...args: Parameters<typeof real.settleStartupStop>) => { await beforeStopIsWritten.wait(); return real.settleStartupStop(...args); } };
});

type Reserved = { unsafe(query: string): Promise<unknown>; release(): void };
type Client = { reserve(): Promise<Reserved> };

describeEmbeddedPostgres("a Stop between the fall of a start and its next try", () => {
  const fixture = nativeRestartFixture();

  async function task(provider: "codex" | "pi_rpc" = "codex", refuseCatalog = false) {
    const { companyId, temporary } = fixture.current;
    const db = createDb(temporary.connectionString), agentId = randomUUID(), otherAgentId = randomUUID(), issueId = randomUUID(), person = randomUUID();
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    await db.insert(authUsers).values({ id: person, name: "A person", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    for (const [id, name] of [[agentId, "Worker"], [otherAgentId, "Colleague"]] as const) await db.insert(agents).values({ id, companyId, name, role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: provider === "codex" ? { provider } : { provider, model: "example/model" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium", assigneeAgentId: agentId,
      responsibleUserId: person, createdByUserId: person });
    // What the model was given, turn by turn. A test can hold a run before its runtime is chosen, where its session opens, or while its turn is at work.
    const turns: string[] = [], opened = new Set<string>(), held = new Map<"checkout" | "starting" | "opening" | "working", Promise<void>>(), model = completingBackend(db, { finishesTask: true });
    const busy = randomUUID();
    const local = environmentRuntimeService(db).getDriver("local")!;
    const heartbeat = heartbeatService(db, { environmentRuntime: environmentRuntimeService(db, { drivers: [{ ...local,
      async acquireRunLease(input) {
        if (refuseCatalog) {
          refuseCatalog = false;
          throw new RepositoryCatalogUnavailableError();
        }
        return local.acquireRunLease(input);
      } }] }), beforeRunAttempt: async () => { await held.get("checkout"); }, beforeNativeRuntimeSelection: async () => { await held.get("starting"); }, nativeSessionBackendFactory: (execution, context) => {
      const backend = model(execution, context), own = execution.binding.issueId === issueId;
      return { ...backend, async openSession(input) {
        if (own) opened.add(execution.binding.runId);
        await held.get("opening");
        const session = await backend.openSession(input);
        return { ...session, async startTurn(turn) {
          if (own) turns.push(turn.message.text);
          return session.startTurn(turn);
        }, async *events(...args: Parameters<typeof session.events>) {
          for await (const event of session.events(...args)) { if (event.eventType === "turn.completed") await held.get("working"); yield event; }
        } };
      } };
    } });
    servers.push(await crossProcessServer(db, temporary.connectionString, heartbeat));
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`))
      .orderBy(asc(heartbeatRuns.createdAt));
    const says = async (body: string, by: "person" | "agent" = "person") => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, body, ...(by === "person" ? { authorType: "user", authorUserId: person } : { authorType: "agent", authorAgentId: otherAgentId }) }).returning();
      return () => heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: by === "person" ? "user" : "agent", requestedByActorId: by === "person" ? person : otherAgentId, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };
    const answers = async () => {
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "answered",
        createdByAgentId: agentId, continuationPolicy: "wake_assignee", resolvedByUserId: person, resolvedAt: new Date(),
        payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", required: true, options: [{ id: "april", label: "April" }] }] },
        result: { version: 1, answers: [{ questionId: "month", optionIds: ["april"] }] } }).returning();
      const answer = { interactionId: card!.id, interactionKind: card!.kind, interactionStatus: "answered", mutation: "interaction" };
      return () => heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
        payload: { issueId, ...answer }, contextSnapshot: { issueId, taskId: issueId, ...answer, wakeReason: "issue_commented", source: "issue.interaction.respond" } });
    };
    const booksACheck = async () => {
      const due = new Date(Date.now() - 1_000);
      await db.update(issues).set({ monitorNextCheckAt: due, monitorNotes: "Look at March again.", monitorScheduledBy: "assignee",
        executionPolicy: { mode: "normal", commentRequired: true, stages: [], monitor: { nextCheckAt: due.toISOString(), notes: "Look at March again.", scheduledBy: "assignee" } } }).where(eq(issues.id, issueId));
      return () => heartbeat.tickIssueMonitors();
    };
    const settle = async () => {
      for (let pass = 0; pass < 4; pass += 1) {
        await heartbeat.drainActiveRunExecutions();
        await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
        await heartbeat.reconcileStrandedAssignedIssues();
        await heartbeat.resumeQueuedRuns();
      }
      await heartbeat.drainActiveRunExecutions();
    };
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person, companyIds: [companyId], isInstanceAdmin: false, memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    });
    app.use("/api", agentRoutes(db), issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))), errorHandler);
    const stop = (runId: string) => request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response);
    const wakes = { "a person's comment": () => says("Only April, please."), "a person's answer": answers, "an agent's comment": () => says("April is in.", "agent"), "a booked check": booksACheck };
    return { app, db, agentId, companyId, issueId, busy, person, turns, opened, held, heartbeat, runs, says, settle, stop, wakes };
  }
  type Task = Awaited<ReturnType<typeof task>>;

  /**
   * The first run ends as a deadlock's victim while it takes the task. `during` happens after that end is saved and before the server decides
   * about a new try. The server waits there before a statement, so it holds no row that anybody else needs.
   */
  async function inTheGap(t: Task, wake: () => Promise<unknown>, during: (fallen: string) => Promise<unknown>, after: "settled" | "going" | "held" = "settled", falls = 1) {
    await t.db.execute(sql.raw(`create or replace function end_first_start() returns trigger as $$ begin
      if new.checkout_run_id in (select id from heartbeat_runs where agent_id = '${t.agentId}' order by created_at limit ${falls}) then
        raise exception 'deadlock detected' using errcode = '40P01'; end if; return new; end $$ language plpgsql`));
    await t.db.execute(sql.raw(`create or replace trigger end_first_start before update on issues for each row when (new.checkout_run_id is not null and new.checkout_run_id is distinct from old.checkout_run_id) execute function end_first_start()`));
    await t.db.execute(sql.raw(`create or replace function hold_the_gap() returns trigger as $$ begin
      if current_query() ilike 'update "heartbeat_runs" set%"liveness_state" =%' then perform pg_advisory_xact_lock_shared(40002); end if; return null; end $$ language plpgsql`));
    await t.db.execute(sql.raw(`create or replace trigger hold_the_gap before update on heartbeat_runs for each statement execute function hold_the_gap()`));
    const gate = await (t.db as unknown as { $client: Client }).$client.reserve();
    try {
      await gate.unsafe("begin"); await gate.unsafe("select pg_advisory_xact_lock(40002)");
      await wake();
      await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and objid = 40002 and not granted`)).length, { timeout: 30_000, interval: 20 }).toBe(1);
      const all = await t.runs();
      expect(all.map(run => [run.status, run.errorCode])).toEqual([["failed", "setup_failed"]]);
      await during(all[0]!.id);
    } finally {
      await gate.unsafe("rollback").catch(() => undefined); gate.release();
      if (after === "settled") await t.heartbeat.drainActiveRunExecutions();
      else if (after === "going") await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBe(2);
      await t.db.execute(sql.raw(`drop trigger hold_the_gap on heartbeat_runs`));
      if (falls === 1) await t.db.execute(sql.raw(`drop trigger end_first_start on issues`));
    }
  }
  const starts = ["a person's comment", "a person's answer", "an agent's comment", "a booked check"] as const;

  it.each(starts)("starts again once by itself after %s", async start => {
    const t = await task();
    await inTheGap(t, await t.wakes[start](), async () => undefined);
    await t.settle();
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "succeeded"]);
    expect(t.turns).toHaveLength(1);
  }, 120_000);

  it.each(starts)("a Stop holds after %s, and the person's next message starts the agent", async start => {
    const t = await task();
    let answer: { status: number } | undefined;
    await inTheGap(t, await t.wakes[start](), async fallen => { answer = await t.stop(fallen); });
    await t.settle();
    expect(answer!.status).toBe(200);
    expect(t.turns).toEqual([]);
    await (await t.says("Go on with May."))();
    await t.settle();
    expect(t.turns).toHaveLength(1);
    expect(t.turns[0]).toContain("Go on with May.");
  }, 120_000);

  const gates: (() => void)[] = [], servers: (() => Promise<void>)[] = [];
  afterEach(async () => { for (const open of gates.splice(0)) open(); for (const end of servers.splice(0)) await end(); });
  function gate() { let open!: () => void; const shut = new Promise<void>(resolve => { open = resolve; }); gates.push(open); return { shut, open }; }
  /** The first start fell, and the server's new one is as far as `stage` says. */
  async function newStart(t: Task, start: typeof starts[number], stage: "waiting" | "queued" | "starting" | "opening" | "working") {
    const hold = gate();
    if (stage !== "waiting") t.held.set(stage === "queued" ? "opening" : stage, hold.shut);
    if (stage === "queued") {
      await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
      await t.db.insert(issues).values({ id: t.busy, companyId: t.companyId, title: "Another task", status: "in_progress", assigneeAgentId: t.agentId,
        responsibleUserId: t.person, createdByUserId: t.person });
    }
    // Another task's run takes the agent's only place, so the new start has to wait in line.
    await inTheGap(t, await t.wakes[start](), async () => { if (stage === "queued") await t.heartbeat.wakeup(t.agentId, { source: "assignment", triggerDetail: "system",
      reason: "issue_assigned", payload: { issueId: t.busy }, contextSnapshot: { issueId: t.busy, taskId: t.busy, source: "issue.assignment" } }); }, stage === "waiting" ? "settled" : "going");
    const [fallen] = await t.runs();
    if (stage !== "waiting") {
      void t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
      await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.runs())[1]?.status; }, { timeout: 30_000 }).toBe(stage === "queued" ? "queued" : "running");
      if (stage === "working") await expect.poll(() => t.turns.length, { timeout: 30_000 }).toBe(1);
      if (stage === "opening") await expect.poll(() => t.opened.size, { timeout: 30_000 }).toBe(1);
    }
    return { fallen: fallen!, release: () => { t.held.clear(); hold.open(); } };
  }

  it.each((["codex", "pi_rpc"] as const).flatMap(provider => (["waiting", "queued", "starting", "opening"] as const).flatMap(stage =>
    (provider === "codex" ? starts : starts.slice(0, 1)).map(start => [stage, start, provider] as const))))(
    "a Stop that names the old start ends the new one, %s, after %s (%s)", async (stage, start, provider) => {
      const t = await task(provider), { fallen, release } = await newStart(t, start, stage);
      // The Stop waits for a session that is opening, so that one may open once the Stop is written down.
      const pressed = t.stop(fallen.id).then(answer => answer);
      if (stage === "opening") await expect.poll(async () => JSON.stringify((await t.runs())[1]!.resultJson), { timeout: 30_000 }).toMatch(/stop|cancel/i);
      else await pressed;
      release();
      const answer = await pressed;
      await t.settle();
      const facts = JSON.stringify({ stage, start, answer: [answer.status, answer.body?.error], runs: (await t.runs()).map(run => [run.status, run.errorCode]) });
      expect(t.turns, facts).toEqual([]);
      // A Stop on a session that is opening can be recorded first and carried out later (409), also when it names that run itself.
      // That run then ends as failed, and its message isn't given back. Before that the Stop ends the run at once.
      if (stage === "opening") expect([200, 409], facts).toContain(answer.status);
      else {
        expect(answer.status, facts).toBe(200);
        expect((await t.runs()).map(run => run.status), facts).toEqual(["failed", "cancelled"]);
        if (start === "a person's comment") expect(answer.body.resultJson.personStop.returned).toEqual([fallen.contextSnapshot!.wakeCommentId]);
      }
      await (await t.says("Go on with May."))();
      await t.settle();
      expect(t.turns, facts).toEqual([expect.stringContaining("Go on with May.")]);
    }, 120_000);

  it.each(["task", "run page"] as const)("a late Stop leaves a Retry from the %s on the queued replacement", async where => {
    const t = await task();
    const { fallen, release } = await newStart(t, "a person's comment", "queued");
    const queued = (await t.runs())[1]!;
    try {
      const board = request(t.app);
      if (where === "task") {
        await board.post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: queued.id, idempotencyKey: randomUUID() }).expect(202);
      } else {
        await board.post(`/api/agents/${t.agentId}/wakeup`).send({
          source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run", failedRunId: fallen.id,
        }).expect(202);
      }
      expect((await t.stop(fallen.id)).status).toBe(200);
    } finally {
      release();
    }
    await t.settle();
    expect((await t.runs()).map(run => [run.id, run.status])).toEqual([[fallen.id, "failed"], [queued.id, "succeeded"]]);
    expect(t.turns).toHaveLength(1);
  }, 120_000);

  it("a Stop while the server is writing the new start down ends that one, too", async () => {
    const t = await task(), hold = await (t.db as unknown as { $client: Client }).$client.reserve();
    await t.db.execute(sql.raw(`create or replace function hold_the_new_start() returns trigger as $$ begin
      perform pg_advisory_xact_lock_shared(40003); return new; end $$ language plpgsql`));
    await t.db.execute(sql.raw(`create or replace trigger hold_the_new_start before insert on heartbeat_runs for each row
      when (new.retry_of_run_id is not null) execute function hold_the_new_start()`));
    const waiting = async (what: ReturnType<typeof sql>) => (await t.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
      and wait_event_type = 'Lock' and ${what}`)).length;
    try {
      await hold.unsafe("begin"); await hold.unsafe("select pg_advisory_xact_lock(40003)");
      await inTheGap(t, await t.wakes["a person's comment"](), async () => undefined, "held");
      await expect.poll(() => waiting(sql`wait_event = 'advisory'`), { timeout: 30_000 }).toBe(1);
      const [fallen] = await t.runs(), pressed = t.stop(fallen!.id);
      await expect.poll(() => waiting(sql`wait_event <> 'advisory'`), { timeout: 30_000 }).toBeGreaterThan(0);
      await hold.unsafe("rollback");
      const answer = await pressed;
      await t.settle();
      expect(answer.status).toBe(200);
      expect(t.turns).toEqual([]);
      expect((await t.runs()).map(run => run.status)).toEqual(["failed", "cancelled"]);
    } finally {
      await hold.unsafe("rollback").catch(() => undefined); hold.release();
      await t.db.execute(sql.raw(`drop trigger hold_the_new_start on heartbeat_runs`));
    }
  }, 120_000);

  // The page reads a start that is still running. Before the Stop is written down, that start falls, and the server's new one is as far as `stage` says.
  it.each((["codex", "pi_rpc"] as const).flatMap(provider => (["planned", "opening", "working"] as const).map(stage => [stage, provider] as const)))(
    "a Stop pressed just before the start falls ends the new one, %s, too (%s), when several servers share the work", async (stage, provider) => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      try {
        const t = await task(provider), pressed = gate(), fell = gate(), hold = gate();
        beforeStopIsWritten.wait = async () => { beforeStopIsWritten.wait = async () => {}; pressed.open(); await fell.shut; };
        t.held.set("checkout", pressed.shut);
        let answer!: Promise<{ status: number }>;
        await inTheGap(t, async () => {
          await (await t.wakes["a person's comment"]())();
          await expect.poll(async () => (await t.runs())[0]?.executionStage, { timeout: 30_000 }).toBe("preparing");
          answer = t.stop((await t.runs())[0]!.id);
        }, async () => undefined, stage === "planned" ? "settled" : "going");
        expect((await t.runs())[0]!.status).toBe("failed");
        if (stage === "planned") expect((await t.runs())[1]!.status).toBe("scheduled_retry");
        else {
          t.held.clear();
          t.held.set(stage, hold.shut);
          void t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
          await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return stage === "opening" ? t.opened.size : t.turns.length; }, { timeout: 30_000 }).toBe(1);
        }
        fell.open();
        // The Stop waits for a session that is opening or a turn that is ending, so those go on once it is written down.
        if (stage === "planned") await answer;
        else await expect.poll(async () => JSON.stringify((await t.runs())[1]!.resultJson), { timeout: 20_000 }).toMatch(/stop|cancel/i);
        t.held.clear(); hold.open();
        const { status } = await answer;
        await t.settle();
        const facts = JSON.stringify({ status, runs: (await t.runs()).map(run => [run.status, run.errorCode]), turns: t.turns.length });
        expect([200, 202, 409], facts).toContain(status);
        if (stage === "planned") expect(status, facts).toBe(200);
        expect(t.turns, facts).toHaveLength(stage === "working" ? 1 : 0);
        expect((await t.runs())[1]!.status, facts).not.toBe("succeeded");
      } finally { vi.unstubAllEnvs(); }
    }, 120_000);

  it.each((["codex", "pi_rpc"] as const).flatMap(provider =>
    (["starting", "opening", "working"] as const).map(stage => ({ stage, provider }))))(
    "Stop follows a repository failure to its $stage replacement ($provider)", async ({ provider, stage }) => {
      const t = await task(provider, true), hold = gate();
      await (await t.wakes["a person's comment"]())();
      await expect.poll(async () => (await t.runs())[1]?.status, { timeout: 30_000 }).toBe("scheduled_retry");
      await t.heartbeat.drainActiveRunExecutions();
      const [failed] = await t.runs();
      expect(failed?.errorCode).toBe("repository_catalog_unavailable");
      t.held.set(stage, hold.shut);
      void t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
      await expect.poll(async () => {
        await t.heartbeat.resumeQueuedRuns();
        return stage === "working" ? t.turns.length : stage === "opening" ? t.opened.size : Number((await t.runs())[1]?.status === "running");
      }, { timeout: 30_000 }).toBe(1);
      const pressed = t.stop(failed!.id);
      // A Pi press is pending until its owner interrupts or starts cancelling.
      // Don't let a simulated normal completion beat the cancellation we are testing.
      let answered = false;
      void pressed.then(() => { answered = true; });
      await expect.poll(async () => {
        const result = (await t.runs())[1]?.resultJson;
        return answered || !!result?.executionCancellation || !!result?.nativeCancellation || !!result?.startupCancellation;
      }, { timeout: 20_000 }).toBe(true);
      t.held.clear();
      hold.open();
      expect([200, 202, 409]).toContain((await pressed).status);
      await t.settle();
      expect((await t.runs())[1]!.status).not.toBe("succeeded");
      expect(t.turns).toHaveLength(stage === "working" ? 1 : 0);
    }, 120_000);

  it("a redirected Stop retains the first press time when the replacement is working", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    try {
      const t = await task("pi_rpc"), pressed = gate(), fell = gate(), hold = gate();
      beforeStopIsWritten.wait = async () => { beforeStopIsWritten.wait = async () => {}; pressed.open(); await fell.shut; };
      t.held.set("checkout", pressed.shut);
      let answer!: ReturnType<typeof t.stop>;
      await inTheGap(t, async () => {
        await (await t.wakes["a person's comment"]())();
        await expect.poll(async () => (await t.runs())[0]?.executionStage, { timeout: 30_000 }).toBe("preparing");
        answer = t.stop((await t.runs())[0]!.id);
      }, async () => undefined, "going");
      t.held.clear();
      t.held.set("working", hold.shut);
      void t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
      await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return t.turns.length; }, { timeout: 30_000 }).toBe(1);
      const late = "Do May instead.";
      await (await t.says(late))();
      fell.open();
      await expect.poll(async () => (await t.runs())[1]!.resultJson?.executionCancellation, { timeout: 20_000 }).toBeTruthy();
      t.held.clear();
      hold.open();
      await answer;
      await t.settle();
      const [, replacement] = await t.runs();
      const [stamp] = await t.db.execute(sql`select (r.result_json#>>'{personStop,requestedAt}')::timestamptz < c.created_at as earlier
        from heartbeat_runs r join issue_comments c on c.issue_id = r.issue_id and c.company_id = r.company_id
        where r.id = ${replacement!.id} and c.body = ${late}`);
      expect(stamp?.earlier).toBe(true);
    } finally { vi.unstubAllEnvs(); }
  }, 120_000);

  it("a Stop that names the old start ends the new one's turn at work", async () => {
    const t = await task(), { fallen, release } = await newStart(t, "a person's comment", "working");
    const pressed = t.stop(fallen.id);
    const next = (await t.runs())[1]!;
    await expect.poll(async () => JSON.stringify((await t.runs())[1]!.resultJson), { timeout: 30_000 }).toMatch(/cancel/i);
    release();
    const answer = await pressed;
    await t.settle();
    const facts = JSON.stringify({ answer: [answer.status, answer.body?.id === next.id, answer.body?.status, answer.body?.error], runs: (await t.runs()).map(run => [run.status, run.errorCode, Object.keys(run.resultJson ?? {}).filter(key => /stop|cancel/i.test(key))]) });
    expect(answer.status, facts).toBe(200);
    expect(t.turns, facts).toHaveLength(1);
    expect((await t.runs())[1]!.status, facts).toBe("cancelled");
  }, 120_000);

  it("a Stop that names the first of two fallen starts ends the third one", async () => {
    const t = await task();
    await inTheGap(t, await t.wakes["a person's comment"](), async () => undefined, "going", 2);
    await t.heartbeat.drainActiveRunExecutions();
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    const before = await t.runs();
    expect(before.map(run => run.status)).toEqual(["failed", "failed", "scheduled_retry"]);
    const answer = await t.stop(before[0]!.id);
    await t.db.execute(sql.raw(`drop trigger end_first_start on issues`));
    await t.settle();
    expect(answer.status).toBe(200);
    expect(answer.body.resultJson.personStop.returned).toEqual([before[0]!.contextSnapshot!.wakeCommentId]);
    expect(t.turns).toEqual([]);
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "failed", "cancelled"]);
  }, 120_000);

  it.each(["waiting", "queued"] as const)("a message that joined the new start, %s, comes back with the first one", async stage => {
    const t = await task(), { fallen, release } = await newStart(t, "a person's comment", stage);
    await (await t.says("And May, please."))();
    const sent = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt))).map(comment => comment.id);
    const answer = await t.stop(fallen.id);
    release();
    await t.settle();
    const facts = JSON.stringify({ sent, returned: answer.body.resultJson?.personStop?.returned, runs: (await t.runs()).map(run => [run.status, run.retryOfRunId, run.resultJson?.personStop]) });
    expect(answer.status).toBe(200);
    expect(t.turns, facts).toEqual([]);
    expect(answer.body.resultJson.personStop.returned, facts).toEqual(sent);
  }, 120_000);

  it.each(["waiting", "opening"] as const)("a Stop from an old page leaves the person's own Retry alone, %s", async stage => {
    const t = await task();
    await inTheGap(t, await t.wakes["a person's comment"](), async () => undefined);
    const hold = gate(), [fallen] = await t.runs();
    t.held.set("opening", hold.shut);
    await t.heartbeat.retryScheduledRetryNow({ issueId: t.issueId, actor: { actorType: "user", actorId: t.person } });
    if (stage === "opening") {
      await t.heartbeat.resumeQueuedRuns();
      await expect.poll(() => t.opened.size, { timeout: 30_000 }).toBe(1);
    }
    const answer = await t.stop(fallen!.id);
    t.held.clear(); hold.open();
    await t.settle();
    expect(t.turns).toHaveLength(1);
    expect(answer.body.resultJson?.personStop).toBeUndefined();
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "succeeded"]);
  }, 120_000);

  it.each(["waiting", "queued", "starting"] as const)("the Stop holds although the server that took it ends right after it, %s", async stage => {
    const t = await task(), { fallen, release } = await newStart(t, "a person's comment", stage);
    // Only what the Stop writes down at once, without the cancellation that follows it.
    await settleStartupStop(t.db, fallen, { pressedAt: new Date().toISOString(), userId: t.person }, undefined, true);
    release();
    await t.settle();
    const facts = JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode]));
    expect(t.turns, facts).toEqual([]);
  }, 120_000);

  it("a late Stop on the old start changes nothing once the new one is done", async () => {
    const t = await task();
    await inTheGap(t, await t.wakes["a booked check"](), async () => undefined);
    await t.settle();
    const before = await t.runs();
    expect((await t.stop(before[0]!.id)).status).toBe(200);
    expect((await t.runs()).map(run => [run.status, run.resultJson?.personStop])).toEqual(before.map(run => [run.status, undefined]));
    expect(t.turns).toHaveLength(1);
  }, 120_000);
});
