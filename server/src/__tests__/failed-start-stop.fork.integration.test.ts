// Fork: a person presses Stop between a run's failed start and the next try's first turn. Every start here really fails: a queued
// run goes through its own setup, and the environment driver gives one of the answers that a provider, a repository or a plugin
// gives. The press goes through the real Stop route on a second server of the same database. Every case also holds when the servers
// share the work: run this file with PAPERCLIP_CROSS_PROCESS_WORK=true.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { RepositoryBusyError } from "@paperclipai/adapter-utils/repository-lock";
import { agents, authUsers, chatActions, chatEndpoints, companies, companyMemberships, controllerInstances, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issueRecoveryActions, issues, issueThreadInteractions, runEventsDb } from "@paperclipai/db";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { HttpError } from "../errors.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { sidebarBadgeRoutes } from "../routes/sidebar-badges.js";
import { boardAuthService } from "../services/board-auth.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { crossProcessWorkEnabled } from "../services/cross-process-work.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { RepositoryCatalogUnavailableError } from "../services/repository-catalog-unavailable-error.js";
import { registerRunStartHandover } from "../services/run-start-handover.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { createChatChannelHarness } from "./chat-channels/harness.js";
import { makeMessage, makeThread } from "./chat-channels/providers.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess } from "./helpers/route-test-harness.js";

type Db = ReturnType<typeof createDb>;
/** What the environment driver does with one start: it waits for `before`, and then refuses it or, without an error, lets it go on. */
type Answer = { error?: () => Error; before?: () => Promise<unknown> };

/** What stands between the task and its first turn, by the code that the failed run gets. */
const FAILURES: Record<string, () => Error> = {
  environment_provider_unavailable: () => new JsonRpcCallError({ code: -32000, message: "Sandbox creation failed (HTTP 502)",
    data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { httpStatus: 502 } } }),
  workspace_repository_busy: () => new RepositoryBusyError(1_000),
  repository_catalog_unavailable: () => new RepositoryCatalogUnavailableError(),
  remote_workspace_authority_changed: () => new Error("remote_workspace_authority_changed"),
  plugin_workspace_lifecycle_changed: () => new HttpError(409, "The workspace changed", { code: "plugin_workspace_lifecycle_changed" }),
  setup_failed: () => new Error("The workspace could not be prepared"),
};
const RETRIED = Object.keys(FAILURES).filter(code => code !== "setup_failed");
const outage = FAILURES.environment_provider_unavailable!;
const GATE = 7_311;
/** Whether a server leaves new starts to its replacement. */
const handover = (isYielding: boolean) => ({ isYielding: () => isYielding, refreshIfStale: () => null });
/** The server that answers the person starts nothing itself. */
const answering = { ...handover(true), isLeavingRunStarts: () => true, isActive: () => true, admitsDispatch: () => true, subscribe: () => () => {} } as never;
/** Servers that share the work start a run only while their own row says that they may. A server keeps its row from its start on. */
async function mayStartRuns(db: Db) {
  const until = new Date(Date.now() + 3_600_000);
  if (crossProcessWorkEnabled()) await db.insert(controllerInstances).values({ bootId: currentControllerBootId(), processSpace: "test", pid: process.pid,
    leaseExpiresAt: until, dispatchingAt: new Date(), dispatchLeaseExpiresAt: until }).onConflictDoNothing();
}
/** A start waits at `before` from `entered` on, until `go`. */
function pause() {
  const entered = Promise.withResolvers<void>(), gone = Promise.withResolvers<void>();
  return { entered: entered.promise, go: () => gone.resolve(), before: () => { entered.resolve(); return gone.promise; } };
}

/** The server's environments. Each start of this company takes the next of `answers` first. */
function environmentsOf(db: Db, companyId: string, answers: Answer[]) {
  const local = environmentRuntimeService(db).getDriver("local")!;
  return environmentRuntimeService(db, { drivers: [{ ...local,
    async acquireRunLease(input) {
      const answer = input.companyId === companyId ? answers.shift() : undefined;
      await answer?.before?.();
      if (answer?.error) throw answer.error();
      return local.acquireRunLease(input);
    } }] });
}

describeEmbeddedPostgres("Stop between a failed start and the next try's first turn", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  /** Two servers: one starts the runs, the other one answers the person. */
  let starting: Db, asked: Db;
  /** The test's own connection. */
  let watch: Db;
  const app = express(), server = createServer(app);
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("failed-start-stop-");
    starting = createDb(temporary.connectionString, { maxConnections: 8, applicationName: "starting" });
    asked = createDb(temporary.connectionString, { maxConnections: 8, applicationName: "asked" });
    watch = createDb(temporary.connectionString, { maxConnections: 3, applicationName: "watch" });
    // A server writes its run events through a pool of its own. That one goes by the server's name here too.
    for (const [server, name] of [[starting, "starting"], [asked, "asked"]] as const) runEventsDb(server).$client.options.connection.application_name = name;
    // A server waits at a named point for as long as the test holds the gate. The statement trigger locks no row by itself:
    // - failed: the start's end is saved, and nothing has been decided about the next try. No lock is held;
    // - booking: the next try is being saved, under the locks of the task and the failed run;
    // - booked: the next try is saved, and the failed run still has to release the task. No lock is held;
    // - stopping: the Stop is being saved, under the locks of the task and the run. An earlier write of the press takes none.
    // - choosing: a try that is choosing its runtime has written its run in this transaction, and is about to write it again.
    await asked.execute(sql.raw(`
      create table held_point (point text not null, server text not null, company_id uuid not null);
      create function hold_point() returns trigger language plpgsql as $$ begin
        if exists (select 1 from held_point held where held.point = tg_argv[0] and held.server = current_setting('application_name')
            and (held.point not in ('failed', 'booked') or exists (select 1 from heartbeat_runs run where run.company_id = held.company_id
              and run.status = any(case held.point when 'booked' then array['scheduled_retry'] else array['failed', 'interrupted'] end)
              and run.xmin is distinct from pg_current_xact_id_if_assigned()::xid))
            and (held.point <> 'stopping' or exists (select 1 from pg_locks taken where taken.pid = pg_backend_pid()
              and taken.relation = 'issues'::regclass and taken.mode = 'RowShareLock'))
            and (held.point <> 'choosing' or exists (select 1 from heartbeat_runs run where run.company_id = held.company_id
              and run.status = 'running' and pg_xact_status(run.xmin::text::xid8) = 'in progress'))) then
          perform pg_advisory_xact_lock(${GATE});
        end if;
        return null;
      end $$;
      create trigger hold_failed before insert on heartbeat_run_events for each statement execute function hold_point('failed');
      create trigger hold_booked before insert on heartbeat_run_events for each statement execute function hold_point('booked');
      create trigger hold_booking before insert on heartbeat_runs for each statement execute function hold_point('booking');
      create trigger hold_stopping before update on heartbeat_runs for each statement execute function hold_point('stopping');
      create trigger hold_claiming before update of status on heartbeat_runs for each statement execute function hold_point('claiming');
      create trigger hold_choosing before update on heartbeat_runs for each statement execute function hold_point('choosing');`));
    await mayStartRuns(starting);
    registerRunStartHandover(answering);
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    app.use(express.json(), actorMiddleware(asked, { deploymentMode: "authenticated" }));
    app.use("/api", agentRoutes(asked), sidebarBadgeRoutes(asked), issueRoutes(asked, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), randomUUID())))));
    app.use(errorHandler);
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await new Promise<void>(resolve => server.close(() => resolve()));
    vi.unstubAllEnvs();
    registerRunStartHandover(null);
    await starting?.$client.end({ timeout: 1 });
    await asked?.$client.end({ timeout: 1 });
    await watch?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  /** A card that the agent left for the person, as the page answers it. */
  const cards = {
    ask_user_questions: { answer: "respond", payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [{ id: "a", label: "A" }] }] },
      body: { answers: [{ questionId: "q", optionIds: ["a"] }] } },
    request_confirmation: { answer: "accept", payload: { version: 1, prompt: "Shall I go on?" }, body: {} },
  };
  async function task(options: { message?: boolean; pi?: boolean; card?: keyof typeof cards; reviewer?: boolean } = {}) {
    const { companyId, userId } = await seedCompanyWithBoardAccess(asked, "Start");
    const agentId = randomUUID(), issueId = randomUUID();
    await asked.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await asked.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    // Leave a real disposition. A process that only prints would cause an unrelated issue_disposition_repair run.
    const finish = `console.log("task-turn");
      fetch("http://127.0.0.1:${(server.address() as AddressInfo).port}/api/issues/${issueId}", {
        method: "PATCH", headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY,
          "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID, "content-type": "application/json" },
        body: JSON.stringify({ status: "done" })
      }).then(response => { if (!response.ok) throw Error("Completion failed: " + response.status); });`;
    await asked.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", ...(options.pi
      ? { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } }
      : { adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", finish], cwd: process.cwd() } }) });
    await asked.insert(issues).values({ id: issueId, companyId, title: "Read the report", status: options.message || options.card ? "in_progress" : "todo",
      assigneeAgentId: agentId, responsibleUserId: userId, createdByUserId: userId });
    const reviewerId = randomUUID(), cardId = randomUUID(), card = options.card && cards[options.card];
    if (card) await asked.insert(issueThreadInteractions).values({ id: cardId, companyId, issueId, kind: options.card!, status: "pending",
      continuationPolicy: "wake_assignee", createdByAgentId: agentId, payload: card.payload as never });
    if (options.reviewer) {
      await asked.insert(agents).values({ id: reviewerId, companyId, name: "Reviewer", status: "idle", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e", "console.log('task-turn')"], cwd: process.cwd() } });
      await asked.update(issues).set({ status: "in_review", executionState: { status: "pending", currentStageId: randomUUID(), currentStageIndex: 0,
        currentStageType: "review", currentParticipant: { type: "agent", agentId: reviewerId, userId: null },
        returnAssignee: { type: "agent", agentId, userId: null }, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null } }).where(eq(issues.id, issueId));
    }
    const { token } = await boardAuthService(asked).createNamedBoardApiKey({ companyId, userId, name: "Owner" });
    const board = request.agent(app).set("Authorization", `Bearer ${token}`);

    const answers: Answer[] = [];
    const environmentRuntime = environmentsOf(starting, companyId, answers);
    // These Pi races stop at selection. Count starts here, not provider turns (the companion Runner suite
    // counts turn/start). Stop the new Retry there too: throwing would create another recoverable failure.
    let piStarts = 0, choosing: (() => Promise<unknown>) | undefined;
    const heartbeat = heartbeatService(starting, { environmentRuntime, runStartHandover: handover(false), ...(options.pi ? {
      beforeNativeRuntimeSelection: async runId => {
        if ((await runs()).find(run => run.id === runId)?.resultJson?.startupCancellation) return;
        const chosen = choosing;
        choosing = undefined;
        if (chosen) { await chosen(); return; }
        piStarts += 1;
        await press(runId).expect(200);
      } } : {}) });
    /** The same server once it leaves every new start to its replacement: it still puts a due retry in line. */
    const leaving = heartbeatService(starting, { environmentRuntime, runStartHandover: handover(true) });

    const runs = () => asked.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));
    const turns = async () => piStarts + (await runs()).filter(run => run.stdoutExcerpt?.includes("task-turn")).length;
    const settle = async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
    /** The task's next try is due now: `server` puts it in line. */
    const due = async (server = heartbeat) => {
      const now = new Date();
      await watch.update(heartbeatRuns).set({ scheduledRetryAt: now }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "scheduled_retry")));
      await server.promoteDueScheduledRetries(now);
    };
    /** Asks for a run by an assignment or by the person's message, and starts it. It can still be on its way when this returns. */
    const start = async (...given: Answer[]) => {
      answers.push(...given);
      const before = (await runs()).length;
      const reason = options.reviewer ? "execution_review_requested" : "issue_assigned";
      if (options.message) await message("Please read it");
      else if (card) await board.post(`/api/issues/${issueId}/interactions/${cardId}/${card.answer}`).send(card.body).expect(200);
      else await heartbeat.wakeup(options.reviewer ? reviewerId : agentId, { source: "assignment", triggerDetail: "system", reason, payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: reason }, requestedByActorType: "user", requestedByActorId: userId });
      await expect.poll(async () => (await runs()).length, { timeout: 30_000 }).toBeGreaterThan(before);
      await heartbeat.resumeQueuedRuns();
    };
    const message = async (body: string) => (await board.post(`/api/issues/${issueId}/comments`).send({ body }).expect(201)).body.id as string;
    const press = (runId: string) => board.post(`/api/heartbeat-runs/${runId}/cancel`).send({});
    /** Everything that starts work by itself: the sweeps, a due retry and the queue. Hours have passed since the task's last run. */
    const recover = async () => {
      for (let pass = 0; pass < 2; pass += 1) {
        await settle();
        await watch.execute(sql`update heartbeat_runs set created_at = created_at - interval '3 hours', started_at = started_at - interval '3 hours',
          finished_at = finished_at - interval '3 hours', updated_at = updated_at - interval '3 hours'
          where company_id = ${companyId} and finished_at is not null`);
        await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
        await heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
        await due();
        await settle();
      }
    };
    const page = async () => (await board.get(`/api/issues/${issueId}`).expect(200)).body;
    const holds = () => asked.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      inArray(issueRecoveryActions.status, ["active", "escalated"])));
    const notes = async () => (await asked.select().from(issueComments).where(eq(issueComments.issueId, issueId)))
      .filter(comment => comment.authorType === "system").map(comment => comment.body);
    const retry = async (observedRunId: string) => {
      const before = await turns();
      await board.post(`/api/issues/${issueId}/retry`).send({ observedRunId, idempotencyKey: randomUUID() }).expect(202);
      await settle();
      return await turns() - before;
    };
    /** The task waits for the person: no turn, no failure, and the Stop notice whose Retry starts a run. `notice` false: the Stop ended
     * the start itself, so the page is as silent as after any Stop of a start, and Retry's route still starts a run. */
    const waitsForPerson = async (status = "in_progress", notice = true) => {
      await recover();
      const seen = await page();
      expect({ turns: await turns(), status: seen.status, holds: (await holds()).map(hold => hold.cause), notes: await notes(),
        blocker: seen.executionBlocker ?? null }).toEqual({ turns: 0, status, holds: [], notes: [], blocker: null });
      const newest = (await runs()).at(-1)!;
      expect(seen.interruption).toMatchObject({ observedRunId: newest.id, ...(notice
        ? { state: "waiting_for_user", responsibility: "user", canRetry: true, stoppedContinuation: { userId } } : { state: "resolved", canRetry: false }) });
      // Neither the agent nor the Inbox reports a failure.
      expect((await asked.select().from(agents).where(eq(agents.id, agentId)))[0]).toMatchObject({ status: "idle", errorReason: null });
      const failures = await board.get(`/api/companies/${companyId}/heartbeat-runs?summary=true&latestFailuresOnly=true`).expect(200);
      const badges = await board.get(`/api/companies/${companyId}/sidebar-badges`).expect(200);
      expect({ failures: failures.body, failedRuns: badges.body.failedRuns }).toEqual({ failures: [], failedRuns: 0 });
      expect(await retry(newest.id)).toBe(1);
    };
    return { board, companyId, issueId, agentId, userId, answers, start, message, press, runs, turns, settle, recover, page, holds, notes, retry,
      waitsForPerson, heartbeat, leaving, due, letChoose: (before: () => Promise<unknown>) => { choosing = before; } };
  }

  const advisoryWaiter = () => expect.poll(async () => (await watch.execute(sql`select 1 from pg_locks where locktype = 'advisory' and not granted`)).length,
    { timeout: 30_000 }).toBeGreaterThan(0);
  /** `server` waits for a row that another one holds, not at the gate. */
  const waitsForRow = (server: "starting" | "asked") => expect.poll(async () => (await watch.execute(sql`select 1 from pg_stat_activity
    where application_name = ${server} and wait_event_type = 'Lock' and wait_event <> 'advisory'`)).length, { timeout: 30_000 }).toBeGreaterThan(0);

  type Task = Awaited<ReturnType<typeof task>>;
  /** Holds `server` at `point` once `reach` has brought it there, for as long as `during` takes. */
  async function holdAt(point: "failed" | "booking" | "booked" | "stopping" | "choosing" | "claiming", server: "starting" | "asked", companyId: string, reach: () => unknown,
    during: () => Promise<unknown>) {
    try {
      await watch.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(${GATE})`);
        await watch.execute(sql`insert into held_point (point, server, company_id) values (${point}, ${server}, ${companyId})`);
        await reach();
        await advisoryWaiter();
        await during();
      });
    } finally { await watch.execute(sql`delete from held_point`); }
  }
  /** The task's first start fails with `error`. Runs `during` while the starting server waits at `point`. */
  async function failAndHold(t: Task, error: () => Error, point: "failed" | "booking" | "booked", during: (failedRunId: string) => Promise<unknown>) {
    const { entered, go, before } = pause();
    await t.start({ error, before });
    await entered;
    try { await holdAt(point, "starting", t.companyId, go, async () => during((await t.runs())[0]!.id)); } finally { go(); }
  }
  it.each(["a second message", "a completed child"] as const)(
    "a Stop before booking still returns the failed input behind %s", async origin => {
      const t = await task({ message: true });
      let original: unknown;
      await failAndHold(t, outage, "failed", async failedRunId => {
        original = (await t.runs())[0]!.contextSnapshot?.wakeCommentId;
        expect(original).toBeTruthy();
        if (origin === "a second message") await t.message("Also check page two");
        else await t.leaving.wakeup(t.agentId, { source: "automation", triggerDetail: "system",
          reason: "issue_children_completed", requestedByActorType: "system", payload: { issueId: t.issueId },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_children_completed" } });
        await expect.poll(async () => (await t.runs()).length, { timeout: 10_000 }).toBe(2);
        await t.press(failedRunId).expect(200);
      });
      await t.heartbeat.drainActiveRunExecutions();
      await t.due();
      await t.settle();
      const [failed, other, ...extra] = await t.runs();
      expect(failed!.resultJson?.personStop).toMatchObject({ returned: [original], userId: t.userId });
      expect(other!.status).toBe("succeeded");
      expect(await t.turns()).toBe(1);
      expect(extra.filter(run => run.retryOfRunId === failed!.id)).toEqual([]);
    }, 60_000);

  const kinds = [{ woken: "an assignment", options: {} }, { woken: "a message", options: { message: true } }];
  /** Puts the next try where the Stop finds it. */
  const places: Record<string, (t: Task) => Promise<unknown>> = {
    booked: async () => {},
    "in line": async t => { await t.due(t.leaving); },
  };

  it.each([...RETRIED, "setup_failed"])("keeps a Stop pressed before the next try is booked: %s", async code => {
    const t = await task();
    await failAndHold(t, FAILURES[code]!, "failed", async failedRunId => {
      expect(await t.runs()).toMatchObject([{ status: "failed", errorCode: code }]);
      await t.press(failedRunId).expect(200);
    });
    await t.waitsForPerson();
    expect((await t.runs())[0]!.status).toBe("failed");
  }, 60_000);

  it("the failure list and badge distinguish a Stop from a mark kept only for returned input", async () => {
    const t = await task();
    await failAndHold(t, outage, "failed", id => t.press(id).expect(200));
    await t.settle();
    const [failed] = await t.runs();
    expect(failed!.resultJson).toMatchObject({ executionRecovery: { kind: "bootstrap", providerWorkStarted: false } });
    for (const [personStop, count] of [
      [{ userId: t.userId }, 0],
      [{ beforeTurn: true, pending: ["press"] }, 0],
      [{ beforeTurn: true, pending: [] }, 1],
      [{ beforeTurn: true, pending: null }, 1],
    ] as const) {
      await watch.update(heartbeatRuns).set({ resultJson: { ...failed!.resultJson, personStop } }).where(eq(heartbeatRuns.id, failed!.id));
      const list = await t.board.get(`/api/companies/${t.companyId}/heartbeat-runs?summary=true&latestFailuresOnly=true`).expect(200);
      const badges = await t.board.get(`/api/companies/${t.companyId}/sidebar-badges`).expect(200);
      expect([list.body.length, badges.body.failedRuns], JSON.stringify(personStop)).toEqual([count, count]);
    }
  }, 60_000);

  it("keeps a Stop on the last try that the server makes by itself", async () => {
    const t = await task(), { entered, go, before } = pause();
    const changed = FAILURES.remote_workspace_authority_changed!;
    await t.start({ error: changed }, { error: changed, before });
    await t.heartbeat.drainActiveRunExecutions();
    const next = (await t.runs())[1]!;
    await watch.update(heartbeatRuns).set({ scheduledRetryAttempt: 60, contextSnapshot: { ...next.contextSnapshot,
      executionRetryAccounting: { version: 1, failureRetries: 60, maxTurnContinuations: 0 } } }).where(eq(heartbeatRuns.id, next.id));
    await t.due();
    await t.heartbeat.resumeQueuedRuns();
    await entered;
    try { await holdAt("failed", "starting", t.companyId, go, () => t.press(next.id).expect(200)); } finally { go(); }
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "failed"]);
    await t.waitsForPerson();
  }, 60_000);

  it.each(kinds)("keeps a Stop that waits for the task while the next try is being booked, after $woken", async ({ options }) => {
    const t = await task(options);
    let pressed!: Promise<request.Response>;
    await failAndHold(t, outage, "booking", async failedRunId => {
      pressed = Promise.resolve(t.press(failedRunId));
      await waitsForRow("asked");
      expect(await t.runs()).toHaveLength(1);
    });
    expect((await pressed).status).toBe(200);
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "cancelled"]);
    await t.waitsForPerson();
  }, 60_000);

  it.each(kinds.flatMap(kind => ["failed run", "next try"].map(name => ({ ...kind, name }))))(
    "keeps a Stop that names the $name while the failed run still has to release the task, after $woken", async ({ options, name }) => {
      const t = await task(options);
      await failAndHold(t, FAILURES.repository_catalog_unavailable!, "booked", async failedRunId => {
        const next = (await t.runs())[1];
        expect(next).toMatchObject({ status: "scheduled_retry" });
        await t.press(name === "failed run" ? failedRunId : next!.id).expect(200);
      });
      await t.heartbeat.drainActiveRunExecutions();
      expect((await t.runs()).map(run => run.status)).toEqual(["failed", "cancelled"]);
      await t.waitsForPerson();
    }, 60_000);

  it.each(Object.keys(cards) as Array<keyof typeof cards>)("keeps a Stop on the failed start that an answered card asked for: %s", async card => {
    const t = await task({ card });
    await failAndHold(t, outage, "failed", failedRunId => t.press(failedRunId).expect(200));
    await t.waitsForPerson();
  }, 60_000);

  // The answer stays with the task until its author writes or presses Retry (person-stop-answer-hold.ts). It starts nothing, so the page
  // promises nothing for it and names no failure. A Stop of the start itself is as quiet as any other one.
  it.each([["while the start is preparing", null], ["before the next try is booked", "notice"], ["once the next try is booked", "notice"]] as const)(
    "says what a Stop leaves of a start that carried the person's answer: %s", async (moment, notice) => {
      const t = await task({ card: "ask_user_questions" }), { entered, go, before } = pause();
      if (moment === "before the next try is booked") await failAndHold(t, outage, "failed", failedRunId => t.press(failedRunId).expect(200));
      else {
        await t.start(notice ? { error: outage } : { before });
        if (notice) await t.heartbeat.drainActiveRunExecutions(); else await entered;
        try { await t.press((await t.runs())[0]!.id).expect(200); } finally { go(); }
      }
      await t.settle();
      const stopped = (await t.runs()).at(-1)!;
      const says = async () => expect((await t.page()).interruption).toMatchObject({ observedRunId: stopped.id, ...(notice
        ? { state: "waiting_for_user", responsibility: "user", canRetry: true, stoppedContinuation: { userId: t.userId } } : { state: "resolved", canRetry: false }) });
      /** The answer's own row, which says what brings it to the agent. */
      const saved = async () => expect((await t.board.get(`/api/issues/${t.issueId}/queued-comments`).expect(200)).body.executionWait).toMatchObject({
        message: "Your answer is saved. The agent gets it when you send a message or continue the task." });
      await says();
      await saved();
      // A request counts as about to start only while it is fresh.
      await watch.execute(sql`update agent_wakeup_requests set requested_at = requested_at - interval '20 minutes' where company_id = ${t.companyId}`);
      await watch.execute(sql`update heartbeat_runs set created_at = created_at - interval '20 minutes', finished_at = finished_at - interval '20 minutes' where company_id = ${t.companyId}`);
      await says();
      await saved();
      expect(await t.turns()).toBe(0);
      await t.message("Please go on");
      await expect.poll(async () => (await t.page()).interruption?.state, { timeout: 30_000 }).toBe("working");
      await t.settle();
      expect(await t.turns()).toBe(1);
      expect((await t.runs()).at(-1)!.contextSnapshot).toMatchObject({ firstTurnQueuedInput: { answers: [{ text: expect.stringContaining("Which word?: A") }] } });
    }, 60_000);

  it.each(["before", "after"])("leaves the review where it is when a reviewer's failed start is stopped %s the next try is booked", async moment => {
    const t = await task({ reviewer: true });
    if (moment === "before") await failAndHold(t, outage, "failed", failedRunId => t.press(failedRunId).expect(200));
    else {
      await t.start({ error: outage });
      await t.heartbeat.drainActiveRunExecutions();
      await t.due(t.leaving);
      await t.press((await t.runs())[0]!.id).expect(200);
    }
    await t.recover();
    const seen = await t.page();
    expect({ turns: await t.turns(), status: seen.status, holds: await t.holds(), notes: await t.notes() }).toEqual({ turns: 0, status: "in_review", holds: [], notes: [] });
    // The task's Retry is for its assignee, so there is no notice that would offer it.
    expect(seen.interruption).toMatchObject({ canRetry: false });
    expect(seen.interruption.stoppedContinuation ?? null).toBeNull();
  }, 60_000);

  it("keeps a Stop on a start that a server interrupted when it shut down", async () => {
    const t = await task();
    const { entered, go, before } = pause();
    await t.start({ before });
    await entered;
    let leaving!: Promise<unknown>;
    try {
      await holdAt("failed", "starting", t.companyId, () => { leaving = t.heartbeat.drainRunningRunsForShutdown("SIGTERM"); }, async () => {
        const interrupted = await t.runs();
        expect(interrupted).toMatchObject([{ status: "interrupted", errorCode: "server_shutdown_interrupted" }, { status: "scheduled_retry" }]);
        await t.press(interrupted[0]!.id).expect(200);
      });
      await leaving;
    } finally { go(); }
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).map(run => run.status)).toEqual(["interrupted", "cancelled"]);
    await t.waitsForPerson();
  }, 60_000);

  it.each(["scheduled_retry", "queued"])("starts no turn after a Stop that the busy task did not let finish: %s", async place => {
    const t = await task();
    await t.start({ error: outage });
    await t.heartbeat.drainActiveRunExecutions();
    if (place === "queued") await t.due(t.leaving);
    const [failed, next] = await t.runs();
    expect(next!.status).toBe(place);
    // Another writer of the task keeps the cancellation out, not the Stop's own write.
    await watch.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, t.issueId)).for("key share");
      await t.press(failed!.id).expect(409);
    });
    expect((await t.runs())[1]!.status).toBe(place);
    await t.recover();
    expect(await t.turns()).toBe(0);
    await t.press(failed!.id).expect(200);
    await t.waitsForPerson();
  }, 60_000);

  it.each(kinds.flatMap(kind => Object.keys(places).flatMap(place => ["failed run", "next try"].map(name => ({ ...kind, place, name })))))(
    "keeps a Stop that names the $name while the next try is $place, after $woken", async ({ options, place, name }) => {
      const t = await task(options);
      await t.start({ error: outage });
      await t.heartbeat.drainActiveRunExecutions();
      await places[place]!(t);
      const [failed, next] = await t.runs();
      expect([failed!.status, next!.status]).toEqual(["failed", place === "booked" ? "scheduled_retry" : "queued"]);
      await t.press(name === "failed run" ? failed!.id : next!.id).expect(200);
      expect((await t.runs()).map(run => run.status)).toEqual(["failed", "cancelled"]);
      // A Stop on a run in line puts its task back in To do, as before.
      await t.waitsForPerson(place === "in line" && name === "next try" ? "todo" : "in_progress");
    }, 60_000);

  const adapters = [{ adapter: "process", pi: false }, { adapter: "Pi", pi: true }];
  it.each(kinds.flatMap(kind => adapters.flatMap(adapter => ["failed run", "next try"].map(name => ({ ...kind, ...adapter, name })))))(
    "keeps a Stop that names the $name while the next try is starting ($adapter), after $woken", async ({ options, pi, name }) => {
      const t = await task({ ...options, pi });
      const { entered, go, before } = pause();
      await t.start({ error: outage }, { before });
      await t.heartbeat.drainActiveRunExecutions();
      await t.due();
      await t.heartbeat.resumeQueuedRuns();
      await entered;
      const [failed, next] = await t.runs();
      expect([failed!.status, next!.status]).toEqual(["failed", "running"]);
      try { await t.press(name === "failed run" ? failed!.id : next!.id).expect(200); } finally { go(); }
      await t.heartbeat.drainActiveRunExecutions();
      expect((await t.runs()).map(run => run.status)).toEqual(["failed", "cancelled"]);
      await t.waitsForPerson();
    }, 60_000);

  it.each(kinds)("keeps a Stop that names the failed run while the next try is choosing its runtime, after $woken", async ({ options }) => {
    const t = await task({ ...options, pi: true });
    const { entered, go, before } = pause();
    await t.start({ error: outage });
    await t.heartbeat.drainActiveRunExecutions();
    t.letChoose(before);
    await t.due();
    await t.heartbeat.resumeQueuedRuns();
    await entered;
    let pressed!: Promise<request.Response>;
    try {
      // The try holds its own run, and its next write looks the failed one up. The Stop waits for the try, so it must not hold that one yet.
      await holdAt("choosing", "starting", t.companyId, go, async () => {
        pressed = Promise.resolve(t.press((await t.runs())[0]!.id));
        await waitsForRow("asked");
      });
    } finally { go(); }
    expect((await pressed).status).toBe(200);
    await t.heartbeat.drainActiveRunExecutions();
    await t.recover();
    const runs = await t.runs();
    expect({ runs: runs.map(run => run.status), turns: await t.turns() }).toEqual({ runs: ["failed", "cancelled"], turns: 0 });
    // The try has a runtime, so the page shows it as any run that was stopped then. Its Retry starts a run.
    expect((await t.page()).interruption).toMatchObject({ observedRunId: runs[1]!.id, canRetry: true });
    expect(await t.retry(runs[1]!.id)).toBe(1);
  }, 60_000);

  it.each(kinds)("waits for a continuation that is just being linked to the failed start, after $woken", async ({ options }) => {
    const t = await task(options);
    await t.start({ error: outage });
    await t.heartbeat.drainActiveRunExecutions();
    await t.due(t.leaving);
    const [failed, next] = await t.runs();
    // A recovery saves its continuation first. The transaction that links it to the failed start holds no lock of the task or of that start.
    await watch.update(heartbeatRuns).set({ retryOfRunId: null }).where(eq(heartbeatRuns.id, next!.id));
    let pressed!: Promise<request.Response>;
    await watch.transaction(async tx => {
      await tx.update(heartbeatRuns).set({ retryOfRunId: failed!.id }).where(eq(heartbeatRuns.id, next!.id));
      pressed = Promise.resolve(t.press(failed!.id));
      await waitsForRow("asked");
    });
    expect((await pressed).status).toBe(200);
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "cancelled"]);
    await t.waitsForPerson();
  }, 60_000);

  it.each([{ ...kinds[0]!, order: "right behind" }, { ...kinds[1]!, order: "right behind" }, { ...kinds[1]!, order: "just before" }])(
    "keeps a Stop that names the next try when that try starts $order it, after $woken", async ({ options, order }) => {
      const t = await task(options);
      const { go, before } = pause();
      await t.start({ error: outage }, { before });
      await t.heartbeat.drainActiveRunExecutions();
      await t.due(t.leaving);
      const next = (await t.runs())[1]!;
      let pressed!: Promise<request.Response>, started!: Promise<unknown>;
      try {
        if (order === "just before") {
          // Hold the claim after its sender check, while the run is still visibly queued.
          // Locking the task before that check can refuse the claim (FOR SHARE NOWAIT).
          await holdAt("claiming", "starting", t.companyId, () => { started = t.heartbeat.resumeQueuedRuns(); }, async () => {
            pressed = Promise.resolve(t.press(next.id));
            await waitsForRow("asked");
          });
        } else {
          await watch.transaction(async tx => {
            await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, t.issueId)).for("update");
            pressed = Promise.resolve(t.press(next.id));
            await waitsForRow("asked");
            started = t.heartbeat.resumeQueuedRuns();
            await waitsForRow("starting");
          });
        }
        expect((await pressed).status).toBe(200);
      } finally { go(); }
      await started;
      await t.heartbeat.drainActiveRunExecutions();
      // Right behind the Stop, the claim and the route's own cancellation race for the run. Either may come first; no turn may come.
      const replacement = (await t.runs())[1]!;
      if (order === "just before") expect(replacement.startedAt).not.toBeNull();
      // Only cancellation before claim returns a waiting task to To do.
      expect(replacement.status).toBe("cancelled");
      await t.waitsForPerson(replacement.startedAt ? "in_progress" : "todo");
    }, 60_000);

  it.each(kinds.flatMap(kind => adapters.flatMap(adapter => ["environment_provider_unavailable", "setup_failed"].map(code => ({ ...kind, ...adapter, code })))))(
    "keeps a Stop pressed while the start is preparing when its failure comes right behind it: $code ($adapter), after $woken", async ({ options, pi, code }) => {
      const t = await task({ ...options, pi });
      const { entered, go, before } = pause();
      await t.start({ error: FAILURES[code]!, before });
      await entered;
      const [run] = await t.runs();
      let pressed!: Promise<request.Response>;
      try {
        // The Stop holds the task while it is being saved. The failure waits right behind it, before the cancellation.
        await holdAt("stopping", "asked", t.companyId, () => { pressed = Promise.resolve(t.press(run!.id)); }, async () => {
          go();
          await waitsForRow("starting");
        });
      } finally { go(); }
      expect((await pressed).status).toBe(200);
      await t.heartbeat.drainActiveRunExecutions();
      // The server writes no failure over a Stop that is recorded already. The run ends as the Stop says.
      expect((await t.runs()).map(each => [each.status, each.errorCode])).toEqual([["cancelled", "cancelled"]]);
      await t.waitsForPerson("in_progress", false);
    }, 60_000);

  it.each(["scheduled_retry", "queued", "running"])("takes a Stop on an older failed start for the try that is next now: %s", async place => {
    const t = await task();
    const { entered, go, before } = pause();
    await t.start({ error: outage }, { error: outage }, { before });
    await t.heartbeat.drainActiveRunExecutions();
    await t.due();
    await t.settle();
    if (place !== "scheduled_retry") await t.due(place === "queued" ? t.leaving : t.heartbeat);
    if (place === "running") { await t.heartbeat.resumeQueuedRuns(); await entered; }
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "failed", place]);
    t.answers.length = 0;
    try { await t.press((await t.runs())[0]!.id).expect(200); } finally { go(); }
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "failed", "cancelled"]);
    await t.waitsForPerson();
  }, 60_000);

  it("retries by itself without a Stop, and says so", async () => {
    const t = await task();
    await t.start({ error: outage });
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.page()).interruption).toMatchObject({ state: "retry_scheduled", canRetry: false });
    await t.due();
    await t.settle();
    expect(await t.turns()).toBe(1);
    expect((await t.page()).status).toBe("done");
    expect(await t.runs()).toMatchObject([{ status: "failed" }, { status: "succeeded", scheduledRetryReason: "transient_failure" }]);
  }, 60_000);

  it.each(["queued", "failed in setup"])("an old Stop leaves the run-details Retry its one turn: %s", async state => {
    const t = await task();
    await t.start({ error: outage });
    await t.settle();
    const [failed, next] = await t.runs();
    expect([failed?.status, next?.status]).toEqual(["failed", "scheduled_retry"]);
    await t.press(next!.id).expect(200);
    await t.board.post(`/api/agents/${t.agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: failed!.id, payload: { issueId: t.issueId }, idempotencyKey: randomUUID() }).expect(202);
    const manual = (await t.runs()).at(-1)!;
    expect(manual).toMatchObject({ status: "queued", retryOfRunId: failed!.id, triggerDetail: "manual" });
    if (state === "failed in setup") {
      t.answers.push({ error: outage });
      await t.settle();
      expect((await t.runs()).at(-1)).toMatchObject({ status: "scheduled_retry", retryOfRunId: manual.id });
    }
    const expected = (await t.runs()).at(-1)!;
    await t.press(failed!.id).expect(200);
    await t.due();
    await t.settle();
    expect(await t.turns()).toBe(1);
    expect((await t.runs()).at(-1)).toMatchObject({ id: expected.id, status: "succeeded" });
  }, 60_000);

  it.each(["Retry now", "task Retry on the queued try"])("an old Stop leaves the person's %s its one turn", async action => {
    const t = await task();
    await t.start({ error: outage });
    await t.settle();
    const [failed, next] = await t.runs();
    expect([failed?.status, next?.status]).toEqual(["failed", "scheduled_retry"]);
    if (action === "Retry now") {
      await t.board.post(`/api/issues/${t.issueId}/scheduled-retry/retry-now`).send({}).expect(200);
      expect((await t.runs()).at(-1)!.contextSnapshot).toMatchObject({ retryNowRequestedByActorType: "user" });
    } else {
      await t.due(t.leaving);
      await t.board.post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: next!.id, idempotencyKey: randomUUID() }).expect(202);
    }
    expect((await t.runs()).at(-1)).toMatchObject({ id: next!.id, status: "queued" });
    await t.press(failed!.id).expect(200);
    await t.settle();
    expect(await t.turns()).toBe(1);
    expect((await t.runs()).at(-1)).toMatchObject({ id: next!.id, status: "succeeded" });
  }, 60_000);

  it("leaves the person's Retry its own automatic retry", async () => {
    const t = await task();
    await failAndHold(t, outage, "failed", failedRunId => t.press(failedRunId).expect(200));
    await t.heartbeat.drainActiveRunExecutions();
    t.answers.push({ error: outage });
    await t.board.post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: (await t.runs())[0]!.id, idempotencyKey: randomUUID() }).expect(202);
    await t.settle();
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "failed", "scheduled_retry"]);
    await t.due();
    await t.settle();
    expect(await t.turns()).toBe(1);
  }, 60_000);

  it("starts a run for a new message after the Stop", async () => {
    const t = await task();
    await failAndHold(t, outage, "failed", failedRunId => t.press(failedRunId).expect(200));
    await t.heartbeat.drainActiveRunExecutions();
    await t.message("Please go on");
    await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBe(2);
    await t.settle();
    expect(await t.turns()).toBe(1);
  }, 60_000);

  it("changes nothing for a Stop on the failed start once the next try has had its turn", async () => {
    const t = await task();
    await t.start({ error: outage });
    await t.heartbeat.drainActiveRunExecutions();
    await t.due();
    await t.settle();
    const before = await t.runs();
    expect(before[1]).toMatchObject({ status: "succeeded" });
    await t.press(before[0]!.id).expect(200);
    expect((await t.runs()).map(run => [run.id, run.status])).toEqual(before.map(run => [run.id, run.status]));
    expect((await t.runs())[0]!.resultJson).not.toHaveProperty("personStop");
  }, 60_000);
});

// The chat's own service receives the message that opens the task, and carries out the Retry. Only the chat's network is a stand-in.
describeEmbeddedPostgres("Retry after a stopped start in a task connected to an outside chat", () => {
  const chat = createChatChannelHarness(), after = "after the start has failed", saving = "while the failure is being saved", several = ", with several servers";
  beforeAll(() => registerRunStartHandover(answering));
  afterEach(() => { vi.unstubAllEnvs(); });
  afterAll(() => registerRunStartHandover(null));

  /** The task's start has failed in setup, and a colleague of the message's writer has pressed Stop. The page offers the writer Retry.
   * `saving`: the Stop is recorded first, so the server writes no failure over it, and the run ends as the Stop says. */
  async function stoppedStart(message: string, moment: string, servers: string) {
    if (servers) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const db: Db = chat.db, fixture = await chat.seedCompany(), { companyId, assignedAgentId: agentId } = fixture;
    const writer = "owner-user", colleague = `colleague-${companyId}`;
    await db.insert(authUsers).values({ id: colleague, name: "Colleague", email: `${colleague}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: colleague, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: writer, defaultDecisionOwnerUserId: writer }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "example/model" } }).where(eq(agents.id, agentId));
    await mayStartRuns(db);
    const { entered, go, before } = pause(), error = FAILURES.setup_failed!, reopens = message === "a board member's";
    const opened: string[] = [];
    const heartbeat = heartbeatService(db, { runStartHandover: handover(false),
      environmentRuntime: environmentsOf(db, companyId, [...(reopens ? [{ error }] : []), { error, before }]),
      beforeNativeRuntimeSelection: async runId => { opened.push(runId); throw new Error("The session would open here"); } });
    const slack = await chat.configuredSlackEndpoint(fixture, { linkedBoardUser: true, wakeup: heartbeat.wakeup });
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, slack.endpoint.id));
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", agentRoutes(db), issueRoutes(db, chat.createStorageService().storage, { chatRunRetries: slack.service }));
    app.use(errorHandler);
    const signedIn = async (userId: string) => request.agent(app).set("Authorization",
      `Bearer ${(await boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: userId })).token}`);
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));

    // The Slack account UBOARD is linked to the writer.
    await chat.deliverMessage({ callbacks: slack.callbacks, endpointId: slack.endpoint.id, trigger: "mention",
      thread: makeThread({ channelId: "CSTART", id: "slack:CSTART:100.1", name: "report" }).thread,
      message: makeMessage({ id: "100.1", text: "@maya read the report", userId: "UBOARD", mentioned: true }) });
    const issueId = (await chat.readChatConversationsByEndpointId(slack.endpoint.id))[0]!.issueId!;
    const board = await signedIn(writer);
    await heartbeat.resumeQueuedRuns();
    if (reopens) {
      // The writer closes the task after a failed start, and opens it again in Paperclip with a message of their own.
      await heartbeat.drainActiveRunExecutions();
      await board.patch(`/api/issues/${issueId}`).send({ status: "done" }).expect(200);
      await board.post(`/api/issues/${issueId}/comments`).send({ body: "Please read page two as well", reopen: true }).expect(201);
      await expect.poll(async () => (await runs()).length, { timeout: 15_000 }).toBe(2);
      await heartbeat.resumeQueuedRuns();
    }
    await entered;
    const failed = (await runs()).at(-1)!;
    const press = async () => (await signedIn(colleague)).post(`/api/heartbeat-runs/${failed.id}/cancel`).send({}).expect(200);
    if (moment === after) {
      go();
      await heartbeat.drainActiveRunExecutions();
      await press();
    } else {
      let pressed!: Promise<unknown>;
      const waiting = async () => (await db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length;
      try {
        await db.transaction(async tx => {
          await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
          pressed = press();
          await expect.poll(waiting, { timeout: 30_000 }).toBe(1);
          go();
          await expect.poll(waiting, { timeout: 30_000 }).toBe(2);
        });
      } finally { go(); }
      await pressed;
      await heartbeat.drainActiveRunExecutions();
    }
    const stopped = (await runs()).at(-1)!;
    expect(stopped).toMatchObject({ id: failed.id, ...(moment === after ? { status: "failed", errorCode: "setup_failed" } : { status: "cancelled", errorCode: "cancelled" }),
      resultJson: { personStop: { userId: colleague, beforeTurn: true } } });
    if (servers && moment === saving) expect(stopped.resultJson).toMatchObject({ personStopPresses: [{ userId: colleague, target: "startup" }], personStopAttempts: [] });
    expect((await board.get(`/api/issues/${issueId}`).expect(200)).body.interruption).toMatchObject({ observedRunId: failed.id, canRetry: moment === after });
    const retry = async () => (await board.post(`/api/issues/${issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() }).expect(202)).body;
    return { db, stopped, runs, opened, heartbeat, retry };
  }

  it.each([
    ["the chat's", after, ""], ["the chat's", after, several], ["a board member's", after, several],
    ["the chat's", saving, ""], ["the chat's", saving, several], ["a board member's", saving, several],
  ])("starts a run for %s message: a colleague's Stop %s%s", async (message, moment, servers) => {
    const { stopped, runs, opened, heartbeat, retry } = await stoppedStart(message, moment, servers), before = (await runs()).length;
    await retry();
    await expect.poll(async () => (await runs()).length, { timeout: 15_000 }).toBeGreaterThan(before);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const started = (await runs())[before]!, { source, wakeCommentIds } = stopped.contextSnapshot!;
    expect(opened[0]).toBe(started.id);
    // A Retry after a Stop of the start itself goes on from the task's saved work, as before.
    if (moment === saving) return;
    if (message === "a board member's") {
      expect(source).toBe("issue.comment.reopen");
      expect(started.contextSnapshot).toMatchObject({ previousRunId: stopped.id, boardMessageRetry: true });
    } else {
      expect(source).toBe("chat:slack");
      expect(started).toMatchObject({ retryOfRunId: stopped.id, contextSnapshot: { source, wakeCommentIds } });
      expect(opened).toHaveLength(1);
    }
  }, 60_000);

  it.each(["the chat's", "a board member's"])("does not repeat %s message of a run whose turn was interrupted, with several servers", async message => {
    const { db, stopped, runs, retry } = await stoppedStart(message, after, several), before = (await runs()).length;
    // An interrupted turn stays on its run beside the mark. No start that failed has one, so it is written here.
    await db.update(heartbeatRuns).set({ resultJson: { ...stopped.resultJson, personStopAttempts: [{ companyId: stopped.companyId, turnId: randomUUID(),
      attemptId: randomUUID(), state: "acknowledged" }] } }).where(eq(heartbeatRuns.id, stopped.id));
    const { chatActionId } = await retry();
    if (message === "a board member's") {
      // Retry goes on from the task's saved work instead.
      await expect.poll(async () => (await runs()).length, { timeout: 15_000 }).toBeGreaterThan(before);
      expect((await runs())[before]!.contextSnapshot).not.toHaveProperty("boardMessageRetry");
    } else {
      await expect.poll(async () => (await db.select().from(chatActions).where(eq(chatActions.id, chatActionId)))[0], { timeout: 15_000 })
        .toMatchObject({ status: "failed", result: { code: "failed_chat_retry_not_authorized" } });
      expect(await runs()).toHaveLength(before);
    }
  }, 60_000);
});
