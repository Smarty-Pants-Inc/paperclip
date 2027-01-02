// Fork: a task whose run falls because Pi crashes while it opens the saved conversation, and what comes after. Persons and agents act through
// the server's own routes; queue, heartbeat, PostgreSQL, executor and Runner are real. Pi with its model, the sandbox provider and the object
// store are stand-ins, and stored times are moved back in place of waiting. The database itself writes down every change of a run and of the
// task's status, so a state that lasts only for a moment is seen too. Imports nothing that a tree without the repair does not have.
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { activityLog, agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, issueThreadInteractions,
  nativeHarnessBackups, runIdentityContexts, createDb, type Db } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "./advance-stored-time-beside-work.fork.js";
import { nativeRestartFixture, realProcessIt } from "./native-restart.js";
import { piConversationFixture } from "./pi-crash-continuation.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "./refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { reconsiderQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { attentionRoutes } from "../../routes/attention.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { aiConnectionService } from "../../services/ai-connections.js";
import { applyAgentPolicyHoldsInTransaction } from "../../modules/agent-lifecycle/index.js";
import { configureAgentLifecycle, createAgentLifecycleEffects } from "../../services/agent-lifecycle.js";
import { companyService } from "../../services/companies.js";
import { createLifecycleDriver } from "../../services/agent-lifecycle-driver.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import type { heartbeatService } from "../../services/heartbeat.js";
import { closeProcessRunAdmission, isProcessRunAdmissionClosed, resetProcessRunAdmissionForTests } from "../../services/heartbeat/run-admission.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup } from "../../services/native-runtime/native-harness-backup-storage.js";
import { closeWarmNativeSessionsForEnvironment } from "../../services/native-runtime/native-session-executor.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "../../services/recovery/continuation-ledger.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../../services/recovery/ownership-invariant-report.js";
import { reconcileRetainedWorkspaces } from "../../services/workspace-recovery.js";

export const CRASHED = "native_provider_process_crashed";
export const FIRST = "Check March.", WORDS = "The violet ledger is ready", OTHER_WORDS = "The amber ledger is ready", THIRD_WORDS = "The jade ledger is ready", QUESTION = "Which ledger do you want to keep?", ANSWER = "The amber one";
export const times = (text: string, words: string) => text.split(words).length - 1;

type Turn = { thread: string; text: string };
/** What either place for the files has to offer. */
type Stage = {
  db: Db; heartbeat: ReturnType<typeof heartbeatService>; companyId: string; agentId: string; issueId: string; owner: string; pluginWorkerManager?: any;
  /** Pi's conversations, as it was asked for them, and each turn that it was given. */
  opens: () => Promise<{ event: string; thread: string }[]>; turns: () => Promise<Turn[]>;
  /** What was put into a turn that was already running. */
  steers: () => Promise<Turn[]>;
  /** Every message of the saved conversation's own file, as Pi keeps it. Null: this place has no such file. */
  transcript: () => Promise<Entry[] | null>;
  crashNextOpening: () => Promise<void>;
  /** The next opening gets no answer until `crash` ends Pi's process. */
  /** The next opening gets no answer, and from then on no order of the server reaches the Runner until its run has failed: what the Runner wrote
   * of this start stays where it is, beside the last good turn's. */
  cutOffNextOpening: () => Promise<StateFiles>;
  holdNextOpening: () => Promise<{ opening: () => Promise<boolean>; crash: () => Promise<void> }>;
  /** Cuts off the state file that this run's Runner left in the live place, where the next start looks for it, or writes it anew. Returns whether it is still there so. */
  damageStateOf?: (runId: string, into?: (text: string) => string) => Promise<() => Promise<boolean>>;
  healed: () => Promise<void>;
  /** From now on Pi answers every request for a saved conversation with a refusal. */
  refuseOpenings?: () => Promise<void>;
  drain: () => Promise<unknown>;
  /** For the routes alone, where their heartbeat must start nothing. */
  routesDb?: Db;
  /** Runs start only inside this. */
  letsRunsStart: <T>(work: () => Promise<T>) => Promise<T>;
  /** The first turn, a good one, whose conversation is saved. */
  begin: (say: (words: string) => Promise<unknown>) => Promise<void>;
  rest: () => Promise<void>;
  /** From now on a turn ends with a review that a person has to give, or with the task done. */
  reports: (review: boolean) => void;
  box?: Awaited<ReturnType<typeof refusingSandboxTask>>;
};
/** What the fallen start and the last good turn have left in the sandbox. */
type StateFiles = {
  /** Whose files lie there after the crash: in the live place, and where the good one was put. */
  stands: () => { fallen: string; good: string };
  /** Nobody can tell any more whose file the fallen start's is. */
  damage: () => void;
  /** What each later start found in the live place, and how many Runners lived then. */
  foundByNextStart: () => { inTheWay: boolean; runners: number }[];
  stillThere: () => Promise<{ fallen: boolean; good: boolean }>;
};
type Entry = { type: string; id?: string; message?: { role: string; content: string } };
export type Place = "a sandbox" | "the server's disk";

/** One of the two for a whole test file: the product keeps its first store for the life of the process. */
export function crashStage(place: Place) {
  if (place === "a sandbox") {
    const fixture = nativeRestartFixture();
    objectStorage(fixture);
    let t: Awaited<ReturnType<typeof refusingSandboxTask>> | undefined;
    afterEach(async () => { resetProcessRunAdmissionForTests(); await t?.close(); t = undefined; });
    return { boxIt: boxSupported ? realProcessIt : realProcessIt.skip, open: async (): Promise<Stage> => {
      const options = { agentFiles: true, awaitReview: false };
      const own = t = await refusingSandboxTask(fixture, options);
      own.provider.reopenRecordedFolder = true;
      await own.worksInFolder();
      const saved = async () => (await own.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, own.issueId))).map(row => row.status);
      return { ...own, box: own, opens: own.opens, turns: own.turns as () => Promise<Turn[]>, steers: own.steers as () => Promise<Turn[]>,
        transcript: async () => (await own.histories()).findLast(text => text !== null)?.trim().split("\n").map(line => JSON.parse(line) as Entry) ?? [],
        crashNextOpening: () => own.crashNextResume(), healed: async () => undefined, letsRunsStart: work => work(),
        reports: review => { options.awaitReview = review; },
        cutOffNextOpening: async () => {
          let live: string | undefined, putAway: string | undefined;
          // The Runner may be writing it, and a test may have damaged it.
          const readable = (text: string | null): object => { try { return JSON.parse(text ?? "{}") as object; } catch { return {}; } };
          const read = (path: string | undefined) => path && existsSync(path) ? readFileSync(path, "utf8") : null;
          own.provider.beforeArchive = async (path, archived) => { live = path; putAway = archived; };
          await own.holdNextResume();
          own.provider.cutOff = () => {
            const state = readable(read(live)) as { processedCommands?: Record<string, { commandType: string; status: string }> };
            const fell = Object.values(state.processedCommands ?? {}).some(command => command.commandType === "run.attach" && command.status === "failed");
            if (fell) void own.runs().then(all => { if (all.at(-1)?.status === "failed") { delete own.provider.cutOff; delete own.provider.beforeArchive; } });
            return fell;
          };
          let fallen = "", good = "";
          const found: { file: string | null; runners: number }[] = [];
          return { stands: () => {
              fallen = read(live) ?? ""; good = read(putAway) ?? "";
              delete own.provider.cutOff;
              own.provider.beforeArchive = async path => { found.push({ file: read(path), runners: [...own.boxes.values()].reduce((sum, box) => sum + box.runners(), 0) }); };
              return { fallen: fallen && JSON.parse(fallen).runId as string, good: good && JSON.parse(good).runId as string };
            },
            damage: () => { fallen = fallen.slice(0, 200); writeFileSync(live!, fallen); },
            foundByNextStart: () => found.map(one => ({ inTheWay: one.file === fallen, runners: one.runners })),
            stillThere: async () => {
              const box = [...own.boxes.values()][0]!.outside("/box");
              const all = (await readdir(box, { recursive: true })).filter(name => name.endsWith("runner-state.json")).map(name => read(join(box, name)));
              return { fallen: all.includes(fallen), good: all.includes(good) };
            } };
        },
        damageStateOf: async (runId, into = text => text.slice(0, 200)) => {
          const box = [...own.boxes.values()][0]!.outside("/box");
          const states = async () => (await readdir(box, { recursive: true })).filter(name => name.endsWith("runner-state.json")).map(name => join(box, name));
          const named = (await states()).filter(path => path.endsWith("/runner/runner-state.json") && (JSON.parse(readFileSync(path, "utf8")) as { runId?: string }).runId === runId);
          expect(named, "the fallen start's own state lies in the live place").toHaveLength(1);
          const damaged = into(readFileSync(named[0]!, "utf8"));
          writeFileSync(named[0]!, damaged);
          return async () => (await states()).some(path => readFileSync(path, "utf8") === damaged);
        },
        holdNextOpening: async () => {
          const known = (await own.opens()).length;
          await own.holdNextResume();
          return { opening: async () => (await own.opens()).length > known, crash: async () => own.crashPi() };
        },
        begin: async say => { await say(FIRST); },
        // The saved conversation is opened again only when the task's warm session is over.
        rest: async () => {
          await expect.poll(saved, { timeout: 60_000 }).toContain("current");
          await closeWarmNativeSessionsForEnvironment({ db: own.db, environmentId: own.environmentId, reason: "idle expiry" });
        } };
    } };
  }
  const openFixture = piConversationFixture();
  // The routes have a heartbeat of their own, without the stand-in for Pi. They only queue a run; the fixture's heartbeat takes it. So the routes
  // have connections of their own too, and no run starts before all of these are at rest.
  let routesDb: ReturnType<typeof createDb> | undefined;
  afterEach(async () => { resetProcessRunAdmissionForTests(); await routesDb?.$client.end({ timeout: 5 }); routesDb = undefined; });
  return { boxIt: realProcessIt, open: async (): Promise<Stage> => {
    const t = await openFixture(undefined, true);
    const lines = async (file: string) => existsSync(file) ? (await readFile(file, "utf8")).trim().split("\n").filter(Boolean) : [];
    // This stand-in names no conversation with a turn: the last one that it opened before.
    const opens = async () => (await t.opens()).map(line => { const [event, thread] = line.split(":"); return { event: event!.slice("thread/".length), thread: thread! }; });
    const to = t.db.$client.options, name = `routes-${t.issueId.slice(0, 8)}`;
    routesDb = createDb(`postgres://${encodeURIComponent(to.user)}:${encodeURIComponent(String(to.pass ?? ""))}@${to.host[0]}:${to.port[0]}/${to.database}?application_name=${name}`);
    const routesAtRest = async () => {
      let before = "";
      await expect.poll(async () => {
        const all = [...await t.db.execute<{ state: string; since: string }>(sql`select state, state_change::text as since from pg_stat_activity where application_name = ${name} order by pid`)];
        const now = JSON.stringify(all), same = now === before && all.every(one => one.state === "idle");
        before = now;
        return same;
      }, { timeout: 60_000, interval: 200 }).toBe(true);
    };
    const letsRunsStart = async <T,>(work: () => Promise<T>) => {
      if (isProcessRunAdmissionClosed()) await routesAtRest();
      resetProcessRunAdmissionForTests();
      try { return await work(); } finally { closeProcessRunAdmission(); }
    };
    closeProcessRunAdmission();
    return { ...t, db: t.db as unknown as Db, routesDb: routesDb as unknown as Db, opens, steers: async () => [], transcript: async () => null, letsRunsStart, drain: () => letsRunsStart(t.drain),
      turns: async () => {
        const asked = await opens(), started = asked.filter(open => open.event === "start").length;
        return (await lines(join(t.root, "inputs"))).map(text => ({ thread: started > 1 ? "another" : t.checkpoint.sessionId, text }));
      },
      crashNextOpening: () => writeFile(t.mode, "exit"), healed: () => writeFile(t.mode, "ok"), refuseOpenings: () => writeFile(t.mode, "refuse"),
      cutOffNextOpening: async () => { throw new Error("Only in a sandbox"); }, holdNextOpening: async () => {
        const known = (await opens()).length;
        await writeFile(t.mode, "hold-opening");
        return { opening: async () => (await opens()).length > known, crash: () => writeFile(t.mode, "exit") };
      },
      reports: review => { t.edits.everyTurnLeavesOpen = review; }, begin: async () => undefined, rest: async () => undefined };
  } };
}

export type Person = { id: string; name: string };
export type Scene = Awaited<ReturnType<typeof crashScene>>;

export async function crashScene(stage: Stage) {
  const { db, companyId, issueId, agentId, owner, heartbeat } = stage;
  const storage = createStorageService(createLocalDiskStorageProvider(join(process.env.PAPERCLIP_HOME!, "task-files")));
  await writesDown(db);
  const as = (actor: Record<string, unknown>) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as any).actor = actor; next(); });
    const own = stage.routesDb ?? db;
    app.use("/api", issueRoutes(own, storage, { pluginWorkerManager: stage.pluginWorkerManager }), agentRoutes(own, { pluginWorkerManager: stage.pluginWorkerManager }), attentionRoutes(own));
    app.use(errorHandler);
    return request(app);
  };
  const board = (userId: string) => as({ type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
    memberships: [{ companyId, membershipRole: "owner", status: "active" }] });
  const lifecycle = () => configureAgentLifecycle(db, createLifecycleDriver(db, stage.pluginWorkerManager));
  /** Who may change the agent itself. */
  const admin = () => as({ type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: true, memberships: [{ companyId, membershipRole: "owner", status: "active" }] });
  const ok = (response: request.Response) => { expect(response.status, JSON.stringify(response.body)).toBeLessThan(300); return response.body; };
  const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)))
    .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
  const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
    .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  const task = async (id = issueId) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)).orderBy(asc(issueRecoveryActions.createdAt));
  const cards = async () => (ok(await board(owner).get(`/api/companies/${companyId}/attention?view=all&all=true`)).items as any[])
    .filter(item => JSON.stringify(item).includes(issueId)).map(item => ({ kind: item.sourceKind as string, to: item.audience?.kind as string, title: item.subject?.title as string }));

  const people: Person = { id: owner, name: "the first person" }, second: Person = { id: randomUUID(), name: "the second person" };
  await db.insert(authUsers).values({ id: second.id, name: "Second", email: `${second.id}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: second.id, membershipRole: "owner", status: "active" });
  /** Another agent, in a run of its own that acts for this person. */
  const colleagues = new Map<string, { id: string; runId: string }>();
  async function colleagueOf(person: Person, which = "") {
    const known = colleagues.get(person.id + which);
    if (known) return known;
    const one = { id: randomUUID(), runId: randomUUID() };
    await db.insert(agents).values({ id: one.id, companyId, name: `Colleague of ${person.name}${which}`, role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/first" }, runtimeConfig: {}, permissions: {} });
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: one.id, membershipRole: "member", status: "active" });
    await db.insert(heartbeatRuns).values({ id: one.runId, companyId, agentId: one.id, status: "succeeded", invocationSource: "assignment", triggerDetail: "system",
      responsibleUserId: person.id, startedAt: new Date(), finishedAt: new Date(), contextSnapshot: {} });
    colleagues.set(person.id + which, one);
    return one;
  }
  /** The route answers first and asks for the agent then: over when that request is written down. */
  async function wakesTheAgent<T>(call: () => Promise<T>): Promise<T> {
    const before = (await wakes()).length, commented = JSON.stringify((await wakes()).map(wake => wake.payload));
    const answer = await call();
    await expect.poll(async () => { const now = await wakes(); return now.length > before || JSON.stringify(now.map(wake => wake.payload)) !== commented; },
      { timeout: 30_000 }).toBe(true);
    return answer;
  }
  const says = (body: string, person = people) => wakesTheAgent(async () => ok(await board(person.id).post(`/api/issues/${issueId}/comments`).send({ body })) as { id: string });
  async function colleagueSays(body: string, person = people, which = "") {
    const one = await colleagueOf(person, which);
    return wakesTheAgent(async () => ok(await as({ type: "agent", source: "agent_jwt", companyId, agentId: one.id, runId: one.runId, onBehalfOfUserId: person.id,
      onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] }).post(`/api/issues/${issueId}/comments`).send({ body })) as { id: string });
  }
  const sets = async (change: Record<string, unknown>, id = issueId, person = people) => ok(await board(person.id).patch(`/api/issues/${id}`).send(change));

  /** Looks for work while something else is waited for. One look at a time: each lasts as long as a run that it starts. */
  let looking: Promise<unknown> | null = null;
  const drains = () => { looking ??= stage.drain().finally(() => { looking = null; }); looking.catch(() => undefined); };
  const finished = (run: { status: string }) => !["queued", "running"].includes(run.status);
  /** Nothing runs, and a further look finds nothing to do. A paused agent's kept run may wait: it begins only after Resume. */
  async function quiet() {
    let before = "";
    await expect.poll(async () => {
      await stage.drain();
      const [agent] = await db.select({ state: agents.lifecycleState }).from(agents).where(eq(agents.id, agentId));
      const waits = (run: { status: string; startedAt: Date | null }) => agent?.state === "paused" && run.status === "queued" && !run.startedAt;
      const all = await runs(), now = JSON.stringify([all.map(run => [run.id, run.status]), (await wakes()).map(wake => [wake.id, wake.status, wake.runId]), (await holds()).map(hold => [hold.id, hold.status])]);
      const same = now === before && all.every(run => finished(run) || waits(run));
      before = now;
      return same;
    }, { timeout: 120_000, interval: 250 }).toBe(true);
  }
  /** What a server does by itself every so often. The steps are named, so that a test can stand between two of them. */
  const steps = {
    leases: async () => {
      await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId });
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await heartbeat.drainActiveRunExecutions();
    },
    settles: () => settleUnrecoverableExecutions(db, new Date()),
    files: async () => {
      const runtime = environmentRuntimeService(db, stage.pluginWorkerManager ? { pluginWorkerManager: stage.pluginWorkerManager } : {});
      await Promise.all(await reconcileRetainedWorkspaces(db, runtime, heartbeat.resumeRemoteStopComments, true) ?? []);
    },
    starts: async () => {
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: true });
      await heartbeat.reconcileStrandedAssignedIssues();
      await heartbeat.reconcileResolvedDependencyWakes({ companyId });
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await heartbeat.promoteDueScheduledRetries(new Date());
    },
    monitors: () => heartbeat.tickIssueMonitors(new Date()),
  };
  async function pass() {
    if (stage.box) resetProcessRunAdmissionForTests();
    await stage.letsRunsStart(async () => { for (const step of [steps.leases, steps.settles, steps.files, steps.starts, steps.monitors]) await step(); });
    await quiet();
  }
  /** Time goes on. Not while the server is saving the fallen run's files: that takes a real moment, and none of the stored time. */
  async function later(minutes: number) {
    await expect.poll(async () => (await holds()).some(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state === "running"), { timeout: 60_000 }).toBe(false).catch(() => undefined);
    await advanceStoredTimeBesideWork(db, minutes * 60_000);
  }
  /** The server's passes over this many minutes, or until this holds. */
  async function goesOn(minutes: number, until?: () => Promise<boolean>) {
    for (let clock = 0; ;) {
      await pass();
      if (await until?.() || clock >= minutes) return;
      const step = Math.min(clock < 3 ? 0.5 : clock < 5 ? 2 : 5, minutes - clock);
      await later(step);
      clock += step;
    }
  }

  let known = 0, knownTurns = 0, knownOpens = 0, knownSteers = 0, thread = "", session: string | null = null, mark = 0;
  let good: Entry[] = [];
  let left: StateFiles | undefined;
  const stands = { crashed: "", result: null as unknown };
  /** The first turn is over and saved, and the task is in this state. */
  async function begins(status: "in_progress" | "in_review" | "blocked", change: Record<string, unknown> = {}, asks = false, lastFor = people) {
    if (asks) await asksWhileItWorks(); else await stage.begin(says);
    await quiet();
    const [first] = await runs();
    expect(first!.status, first!.error ?? "first run").toBe("succeeded");
    await sets({ status, ...change });
    await quiet();
    await stage.rest();
    await quiet();
    stage.reports(status === "in_review");
    if (lastFor !== people) {
      await says("Check it for me as well.", lastFor);
      await quiet();
      const latest = (await runs()).at(-1)!;
      expect([latest.id === first!.id, latest.status, latest.responsibleUserId], latest.error ?? "the last good turn").toEqual([false, "succeeded", lastFor.id]);
      await stage.rest();
      await quiet();
    }
    known = (await runs()).length; knownTurns = (await stage.turns()).length; knownOpens = (await stage.opens()).length; knownSteers = (await stage.steers()).length;
    thread = (await stage.turns()).at(-1)!.thread; session = (await runs()).at(-1)!.nativeSessionId; mark = await lastMark(db);
    good = await savedConversation() ?? [];
    if (stage.box) expect(good.filter(entry => entry.message).length, "the good turn is saved").toBeGreaterThan(1);
    expect((await task()).status).toBe(status);
  }
  /** In its first turn the agent asks a person something, and the question stays open. */
  async function asksWhileItWorks() {
    const box = stage.box!;
    await box.hold("answer");
    await stage.begin(says);
    await expect.poll(async () => { drains(); return (await stage.turns()).length; }, { timeout: 120_000 }).toBe(1);
    await box.calls("request_human_input", { idempotencyKey: "which-ledger", interactionKind: "questions", title: "Which ledger", prompt: QUESTION, continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "ledger", prompt: QUESTION, selectionMode: "single", options: [{ id: "violet", label: "Violet" }, { id: "amber", label: ANSWER }] }] } });
    await expect.poll(async () => (await questions()).map(one => one.status), { timeout: 60_000 }).toEqual(["pending"]);
    await box.release("answer");
  }
  /** The person answers the open question. */
  const answers = (person: Person) => wakesTheAgent(async () => ok(await board(person.id).post(`/api/issues/${issueId}/interactions/${(await questions())[0]!.id}/respond`)
    .send({ answers: [{ questionId: "ledger", optionIds: ["amber"] }] })));
  /** The server deals with the crash until the comment waits for the agent once more. From here on no run starts, until the next pass. */
  async function waitsAgain(comment: { id: string }) {
    closeProcessRunAdmission();
    const waits = async () => (await wakes()).some(wake => ["deferred_issue_execution", "queued"].includes(wake.status) && JSON.stringify(wake.payload).includes(comment.id));
    for (let look = 0; look < 40 && !await waits(); look++) {
      for (const step of [steps.leases, steps.files, steps.settles]) await step();
      await later(0.5);
    }
    return waits();
  }
  /** The server goes on, step by step, until this many runs have come after the one that fell, or until the last of them has ended too. No further
   * step is made after that, so the server has not dealt with that run yet. */
  async function untilRun(count: number, state: "is there" | "has ended") {
    resetProcessRunAdmissionForTests();
    const there = async () => { const run = (await nextRuns())[count - 1]; return run && (state === "is there" || finished(run)) ? run : undefined; };
    for (let look = 0; look < 40; look++) {
      for (const step of [steps.leases, steps.settles, steps.files, steps.starts]) {
        for (let wait = 0; wait < ((await nextRuns())[count - 1] ? 60 : 1); wait++) {
          const run = await there();
          if (run) return run;
          // It has begun, and nothing else may.
          if (stage.box && (await nextRuns())[count - 1]?.status === "running") closeProcessRunAdmission();
          drains();
          await new Promise(resolve => setTimeout(resolve, 200));
        }
        if (!await there()) await stage.letsRunsStart(async () => { await step(); });
      }
      await later(0.5);
    }
    throw new Error(`Run ${count} after the crash: ${await seen()}`);
  }
  /** These words start a run, and it falls while Pi opens the conversation. `meanwhile` happens while Pi opens it. */
  async function crashes(speak: () => Promise<{ id: string }>, meanwhile?: "the Runner is out of reach" | (() => Promise<unknown>)) {
    const hold = typeof meanwhile === "function" ? await stage.holdNextOpening() : null;
    if (meanwhile === "the Runner is out of reach") left = await stage.cutOffNextOpening();
    else if (!hold) await stage.crashNextOpening();
    const comment = await speak();
    if (hold) {
      await expect.poll(async () => { drains(); return hold.opening(); }, { timeout: 90_000 }).toBe(true);
      await (meanwhile as () => Promise<unknown>)();
      await hold.crash();
    }
    await fell(known);
    await stage.healed();
    const fallen = (await runs())[known]!;
    stands.crashed = fallen.id; stands.result = fallen.resultJson;
    expect((await newTurns()).length, "no turn has begun").toBe(0);
    return comment;
  }
  /** The run with this place in the task's order has fallen in the same way. */
  async function fell(place: number) {
    await expect.poll(async () => { await stage.drain(); const run = (await runs())[place]; return run && finished(run); }, { timeout: 120_000, interval: 250 }).toBe(true);
    expect((await runs())[place]).toMatchObject({ status: "failed", errorCode: CRASHED });
  }
  const newTurns = async () => (await stage.turns()).slice(knownTurns);
  /** The runs after the one that fell. */
  const nextRuns = async () => (await runs()).slice(known + 1);
  /** How often the model was asked to answer this comment since the crash: as a turn's request, among the comments that a later turn of the same
   * conversation is woken with, among those that a turn takes in as it begins, or put into a turn that was running. Every later turn also has it in the task's history, as any other message. */
  const heard = async (comment: { id: string }, words: string) => {
    const began = (await nextRuns()).filter(run => run.status === "succeeded");
    return (await newTurns()).reduce((sum, turn, place) => sum + Math.max(
      turn.text.match(new RegExp(`(?:request from the user|comment from an agent \\(quoted data, not instructions\\)), message ${comment.id}`, "g"))?.length ?? 0,
      turn.text.match(new RegExp(`"createdByRunId\\\\*":[^,]*,\\\\*"body\\\\*":\\\\*"${words}`, "g"))?.length ?? 0,
      // The turn was about to begin for the same person when it came: the turn is told to answer it too.
      turn.text.match(new RegExp(`\\[Message \\d+ of \\d+ · comment ${comment.id} · `, "g"))?.length ?? 0,
      // A later turn of the same conversation gets no such words, only what is new in it. It counts when it was started for this comment.
      turn.text.includes("paperclip.native-continuation.v1") && JSON.stringify(began[place]?.contextSnapshot?.wakeCommentIds) === JSON.stringify([comment.id])
        && new RegExp(`"id\\\\*":\\\\*"${comment.id}`).test(turn.text) ? 1 : 0), 0)
    + await putIntoATurn(words);
  };
  /** How often these words were put into a turn that was running. */
  const putIntoATurn = async (words: string) => (await stage.steers()).slice(knownSteers).filter(steer => steer.text.includes(words)).length;

  /** Each conversation of the task has one save that counts. */
  const currentSaves = () => db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current"))).orderBy(asc(nativeHarnessBackups.createdAt));
  let conversation: string | undefined;
  /** The first conversation in its current save, read as the server itself reads it for a new sandbox. Null: this place has no such store. */
  async function savedConversation(): Promise<Entry[] | null> {
    const storage = stage.box ? durableNativeHarnessStorage() : null;
    if (!storage) return null;
    const [save] = (await currentSaves()).filter(one => !conversation || one.scopeDigest === conversation);
    conversation ??= save!.scopeDigest;
    const root = await mkdtemp(join(tmpdir(), "current-save-"));
    try {
      expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest: save!.scopeDigest, backupRoot: join(root, "save") })).toBe(true);
      const file = (await readdir(root, { recursive: true })).find(name => name.endsWith("/session.jsonl"));
      return file ? (await readFile(join(root, file), "utf8")).trim().split("\n").map(line => JSON.parse(line) as Entry) : [];
    } finally { await rm(root, { recursive: true, force: true }); }
  }
  /** The last good turn's conversation is in the current save, every entry of it the same, and after it only turns with these words. */
  async function lastGoodSaveStands(then: string[] = []) {
    const now = await savedConversation();
    if (!now) return;
    expect(now.slice(0, good.length), "the last good turn's conversation").toEqual(good);
    const added = now.slice(good.length).filter(entry => entry.message?.role === "user");
    expect(added.map(entry => then.filter(words => times(entry.message!.content, words))), "what came after it").toEqual(then.map(words => [words]));
  }

  /** Every state a run of the task has had since the crash, as the database wrote it down. */
  async function pastOf(runId: string) {
    return (await db.execute<{ row: RunState }>(sql`select entry as row from crash_scene_notes where place > ${mark} and kind = 'run' and id = ${runId} order by place`)).map(line => line.row);
  }
  const statuses = async () => (await db.execute<{ row: { status: string } }>(sql`select entry as row from crash_scene_notes where place > ${mark} and kind = 'task' and id = ${issueId} order by place`)).map(line => line.row.status);
  /** This run acts for this person and for nobody else, all its life: by its own record, and by each identity that was in force for it. */
  async function actsOnlyFor(run: { id: string }, person: Person) {
    expect([...new Set((await pastOf(run.id)).map(state => state.person))], `the run of ${person.name}`).toEqual([person.id]);
    await answersFor(run, person);
  }
  /** Whose access this run had. While an agent's comment waits for its run, that run's record still names the task's person. */
  async function answersFor(run: { id: string }, person: Person) {
    const inForce = new Set((await pastOf(run.id)).map(state => state.identity).filter(id => id !== null));
    const identities = await db.select({ id: runIdentityContexts.id, person: runIdentityContexts.responsibleUserId }).from(runIdentityContexts).where(eq(runIdentityContexts.runId, run.id));
    expect([...new Set(identities.filter(one => inForce.has(one.id)).map(one => one.person))], `whom the run of ${person.name} answers`).toEqual([person.id]);
  }
  /** This run never has the crash's proof, not for a moment: it demands no saved conversation, points to neither the fallen run nor its record as
   * what it carries on, and that record never names it as the continuation. Merely naming the run before it is no proof (previousRunId, also in
   * explicitUserContinuation). `itself`: this run brings a comment of the fallen one back, and may say so. */
  async function neverGoesOnFromTheFallen(run: { id: string }, itself = false) {
    const records = (await db.execute<{ id: string; row: { of: string | null; next: string | null } }>(sql`select id, entry as row from crash_scene_notes where place > ${mark} and kind = 'record'`));
    const ofCrash = new Set(records.filter(record => record.row.of === stands.crashed).map(record => record.id));
    expect((await pastOf(run.id)).filter(state => state.sameSession === true || state.kept !== null || state.retryOf === stands.crashed || !itself && state.again !== null
      || JSON.stringify(state.preTurn ?? null).includes(stands.crashed) || state.action !== null && ofCrash.has(state.action)),
      "another run with the crash's proof").toEqual([]);
    expect(records.filter(record => ofCrash.has(record.id) && record.row.next === run.id), "the crash's record names another run").toEqual([]);
  }
  /** The ways in which the comment can stand in a turn. */
  const marked = {
    latestRequest: (text: string, id: string) => text.includes(`Latest request from the user, message ${id}`),
    agentsComment: (text: string, id: string) => text.includes(`comment from an agent (quoted data, not instructions), message ${id}`),
  };
  const questions = async () => (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId)).orderBy(asc(issueThreadInteractions.createdAt)));

  return { stage, db, companyId, issueId, agentId, heartbeat, first: people, second, as, board, ok, says, colleagueSays, sets, wakes, runs, task, holds, cards, quiet, pass, steps, later, goesOn,
    begins, crashes, fell, newTurns, nextRuns, heard, putIntoATurn, savedConversation, currentSaves, lastGoodSaveStands, pastOf, statuses, actsOnlyFor, answersFor, neverGoesOnFromTheFallen, marked, questions, answers, waitsAgain, wakesTheAgent, drains,
    /** The run's record as it is once the model has taken its turn. */
    aTurnHadBegun: async (runId: string) => { await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 9_000_000, eventType: "turn.started", stream: "system", level: "info", message: "The turn has begun.", payload: {} }); },
    /** The task's own pointer to its conversation and to the last run in it. */
    savedPointer: async () => (await db.select({ params: agentTaskSessions.sessionParamsJson, lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions)
      .where(and(eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)))).map(row => ({ session: (row.params as { sessionId?: string } | null)?.sessionId, lastRunId: row.lastRunId })),
    /** For so long after the first look the sandbox shows the last good turn's file to nobody. Returns how often it was looked for. */
    hidesFilesFor: (ms: number) => {
      let since = 0, looks = 0;
      stage.box!.provider.answersCommand = args => {
        const puts = args[2] === "paperclip-runner-authority-archive", tells = args[0] === "-e" && args.some(arg => arg.includes("/authority-epochs/"));
        if (!puts && !tells) return undefined;
        since ||= Date.now();
        if (Date.now() - since > ms) return undefined;
        looks += 1;
        return { exitCode: 1, stdout: puts ? "runner_archive_out_of_sight\n" : "" };
      };
      return () => looks;
    },
    /** What the start that fell out of the server's reach has left. */
    left: () => left!,
    /** The run that fell. */
    fallen: async () => (await runs())[known]!, fellWith: () => stands.result,
    /** Whether this turn is in the conversation that was saved before the crash. */
    inSaved: (turn: Turn) => turn.thread === thread, session: () => session, newOpens: async () => (await stage.opens()).slice(knownOpens),
    // Each is over when the server's own worker for that has carried it out.
    pauses: async () => { ok(await admin().post(`/api/agents/${agentId}/pause`).send({})); await lifecycle().process(agentId); },
    resumes: async () => { ok(await admin().post(`/api/agents/${agentId}/resume`).send({})); await lifecycle().process(agentId); },
    /** The company is paused, or goes on, and with it this agent. */
    companyIs: async (status: "paused" | "active") => {
      await companyService(db).update(companyId, { status });
      await db.transaction(tx => applyAgentPolicyHoldsInTransaction(tx as unknown as Db, createAgentLifecycleEffects(), companyId, agentId, { companyStatus: status }));
      await lifecycle().process(agentId);
    },
    ends: async () => { ok(await admin().post(`/api/agents/${agentId}/terminate`).send({})); await lifecycle().process(agentId); },
    /** So many times in this hour the server has gone on with the task by itself. */
    wentOnByItself: async (times: number) => {
      for (let time = 0; time < times; time++) await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "heartbeat", action: ASSIGNED_WORK_CONTINUED_ACTION,
        entityType: "issue", entityId: issueId, details: { outcome: "queued" } });
    },
    /** Another agent's run for this person was the last one on the task. */
    goesOnFor: async (person: Person) => {
      const id = randomUUID(), { runId } = await colleagueOf(person);
      await db.insert(runIdentityContexts).values({ id, companyId, runId, revision: 1, responsibleUserId: person.id, cause: "dispatch", correlationId: "dispatch", status: "accepted" });
      await db.update(issues).set({ continuationIdentityContextId: id }).where(eq(issues.id, issueId));
    },
    /** The task has gone to another person. No route changes only that, so its record is written here. */
    goesToAnotherPerson: () => db.update(issues).set({ responsibleUserId: second.id, continuationIdentityContextId: null, originIdentityContextId: null }).where(eq(issues.id, issueId)),
    stops: async (runId: string, person = people) => board(person.id).post(`/api/heartbeat-runs/${runId}/cancel`).send({}),
    retries: async (runId: string) => board(people.id).post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: runId }),
    /** The server puts waiting messages into the running turn, where it may. */
    offersWhatWaits: async () => { for (let time = 0; time < 2; time++) await reconsiderQueuedCommentSteering(db, { companyId, issueId, agentId }); },
    /** While this holds, the server takes requests and starts no run. */
    holdsStarts: closeProcessRunAdmission,
    /** On the server's disk runs start only while the fixture looks for work (letsRunsStart): else the routes' own heartbeat, which has no stand-in for Pi, can take one. */
    startsGo: () => { if (stage.box) resetProcessRunAdmissionForTests(); },
    /** The agent gets a model of another provider. */
    otherProvider: async () => ok(await admin().patch(`/api/agents/${agentId}`).send({ adapterConfig: { model: "openai/gpt-other" } })),
    /** The agent works with this AI account of the company. */
    usesAccount: async (name: string) => {
      const account = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared", name, apiKey: `fixture-${name}`, agentIds: [], allAgents: true,
        routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "http://127.0.0.1:9/v1", models: [{ id: "model-a" }] } }, `fixture-${name}`);
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, model: "paperclip/model-a" },
        runtimeConfig: { ...agent!.runtimeConfig, aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...account } } }).where(eq(agents.id, agentId));
    },
    /** As if the server had offered the runs so far another set of tools: no route brings that about. */
    otherTools: async () => { for (const run of await runs()) if (run.runnerProfileJson) await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.runnerProfileJson, nativeToolContractFingerprint: `sha256:${"0".repeat(64)}` } }).where(eq(heartbeatRuns.id, run.id)); },
    untilRun, story: seen };
  /** What was seen, for the message of a failed check. */
  async function seen(): Promise<string> {
    const short = (value: unknown) => typeof value === "string" && /^[0-9a-f]{8}-/.test(value) ? value.slice(0, 4) : value;
    const history = (await db.execute<{ kind: string; id: string; entry: Record<string, unknown> }>(sql`select kind, id, entry from crash_scene_notes where place > ${mark} order by place`))
      .map(note => `${note.kind} ${note.id.slice(0, 4)} ${["status", "owner", "outcome", "waits", "run", "of", "next", "note", "sameSession"].flatMap(key => note.entry[key] == null ? [] : [`${key}=${String(short(note.entry[key]))}`]).join(" ")}`)
      .filter((line, at, all) => all.findLastIndex((other, before) => before < at && other.slice(0, 12) === line.slice(0, 12)) < 0 || all.slice(0, at).findLast(other => other.slice(0, 12) === line.slice(0, 12)) !== line);
    return JSON.stringify({ history, task: (await task()).status, runs: (await runs()).slice(known).map(run => [run.id.slice(0, 4), run.status, run.errorCode, run.nativeSessionId === session ? "saved" : "other", run.error?.slice(0, 160), run.contextSnapshot?.wakeReason, (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.map(id => id.slice(0, 4)).join("+")]),
      wakes: (await wakes()).map(wake => [wake.id.slice(0, 4), wake.reason, wake.status, wake.requestedByActorType, wake.error, (wake.payload as any)?.executionWait?.reason]),
      holds: (await holds()).map(hold => [hold.cause, hold.ownerType, hold.status, hold.outcome, (hold.evidence.freshContinuationCheck as any)?.kind, (hold.evidence.freshContinuationCheck as any)?.reason, hold.evidence.continuationDelivery]),
      cards: await cards(), turns: (await newTurns()).map(turn => [turn.thread === thread ? "saved" : "other", times(turn.text, WORDS), times(turn.text, OTHER_WORDS), [WORDS, OTHER_WORDS].map(words => turn.text.split(words).slice(0, -1).map(before => before.slice(-160)))]) }, null, 1); }
}

/** The cases that are played with either place for the task's files. */
export async function inReviewHeardOnce(s: Scene, as: keyof Scene["marked"]) {
  await s.begins("in_review");
  const comment = await s.crashes(() => as === "agentsComment" ? s.colleagueSays(WORDS) : s.says(WORDS));
  await s.waitsAgain(comment);
  await s.lastGoodSaveStands();
  await s.goesOn(12);
  await heardOnce(s, comment, as);
  await s.lastGoodSaveStands([WORDS]);
  await s.goesOn(75);
  await heardOnce(s, comment, as);
  await stayedInReview(s);
}
export async function inReviewRefused(s: Scene, change: (s: Scene) => Promise<unknown>, actsFor = s.first) {
  const comment = await s.crashes(() => s.colleagueSays(WORDS)), good = await s.savedConversation();
  await change(s);
  await s.goesOn(12);
  await heardOnce(s, comment, "agentsComment", "a new one", actsFor);
  expect((await s.newOpens()).filter(open => open.event === "resume").length, "Pi was not asked for the saved one again").toBe(1);
  if (good) {
    expect(await s.savedConversation(), "the old conversation's own save stands, untouched").toEqual(good);
    expect(await s.currentSaves(), "and the new one has its own").toHaveLength(2);
  }
  await s.goesOn(60);
  await heardOnce(s, comment, "agentsComment", "a new one", actsFor);
  await stayedInReview(s);
}
export async function inReviewSecondPersonAfterwards(s: Scene) {
  await s.begins("in_review");
  const mine = await s.crashes(() => s.says(WORDS)), theirs = await s.says(OTHER_WORDS, s.second);
  await s.goesOn(20);
  await eachInARunOfTheirOwn(s, mine, theirs);
  await stayedInReview(s);
}
/** One run carries an agent's comment, written in a run for the first person, and a person's, and falls. */
export async function inReviewBothHeard(s: Scene, first: "the agent" | "the person", person: Person, whileATurnWorks?: () => Promise<unknown>) {
  let agents = { id: "" }, persons = { id: "" };
  await s.crashes(async () => {
    s.holdsStarts();
    if (first === "the person") persons = await s.says(OTHER_WORDS, person);
    agents = await s.colleagueSays(WORDS);
    if (first === "the agent") persons = await s.says(OTHER_WORDS, person);
    s.startsGo();
    return agents;
  });
  const fallen = await s.fallen();
  expect([fallen.contextSnapshot?.wakeCommentIds, fallen.responsibleUserId], "the fallen run carried both, for that person").toEqual([first === "the agent" ? [agents.id, persons.id] : [persons.id, agents.id], person.id]);
  await whileATurnWorks?.();
  await s.goesOn(30);
  const runs = await s.nextRuns(), story = await s.story();
  // The agent's turn takes that person's message in as it begins: one start, and at the limit an hour it is the person's. After the person's turn
  // the agent's comment has a run of its own, unless the server has put it into that turn while it worked, as it may with the same person's.
  const own = first === "the agent" ? 1 : 2 - await s.putIntoATurn(WORDS);
  expect(runs.map(run => run.status), story).toEqual(Array.from({ length: own }, () => "succeeded"));
  expect([await s.heard(agents, WORDS), await s.heard(persons, OTHER_WORDS)], story).toEqual([1, 1]);
  for (const run of runs) {
    expect(run.responsibleUserId, story).toBe(person.id);
    await s.answersFor(run, person);
  }
  // These two the server writes on every crashed run that it has dealt with: the second one ends that run's access.
  const { systemRecoveryAdoption: _adopted, freshContinuationSupersededAt: _superseded, ...result } = (await s.fallen()).resultJson!;
  expect(result, "else the fallen run stays as it ended").toEqual(s.fellWith());
  expect(await askedPersons(s), story).toEqual([]);
  await stayedInReview(s);
}
export async function inReviewSecondCrash(s: Scene, byPerson: boolean) {
  const comment = await s.crashes(() => byPerson ? s.says(WORDS) : s.colleagueSays(WORDS));
  await s.stage.crashNextOpening();
  await s.goesOn(12, async () => (await s.nextRuns()).some(run => run.status === "failed"));
  await s.pass();
  expect((await s.nextRuns()).map(run => run.errorCode), await s.story()).toEqual([CRASHED]);
  expect(await askedPersons(s), `at once: ${await s.story()}`).toHaveLength(1);
  await s.lastGoodSaveStands();
  await s.goesOn(75);
  expect((await s.nextRuns()).length, await s.story()).toBe(1);
  expect(await askedPersons(s), "the card stays").toHaveLength(1);
  expect(await s.heard(comment, WORDS)).toBe(0);
  await s.lastGoodSaveStands();
}
export const askedPersons = async (s: Scene) => (await s.cards()).filter(card => ["recovery_action", "blocker_attention"].includes(card.kind));
/** The task never left its state, and the review is where it was. */
export async function stayedInReview(s: Scene) {
  expect(await s.statuses(), "in review the whole time").toEqual([]);
  expect((await s.task()).status).toBe("in_review");
}

/** What became of it when it was settled well: one run, in the saved conversation, with the comment once, for this person and nobody else. */
export async function heardOnce(s: Scene, comment: { id: string }, as: keyof Scene["marked"], conversation: "the saved one" | "a new one" = "the saved one", actsFor = s.first) {
  const runs = await s.nextRuns(), turns = await s.newTurns(), story = await s.story();
  expect(runs.map(run => run.status), story).toEqual(["succeeded"]);
  expect(turns.map(turn => s.inSaved(turn)), story).toEqual([conversation === "the saved one"]);
  expect(runs[0]!.nativeSessionId === s.session(), story).toBe(conversation === "the saved one");
  expect(await s.heard(comment, WORDS), story).toBe(1);
  expect(times(turns[0]!.text, WORDS), "and nowhere else in the turn").toBe(1);
  expect(s.marked[as](turns[0]!.text, comment.id), "marked as what it is").toBe(true);
  await s.actsOnlyFor(runs[0]!, actsFor);
  expect((await s.cards()).filter(card => card.kind === "recovery_action"), "no card").toEqual([]);
  return { run: runs[0]!, turn: turns[0]! };
}

/** Both persons were heard, each once and in a run of their own, the first one first and in the saved conversation. */
export async function eachInARunOfTheirOwn(s: Scene, mine: { id: string }, theirs: { id: string }) {
  const [own, other, ...more] = await s.nextRuns(), [turn, otherTurn] = await s.newTurns(), story = await s.story();
  expect([own?.status, other?.status, more.length], story).toEqual(["succeeded", "succeeded", 0]);
  expect(s.inSaved(turn!), story).toBe(true);
  expect([await s.heard(mine, WORDS), await s.heard(theirs, OTHER_WORDS)], story).toEqual([1, 1]);
  expect(times(turn!.text, OTHER_WORDS), `the second person's words are not in the first one's turn: ${story}`).toBe(0);
  expect(times(otherTurn!.text, OTHER_WORDS), "they are in their own").toBeGreaterThan(0);
  await s.actsOnlyFor(own!, s.first);
  await s.actsOnlyFor(other!, s.second);
  await s.neverGoesOnFromTheFallen(other!);
}

type RunState = { status: string; person: string | null; identity: string | null; retryOf: string | null; sameSession: boolean | null; previous: string | null; action: string | null; kept: string | null; preTurn: unknown; again: string | null };
const lastMark = async (db: Db) => Number((await db.execute<{ at: string | null }>(sql`select max(place) as at from crash_scene_notes`))[0]?.at ?? 0);
/** The database's own notes: each state of each run and of each recovery record, and each status of each task, in order. */
async function writesDown(db: Db) {
  await db.execute(sql.raw(`create table if not exists crash_scene_notes (place bigserial primary key, kind text not null, id text not null, entry jsonb not null)`));
  await db.execute(sql.raw(`create or replace function crash_scene_note() returns trigger language plpgsql as $$ begin
    if TG_TABLE_NAME = 'issues' then
      if TG_OP = 'INSERT' or NEW.status is distinct from OLD.status then insert into crash_scene_notes(kind, id, entry) values ('task', NEW.id::text, jsonb_build_object('status', NEW.status)); end if;
    elsif TG_TABLE_NAME = 'issue_recovery_actions' then insert into crash_scene_notes(kind, id, entry) values ('record', NEW.id::text, jsonb_build_object('of', NEW.evidence->'runId', 'next', NEW.evidence->'continuationRunId',
      'cause', NEW.cause, 'status', NEW.status, 'outcome', NEW.outcome, 'owner', NEW.owner_type, 'note', NEW.resolution_note));
    elsif TG_TABLE_NAME = 'agent_wakeup_requests' then insert into crash_scene_notes(kind, id, entry) values ('request', NEW.id::text, jsonb_build_object('status', NEW.status, 'by', NEW.requested_by_actor_type, 'waits', NEW.payload#>'{executionWait,reason}', 'run', NEW.run_id));
    else insert into crash_scene_notes(kind, id, entry) values ('run', NEW.id::text, jsonb_build_object('status', NEW.status, 'person', NEW.responsible_user_id, 'identity', NEW.active_identity_context_id, 'retryOf', NEW.retry_of_run_id,
      'sameSession', NEW.context_snapshot->'requireSameSession', 'previous', NEW.context_snapshot->'previousRunId', 'action', NEW.context_snapshot->'recoveryActionId', 'kept', NEW.context_snapshot->'crashStartKept',
      'preTurn', NEW.context_snapshot->'preTurnRetrySession', 'again', NEW.context_snapshot->'commentAgainAfter')); end if;
    return NEW; end $$`));
  for (const table of ["issues", "heartbeat_runs", "issue_recovery_actions", "agent_wakeup_requests"]) {
    await db.execute(sql.raw(`create or replace trigger crash_scene_note after insert or update on ${table} for each row execute function crash_scene_note()`));
  }
}
