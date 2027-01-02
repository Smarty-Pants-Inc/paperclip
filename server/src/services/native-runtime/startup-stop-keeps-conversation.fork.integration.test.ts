import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { connect, createServer, type Socket } from "node:net";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issues, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt,
  waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, decodeDurablePrpCheckpoint, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { heartbeatService } from "../heartbeat.js";
import { issueService } from "../issues.js";
import { stopTaskPauseTurn } from "../pause-turn-before-cancel.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { giveBackClaimOfStoppedStart } from "./stopped-before-runner.fork.js";

// Fork suite. A person's message starts a run on the task's kept conversation; that person presses Stop while the run
// is still starting (after the runtime chose the native path, before its executor claims the run), through the board's
// own Stop route; then a message continues the task. Real heartbeat, queue admission, runnerd, PRP and run completion;
// the provider command is a proxy around the fake app server that records each thread the Runner opens or resumes.
/** The way from the Runner to its server, through a port of its own that a test can cut. It is open again at once. */
async function line(target: string) {
  const { hostname, port } = new URL(target), open = new Set<Socket>();
  const server = createServer(runner => {
    const upstream = connect(Number(port), hostname);
    for (const [from, to] of [[runner, upstream], [upstream, runner]] as const) {
      open.add(from);
      from.pipe(to);
      from.on("error", () => to.destroy()).on("close", () => { open.delete(from); to.destroy(); });
    }
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  server.unref();
  return { url: target.replace(`:${port}`, `:${(server.address() as { port: number }).port}`), cut: () => { for (const socket of open) socket.destroy(); } };
}

// The Stop route's own server part: the same stand-in model as the fixture's, because in the product both are one server.
vi.mock("../heartbeat.js", async original => {
  const real = await original<typeof import("../heartbeat.js")>(), stand = globalThis as { standIn?: unknown };
  return { ...real, heartbeatService: (db: never, options: { nativeSessionBackendFactory?: unknown } = {}) => {
    stand.standIn = options.nativeSessionBackendFactory ?? stand.standIn;
    return real.heartbeatService(db, { ...options, nativeSessionBackendFactory: stand.standIn } as never);
  } };
});

describeEmbeddedPostgres("a person's Stop while a run is still starting (fork)", () => {
  const fixture = nativeRestartFixture();

  async function task(options: { noHeldResult?: boolean; provider?: "pi_rpc" | "codex"; lifecycle?: "per_turn" | "warm"; diskWhole?: boolean } = {}) {
    const provider = options.provider ?? "pi_rpc", lifecycle = options.lifecycle ?? "per_turn";
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), avery = randomUUID(), blake = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "provider-proxy"), report = join(root, "reply.json");
    const calls = join(root, "calls"), hold = join(root, "hold"), held = join(root, "held");
    const slow = join(root, "slow"), reading = join(root, "reading"), lines: Awaited<ReturnType<typeof line>>[] = [];
    await mkdir(root);
    await writeFile(calls, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, existsSync, rmSync, writeFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
// A provider started while the file 'hold' exists keeps its turn open until the Runner interrupts it; 'held' says so.
const holdTurn = existsSync(${JSON.stringify(hold)});
if (holdTurn) { rmSync(${JSON.stringify(hold)}); writeFileSync(${JSON.stringify(held)}, ''); }
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--durable-turn-ids', ...(holdTurn ? ['--hold-turn'] : []), ...(holdTurn && ${!!options.noHeldResult} ? [] : ['--terminal-result-file', ${JSON.stringify(report)}])],
  { stdio: ['pipe', 'pipe', 'inherit'] });
const pi = ${JSON.stringify(provider === "pi_rpc")};
const requests = new Map();
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line);
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (pi && frame.result && request) {
    const {method, params} = request;
    if (method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (method === 'thread/start' || method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: params.cwd }, model: params.model };
    }
    if (method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'thread/start' || method === 'thread/resume') appendFileSync(${JSON.stringify(calls)}, method + ':' + (params.threadId ?? '-') + '\\n');
  // The sandbox's disk is still coming back: the saved conversation can't be read while the file 'slow' is there. 'reading' says so.
  if (method === 'thread/resume' && existsSync(${JSON.stringify(slow)})) return writeFileSync(${JSON.stringify(reading)}, '');
  child.stdin.write(line+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    for (const [id, name] of [[avery, "Avery"], [blake, "Blake"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${name.toLowerCase()}-${id.slice(0, 8)}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active",
        membershipRole: id === avery ? "owner" : "member" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: avery }).where(eq(companies.id, companyId));
    const model = provider === "pi_rpc" ? "example/model" : "test-model";
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider, model, lifecycleMode: lifecycle }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: avery, createdByUserId: avery });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const edits: { beforeClaim?: (runId: string) => void; beforeRunner?: (runId: string) => Promise<void> } = {};
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({
          ...(provider === "pi_rpc" ? { provider: "pi_rpc" as const, piProxyPath: proxy, piRpcModel: model, codexCommand: fakeCodexAppServer }
            : { codexCommand: proxy }),
          runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [], sandboxDiskRestoring: () => !options.diskWhole && existsSync(slow),
          stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: async authority => {
            const registration = await registerRunnerPrpAuthority({ companyId, runId, authority }), way = await line(registration.connectUrl);
            lines.push(way);
            return { ...registration, connectUrl: way.url };
          },
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      // Called once the runtime chose the native path for the run, before its executor starts.
      const gate = edits.beforeClaim;
      delete edits.beforeClaim;
      gate?.(execution.binding.runId);
      const backend = driver(execution);
      return {
        // The executor has claimed the run and asks what its Runner can do. It has not asked for that Runner.
        descriptor: async () => {
          const gate = edits.beforeRunner;
          delete edits.beforeRunner;
          await gate?.(execution.binding.runId);
          return (await backend).descriptor();
        },
        openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options),
      };
    } });
    // The board's own routes, as the signed-in person who sends the request.
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: String(req.header("x-person")), companyIds: [companyId],
        isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const stop = (runId: string, userId: string) => request(app).post(`/api/heartbeat-runs/${runId}/cancel`).set("x-person", userId).send({})
      .then(response => response);
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    async function drain() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      return runs();
    }
    /** A person's message on the task, with the wake the comment route gives the assignee. */
    async function comment(userId: string, body: string, afterSave?: (id: string) => Promise<void>) {
      const [written] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body }).returning();
      await afterSave?.(written!.id);
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: written!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: written!.id, wakeCommentId: written!.id, source: "issue.comment",
          wakeReason: "issue_commented" } });
      return written!;
    }
    /** The next run is stopped by this person while it is still starting: the runtime chose the native path, and its
     * executor has not claimed it yet (its coordinator row is held until the Stop is recorded). Returns the run. */
    async function commentThenStopWhileStarting(author: string, stopper: string, queue?: () => Promise<void>) {
      let answer: Promise<request.Response> | undefined;
      let gate: Promise<{ attempt: number; leaseOwner: string | null }> | undefined;
      edits.beforeClaim = runId => {
        gate = db.transaction(async tx => {
          const [coordinator] = await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
          await queue?.();
          answer = stop(runId, stopper);
          await waitForCondition("the person's Stop recorded on the starting run", async () =>
            (await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]?.result
              ?.startupCancellation != null, 30_000);
          return { attempt: coordinator!.attempt, leaseOwner: coordinator!.leaseOwner };
        });
      };
      await comment(author, "Check April too.");
      const [, stopped] = await drain();
      // The Stop landed before the executor's claim.
      expect(await gate).toEqual({ attempt: 0, leaseOwner: null });
      expect((await answer!).status).toBe(200);
      expect(stopped).toMatchObject({ status: "cancelled", resultJson: {
        startupCancellation: expect.any(Object), cancelledByActorType: "user", cancelledByUserId: stopper,
        nativeCancellation: { scope: "run", reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: false } } });
      const saved = (await runs()).find(run => run.id === stopped!.id)!;
      // A comment can be posted while Stop is still in flight. Recovery must order it
      // against the board press, not the later cancellation write.
      const press = (saved.resultJson?.personStop as { requestedAt?: string } | undefined)?.requestedAt;
      expect(press).toMatch(/\.\d{6}Z$/);
      expect(saved.resultJson?.personStop).toMatchObject({ lastPressedAt: press });
      expect(saved.resultJson?.cancellation).toMatchObject({ source: "operator", recordedAt: press });
      return saved;
    }
    /** The next run is stopped by its person after its executor has claimed it and before it asks for a Runner. The start goes on as soon
     * as the Stop is on record, so its last check refuses it while the press is still on its way. Returns the run and its claim. */
    async function commentThenStopBeforeRunner(author: string) {
      let answer: Promise<request.Response> | undefined;
      const claim = async (runId: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
      let mine: Awaited<ReturnType<typeof claim>> | undefined;
      edits.beforeRunner = async runId => {
        mine = await claim(runId);
        answer = stop(runId, author);
        for (let recorded = false; !recorded;) recorded = (await db.select({ is: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? 'startupCancellation', false)` })
          .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.is;
      };
      await comment(author, "Check April too.");
      const [, stopped] = await drain();
      expect(mine).toMatchObject({ attempt: 1, leaseOwner: expect.any(String) });
      const pressed = await answer!;
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
      // The run can be closed a moment before its executor gives the claim back. Left standing, the claim would end by itself only when it runs out,
      // twenty minutes later. That was so whenever the Stop reached the start between that last check and the end of its executor.
      await expect.poll(async () => (await claim(stopped!.id)).leaseOwner, { timeout: 20_000, interval: 50 }).toBeNull();
      return { stopped: (await runs()).find(run => run.id === stopped!.id)!, mine: mine!, claim: await claim(stopped!.id) };
    }
    /** The "New session" line the thread shows for a run that started a new conversation. */
    const newSessionLine = async (runId: string) => (await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.issueId, issueId), sql`${issueComments.presentation}->>'kind' = 'system_notice'`,
      sql`${issueComments.conversationSessionGeneration} is not null`, sql`${issueComments.metadata}->>'sourceRunId' = ${runId}`))).length > 0;
    const providerWork = async (runId: string) => (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, runId))).map(event => event.type).filter(type => /^(harness|session|turn|item|provider)\./.test(type));
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    const [first] = await drain();
    expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
    expect(first!.sessionIdAfter).toBeTruthy();
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    return { db, heartbeat, companyId, agentId, issueId, avery, blake, first: first!, drain, runs, comment, stop, commentThenStopWhileStarting, commentThenStopBeforeRunner,
      newSessionLine, providerWork, hold: () => writeFile(hold, ""), held: () => existsSync(held),
      diskIsSlow: () => writeFile(slow, ""), diskIsBack: () => rm(slow), reading: () => existsSync(reading), cutLine: () => lines.at(-1)!.cut(),
      opens: async () => (await readFile(calls, "utf8")).trim().split("\n") };
  }
  type Task = Awaited<ReturnType<typeof task>>;

  async function expectOneAnswer(t: Task, next: typeof heartbeatRuns.$inferSelect) {
    expect(next.status, next.error ?? "the next run").toBe("succeeded");
    expect(next.contextSnapshot?.explicitUserContinuation).toBeUndefined();
    expect(await t.runs()).toHaveLength(3);
    expect(await t.db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, t.companyId), eq(issueComments.issueId, t.issueId),
      eq(issueComments.createdByRunId, next.id), eq(issueComments.authorAgentId, t.agentId)))).toHaveLength(1);
  }

  async function expectNewConversation(t: Task, next: typeof heartbeatRuns.$inferSelect) {
    expect(next.contextSnapshot?.forceFreshSession).toBe(true);
    expect(next.sessionIdBefore).toBeNull();
    expect((await t.opens()).at(-1)).toBe("thread/start:-");
    expect(next.nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect(await t.newSessionLine(next.id)).toBe(true);
  }

  realProcessIt.each(["Avery first", "Blake first"] as const)(
    "a second Stop returns only the presser's message when both wakes come later (%s)", async order => {
      const t = await task();
      const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
      const first = order === "Avery first" ? t.avery : t.blake;
      const last = first === t.avery ? t.blake : t.avery;
      let firstId = "";
      const latter = await t.comment(last, "My question: " + last, async () => {
        firstId = (await t.comment(first, "My question: " + first, async () => {
          expect((await t.stop(stopped.id, t.avery)).status).toBe(200);
        })).id;
      });
      const [held, wanted] = first === t.avery ? [firstId, latter.id] : [latter.id, firstId];
      const runs = await t.drain();
      const mark = runs[1]!.resultJson?.personStop as { returned: string[] };
      expect(mark.returned.filter(id => id === held)).toHaveLength(1);
      expect(mark.returned).not.toContain(wanted);
      expect(runs).toHaveLength(3);
      expect(runs[2]!.status).toBe("succeeded");
      expect(runs[2]!.contextSnapshot?.wakeCommentId).toBe(wanted);
      expect(runs[2]!.contextSnapshot?.wakeCommentIds ?? []).not.toContain(held);
    }, 120_000);

  realProcessIt.each(["live", "cancel", "opening", "twice", "closed", "reassigned", "reverse"] as const)(
    "a different person's waiting words continue once after Stop (%s)", async phase => {
      const t = await task({ provider: ["live", "opening", "twice"].includes(phase) ? "pi_rpc" : "codex", noHeldResult: true });
      let blake = "", held = "", runId = "";
      const keep = async (id: string) => {
        if (runId) await t.db.update(issueComments).set({ chatDeliveryIntent: { mode: "queue", runId, revision: randomUUID(), state: "pending" } })
          .where(eq(issueComments.id, id));
      };
      const queue = async () => {
        const theirs = async () => (await t.comment(t.blake, "Blake still needs June.", keep)).id;
        if (phase === "reverse") blake = await theirs();
        held = (await t.comment(t.avery, "Take this back.", keep)).id;
        if (!blake) blake = await theirs();
      };
      if (phase !== "opening" && phase !== "twice") {
        await t.hold();
        const draining = t.comment(t.avery, "Check April too.").then(() => t.drain());
        await waitForCondition("the provider has a live turn", async () => {
          const run = (await t.runs())[1];
          runId = run?.id ?? "";
          return !!run && t.held() && (await t.providerWork(run.id)).includes("turn.started");
        }, 60_000);
        await queue();
        const waiting = await t.db.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        for (const id of [held, blake]) expect(JSON.stringify(waiting.map(w => w.payload))).toContain(id);
        if (phase === "closed") await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, t.issueId));
        if (phase === "reassigned") {
          const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer",
            status: "idle", adapterType: "paperclip_runner" }).returning();
          await t.db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, t.issueId));
        }
        expect((await t.stop(runId, t.avery)).status).toBe(200);
        await draining;
      } else {
        runId = (await t.commentThenStopWhileStarting(t.avery, t.avery, queue)).id;
        if (phase === "twice") expect((await t.stop(runId, t.avery)).status).toBe(200);
      }
      const runs = await t.drain();
      const returned = (runs[1]!.resultJson?.personStop as { returned?: string[] })?.returned ?? [];
      expect(runs[1]!.status).toBe("cancelled");
      if (phase === "closed" || phase === "reassigned") {
        expect(runs).toHaveLength(2);
        return;
      }
      expect(returned).toContain(held);
      expect(returned).not.toContain(blake);
      expect(runs).toHaveLength(3);
      expect(runs[2]!.status, runs[2]!.error ?? phase).toBe("succeeded");
      expect(runs[2]!.responsibleUserId).toBe(t.blake);
      expect(runs[2]!.sessionIdBefore).toBe(t.first.sessionIdAfter);
      expect(runs[2]!.contextSnapshot?.wakeCommentId).toBe(blake);
      expect(runs[2]!.contextSnapshot?.wakeCommentIds ?? []).not.toContain(held);
    }, 150_000);

  // The same as with waiting words, for the turn that a changed title or text of the task is owed (task-text-turn.fork.ts).
  realProcessIt.each(["one of them presses Stop", "both press Stop at once", "both press Stop, one after the other", "one of them pauses the task"] as const)(
    "two people change the task's title and text during a turn and %s", async who => {
      const t = await task({ noHeldResult: true });
      await t.hold();
      const draining = t.comment(t.avery, "Check April too.").then(() => t.drain());
      let runId = "";
      await waitForCondition("the provider has a live turn", async () => {
        runId = (await t.runs())[1]?.id ?? "";
        return !!runId && t.held() && (await t.providerWork(runId)).includes("turn.started");
      }, 60_000);
      await issueService(t.db).update(t.issueId, { title: "Blake's title", actorUserId: t.blake });
      await issueService(t.db).update(t.issueId, { description: "Avery's text", actorUserId: t.avery });
      const both = who.startsWith("both"), paused = who === "one of them pauses the task";
      // A Pause of the task ends the turn as a Stop does, and takes nothing back.
      if (paused) expect(await stopTaskPauseTurn(t.db, runId, t.avery, randomUUID())).toBe(true);
      else {
        const first = t.stop(runId, t.avery);
        if (who === "both press Stop, one after the other") await first;
        const presses = await Promise.all([first, ...(both ? [t.stop(runId, t.blake)] : [])]);
        // 202: the turn already ends, and the press is on record for it.
        for (const press of presses) expect([200, 202]).toContain(press.status);
      }
      await draining;
      const runs = await t.drain();
      expect(runs[1]!.status).toBe("cancelled");
      const [saved] = await t.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.agentId, t.agentId), sql`${agentWakeupRequests.payload}->>'mutation' = 'task_text_change'`));
      const turns = runs.filter(run => run.contextSnapshot?.wakeReason === "issue_text_changed");
      if (both) {
        expect(saved).toMatchObject({ status: "cancelled", runId: null });
        expect(turns).toEqual([]);
        return;
      }
      // Whoever pressed Stop asks for nothing any more: the turn is the other one's.
      expect(saved).toMatchObject({ status: "completed", requestedByActorId: paused ? t.avery : t.blake });
      expect(turns).toHaveLength(1);
      expect(turns[0]!.status, turns[0]!.error ?? "the turn for the other one").toBe("succeeded");
      expect(turns[0]!.contextSnapshot?.paperclipIssue).toMatchObject({ title: "Blake's title", description: "Avery's text" });
    }, 150_000);

  realProcessIt.each([["somebody else's change of the task's text gets its turn", true], ["the presser's own one gets none", false],
  ] as const)("after a Stop of a starting run %s", async (_what, theirs) => {
    const t = await task();
    await t.commentThenStopWhileStarting(t.avery, t.avery, async () => {
      await issueService(t.db).update(t.issueId, { title: "Another title", actorUserId: theirs ? t.blake : t.avery });
    });
    const runs = await t.drain();
    expect(runs.map(run => [run.status, run.contextSnapshot?.wakeReason])).toEqual([["succeeded", "manual"], ["cancelled", "issue_commented"],
      ...(theirs ? [["succeeded", "issue_text_changed"]] : [])]);
  }, 120_000);

  realProcessIt("when both authors press Stop their own waiting words stay returned", async () => {
    const t = await task();
    const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
    let blake = "";
    const avery = await t.comment(t.avery, "Avery's held message", async () => {
      blake = (await t.comment(t.blake, "Blake's held message", async () => {
        expect((await t.stop(stopped.id, t.avery)).status).toBe(200);
        expect((await t.stop(stopped.id, t.blake)).status).toBe(200);
      })).id;
    });
    const runs = await t.drain();
    expect(runs).toHaveLength(2);
    expect(runs[1]!.resultJson?.personStop).toMatchObject({ returned: expect.arrayContaining([avery.id, blake]) });
  }, 120_000);

  realProcessIt("a second Stop returns a saved comment even before its wake arrives", async () => {
    const t = await task();
    const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
    // The comment route commits before posting its wake. Put the second press in that gap.
    await t.comment(t.avery, "Leave April out.", async id => {
      expect((await t.stop(stopped.id, t.avery)).status).toBe(200);
      const current = (await t.runs()).find(run => run.id === stopped.id)!;
      expect(current.resultJson?.personStop).toMatchObject({ returned: expect.arrayContaining([id]) });
    });
    expect(await t.drain()).toHaveLength(2);
    await t.comment(t.avery, "Only May, please.");
    const runs = await t.drain();
    expect(runs).toHaveLength(3);
    expect(runs.at(-1)?.status).toBe("succeeded");
  }, 120_000);

  realProcessIt.each(["per_turn", "warm"] as const)(
    "(a) after a person's Stop while the run was starting, that person's next message continues the same conversation (%s Runner)",
    async lifecycle => {
      const t = await task({ lifecycle });
      const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
      expect(await t.providerWork(stopped.id)).toEqual([]);
      await t.comment(t.avery, "Only April, please.");
      const next = (await t.drain()).at(-1)!;
      await expectOneAnswer(t, next);
      expect(next.contextSnapshot?.forceFreshSession).toBeUndefined();
      expect(next.sessionIdBefore).toBe(t.first.sessionIdAfter);
      expect(next.nativeSessionId).toBe(t.first.nativeSessionId);
      expect((await t.opens()).at(-1)).toBe(`thread/resume:${t.first.sessionIdAfter}`);
      expect(await t.newSessionLine(next.id)).toBe(false);
    }, 180_000);

  // A Stop after the turn started is not a Stop while starting. Here the Stop reaches the live session and the run commits
  // its cancellation, so no recovery hold is left and the next message is an ordinary one: the product kept the
  // conversation before this change too. The new check is never asked about such a run.
  realProcessIt("(b) a person's Stop after the turn started is handled as before: the run reached its turn and the Stop reached its session", async () => {
    const t = await task({ provider: "codex" });
    await t.hold();
    // The wake can run the turn before it returns: the drain and the Stop go on beside it.
    const draining = t.comment(t.avery, "Check April too.").then(() => t.drain());
    let runId = "";
    await waitForCondition("the run's turn started and is held open", async () => {
      const [run] = (await t.runs()).filter(candidate => candidate.id !== t.first.id);
      runId = run?.id ?? "";
      return Boolean(run) && t.held() && (await t.providerWork(run!.id)).includes("turn.started");
    }, 60_000);
    expect((await t.stop(runId, t.avery)).status).toBe(200);
    await draining;
    const stopped = (await t.runs()).find(run => run.id === runId)!;
    expect(stopped).toMatchObject({ status: "cancelled", resultJson: { cancelledByUserId: t.avery, firstTurnDispatchCommitted: true,
      nativeCancellation: { dispatchState: "acknowledged", dispatched: true } } });
    await t.comment(t.avery, "Only April, please.");
    const next = (await t.drain()).at(-1)!;
    expect(next.status, next.error ?? "the next run").toBe("succeeded");
    expect(next.contextSnapshot?.explicitUserContinuation).toBeUndefined();
    expect(next.sessionIdBefore).toBe(t.first.sessionIdAfter);
    expect(await t.newSessionLine(next.id)).toBe(false);
  }, 180_000);

  realProcessIt("(c) another writer gets the conversation an ordinary message would use on this account", async () => {
    const t = await task();
    const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
    expect(await t.providerWork(stopped.id)).toEqual([]);
    await t.comment(t.blake, "Only April, please.");
    const next = (await t.drain()).at(-1)!;
    await expectOneAnswer(t, next);
    expect(next.contextSnapshot?.forceFreshSession).toBeUndefined();
    expect(next.sessionIdBefore).toBe(t.first.sessionIdAfter);
    expect(next.nativeSessionId).toBe(t.first.nativeSessionId);
    expect((await t.opens()).at(-1)).toBe(`thread/resume:${t.first.sessionIdAfter}`);
    expect(await t.newSessionLine(next.id)).toBe(false);
  }, 180_000);

  realProcessIt("(d) a Stop while the run was starting whose run journaled a Runner work command still starts a new conversation", async () => {
    const t = await task();
    const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
    // The stopped run's controller journal holds one Runner work command (a remote Runner's controller journals each
    // command before it sends it), written through the product's own checkpoint writer.
    const identity = { runnerInstanceId: stopped.runnerInstanceId ?? "runner-1", environmentLeaseId: "environment-lease-1",
      normalizedSessionId: stopped.nativeSessionId ?? "session-1", runId: stopped.id, turnId: `turn-${stopped.id}`, itemId: `item-${stopped.id}` };
    const prepare = { schema: "paperclip.prp.command.v1", commandId: "command_prp_00000001", controllerSeq: 1, type: "run.prepare",
      issuedAt: new Date().toISOString(), payload: {}, status: "completed", result: null };
    const state = { schema: "paperclip.runner.durable.control-plane-state.v2", identity, tickets: {}, leases: {}, connectionCount: 1,
      commandDeliveryCounts: {}, duplicateCommandResults: 0, freshBootstraps: 0, malformedFrames: 0, lastLeaseId: null,
      lastLeaseExpiresAt: null, checkpointEventPolicy: "control-v1" };
    const records = new Map<string, string>([
      ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", runnerVersion: "0.1.0",
        runnerDigest: `sha256:${createHash("sha256").update("runner").digest("hex")}`, state })],
      ["cursor", JSON.stringify({ ackedSourceSeq: 0, replayDeliveries: 0, commandCount: 1, eventCount: 0 })],
      ["command:1", JSON.stringify(prepare)],
    ]);
    await t.db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId: t.companyId, issueId: t.issueId, runId: stopped.id },
      decodeDurablePrpCheckpoint(records)));
    expect(await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
      .where(eq(nativeRunnerCheckpoints.runId, stopped.id))).not.toHaveLength(0);
    await t.comment(t.avery, "Only April, please.");
    const next = (await t.drain()).at(-1)!;
    await expectOneAnswer(t, next);
    await expectNewConversation(t, next);
  }, 180_000);

  // The claim of the refused start's executor stayed standing for about 40 seconds more, and the next message waited for it.
  realProcessIt.each([["one server", false], ["servers that share their work", true]] as const)(
    "(e) a start that is refused because of the Stop before its server heard of it gives its claim back, and the next message goes on at once (%s)", async (_what, shared) => {
      const t = await task(), own = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      if (shared) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; else delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      try {
        const { stopped, mine, claim } = await t.commentThenStopBeforeRunner(t.avery);
        expect(stopped.status, stopped.error ?? "").toBe("cancelled");
        expect(await t.providerWork(stopped.id)).toEqual([]);
        expect(claim).toMatchObject({ phase: "terminal_failure", leaseOwner: null });
        // Only that executor's own claim, and only of a start that asked for no Runner.
        const its = { leaseOwner: mine.leaseOwner!, attempt: mine.attempt }, stands = { phase: "observed", ...its, leaseExpiresAt: new Date(Date.now() + 60_000) };
        for (const [what, row, asked] of [["another controller's", { ...stands, leaseOwner: "another" }, false], ["a later try's", { ...stands, attempt: its.attempt + 1 }, false],
          ["one that asked for a Runner", stands, true], ["its own", stands, false]] as const) await t.db.transaction(async tx => {
          await tx.update(nativeRunFinalizations).set(row).where(eq(nativeRunFinalizations.runId, stopped.id));
          if (asked) await tx.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: stopped.id, agentId: t.agentId, seq: 1_000_000, eventType: PROCESS_START_REQUESTED });
          expect(await giveBackClaimOfStoppedStart(tx as unknown as typeof t.db, stopped, its), what).toBe(what === "its own");
          tx.rollback();
        }).catch((error: Error) => { if (error.constructor.name !== "TransactionRollbackError") throw error; });
        await t.comment(t.avery, "Only April, please.");
        const next = (await t.drain()).at(-1)!;
        expect(next.id).not.toBe(stopped.id);
        expect(next.startedAt!.getTime(), "the message did not wait until the claim had run out").toBeLessThan(mine.leaseExpiresAt!.getTime());
        expect(next.status, next.error ?? "the next run").toBe("succeeded");
        expect(next.nativeSessionId).toBe(t.first.nativeSessionId);
        expect((await t.opens()).at(-1)).toBe(`thread/resume:${t.first.sessionIdAfter}`);
        expect(await t.newSessionLine(next.id)).toBe(false);
      } finally { if (own === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = own; }
    }, 180_000);
  // The server waits up to 162 s for such a start. A person who presses Stop doesn't.
  realProcessIt.each(["per_turn", "warm"] as const)(
    "(e) a person's Stop while Pi waits for the sandbox's disk ends the start, and the next message goes on in the same conversation (%s Runner)",
    async lifecycle => {
      const t = await task({ lifecycle });
      await t.diskIsSlow();
      const draining = t.comment(t.avery, "Check April too.").then(() => t.drain());
      await waitForCondition("Pi asks for the saved conversation", async () => t.reading(), 60_000);
      const runId = (await t.runs()).find(run => run.id !== t.first.id)!.id, pressed = performance.now();
      const answer = await t.stop(runId, t.avery), answered = performance.now() - pressed;
      await draining;
      const ended = performance.now() - pressed, stopped = (await t.runs()).find(run => run.id === runId)!;
      expect({ status: answer.status, answered: answered < 20_000, ended: ended < 25_000 }, `${Math.round(answered)} ms, ${Math.round(ended)} ms, ${JSON.stringify(answer.body)}`)
        .toEqual({ status: 200, answered: true, ended: true });
      expect(stopped).toMatchObject({ status: "cancelled", resultJson: { cancelledByUserId: t.avery,
        nativeCancellation: { scope: "run", dispatchState: "acknowledged" } } });
      await t.diskIsBack();
      await t.comment(t.avery, "Only April, please.");
      const next = (await t.drain()).at(-1)!;
      expect(next.status, next.error ?? "the next run").toBe("succeeded");
      expect(next.sessionIdBefore).toBe(t.first.sessionIdAfter);
      expect(next.nativeSessionId).toBe(t.first.nativeSessionId);
      expect((await t.opens()).at(-1)).toBe(`thread/resume:${t.first.sessionIdAfter}`);
      expect(await t.newSessionLine(next.id)).toBe(false);
    }, 240_000);

  // A Runner whose line breaks while it starts Pi signs in again only after the start, so it can't hear the Stop before.
  realProcessIt.each(["per_turn", "warm"] as const)(
    "(f) the line to the Runner breaks while Pi starts, then a person presses Stop: the next message goes on in the same conversation (%s Runner)",
    async lifecycle => {
      const t = await task({ lifecycle, diskWhole: true });
      await t.diskIsSlow();
      const draining = t.comment(t.avery, "Check April too.").then(() => t.drain());
      await waitForCondition("Pi asks for the saved conversation", async () => t.reading(), 60_000);
      t.cutLine();
      await new Promise(resolve => setTimeout(resolve, 2_000));
      const runId = (await t.runs()).find(run => run.id !== t.first.id)!.id, answer = await t.stop(runId, t.avery);
      await draining;
      const stopped = (await t.runs()).find(run => run.id === runId)!;
      expect(["cancelled", "failed"], `${stopped.status}, the Stop was answered with ${answer.status}`).toContain(stopped.status);
      await t.diskIsBack();
      await t.comment(t.avery, "Only April, please.");
      const next = (await t.drain()).at(-1)!;
      expect(next.id).not.toBe(runId);
      expect(next.status, next.error ?? "the next run").toBe("succeeded");
      expect((await t.opens()).at(-1)).toBe(`thread/resume:${t.first.sessionIdAfter}`);
      expect(await t.newSessionLine(next.id)).toBe(false);
    }, 240_000);
});
