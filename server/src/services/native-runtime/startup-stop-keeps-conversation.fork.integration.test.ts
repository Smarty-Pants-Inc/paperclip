import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { connect, createServer, type Socket } from "node:net";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issues, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt,
  waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, decodeDurablePrpCheckpoint, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { heartbeatService } from "../heartbeat.js";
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

describeEmbeddedPostgres("a person's Stop while a run is still starting (fork)", () => {
  const fixture = nativeRestartFixture();

  async function task(options: { provider?: "pi_rpc" | "codex"; lifecycle?: "per_turn" | "warm"; diskWhole?: boolean } = {}) {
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
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids', ...(holdTurn ? ['--hold-turn'] : [])],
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
    async function comment(userId: string, body: string) {
      const [written] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: written!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: written!.id, wakeCommentId: written!.id, source: "issue.comment",
          wakeReason: "issue_commented" } });
      return written!;
    }
    /** The next run is stopped by this person while it is still starting: the runtime chose the native path, and its
     * executor has not claimed it yet (its coordinator row is held until the Stop is recorded). Returns the run. */
    async function commentThenStopWhileStarting(author: string, stopper: string) {
      let answer: Promise<request.Response> | undefined;
      let gate: Promise<{ attempt: number; leaseOwner: string | null }> | undefined;
      edits.beforeClaim = runId => {
        gate = db.transaction(async tx => {
          const [coordinator] = await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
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
      return (await runs()).find(run => run.id === stopped!.id)!;
    }
    /** The next run is stopped by its person after its executor has claimed it and before it asks for a Runner. The start goes on as soon
     * as the Stop is on record, so its last check refuses it while the press is still on its way. Returns the run and its claim. */
    async function commentThenStopBeforeRunner(author: string) {
      let answer: Promise<request.Response> | undefined;
      const claim = async (runId: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
      let mine: Awaited<ReturnType<typeof claim>> | undefined;
      edits.beforeRunner = async runId => {
        mine = await claim(runId);
        const pressed = Date.now(); answer = stop(runId, author);
        void answer.then(a => console.log("OBS-E stop answered " + a.status + " after " + (Date.now() - pressed) + " ms " + JSON.stringify(a.body).slice(0, 700)), e => console.log("OBS-E stop threw " + e));
        const since = Date.now(); let looks = 0;
        for (let recorded = false; !recorded;) {
          recorded = (await db.select({ is: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? 'startupCancellation', false)` })
            .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.is; looks += 1;
          if (!recorded && Date.now() - since > 25_000) {
            const [row] = await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, result: heartbeatRuns.resultJson, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
            const waits = await db.execute(sql`select pid, state, wait_event_type, wait_event, left(query, 160) as query, extract(epoch from now() - xact_start) as age from pg_stat_activity where datname = current_database() and state <> 'idle' and pid <> pg_backend_pid()`);
            console.log("OBS-E no mark after 30 s, looks " + looks + " row " + JSON.stringify(row) + " waits " + JSON.stringify(waits));
            throw new Error("OBS-E the mark never came");
          }
        }
        console.log("OBS-E mark seen after " + (Date.now() - since) + " ms, looks " + looks);
      };
      await comment(author, "Check April too.");
      const [, stopped] = await drain();
      expect(mine).toMatchObject({ attempt: 1, leaseOwner: expect.any(String) });
      const pressed = await answer!;
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
      // The run can be closed a moment before its executor gives the claim back. Left standing, the claim would end by itself only when it runs out.
      await expect.poll(async () => (await claim(stopped!.id)).leaseOwner, { timeout: Math.max(1, mine!.leaseExpiresAt!.getTime() - Date.now()), interval: 50 }).toBeNull();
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

  /** The run a message started after the stopped run: it continued the task from that run, as the person's message. */
  function expectContinuationOf(next: typeof heartbeatRuns.$inferSelect, stoppedRunId: string) {
    expect(next.status, next.error ?? "the next run").toBe("succeeded");
    expect(next.contextSnapshot).toMatchObject({ previousRunId: stoppedRunId,
      explicitUserContinuation: { previousRunId: stoppedRunId, commentId: expect.any(String) } });
  }

  async function expectNewConversation(t: Task, next: typeof heartbeatRuns.$inferSelect) {
    expect(next.contextSnapshot?.forceFreshSession).toBe(true);
    expect(next.sessionIdBefore).toBeNull();
    expect((await t.opens()).at(-1)).toBe("thread/start:-");
    expect(next.nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect(await t.newSessionLine(next.id)).toBe(true);
  }

  realProcessIt.each(["per_turn", "warm"] as const)(
    "(a) after a person's Stop while the run was starting, that person's next message continues the same conversation (%s Runner)",
    async lifecycle => {
      const t = await task({ lifecycle });
      const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
      expect(await t.providerWork(stopped.id)).toEqual([]);
      await t.comment(t.avery, "Only April, please.");
      const next = (await t.drain()).at(-1)!;
      expectContinuationOf(next, stopped.id);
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

  realProcessIt("(c) after a person's Stop while the run was starting, another person's next message still starts a new conversation", async () => {
    const t = await task();
    const stopped = await t.commentThenStopWhileStarting(t.avery, t.avery);
    await t.comment(t.blake, "Only April, please.");
    const next = (await t.drain()).at(-1)!;
    expectContinuationOf(next, stopped.id);
    await expectNewConversation(t, next);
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
    expectContinuationOf(next, stopped.id);
    await expectNewConversation(t, next);
  }, 180_000);

  // The claim of the refused start's executor stayed standing for about 40 seconds more, and the next message waited for it.
  realProcessIt.each([["one server", false], ["servers that share their work", true]] as const)(
    "(e) a start that is refused because of the Stop before its server heard of it gives its claim back, and the next message goes on at once (%s)", async (_what, shared) => {
      const t = await task(), own = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      const look = setTimeout(() => { void (async () => {
        const rows = await t.runs();
        console.log("OBS-E 90 s: " + JSON.stringify(rows.map(r => ({ id: r.id.slice(0, 8), status: r.status, code: r.errorCode, started: r.startedAt, finished: r.finishedAt, keys: Object.keys(r.resultJson ?? {}) }))));
        console.log("OBS-E 90 s claims: " + JSON.stringify(await t.db.select({ runId: nativeRunFinalizations.runId, phase: nativeRunFinalizations.phase, owner: nativeRunFinalizations.leaseOwner, until: nativeRunFinalizations.leaseExpiresAt }).from(nativeRunFinalizations)));
        console.log("OBS-E 90 s waits: " + JSON.stringify(await t.db.execute(sql`select pid, state, wait_event_type, wait_event, pg_blocking_pids(pid) as by, left(query, 200) as query, extract(epoch from now() - xact_start) as age from pg_stat_activity where datname = current_database() and state <> 'idle' and pid <> pg_backend_pid()`)));
      })().catch(e => console.log("OBS-E look failed " + e)); }, 90_000);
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
        const said = Date.now(); await t.comment(t.avery, "Only April, please."); console.log("OBS-E message taken in " + (Date.now() - said) + " ms");
        const next = (await t.drain()).at(-1)!; console.log("OBS-E drained after " + (Date.now() - said) + " ms");
        expect(next.id).not.toBe(stopped.id);
        expect(next.startedAt!.getTime(), "the message did not wait until the claim had run out").toBeLessThan(mine.leaseExpiresAt!.getTime());
        expect(next.status, next.error ?? "the next run").toBe("succeeded");
        expect(next.nativeSessionId).toBe(t.first.nativeSessionId);
        expect((await t.opens()).at(-1)).toBe(`thread/resume:${t.first.sessionIdAfter}`);
        expect(await t.newSessionLine(next.id)).toBe(false);
      } finally { clearTimeout(look); if (own === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = own; }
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
