import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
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
import * as preparation from "../heartbeat/agent-directory-busy.js";
import { NativeControllerRecoveryWaitingError } from "./native-controller-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import * as warmOwner from "./remote-warm-session-recovery.js";

// Fork suite. A person's message starts a run on the task's kept conversation; that person presses Stop while the run
// is still starting (after the runtime chose the native path, before its executor claims the run), through the board's
// own Stop route; then a message continues the task. Real heartbeat, queue admission, runnerd, PRP and run completion;
// the provider command is a proxy around the fake app server that records each thread the Runner opens or resumes.
describeEmbeddedPostgres("a person's Stop while a run is still starting (fork)", () => {
  const fixture = nativeRestartFixture();

  async function task(options: { provider?: "pi_rpc" | "codex"; lifecycle?: "per_turn" | "warm" } = {}) {
    const provider = options.provider ?? "pi_rpc", lifecycle = options.lifecycle ?? "per_turn";
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), avery = randomUUID(), blake = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "provider-proxy"), report = join(root, "reply.json");
    const calls = join(root, "calls"), hold = join(root, "hold"), held = join(root, "held");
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
    const edits: { beforeClaim?: (runId: string) => void } = {};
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
          runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
          stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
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
        descriptor: async () => (await backend).descriptor(),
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
      const saved = (await runs()).find(run => run.id === stopped!.id)!;
      // A comment can be posted while Stop is still in flight. Recovery must order it
      // against the board press, not the later cancellation write.
      const press = (saved.resultJson?.personStop as { requestedAt?: string } | undefined)?.requestedAt;
      expect(press).toMatch(/\.\d{6}Z$/);
      expect(saved.resultJson?.personStop).toMatchObject({ lastPressedAt: press });
      expect(saved.resultJson?.cancellation).toMatchObject({ source: "operator", recordedAt: press });
      return saved;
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
    return { db, heartbeat, companyId, agentId, issueId, avery, blake, first: first!, drain, runs, comment, stop, commentThenStopWhileStarting,
      newSessionLine, providerWork, hold: () => writeFile(hold, ""), held: () => existsSync(held),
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

  // The first try waits for another server and gives up its place. The server then claims the same run again and prepares it.
  realProcessIt("(e) after a person's Stop while the server prepared its own second try, that person's next message continues the same conversation", async () => {
    const t = await task();
    const prepare = preparation.prepareWithAgentDirectoryDeferral;
    const prepares = vi.spyOn(preparation, "prepareWithAgentDirectoryDeferral");
    const waits = vi.spyOn(warmOwner, "waitForWarmPredecessorOfSameRunRetry");
    let tries = 0, stoppedId = "", claimed: unknown, answer: number | undefined;
    try {
      waits.mockImplementationOnce(async () => { throw new NativeControllerRecoveryWaitingError(new Date()); });
      prepares.mockImplementation(async (files, options) => {
        if (++tries === 2) {
          stoppedId = (await t.runs()).at(-1)!.id;
          [claimed] = await t.db.select({ attempt: nativeRunFinalizations.attempt, leaseOwner: nativeRunFinalizations.leaseOwner })
            .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, stoppedId));
          answer = (await t.stop(stoppedId, t.avery)).status;
        }
        return prepare(files, options);
      });
      await t.comment(t.avery, "Check April too.");
      await t.drain();
      await waitForCondition("the Stop on the second try", () => answer !== undefined, 60_000);
      await t.drain();
    } finally {
      prepares.mockRestore();
      waits.mockRestore();
    }
    expect({ claimed, answer }).toEqual({ claimed: { attempt: 0, leaseOwner: expect.stringContaining(":resume:") }, answer: 200 });
    expect(await t.providerWork(stoppedId)).toEqual([]);
    await t.comment(t.avery, "Only April, please.");
    const next = (await t.drain()).at(-1)!;
    expect(next.id, "the message is answered by a run of its own").not.toBe(stoppedId);
    expectContinuationOf(next, stoppedId);
    expect(next.contextSnapshot?.forceFreshSession).toBeUndefined();
    expect(next.nativeSessionId).toBe(t.first.nativeSessionId);
    expect((await t.opens()).at(-1)).toBe(`thread/resume:${t.first.sessionIdAfter}`);
    expect(await t.newSessionLine(next.id)).toBe(false);
  }, 180_000);
});
