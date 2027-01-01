import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import { expect, onTestFinished } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments,
  issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt,
  waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { HANDED_ON_FOR, NOT_ON_THEIR_ACCESS, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createAgentLifecycle } from "../agent-lifecycle.js";
import { contextCompactionService } from "../context-compaction.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { heartbeatService } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { buildLowTrustSourceTrust } from "../source-trust.js";
import { requestTaskRetry } from "../task-retry.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Shown = { id: string; authorType: string; body: string; bodyTruncated?: boolean; note?: string };
/** One turn as the provider received it. */
type Turn = { thread: string; compact: boolean; text: string; messages: Shown[] };
type Sent = { comment: { id: string }; turn: Turn };

const json = (value: unknown) => (value ?? {}) as Record<string, any>;
/** What a turn says beside a message it carries whole after an earlier one showed it cut. */
const SHORTENED = "You saw this one shortened.";
const SHORTENED_BEFORE_LATER = "You saw this one shortened; it was written before later messages you already have; what was said later still holds.";
/** What a turn says of messages that a cut turn carried. */
const IN_CUT_TURN = "These messages may already stand in the turn that was cut. Check what was done before you do it again.";
/** And of those whose turn a person stopped. */
const IN_STOPPED_TURN = "A person stopped the turn that carried these messages. They are not new work: check what was done, and go on with them only if a later message or this wake asks for it.";

// Fork suite. A task with a long history keeps one provider conversation over many wakes. Real heartbeat, queue admission,
// runnerd, PRP and run completion on a real database; the provider command is a proxy around the fake app server that
// records the text of every turn the Runner starts. Each assertion reads that text: what the conversation was told.
describeEmbeddedPostgres("a long task's kept conversation is told only what is new (fork)", () => {
  const fixture = nativeRestartFixture();

  async function task(options: { provider?: "pi_rpc" | "codex"; history?: number; bytes?: number } = {}) {
    const provider = options.provider ?? "codex", history = options.history ?? 400, bytes = options.bytes ?? 940;
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), helper = randomUUID(), issueId = randomUUID(), avery = randomUUID(), blake = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "provider-proxy"), report = join(root, "reply.json");
    const turnLog = join(root, "turns"), refuseResume = join(root, "refuse-resume");
    const crashOnResume = join(root, "crash-on-resume"), failTurns = join(root, "fail-turns"), holdTurn = join(root, "hold-turn");
    const releaseTurn = join(root, "release-turn"), readsNothing = join(root, "reads-nothing");
    await mkdir(root);
    await writeFile(turnLog, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, existsSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const pi = ${JSON.stringify(provider === "pi_rpc")};
const requests = new Map();
// The fake app server gives every new thread the same id. A real provider does not: number them.
const count = ${JSON.stringify(join(root, "threads"))};
const threads = () => existsSync(count) ? Number(readFileSync(count, 'utf8')) : 0;
// The provider dies: the Runner sees its process end.
const die = flag => { rmSync(flag); child.kill('SIGKILL'); process.exit(1); };
// A held turn works on until it is interrupted: what comes after its start is kept back.
let held, stopping = false, joined = 0;
setInterval(() => {
  if (!held || !existsSync(${JSON.stringify(releaseTurn)})) return;
  rmSync(${JSON.stringify(releaseTurn)});
  const frames = held;
  held = undefined;
  write(frames);
}, 50);
// The end of a stopped turn: Pi answers a person's Stop with 'Stopped.' and completes the turn, the others end it as interrupted.
const stopped = end => {
  const { threadId, turn } = end.params, itemId = turn.id+':stopped';
  turn.status = pi ? 'completed' : 'interrupted';
  return [...(pi ? [{ method: 'item/completed', params: { threadId, turnId: turn.id, itemId,
    item: { id: itemId, type: 'agentMessage', text: 'Stopped.', channel: 'final', phase: 'final_answer' } } }] : []), end];
};
const write = frames => { for (const frame of frames) process.stdout.write(JSON.stringify(frame)+'\\n'); };
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line.split('codex-thread-1').join('kept-thread-'+threads()));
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
  if (frame.method === 'turn/completed' && existsSync(${JSON.stringify(failTurns)})) frame.params.turn.status = 'failed';
  if (held && frame.method && frame.method !== 'turn/started') held.push(frame);
  else if (stopping && frame.method === 'turn/completed') { stopping = false; write(stopped(frame)); }
  else write([frame]);
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'thread/start') writeFileSync(count, String(threads() + 1));
  if (method === 'thread/resume' && existsSync(${JSON.stringify(crashOnResume)})) die(${JSON.stringify(crashOnResume)});
  // The provider no longer has the saved thread.
  if (method === 'thread/resume' && existsSync(${JSON.stringify(refuseResume)})) {
    rmSync(${JSON.stringify(refuseResume)});
    requests.delete(id);
    process.stdout.write(JSON.stringify({ id, error: { code: -32600, message: 'no rollout found for thread id ' + params.threadId } })+'\\n');
    return;
  }
  if (method === 'turn/start' && existsSync(${JSON.stringify(holdTurn)})) { rmSync(${JSON.stringify(holdTurn)}); held = []; }
  if (method === 'turn/interrupt' && held) {
    const end = held.find(frame => frame.method === 'turn/completed');
    held = undefined;
    if (end) {
      requests.delete(id);
      write([{ id, result: {} }, ...stopped(end)]);
      return;
    }
    // The fixture still works on the turn: it ends it itself.
    stopping = true;
  }
  if (method === 'turn/steer') {
    // The provider takes the message, and the model reads it at once unless the test says that it doesn't come to it.
    requests.delete(id);
    write([{ id, result: { accepted: true } }]);
    if (!existsSync(${JSON.stringify(readsNothing)})) write(['item/started', 'item/completed'].map(method => ({ method, params: { threadId: params.threadId,
      turnId: params.expectedTurnId ?? params.turnId, item: { id: 'joined-'+(joined += 1), type: 'userMessage', content: [] } } })));
    return;
  }
  if (method === 'turn/start') appendFileSync(${JSON.stringify(turnLog)}, JSON.stringify({ thread: params.threadId,
    text: (params.input ?? []).map(item => item.text ?? '').join('\\n') })+'\\n');
  child.stdin.write(line.replace(/kept-thread-\\d+/g, 'codex-thread-1')+'\\n');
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
    for (const [id, name] of [[agentId, "Worker"], [helper, "Helper"]] as const) {
      await db.insert(agents).values({ id, companyId, name, role: "engineer", status: "active", adapterType: "paperclip_runner",
        adapterConfig: { provider, model, lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    }
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: avery, createdByUserId: avery });
    // The history: a person and the agent in turn, one message a minute, the newest a day old. A turn of the agent wrote its answers.
    const start = Date.now() - (history + 24 * 60) * 60_000;
    const [answering] = history ? await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "succeeded", invocationSource: "on_demand",
      createdAt: new Date(start), contextSnapshot: { issueId } }).returning({ id: heartbeatRuns.id }) : [];
    const old: string[] = [];
    for (let from = 0; from < history; from += 200) {
      old.push(...(await db.insert(issueComments).values(Array.from({ length: Math.min(200, history - from) }, (_, offset) => {
        const index = from + offset, at = new Date(start + index * 60_000);
        return { companyId, issueId, body: `Entry ${index}: ${"ledger line ".repeat(Math.ceil(bytes / 12)).slice(0, bytes)}`,
          createdAt: at, updatedAt: at,
          ...(index % 2 ? { authorType: "agent" as const, authorAgentId: agentId, createdByRunId: answering!.id } : { authorType: "user" as const, authorUserId: avery }) };
      })).returning({ id: issueComments.id })).map(row => row.id));
    }
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    // A session's Runner state: a replaced session starts in a new directory and stays there.
    const stateDirectories = new Map<string, string>();
    const gates: { beforeSelection?: (runId: string) => Promise<void>; beforeClaim?: (runId: string) => Promise<void> } = {};
    async function driver(execution: NativeExecutionInput, replacement = false) {
      const { runId } = execution.binding, sessionId = execution.session.normalizedSessionId!;
      if (replacement) stateDirectories.set(sessionId, join(root, `replacement-${runId}`));
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: `March checked in ${runId}.`,
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({
          ...(provider === "pi_rpc" ? { provider: "pi_rpc" as const, piProxyPath: proxy, piRpcModel: model, codexCommand: fakeCodexAppServer }
            : { codexCommand: proxy }),
          runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
          stateDirectory: stateDirectories.get(sessionId) ?? join(root, sessionId),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: sessionId, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    // The run is claimed and has not chosen its runtime: a Stop here gives its messages back to their sender.
    const beforeNativeRuntimeSelection = async (runId: string) => {
      const gate = gates.beforeSelection;
      delete gates.beforeSelection;
      await gate?.(runId);
    };
    const heartbeat = heartbeatService(db, { beforeNativeRuntimeSelection, nativeSessionBackendFactory: execution => {
      // Called once the runtime chose the native path for the run (its receipt is saved), before its session opens.
      const gate = gates.beforeClaim;
      delete gates.beforeClaim;
      const backend = (async () => { await gate?.(execution.binding.runId); return driver(execution); })();
      backend.catch(() => undefined);
      return {
        descriptor: async () => (await backend).descriptor(),
        openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, recovery) => (await backend).recoverSession!(session, recovery),
        openReplacementSession: async input => (await driver(execution, true)).openSession(input),
      };
    } });
    // The board's own Stop route, as the signed-in person who presses it.
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: avery, companyIds: [companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    // Plain HTTP: supertest never finishes an answer of 500 KB on some Node versions, and a run's row is larger.
    const server = app.listen(0, "127.0.0.1");
    onTestFinished(() => { server.closeAllConnections(); server.close(); });
    const http = async (path: string, init?: RequestInit) => {
      if (!server.listening) await new Promise(resolve => server.once("listening", resolve));
      const response = await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}${path}`, init);
      return { status: response.status, body: await response.json() };
    };
    const stop = async (runId: string) => (await http(`/api/heartbeat-runs/${runId}/cancel`, { method: "POST",
      headers: { "content-type": "application/json" }, body: "{}" })).status;
    /** Reads with the calls that a turn names, page after page as it says, and returns what they return. */
    async function readAsTold(turn: Turn) {
      const prompt = String(json(json(JSON.parse(turn.text.split("\n")[0]!)).task).prompt);
      const told = /operationId "GET (\/api\/issues\/\{id\}\/comments)", pathParams (\{.*?\}) and (query .*)/.exec(prompt);
      if (!told) return [];
      const [, path, params, calls] = told, read: Array<{ id: string; body: string }> = [];
      const call = /query (\{.*?\})(?:\. For the next page, set "after" to the last id you got(?:, for the last of the (\d+) pages also "limit" to (\d+))?, until you have message ([0-9a-f-]{36}))?/g;
      for (const [, first, pages, lastLimit, last] of calls!.matchAll(call)) {
        const query = JSON.parse(first!);
        for (let page = 1; page === 1 || (last && !read.some(({ id }) => id === last)); page += 1) {
          if (pages && page === Number(pages)) query.limit = lastLimit;
          const { status, body } = await http(`${path!.replace("{id}", JSON.parse(params!).id)}?${new URLSearchParams(query)}`);
          expect(status).toBe(200);
          expect(body.length, "a page is not empty").toBeGreaterThan(0);
          read.push(...body);
          query.after = body.at(-1).id;
        }
      }
      return read;
    }
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    async function turns(): Promise<Turn[]> {
      return (await readFile(turnLog, "utf8")).split("\n").filter(Boolean).map(line => {
        const { thread, text } = JSON.parse(line) as { thread: string; text: string };
        const envelope = text.startsWith("{") ? json(JSON.parse(text.split("\n")[0]!)) : {};
        const compact = envelope.schema === "paperclip.native-continuation.v1";
        // Messages that joined the first turn follow the events, after a blank line.
        return { thread, compact, text, messages: compact ? json(JSON.parse(String(envelope.events).split("\n")[0]!)).messages as Shown[] : [] };
      });
    }
    async function drain() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      // The agent closes the task with each result; the next message is still about the same open task.
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    }
    const say = async (body: string, userId = avery) => (await db.insert(issueComments).values({ companyId, issueId, body,
      ...(userId === helper ? { authorType: "agent" as const, authorAgentId: helper } : { authorType: "user" as const, authorUserId: userId }) }).returning())[0]!;
    const wake = (commentId: string, userId = avery, context: Record<string, unknown> = {}) => heartbeat.wakeup(agentId, { source: "automation",
      triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId, commentId, mutation: "comment" }, contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId,
        source: "issue.comment", wakeReason: "issue_commented", ...context } });
    /** A message, a person's or the other agent's, wakes the agent. Returns it, its run and the turn the provider received. */
    async function send(body: string, sent: { by?: typeof avery; context?: Record<string, unknown> } = {}) {
      const before = (await turns()).length;
      const comment = await say(body, sent.by);
      await wake(comment.id, sent.by === helper ? avery : sent.by, sent.context);
      await drain();
      const run = (await runs()).at(-1)!, after = await turns();
      expect(run.status, run.error ?? "the run").toBe("succeeded");
      expect(after).toHaveLength(before + 1);
      return { comment, run, turn: after.at(-1)! };
    }
    /** The task's files stay in one directory that a later run can use again. */
    async function keepDirectory() {
      await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
      const cwd = join(root, "files");
      await mkdir(cwd);
      const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId, mode: "isolated_workspace",
        strategyType: "isolated_workspace", name: "Task files", status: "active", cwd, providerType: "local_fs", providerRef: cwd }).returning();
      await db.update(issues).set({ executionWorkspaceId: workspace!.id, executionWorkspacePreference: "reuse_existing",
        executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: { type: "project_primary" } } }).where(eq(issues.id, issueId));
    }
    const ids = (turn: Turn) => turn.messages.map(message => message.id);
    /** The server that recorded this run's opening knew no more than what the opening carried whole. */
    const asOlderServer = (runId: string) => db.update(heartbeatRuns).set({
      contextSnapshot: sql`${heartbeatRuns.contextSnapshot} #- '{executionContinuation,resumeDelta,owedMessageIds}' #- '{executionContinuation,resumeDelta,historyAccounted}'`,
      runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'nativeOpeningHistory'` }).where(eq(heartbeatRuns.id, runId));
    return { db, heartbeat, companyId, agentId, issueId, avery, blake, helper, old, gates, stop, runs, turns, drain, say, wake, send, ids, asOlderServer, readAsTold,
      refuseNextResume: () => writeFile(refuseResume, ""), crashNextResume: () => writeFile(crashOnResume, ""),
      holdNextTurn: () => writeFile(holdTurn, ""), releaseTurn: () => writeFile(releaseTurn, ""),
      readsNothing: (on: boolean) => on ? writeFile(readsNothing, "") : rm(readsNothing), http,
      failTurns: (on: boolean) => on ? writeFile(failTurns, "") : rm(failTurns), keepDirectory };
  }

  /** A turn's messages without the page's own "New session" line, which a new conversation's start posts. */
  const said = (turn: Turn) => turn.messages.filter(message => message.authorType !== "system");

  /** The messages of a long opening, from the block of its prompt that holds them. */
  const inLongOpening = (turn: Turn) => {
    const prompt = String(json(json(JSON.parse(turn.text.split("\n")[0]!)).task).prompt);
    const block = prompt.split("\n").find(line => line.startsWith('{"version":1,'));
    return json(JSON.parse(block!)).messages as Shown[];
  };
  /** The turn says how many new messages wait for a later one. */
  const waitingIn = (turn: Turn) => Number(/(\d+) more new messages? do(?:es)? not fit in this turn\./.exec(turn.text)?.[1] ?? 0);
  /** The messages of a turn that have a sentence beside them. */
  const notes = (messages: Shown[]) => messages.flatMap(({ id, note }) => note ? [[id, note]] : []);

  /** What one run's row holds, in bytes of text: its receipt, its read marks, its saved continuation. */
  async function rowBytes(db: ReturnType<typeof createDb>, runId: string) {
    const size = (value: ReturnType<typeof sql>) => sql<number>`coalesce(octet_length((${value})::text), 0)`;
    const profile = heartbeatRuns.runnerProfileJson, context = heartbeatRuns.contextSnapshot;
    const [row] = await db.select({
      whole: size(sql`${profile}->'nativeDeliveredContinuationMessages'`),
      bootstrapWhole: size(sql`${profile}->'nativeBootstrapDeliveredContinuationMessages'`),
      history: size(sql`${profile}->'nativeOpeningHistory'`),
      readMarks: size(sql`${context}->'nativeContinuationReadState'`),
      savedMessages: size(sql`${context}->'executionContinuation'->'messages'`),
      savedDelta: size(sql`${context}->'executionContinuation'->'resumeDelta'`),
      profile: size(sql`${profile}`), context: size(sql`${context}`),
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return row!;
  }

  realProcessIt.each(["codex", "pi_rpc"] as const)(
    "sends a task of 1,600 messages its long history once, then only each new message (%s)", async provider => {
      const t = await task({ provider, history: 1_600 });
      const sent = [];
      for (const body of ["Please check April.", "And May.", "And June."]) sent.push(await t.send(body));
      for (const [index, { run, turn }] of sent.entries()) {
        process.stderr.write(`[long task ${provider}] wake ${index + 1}: ${turn.compact ? "compact" : "long"} turn of ${
          Buffer.byteLength(turn.text)} bytes; row ${JSON.stringify(await rowBytes(t.db, run.id))}\n`);
      }
      expect(new Set(sent.map(({ turn }) => turn.thread)).size, "one provider conversation").toBe(1);
      expect(sent.map(({ turn }) => turn.compact), "compact turns").toEqual([false, true, true]);
      expect(sent[0]!.turn.text).toContain("This history is bounded to fit one turn");
      for (const { comment, turn } of sent.slice(1)) {
        expect(turn.messages).toEqual([expect.objectContaining({ id: comment.id, body: comment.body })]);
      }
      // The receipt keeps no list of what was left out: it stays far under 100 KB for 1,600 messages.
      for (const { run } of sent) expect((await rowBytes(t.db, run.id)).history).toBeLessThan(4_096);
    }, 300_000);

  realProcessIt("sends an old message again, whole, once it was edited", async () => {
    const t = await task();
    await t.send("Please check April.");
    const edited = t.old[3]!, body = "Entry 3, corrected: the total is 42.";
    await t.db.update(issueComments).set({ body, updatedAt: new Date() }).where(eq(issueComments.id, edited));
    const second = await t.send("And May.");
    expect(second.turn.messages).toEqual([expect.objectContaining({ id: edited, body }), expect.objectContaining({ id: second.comment.id })]);
    const third = await t.send("And June.");
    expect(t.ids(third.turn)).toEqual([third.comment.id]);
  }, 300_000);

  // A person's messages that came between two turns and that a long opening left out were never told: the next short turn
  // carries them whole. Here the task's brief changes, so the kept conversation takes the long form for that reason.
  realProcessIt("owes a person's messages that arrived since the last turn and that a long opening left out or cut", async () => {
    const t = await task();
    await t.send("Please check April.");
    const long = await t.say(`Rules for May: ${"r".repeat(20_000)} END OF RULES`);
    const between = [];
    for (let index = 0; index < 9; index += 1) between.push(await t.say(`Note ${index}: ${"n".repeat(12_000)} END OF NOTE ${index}`));
    await t.db.update(issues).set({ description: "April to June." }).where(eq(issues.id, t.issueId));
    const second = await t.send("And May.");
    expect(second.turn.compact).toBe(false);
    const missed = [long, ...between].filter((comment, index) => !second.turn.text.includes(index === 0 ? "END OF RULES" : `END OF NOTE ${index - 1}`));
    expect(missed.length, "messages the long opening left out").toBeGreaterThan(1);
    const third = await t.send("And June.");
    expect(third.turn.compact).toBe(true);
    expect(third.turn.messages).toEqual([...missed, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    const fourth = await t.send("And July.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
  }, 300_000);

  /** Ten messages of a person of 13 KB each: more than a long opening has room for. */
  async function tenNotes(t: Awaited<ReturnType<typeof task>>) {
    const notes = [];
    for (let index = 0; index < 10; index += 1) notes.push(await t.say(`Note ${index}: ${"n".repeat(13_000)} END OF NOTE ${index}`));
    return notes;
  }

  // Nothing came before the first opening, so no turn tells which messages are new. A person's messages that no agent has
  // written after are. The next turn, which no message starts, carries the ones that the opening left out.
  realProcessIt.each(["codex", "pi_rpc"] as const)("owes a person's messages that the very first opening left out (%s)", async provider => {
    const t = await task({ provider, history: 6 });
    const notes = await tenNotes(t);
    const first = await t.send("Please check all ten.");
    expect(first.turn.compact).toBe(false);
    const missed = notes.filter((_note, index) => !first.turn.text.includes(`END OF NOTE ${index}`));
    expect(missed.length, "messages the first opening left out").toBeGreaterThan(1);
    await wakeWithoutMessage(t);
    const second = (await t.turns()).at(-1)!;
    expect(second).toMatchObject({ compact: true, thread: first.turn.thread });
    // Not the old history, which the agent has answered: that stays left out and counted.
    expect(second.messages).toEqual(missed.map(({ id, body }) => expect.objectContaining({ id, body })));
    const third = await t.send("Which are missing?");
    expect(t.ids(third.turn)).toEqual([third.comment.id]);
  }, 300_000);

  // Only this agent's own answer, from a turn that ended well, tells what it was told. Two messages wait before a note of
  // someone else, or of a turn of this agent that failed.
  realProcessIt.each(["another agent", "another agent's run, in a person's name", "a failed turn of this agent", "this agent, from no turn"] as const)(
    "owes a person's messages that the first opening left out, also those before a note by %s", async by => {
      const t = await task({ history: 6 });
      const two = [await t.say(`Rates: ${"r".repeat(13_000)} END OF RATES`), await t.say(`Totals: ${"t".repeat(13_000)} END OF TOTALS`)];
      const [run] = by === "another agent" || by === "this agent, from no turn" ? [] : await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, issueId: t.issueId,
        agentId: by === "a failed turn of this agent" ? t.agentId : t.helper, invocationSource: "on_demand",
        status: by === "a failed turn of this agent" ? "failed" : "succeeded", contextSnapshot: { issueId: t.issueId } }).returning();
      const [note] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "I looked at the file.", createdByRunId: run?.id ?? null,
        ...(by === "another agent's run, in a person's name" ? { authorType: "user" as const, authorUserId: t.avery }
          : { authorType: "agent" as const, authorAgentId: by === "another agent" ? t.helper : t.agentId }) }).returning();
      const notes = await tenNotes(t);
      const first = await t.send("Please check all of it.");
      // The note itself is new too, unless this agent wrote it.
      const shown = new Set(inLongOpening(first.turn).filter(({ bodyTruncated }) => !bodyTruncated).map(({ id }) => id));
      const missed = [...two, ...by.startsWith("another") ? [note!] : [], ...notes].filter(({ id }) => !shown.has(id));
      expect(missed.map(({ id }) => id), "messages the first opening left out").toEqual(expect.arrayContaining(two.map(({ id }) => id)));
      await wakeWithoutMessage(t);
      const second = (await t.turns()).at(-1)!;
      expect(second).toMatchObject({ compact: true, thread: first.turn.thread });
      expect(second.messages).toEqual(missed.map(({ id, body }) => expect.objectContaining({ id, body })));
      const third = await t.send("Which are missing?");
      expect(t.ids(third.turn)).toEqual([third.comment.id]);
    }, 300_000);

  // Another agent's message is as new to the conversation as a person's. The brief changes, so the kept conversation takes
  // the long form, which has no room for all.
  realProcessIt.each(["first", "last"] as const)("carries another agent's long handoff whole after a long opening cut it or left it out (written %s)", async place => {
    const t = await task();
    await t.send("Please check April.");
    const handoff = () => t.say(`Handoff: ${"h".repeat(20_000)} END OF HANDOFF`, t.helper);
    const all = place === "first" ? [await handoff(), ...await tenNotes(t)] : [...await tenNotes(t), await handoff()];
    await t.db.update(issues).set({ description: "April to June." }).where(eq(issues.id, t.issueId));
    const second = await t.send("Please check all of it.");
    expect(second.turn.compact).toBe(false);
    const missed = all.filter(({ body }) => !second.turn.text.includes(body));
    expect(missed.map(({ body }) => body.slice(0, 7))).toContain("Handoff");
    const third = await t.send("Which are missing?");
    expect(third.turn).toMatchObject({ compact: true, thread: second.turn.thread });
    expect(third.turn.messages).toEqual([...missed, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    const fourth = await t.send("And May.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
  }, 300_000);

  realProcessIt("carries another agent's long handoff whole after a short turn cut it beside a person's long message", async () => {
    const t = await task();
    await t.send("Please check April.");
    const handoff = await t.say(`Handoff: ${"h".repeat(100_000)} END OF HANDOFF`, t.helper), table = await t.say(`Table: ${"t".repeat(200_000)} END OF TABLE`);
    const second = await t.send("And May."), third = await t.send("And June."), fourth = await t.send("And July.");
    expect(second.turn.text).toContain("1 earlier message is shortened here; it follows whole.");
    const whole = [second, third, fourth].map(({ turn }) => turn.messages.filter(message => !message.bodyTruncated).map(({ id }) => id));
    expect(whole).toEqual([[table.id, second.comment.id], [handoff.id, third.comment.id], [fourth.comment.id]]);
  }, 300_000);

  // The two came while the agent worked. Its answer stands after them, but no turn showed them to it.
  realProcessIt("owes a new conversation the messages that came while the agent worked, though its answer stands after them", async () => {
    const t = await task({ history: 6 });
    let two: Array<typeof issueComments.$inferSelect> = [];
    t.gates.beforeClaim = async () => {
      two = [await t.say(`Rates: ${"r".repeat(13_000)} END OF RATES`), await t.say(`Totals: ${"t".repeat(13_000)} END OF TOTALS`)];
    };
    const first = await t.send("Please check April.");
    for (const { body } of two) expect(first.turn.text).not.toContain(body.slice(-16));
    const notes = await tenNotes(t);
    const second = await t.send("Please check all of it.", { context: { forceFreshSession: true } });
    expect(second.turn.thread).not.toBe(first.turn.thread);
    const missed = [...two, ...notes].filter(({ body }) => !second.turn.text.includes(body.slice(-16)));
    expect(missed.map(({ id }) => id), "messages the opening left out").toEqual(expect.arrayContaining(two.map(({ id }) => id)));
    const third = await t.send("Which are missing?");
    expect(third.turn.thread).toBe(second.turn.thread);
    // Not "Please check April.": the agent was shown that one and answered it.
    expect(said(third.turn)).toEqual([...missed, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    const fourth = await t.send("And May.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
  }, 300_000);

  realProcessIt("owes a person's messages that the first opening of a new conversation left out", async () => {
    const t = await task();
    const first = await t.send("Please check April.");
    const notes = await tenNotes(t);
    const second = await t.send("Please check all ten.", { context: { forceFreshSession: true } });
    expect(second.turn.thread).not.toBe(first.turn.thread);
    expect(second.turn.compact).toBe(false);
    const missed = notes.filter((_note, index) => !second.turn.text.includes(`END OF NOTE ${index}`));
    expect(missed.length, "messages the opening left out").toBeGreaterThan(1);
    const third = await t.send("Which are missing?");
    expect(third.turn).toMatchObject({ compact: true, thread: second.turn.thread });
    expect(said(third.turn)).toEqual([...missed, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    const fourth = await t.send("And May.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
  }, 300_000);

  // More than the next turns bring. Each message comes whole in a turn, or the opening names the call that reads it.
  realProcessIt("leaves none of a person's 60 long messages as a number only", async () => {
    const t = await task({ history: 6 });
    const all: Array<typeof issueComments.$inferSelect> = [];
    for (let index = 0; index < 60; index += 1) all.push(await t.say(`Note ${index}: ${"n".repeat(13_000)} END OF NOTE ${index}.`));
    const first = await t.send("Please check all sixty.");
    const told = await t.readAsTold(first.turn), waiting = new Map(all.map(comment => [comment.id, comment]));
    const readable = told.filter(({ id, body }) => waiting.get(id)?.body === body).map(({ id }) => id);
    expect(told.map(({ id }) => id), "the call reads the oldest, in order, and nothing else").toEqual(all.slice(0, told.length).map(({ id }) => id));
    for (const [id, { body }] of waiting) if (readable.includes(id) || first.turn.text.includes(body)) waiting.delete(id);
    let turns = 0;
    for (let before = waiting.size + 1; waiting.size && waiting.size < before; turns += 1) {
      before = waiting.size;
      await wakeWithoutMessage(t);
      const turn = (await t.turns()).at(-1)!;
      expect(turn).toMatchObject({ compact: true, thread: first.turn.thread });
      expect(Buffer.byteLength(turn.text), "the size of one turn").toBeLessThan(256_000);
      for (const message of turn.messages) if (message.body === waiting.get(message.id)?.body) waiting.delete(message.id);
    }
    process.stderr.write(`[60 long messages] the call reads ${readable.length}; the others came in ${turns} turns after the first\n`);
    expect([...waiting.values()].map(({ body }) => body.slice(0, 8)), "never whole, and no call named").toEqual([]);
    expect(readable.length).toBeGreaterThan(0);
    const last = await t.send("Anything missing?");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
  }, 300_000);

  // A comment from outside is held back from the agent: the opening's list shows a placeholder. The call returns every
  // message of its range as it was written.
  realProcessIt("names no call that reads a message which is held back from the agent", async () => {
    const t = await task({ history: 6 });
    const all: Array<typeof issueComments.$inferSelect> = [], held = new Set<string>();
    for (let index = 0; index < 90; index += 1) {
      const comment = await t.say(`Note ${index}: ${"n".repeat(13_000)} END OF NOTE ${index}.`, [3, 26].includes(index) ? t.helper : t.avery);
      all.push(comment);
      if (![3, 26].includes(index)) continue;
      held.add(comment.id);
      await t.db.update(issueComments).set({ sourceTrust: buildLowTrustSourceTrust({ issueId: t.issueId }) }).where(eq(issueComments.id, comment.id));
    }
    const first = await t.send("Please check all of them.");
    const told = await t.readAsTold(first.turn), count = Number(/(\d+) of the older messages omitted here/.exec(first.turn.text)?.[1]);
    expect(told.length, "the calls reach behind both").toBeGreaterThan(26);
    expect(told.filter(({ id }) => held.has(id)).map(({ body }) => body.slice(0, 8)), "held back, and read all the same").toEqual([]);
    expect(told.map(({ id }) => id), "each of the others, in order").toEqual(all.filter(({ id }) => !held.has(id)).slice(0, told.length).map(({ id }) => id));
    expect(count, "the number in the note").toBe(told.length);
  }, 300_000);

  // No agent ever wrote on this task. More than a short turn can hold is not owed: the long form would come at every wake.
  realProcessIt("does not return to the long form on a task whose long history is all a person's", async () => {
    const t = await task();
    await t.db.update(issueComments).set({ authorType: "user", authorAgentId: null, authorUserId: t.avery, createdByRunId: null }).where(eq(issueComments.issueId, t.issueId));
    const sent: Sent[] = [];
    for (const body of ["Please check April.", "And May.", "And June."]) sent.push(await t.send(body));
    expect(sent.map(({ turn }) => turn.compact)).toEqual([false, true, true]);
    // The newest of those that the opening left out, without a gap.
    const missed = t.old.filter((_id, index) => !sent[0]!.turn.text.includes(`Entry ${index}: `));
    const came = t.ids(sent[1]!.turn).slice(0, -1);
    process.stderr.write(`[a person's history] left out ${missed.length}, followed ${came.length}, in ${Buffer.byteLength(sent[1]!.turn.text)} bytes\n`);
    expect(came.length).toBeGreaterThan(50);
    expect(came).toEqual(missed.slice(-came.length));
    // The older ones: the opening names the call, page after page. The last page can go on a little.
    const older = t.old.slice(0, t.old.indexOf(came[0]!));
    expect((await t.readAsTold(sent[0]!.turn)).map(({ id }) => id).slice(0, older.length)).toEqual(older);
    expect(t.ids(sent[2]!.turn)).toEqual([sent[2]!.comment.id]);
  }, 300_000);

  realProcessIt("cuts one message that is over the short turn's limit, with its id and the call that reads it", async () => {
    const t = await task();
    await t.send("Please check April.");
    const second = await t.send(`START OF PASTE ${"p".repeat(300_000)} END OF PASTE`);
    expect(second.turn.compact).toBe(true);
    expect(t.ids(second.turn)).toEqual([second.comment.id]);
    const [cut] = second.turn.messages;
    expect(cut).toMatchObject({ bodyTruncated: true });
    expect(cut!.body).toContain("START OF PASTE");
    expect(cut!.body).toContain("END OF PASTE");
    expect(cut!.body).toContain(`"GET /api/issues/{id}/comments/{commentId}"`);
    expect(cut!.body).toContain(second.comment.id);
    // Still the newest message of its writer when another person's message wakes the agent: it is not told yet.
    const third = await t.send("Please look at the paste.", { by: t.blake });
    expect(t.ids(third.turn)).toEqual([second.comment.id, third.comment.id]);
    // Its writer said something newer: the conversation knows the message, its id and how to read it.
    const fourth = await t.send("And May.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
  }, 300_000);

  // Together over the limit, though none is alone: the newest go whole, the others are cut for now and follow whole.
  realProcessIt("sends several messages that are over the limit together over two short turns, each whole once", async () => {
    const t = await task();
    await t.send("Please check April.");
    const big = [];
    for (let index = 0; index < 4; index += 1) big.push(await t.say(`Table ${index}: ${"t".repeat(100_000)} END OF TABLE ${index}`));
    const second = await t.send("And May."), third = await t.send("And June."), fourth = await t.send("And July.");
    expect([second, third, fourth].map(({ turn }) => turn.compact)).toEqual([true, true, true]);
    expect(t.ids(second.turn)).toEqual([...big, second.comment].map(comment => comment.id));
    const whole = (turn: Turn) => turn.messages.filter(message => !message.bodyTruncated).map(message => message.id);
    expect(whole(second.turn)).toEqual([big[2]!.id, big[3]!.id, second.comment.id]);
    expect(whole(third.turn)).toEqual([big[0]!.id, big[1]!.id, third.comment.id]);
    expect(t.ids(third.turn)).toEqual(whole(third.turn));
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
    // The turn says how many it shortened, and only then.
    expect(second.turn.text).toContain("2 earlier messages are shortened here; they follow whole.");
    expect(third.turn.text).not.toContain("shortened here");
    // Each of the two that comes whole now is older than messages the conversation has.
    expect([second, third, fourth].map(({ turn }) => notes(turn.messages)))
      .toEqual([[], [[big[0]!.id, SHORTENED_BEFORE_LATER], [big[1]!.id, SHORTENED_BEFORE_LATER]], []]);
  }, 300_000);

  // Not one of them fits whole beside the others' long cuts. The first turn shows them all. Each turn carries at least one
  // whole, also when every wake brings a long message of its own.
  realProcessIt.each([[11, 100_000, 10], [3, 230_000, 10], [2, 239_000, 10], [3, 230_000, 18_000]] as const)(
    "sends each of %i messages of %i characters whole, as its turns say (wakes of %i)", async (count, size, wakeSize) => {
      const t = await task();
      await t.send("Please check April.");
      const big: Array<typeof issueComments.$inferSelect> = [];
      for (let index = 0; index < count; index += 1) {
        big.push(await t.say(`Table ${index}: ${"t".repeat(size - 40)} END OF TABLE ${index}`, index % 2 ? t.avery : t.blake));
      }
      const waiting = new Set(big.map(({ id }) => id)), left: number[] = [];
      while (waiting.size) {
        const { turn, comment } = await t.send(`Next: ${"w".repeat(wakeSize)}`);
        expect(turn.compact).toBe(true);
        const shown = new Set(t.ids(turn)), cut = turn.messages.filter(({ bodyTruncated }) => bodyTruncated).length;
        expect(t.ids(turn), "in the order of writing").toEqual([...big.filter(({ id }) => waiting.has(id) && shown.has(id)), comment].map(({ id }) => id));
        expect(cut, "the cuts stand in the first turn only").toBe(left.length ? 0 : waiting.size - turn.messages.length + 1 + cut);
        for (const message of turn.messages) if (!message.bodyTruncated) {
          expect(message.body).toBe([...big, comment].find(({ id }) => id === message.id)!.body);
          waiting.delete(message.id);
        }
        expect(Number(/(\d+) earlier messages? (?:is|are) shortened here/.exec(turn.text)?.[1] ?? 0) + waitingIn(turn), "what the turn says").toBe(waiting.size);
        expect(waiting.size, `whole in turn ${left.length + 1}`).toBeLessThan(left.at(-1) ?? count);
        left.push(waiting.size);
      }
      process.stderr.write(`[${count} x ${size}, wakes of ${wakeSize}] still to come after each turn: ${left.join(", ")}\n`);
      const last = await t.send("Anything missing?");
      expect(t.ids(last.turn)).toEqual([last.comment.id]);
    }, 300_000);

  // Another agent's message is shown once and never follows: the room for a person's long one is not taken from it.
  realProcessIt("does not cut another agent's message to make room for the ones that follow whole", async () => {
    const t = await task();
    await t.send("Please check April.");
    const note = await t.say(`Rates: ${"r".repeat(15_000)} END OF RATES`, t.helper);
    const big = [await t.say(`Table 0: ${"t".repeat(239_000)}`), await t.say(`Table 1: ${"t".repeat(239_000)}`)];
    const sent: Sent[] = [];
    for (const body of ["And May.", "And June.", "And July.", "And August."]) sent.push(await t.send(body));
    const whole = sent.map(({ turn }) => turn.messages.filter(message => !message.bodyTruncated).map(({ id }) => id));
    expect(whole).toEqual([[note.id], [big[0]!.id], [big[1]!.id], []].map((ids, index) => [...ids, sent[index]!.comment.id]));
  }, 300_000);

  // The third message, which wakes the agent, corrects the second. The three are over the limit together.
  realProcessIt.each(["codex", "pi_rpc"] as const)("shows a correction after the message it corrects, also when that one is cut (%s)", async provider => {
    const t = await task({ provider });
    await t.send("Please check April.");
    const rates = await t.say(`Rates: ${"r".repeat(20_000)} END OF RATES`);
    const total = await t.say(`START OF TOTALS The total is 41. ${"t".repeat(200_000)} END OF TOTALS`);
    const second = await t.send(`Correction to my totals: the total is 42, not 41. ${"c".repeat(60_000)} END OF CORRECTION`);
    expect(second.turn.compact).toBe(true);
    const [first, cut, correction] = second.turn.messages;
    expect(second.turn.messages, "in the order of writing").toHaveLength(3);
    expect(first).toMatchObject({ id: rates.id, body: rates.body });
    expect(cut).toMatchObject({ id: total.id, bodyTruncated: true });
    expect(correction).toMatchObject({ id: second.comment.id, body: second.comment.body });
    expect(cut!.body).toContain("The total is 41.");
    expect(cut!.body).toContain(`"GET /api/issues/{id}/comments/{commentId}"`);
    expect(cut!.body).toContain(total.id);
    expect(second.turn.text).toContain("1 earlier message is shortened here; it follows whole.");
    const third = await t.send("And May.");
    expect(third.turn.messages).toEqual([total, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    // It comes after its correction now, and says so. No other message does, in any turn.
    const fourth = await t.send("And June.");
    expect([second, third, fourth].map(({ turn }) => notes(turn.messages))).toEqual([[], [[total.id, SHORTENED_BEFORE_LATER]], []]);
  }, 300_000);

  // The writer corrects it at once. Then a wake brings a message as long: the one that has waited comes whole, and the wake's own follows.
  realProcessIt.each(["a person's long message", "a helper's handoff"] as const)("keeps %s owed after a turn shortened it beside its correction, until it has gone out whole", async what => {
    const t = await task(), by = what === "a helper's handoff" ? t.helper : t.avery;
    await t.send("Please check April.");
    const long = await t.say(`START The total is 41. ${"t".repeat(200_000)} END`, by);
    const second = await t.send(`Correction: the total is 42, not 41. ${"c".repeat(60_000)}`, { by });
    const third = await t.send(`Table: ${"b".repeat(200_000)}`, { by: t.blake });
    const fourth = await t.send("And May."), fifth = await t.send("And June.");
    const shown = [second, third, fourth, fifth].map(({ turn }) => turn.messages.map(({ id, bodyTruncated }) => [id, bodyTruncated ? "shortened" : "whole"]));
    expect(shown).toEqual([
      [[long.id, "shortened"], [second.comment.id, "whole"]],
      [[long.id, "whole"], [third.comment.id, "shortened"]],
      [[third.comment.id, "whole"], [fourth.comment.id, "whole"]],
      [[fifth.comment.id, "whole"]],
    ]);
    for (const { turn } of [second, third]) expect(turn.text).toContain("1 earlier message is shortened here; it follows whole.");
    expect(third.turn.messages[0]!.body).toBe(long.body);
    expect([third, fourth].map(({ turn }) => notes(turn.messages))).toEqual([[[long.id, SHORTENED_BEFORE_LATER]], [[third.comment.id, SHORTENED]]]);
  }, 300_000);

  // Alone it fits in a short turn, but only just: not beside its correction. The largest one leaves room for a few words.
  realProcessIt.each([250_000, 253_900, 255_000])("carries a paste of %i characters whole that fills a short turn, after it was cut beside its correction", async size => {
    const t = await task();
    await t.send("Please check April.");
    const paste = await t.say(`START OF PASTE ${"p".repeat(size)} END OF PASTE`);
    const second = await t.send(`Correction to my paste: ${"c".repeat(10_000)}`);
    expect(second.turn.messages.map(({ id, bodyTruncated }) => [id, bodyTruncated ?? false])).toEqual([[paste.id, true], [second.comment.id, false]]);
    expect(second.turn.text).toContain("1 earlier message is shortened here; it follows whole.");
    const third = await t.send("And May.");
    expect(third.turn.messages).toEqual([paste, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    const fourth = await t.send("And June.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
  }, 300_000);

  realProcessIt("says nothing of an earlier cut beside a message that was edited since: it is new", async () => {
    const t = await task();
    await t.send("Please check April.");
    const total = await t.say(`START OF TOTALS The total is 41. ${"t".repeat(200_000)} END OF TOTALS`);
    const second = await t.send(`Correction to my totals: the total is 42, not 41. ${"c".repeat(60_000)} END OF CORRECTION`);
    expect(second.turn.messages.map(({ id, bodyTruncated }) => [id, bodyTruncated ?? false])).toEqual([[total.id, true], [second.comment.id, false]]);
    const body = "The totals, corrected: 43.";
    await t.db.update(issueComments).set({ body, updatedAt: new Date() }).where(eq(issueComments.id, total.id));
    const third = await t.send("And May.");
    expect(third.turn.messages).toEqual([{ id: total.id, body }, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    expect(notes(third.turn.messages)).toEqual([]);
  }, 300_000);

  // The first turn cuts a joined message at 16,000 characters. The brief changes, so the kept conversation takes the long
  // form, which has room for all of this short task's messages.
  realProcessIt.each(["codex", "pi_rpc"] as const)("says in a long opening too that a message was shown cut before (%s)", async provider => {
    const t = await task({ provider, history: 6 });
    await t.send("Please check April.");
    let rates: typeof issueComments.$inferSelect | undefined;
    t.gates.beforeClaim = async () => {
      rates = await t.say(`The new rates: ${"9 ".repeat(10_000)} END OF RATES`);
      for (const comment of [rates, await t.say("The rates hold from May on.")]) await t.wake(comment.id);
    };
    const second = await t.send("And May.");
    expect(second.turn.text).toContain("The new rates");
    expect(second.turn.text).toContain("The rates hold from May on.");
    expect(second.turn.text).not.toContain("END OF RATES");
    await t.db.update(issues).set({ description: "April to June." }).where(eq(issues.id, t.issueId));
    const third = await t.send("And June.");
    expect(third.turn).toMatchObject({ compact: false, thread: second.turn.thread });
    expect(third.turn.text).toContain("END OF RATES");
    expect(notes(inLongOpening(third.turn))).toEqual([[rates!.id, SHORTENED_BEFORE_LATER]]);
    const fourth = await t.send("And July.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
    expect(notes(fourth.turn.messages)).toEqual([]);
  }, 300_000);

  realProcessIt("does not repeat a message that joined a starting run's first turn whole, and carries whole one it cut", async () => {
    const t = await task();
    await t.send("Please check April.");
    let joined: Array<typeof issueComments.$inferSelect> = [];
    t.gates.beforeClaim = async () => {
      joined = [await t.say("One more thing: use the new rates."), await t.say(`The new rates: ${"9 ".repeat(10_000)} END OF RATES`)];
      for (const comment of joined) await t.wake(comment.id);
    };
    const second = await t.send("And May.");
    expect(t.ids(second.turn)).toEqual([second.comment.id]);
    expect(second.turn.text).toContain("use the new rates");
    expect(second.turn.text).not.toContain("END OF RATES");
    const third = await t.send("And June.");
    expect(third.turn.messages).toEqual([joined[1]!, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
  }, 300_000);

  // The run's opening was prepared and its receipt saved, but its person pressed Stop before its turn: the receipt proves
  // nothing. The next opening is a long one, for the Stop; what it owes is what the conversation was not told.
  realProcessIt("owes the message of a run that was refused before its first turn", async () => {
    const t = await task();
    const first = await t.send("Please check April.");
    let stopping: Promise<number> | undefined;
    t.gates.beforeClaim = async runId => {
      // The run's coordinator row is held until the Stop is recorded, so that the executor can't claim the run before it.
      await t.db.transaction(async tx => {
        await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
        stopping = t.stop(runId);
        await waitForCondition("the Stop recorded on the starting run", async () =>
          json((await t.db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]?.result)
            .startupCancellation != null, 30_000);
      });
    };
    const refused = await t.say("Check May, but skip the 14th.");
    await t.wake(refused.id);
    await t.drain();
    expect(await stopping).toBe(200);
    const run = (await t.runs()).at(-1)!;
    expect(run).toMatchObject({ status: "cancelled", contextSnapshot: { wakeCommentId: refused.id } });
    expect(json(json(run.runnerProfileJson).nativeDeliveredContinuationMessages)[refused.id], "its saved receipt").toBe(refused.updatedAt.toISOString());
    const next = await t.send("And June.");
    expect(next.turn.thread).toBe(first.turn.thread);
    expect(next.turn.text).toContain(refused.body);
    const delta = json(json(json(next.run.contextSnapshot).executionContinuation).resumeDelta).messages as Shown[];
    expect(delta.map(message => message.id)).toEqual([refused.id, next.comment.id]);
    const third = await t.send("And July.");
    expect(t.ids(third.turn)).toEqual([third.comment.id]);
  }, 300_000);

  /** These messages wake the agent, and their sender presses Stop before their run has a turn. Each gets a note from then on. */
  async function takeBack(t: Awaited<ReturnType<typeof task>>, ids: string[]) {
    const before = (await t.turns()).length;
    t.gates.beforeSelection = async runId => { expect(await t.stop(runId)).toBe(200); };
    await t.wake(ids.at(-1)!, t.avery, { wakeCommentIds: ids });
    await t.drain();
    const run = (await t.runs()).at(-1)!;
    expect(json(json(run.resultJson).personStop).returned, "what the Stop gave back").toEqual(ids);
    expect(await t.turns(), "no turn carried them").toHaveLength(before);
  }
  const TAKEN_BACK = "[Its sender stopped this ";

  // The Stop changes what the server says of the message, not the message itself. The long opening has no room for it.
  // Neither does an older server's receipt tell that an opening left it out.
  realProcessIt.each(["under this server", "after the server was updated", "before the server was updated"] as const)("tells a conversation once that a message it knows was taken back, when long openings left that out (a Stop %s)", async when => {
    const t = await task();
    const may = await t.say("Check May.");
    const first = await t.send("Please check April.");
    expect(first.turn.text).toContain(may.body);
    if (!when.startsWith("under")) await t.asOlderServer(first.run.id);
    await takeBack(t, [may.id]);
    for (let index = 0; index < 8; index += 1) await t.say(`Note ${index}: ${"n".repeat(15_500)}`, t.helper);
    await t.db.update(issues).set({ description: "April to July." }).where(eq(issues.id, t.issueId));
    const june = await t.send("Check June.");
    expect(june.turn).toMatchObject({ compact: false, thread: first.turn.thread });
    expect(june.turn.text, "the long opening left it out").not.toContain(may.id);
    if (when.startsWith("before")) {
      await t.asOlderServer(june.run.id);
      const again = await t.send("And the rest of June.");
      expect(again.turn).toMatchObject({ compact: false, thread: first.turn.thread });
      expect(again.turn.text, "the next one too").not.toContain(may.id);
    }
    const july = await t.send("Check July.");
    expect(july.turn).toMatchObject({ compact: true, thread: first.turn.thread });
    expect(july.turn.messages.filter(({ id }) => id === may.id)).toEqual([expect.objectContaining({ body: expect.stringMatching(/^\[Its sender stopped this after .*\] Check May\.$/) })]);
    const august = await t.send("Check August.");
    expect(t.ids(august.turn)).toEqual([august.comment.id]);
  }, 300_000);

  // Taken back before the agent ever read them. The call that reads what was left out returns every message as it was
  // written, without the note.
  realProcessIt.each([[0], [3, 26]] as const)("names no call that reads a message which was taken back, and sends its note in the next turn (%i, %s)", async (...places) => {
    const t = await task({ history: 6 });
    const all: Array<typeof issueComments.$inferSelect> = [], back = new Set<string>();
    for (let index = 0; index < 106; index += 1) {
      all.push(await t.say(`Note ${index}: ${"n".repeat(6_000)} END OF NOTE ${index}.`));
      if (places.some(place => place === index)) back.add(all[index]!.id);
    }
    await takeBack(t, [...back]);
    const first = await t.send("Please check all the others.");
    expect(inLongOpening(first.turn).filter(({ id }) => back.has(id)), "the first opening left them out").toEqual([]);
    const told = await t.readAsTold(first.turn), count = Number(/(\d+) of the older messages omitted here/.exec(first.turn.text)?.[1]);
    expect(told.length, "the calls reach behind them").toBeGreaterThan(places.at(-1)!);
    expect(told.map(({ id }) => id), "each of the others, in order").toEqual(all.filter(({ id }) => !back.has(id)).slice(0, told.length).map(({ id }) => id));
    // The last page can go on a little.
    expect(told.length - count, "beyond the number in the note").toBeLessThan(20);
    expect(count).toBeGreaterThan(0);
    const second = await t.send("Anything missing?");
    expect(second.turn).toMatchObject({ compact: true, thread: first.turn.thread });
    expect(second.turn.messages.filter(({ id }) => back.has(id)).map(({ body }) => body.slice(0, TAKEN_BACK.length))).toEqual([...back].map(() => TAKEN_BACK));
    process.stderr.write(`[taken back at ${places.join(", ")}] the calls read ${told.length}; the next turn: ${second.turn.messages.filter(message => !message.bodyTruncated).length} whole of ${second.turn.messages.length}\n`);
    const waiting = new Set(second.turn.messages.filter(({ id, bodyTruncated }) => bodyTruncated && !back.has(id)).map(({ id }) => id));
    const third = await t.send("And now?");
    expect(t.ids(third.turn), "only what was shortened, and no note again").toEqual([...all.filter(({ id }) => waiting.has(id)), third.comment].map(({ id }) => id));
  }, 300_000);

  // Even cut they don't fit in one turn. A long opening has no room for them either, behind what was written since.
  realProcessIt("tells a conversation of 111 messages that were taken back, a group at a time", async () => {
    const t = await task(), back: string[] = [];
    for (let index = 0; index < 110; index += 1) back.push((await t.say(`Note ${index}: ${"n".repeat(6_000)} END`)).id);
    back.push((await t.say("Check May.")).id);
    const first = await t.send("Please check April.");
    expect(first.turn.text).toContain("Check May.");
    await t.asOlderServer(first.run.id);
    await takeBack(t, back);
    for (let index = 0; index < 8; index += 1) await t.say(`Handover ${index}: ${"h".repeat(15_500)}`, t.helper);
    await t.db.update(issues).set({ description: "April to July." }).where(eq(issues.id, t.issueId));
    const sent: Sent[] = [];
    for (const month of ["June", "July", "August", "September"]) sent.push(await t.send(`Check ${month}.`));
    process.stderr.write(`[111 taken back] ${sent.map(({ turn }) => `${turn.compact ? "short" : "long"} ${Buffer.byteLength(turn.text)} bytes, ${
      turn.messages.filter(({ id }) => back.includes(id)).length} notes, ${waitingIn(turn)} wait`).join("; ")}\n`);
    expect(new Set([first, ...sent].map(({ turn }) => turn.thread)).size, "one conversation").toBe(1);
    expect(sent.map(({ turn }) => turn.compact)).toEqual([false, true, true, true]);
    const noted = sent.flatMap(({ turn }) => turn.messages.filter(({ id }) => back.includes(id)));
    for (const { body } of noted) expect(body.slice(0, TAKEN_BACK.length)).toBe(TAKEN_BACK);
    expect(noted.map(({ id }) => id).sort(), "each of them, once").toEqual([...back].sort());
    expect(waitingIn(sent[1]!.turn), "the turn says how many wait").toBeGreaterThan(0);
    expect(sent[1]!.turn.text).toContain("took them back: do not act on an older request that you have not looked up again.");
    expect(t.ids(sent[3]!.turn)).toEqual([sent[3]!.comment.id]);
  }, 300_000);

  // The same number of messages that stand. Each wake brings a long one of its own.
  realProcessIt.each([10, 100_000] as const)("brings 160 new messages whole over several short turns (wakes of %i characters)", async wakeSize => {
    const t = await task();
    const first = await t.send("Please check April.");
    const all: Array<typeof issueComments.$inferSelect> = [];
    for (let index = 0; index < 160; index += 1) all.push(await t.say(`Note ${index}: ${"n".repeat(6_000)} END`, index % 2 ? t.avery : t.blake));
    const waiting = new Map(all.map(comment => [comment.id, comment.body])), left: number[] = [];
    while (waiting.size) {
      const { turn, comment } = await t.send(`Next: ${"w".repeat(wakeSize)}`);
      expect(turn).toMatchObject({ compact: true, thread: first.turn.thread });
      expect(Buffer.byteLength(JSON.stringify(turn.text)), "the size of one turn").toBeLessThan(260_000);
      expect(t.ids(turn), "the wake's own").toContain(comment.id);
      const before = [...waiting.keys()], whole = turn.messages.filter(({ bodyTruncated }) => !bodyTruncated);
      waiting.set(comment.id, comment.body);
      for (const { id, body } of whole) {
        expect(body).toBe(waiting.get(id));
        waiting.delete(id);
      }
      const came = whole.map(({ id }) => id).filter(id => id !== comment.id);
      expect(came.length, `whole in turn ${left.length + 1}`).toBeGreaterThan(0);
      if (waitingIn(turn)) expect(came, "the oldest of those that wait").toEqual(before.slice(0, came.length));
      left.push(waiting.size);
      const cut = turn.messages.filter(({ bodyTruncated }) => bodyTruncated).length;
      expect(waitingIn(turn) + cut, "what the turn says").toBe(waiting.size);
    }
    process.stderr.write(`[160 new, wakes of ${wakeSize}] still to come after each turn: ${left.join(", ")}\n`);
    const last = await t.send("Anything missing?");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
  }, 300_000);

  /** The messages that the turn shows cut for the last time. */
  const notComing = (turn: Turn) => turn.compact ? json(json(JSON.parse(String(json(JSON.parse(turn.text.split("\n")[0]!)).events).split("\n")[0]!)).notComingWhole).messageIds as string[] ?? [] : [];

  // Each one fits in a turn by itself, and only just. What the turn says of the others takes the room.
  realProcessIt("does not promise 12 sheets again and again when none of them fits whole beside what the turn says", async () => {
    const t = await task({ history: 6 });
    const sheet = (index: number) => `Sheet ${String(index).padStart(2, "0")}: ${'"",'.repeat(14_972)}END`;
    await t.send("Please check April.");
    const zero = await t.say(sheet(0)), may = await t.send("Next.");
    expect(may.turn.messages, "one of them arrives whole").toEqual([zero, may.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    const sheets: string[] = [];
    for (let index = 1; index <= 12; index += 1) sheets.push((await t.say(sheet(index))).id);
    const open = new Set(sheets), left: number[] = [];
    while (open.size) {
      const { turn, comment } = await t.send("June.");
      expect(turn.compact).toBe(true);
      expect(turn.messages.at(-1)).toMatchObject({ id: comment.id, body: comment.body });
      expect(Buffer.byteLength(JSON.stringify(turn.text)), "the size of one turn").toBeLessThan(260_000);
      const settled = notComing(turn);
      for (const message of turn.messages) if (!message.bodyTruncated || settled.includes(message.id)) open.delete(message.id);
      left.push(open.size);
      expect(left.length, "turns until each came whole, or cut with the last word on it").toBeLessThan(14);
    }
    process.stderr.write(`[12 sheets] open after each turn: ${left.join(", ")}\n`);
    const last = await t.send("Anything missing?");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
  }, 300_000);

  // Neither fits whole beside the other's excerpt. Many small ones go first in the second form.
  realProcessIt.each([0, 100] as const)("brings two pastes whole that fill a turn each, one after the other (%i notes before them)", async count => {
    const t = await task({ history: 6 });
    await t.send("Please check April.");
    for (let index = 0; index < count; index += 1) await t.say(`Note ${index}: ${"n".repeat(2_800)}`);
    const paste = (label: string) => t.say(`${label} start. ${"r".repeat(126_990)}Required in the middle of ${label}.${"t".repeat(126_990)} End ${label}.`);
    const pastes = [await paste("ONE"), await paste("TWO")], whole: string[][] = [];
    for (let index = 0; whole.flat().length < 2 && index < 8; index += 1) {
      const { turn } = await t.send("And?");
      expect(turn.compact).toBe(true);
      expect(notComing(turn)).toEqual([]);
      whole.push(pastes.filter(({ id, body }) => turn.messages.some(message => message.id === id && message.body === body)).map(({ id }) => id));
    }
    process.stderr.write(`[two pastes, ${count} notes] whole in the turns: ${whole.map(ids => ids.length).join(", ")}\n`);
    expect(whole.flat().sort(), "each whole, once").toEqual(pastes.map(({ id }) => id).sort());
    const last = await t.send("Anything missing?");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
  }, 300_000);

  // Only the other agent wakes this one, so the person's paste stays the current request. The longer one has no room even beside
  // the shortest cut of such a message: the second turn says to read it.
  realProcessIt.each([[120_000, "whole"], [126_990, "not coming"]] as const)("is done with a person's request of 2 x %i characters although another agent's messages wake the agent: %s", async (half, end) => {
    const t = await task({ history: 6 });
    await t.send("Please check April.");
    const paste = await t.say(`START. ${"r".repeat(half)}Required in the middle.${"t".repeat(half)} END.`), shown: string[][] = [];
    for (let index = 0; index < 3; index += 1) {
      const { turn, comment } = await t.send(`Update ${index}: ${"h".repeat(30_000)}`, { by: t.helper });
      shown.push(turn.messages.filter(({ id }) => id === paste.id).map(({ bodyTruncated }) => notComing(turn).includes(paste.id) ? "not coming" : bodyTruncated ? "shortened" : "whole"));
      expect(t.ids(turn)).toContain(comment.id);
    }
    expect(shown).toEqual([["shortened"], [end], []]);
  }, 300_000);

  realProcessIt("shows the current request in a turn that no message started, when more new ones wait than it can carry", async () => {
    const t = await task();
    await t.send("Please check April.");
    for (let index = 0; index < 160; index += 1) await t.say(`Note ${index}: ${"n".repeat(6_000)} END`);
    const request = await t.say("Check only the last ten.");
    await wakeWithoutMessage(t);
    const turn = (await t.turns()).at(-1)!;
    expect(turn.compact).toBe(true);
    expect(waitingIn(turn)).toBeGreaterThan(0);
    expect(turn.messages.at(-1)).toMatchObject({ id: request.id, body: request.body });
  }, 300_000);

  // The list does not hold a message that waits for a turn of its own, and the call returns it.
  realProcessIt("names calls that reach every message, also behind one that waits for a turn of its own", async () => {
    const t = await task({ history: 6 });
    const all: Array<typeof issueComments.$inferSelect> = [];
    for (let index = 0; index < 106; index += 1) all.push(await t.say(`Note ${index}: ${"n".repeat(6_000)} END OF NOTE ${index}.`, index === 1 ? t.blake : t.avery));
    const kept = [all[1]!, all[30]!].map(({ id }) => id);
    for (const id of kept) {
      await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented",
        status: "cancelled", error: NOT_ON_THEIR_ACCESS, finishedAt: new Date(), payload: withQueuedCommentIdsInWakePayload({ issueId: t.issueId, [HANDED_ON_FOR]: t.blake }, [id]) });
    }
    await takeBack(t, [all[4]!.id]);
    const first = await t.send("Please check all the others.");
    const told = await t.readAsTold(first.turn), count = Number(/(\d+) of the older messages omitted here/.exec(first.turn.text)?.[1]);
    const others = all.filter(({ id }) => id !== all[4]!.id && !kept.includes(id)).map(({ id }) => id);
    expect(told.length, "the calls reach behind all three").toBeGreaterThan(30);
    expect(told.map(({ id }) => id), "each of the others, in order").toEqual(others.slice(0, told.length));
    expect(told.length - count, "beyond the number in the note").toBeLessThan(20);
    expect(count).toBeGreaterThan(30);
  }, 300_000);

  realProcessIt("says once that a long paste was taken back, also while it is its sender's newest message", async () => {
    const t = await task();
    await t.send("Please check April.");
    const paste = await t.say(`START OF PASTE ${"p".repeat(300_000)} END OF PASTE`);
    await takeBack(t, [paste.id]);
    const sent: Sent[] = [];
    for (let index = 0; index < 3; index += 1) sent.push(await t.send(`Handover ${index}.`, { by: t.helper }));
    expect(sent.map(({ turn }) => turn.messages.filter(({ id }) => id === paste.id).map(({ body }) => body.slice(0, TAKEN_BACK.length))))
      .toEqual([[TAKEN_BACK], [], []]);
  }, 300_000);

  realProcessIt("counts no delivery to a compaction between two wakes, and stays short after it", async () => {
    const t = await task();
    await t.send("Please check April.");
    const between = await t.say("Skip the 14th.");
    await contextCompactionService(t.db, { wakeup: t.heartbeat.wakeup }).request({ companyId: t.companyId,
      issue: { id: t.issueId, assigneeAgentId: t.agentId, status: "in_progress" }, userId: t.avery });
    await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", contextSnapshot: { contextCompactionRequestId: expect.any(String) } });
    const next = await t.send("And May.");
    expect(next.turn.compact).toBe(true);
    expect(t.ids(next.turn)).toEqual([between.id, next.comment.id]);
  }, 300_000);

  // The message that wakes the first turn is cut there: the next turn carries it whole, though no person wrote it.
  realProcessIt("starts a new conversation with no receipt of the old one, and owes it the message it was woken for", async () => {
    const t = await task();
    const first = await t.send("Please check April.");
    const second = await t.send(`Hand-over: ${"h".repeat(12_000)} MIDDLE ${"h".repeat(12_000)} END`, { by: t.helper, context: { forceFreshSession: true } });
    expect(second.turn.thread).not.toBe(first.turn.thread);
    expect(second.turn.compact).toBe(false);
    expect(second.turn.text).toContain("Please check April.");
    expect(second.turn.text).not.toContain("MIDDLE");
    const third = await t.send("And June.");
    expect(third.turn.thread).toBe(second.turn.thread);
    expect(said(third.turn)).toEqual([second.comment, third.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
    // Nobody said anything after it that the conversation knows.
    expect(notes(third.turn.messages)).toEqual([[second.comment.id, SHORTENED]]);
    const fourth = await t.send("And July.");
    expect(t.ids(fourth.turn)).toEqual([fourth.comment.id]);
  }, 300_000);

  // The Runner could not resume the saved thread and opened a new one with the long form. What the old thread had been
  // told, the new one was not: a person's message the long form cut follows whole.
  realProcessIt("does not carry the old thread's receipt into the thread that replaced it", async () => {
    const t = await task();
    await t.send("Please check April.");
    const long = await t.send(`Rules for May: ${"r".repeat(40_000)} MIDDLE ${"r".repeat(40_000)} END OF RULES`);
    expect(long.turn.compact).toBe(true);
    await t.refuseNextResume();
    const third = await t.send("And June.");
    expect(third.turn.thread).not.toBe(long.turn.thread);
    expect(third.turn.compact).toBe(false);
    expect(third.turn.text).not.toContain("MIDDLE");
    const fourth = await t.send("And July.");
    expect(fourth.turn.thread).toBe(third.turn.thread);
    expect(said(fourth.turn)).toEqual([long.comment, fourth.comment].map(({ id, body }) => expect.objectContaining({ id, body })));
  }, 300_000);

  /** The task's own next wake: no message starts this turn. */
  async function wakeWithoutMessage(t: Awaited<ReturnType<typeof task>>) {
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      requestedByActorType: "system", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, source: "issue.continuation", wakeReason: "issue_continuation_needed" } });
    await t.drain();
  }

  /** Ten messages of a person, too long for one long opening, that a turn no message started then carries whole. */
  async function notesBeforeTurn(t: Awaited<ReturnType<typeof task>>) {
    const notes = [];
    for (let index = 0; index < 10; index += 1) notes.push(await t.say(`Note ${index}: ${"n".repeat(12_000)} END OF NOTE ${index}`));
    await wakeWithoutMessage(t);
    return notes;
  }
  const wholeIn = (turns: Turn[], notes: Array<{ id: string }>) =>
    notes.filter((_note, index) => turns.some(turn => turn.text.includes(`END OF NOTE ${index}`))).map(note => note.id);

  // The turn began and did not end well, and a restart's recovery keeps the conversation: nothing shows that its saved
  // state holds what the turn carried.
  realProcessIt("sends again what a cut turn carried, when a restart keeps the conversation", async () => {
    const t = await task();
    await t.keepDirectory();
    const first = await t.send("Please check April.");
    await t.failTurns(true);
    const before = (await t.turns()).length;
    const notes = await notesBeforeTurn(t);
    await t.failTurns(false);
    const cut = (await t.turns()).slice(before), run = (await t.runs()).at(-1)!;
    expect(run.status).toBe("failed");
    expect(wholeIn(cut.slice(0, 1), notes), "the cut turn carried them").toEqual(notes.map(note => note.id));
    // One machine can't lose a remote controller: only the failure's class is set, as in the restart recovery suite.
    await t.db.update(heartbeatRuns).set({ errorCode: "native_session_interrupted", error: "runner_remote_process_identity_unavailable" })
      .where(eq(heartbeatRuns.id, run.id));
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.avery, actorSource: "session",
      initiatedBy: "restart_recovery", observedRunId: run.id, idempotencyKey: `native-restart:${run.id}` });
    expect(retry.accepted).toBe(true);
    await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    await t.drain();
    await t.send("And May.");
    const after = (await t.turns()).slice(before + cut.length);
    expect(after.map(turn => turn.thread), "one kept conversation").toEqual([first.turn.thread, first.turn.thread]);
    expect(wholeIn(after, notes)).toEqual(notes.map(note => note.id));
    const last = await t.send("And June.");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
  }, 300_000);

  // The cut turn may have done what its message asks. The same message comes again in the same conversation.
  realProcessIt("says of a message that a cut turn carried that the turn may have acted on it", async () => {
    const t = await task({ history: 6 });
    await t.keepDirectory();
    const first = await t.send("Please check April.");
    expect(first.turn.text).not.toContain(IN_CUT_TURN);
    const before = (await t.turns()).length;
    await t.failTurns(true);
    const mail = await t.say("Send the mail to the printer.");
    await t.wake(mail.id);
    await t.drain();
    await t.failTurns(false);
    expect((await t.runs()).at(-1)!.status).toBe("failed");
    const may = await t.say("And May.");
    await t.wake(may.id);
    await t.drain();
    const [cut, ...again] = (await t.turns()).slice(before);
    expect(cut!.text).toContain(mail.body);
    expect(cut!.text).not.toContain(IN_CUT_TURN);
    // The task's own next wake takes the long form (its turn is cut too), the person's next message the short one.
    expect(again.map(({ compact, thread }) => [compact, thread])).toEqual([[false, first.turn.thread], [true, first.turn.thread]]);
    expect(again[0]!.text).toContain(`Messages ${mail.id}: ${IN_CUT_TURN}`);
    const { sentInCutTurn } = json(JSON.parse(String(json(JSON.parse(again[1]!.text.split("\n")[0]!)).events)));
    expect(sentInCutTurn, "not the new message").toEqual({ messageIds: [mail.id], note: IN_CUT_TURN });
    // A turn that ended well settles it.
    const last = await t.send("And June.");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
    expect(last.turn.text).not.toContain(IN_CUT_TURN);
  }, 300_000);

  /** This message starts a turn, and the person presses Stop while the agent works on it. Returns the turn and how its run ended. */
  async function stopInTurn(t: Awaited<ReturnType<typeof task>>, commentId: string) {
    const before = (await t.turns()).length;
    await t.holdNextTurn();
    // The wake can work on the turn before it returns: the Stop comes beside it.
    const working = t.wake(commentId).then(() => t.drain());
    let runId = "";
    await waitForCondition("the turn that will be stopped", async () => {
      runId = (await t.runs()).at(-1)!.id;
      return (await t.turns()).length > before && (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started")))).length > 0;
    }, 60_000);
    expect(await t.stop(runId)).toBe(200);
    await working;
    return { turn: (await t.turns())[before]!, status: (await t.runs()).find(({ id }) => id === runId)!.status };
  }
  /** What a turn says of messages that an earlier one carried: the ids, by the sentence beside them. */
  const saysOfEarlierTurn = (turn: Turn, sentence: string): string[] => {
    if (!turn.compact) return new RegExp(`Messages ([0-9a-f, -]+): ${sentence}`).exec(turn.text)?.[1]?.split(", ") ?? [];
    const { sentInCutTurn, sentInStoppedTurn } = json(JSON.parse(String(json(JSON.parse(turn.text.split("\n")[0]!)).events).split("\n")[0]!));
    return [sentInCutTurn, sentInStoppedTurn].find(entry => entry?.note === sentence)?.messageIds ?? [];
  };

  const lifecycle = (t: Awaited<ReturnType<typeof task>>) => createAgentLifecycle(t.db, { cancelWorkForScope: scope => t.heartbeat.cancelBudgetScopeWork(scope) });
  /** A message starts a turn, and these join it while the agent works. Then the turn ends, or the person stops it. */
  async function joinTurn(t: Awaited<ReturnType<typeof task>>, body: string, joining: string[], end: "ends" | "stopped" | "paused") {
    const before = (await t.turns()).length;
    await t.holdNextTurn();
    const comment = await t.say(body);
    const working = t.wake(comment.id).then(() => t.drain());
    let runId = "";
    await waitForCondition("the turn that others join", async () => {
      runId = (await t.runs()).at(-1)!.id;
      return (await t.turns()).length > before && (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started")))).length > 0;
    }, 60_000);
    const joined: string[] = [];
    for (const text of joining) {
      const { status, body: saved } = await t.http(`/api/issues/${t.issueId}/comments`, { method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ body: text, clientRequestId: randomUUID() }) });
      expect(status, JSON.stringify(saved)).toBe(201);
      const id = (saved.comment ?? saved).id as string;
      joined.push(id);
      await waitForCondition("the message in the running turn", async () =>
        json(json(json((await t.runs()).find(run => run.id === runId)!.resultJson).queuedSteeringAcknowledgements)[id]).status === "acknowledged", 30_000);
    }
    if (end === "ends") await t.releaseTurn();
    else if (end === "stopped") expect(await t.stop(runId)).toBe(200);
    else {
      await lifecycle(t).pauseAgent(t.agentId);
      await t.heartbeat.cancelActiveForAgent(t.agentId);
    }
    // The wake that began the turn is refused when the agent is paused by then.
    await (end === "paused" ? working.catch(() => t.drain()) : working);
    const run = (await t.runs()).find(({ id }) => id === runId)!;
    return { comment, joined, run, turn: (await t.turns())[before]! };
  }

  /** The events of a short turn. */
  const eventsOf = (turn: Turn) => json(JSON.parse(String(json(JSON.parse(turn.text.split("\n")[0]!)).events).split("\n")[0]!));
  const readEarlier = (turn: Turn): string[] => turn.compact ? json(eventsOf(turn).readByEarlierTurn).messageIds ?? [] : [];

  // The provider's turn took the message in while it was at work: the conversation has it. It comes once more as history, and never as new work.
  realProcessIt.each([["codex", "stopped"], ["pi_rpc", "stopped"], ["codex", "failed"]] as const)("says of a message that joined a turn at work that it was read, also after the next turn was cut (%s, %s)", async (provider, cut) => {
    const t = await task({ provider, history: 6 });
    await t.keepDirectory();
    const first = await t.send("Please check April.");
    const { joined: [blue, green], run } = await joinTurn(t, "And May.", ["Use the blue form.", "And the green form."], "ends");
    expect(run.status).toBe("succeeded");
    // An edited one is new again.
    await t.db.update(issueComments).set({ body: "And the grey form.", updatedAt: new Date() }).where(eq(issueComments.id, green!));
    const june = await t.say("And June.");
    const before = (await t.turns()).length;
    if (cut === "stopped") await stopInTurn(t, june.id);
    else {
      await t.failTurns(true);
      await t.wake(june.id);
      await t.drain();
      await t.failTurns(false);
    }
    const cutTurn = (await t.turns())[before]!;
    expect(t.ids(cutTurn)).toEqual([blue, green, june.id]);
    expect(readEarlier(cutTurn)).toEqual([blue]);
    const next = await t.send("And July.");
    expect(next.turn.thread).toBe(first.turn.thread);
    // After a cut turn the whole history comes, and there it stands as the old messages do. In a short turn the mark comes again.
    if (t.ids(next.turn).includes(blue!)) expect(readEarlier(next.turn), "still read").toEqual([blue]);
    expect([...saysOfEarlierTurn(next.turn, IN_STOPPED_TURN), ...saysOfEarlierTurn(next.turn, IN_CUT_TURN)]).not.toContain(blue);
    process.stderr.write(`[joined, then ${cut} ${provider}] ${next.turn.compact ? "short" : "long"}, ${t.ids(next.turn).length} messages, ${readEarlier(next.turn).length} read before\n`);
    expect(t.ids((await t.send("And August.")).turn)).toHaveLength(1);
  }, 300_000);

  realProcessIt("a message that joined a turn at work makes room for new ones, and doesn't count among those that follow", async () => {
    const t = await task({ history: 6 });
    const first = await t.send("Please check April.");
    const { joined: [blue] } = await joinTurn(t, "And May.", ["Use the blue form."], "ends");
    const big: string[] = [];
    for (let index = 0; index < 5; index += 1) big.push((await t.say(`Table ${index}: ${"t".repeat(120_000)} END OF TABLE ${index}`)).id);
    const before = (await t.turns()).length;
    for (const body of ["Print all five tables.", "Which month is that?", "And June.", "And July.", "And August."]) await t.send(body);
    const later = (await t.turns()).slice(before);
    expect(later.map(({ thread, compact }) => [thread, compact])).toEqual(later.map(() => [first.turn.thread, true]));
    const whole = later.map(turn => turn.messages.filter(({ id, bodyTruncated }) => big.includes(id) && !bodyTruncated).length);
    process.stderr.write(`[joined, then large] whole tables per turn ${whole.join(", ")}, waiting ${later.map(turn => eventsOf(turn).messagesWaiting ?? 0).join(", ")}\n`);
    expect(big.every(id => later.some(turn => turn.messages.some(message => message.id === id && !message.bodyTruncated)))).toBe(true);
    for (const { text } of later) expect(text).not.toContain(blue);
    expect(JSON.stringify(json((await t.runs()).at(-1)!.contextSnapshot).executionContinuation), "nothing is owed any more").not.toContain('"readByEarlierTurnIds"');
  }, 300_000);

  realProcessIt.each(["codex", "pi_rpc"] as const)("says of a message that joined a stopped turn that a person stopped it (%s)", async provider => {
    const t = await task({ provider, history: 6 });
    await t.keepDirectory();
    const first = await t.send("Please check April.");
    const { joined: [blue], comment: may, run } = await joinTurn(t, "And May.", ["Use the blue form."], "stopped");
    process.stderr.write(`[joined a stopped turn ${provider}] ${JSON.stringify([run.status, json(run.resultJson).personStop, json(run.resultJson).steeredWakeReleases])}\n`);
    const next = await t.send("Which month is that?");
    expect(next.turn.thread).toBe(first.turn.thread);
    const again = [may.id, blue!].filter(id => next.turn.text.includes(id));
    expect(again).toContain(blue);
    expect(saysOfEarlierTurn(next.turn, IN_STOPPED_TURN)).toEqual(again);
    expect(readEarlier(next.turn)).toEqual([]);
    expect(t.ids((await t.send("And June.")).turn)).toHaveLength(1);
  }, 300_000);

  // A Pause puts the work off and gives the message back: after the Resume it is a request again, and the conversation may hold it already.
  realProcessIt("a message that joined a paused turn comes back as a request, once", async () => {
    const t = await task({ history: 6 });
    await t.keepDirectory();
    const first = await t.send("Please check April.");
    const { joined: [blue], comment: may, run } = await joinTurn(t, "And May.", ["Use the blue form."], "paused");
    const before = (await t.turns()).length;
    process.stderr.write(`[joined a paused turn] ${JSON.stringify([run.status, run.errorCode, json(run.resultJson).personStop, json(run.resultJson).steeredWakeReleases, json(run.resultJson).pauseStop])}\n`);
    // The Resume, without the check of the agent's provider that comes before it.
    await t.db.update(agents).set({ status: "active", pauseReason: null, pausedAt: null, lifecycleHolds: [], lifecycleState: "ready", lifecycleOperation: null }).where(eq(agents.id, t.agentId));
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, onError: error => { throw error; } });
    for (let round = 0; round < 3; round += 1) await t.drain();
    await t.send("And June.");
    const later = (await t.turns()).slice(before);
    process.stderr.write(`[joined a paused turn] ${later.map(turn => JSON.stringify({ short: turn.compact, thread: turn.thread === first.turn.thread, blue: turn.text.includes(blue!), may: turn.text.includes(may.id), cut: saysOfEarlierTurn(turn, IN_CUT_TURN).length, read: readEarlier(turn).length }))}\n`);
    expect(later[0]!.text).toContain(blue);
    expect(saysOfEarlierTurn(later[0]!, IN_CUT_TURN)).toContain(blue);
    for (const turn of later) expect(readEarlier(turn)).toEqual([]);
    expect(t.ids((await t.send("And July.")).turn)).toHaveLength(1);
  }, 300_000);

  // Several long messages, more than one turn holds. The turn that brings them is stopped: they come again in the same
  // conversation, and must not read as new work.
  realProcessIt.each(["codex", "pi_rpc"] as const)("says of messages that come again after a person's Stop that the person stopped their turn (%s)", async provider => {
    const t = await task({ provider, history: 6 });
    await t.keepDirectory();
    const first = await t.send("Please check April.");
    const big: Array<typeof issueComments.$inferSelect> = [];
    for (let index = 0; index < 4; index += 1) big.push(await t.say(`Table ${index}: ${"t".repeat(100_000)} END OF TABLE ${index}`));
    const print = await t.say("Print all four tables.");
    const { turn: stopped, status } = await stopInTurn(t, print.id);
    // Pi's run closes in the ordinary way; its shortened messages still follow whole.
    expect(status).toBe(provider === "pi_rpc" ? "succeeded" : "cancelled");
    expect(stopped.thread).toBe(first.turn.thread);
    const carried = new Set(stopped.messages.map(({ id }) => id));
    expect([...big, print].every(({ id }) => carried.has(id))).toBe(true);
    const told = (await t.turns()).findIndex(({ text }) => text === stopped.text) + 1;
    for (const body of ["Which month is that?", "And June.", "And July."]) await t.send(body);
    const later = (await t.turns()).slice(told);
    expect(later.map(({ thread }) => thread), "one kept conversation").toEqual(later.map(() => first.turn.thread));
    const again = later.map(({ text }) => [...big, print].flatMap(({ id }) => text.includes(id) ? [id] : []));
    process.stderr.write(`[stopped ${provider}] come again in the later turns: ${again.map(({ length }) => length).join(", ")}\n`);
    expect(again.flat().length, "messages that come again").toBeGreaterThan(0);
    expect(later.map(turn => saysOfEarlierTurn(turn, IN_STOPPED_TURN)), "said of each that comes again, and of no new one").toEqual(again);
    for (const { text } of later) expect(text).not.toContain(IN_CUT_TURN);
    const last = await t.send("And August.");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
  }, 300_000);

  // The Stop holds for these messages at this revision, whatever becomes of the turns after it: the newest turn that carried
  // them was cut, and that is the weaker word.
  realProcessIt("says of stopped messages that the person stopped their turn, also after later turns that failed", async () => {
    const t = await task({ history: 6 });
    await t.keepDirectory();
    const first = await t.send("Please check April.");
    const green = await t.say("Send the green form to Arbor."), purple = await t.say("Send the purple form to Birch.");
    const { turn: stopped } = await stopInTurn(t, purple.id);
    const both = [green.id, purple.id];
    for (const id of both) expect(stopped.text).toContain(id);
    const told = (await t.turns()).length;
    await t.failTurns(true);
    await wakeWithoutMessage(t);
    await t.failTurns(false);
    const failed = (await t.turns()).length;
    expect(failed, "the empty wake had a turn").toBeGreaterThan(told);
    // Nobody sent a message, and then somebody sent another one.
    await wakeWithoutMessage(t);
    await t.send("Only tell me which month it is.");
    const later = (await t.turns()).slice(told);
    process.stderr.write(`[stopped, then failed] ${later.map(turn => `${turn.compact ? "short" : "long"} ${both.filter(id => turn.text.includes(id)).length}`).join(", ")}\n`);
    expect(later.map(({ thread }) => thread), "one kept conversation").toEqual(later.map(() => first.turn.thread));
    const again = later.map(({ text }) => both.filter(id => text.includes(id)));
    expect(again.slice(failed - told).flat().length, "they come again after the failed turn").toBeGreaterThan(0);
    expect(later.map(turn => saysOfEarlierTurn(turn, IN_STOPPED_TURN)), "said each time they come").toEqual(again);
    for (const { text } of later) expect(text).not.toContain(IN_CUT_TURN);
  }, 300_000);

  // The provider died when the Runner resumed it, before any turn. The recovery keeps the conversation.
  realProcessIt("sends what a run was to carry whose provider crashed before its turn, when the crash keeps the conversation", async () => {
    const t = await task({ provider: "pi_rpc" });
    const first = await t.send("Please check April.");
    await t.crashNextResume();
    const before = (await t.turns()).length;
    const notes = await notesBeforeTurn(t);
    const run = (await t.runs()).at(-1)!;
    expect(run).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    expect(await t.turns()).toHaveLength(before);
    expect(Object.keys(json(json(run.runnerProfileJson).nativeDeliveredContinuationMessages)), "its saved receipt")
      .toEqual(expect.arrayContaining(notes.map(note => note.id)));
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.drain();
    await t.send("And May.");
    const after = (await t.turns()).slice(before);
    expect(after.map(turn => turn.thread), "one kept conversation").toEqual(after.map(() => first.turn.thread));
    expect(wholeIn(after, notes)).toEqual(notes.map(note => note.id));
    const last = await t.send("And June.");
    expect(t.ids(last.turn)).toEqual([last.comment.id]);
  }, 300_000);

  realProcessIt("recognises an unchanged message whose saved copy is masked, and stores no text in the receipt", async () => {
    const t = await task(), secret = `pw-${randomUUID()}`;
    await t.db.update(issueComments).set({ body: `Entry 5: the password is ${secret}.` }).where(eq(issueComments.id, t.old[5]!));
    // Registered on an earlier run of the task, so that the first opening already masks it.
    const [earlier] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "succeeded",
      invocationSource: "on_demand", createdAt: new Date(Date.now() - 86_400_000), contextSnapshot: { issueId: t.issueId } }).returning();
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, earlier!.id, secret);
    const first = await t.send("Please check April.");
    const saved = json(json(first.run.contextSnapshot).executionContinuation).messages as Shown[];
    const masked = saved.find(message => message.id === t.old[5])!;
    expect(masked.body).toContain("Entry 5: the password is ");
    expect(JSON.stringify([first.run.contextSnapshot, first.run.runnerProfileJson])).not.toContain(secret);
    const second = await t.send("And May.");
    expect(t.ids(second.turn)).toEqual([second.comment.id]);
    // The receipt holds ids and revisions only.
    const receipt = JSON.stringify(json(second.run.runnerProfileJson).nativeOpeningHistory);
    expect(receipt).not.toContain("password");
    expect(receipt).not.toContain("And May.");
  }, 300_000);

  realProcessIt("sends the long form once more after an older server's receipt, and is short from then on", async () => {
    const t = await task();
    const first = await t.send("Please check April.");
    await t.asOlderServer(first.run.id);
    const second = await t.send("And May."), third = await t.send("And June.");
    expect([second, third].map(({ turn }) => turn.compact)).toEqual([false, true]);
    expect(second.turn.thread).toBe(first.turn.thread);
    expect(t.ids(third.turn)).toEqual([third.comment.id]);
  }, 300_000);

  // The conversation wrote this text itself in its last run. Once someone edits it, it is new.
  realProcessIt("does not tell a conversation its own last comment, unless it was edited since", async () => {
    const t = await task();
    const first = await t.send("Please check April.");
    const own = (runId: string) => t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId),
      eq(issueComments.createdByRunId, runId), eq(issueComments.authorAgentId, t.agentId)));
    expect(await own(first.run.id), "the run's own comment").toHaveLength(1);
    const second = await t.send("And May.");
    expect(t.ids(second.turn)).toEqual([second.comment.id]);
    const [answer] = await own(second.run.id);
    await t.db.update(issueComments).set({ body: "March was NOT checked.", updatedAt: new Date() }).where(eq(issueComments.id, answer!.id));
    const third = await t.send("And June.");
    expect(t.ids(third.turn)).toEqual([answer!.id, third.comment.id]);
  }, 300_000);
});
