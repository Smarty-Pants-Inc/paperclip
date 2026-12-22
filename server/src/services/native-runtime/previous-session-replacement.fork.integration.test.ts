// Native lane: a controller is replaced while its run reads the previous session. Every controller here is its own
// process running the product's heartbeat, native executor and local Runner path. They share only PostgreSQL, the
// durable files and the loopback port. The only scripted peer is the provider behind runnerd's Pi driver. A local
// server takes the Pi command from a remote provider pack only, so a load hook pins that one path to the stand-in.
import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { constants, existsSync } from "node:fs";
import { mkdir, open, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, processAlive, realProcessIt, stopOwnedProcessGroup, waitForCondition }
  from "../../__tests__/helpers/native-restart.js";

const tool = "read_previous_session";
const refusal = { outcome: "failed", code: "reader_not_offered",
  message: "The previous-session reader is not available to this run. Continue from the task's current state." };
/** Hang guard for one case. A failed local recovery does not retry by itself, so no case waits for a retry. */
const CASE_MS = 300_000;

// The provider: it speaks the Pi driver's frames and, as Pi does, keeps its conversation and last turn on disk. After a
// restart it reports that turn as lost. It reads page by page. A page counts once it is in the conversation, so a
// provider that died before that asks for it again, as a model would. It waits at a gate where a test made one.
function standIn(root: string) {
  return `#!${process.execPath}
const { appendFileSync, existsSync, readFileSync, writeFileSync } = require('node:fs');
const { readFile } = require('node:fs/promises');
const { randomUUID } = require('node:crypto');
const { createInterface } = require('node:readline');
const root = ${JSON.stringify(root)}, run = process.env.PAPERCLIP_RUN_ID ?? null;
const record = value => appendFileSync(root + '/provider.jsonl', JSON.stringify({ run, ...value }) + '\\n');
const send = value => process.stdout.write(JSON.stringify(value) + '\\n');
const gate = name => existsSync(root + '/' + name) ? readFile(root + '/' + name) : undefined;
record({ kind: 'process', pid: process.pid });
const pending = new Map();
let tools = [], threadId = null, turnId = null, contract = { revision: '1', criterionIds: ['objective'] };
const transcript = entry => appendFileSync(root + '/transcripts/' + threadId + '.jsonl', JSON.stringify(entry) + '\\n');
const said = (role, text) => transcript({ type: 'message', message: { role, content: [{ type: 'text', text }] } });
const saved = name => root + '/transcripts/' + threadId + '.' + name;
const call = (name, args, id = 'tool-' + randomUUID()) => new Promise(resolve => {
  pending.set(id, resolve);
  send({ id, method: 'item/tool/call', params: { threadId, turnId, callId: id, tool: name, arguments: args } });
});
const read = async args => {
  const callId = 'tool-' + randomUUID();
  record({ kind: 'request', callId, args });
  const result = await call('read_previous_session', args, callId);
  record({ kind: 'read', callId, args, result });
  for (const item of result?.contentItems ?? result?.content ?? []) {
    try { const parsed = JSON.parse(item.text); return parsed.value ?? parsed; } catch {}
  }
  return {};
};
async function readPages() {
  writeFileSync(saved('asked'), '');
  let at = existsSync(saved('next')) ? JSON.parse(readFileSync(saved('next'), 'utf8')) : 0;
  while (typeof at === 'number') {
    await gate('ask-' + at);
    const page = await read(at ? { offset: at } : { limit: 2 });
    await gate('got-' + at);
    said('toolResult', JSON.stringify(page));
    at = typeof page.nextOffset === 'number' ? page.nextOffset : null;
    writeFileSync(saved('next'), JSON.stringify(at));
  }
}
function prompt(input) {
  for (const part of input ?? []) {
    try {
      const outer = JSON.parse(part.text);
      const envelope = typeof outer.message === 'string' ? JSON.parse(outer.message) : outer;
      const found = envelope.task?.completionContract ?? envelope.completionContract;
      if (found?.revision && Array.isArray(found.criteria)) contract = { revision: found.revision, criterionIds: found.criteria.map(c => c.id) };
      if (outer.completion?.revision) contract = outer.completion;
      const text = envelope.task?.task?.prompt ?? envelope.task?.prompt;
      if (typeof text === 'string') return text;
    } catch {}
  }
  return (input ?? []).map(part => part.text ?? '').join('\\n');
}
async function turn(input) {
  const raw = JSON.stringify(input), offered = tools.includes('read_previous_session');
  record({ kind: 'input', threadId, text: prompt(input), raw, offered });
  said('user', raw);
  const replies = [];
  // A resumed turn can carry the task's earlier comments too, so the newest instruction comes first.
  if (raw.includes('READ-ANYWAY')) await read({ limit: 2 });
  else if (raw.includes('CHOOSE-MARKERS') && !offered) {
    // Only this conversation's transcript gets the markers: no reply, comment or summary carries them to a later input.
    const first = 'first-' + randomUUID(), second = 'second-' + randomUUID();
    record({ kind: 'markers', first, second });
    said('assistant', first);
    said('assistant', second);
    replies.push('Span inspected.');
  } else if (offered || existsSync(saved('asked')) && !existsSync(saved('next'))) await readPages();
  if (!replies.length) replies.push('Read done.');
  record({ kind: 'finish', result: await call('paperclip_finish', { schema: 'paperclip.run_result.v1',
    reportedWorkDisposition: 'done', summary: replies.join(' '), evidence: [], verification: [], artifacts: [], attentionRequests: [],
    completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true, remainingWork: [],
      criteria: contract.criterionIds.map(criterionId => ({ criterionId, status: 'satisfied', evidenceRefs: [] })) } }) });
  for (const reply of replies) {
    said('assistant', reply);
    send({ method: 'item/completed', params: { threadId, turnId, item: { id: 'answer-' + randomUUID(), type: 'agentMessage', text: reply } } });
  }
  settle('completed');
}
function settle(status, error) {
  writeFileSync(saved('turn'), JSON.stringify({ id: turnId, status, items: [] }));
  send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status, ...(error ? { error } : {}) } } });
  turnId = null;
}
createInterface({ input: process.stdin }).on('line', async line => {
  const message = JSON.parse(line);
  if (!message.method) {
    const resolve = pending.get(message.id);
    pending.delete(message.id);
    if (resolve) resolve(message.error ? { error: message.error } : message.result);
    else record({ kind: 'unexpected', message });
    return;
  }
  const { id, method, params } = message;
  if (method === 'initialize') send({ id, result: { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'stand-in' } } });
  else if (method === 'thread/start' || method === 'thread/resume') {
    threadId = method === 'thread/resume' && params?.threadId ? params.threadId : randomUUID();
    tools = (params?.dynamicTools ?? []).map(tool => tool.name);
    record({ kind: 'open', method, threadId, offered: tools.includes('read_previous_session') });
    await gate('open');
    if (!existsSync(root + '/transcripts/' + threadId + '.jsonl')) transcript({ type: 'session', id: threadId });
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? 'stand-in', modelProvider: 'stand-in' } });
  } else if (method === 'thread/read') {
    let last = existsSync(saved('turn')) ? JSON.parse(readFileSync(saved('turn'), 'utf8')) : null;
    if (last?.status === 'inProgress' && last.id !== turnId) last = { ...last, status: 'failed',
      error: { code: 'provider_turn_lost_on_restore', recoverable: true, message: 'The previous Pi turn was lost when its process stopped.' } };
    send({ id, result: { thread: { id: threadId, sessionId: threadId,
      turns: [...(last && last.id !== turnId ? [last] : []), ...(turnId ? [{ id: turnId, status: 'inProgress' }] : [])] } } });
  } else if (method === 'turn/start') {
    turnId = randomUUID();
    writeFileSync(saved('turn'), JSON.stringify({ id: turnId, status: 'inProgress', items: [] }));
    send({ id, result: { turn: { id: turnId, status: 'inProgress' } } });
    send({ method: 'turn/started', params: { threadId, turn: { id: turnId, status: 'inProgress' } } });
    // Answer after runnerd has the turn/start response, as a provider does.
    setImmediate(() => turn(params?.input).catch(error => {
      record({ kind: 'error', message: String(error && error.message || error) });
      settle('failed', { message: String(error) });
    }));
  } else if (id !== undefined) send({ id, result: {} });
}).on('close', () => process.kill(process.pid, 'SIGKILL')); // Pi ends with its Runner, also while it waits at a gate.
`;
}

/** Pins the local Pi command, which production takes from the box's provider pack. Nothing else is replaced. */
const pinPiCommand = (command: string) => `data:text/javascript,${encodeURIComponent(`
import { registerHooks } from "node:module";
const from = 'command: input.piProxyPath ?? ""', to = ${JSON.stringify(`command: ${JSON.stringify(command)}`)};
registerHooks({ load(url, context, nextLoad) {
  const loaded = nextLoad(url, context);
  if (!/\\/paperclip-runner\\/(src|dist)\\/live\\/runner-provider-launch\\.(js|ts)(\\?|$)/.test(url)) return loaded;
  const source = String(loaded.source);
  if (!source.includes(from)) throw new Error("The Pi command is not where this test pins it");
  return { ...loaded, source: source.replace(from, to) };
} });`)}`;

// One controller: a plain Node process, not a second Vitest run. Database options cross IPC only.
const controllerScript = `
import { createServer } from "node:http";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { createDb, heartbeatRuns } from "@paperclipai/db";
import { setupRunnerPrpWebSocketServer } from "./src/realtime/runner-prp-ws.ts";
import { registerLocalRuntimeApiServer } from "./src/runtime-api.ts";
import { heartbeatService } from "./src/services/heartbeat.ts";
import { registerAssignedMcpGateway } from "./src/services/native-runtime/assigned-mcp-tools.ts";
import { persistNativeHarnessBackup } from "./src/services/native-runtime/native-harness-backup-storage.ts";
import { waitForPendingRunFailureReports } from "./src/services/run-failure-report.ts";
import { createToolGatewayService } from "./src/services/tool-gateway.ts";
import { getStorageService } from "./src/storage/index.ts";
const sha = value => createHash("sha256").update(value).digest("hex");
const commands = {};
let queue = Promise.resolve();
process.on("message", ({ kind, ...input }) => {
  queue = queue.then(() => commands[kind](input)).then(
    result => process.send({ kind, ...result }), error => process.send({ kind, failed: String(error?.stack ?? error) }));
});
commands.start = async ({ port, connectionString, companyId, agentId, issueId, user, root }) => {
  const api = createServer();
  registerLocalRuntimeApiServer(api);
  await new Promise(ok => api.listen(port, "127.0.0.1", ok));
  setupRunnerPrpWebSocketServer(api);
  const db = createDb(connectionString);
  registerAssignedMcpGateway(db, createToolGatewayService(db, {}));
  const heartbeat = heartbeatService(db);
  const settled = async () => { await heartbeat.drainActiveRunExecutions(); await waitForPendingRunFailureReports(); return {}; };
  // A person's comment wakes the agent, through the heartbeat's own wake path.
  commands.wake = async ({ commentId }) => {
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: user, payload: { issueId, commentId, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented" } });
    await heartbeat.resumeQueuedRuns();
    return settled();
  };
  // The server's startup sweep (server/src/index.ts), for this test's run.
  commands.recover = async ({ runId }) => {
    const { claims } = await heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId]);
    await settled();
    return { claims: claims.map(claim => ({ kind: claim.kind, runId: claim.runId })) };
  };
  // Seal the finished turn's own transcript with the product's writer, as the remote checkpoint does, then start over.
  commands.sealAndReset = async ({ runId }) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const threadId = run.runnerProfileJson.sessionCheckpoint.providerSessionId;
    const backup = join(root, "seal"), dir = join(backup, "runner", "pi-sessions", sha(run.nativeSessionId));
    await mkdir(dir, { recursive: true });
    await writeFile(join(dir, "session.jsonl"), await readFile(join(root, "transcripts", threadId + ".jsonl")));
    await writeFile(join(backup, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1",
      normalizedSessionId: run.nativeSessionId, runnerInstanceId: run.runnerInstanceId, providerKind: "pi_rpc",
      driverKind: "pi_rpc", providerSessionIdentity: { providerSessionId: threadId } }));
    await persistNativeHarnessBackup({ db, storage: getStorageService(), root: backup, scopeDigest: sha(randomUUID()),
      owner: { kind: "offline_migration", companyId, issueId, runId, writersStopped: true } });
    return { cleared: (await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId })).clearedTaskSessions };
  };
  return {};
};
`;

/** The text a tool result carries, as the runner hands it back to the provider. */
function value(result: unknown): Record<string, unknown> {
  const items = (result as { contentItems?: { text?: string }[]; content?: { text?: string }[] } | null)?.contentItems
    ?? (result as { content?: { text?: string }[] } | null)?.content ?? [];
  for (const item of items) {
    try {
      const parsed = JSON.parse(item.text ?? "") as Record<string, unknown>;
      return (parsed.value ?? parsed) as Record<string, unknown>;
    } catch { /* not JSON */ }
  }
  return (result ?? {}) as Record<string, unknown>;
}

type ProviderRecord = { run: string | null; kind: string; method?: string; threadId?: string; offered?: boolean; text?: string; raw?: string;
  pid?: number; callId?: string; args?: unknown; result?: unknown; first?: string; second?: string };

describeEmbeddedPostgres("a previous-session read when its controller is replaced", () => {
  const fixture = nativeRestartFixture();

  /** One agent and task whose first conversation is sealed. The next comment starts a fresh conversation that reads it. */
  async function sealedConversation() {
    const { temporary, runtimeRoot, companyId, server, apiUrl } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), user = randomUUID(), other = randomUUID(), issueId = randomUUID(), root = join(runtimeRoot, randomUUID());
    const proxy = join(root, "pi-proxy"), gates = new Set<string>();
    await mkdir(join(root, "transcripts"), { recursive: true });
    await mkdir(join(root, "storage"));
    await writeFile(join(root, "provider.jsonl"), "");
    await writeFile(proxy, standIn(root), { mode: 0o700 });
    await db.insert(authUsers).values([["Sally", user], ["Pat", other]].map(([name, id]) => ({ id: id!, name: name!,
      email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companyMemberships).values([user, other].map(principalId => ({ companyId, principalId, principalType: "user",
      status: "active", membershipRole: "member" })));
    await db.insert(agents).values({ id: agentId, companyId, name: "Bridge worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Inspect the bridge", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: user, createdByUserId: user });
    // The controllers take turns on this port, as one server's successive processes do.
    const port = Number(new URL(apiUrl).port);
    if (server!.listening) await new Promise<void>(ok => server!.close(() => ok()));
    const children: { kill(): Promise<void> }[] = [];

    async function controller() {
      const child = spawn(process.execPath, ["--import", pinPiCommand(proxy), "--import", "tsx", "--input-type=module", "-e", controllerScript], {
        cwd: resolve(import.meta.dirname, "../../.."), stdio: ["ignore", "inherit", "inherit", "ipc"],
        env: { ...process.env, PAPERCLIP_STORAGE_LOCAL_DIR: join(root, "storage"), PAPERCLIP_RUNNER_STATE_DIR: join(root, "state") },
      });
      const exited = once(child, "exit");
      const ask = async (kind: string, input: object = {}) => {
        const answered = once(child, "message");
        child.send({ kind, ...input });
        const [answer] = await Promise.race([answered, exited.then(([code, signal]) => {
          throw new Error(`The controller exited during ${kind}: ${code}/${signal}`);
        })]);
        expect(answer.failed).toBeUndefined();
        return answer;
      };
      const kill = async () => {
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
        await exited;
      };
      children.push({ kill });
      await ask("start", { port, connectionString: temporary.connectionString, companyId, agentId, issueId, user, root });
      return { pid: child.pid!, ask, kill };
    }
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(asc(heartbeatRuns.createdAt));
    const run = async (id: string) => (await runs()).find(row => row.id === id)!;
    const comment = async (body: string) => {
      const [row] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: user, body }).returning();
      // The earlier turn finished the task; a new comment reopens it.
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      return row!.id;
    };
    const woken = async (commentId: string) => (await runs()).find(row => row.contextSnapshot?.wakeCommentId === commentId);
    const records = async () => (await readFile(join(root, "provider.jsonl"), "utf8")).split("\n").filter(Boolean)
      .map(line => JSON.parse(line) as ProviderRecord);
    const of = async (runId: string) => {
      const own = (await records()).filter(record => record.run === runId), kind = (name: string) => own.filter(record => record.kind === name);
      return { opens: kind("open"), inputs: kind("input"), requests: kind("request"), finishes: kind("finish"), unexpected: kind("unexpected"),
        processes: kind("process"), reads: kind("read").map(record => ({ callId: record.callId, args: record.args, result: value(record.result) })) };
    };
    /** The tool results that the provider's saved conversation holds. */
    const conversation = async (threadId: string) => (await readFile(join(root, "transcripts", `${threadId}.jsonl`), "utf8")).split("\n")
      .filter(line => line.includes('"role":"toolResult"')).join("\n");
    /** The result the server journaled for this provider call, delivered or not. */
    const journaled = async (callId: string) => {
      for (const path of await readdir(join(root, "state"), { recursive: true })) {
        if (!path.endsWith("control-plane-state.json")) continue;
        const { commands } = JSON.parse(await readFile(join(root, "state", path), "utf8")) as {
          commands: { type: string; payload: { callId?: string; result?: unknown } }[] };
        const settled = commands.filter(command => command.type === "semantic_tool.result" && command.payload.callId === callId);
        if (settled.length) return settled.map(command => command.payload.result);
      }
      return [];
    };
    const audits = (runId: string) => db.select().from(activityLog).where(and(eq(activityLog.runId, runId),
      eq(activityLog.action, "previous_session.redacted_viewed")));
    const coordinator = async (runId: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0];

    /** The provider waits where this gate is, until the test lets it go or the provider dies. */
    async function gate(name: string) {
      const path = join(root, name);
      gates.add(path);
      execFileSync("mkfifo", [path]);
      return { reached: open(path, "w"), async let(go: Awaited<ReturnType<typeof open>>) { await rm(path); await go.close(); } };
    }
    type Transaction = Parameters<Parameters<typeof db.transaction>[0]>[0];
    /** Keeps one transaction open after its statement until the test releases it, then runs its last statement and commits. */
    function holdTransaction<T>(statement: (tx: Transaction) => Promise<T>, last?: (tx: Transaction) => Promise<unknown>) {
      let release!: () => void, held!: Promise<void>;
      const released = new Promise<void>(ok => { release = ok; });
      const taken = new Promise<T>((ok, bad) => {
        held = db.transaction(async tx => {
          ok(await statement(tx));
          await released;
          await last?.(tx);
        });
        held.catch(bad);
      });
      const hold = { taken, release: async () => { release(); await held; } };
      holds.push(hold);
      return hold;
    }
    const holds: { release(): Promise<void> }[] = [];
    /** Holds every statement that reads the sealed backups' rows, so a read stops after its admission and before its result. */
    function holdBackups() {
      return { ...holdTransaction(tx => tx.execute(sql`lock table native_harness_backups in access exclusive mode`)),
        waiting: () => waitForCondition("a controller waits for the sealed backups", async () => (await db.execute(sql`select 1 from pg_locks
          where not granted and relation = 'native_harness_backups'::regclass`)).length > 0, 60_000) };
    }

    /** The first run, sealed. The task's next comment starts a fresh conversation. */
    async function sealedRun(a: Awaited<ReturnType<typeof controller>>) {
      const commentId = await comment("CHOOSE-MARKERS for the first span.");
      await a.ask("wake", { commentId });
      const first = (await woken(commentId))!;
      expect(first.status, first.error ?? "first run").toBe("succeeded");
      expect(await a.ask("sealAndReset", { runId: first.id })).toMatchObject({ cleared: 1 });
      return first;
    }

    /** Controller A wakes the fresh run and is left at one step of its first read. */
    async function pendingRead(options: { stop?: Stop; beforeWake?(): Promise<unknown> } = {}) {
      const { stop = "before the answer" } = options, a = await controller(), first = await sealedRun(a);
      const markers = (await records()).find(record => record.kind === "markers")!;
      const commentId = await comment("Continue the inspection.");
      await options.beforeWake?.();
      const ask = await gate("ask-0"), later = stop === "before the answer" ? undefined : await gate(stop === "between two pages" ? "ask-2" : "got-0");
      const done = a.ask("wake", { commentId });
      done.catch(() => undefined);
      // A gate's write end opens when the provider waits there.
      const reached = <T>(step: Promise<T>) => Promise.race([step, done.then(async () => {
        const failed = await woken(commentId);
        throw new Error(`The run ended before its read: ${failed?.status} ${failed?.error}`);
      })]);
      const go = await reached(ask.reached), runId = (await woken(commentId))!.id;
      let release: () => Promise<void>;
      if (!later) {
        const backups = holdBackups();
        await backups.taken;
        await ask.let(go);
        await backups.waiting();
        release = backups.release;
      } else {
        // From here A cannot write to the run's row, so it cannot record there that it answered.
        const row = stop === "answered, not recorded" ? holdTransaction(tx => tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, runId)).for("no key update")) : undefined;
        await row?.taken;
        await ask.let(go);
        const waits = await reached(later.reached);
        release = async () => { await row?.release(); await later.let(waits); };
      }
      const current = await run(runId), before = await of(runId);
      expect(before.opens.map(record => record.method)).toEqual(["thread/start"]);
      expect(before.inputs[0]!.text).toContain(`Read your previous session (runs: ${first.id}) with ${tool}`);
      expect(before.requests).toHaveLength(1);
      expect(before.reads).toHaveLength(stop === "before the answer" ? 0 : 1);
      expect(current).toMatchObject({ status: "running", driverKind: "pi_rpc" });
      expect(current.nativeSessionId).not.toBe(first.nativeSessionId);
      expect((await coordinator(runId))!.controllerPid).toBe(a.pid);
      return { a, done, first, markers: { first: markers.first!, second: markers.second! }, runId, release,
        callId: before.requests[0]!.callId!, runnerPid: current.processPid! };
    }

    /** SIGKILL of A, optionally of the Runner's process group too, then the next process's startup sweep. */
    async function replace(pending: Awaited<ReturnType<typeof pendingRead>>, form: Form, between?: () => Promise<unknown>) {
      await pending.a.kill();
      expect(processAlive(pending.runnerPid)).toBe(true);
      if (form === "runner gone") {
        await stopOwnedProcessGroup(pending.runnerPid, root);
        const provider = (await of(pending.runId)).processes[0]!.pid!;
        await waitForCondition("the provider ends with its Runner", () => !processAlive(provider));
      }
      // A live provider goes on now, with no server to answer it.
      await pending.release();
      await between?.();
      const before = (await coordinator(pending.runId))!;
      const b = await controller();
      const { claims } = await b.ask("recover", { runId: pending.runId });
      expect(claims).toEqual([{ kind: form === "runner gone" ? "resume_dead_runner" : "reattach_existing_runner", runId: pending.runId }]);
      const after = (await coordinator(pending.runId))!;
      expect(after.controllerGeneration).toBeGreaterThan(before.controllerGeneration);
      // The same run went on: nothing started another one.
      expect((await runs()).map(row => row.id)).toEqual([pending.first.id, pending.runId]);
      return b;
    }

    /** The run ended well, in one conversation and with one report. */
    async function succeeded(runId: string) {
      const finished = await run(runId), seen = await of(runId);
      expect(finished.status, finished.error ?? "run").toBe("succeeded");
      expect(new Set(seen.opens.map(record => record.threadId)).size).toBe(1);
      expect(seen.unexpected).toEqual([]);
      expect(seen.finishes).toHaveLength(1);
      return seen;
    }

    async function close() {
      // Let a provider that still waits at a gate, and a test that still waits for one, go.
      for (const path of gates) if (existsSync(path)) await (await open(path, constants.O_RDWR | constants.O_NONBLOCK)).close();
      for (const child of children) await child.kill();
      for (const hold of holds) await hold.release();
      for (const row of await runs()) if (processAlive(row.processPid)) await stopOwnedProcessGroup(row.processPid, root);
      // Sealing refuses while any run is active, so a case that stops half way must not leave one to the next.
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.issueId, issueId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
    }
    return { db, issueId, other, root, controller, comment, woken, run, of, audits, journaled, coordinator, conversation, gate, sealedRun,
      pendingRead, replace, succeeded, holdBackups, holdTransaction, close };
  }
  type Form = "runner alive" | "runner gone";
  const forms: Form[] = ["runner alive", "runner gone"];
  type Stop = "before the answer" | "answered, not recorded" | "between two pages";
  const stops: Stop[] = ["before the answer", "answered, not recorded", "between two pages"];
  const text = (reads: { result: unknown }[]) => JSON.stringify(reads.map(read => read.result));
  const copies = (where: string, marker: string) => where.split(marker).length - 1;

  async function withConversation(work: (t: Awaited<ReturnType<typeof sealedConversation>>) => Promise<void>) {
    const t = await sealedConversation();
    try { await work(t); } finally { await t.close(); }
  }

  type Conversation = Awaited<ReturnType<typeof sealedConversation>>;
  /** Both pages reached the provider's conversation once, and no call was answered twice. */
  async function readOnce(t: Conversation, pending: Awaited<ReturnType<Conversation["pendingRead"]>>) {
    const seen = await t.succeeded(pending.runId), { reads, inputs, opens } = seen;
    // The markers can only come from a read: no input of this run holds one.
    for (const input of inputs) for (const marker of Object.values(pending.markers)) expect(copies(input.raw!, marker)).toBe(0);
    expect(new Set(reads.map(read => read.callId)).size).toBe(reads.length);
    for (const { args, result } of reads) {
      if ((args as { offset?: number }).offset === undefined) expect(result).toMatchObject({ entries: [{ role: "user" },
        { role: "assistant", text: pending.markers.first }], nextOffset: 2 });
      else expect(result).toEqual({ entries: [{ role: "assistant", text: pending.markers.second }, { role: "assistant", text: "Span inspected." }],
        nextOffset: null });
    }
    const kept = await t.conversation(opens[0]!.threadId!);
    expect(copies(kept, pending.markers.first)).toBe(1);
    expect(copies(kept, pending.markers.second)).toBe(1);
    return seen;
  }

  realProcessIt("control: with no replacement the run reads both pages once", () => withConversation(async t => {
    const pending = await t.pendingRead();
    await pending.release();
    await pending.done;
    const { reads } = await readOnce(t, pending);
    expect(reads.map(read => read.args)).toEqual([{ limit: 2 }, { offset: 2 }]);
    expect(await t.audits(pending.runId)).toHaveLength(2);
  }), CASE_MS);

  realProcessIt.each(stops.flatMap(stop => forms.map(form => [stop, form] as const)))(
    "the replacement serves both pages once: stopped %s (%s)", (stop, form) => withConversation(async t => {
      const pending = await t.pendingRead({ stop }), gone = form === "runner gone";
      const b = await t.replace(pending, form);
      const { opens, inputs, requests, reads } = await readOnce(t, pending);
      // A live provider keeps its turn. A lost one resumes its conversation, with the reader, in one more turn.
      expect(opens.map(record => [record.method, record.offered])).toEqual(gone ? [["thread/start", true], ["thread/resume", true]]
        : [["thread/start", true]]);
      expect(inputs).toHaveLength(opens.length);
      // The successor asks again only for a page that never reached the conversation. The dead provider had it in one of these cases.
      const again = gone && stop !== "between two pages";
      expect(requests.map(record => record.args)).toEqual([{ limit: 2 }, ...(again ? [{ limit: 2 }] : []), { offset: 2 }]);
      expect(reads).toHaveLength(again && stop === "answered, not recorded" ? 3 : 2);
      expect(reads.filter(read => read.callId === pending.callId)).toHaveLength(again && stop === "before the answer" ? 0 : 1);
      // One result for the first call in the server's journal, and one audit row for each page the server read.
      expect(await t.journaled(pending.callId)).toHaveLength(1);
      expect(await t.audits(pending.runId)).toHaveLength(again ? 3 : 2);
      if (stop !== "before the answer") return;

      // The next ordinary run keeps that conversation without the reader. A forged call is refused, and the run goes on.
      const finished = await t.run(pending.runId), commentId = await t.comment("READ-ANYWAY, then go on.");
      expect(finished.runnerProfileJson).toMatchObject({ previousSessionRead: { runId: pending.runId } });
      await b.ask("wake", { commentId });
      const next = (await t.woken(commentId))!;
      expect(next.nativeSessionId).toBe(finished.nativeSessionId);
      const resumed = await t.succeeded(next.id);
      expect(resumed.opens.map(record => [record.method, record.offered])).toEqual([["thread/resume", false]]);
      expect(resumed.opens[0]!.threadId).toBe(opens[0]!.threadId);
      // The Runner refuses a tool this run does not list, before the server sees the call.
      expect(resumed.reads.map(read => read.result)).toMatchObject([{ success: false }]);
      expect(text(resumed.reads)).toContain(`Paperclip did not authorize tool ${tool} for this run`);
      expect(await t.audits(next.id)).toHaveLength(0);
    }), CASE_MS);

  realProcessIt.each(forms)("a run whose saved admission is missing gets a refusal and goes on (%s)", form => withConversation(async t => {
    const pending = await t.pendingRead(), before = await t.run(pending.runId);
    await t.replace(pending, form, () => t.db.update(heartbeatRuns)
      .set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'previousSessionRead'` }).where(eq(heartbeatRuns.id, pending.runId)));
    const { opens, reads } = await t.succeeded(pending.runId), list = opens.map(record => [record.method, record.offered]);
    // The server answers the admitted read with the fixed refusal, once.
    expect(await t.journaled(pending.callId)).toEqual([refusal]);
    if (form === "runner alive") {
      expect(list).toEqual([["thread/start", true]]);
      expect(reads.map(read => [read.callId, read.result])).toEqual([[pending.callId, refusal]]);
    } else {
      // The provider that asked is gone. The restarted Runner lists the tools it saved at the open, so the successor still has the
      // reader and asks again. Our driver goes by the new controller's shorter list and refuses.
      expect(list).toEqual([["thread/start", true], ["thread/resume", true]]);
      expect(reads.map(read => read.result)).toEqual([{ success: false, contentItems: [{ type: "inputText", text: "Unsupported tool." }] }]);
    }
    for (const marker of Object.values(pending.markers)) expect(text(reads)).not.toContain(marker);
    expect(await t.audits(pending.runId)).toHaveLength(0);
    // The key was there until this test removed it.
    expect(before.runnerProfileJson).toMatchObject({ previousSessionRead: { runId: pending.runId } });
  }), CASE_MS);

  /** Another controller takes the run over. */
  async function takeOver(t: Conversation, runId: string) {
    const owner = (await t.coordinator(runId))!;
    await t.db.update(nativeRunFinalizations).set({ leaseOwner: `other:${randomUUID()}`, controllerBootId: randomUUID(),
      controllerGeneration: owner.controllerGeneration + 1 }).where(eq(nativeRunFinalizations.runId, runId));
  }
  /** Leaves a fresh run's controller after its claim, at the handoff's look for the sealed backup. The open comes after it. */
  async function beforeOffer(t: Conversation) {
    const a = await t.controller();
    await t.sealedRun(a);
    const commentId = await t.comment("Continue the inspection."), backups = t.holdBackups();
    await backups.taken;
    const done = a.ask("wake", { commentId });
    done.catch(() => undefined);
    await backups.waiting();
    const runId = (await t.woken(commentId))!.id;
    expect(await t.coordinator(runId)).toMatchObject({ controllerPid: a.pid, phase: "observed", leaseOwner: expect.any(String) });
    return { backups, done, runId };
  }
  async function openedNothing(t: Conversation, runId: string) {
    expect((await t.run(runId)).runnerProfileJson).not.toHaveProperty("previousSessionRead");
    const seen = await t.of(runId);
    expect(seen.opens).toEqual([]);
    expect(seen.processes).toEqual([]);
    expect(await t.audits(runId)).toHaveLength(0);
  }

  realProcessIt("a controller that has lost its claim saves no offer and opens nothing", () => withConversation(async t => {
    const { backups, done, runId } = await beforeOffer(t);
    await takeOver(t, runId);
    await backups.release();
    await done;
    await openedNothing(t, runId);
  }), CASE_MS);

  realProcessIt("a controller whose lease runs out while it waits for the run's row saves no offer and opens nothing", () => withConversation(async t => {
    const { backups, done, runId } = await beforeOffer(t);
    // This test holds the run's coordinator row and its own row. The controller locks them in that order.
    const backend = async (tx: { execute: typeof t.db.execute }) => Number((await tx.execute<{ pid: number }>(sql`select pg_backend_pid() pid`))[0]!.pid);
    const row = t.holdTransaction(async tx => {
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("update");
      return backend(tx);
    });
    const coordinator = t.holdTransaction(async tx => {
      await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
      return backend(tx);
    }, tx => tx.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`clock_timestamp() + interval '5 seconds'` })
      .where(eq(nativeRunFinalizations.runId, runId)));
    const blocked = (by: number, statement: string) => waitForCondition(`the offer waits at ${statement}`, async () => (await t.db.execute(sql`
      select 1 from pg_stat_activity where ${by} = any(pg_blocking_pids(pid)) and query like ${`%${statement}%`}`)).length > 0, 60_000);
    const holders = [await coordinator.taken, await row.taken] as const;
    await backups.release();
    await blocked(holders[0], "native_run_finalizations");
    // The lease is still good when the controller gets the first row. It runs out while the controller waits for the second.
    await coordinator.release();
    await blocked(holders[1], "previousSessionRead");
    const live = async () => (await t.db.execute<{ live: boolean }>(sql`select lease_expires_at > clock_timestamp() live
      from native_run_finalizations where run_id = ${runId}`))[0]!.live;
    await waitForCondition("the lease runs out", async () => !await live(), 60_000);
    await row.release();
    await done;
    await openedNothing(t, runId);
  }), CASE_MS);

  realProcessIt("a replacement that finds the offer saved and then loses its claim opens nothing", () => withConversation(async t => {
    const a = await t.controller();
    await t.sealedRun(a);
    const commentId = await t.comment("Continue the inspection."), opening = await t.gate("open");
    a.ask("wake", { commentId }).catch(() => undefined);
    // The offer is saved and the open is sent, but the provider has not opened yet.
    const go = await opening.reached, runId = (await t.woken(commentId))!.id, before = await t.run(runId);
    expect(before.runnerProfileJson).toMatchObject({ previousSessionRead: { runId } });
    await a.kill();
    await stopOwnedProcessGroup(before.processPid, t.root);
    await opening.let(go);
    // The replacement records its start after its claim and before the open. Another controller takes the run over with that.
    const lose = `lose_${t.issueId.replaceAll("-", "")}`;
    await t.db.execute(sql.raw(`
      create function ${lose}() returns trigger language plpgsql as $$ begin
        update native_run_finalizations set lease_owner = 'other', controller_boot_id = 'other',
          controller_generation = controller_generation + 1 where run_id = new.run_id;
        return null;
      end $$;
      create trigger ${lose} after insert on heartbeat_run_events for each row
        when (new.run_id = '${runId}' and new.event_type = 'native.process_start_requested') execute function ${lose}();`));
    const b = await t.controller();
    const { claims } = await b.ask("recover", { runId });
    expect(claims).toEqual([{ kind: "bootstrap_incomplete", runId }]);
    expect(await t.coordinator(runId)).toMatchObject({ controllerBootId: "other" });
    // Only the first controller's provider was ever started.
    const seen = await t.of(runId);
    expect(seen.processes).toHaveLength(1);
    expect(seen.opens).toHaveLength(1);
    expect(seen.inputs).toHaveLength(0);
  }), CASE_MS);

  realProcessIt("a run prepared again after a configuration change keeps its admission for the replacement", () => withConversation(async t => {
    const change = `change_${t.issueId.replaceAll("-", "")}`;
    // The change commits with the hand-off: the dispatch gate has passed, and the check at the first launch refuses it.
    const pending = await t.pendingRead({ beforeWake: () => t.db.execute(sql.raw(`
      create function ${change}() returns trigger language plpgsql as $$ begin
        update agents set adapter_config = adapter_config || '{"env":{"BRIDGE_SPAN":"second"}}'
          where id = new.agent_id and not adapter_config ? 'env';
        return null;
      end $$;
      create trigger ${change} after update on heartbeat_runs for each row when (new.issue_id = '${t.issueId}'
        and old.usage_json #> '{budgetDispatch,handedOffAt}' is null and new.usage_json #> '{budgetDispatch,handedOffAt}' is not null)
        execute function ${change}();`)) });
    const saved = await t.run(pending.runId);
    expect(saved.resultJson?.configurationSupersession).toMatchObject({ attempt: 1 });
    await t.replace(pending, "runner alive");
    expect((await readOnce(t, pending)).reads).toHaveLength(2);
    expect(saved.runnerProfileJson).toMatchObject({ previousSessionRead: { runId: pending.runId } });
  }), CASE_MS);

  realProcessIt("a replacement refuses a history that now belongs to a different person, and the run goes on", () => withConversation(async t => {
    const pending = await t.pendingRead();
    await t.replace(pending, "runner alive", () => t.db.update(heartbeatRuns).set({ responsibleUserId: t.other })
      .where(eq(heartbeatRuns.id, pending.first.id)));
    const { reads } = await t.succeeded(pending.runId);
    expect(reads.map(read => read.result)).toEqual([{ outcome: "failed", code: "not_yours",
      message: "Your previous session exists but cannot be opened because the history belongs to a different person." }]);
    expect(await t.audits(pending.runId)).toHaveLength(0);
  }), CASE_MS);
});
