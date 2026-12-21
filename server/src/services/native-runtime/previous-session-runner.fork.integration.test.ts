import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { getStorageService } from "../../storage/index.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService } from "../heartbeat.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { buildNativeHarnessBackupManifest } from "./native-session-executor.js";
import type { NativeSessionHandoffLoader } from "./native-session-handoff.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// The real heartbeat, native executor (with its fresh-session handoff), runnerd with its Pi driver, PRP, the
// run's tool authority and the configured storage, on embedded PostgreSQL. Only the provider behind the Pi
// command (runner-provider-launch.ts:255-262) is a scripted stand-in: it speaks the Pi driver's frames,
// records the first input it receives, asks for read_previous_session through runnerd as a model would, and
// keeps its own Pi-format transcript. A local server launches Pi only from a remote provider pack, so the
// supplied backend starts runnerd and wires the run's authority as createExecutionBackend does. It has no S3
// or remote checkpoint either, so the earlier turn's transcript is sealed by the product's own writer
// (persistNativeHarnessBackup, as the offline migration does) into the configured storage.
const sha = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
const tool = "read_previous_session";

function standIn(root: string) {
  return `#!${process.execPath}
const { appendFileSync, existsSync } = require('node:fs');
const { randomUUID } = require('node:crypto');
const { createInterface } = require('node:readline');
const log = ${JSON.stringify(join(root, "provider.jsonl"))}, transcripts = ${JSON.stringify(join(root, "transcripts"))};
const run = process.env.PAPERCLIP_RUN_ID ?? null;
const record = value => appendFileSync(log, JSON.stringify({ run, ...value }) + '\\n');
const send = value => process.stdout.write(JSON.stringify(value) + '\\n');
const pending = new Map();
let tools = [], threadId = null, turnId = null, sequence = 0, contract = { revision: '1', criterionIds: ['objective'] };
const transcript = entry => appendFileSync(transcripts + '/' + threadId + '.jsonl', JSON.stringify(entry) + '\\n');
const said = (role, text) => transcript({ type: 'message', message: { role, content: [{ type: 'text', text }] } });
const call = (name, args) => new Promise(resolve => {
  const id = 'tool-' + (++sequence);
  pending.set(id, resolve);
  send({ id, method: 'item/tool/call', params: { threadId, turnId, callId: id, tool: name, arguments: args } });
});
function prompt(input) {
  for (const part of input ?? []) {
    try {
      const outer = JSON.parse(part.text);
      const envelope = typeof outer.message === 'string' ? JSON.parse(outer.message) : outer;
      const found = envelope.task?.completionContract ?? envelope.completionContract;
      if (found?.revision && Array.isArray(found.criteria)) contract = { revision: found.revision, criterionIds: found.criteria.map(c => c.id) };
      const text = envelope.task?.task?.prompt ?? envelope.task?.prompt;
      if (typeof text === 'string') return text;
    } catch {}
  }
  return (input ?? []).map(part => part.text ?? '').join('\\n');
}
async function turn(input) {
  const text = prompt(input), raw = JSON.stringify(input);
  record({ kind: 'input', threadId, text, tools });
  said('user', raw);
  const clean = /CLEAN=([a-z0-9-]+)/.exec(raw)?.[1], canary = /CANARY=([a-z0-9-]+)/.exec(raw)?.[1];
  // Ask only when the Runner actually offered the read to the provider.
  if (tools.includes('read_previous_session')) {
    for (const args of [{}, { limit: 1 }, { offset: 2 }, { runId: ${JSON.stringify(randomUUID())} }]) {
      record({ kind: 'read', threadId, args, result: await call('read_previous_session', args) });
    }
  }
  const replies = [clean && 'Clean phrase: ' + clean, canary && 'Bridge code: ' + canary].filter(Boolean);
  if (!replies.length) replies.push('Read done.');
  record({ kind: 'finish', threadId, result: await call('paperclip_finish', { schema: 'paperclip.run_result.v1',
    reportedWorkDisposition: 'done', summary: replies.join(' '), evidence: [], verification: [], artifacts: [], attentionRequests: [],
    completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true, remainingWork: [],
      criteria: contract.criterionIds.map(criterionId => ({ criterionId, status: 'satisfied', evidenceRefs: [] })) } }) });
  for (const reply of replies) {
    said('assistant', reply);
    send({ method: 'item/completed', params: { threadId, turnId, item: { id: 'answer-' + (++sequence), type: 'agentMessage', text: reply } } });
  }
  send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'completed' } } });
}
createInterface({ input: process.stdin }).on('line', line => {
  const message = JSON.parse(line);
  if (!message.method && pending.has(message.id)) {
    const resolve = pending.get(message.id); pending.delete(message.id);
    resolve(message.error ? { error: message.error } : message.result);
    return;
  }
  const { id, method, params } = message;
  if (method === 'initialize') send({ id, result: { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'stand-in' } } });
  else if (method === 'thread/start' || method === 'thread/resume') {
    threadId = method === 'thread/resume' && params?.threadId ? params.threadId : randomUUID();
    tools = (params?.dynamicTools ?? []).map(tool => tool.name);
    record({ kind: 'open', method, threadId });
    if (!existsSync(transcripts + '/' + threadId + '.jsonl')) transcript({ type: 'session', id: threadId });
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? 'stand-in', modelProvider: 'stand-in' } });
  } else if (method === 'thread/read') send({ id, result: { thread: { id: threadId, turns: [] } } });
  else if (method === 'turn/start') {
    turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: 'inProgress' } } });
    send({ method: 'turn/started', params: { threadId, turn: { id: turnId, status: 'inProgress' } } });
    // Answer after runnerd has the turn/start response, as a provider does.
    setImmediate(() => turn(params?.input).catch(error => {
      record({ kind: 'error', message: String(error && error.message || error) });
      send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'failed', error: { message: String(error) } } } });
    }));
  } else if (id !== undefined) send({ id, result: {} });
});
`;
}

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

async function files(root: string): Promise<string[]> {
  const out: string[] = [];
  for (const entry of await readdir(root, { withFileTypes: true, recursive: true })) {
    if (entry.isFile()) out.push(join(entry.parentPath, entry.name));
  }
  return out.sort();
}

describeEmbeddedPostgres("a fresh Pi turn reads its previous session through the Runner", () => {
  const fixture = nativeRestartFixture();
  const savedStorage = process.env.PAPERCLIP_STORAGE_LOCAL_DIR;
  let storageRoot = "";
  beforeEach(async () => {
    storageRoot = join(fixture.current.runtimeRoot, `storage-${randomUUID()}`);
    await mkdir(storageRoot, { recursive: true });
    process.env.PAPERCLIP_STORAGE_LOCAL_DIR = storageRoot;
  });
  afterEach(() => {
    if (savedStorage === undefined) delete process.env.PAPERCLIP_STORAGE_LOCAL_DIR;
    else process.env.PAPERCLIP_STORAGE_LOCAL_DIR = savedStorage;
  });

  async function bridge() {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), root = join(runtimeRoot, randomUUID()), proxy = join(root, "pi-proxy");
    await mkdir(join(root, "transcripts"), { recursive: true });
    await writeFile(join(root, "provider.jsonl"), "");
    await writeFile(proxy, standIn(root), { mode: 0o700 });
    const person = async (name: string) => {
      const id = randomUUID();
      await db.insert(authUsers).values({ id, name, email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "member" });
      return id;
    };
    const sally = await person("Sally"), pat = await person("Pat");
    const model = "example/model";
    await db.insert(agents).values({ id: agentId, companyId, name: "Bridge worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model, lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function runner(execution: NativeExecutionInput, handoff?: NativeSessionHandoffLoader) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      // A supplied backend replaces the executor's own runnerd backend, so this wires the run's tool authority
      // into it as createExecutionBackend does: the run's catalog, and every admitted call executed by it.
      const authority = new PaperclipRunnerToolAuthority(db, { apiUrl: fixture.current.apiUrl, companyId,
        issueId: execution.binding.issueId, runId, agentId: execution.binding.agentId,
        normalizedSessionId: execution.session.normalizedSessionId!, workMode: execution.task.workMode });
      if (handoff) await authority.prepareFreshSessionTools(handoff);
      const dynamicTools = authority.definitions();
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, dynamicTools,
        dynamicToolHandler: call => authority.execute(call), codexTransportFactory: recovery => {
        // The same stand-in answers behind the Pi command, or as the Codex command for a Codex turn.
        const pi = execution.provider.kind === "pi_rpc";
        const bundle = createRunnerdCodexTransport({ ...(pi ? { provider: "pi_rpc" as const, piProxyPath: proxy, piRpcModel: model }
          : { provider: "codex" as const }),
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: pi ? fakeCodexAppServer : proxy, codexArgs: [],
          stateDirectory: join(root, execution.session.normalizedSessionId!), lifecyclePolicy: execution.session.lifecyclePolicy,
          resumeDynamicTools: dynamicTools, resumeProviderSession: recovery?.persistedSession, providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: (execution, context) => {
      let backend: ReturnType<typeof runner> | undefined;
      const current = () => backend ??= runner(execution);
      return { descriptor: async () => (await current()).descriptor(),
        openSession: async input => {
          backend = runner(execution, context?.getFreshSessionHandoff);
          return (await backend).openSession(input);
        },
        recoverSession: async (session, options) => (await current()).recoverSession!(session, options) };
    } });
    const runs = (issueId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId))).orderBy(asc(heartbeatRuns.createdAt));
    async function task(title: string) {
      const issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title, status: "in_progress", priority: "medium",
        assigneeAgentId: agentId, responsibleUserId: sally, createdByUserId: sally });
      return issueId;
    }
    /** A person's comment wakes the agent, through the heartbeat's own wake path. */
    async function comment(issueId: string, author: string, body: string) {
      const [row] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: author, body }).returning();
      // The earlier turn finished the task; a new comment reopens it.
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: author, payload: { issueId, commentId: row!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: row!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close();
      const all = await runs(issueId);
      // The run this comment woke; the task's later wakes are not this comment's turn.
      const woken = all.find(run => (run.contextSnapshot as { wakeCommentId?: string } | null)?.wakeCommentId === row!.id);
      expect(woken, JSON.stringify(all.map(run => [run.status, run.contextSnapshot]))).toBeDefined();
      expect(woken!.status, woken!.error ?? "run").toBe("succeeded");
      return woken!;
    }
    async function provider() {
      return (await readFile(join(root, "provider.jsonl"), "utf8")).trim().split("\n").filter(Boolean)
        .map(line => JSON.parse(line) as { run: string | null; kind: string; threadId: string; method?: string; text?: string; tools?: string[]; args?: unknown; result?: unknown });
    }
    /** What the stand-in saw and was told on the provider conversation of this run. */
    async function turnOf(run: typeof heartbeatRuns.$inferSelect) {
      const threadId = (run.runnerProfileJson?.sessionCheckpoint as { providerSessionId?: string } | undefined)?.providerSessionId;
      expect(threadId).toBeTruthy();
      // runnerd starts the provider for each run with that run's ID in its environment.
      const records = (await provider()).filter(entry => entry.run === run.id);
      expect(records.every(entry => entry.threadId === threadId)).toBe(true);
      const inputs = records.filter(entry => entry.kind === "input");
      return { threadId: threadId!, opens: records.filter(entry => entry.kind === "open").map(entry => entry.method),
        input: inputs.at(-1)!.text!, tools: inputs.at(-1)!.tools!, reads: records.filter(entry => entry.kind === "read").slice(-4).map(entry => ({ args: entry.args, result: value(entry.result) })) };
    }
    /** Seal the earlier turn's own transcript, as the remote checkpoint does, with the product's writer. */
    async function seal(run: typeof heartbeatRuns.$inferSelect) {
      const { threadId } = await turnOf(run);
      const backup = join(root, `seal-${run.id}`), dir = join(backup, "runner", "pi-sessions", sha(run.nativeSessionId!));
      await mkdir(dir, { recursive: true });
      await writeFile(join(dir, "session.jsonl"), await readFile(join(root, "transcripts", `${threadId}.jsonl`)));
      await writeFile(join(backup, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1",
        normalizedSessionId: run.nativeSessionId, runnerInstanceId: run.runnerInstanceId, providerKind: "pi_rpc", driverKind: "pi_rpc",
        providerSessionIdentity: { providerSessionId: threadId } }));
      await persistNativeHarnessBackup({ db, storage: getStorageService(), root: backup, scopeDigest: sha(randomUUID()),
        owner: { kind: "offline_migration", companyId, issueId: run.issueId!, runId: run.id, writersStopped: true } });
      const [row] = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, run.id));
      expect(row).toMatchObject({ status: "current" });
      return row!;
    }
    /** Seal a Codex turn as the remote checkpoint does: the production manifest builder, then the product's writer. */
    async function sealCodex(run: typeof heartbeatRuns.$inferSelect) {
      const threadId = (run.runnerProfileJson?.sessionCheckpoint as { providerSessionId?: string } | undefined)?.providerSessionId!;
      expect(threadId).toBeTruthy();
      const backup = join(root, `seal-${run.id}`);
      await mkdir(join(backup, "codex-home", "sessions"), { recursive: true });
      await mkdir(join(backup, "runner"));
      await writeFile(join(backup, "codex-home", "sessions", "rollout.jsonl"), await readFile(join(root, "transcripts", `${threadId}.jsonl`)));
      await writeFile(join(backup, "runner", "runner-state.json"), JSON.stringify({ runId: run.id, lifecycle: "suspended" }));
      const execution = { provider: { kind: "codex" }, binding: { companyId, issueId: run.issueId, runId: run.id, agentId,
        executionWorkspaceId: randomUUID() }, workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: run.nativeSessionId, driverKind: "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } } } as never;
      await writeFile(join(backup, "manifest.json"), JSON.stringify(buildNativeHarnessBackupManifest({ backupRoot: backup, execution,
        runnerInstanceId: run.runnerInstanceId!, providerSessionIdentity: { providerSessionId: threadId }, sourceProviderLeaseId: randomUUID() })));
      await persistNativeHarnessBackup({ db, storage: getStorageService(), root: backup, scopeDigest: sha(randomUUID()),
        owner: { kind: "offline_migration", companyId, issueId: run.issueId!, runId: run.id, writersStopped: true } });
      const [row] = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, run.id));
      expect(row).toMatchObject({ status: "current" });
      return row!;
    }
    // Each case has its own agent: these are all of its reads.
    const reads = () => db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.agentId, agentId), eq(activityLog.action, "previous_session.redacted_viewed")));
    const events = async (runId: string) => JSON.stringify(await db.select().from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq)));
    return { db, heartbeat, companyId, agentId, sally, pat, task, comment, turnOf, seal, sealCodex, reads, events, runs,
      fresh: (issueId: string) => heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }),
      provider: (kind: "codex" | "pi_rpc") => db.update(agents).set({ adapterConfig: { provider: kind, model, lifecycleMode: "per_turn" } })
        .where(eq(agents.id, agentId)) };
  }

  realProcessIt("a fresh turn is told about its sealed previous session and reads only its clean text", async () => {
    const t = await bridge();
    const issueId = await t.task("Inspect the bridge");
    const clean = `east-pier-${randomBytes(4).toString("hex")}`, canary = `orchard-harbor-${randomBytes(4).toString("hex")}`;
    const first = await t.comment(issueId, t.sally, `Note CLEAN=${clean} and CANARY=${canary}.`);
    expect(first.driverKind).toBe("pi_rpc");
    const opening = await t.turnOf(first);
    expect(opening.input).not.toContain("previous session");
    expect(opening.tools).toContain("paperclip_finish");
    expect(opening.tools).not.toContain(tool);
    expect(opening.reads).toHaveLength(0);
    const sealed = await t.seal(first);
    // The value becomes a registered company value after it reached the earlier conversation.
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, first.id, canary);
    const object = (await files(storageRoot)).filter(path => path.endsWith(`${sealed.id}.pchn`));
    expect(object).toHaveLength(1);
    const before = { files: await files(storageRoot), sha: sha(await readFile(object[0]!)) };

    expect((await t.fresh(issueId))?.clearedTaskSessions).toBe(1);
    const next = await t.comment(issueId, t.sally, "Continue the inspection.");
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    const turn = await t.turnOf(next);
    expect(turn.opens).toEqual(["thread/start"]);
    expect(turn.tools).toContain(tool);
    expect(turn.input).toContain(`Read your previous session (runs: ${first.id}) with ${tool} to pick up where you left off.`);
    const [all, one, rest, chosen] = turn.reads;
    // The first input and the message that carried the registered value are withheld, not masked in place.
    expect(all!.result).toEqual({ entries: [{ role: "assistant", text: `Clean phrase: ${clean}` }], nextOffset: null });
    expect(one!.result).toEqual({ entries: [{ role: "assistant", text: `Clean phrase: ${clean}` }], nextOffset: 2 });
    expect(rest!.result).toEqual({ entries: [], nextOffset: null });
    // Selecting a run is refused by the Runner's schema check before the call reaches the server.
    expect(chosen!.result).toMatchObject({ error: { code: "invalid_tool_call", retryable: false } });
    expect(JSON.stringify(chosen)).not.toContain(clean);

    // The trace of the reading run keeps the call and its result, without the registered value.
    const trace = await t.events(next.id);
    expect(trace).toContain(tool);
    expect(trace).toContain(`Clean phrase: ${clean}`);
    expect(trace).not.toContain(canary);
    // One audit row per page served, with no text; the refused call adds none.
    const audit = await t.reads();
    expect(audit).toHaveLength(3);
    for (const row of audit) expect(row).toMatchObject({ actorType: "agent", actorId: t.agentId, runId: next.id, entityId: first.id,
      details: { rawPayloadRevealed: false } });
    expect(JSON.stringify(audit)).not.toContain(clean);
    expect(JSON.stringify(audit)).not.toContain(canary);
    // Storage is read, never written: the same object bytes and no new or staged file.
    expect({ files: await files(storageRoot), sha: sha(await readFile(object[0]!)) }).toEqual(before);
    const [row] = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, sealed.id));
    expect(row!.reference).toEqual(sealed.reference);

    // Another person's comment continues the same conversation; a later fresh turn may not read that mixed history.
    const other = await t.comment(issueId, t.pat, "Here is the second inspection sheet.");
    expect(other).toMatchObject({ responsibleUserId: t.pat, nativeSessionId: next.nativeSessionId });
    const continued = await t.turnOf(other);
    expect(continued.opens).toEqual(["thread/resume"]);
    expect(continued.input).not.toContain(tool);
    expect(continued.tools).toContain("paperclip_finish");
    expect(continued.tools).not.toContain(tool);
    await t.fresh(issueId);
    const fresh = await t.comment(issueId, t.sally, "Continue the inspection again.");
    const mixed = await t.turnOf(fresh);
    // A refused history names only its latest run: the task's last run before this one.
    const latest = (await t.runs(issueId)).filter(run => run.createdAt < fresh.createdAt).at(-1)!;
    expect(latest.nativeSessionId).toBe(next.nativeSessionId);
    expect(mixed.input).toContain("Your previous session exists but cannot be opened because the history belongs to a different person."
      + ` Previous runs: ${latest.id}.`);
    expect(mixed.input).not.toContain(tool);
    expect(mixed.reads[0]!.result).toEqual({ outcome: "failed", code: "not_yours",
      message: "Your previous session exists but cannot be opened because the history belongs to a different person." });
    expect(JSON.stringify(mixed.reads)).not.toContain(clean);
    expect(await t.reads()).toHaveLength(3);
  }, 300_000);

  realProcessIt("says plainly when the previous session has no sealed copy or fails verification", async () => {
    const t = await bridge();
    const missing = await t.task("Inspect the east span");
    const unsealed = await t.comment(missing, t.sally, `Note CLEAN=east-span-${randomBytes(4).toString("hex")}.`);
    await t.fresh(missing);
    const told = await t.turnOf(await t.comment(missing, t.sally, "Continue the inspection."));
    expect(told.input).toContain(`Your previous session exists but cannot be opened because there is no sealed backup. Previous runs: ${unsealed.id}.`);
    expect(told.input).not.toContain(tool);
    expect(told.reads[0]!.result).toEqual({ outcome: "failed", code: "no_backup",
      message: "Your previous session exists but cannot be opened because there is no sealed backup." });

    const damaged = await t.task("Inspect the west span");
    const earlier = await t.comment(damaged, t.sally, `Note CLEAN=west-span-${randomBytes(4).toString("hex")}.`);
    const sealed = await t.seal(earlier);
    const [object] = (await files(storageRoot)).filter(path => path.endsWith(`${sealed.id}.pchn`));
    const bytes = await readFile(object!);
    const middle = bytes.length >> 1;
    bytes[middle] = bytes[middle]! ^ 0x01;
    await writeFile(object!, bytes);
    await t.fresh(damaged);
    const read = await t.turnOf(await t.comment(damaged, t.sally, "Continue the inspection."));
    // The handoff reads metadata only; the read verifies the object and returns no text.
    expect(read.input).toContain(`Read your previous session (runs: ${earlier.id}) with ${tool}`);
    expect(read.reads[0]!.result).toEqual({ outcome: "failed", code: "verify_failed",
      message: "Your previous session exists but cannot be opened because the backup failed verification." });
    expect(JSON.stringify(read.reads)).not.toContain("west-span-");
    expect(await t.reads()).toHaveLength(0);
  }, 300_000);

  realProcessIt("tells a Pi turn that a Codex conversation's format is not supported, without the reader or a failed check", async () => {
    const t = await bridge();
    await t.provider("codex");
    const issueId = await t.task("Inspect the north span");
    const codex = await t.comment(issueId, t.sally, `Note CLEAN=north-span-${randomBytes(4).toString("hex")}.`);
    expect(codex.driverKind).toBe("codex_app_server");
    const sealed = await t.sealCodex(codex);
    const [object] = (await files(storageRoot)).filter(path => path.endsWith(`${sealed.id}.pchn`));
    const before = sha(await readFile(object!));
    await t.provider("pi_rpc");
    await t.fresh(issueId);
    const pi = await t.comment(issueId, t.sally, "Continue the inspection.");
    expect(pi).toMatchObject({ driverKind: "pi_rpc" });
    expect(pi.nativeSessionId).not.toBe(codex.nativeSessionId);
    const told = await t.turnOf(pi);
    expect(told.input).toContain(`Your previous session exists but cannot be opened because its saved format is not supported. Previous runs: ${codex.id}.`);
    expect(told.input).not.toContain(tool);
    expect(told.input).not.toMatch(/verification/i);
    expect(told.reads[0]!.result).toEqual({ outcome: "failed", code: "unsupported_format",
      message: "Your previous session exists but cannot be opened because its saved format is not supported." });
    expect(await t.reads()).toHaveLength(0);
    expect(sha(await readFile(object!))).toBe(before);
  }, 300_000);
});
