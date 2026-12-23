import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { syncAgentAdapterEnvBindings } from "../../services/agent-secret-bindings.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { secretService } from "../../services/secrets.js";
import { fakeCodexAppServer, type nativeRestartFixture } from "./native-restart.js";

const object = (value: unknown) => (value ?? {}) as Record<string, any>;

/**
 * A task with a history: a person's and the agent's messages, an answered card, and earlier runs with completed actions.
 * Real heartbeat, queue admission, runnerd, PRP and run completion on a real database. The provider command is a proxy
 * around the fake app server that writes down the text of every turn the Runner starts.
 */
export async function longTaskConversation(fixture: ReturnType<typeof nativeRestartFixture>, options: {
  history: number; bytes: number; runs: number; actionsPerRun: number;
  /** The value of the agent's own secret, which only its environment resolves for a run. */
  agentSecret?: string }) {
  const { companyId, runtimeRoot, temporary } = fixture.current;
  const db = createDb(temporary.connectionString);
  const agentId = randomUUID(), issueId = randomUUID(), person = randomUUID();
  const root = join(runtimeRoot, issueId), proxy = join(root, "provider-proxy"), report = join(root, "reply.json");
  const turnLog = join(root, "turns"), failTurns = join(root, "fail-turns"), count = join(root, "threads");
  await mkdir(root);
  await writeFile(turnLog, "");
  await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, existsSync, readFileSync, writeFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
// The fake app server gives every new thread the same id. A real provider does not: number them.
const threads = () => existsSync(${JSON.stringify(count)}) ? Number(readFileSync(${JSON.stringify(count)}, 'utf8')) : 0;
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line.split('codex-thread-1').join('kept-thread-'+threads()));
  if (frame.method === 'turn/completed' && existsSync(${JSON.stringify(failTurns)})) frame.params.turn.status = 'failed';
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {method, params} = JSON.parse(line);
  if (method === 'thread/start') writeFileSync(${JSON.stringify(count)}, String(threads() + 1));
  if (method === 'turn/start') appendFileSync(${JSON.stringify(turnLog)}, JSON.stringify({ thread: params.threadId,
    text: (params.input ?? []).map(item => item.text ?? '').join('\\n') })+'\\n');
  child.stdin.write(line.replace(/kept-thread-\\d+/g, 'codex-thread-1')+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
  await db.insert(authUsers).values({ id: person, name: "Avery", email: `avery-${person.slice(0, 8)}@example.test`, emailVerified: true,
    createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companyMemberships).values({ companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
  await db.update(companies).set({ defaultResponsibleUserId: person }).where(eq(companies.id, companyId));
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
  if (options.agentSecret) {
    const secretsSvc = secretService(db), secret = await secretsSvc.create(companyId, { name: `Token ${agentId}`, provider: "local_encrypted", value: options.agentSecret });
    const adapterConfig = { provider: "codex", model: "test-model", lifecycleMode: "per_turn", env: { LEDGER_TOKEN: { type: "secret_ref", secretId: secret.id } } };
    await db.update(agents).set({ adapterConfig }).where(eq(agents.id, agentId));
    await syncAgentAdapterEnvBindings({ secretsSvc, companyId, agentId, adapterConfig });
  }
  await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
    assigneeAgentId: agentId, responsibleUserId: person, createdByUserId: person });
  const start = Date.now() - (options.history + 24 * 60) * 60_000, old: string[] = [], earlierRuns: string[] = [];
  for (let from = 0; from < options.history; from += 200) {
    old.push(...(await db.insert(issueComments).values(Array.from({ length: Math.min(200, options.history - from) }, (_, offset) => {
      const index = from + offset, at = new Date(start + index * 60_000);
      return { companyId, issueId, body: `Entry ${index}: ${"ledger line ".repeat(Math.ceil(options.bytes / 12)).slice(0, options.bytes)}`,
        createdAt: at, updatedAt: at, ...(index % 2 ? { authorType: "agent" as const, authorAgentId: agentId }
          : { authorType: "user" as const, authorUserId: person }) };
    })).returning({ id: issueComments.id })).map(row => row.id));
  }
  for (let from = 0; from < options.runs; from += 100) {
    earlierRuns.push(...(await db.insert(heartbeatRuns).values(Array.from({ length: Math.min(100, options.runs - from) }, (_, offset) => {
      const index = from + offset, at = new Date(start + index * 60_000);
      return { companyId, agentId, issueId, status: "succeeded", invocationSource: "on_demand" as const, createdAt: at, startedAt: at, finishedAt: at,
        contextSnapshot: { issueId, taskId: issueId }, resultJson: { apiToolReceipts: Object.fromEntries(
          Array.from({ length: options.actionsPerRun }, (_action, n) => [`receipt-${index}-${n}`, { state: "completed", operationId: "GET /api/issues/{id}",
            result: { operationId: "GET /api/issues/{id}", ok: true, status: 200, data: { id: randomUUID(), title: `Record ${index}.${n}`,
              rows: Array.from({ length: 10 }, () => ({ id: randomUUID(), status: "todo", text: "saved row text ".repeat(9) })) } } }])) } };
    })).returning({ id: heartbeatRuns.id })).map(row => row.id));
  }
  const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "answered",
    continuationPolicy: "none", createdByAgentId: agentId, resolvedByUserId: person, createdAt: new Date(start), resolvedAt: new Date(start + 60_000),
    payload: { version: 1, questions: [{ id: "which", prompt: "Which?", selectionMode: "single", required: true, allowOther: true,
      options: [{ id: "first", label: "The first" }] }] },
    result: { version: 1, answers: [{ questionId: "which", optionIds: [], otherText: "The blue ledger" }] } }).returning();
  const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
  const stateDirectories = new Map<string, string>();
  const hooks: { beforeSelection?: (runId: string) => Promise<void> } = {};
  async function driver(execution: NativeExecutionInput, replacement = false) {
    const { runId } = execution.binding, sessionId = execution.session.normalizedSessionId!;
    if (replacement) stateDirectories.set(sessionId, join(root, `replacement-${runId}`));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const contract = execution.completionContract.contract;
    await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "March checked.",
      completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
        criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
      const bundle = createRunnerdCodexTransport({ codexCommand: proxy, runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
        stateDirectory: stateDirectories.get(sessionId) ?? join(root, sessionId),
        lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
        providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
        prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
          normalizedSessionId: sessionId, turnId: `turn-${runId}`, itemId: `item-${runId}` },
        controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
      transports.push(bundle);
      return bundle.transport;
    } });
  }
  /** One server's heartbeat on the shared database. */
  const controller = () => heartbeatService(db, {
    beforeNativeRuntimeSelection: async runId => hooks.beforeSelection?.(runId),
    nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      backend.catch(() => undefined);
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, recovery) => (await backend).recoverSession!(session, recovery),
        openReplacementSession: async input => (await driver(execution, true)).openSession(input) };
    } });
  const state = { heartbeat: controller() };
  const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
    .orderBy(asc(heartbeatRuns.createdAt));
  /** Every turn the provider received, with its messages when it was a short one. */
  async function turns() {
    return (await readFile(turnLog, "utf8")).split("\n").filter(Boolean).map(line => {
      const { thread, text } = JSON.parse(line) as { thread: string; text: string };
      const envelope = text.startsWith("{") ? object(JSON.parse(text.split("\n")[0]!)) : {};
      const compact = envelope.schema === "paperclip.native-continuation.v1";
      return { thread, text, compact, messages: compact ? object(JSON.parse(String(envelope.events).split("\n")[0]!)).messages as Array<{ id: string; body: string }> : [] };
    });
  }
  async function drain() {
    // A run that failed can queue the one that continues it: go on until none is left.
    do {
      await state.heartbeat.resumeQueuedRuns();
      await state.heartbeat.drainActiveRunExecutions();
    } while ((await runs()).some(run => run.status === "queued"));
    for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
    // The agent closes the task with each result; the next message is still about the same open task.
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
  }
  const say = async (body: string) => (await db.insert(issueComments).values({ companyId, issueId, body, authorType: "user", authorUserId: person }).returning())[0]!;
  const wake = (commentId: string, context: Record<string, unknown> = {}) => state.heartbeat.wakeup(agentId, { source: "automation",
    triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
    payload: { issueId, commentId, mutation: "comment" }, contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId,
      source: "issue.comment", wakeReason: "issue_commented", ...context } });
  /** A wake that no message caused. It takes the messages that came before it. */
  const continueTask = () => state.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
    requestedByActorType: "system", payload: { issueId },
    contextSnapshot: { issueId, taskId: issueId, source: "issue.continuation", wakeReason: "issue_continuation_needed" } });
  /** A person's message wakes the agent. Returns it, its run and the turn the provider received. */
  async function send(body: string, context: Record<string, unknown> = {}) {
    const before = (await turns()).length, comment = await say(body);
    await wake(comment.id, context);
    await drain();
    const run = (await runs()).at(-1)!, after = await turns();
    expect(run.status, run.error ?? "the run").toBe("succeeded");
    expect(after).toHaveLength(before + 1);
    return { comment, run, turn: after.at(-1)! };
  }
  return { db, root, companyId, agentId, issueId, person, card: card!, old, earlierRuns, hooks, runs, turns, drain, say, wake, continueTask, send,
    /** Another server takes the task's next run. */
    changeController: () => { state.heartbeat = controller(); },
    get heartbeat() { return state.heartbeat; },
    failTurns: (on: boolean) => on ? writeFile(failTurns, "") : rm(failTurns) };
}
