import { createHash, randomUUID } from "node:crypto";
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync } from "node:fs";
import { appendFile, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, desc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { activityLog, agentApiKeys, agentWakeupRequests, agents, approvals, authUsers, channels, companies, companyMemberships, completionContracts, controllerInstances, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns,
  instanceSettings, instanceUserRoles, issueApprovals, issueComments, issueQuestionResponseDeliveries, issueThreadInteractions, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunnerCheckpoints, principalPermissionGrants, statusDecisions, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, processAlive, realProcessIt,
  waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { headlessChannelsSchemasRoutes } from "../../routes/headless-channels-schemas.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { instanceSettingsRoutes } from "../../routes/instance-settings.js";
import { NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS, newStandardAgentGrantScope } from "../../lib/agent-permissions.js";
import { ANSWER_COMES_NEXT } from "../answers-not-brought.fork.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { crashedTurn } from "./last-saved-turn.fork.js";
import { heartbeatService } from "../heartbeat.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { withPluginInteractionOrigin } from "../plugin-interaction-context.js";
import { createReassignmentStop } from "../heartbeat/runtime-execution.js";
import { createPluginEventBus } from "../plugin-event-bus.js";
import { buildHostServices } from "../plugin-host-services.js";
import { persistHeartbeatRunProcessMetadata } from "../heartbeat/run-lifecycle.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { confirmedStop, detachNativeSessionsForRestart, holdsWatchedNativeSession, restoreRemoteSuspendedRunnerCheckpoint, scopedRunnerdStateRoot, verifyStoppedNativeSessionForAutomaticReplacement } from "./native-session-executor.js";
import { loadNativeRunnerCheckpoint, nativeRunnerCheckpointPersistence, nativeRunnerCheckpointRegistration } from "./native-runner-checkpoint.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { reconcileSafeNativeReplacements } from "./native-safe-replacement.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { deliverExecutionStatuses } from "../execution-status-delivery.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { settleStalledHold } from "../stalled-turn.fork.js";
import { requestInterruptedNativeTurnRetry } from "../heartbeat/restart-interrupted-turn.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";

/** What an agent could do to a held task instead of its person. */
const OPENINGS = ["gives it to itself", "gives it to a person", "uses its reassign tool", "assigns it by the short route", "hands it off as to do", "reopens it",
  "hands on its own", "lets go of its own", "gives it to itself with a label", "sets it to do with a label", "uses a plugin's tool"] as const;

// Fork suite. A turn that makes no progress is interrupted by the platform's own watchdog, and its task keeps its
// conversation. Real heartbeat, queue admission, watchdog worker, runnerd, PRP and run completion; the provider command
// is a proxy around the fake app server that records each thread the Runner opens or resumes, and can hold a turn open.
// Event times are moved in the database: no test waits for a limit to pass.
describeEmbeddedPostgres("a stalled turn keeps its conversation (fork)", () => {
  const fixture = nativeRestartFixture();
  // A test that fails leaves its turn open: every task's runs end with the test, before its database clients close.
  const tasks: Array<{ close(): Promise<void> }> = [];
  const scenario = (name: string, body: () => Promise<void>, timeoutMs = 120_000) => realProcessIt(name, async () => {
    try { await body(); } finally { for (const open of tasks.splice(0)) await open.close(); }
  }, timeoutMs);

  async function task(options: { provider?: "pi_rpc" | "codex"; lifecycle?: "per_turn" | "warm"; firstRun?: false; switchedOn?: false } = {}) {
    const provider = options.provider ?? "pi_rpc", lifecycle = options.lifecycle ?? "per_turn";
    const { runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString), companyId = randomUUID();
    // Its own company: the workers of a later test then find nothing of this one to go on with.
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: `S${companyId.slice(0, 7).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    const agentId = randomUUID(), issueId = randomUUID(), avery = randomUUID(), blake = randomUUID(), operator = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "provider-proxy"), report = join(root, "reply.json");
    const calls = join(root, "calls"), hold_ = join(root, "hold"), held = join(root, "held"), say_ = join(root, "say"),
      returned = join(root, "returned"), falls = join(root, "falls"), state = join(root, "provider.json");
    await mkdir(root);
    await writeFile(calls, "");
    execFileSync("mkfifo", [say_]);
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, createReadStream, existsSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
// A provider started while the file 'hold' exists keeps its turn open until the Runner interrupts it. The file holds the
// fake's further options, and 'held' says that the turn is open.
const holdArgs = existsSync(${JSON.stringify(hold_)}) ? ['--hold-turn', ...JSON.parse(readFileSync(${JSON.stringify(hold_)}, 'utf8'))] : [];
if (holdArgs.length) rmSync(${JSON.stringify(hold_)});
// A provider process that was ended took its open turn with it, as Pi's does; its conversation is on disk.
const saved = existsSync(${JSON.stringify(state)}) ? JSON.parse(readFileSync(${JSON.stringify(state)}, 'utf8')) : null;
if (saved?.activeTurnId) writeFileSync(${JSON.stringify(state)}, JSON.stringify({ ...saved, activeTurnId: null }));
// Two more ways in which an interrupted turn can end: reported as interrupted, or with no last reply.
const asInterrupted = holdArgs.includes('--as-interrupted'), noReply = holdArgs.includes('--no-reply'), lateItem = holdArgs.includes('--late-item'),
  failsTurn = holdArgs.includes('--fail-turn-on-interrupt'), afterWords = holdArgs.includes('--after-words');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(state)},
  '--durable-turn-ids', ...(holdArgs.length ? holdArgs.filter(arg => !['--as-interrupted', '--no-reply', '--late-item', '--fail-turn-on-interrupt', '--after-words'].includes(arg)) : ['--terminal-result-file', ${JSON.stringify(report)}])],
  { stdio: ['pipe', 'pipe', 'inherit'] });
const pi = ${JSON.stringify(provider === "pi_rpc")};
const requests = new Map();
let threadId, turnId, interrupted = false;
// The person's queued messages that Pi's driver hands back when its turn is interrupted.
const handBack = () => {
  if (!existsSync(${JSON.stringify(returned)})) return;
  const ids = JSON.parse(readFileSync(${JSON.stringify(returned)}, 'utf8'));
  rmSync(${JSON.stringify(returned)});
  send({ method: 'warning', params: { threadId, turnId, code: 'pi_stop_returned_input', message: 'Returned input', returned: ids.map(commentId => ({ commentId })) } });
};
const send = frame => process.stdout.write(JSON.stringify(frame)+'\\n');
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line);
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
    const {method, params} = request;
    if (method === 'thread/start' || method === 'thread/resume') threadId = frame.result.thread.id;
    if (method === 'turn/start') {
      turnId = frame.result.turn.id;
      if (holdArgs.length) writeFileSync(${JSON.stringify(held)}, turnId);
    }
    if (pi && method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (pi && (method === 'thread/start' || method === 'thread/resume')) {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: params.cwd }, model: params.model };
    }
    if (pi && method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  // Pi's driver reports an interrupted turn as completed, with a final reply of its own: one word, or what the agent had written and that word.
  if (pi && interrupted && frame.method === 'item/completed' && frame.params.item.type === 'agentMessage') Object.assign(frame.params.item, { phase: 'final_answer' },
    afterWords ? { id: 'words', text: 'March adds up.\\n\\nStopped.' } : { id: turnId + ':stopped', text: 'Stopped.' });
  if (pi && interrupted && noReply && frame.method === 'item/completed') return;
  if (pi && interrupted && !asInterrupted && frame.method === 'turn/completed') frame.params.turn.status = 'completed';
  send(frame);
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  // While the file 'falls' exists, the provider crashes as it opens the saved conversation.
  if (method === 'thread/resume' && existsSync(${JSON.stringify(falls)})) { child.kill('SIGKILL'); process.exit(1); }
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'turn/interrupt') {
    // The second interrupt is the cancellation's: from there the provider goes on reporting until it is ended.
    if (interrupted && lateItem) setInterval(() => (appendFileSync(${JSON.stringify(calls)}, 'reported:\\n'), send)({ method: 'item/updated', params: { threadId, turnId, item: { id: 'late', type: 'commandExecution', command: 'wait-for-build', status: 'inProgress' } } }), 5);
    interrupted = true;
    handBack();
    // Pi hangs and only its driver lives: the driver gives up on the interrupt and fails the turn.
    if (failsTurn) {
      const message = 'Pi clear_queue deadline exceeded';
      send({ id, error: { code: -32000, message } });
      send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'failed', error: { message } } } });
      return;
    }
  }
  if (['thread/start', 'thread/resume', 'turn/start', 'turn/interrupt'].includes(method))
    appendFileSync(${JSON.stringify(calls)}, method + ':' + (method.startsWith('turn/') ? (params.turnId ?? '') : (params.threadId ?? '-')) + '\\n');
  child.stdin.write(line+'\\n');
});
// What the test has the provider report in its open turn: one notification for each line.
const said = createReadStream(${JSON.stringify(say_)}, { flags: 'r+' });
if (holdArgs.length) createInterface({input:said}).on('line', line => {
  const {method, params} = JSON.parse(line);
  send({ method, params: { threadId, turnId, ...params } });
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
    // Who runs the server turns the switch, and has nothing to do with the company.
    await db.insert(authUsers).values({ id: operator, name: "Operator", email: `operator-${operator.slice(0, 8)}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(instanceUserRoles).values({ userId: operator, role: "instance_admin" });
    await db.update(companies).set({ defaultResponsibleUserId: avery }).where(eq(companies.id, companyId));
    const model = provider === "pi_rpc" ? "example/model" : "test-model";
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider, model, lifecycleMode: lifecycle }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: avery, createdByUserId: avery });
    /** The rows of this test's own company. */
    const ofRun = (runId: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
    const ofRunEvents = (runId: string) => and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId));
    const ofCoordinator = (runId: string) => and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
    const ofTask = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const stateDirectories = new Map<string, string>();
    const adopted = new Map<string, { pid: number; processGroupId: number | null; startedAt: string; isAlive: () => boolean }>();
    const sessions: Array<{ close(input: { reason: string }): Promise<void> }> = [];
    /** A controller of a remote Runner keeps the Runner's commands in the database alone, and the next one starts from there. */
    async function restoreCommands(execution: NativeExecutionInput) {
      const [saved] = await db.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).innerJoin(heartbeatRuns,
        eq(heartbeatRuns.id, nativeRunnerCheckpoints.runId)).where(and(eq(nativeRunnerCheckpoints.companyId, companyId),
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, execution.session.normalizedSessionId!)))
        .orderBy(desc(heartbeatRuns.createdAt)).limit(1);
      if (saved) (await loadNativeRunnerCheckpoint(db, { ...execution.binding, runId: saved.runId }))!.restoreSessionDirectory(scopedRunnerdStateRoot(execution));
    }
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding, adopts = adopted.get(runId), stateDirectory = scopedRunnerdStateRoot(execution);
      stateDirectories.set(runId, stateDirectory);
      await restoreCommands(execution);
      const [run] = await db.select().from(heartbeatRuns).where(ofRun(runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({
          ...(provider === "pi_rpc" ? { provider: "pi_rpc" as const, piProxyPath: proxy, piRpcModel: model, codexCommand: fakeCodexAppServer }
            : { codexCommand: proxy }),
          runnerBinary: defaultCapabilityRunnerdBinary(), // The product records the Runner's process on its run when it spawns it.
          onSpawn: meta => persistHeartbeatRunProcessMetadata(db, runId, { ...meta, targetKind: "local" }).then(() => undefined),
          codexArgs: [],
          stateDirectory,
          // After a restart the run's Runner still lives: the next server takes it over.
          ...(adopts ? { adoptExistingRunner: adopts, runnerProcessLauncher: () => { throw new Error("an adopted Runner is not started again"); } } : {}),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          // It saves each command there before the Runner may act on it, under this run's own lease.
          controlPlaneRegistration: async (authority, identity) => {
            await nativeRunnerCheckpointRegistration({ binding: execution.binding, ...nativeRunnerCheckpointPersistence(db,
              (await currentNativeControllerIdentity()).bootId, runId, detachNativeSessionsForRestart) })(authority, identity);
            return registerRunnerPrpAuthority({ companyId, runId, authority });
          },
        });
        transports.push(bundle);
        // These Runners live on this server's own disk, where the next run looks for the commands as soon as it starts, maybe before its own
        // driver has put them back: they are there again with the close.
        const { transport } = bundle, close = transport.close.bind(transport);
        transport.close = async (...input) => { try { await close(...input); } finally { await restoreCommands(execution); } };
        return transport;
      } });
    }
    /** A server process's own service. Another one on the same database stands for a server that started later. */
    const startServer = () => heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return {
        descriptor: async () => (await backend).descriptor(),
        openSession: async input => { const session = await (await backend).openSession(input); sessions.push(session); return session; },
        recoverSession: async (session, options) => { const recovered = await (await backend).recoverSession!(session, options); if (recovered.session) sessions.push(recovered.session); return recovered; },
      };
    } });
    const heartbeat = startServer();
    // The board's own routes, as the signed-in person who sends the request.
    const app = express();
    app.use(express.json());
    // Only the browser's session is made up. Who that person is, what an agent's key allows and what each may do, the product finds out itself.
    app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: async req => {
      const id = req.header("x-person");
      return id ? { session: { id: `session-${id}`, userId: id }, user: { id, name: "Person", email: `${id}@example.test` } } : null;
    } }));
    app.use("/api", headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated", heartbeat })); // First, as in the product (app.ts): it answers the short form of the issue routes.
    app.use("/api", agentRoutes(db));
    app.use("/api", instanceSettingsRoutes(db));
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated", heartbeat }));
    app.use(errorHandler);
    const stop = (runId: string, userId: string) => request(app).post(`/api/heartbeat-runs/${runId}/cancel`).set("x-person", userId).send({})
      .then(response => response);
    const move = (userId: string, status: string) => request(app).patch(`/api/issues/${issueId}`).set("x-person", userId).send({ status })
      .then(response => response);
    const setting = (patch: Record<string, boolean>) => request(app).patch("/api/instance/settings/experimental").set("x-person", operator).send(patch)
      .then(response => response);
    // The stop is off by default. The settings are the server's, and one test may not leave them to the next.
    expect((await setting({ enableStalledRunStop: options.switchedOn !== false })).status).toBe(200);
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
    /** What a server that only serves pages does: another process runs the agents, so nothing it saves starts a run here.
     * A route still works after its answer, and its own service has no fake provider: the role ends when all is quiet. */
    async function onPage<T>(work: () => Promise<T>): Promise<T> {
      const role = { PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "api" };
      const before = Object.fromEntries(Object.keys(role).map(key => [key, process.env[key]]));
      Object.assign(process.env, role);
      closeProcessRunAdmission(); // As such a server does when it starts (index.ts).
      try {
        const result = await work();
        // One transaction, so one connection: a pool would write this query over the last one of each of the others.
        await db.transaction(tx => waitForCondition("the page's server has nothing left to do", async () => {
          await tx.execute(sql`select pg_stat_clear_snapshot()`);
          return (await tx.execute(sql`select 1 from pg_stat_activity where datname = current_database() and backend_type = 'client backend'
            and pid <> pg_backend_pid() and (state <> 'idle' or state_change > clock_timestamp() - interval '500 milliseconds')`)).length === 0;
        }, 20_000));
        return result;
      } finally {
        resetProcessRunAdmissionForTests();
        for (const [key, value] of Object.entries(before)) if (value === undefined) delete process.env[key]; else process.env[key] = value;
      }
    }
    /** The same message through the comment route itself, on such a server. The route saves the message, moves the task and
     * admits its run; it starts none. */
    const commentOnPage = (userId: string, body: string) => onPage(async () => {
      const response = await request(app).post(`/api/issues/${issueId}/comments`).set("x-person", userId).send({ body });
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      await waitForCondition("the message's wake is saved", async () => (await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}::text like ${`%${response.body.id}%`}`))).length > 0, 20_000);
      return response.body as { id: string };
    });
    async function colleague() {
      const id = randomUUID();
      await db.insert(agents).values({ id, companyId, name: "Colleague", role: "engineer", status: "active", adapterType: "process",
        adapterConfig: {}, runtimeConfig: {}, permissions: {} });
      // The rights that every ordinary hire has (agent-hiring.ts). They include the work of other agents.
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "agent", status: "active", membershipRole: "member" });
      await db.insert(principalPermissionGrants).values(NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS.map(permissionKey =>
        ({ companyId, principalType: "agent" as const, principalId: id, permissionKey, scope: newStandardAgentGrantScope(permissionKey, id) })));
      return id;
    }
    /** An agent's own key, and the run it works in. */
    const signedIn = async (id: string, runId: string) => {
      const key = `pcp_${randomUUID()}`;
      await db.insert(agentApiKeys).values({ agentId: id, companyId, name: "test", keyHash: createHash("sha256").update(key).digest("hex"), responsibleUserId: avery });
      return { authorization: `Bearer ${key}`, "x-paperclip-run-id": runId };
    };
    /** What an agent asks the server for itself: a comment that is to start the work again, a new status, or, as the task's own agent, its checkout. */
    const asAgent = (ask: "resume" | "status" | "checkout", expectedStatuses = ["blocked"]) => onPage(async () => {
      const id = ask === "checkout" ? agentId : await colleague(), url = `/api/issues/${issueId}`;
      const [own] = await db.insert(heartbeatRuns).values({ companyId, agentId: id, status: "running", startedAt: new Date() }).returning();
      const sent = ask === "resume" ? request(app).post(`${url}/comments`).send({ body: "Please go on.", resume: true })
        : ask === "status" ? request(app).patch(url).send({ status: "todo" })
        : request(app).post(`${url}/checkout`).send({ agentId: id, expectedStatuses });
      const response = await sent.set(await signedIn(id, own!.id));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, own!.id)));
      return response;
    });
    /** Every way in which an agent with ordinary rights could open a held task without a person: the answer that it gets. */
    const openHold = (way: typeof OPENINGS[number]) => onPage(async (): Promise<{ status: number; error: string }> => {
      const other = await colleague(), own = way.includes("its own"), id = own ? agentId : other, url = `/api/issues/${issueId}`;
      const [mine] = await db.insert(issues).values({ companyId, title: "Its own work", status: "in_progress", assigneeAgentId: id, responsibleUserId: avery }).returning();
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: id, status: "running", startedAt: new Date(), runtimeMode: "native", nativeIssueId: mine!.id,
        issueId: mine!.id, responsibleUserId: avery, contextSnapshot: { issueId: mine!.id } }).returning();
      await db.update(issues).set({ executionRunId: run!.id }).where(and(eq(issues.companyId, companyId), eq(issues.id, mine!.id)));
      try {
        if (way === "uses its reassign tool") {
          const { statusVersion } = await issue();
          return await new PaperclipRunnerToolAuthority(db, { companyId, agentId: id, issueId: mine!.id, runId: run!.id, enqueueWakeup: heartbeat.wakeup, stopTaskForReassignment: createReassignmentStop(db, { getRun: heartbeat.getRun, cancelRunInternal: heartbeat.cancelRun } as never) } as never)
            .execute({ tool: "reassign_task", callId: "handover", arguments: { taskId: issueId, assigneeActorId: other, expectedAssigneeActorId: agentId, expectedStatusVersion: statusVersion,
              reason: "I take it on.", idempotencyKey: "handover" } } as never)
            .then(() => ({ status: 200, error: "" }), (error: { status?: number; message: string }) => ({ status: error.status ?? 500, error: error.message }));
        }
        if (way === "uses a plugin's tool") return await withPluginInteractionOrigin({ companyId, agentId: id, runId: run!.id },
          () => plugin().issues.update({ companyId, issueId, patch: { assigneeAgentId: other } }))
          .then(() => ({ status: 200, error: "" }), (error: { status?: number; message: string }) => ({ status: error.status ?? 500, error: error.message }));
        const sent = way === "gives it to a person" ? request(app).patch(url).send({ assigneeAgentId: null, assigneeUserId: blake })
          : way === "assigns it by the short route" ? request(app).post(`${url}/assign`).send({ assigneeAgentId: other })
          : way === "hands it off as to do" ? request(app).post(`${url}/handoff`).send({ assignee: other })
          : way === "reopens it" ? request(app).post(`${url}/reopen`).send({})
          : way === "gives it to itself with a label" ? request(app).patch(url).send({ assigneeAgentId: other, labels: { area: "north" } })
          : way === "sets it to do with a label" ? request(app).patch(url).send({ status: "todo", labels: { area: "north" } })
          : way === "lets go of its own" ? request(app).post(`${url}/release`).send({})
          : request(app).patch(url).send({ assigneeAgentId: other });
        const response = await sent.set(await signedIn(id, run!.id));
        return { status: response.status, error: String(response.body?.error ?? "") };
      } finally {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run!.id)));
        await db.update(issues).set({ status: "done", executionRunId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, mine!.id)));
      }
    });
    /** What a plugin's worker may ask of this server. */
    const plugin = () => buildHostServices(db, "test-plugin", "test-plugin", createPluginEventBus());
    /** Another agent that can work on the task. */
    async function builder() {
      const id = randomUUID();
      await db.insert(agents).values({ id, companyId, name: "Builder", role: "engineer", status: "active", adapterType: "paperclip_runner",
        adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
      return id;
    }
    /** Another agent's comment on the task, with the wake that the comment route gives the assignee. */
    async function agentComment(body: string) {
      const authorId = await colleague();
      const [written] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: authorId, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
        requestedByActorId: authorId, payload: { issueId, commentId: written!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: written!.id, wakeCommentId: written!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return written!;
    }
    /** A system wake carrying a channel comment. Direct user wakes are separated by person at admission;
     * seed an already mixed batch here to exercise the independent receiver check. */
    async function channelComment(body: string, userId: string | null) {
      const [written] = await db.insert(issueComments).values({ companyId, issueId, body,
        authorType: userId ? "user" : "system", authorUserId: userId }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "system", payload: { issueId, commentId: written!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: written!.id, wakeCommentId: written!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return written!;
    }
    /** The "New session" line the thread shows for a run that started a new conversation. */
    const newSessionLine = async (runId: string) => (await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), sql`${issueComments.presentation}->>'kind' = 'system_notice'`,
      sql`${issueComments.conversationSessionGeneration} is not null`, sql`${issueComments.metadata}->>'sourceRunId' = ${runId}`))).length > 0;
    const providerWork = async (runId: string) => (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(ofRunEvents(runId))).map(event => event.type).filter(type => /^(harness|session|turn|item|provider)\./.test(type));
    let first: typeof heartbeatRuns.$inferSelect | undefined;
    if (options.firstRun !== false) {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      [first] = await drain();
      expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
      expect(first!.sessionIdAfter).toBeTruthy();
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(ofTask);
    }
    const read = async (runId: string) => (await db.select().from(heartbeatRuns).where(ofRun(runId)))[0]!;
    const eventsOf = (runId: string) => db.select().from(heartbeatRunEvents).where(ofRunEvents(runId)).orderBy(asc(heartbeatRunEvents.seq));
    const issue = async () => (await db.select().from(issues).where(ofTask))[0]!;
    const known = new Set<string>(first ? [first.id] : []);
    const working: Promise<unknown>[] = [];
    /** The next provider process holds its turn open. `options` are the fake's own. */
    const hold = async (options: string[] = []) => { await rm(held, { force: true }); await writeFile(hold_, JSON.stringify(options)); };
    /** The newest run, once its held turn is open. A server looks at its queue again and again, and so does this: a run that
     * was refused because the one before it still cleans up starts at a later look. */
    async function opened(description: string) {
      let runId = "", lookedAt = Date.now();
      await waitForCondition(description, async () => {
        const run = (await runs()).filter(candidate => !known.has(candidate.id)).at(-1);
        runId = run?.id ?? "";
        if (run?.status === "queued" && Date.now() - lookedAt > 3_000) {
          lookedAt = Date.now();
          working.push(heartbeat.resumeQueuedRuns().then(drain));
        }
        return Boolean(run) && existsSync(held) && (await providerWork(run!.id)).includes("turn.accepted");
      }, 30_000);
      known.add(runId);
      return runId;
    }
    /** A person's message starts a run whose turn stays open. */
    async function openTurn(userId = avery, body = "Check April too.", options: string[] = []) {
      await hold(options);
      working.push(comment(userId, body).then(drain));
      return opened("the run's turn is open");
    }
    /** The turn has been quiet for this much longer: every time the run recorded moves back. */
    async function quiet(runId: string, minutes: number) {
      const back = sql`make_interval(mins => ${minutes})`;
      const moved = (value: unknown): unknown => typeof value === "string" && /^\d{4}-\d\d-\d\dT.*Z$/.test(value)
        ? new Date(Date.parse(value) - minutes * 60_000).toISOString() : Array.isArray(value) ? value.map(moved)
          : value && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, moved(entry)])) : value;
      // The same minutes pass for the task's other runs and its messages and cards: the server puts them in order by when they worked and came.
      for (const run of await runs()) {
        const stop = run.resultJson?.stallTurnStop;
        await db.update(heartbeatRunEvents).set({ createdAt: sql`${heartbeatRunEvents.createdAt} - ${back}` }).where(ofRunEvents(run.id));
        await db.update(nativeRunFinalizations).set({ createdAt: sql`${nativeRunFinalizations.createdAt} - ${back}` }).where(ofCoordinator(run.id));
        await db.update(heartbeatRuns).set({ createdAt: sql`${heartbeatRuns.createdAt} - ${back}`, startedAt: sql`${heartbeatRuns.startedAt} - ${back}`,
          finishedAt: sql`${heartbeatRuns.finishedAt} - ${back}`, ...(run.id === runId ? { lastOutputAt: sql`${heartbeatRuns.lastOutputAt} - ${back}` } : {}),
          ...(stop ? { resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ stallTurnStop: moved(stop) })}::jsonb` } : {}) }).where(ofRun(run.id));
      }
      await db.update(issueComments).set({ createdAt: sql`${issueComments.createdAt} - ${back}` })
        .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId)));
      await db.update(issueThreadInteractions).set({ createdAt: sql`${issueThreadInteractions.createdAt} - ${back}`, resolvedAt: sql`${issueThreadInteractions.resolvedAt} - ${back}`,
        updatedAt: sql`${issueThreadInteractions.updatedAt} - ${back}` }).where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId)));
    }
    /** One pass of the server's own background workers, in the order in which a server that starts makes it: the start
     * of queued runs, the recovery of runs, the watchdog of silent runs, the recovery of tasks, then the delivery of wakes. */
    async function workers(env: Record<string, string> = {}) {
      const before = Object.fromEntries(Object.keys(env).map(key => [key, process.env[key]]));
      Object.assign(process.env, env);
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      try {
        const server = startServer();
        await server.registerQueuedRunDispatchWork(coordinator, () => true).ready;
        await server.registerResidualRecoveryWork(coordinator, () => true).ready;
        await server.registerActiveRunSilenceWork(coordinator, () => true).ready;
        await server.registerIssueStateRecoveryWork(coordinator, () => true).ready;
        await server.registerDeferredReceiptWork(coordinator, () => true).ready;
        // The server's execution control (index.ts), in its order. These sweeps settle and continue the holds of ended runs.
        await reconcileAbandonedExecutionControl(db);
        await deliverExecutionStatuses(db);
        await settleUnrecoverableExecutions(db);
        await reconcileSafeNativeReplacements(db, new Date(), { verifyStoppedSession: run => verifyStoppedNativeSessionForAutomaticReplacement(db, run) });
        await deliverReconciledExecutions(db, server.wakeup);
      } finally {
        await coordinator.stop();
        for (const [key, value] of Object.entries(before)) if (value === undefined) delete process.env[key]; else process.env[key] = value;
      }
      expect(errors).toEqual([]);
    }
    /** The server goes, and the run's Runner lives on. */
    async function serverGoes(runId: string) {
      const pid = Number(execFileSync("pgrep", ["-f", `connect/${runId}`], { encoding: "utf8" }).trim().split("\n")[0]);
      const evidence = transports.at(-1)!.evidence();
      adopted.set(runId, { pid, processGroupId: evidence.runnerProcessGroupId, startedAt: (await readProcessStartedAt(pid))!, isAlive: () => processAlive(pid) });
      expect(await detachNativeSessionsForRestart([runId])).toMatchObject({ detachedRunIds: [runId] });
      await Promise.allSettled(working);
      // The server that went was another process than the one that comes: this test has only one.
      await db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerPid: spawnSync(process.execPath, ["-e", ""]).pid,
        controllerProcessStartedAt: sql`${nativeRunFinalizations.controllerProcessStartedAt} - interval '1 hour'` }).where(ofCoordinator(runId));
    }
    /** The next server starts and attaches the run's session. Its Runner then reports the open turn once more. */
    async function serverComes(runId: string) {
      const seen = (await eventsOf(runId)).at(-1)!.seq;
      await startServer().recoverNativeRunsAfterRestart(new Date(), [runId]);
      await waitForCondition("the session is attached again", async () =>
        (await eventsOf(runId)).some(event => event.seq > seen && event.eventType === "session.reconciled"), 30_000);
    }
    /** Every run that is still open is cancelled, and its Runner ends with it. */
    async function close() {
      resetProcessRunAdmissionForTests();
      for (const run of await runs()) if (run.status === "running") await heartbeat.cancelRun(run.id, "The test is over");
      for (const session of sessions.splice(0)) await session.close({ reason: "The test is over" }).catch(() => undefined);
      await Promise.allSettled(working);
      await db.update(issues).set({ status: "cancelled", conversationAgentId: null, conversationUserId: null, conversationState: null })
        .where(eq(issues.companyId, companyId));
      await drain();
    }
    /** A tool call of the open turn, as the provider reports it. */
    const tool = (state: "started" | "updated" | "completed", id: string) => say(`item/${state}`, { item: { id, type: "commandExecution",
      command: "wait-for-build", status: state === "completed" ? "completed" : "inProgress", ...(state === "completed" ? { exitCode: 0 } : {}) } });
    /** The provider ends its open turn by itself, with its last reply. */
    async function endTurn(turnId: string) {
      await say("item/completed", { item: { id: "last", type: "agentMessage", text: "April checked.", phase: "final_answer" } });
      await say("turn/completed", { turn: { id: turnId, status: "completed" } });
    }
    const say = (method: string, params: Record<string, unknown>) => appendFile(say_, `${JSON.stringify({ method, params })}\n`);
    /** The runs that were started for this message, or that took it with them. */
    const delivered = async (commentId: string) => (await runs()).filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(commentId))
      .map(run => run.id);
    const toolEvents = async (runId: string) => (await eventsOf(runId)).map(event => event.eventType).filter(type => type.startsWith("tool.execution."));
    tasks.push({ close });
    return { app, db, ofRun, ofTask, ofCoordinator, heartbeat, companyId, agentId, issueId, avery, blake, first: first!, drain, runs, read,
      /** The provider's own conversation, as the task's first run saved it. */
      thread: (first?.runnerProfileJson?.sessionCheckpoint as { sessionId: string } | undefined)?.sessionId, issue, eventsOf, comment, commentOnPage, onPage, move, stop, hold, opened,
      openTurn, quiet, workers, agentComment, builder, plugin, asAgent, openHold, channelComment, stateDirectories, startServer, serverGoes, serverComes, setting, delivered, tool, toolEvents, say, endTurn, newSessionLine, working, handBack: (ids: string[]) => writeFile(returned, JSON.stringify(ids)),
      falling: (on: boolean) => on ? writeFile(falls, "") : rm(falls, { force: true }),
      opens: async () => (await readFile(calls, "utf8")).trim().split("\n") };
  }
  type Task = Awaited<ReturnType<typeof task>>;

  /** The run went on in the task's own conversation: the same native session, by the provider's resume of the same thread. */
  async function expectSameConversation(t: Task, runId: string) {
    const run = await t.read(runId);
    expect(run.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(run.nativeSessionId).toBe(t.first.nativeSessionId);
    expect(run.sessionIdBefore).toBe(t.first.sessionIdAfter);
    expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe(`thread/resume:${t.thread}`);
    expect(await t.newSessionLine(runId)).toBe(false);
  }
  /** The watchdog's own pass while the test's transaction holds the run's row: it waits for that row, and reads after it. */
  async function whileTheStopWaits(t: Task, runId: string, change: (tx: Parameters<Parameters<Task["db"]["transaction"]>[0]>[0]) => Promise<unknown>) {
    let pass: Promise<void> | undefined;
    await t.db.transaction(async tx => {
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(t.ofRun(runId)).for("update");
      pass = t.workers();
      await waitForCondition("the watchdog's Stop waits for the run's row", async () => (await t.db.execute(sql`select 1 from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock' and query ilike '%heartbeat_runs%'`)).length > 0, 20_000);
      await change(tx);
    });
    await pass;
  }
  /** The runner's own append: the next event of this run, under the run's row lock. `change` is what differs from its open turn. */
  async function append(t: Task, tx: Parameters<Parameters<Task["db"]["transaction"]>[0]>[0], runId: string, eventType: string,
    change: { turnId?: string; sourceInstanceId?: string; normalizedSessionId?: string; payload?: object } = {}) {
    const last = (await t.eventsOf(runId)).findLast(event => event.eventType === "turn.accepted")!;
    const [next] = await tx.update(heartbeatRuns).set({ nextEventSeq: sql`${heartbeatRuns.nextEventSeq} + 1` }).where(t.ofRun(runId))
      .returning({ seq: heartbeatRuns.nextEventSeq });
    await tx.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId, agentId: t.agentId, seq: next!.seq - 1, eventType,
      sourceEventId: `made-up:${randomUUID()}`, sourceInstanceId: change.sourceInstanceId ?? last.sourceInstanceId,
      payload: { prpEvent: { ...(last.payload as { prpEvent: object }).prpEvent, eventType, ...change } } });
  }
  /** The provider's id of the run's open turn. */
  const turnOf = async (t: Task, runId: string) => ((await t.eventsOf(runId)).findLast(event => event.eventType === "turn.accepted")!
    .payload as { prpEvent: { turnId: string } }).prpEvent.turnId;
  const runnerOf = (runId: string) => Number(execFileSync("pgrep", ["-f", `connect/${runId}`], { encoding: "utf8" }).trim().split("\n")[0]);
  /** The provider fails the open turn for a reason of its own. */
  const failTurn = async (t: Task, runId: string) => t.say("turn/completed", { turn: { id: await turnOf(t, runId), status: "failed",
    error: { message: "The provider is overloaded" } } });
  /** Written, not lived: a result that the run's own controller still had under way. */
  async function lateResult(t: Task, runId: string) {
    const { runnerInstanceId, nativeSessionId, runnerProfileJson } = await t.read(runId);
    const { completionContract: { id, sha256, contract } } = runnerProfileJson!.nativeExecutionInput as unknown as NativeExecutionInput;
    const summary = "April is checked.";
    return new PaperclipControlPlanePort(t.db, { companyId: t.companyId, issueId: t.issueId, runId, agentId: t.agentId, sessionId: nativeSessionId!,
      completionContractId: id, completionContractSha256: sha256, sourceInstanceId: runnerInstanceId!, controlPlaneSourceInstanceId: randomUUID() }).completeRun({
      terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "yielded" },
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary, evidence: [], verification: [], artifacts: [], attentionRequests: [],
        continuation: { kind: "response_wake", summary, idempotencyKey: `late:${runId}` }, completionClaim: { contractRevision: contract.revision,
          objectiveSatisfied: false, remainingWork: [], criteria: contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "unknown", evidenceRefs: [] })) } } });
  }
  /** The run's turn stalls, and the task goes on by itself in one more run, whose turn stays open. */
  async function stallsAndGoesOn(t: Task, runId: string) {
    await t.quiet(runId, 31);
    await t.hold();
    t.working.push(t.workers());
    return t.opened("the run that follows the stall has an open turn");
  }
  /** The run's turn stalls, and the task waits for its person: no run starts by itself, on this server or on a later one. */
  async function expectHeldBy(t: Task, runId: string, reason: string) {
    const before = (await t.runs()).length;
    await t.quiet(runId, 31);
    await t.workers();
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(before);
    const { status, unblockDescriptor } = await t.issue();
    expect({ status, owner: unblockDescriptor?.owner }).toEqual({ status: "blocked", owner: "board" });
    expect(unblockDescriptor!.action).toContain(reason);
    expect(unblockDescriptor!.action).toContain("The conversation is saved. A message from Avery continues it. A message from anyone else starts a new conversation in its place, and this one can't be continued after that.");
  }
  const running = { status: "running", resultJson: expect.not.objectContaining({ stallTurnStop: expect.anything() }) };

  scenario("a stalled turn is interrupted and the task goes on by itself in the same conversation; a person's Stop keeps it too", async () => {
    const t = await task();
    const stalled = await t.openTurn();
    await t.quiet(stalled, 29);
    await t.workers();
    expect(await t.read(stalled)).toMatchObject(running);
    await t.quiet(stalled, 2);
    // This message waits behind the hung turn.
    const waiting = await t.comment(t.avery, "And May.");
    await t.handBack([waiting.id]);
    await t.hold();
    t.working.push(t.workers());
    const next = await t.opened("the next run's turn is open");
    const ended = await t.read(stalled);
    expect(ended).toMatchObject({ status: "succeeded", resultJson: { stallTurnStop: { turnId: expect.any(String), interrupt: { state: "acknowledged" } } } });
    expect(ended.resultJson?.personStop).toBeUndefined();
    await expectSameConversation(t, next);
    expect(await t.delivered(waiting.id)).toEqual([next]);
    expect(await t.issue()).toMatchObject({ status: "in_progress", completedAt: null });
    // A person's Stop of the next silent turn: the watchdog leaves the run to that Stop, and nothing starts by itself.
    await t.quiet(next, 31);
    expect((await t.stop(next, t.avery)).status).toBe(200);
    await t.workers();
    await Promise.all(t.working);
    expect((await t.read(next)).resultJson).toMatchObject({ personStop: { userId: t.avery } });
    expect((await t.read(next)).resultJson?.stallTurnStop).toBeUndefined();
    expect(await t.runs()).toHaveLength(3);
    expect((await t.issue()).status).toBe("in_progress");
    const last = await t.openTurn(t.avery, "Only May, please.");
    await expectSameConversation(t, last);
    expect(await t.runs()).toHaveLength(4);
  });

  for (const [how, option] of [["with no reply", "--no-reply"], ["as interrupted", "--as-interrupted"], ["in failure", "--fail-turn-on-interrupt"]] as const)
    scenario(`a stalled turn that ends ${how} goes on in the same conversation as well`, async () => {
      const t = await task();
      const run = await t.openTurn(t.avery, "Check April too.", [option]);
      await t.quiet(run, 31);
      await t.hold([option]);
      t.working.push(t.workers());
      const next = await t.opened("the next run's turn is open");
      await expectSameConversation(t, next);
      expect(await t.issue()).toMatchObject({ status: "in_progress", completedAt: null });
      expect(await t.runs()).toHaveLength(3);
      // No message waited, and the run is still the one that the stall owes, not the product's recovery of a run that ended badly.
      expect((await t.read(next)).contextSnapshot).toMatchObject({ source: "native_status_decision", executionRetryAccounting: { stallContinuations: 1 } });
      if (option !== "--as-interrupted") return;
      // A run that ends as cancelled was stopped by the watchdog, on purpose. It is no unexplained cancellation, for the product or for its hold.
      await expectHeldBy(t, next, "The run before it stalled too, so no further run starts by itself.");
      for (const stopped of [run, next]) expect(await t.read(stopped)).toMatchObject({ status: "cancelled", processPid: null, resultJson: {
        cancellation: { source: "control_plane", expected: true, initiator: { type: "system" }, reason: expect.stringContaining("watchdog interrupted this run") } } });
      // Written, not lived: a recovery hold that names this run, as its cleanup can leave one. No one asked the run to stop, so a
      // message waits only for the proof that its process is gone, as after any run that was cut, and not for a Stop's own end.
      const [recovery] = await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
        ownerType: "board", returnOwnerAgentId: t.agentId, cause: "native_continuation_requires_reconciliation", fingerprint: `interrupted:${next}`,
        status: "active", nextAction: "Check the interrupted run.", evidence: { runId: next } }).returning();
      const message = await t.comment(t.avery, "Try the short way.");
      const [wake] = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${message.id}`));
      expect(wake).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { reason: "process_identity_missing" } } });
      await t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(and(
        eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.id, recovery!.id)));
      const later = await t.openTurn(t.avery, "Go on, please.");
      await expectSameConversation(t, later);
      expect(await t.delivered(message.id)).toEqual([later]);
    });

  scenario("a provider that fails the turn on the interrupt: one run follows in the same conversation, and a second such stall is a hold", async () => {
    const t = await task();
    const first = await t.openTurn(t.avery, "Check April too.", ["--fail-turn-on-interrupt"]);
    await t.quiet(first, 31);
    const waiting = await t.comment(t.avery, "And May.");
    await t.hold(["--fail-turn-on-interrupt"]);
    t.working.push(t.workers());
    const second = await t.opened("the next run's turn is open");
    expect(await t.read(first)).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
    await expectSameConversation(t, second);
    expect(await t.delivered(waiting.id)).toEqual([second]);
    // The recovery of failed runs and the run that the stall owes are one and the same.
    for (let i = 0; i < 2; i++) await t.workers();
    expect(await t.runs()).toHaveLength(3);
    expect(await t.issue()).toMatchObject({ status: "in_progress", completedAt: null });
    await t.quiet(second, 31);
    await t.workers();
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect((await t.read(second)).status).toBe("failed");
    expect(await t.runs()).toHaveLength(3);
    expect(await t.issue()).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringContaining("A message from Avery continues it.") } });
    await expectSameConversation(t, await t.openTurn(t.avery, "Try the short way."));
  });

  scenario("a run that was silent while no server ran is left alone until it is attached again and a full limit has passed", async () => {
    const t = await task();
    const run = await t.openTurn();
    await t.serverGoes(run);
    // Longer than both limits. The next server's workers find it before its session is attached.
    await t.quiet(run, 200);
    for (let i = 0; i < 2; i++) await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    expect(await activeHolds(t)).toEqual([]);
    await t.serverComes(run);
    await t.workers();
    await t.quiet(run, 29);
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    expect((await t.opens()).filter(call => call.startsWith("turn/interrupt"))).toEqual([]);
    await t.quiet(run, 2);
    await t.hold();
    t.working.push(t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
  });

  scenario("two restarts within the limit: a run that works on is left alone, and once it hangs it is found one limit after its last sign", async () => {
    const t = await task();
    const run = await t.openTurn();
    for (let restart = 0; restart < 2; restart++) {
      await t.quiet(run, 20);
      await t.serverGoes(run);
      await t.workers();
      await t.serverComes(run);
      await t.workers();
      expect(await t.read(run)).toMatchObject(running);
    }
    // Quiet for longer than the limit in all, and never for that long since the last attach.
    await t.quiet(run, 29);
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    expect((await t.opens()).filter(call => call.startsWith("turn/interrupt"))).toEqual([]);
    expect(await activeHolds(t)).toEqual([]);
    await t.quiet(run, 2);
    await t.hold();
    t.working.push(t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("a turn that fails by itself is no stall, even when a stop was about to interrupt it; its one automatic retry that stalls is a hold", async () => {
    const t = await task();
    const failing = await t.openTurn();
    // The stop had marked the run, and the turn failed before the interrupt went out.
    const turnId = await turnOf(t, failing), now = new Date().toISOString();
    await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ stallTurnStop: { turnId,
      requestedAt: now, lastProgressAt: now, limitMs: 1_800_000, toolCallOpen: false, secondInARow: false, nextCheckAt: now, interrupt: { state: "unconfirmed", at: now } } })}::jsonb` })
      .where(t.ofRun(failing));
    // Written, not lived: a record of the interrupt from another Runner and session proves nothing about this turn.
    await t.db.transaction(tx => append(t, tx, failing, "harness.diagnostic", { sourceInstanceId: randomUUID(), normalizedSessionId: randomUUID(),
      payload: { code: "provider_interrupt_requested", providerTurnId: turnId } }));
    await t.hold();
    await failTurn(t, failing);
    await waitForCondition("the run failed", async () => (await t.read(failing)).status === "failed", 30_000);
    t.working.push(t.workers());
    const retry = await t.opened("the failed run's own next run is open");
    expect(await decided(t, failing)).toEqual(["run_failed_partial_evidence_preserved"]);
    await expectHeldBy(t, retry, "The run was already the automatic retry of a failed turn, so no further run starts by itself.");
    expect(await t.runs()).toHaveLength(3);
    // The message is the reset: a stall after it is a first stall.
    const after = await t.openTurn(t.avery, "Try the short way.");
    await expectSameConversation(t, after);
    await expectSameConversation(t, await stallsAndGoesOn(t, after));
  });

  scenario("a stall, a failure and a stall: the run after the stall keeps its one retry, and that one is the last", async () => {
    const t = await task();
    const second = await stallsAndGoesOn(t, await t.openTurn());
    await t.hold();
    await failTurn(t, second);
    await waitForCondition("the run failed", async () => (await t.read(second)).status === "failed", 30_000);
    t.working.push(t.workers());
    const retry = await t.opened("the failed run's own next run is open");
    await expectSameConversation(t, retry);
    // The failure in between does not start the count of stalls again.
    expect((await t.read(retry)).contextSnapshot).toMatchObject({ executionRetryAccounting: { stallContinuations: 1 } });
    await expectHeldBy(t, retry, "The run was already the automatic retry of a failed turn, so no further run starts by itself.");
    expect(await t.runs()).toHaveLength(4);
    await expectSameConversation(t, await t.openTurn(t.avery, "Try the short way."));
  });

  scenario("a stall between two tool-call limits does not start their count again", async () => {
    const t = await task();
    /** The provider's driver reports the limit, and the turn ends with a plain reply. The task's next run is planned. */
    const reachesLimit = async (runId: string) => {
      await t.say("warning", { code: "pi_tool_call_limit_reached", message: "The run reached its tool-call limit" });
      await t.endTurn(await turnOf(t, runId));
      await Promise.all(t.working);
      await t.drain();
      const next = (await t.runs()).at(-1)!;
      expect(next).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "pi_tool_call_limit_reached" });
      return next;
    };
    const planned = await reachesLimit(await t.openTurn());
    expect(planned.scheduledRetryAttempt).toBe(1);
    await t.hold();
    t.working.push(t.heartbeat.promoteDueScheduledRetries(new Date(planned.scheduledRetryAt!.getTime() + 1)).then(t.drain));
    const next = await stallsAndGoesOn(t, await t.opened("the planned run's turn is open"));
    await expectSameConversation(t, next);
    expect((await reachesLimit(next)).scheduledRetryAttempt).toBe(2);
  });

  scenario("incomplete reports between the stalls do not keep a chain alive: the fourth stall holds the task", async () => {
    const t = await task();
    let run = await t.openTurn();
    // However the interrupted turn ends: with a reply, in failure, or as cancelled.
    for (const [stalls, ending] of [[1, []], [2, ["--fail-turn-on-interrupt"]], [3, ["--as-interrupted"]]] as const) {
      const next = await stallsAndGoesOn(t, run);
      expect((await t.read(next)).contextSnapshot).toMatchObject({ executionRetryAccounting: { stallContinuations: stalls } });
      // Its report is not enough for this contract, so the product asks for the rest once, in one more run.
      await t.db.update(completionContracts).set({ completionAuthority: "server_arbiter" }).where(and(eq(completionContracts.companyId, t.companyId),
        eq(completionContracts.issueId, t.issueId)));
      await t.hold([...ending]);
      await t.endTurn(await turnOf(t, next));
      // The server's worker starts that run once this one has ended, not the end itself.
      await waitForCondition("the run with the incomplete report has ended", async () => (await t.read(next)).status !== "running", 30_000);
      t.working.push(t.workers());
      run = await t.opened("the run that finishes the report is open");
      expect(await decided(t, next)).toEqual(["completion_evidence_incomplete"]);
    }
    await expectHeldBy(t, run, "The work has now stalled 4 times, so no further run starts by itself.");
    expect(await t.runs()).toHaveLength(8);
    // The message starts a new chain.
    const after = await t.openTurn(t.avery, "Try the short way.");
    await expectSameConversation(t, after);
    expect((await t.read(await stallsAndGoesOn(t, after))).contextSnapshot).toMatchObject({ executionRetryAccounting: { stallContinuations: 1 } });
  }, 240_000);

  scenario("starts that fall while they open the conversation, between the stalls, do not keep a chain alive: the fourth stall holds the task", async () => {
    const t = await task();
    const newest = async () => (await t.runs()).at(-1)!;
    const passes = async (description: string, done: () => Promise<boolean>) => {
      for (let i = 0; i < 12 && !await done(); i++) { await t.workers(); await t.drain(); }
      expect(await done(), description).toBe(true);
    };
    let stalled = await t.openTurn();
    for (let stalls = 1; stalls <= 4; stalls++) {
      const count = (await t.runs()).length;
      await t.falling(true);
      await t.quiet(stalled, 31);
      await t.workers();
      await Promise.all(t.working);
      if (stalls === 4) break;
      // The run that the stall owes falls, and the server starts the task once more by itself.
      await passes(`the run after stall ${stalls} falls`, async () => (await t.runs()).length > count && (await newest()).status === "failed");
      expect(await newest()).toMatchObject({ errorCode: "native_provider_process_crashed", contextSnapshot: { executionRetryAccounting: { stallContinuations: stalls } } });
      await t.falling(false);
      await t.hold();
      t.working.push((async () => { for (let i = 0; i < 12 && (await t.runs()).length < count + 2; i++) { await t.workers(); void t.drain(); } })());
      stalled = await t.opened(`the start after fall ${stalls} has an open turn`);
      await expectSameConversation(t, stalled);
    }
    const before = (await t.runs()).length;
    await t.falling(false);
    for (let i = 0; i < 3; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(before);
    const { status, unblockDescriptor } = await t.issue();
    expect({ status, owner: unblockDescriptor?.owner }).toEqual({ status: "blocked", owner: "board" });
    expect(unblockDescriptor!.action).toContain("The work has now stalled 4 times");
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  }, 180_000);

  scenario("a restart's own Retry of a run between the stalls hands the count of stalls on", async () => {
    const t = await task();
    const stalled = await t.openTurn();
    await t.falling(true);
    await t.quiet(stalled, 31);
    await t.workers();
    await Promise.all(t.working);
    for (let i = 0; i < 12 && (await t.runs()).at(-1)!.status !== "failed"; i++) { await t.workers(); await t.drain(); }
    const lost = (await t.runs()).at(-1)!;
    expect(lost).toMatchObject({ status: "failed", contextSnapshot: { executionRetryAccounting: { stallContinuations: 1 } } });
    // Written, not lived: the run that the stall owed was lost with a remote Runner that is proven gone, before it had a turn.
    await t.db.update(heartbeatRuns).set({ error: "runner_remote_process_identity_unavailable", errorCode: "adapter_failed" }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, lost.id)));
    // So the record of a crash on this server's own disk isn't there, and nothing but the Retry starts the task again.
    await t.db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: new Date() }).where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId)));
    await appendHeartbeatRunEvent(t.db, { companyId: t.companyId, runId: lost.id, agentId: t.agentId, eventType: "native.remote_runner_recovery_failed", stream: "system", level: "warn",
      payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", providerTurnIssued: false } } });
    await t.falling(false);
    const retry = await requestInterruptedNativeTurnRetry(t.db, lost.id);
    expect(retry).toMatchObject({ requested: true });
    await t.hold();
    t.working.push((async () => { for (let i = 0; i < 12 && (await t.runs()).at(-1)!.id === lost.id; i++) { await t.workers(); void t.drain(); } })());
    const next = await t.opened("the Retry's turn is open");
    expect(await t.read(next)).toMatchObject({ contextSnapshot: { previousRunId: lost.id, taskRetryRequestId: (retry as { requestId: string }).requestId, executionRetryAccounting: { stallContinuations: 1 } } });
  }, 120_000);

  scenario("the instance's switch works while the server runs: off, a stalled run is left alone; on again, it is stopped", async () => {
    const t = await task();
    const run = await t.openTurn();
    // The live session is found only by its run and that run's company.
    for (const companyId of [t.companyId, randomUUID()]) expect(holdsWatchedNativeSession({ companyId, runId: run })).toBe(companyId === t.companyId);
    await t.quiet(run, 31);
    expect((await t.setting({ enableStalledRunStop: false })).status).toBe(200);
    try {
      for (let i = 0; i < 2; i++) await t.workers();
      expect(await t.read(run)).toMatchObject(running);
      expect((await t.opens()).filter(call => call.startsWith("turn/interrupt"))).toEqual([]);
      expect(await activeHolds(t)).toEqual([]);
      // It goes off once more, while the stop already waits for the run's row.
      expect((await t.setting({ enableStalledRunStop: true })).status).toBe(200);
      await whileTheStopWaits(t, run, async () => expect((await t.setting({ enableStalledRunStop: false })).status).toBe(200));
      expect(await t.read(run)).toMatchObject(running);
      expect((await t.opens()).filter(call => call.startsWith("turn/interrupt"))).toEqual([]);
    } finally {
      expect((await t.setting({ enableStalledRunStop: true })).status).toBe(200);
    }
    await t.hold();
    t.working.push(t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
  });

  scenario("a server stores the switch only when someone chose it: a later build's default still reaches the others", async () => {
    const t = await task({ firstRun: false });
    const stored = async () => (await t.db.select({ experimental: instanceSettings.experimental }).from(instanceSettings))[0]!.experimental;
    await t.db.update(instanceSettings).set({ experimental: sql`${instanceSettings.experimental} - 'enableStalledRunStop'` });
    expect((await t.setting({ enableDecisions: true })).status).toBe(200);
    expect(await stored()).toMatchObject({ enableDecisions: true });
    expect(await stored()).not.toHaveProperty("enableStalledRunStop");
    for (const chosen of [false, true]) {
      expect((await t.setting({ enableStalledRunStop: chosen })).status).toBe(200);
      expect((await t.setting({ enableDecisions: !chosen })).status).toBe(200);
      expect(await stored()).toMatchObject({ enableStalledRunStop: chosen });
    }
  });

  /** The decision that the end of this run left on its task. */
  const decided = async (t: Task, runId: string) => (await t.db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions)
    .where(and(eq(statusDecisions.companyId, t.companyId), eq(statusDecisions.runId, runId))).orderBy(asc(statusDecisions.createdAt))).map(row => row.reason);

  for (const [how, option] of [
    ["with a reply", ""],
    ["without a reply", "--no-reply"],
    ["in failure", "--fail-turn-on-interrupt"],
  ] as const) scenario(`a stalled turn whose approval is pending leaves it in review when the interrupt ends ${how}`, async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", option ? [option] : []);
    const [approval] = await t.db.insert(approvals).values({ companyId: t.companyId, type: "request_board_approval", requestedByAgentId: t.agentId,
      payload: { title: "Send the March report" } }).returning();
    await t.db.insert(issueApprovals).values({ companyId: t.companyId, issueId: t.issueId, approvalId: approval!.id, linkedByAgentId: t.agentId });
    await t.quiet(run, 31);
    await t.workers();
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect((await t.read(run)).resultJson).toHaveProperty("stallTurnStop.interrupt");
    expect(await decided(t, run)).toEqual(["governed_gate_pending"]);
    expect((await t.issue()).status).toBe("in_review");
    expect(await t.runs()).toHaveLength(2);
  });

  scenario("a stalled turn whose files could not be saved keeps the save's repair, and goes on once they are saved", async () => {
    const t = await task();
    const run = await t.openTurn();
    // The save of the run's files fails, as when its box can't be read.
    await t.db.execute(sql.raw(`create function refuse_save() returns trigger language plpgsql as $$ begin raise exception 'the files could not be saved'; end $$`));
    await t.db.execute(sql.raw(`create trigger refuse_save before insert on workspace_operations for each row
      when (new.phase = 'workspace_finalize' and new.heartbeat_run_id = '${run}') execute function refuse_save()`));
    try {
      await t.quiet(run, 31);
      await t.workers();
      await Promise.all(t.working);
      expect(await decided(t, run)).toEqual(["finalization_failed_claim_preserved"]);
      expect(await t.runs()).toHaveLength(2);
    } finally {
      await t.db.execute(sql.raw("drop trigger refuse_save on workspace_operations; drop function refuse_save()"));
    }
    await t.hold();
    // Make the repair due. The real reconciler must save the files and replay the accepted result.
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(t.ofCoordinator(run));
    t.working.push(t.heartbeat.reapOrphanedRuns().then(() => t.workers()).then(t.drain));
    const next = await t.opened("the run that the stalled turn owes has an open turn");
    await expectSameConversation(t, next);
    expect((await decided(t, run)).at(-1)).toBe("live_continuation_registered");
    expect(await t.runs()).toHaveLength(3);
  });

  // A Pause that another server answers first leaves its request on the run, and pauseTurnStop only once it has sent the interrupt.
  for (const mark of ["pauseTurnRequest", "pauseTurnStop"] as const) scenario(`a silent turn that a Pause is ending already is left to that Pause (${mark})`, async () => {
    const t = await task(), run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object(${mark}::text,
      jsonb_build_object('id', 'pause-1', 'requestedAt', clock_timestamp(), 'turnId', null, 'state', 'pending'))` }).where(t.ofRun(run));
    await t.quiet(run, 31);
    await t.workers();
    const left = await t.read(run);
    expect(left.status).toBe("running");
    expect(left.resultJson).not.toHaveProperty("stallTurnStop");
  });

  scenario("a person's Stop after the watchdog's own interrupt has its own time: a turn that never ends is cancelled for that person", async () => {
    const t = await task(), { endsWithinMs } = confirmedStop;
    confirmedStop.endsWithinMs = 1_500;
    try {
      const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
      await t.quiet(run, 31);
      await t.workers();
      expect(await t.read(run)).toMatchObject({ status: "running", resultJson: { stallTurnStop: { interrupt: { state: "acknowledged" } } } });
      // The wait for a stopped turn is over before the person presses Stop. It must not have begun with the watchdog's interrupt.
      await new Promise(resolve => setTimeout(resolve, 2_500)); // test-budget:allow-sleep: a real deadline of 1.5 seconds has to run out, and nothing may happen in that time
      expect((await t.read(run)).status).toBe("running");
      expect((await t.stop(run, t.avery)).status).toBe(200);
      await waitForCondition("the stopped run is cancelled", async () => (await t.read(run)).status !== "running", 15_000);
      expect(await t.read(run)).toMatchObject({ status: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: t.avery } });
      // From then on the watchdog has nothing to do with it.
      await t.quiet(run, 40);
      await t.workers();
      expect((await t.read(run)).errorCode).not.toBe("run_stalled");
      expect((await activeHolds(t)).map(hold => hold.cause)).not.toContain("stalled_conversation_kept");
    } finally {
      confirmedStop.endsWithinMs = endsWithinMs;
    }
  });

  scenario("a task that a person moved on while its stalled turn ended keeps the status they gave it", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--interrupt-terminal-delay-ms", "3000"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.db.update(issues).set({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the numbers." } }).where(t.ofTask);
    await waitForCondition("the interrupted run ended", async () => (await t.read(run)).status === "succeeded", 30_000);
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.issue()).toMatchObject({ status: "blocked", unblockDescriptor: { action: "Wait for the numbers." } });
    expect(await t.runs()).toHaveLength(2);
  });

  scenario("Codex command output with the switch off adds nothing to the run log", async () => {
    const t = await task({ provider: "codex", switchedOn: false });
    const run = await t.openTurn();
    await t.tool("started", "build");
    await t.say("item/commandExecution/outputDelta", { itemId: "build", delta: "writing results" });
    await t.tool("completed", "build");
    await waitForCondition("the command has returned", async () => (await t.toolEvents(run)).at(-1) === "tool.execution.completed");
    expect(await t.toolEvents(run)).toEqual(["tool.execution.started", "tool.execution.completed"]);
  });

  scenario("Codex command output keeps the turn alive without copying the text or logging every chunk", async () => {
    const t = await task({ provider: "codex" });
    const run = await t.openTurn();
    await t.tool("started", "build");
    await t.tool("started", "checks");
    await waitForCondition("both commands are open", async () => (await t.toolEvents(run)).length === 2);
    await t.quiet(run, 121);
    const output = (itemId: string) => t.say("item/commandExecution/outputDelta", { itemId, delta: "building module 17\n" });
    for (const id of ["build", "checks", "build", "build"]) await output(id);
    await waitForCondition("the runner records output", async () => (await t.toolEvents(run)).includes("tool.execution.progressed"));
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    await t.tool("completed", "build");
    await output("build");
    await output("unknown");
    await t.tool("completed", "checks");
    await waitForCondition("both commands have returned", async () =>
      (await t.toolEvents(run)).filter(type => type === "tool.execution.completed").length === 2);
    const events = (await t.eventsOf(run)).filter(event => event.eventType === "tool.execution.progressed");
    expect(events.map(event => event.payload)).toMatchObject(["build", "checks"].map(executionId =>
      ({ prpEvent: { payload: { executionId, status: "running", output: null, outputBytes: 0 } } })));
    expect(JSON.stringify(events)).not.toContain("building module");
  });

  for (const end of ["resolved", "cancelled", "expired"] as const)
    scenario(`a permission card protects its turn until the last request is ${end}, then the full clock runs`, async () => {
      const t = await task({ provider: "codex" });
      const run = await t.openTurn();
      const turnId = await turnOf(t, run);
      const request = (id: string, turn = turnId) => ({ schema: "paperclip.runtime_request.v2", requestId: id, requestKind: "permission_approval", type: "permission",
        status: "pending", turnId: turn });
      const limit = end === "expired" ? 120 : 30;
      if (end === "expired") {
        await t.tool("started", "build");
        await waitForCondition("the command is open", async () => (await t.toolEvents(run)).length === 1);
      }
      await t.quiet(run, limit + 1);
      await whileTheStopWaits(t, run, async tx => {
        await append(t, tx, run, "runtime_request.created", { turnId: "earlier", payload: { request: request("old", "earlier") } });
        await append(t, tx, run, "runtime_request.created", { payload: { request: request("first") } });
        await append(t, tx, run, "runtime_request.created", { payload: { request: request("second") } });
        await append(t, tx, run, "runtime_request.resolved", { payload: { requestId: "second" } });
        // Make the events themselves old before releasing the lock. Only the open request can prevent this stop.
        await tx.update(heartbeatRunEvents).set({ createdAt: sql`${heartbeatRunEvents.createdAt} - interval '3 hours'` })
          .where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, run)));
      });
      expect(await t.read(run)).toMatchObject(running);
      await t.db.transaction(tx => append(t, tx, run, `runtime_request.${end}`, { payload: { requestId: "first" } }));
      await t.quiet(run, limit - 1);
      await t.workers();
      expect(await t.read(run)).toMatchObject(running);
      await t.quiet(run, 2);
      await t.workers();
      await Promise.all(t.working);
      expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    });

  scenario("a tool call that is quiet for long and then returns is not stopped; one past its own limit is", async () => {
    const t = await task();
    const run = await t.openTurn();
    await t.tool("started", "build-1");
    for (let i = 0; i < 3; i++) await t.tool("updated", "build-1");
    await waitForCondition("the tool call is open", async () => (await t.toolEvents(run)).length === 4);
    await t.quiet(run, 58);
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    await t.tool("updated", "build-1");
    await t.tool("completed", "build-1");
    await waitForCondition("the tool call returned", async () => (await t.toolEvents(run)).at(-1) === "tool.execution.completed");
    // No call is open any more: the shorter limit applies again.
    await t.quiet(run, 29);
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    await t.tool("started", "build-2");
    await waitForCondition("the second tool call is open", async () => (await t.toolEvents(run)).at(-1) === "tool.execution.started");
    await t.quiet(run, 119);
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    await t.quiet(run, 2);
    await t.hold();
    t.working.push(t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
    expect((await t.read(run)).status).toBe("succeeded");
  });

  scenario("the setting 0 stops nothing, and Agent Chat is stopped only when its own setting says so", async () => {
    const t = await task();
    const run = await t.openTurn();
    await t.quiet(run, 600);
    await t.workers({ PAPERCLIP_STALLED_RUN_STOP_MINUTES: "0" });
    expect(await t.read(run)).toMatchObject(running);
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.avery, conversationState: "active" }).where(t.ofTask);
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    t.working.push(t.workers({ PAPERCLIP_STALLED_RUN_STOP_AGENT_CHAT: "true" }));
    await waitForCondition("the turn is interrupted", async () => (await t.opens()).some(call => call.startsWith("turn/interrupt")));
    expect((await t.read(run)).resultJson).toHaveProperty("stallTurnStop");
  });

  scenario("a provider event, and separately a result, that lands while the Stop takes its lock makes the Stop yield", async () => {
    const t = await task();
    const run = await t.openTurn();
    await t.quiet(run, 31);
    await whileTheStopWaits(t, run, tx => append(t, tx, run, "item.completed"));
    expect(await t.read(run)).toMatchObject(running);
    await t.quiet(run, 31);
    await whileTheStopWaits(t, run, tx => append(t, tx, run, "run.result.proposed"));
    expect(await t.read(run)).toMatchObject(running);
    // The result was refused: the turn is its own again, and quiet.
    await t.db.transaction(tx => append(t, tx, run, "run.result.rejected"));
    await t.quiet(run, 31);
    await t.hold();
    t.working.push(t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
  });

  const activeHolds = (t: Task) => t.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, t.companyId),
    eq(issueRecoveryActions.sourceIssueId, t.issueId), sql`${issueRecoveryActions.status} in ('active', 'escalated')`));
  /** The stall, and the run that follows it, both with an open turn. */
  async function stalledOnce(t: Task) {
    const first = await t.openTurn();
    await t.quiet(first, 31);
    await t.hold();
    t.working.push(t.workers());
    return { first, second: await t.opened("the next run's turn is open") };
  }

  scenario("two stalls in a row end in a hold with no third run; one message goes on in the same conversation", async () => {
    const t = await task();
    const { second } = await stalledOnce(t);
    await t.quiet(second, 31);
    await t.workers();
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(3);
    expect((await t.read(second)).status).toBe("succeeded");
    expect(await t.issue()).toMatchObject({ status: "blocked", completedAt: null, unblockDescriptor: { owner: "board" } });
    expect((await t.issue()).unblockDescriptor?.action).toContain("A message from Avery continues it.");
    // The message is the first reset: a stall after it is a first stall again.
    const third = await t.openTurn(t.avery, "Try the short way.");
    await expectSameConversation(t, third);
    await t.quiet(third, 31);
    await t.hold();
    t.working.push(t.workers());
    await expectSameConversation(t, await t.opened("the run after a new first stall"));
  });

  scenario("a run that ends without a stall, and a point that the turn itself reached, each reset the count of stalls", async () => {
    const t = await task();
    const { second } = await stalledOnce(t);
    // The turn itself went on to a later saved point before it stalled.
    await t.tool("started", "build-1");
    await t.tool("completed", "build-1");
    await waitForCondition("the tool call returned", async () => (await t.toolEvents(second)).at(-1) === "tool.execution.completed");
    const reached = (await t.eventsOf(second)).filter(event => event.sourceEventId).length;
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,cursor}', to_jsonb(${String(reached)}::text))` })
      .where(t.ofRun(second));
    await t.quiet(second, 31);
    // The next run ends by itself.
    t.working.push(t.workers());
    await waitForCondition("the next run finished", async () => (await t.runs()).length === 4 && (await t.runs())[3]!.status === "succeeded", 60_000);
    await Promise.all(t.working);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(t.ofTask);
    await t.hold();
    t.working.push(t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId } }).then(t.drain));
    // The finished run is known: the held one is the newest.
    let later = "";
    await waitForCondition("a later run's turn is open", async () => { later = (await t.runs())[4]?.id ?? "";
      return Boolean(later) && (await t.eventsOf(later)).some(event => event.eventType === "turn.accepted"); }, 30_000);
    await t.quiet(later, 31);
    t.working.push(t.workers());
    await waitForCondition("the task goes on after a first stall", async () => (await t.runs()).length === 6, 30_000);
    expect(await activeHolds(t)).toEqual([]);
  });

  /** The provider's processes: everything that this Runner started, and what those started. */
  const processesBelow = (pid: number): number[] => spawnSync("pgrep", ["-P", String(pid)], { encoding: "utf8" }).stdout.trim().split("\n")
    .filter(Boolean).map(Number).flatMap(child => [child, ...processesBelow(child)]);

  /** A turn that takes the interrupt and never ends: its run is cancelled, and the task gets a hold. */
  async function heldTask(t: Task, options: { waiting?: string; waitingOf?: string; ofBlake?: boolean } = {}) {
    const run = await t.openTurn(options.ofBlake ? t.blake : t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    const waiting = options.waiting ? await t.comment(options.waitingOf ?? t.avery, options.waiting) : null;
    await t.quiet(run, 31);
    await t.workers();
    expect(await t.read(run)).toMatchObject({ status: "running", resultJson: { stallTurnStop: { interrupt: { state: "acknowledged" } } } });
    // The turn still has time to end.
    await t.workers();
    expect((await t.read(run)).status).toBe("running");
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    // No run starts by itself, on this server or on one that starts later.
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(2);
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept", ownerType: "board",
      nextAction: expect.stringContaining(`A message from ${options.ofBlake ? "Blake" : "Avery"} continues it.`) }]);
    expect(await t.issue()).toMatchObject({ status: "blocked", completedAt: null });
    return { run, waiting };
  }

  for (const kind of ["a cancelled stall", "two stalls in a row"] as const)
    for (const samePerson of [true, false]) scenario(`a handover after ${kind}: the new agent works, then ${samePerson ? "the owner resumes" : "another person starts fresh"}`, async () => {
      const t = await task();
      let stopped: string;
      let waitingId: string | undefined;
      if (kind === "a cancelled stall") {
        const held = await heldTask(t, samePerson ? { waiting: "And May." } : {});
        stopped = held.run;
        waitingId = held.waiting?.id;
      } else {
        stopped = (await stalledOnce(t)).second;
        await expectHeldBy(t, stopped, "The run before it stalled too");
      }
      const other = randomUUID();
      await t.db.insert(agents).values({ id: other, companyId: t.companyId, name: "Builder", role: "engineer", status: "active",
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
      const page = `/api/issues/${t.issueId}`;
      const assign = (assigneeAgentId: string) => t.onPage(async () => {
        const response = await request(t.app).patch(page).set("x-person", t.avery).send({ assigneeAgentId });
        expect(response.status, JSON.stringify(response.body)).toBe(200);
      });
      await assign(other);
      const retry = await request(t.app).post(`${page}/retry`).set("x-person", t.avery)
        .send({ idempotencyKey: randomUUID(), observedRunId: stopped });
      expect.soft(retry.status).toBe(409);
      expect.soft(retry.body.details).toMatchObject({ code: "stalled_run_owner_changed" });
      const message = await t.commentOnPage(t.avery, "Please check the build.");
      await t.drain();
      if (waitingId) { await t.workers(); await t.drain(); }
      const received = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId),
        eq(heartbeatRuns.agentId, other))).orderBy(asc(heartbeatRuns.createdAt));
      expect(received[0]).toMatchObject({ status: "succeeded", sessionIdBefore: null });
      expect(received.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(message.id))).toMatchObject([{ status: "succeeded" }]);
      expect(received.every(run => run.nativeSessionId !== t.first.nativeSessionId)).toBe(true);
      expect(await activeHolds(t)).toEqual([]);
      expect(await t.delivered(message.id)).toEqual([]);

      await assign(t.agentId);
      await t.hold();
      const back = await t.commentOnPage(samePerson ? t.avery : t.blake, "Please go on with April.");
      t.working.push(t.drain());
      const resumed = await t.opened("the original agent works again");
      if (samePerson) await expectSameConversation(t, resumed);
      else {
        expect((await t.read(resumed)).nativeSessionId).not.toBe(t.first.nativeSessionId);
        expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe("thread/start:-");
      }
      if (waitingId) {
        // It went along with the task: the new agent has heard it, once, and the first one doesn't hear it any more.
        const saved = await request(t.app).get(`${page}/comments/${waitingId}`).set("x-person", t.avery);
        expect(saved.body).toMatchObject({ id: waitingId, body: "And May." });
        expect(await t.delivered(waitingId)).toEqual([]);
        expect(received.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(waitingId))).toMatchObject([{ status: "succeeded", responsibleUserId: t.avery }]);
      }
      expect(await t.delivered(back.id)).toEqual([resumed]);
      expect(await t.delivered(message.id)).toEqual([]);
    });

  /** The task belongs to another agent: nothing holds it any more, nothing on it names the first agent's conversation, and that agent has it going, in
   * a conversation of its own, for Avery. A message that waited for the first agent isn't in that start. It has the next turn, once, for its writer. */
  async function expectHandedOver(t: Task, other: string, before: number, waiting?: { id: string; body: string; authorUserId: string | null }) {
    expect(await activeHolds(t)).toEqual([]);
    const page = await request(t.app).get(`/api/issues/${t.issueId}`).set("x-person", t.blake);
    // A channel's task comes with its thread, and there the stall's notice stays, as what was said then.
    expect(JSON.stringify(page.body.issue ?? page.body)).not.toContain("A message from Avery continues it.");
    expect(await t.issue()).toMatchObject({ assigneeAgentId: other, unblockDescriptor: null });
    const threads = async () => (await t.opens()).filter(call => call.startsWith("thread/")), earlier = (await threads()).length;
    const ofOther = () => t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, other)))
      .orderBy(asc(heartbeatRuns.createdAt));
    const worked = waiting ? 2 : 1;
    t.working.push(t.drain());
    await waitForCondition("the new agent has worked on the task", async () => (await ofOther()).some(run => run.status === "succeeded"), 30_000);
    await waitForCondition("nothing waits on the task any more", async () => { await t.workers(); await t.drain(); return (await ofOther()).length >= worked; }, 60_000);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    const started = await ofOther();
    expect(started).toMatchObject([{ status: "succeeded", sessionIdBefore: null, responsibleUserId: t.avery },
      ...(waiting ? [{ status: "succeeded", responsibleUserId: waiting.authorUserId }] : [])]);
    expect(started[0]!.nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect((await threads())[earlier]).toBe("thread/start:-");
    expect(await t.runs()).toHaveLength(before);
    expect(await t.issue()).toMatchObject({ status: "done", assigneeAgentId: other, unblockDescriptor: null, blockedTransitionAt: null });
    if (!waiting) return;
    expect(await t.delivered(waiting.id)).toEqual([]);
    expect(started.map(run => queuedCommentIdsFromRunContext(run.contextSnapshot))).toEqual([[], [waiting.id]]);
    expect(JSON.stringify(started[0]!.contextSnapshot)).not.toContain(waiting.body); // Its id may stand there, as one that was left out.
  }

  /** The task goes on to a third agent, and he isn't given a message that somebody before him has heard. */
  async function expectNotSaidAgain(t: Task, waitingId: string) {
    const third = await t.builder();
    await t.onPage(async () => {
      const response = await request(t.app).patch(`/api/issues/${t.issueId}`).set("x-person", t.avery).send({ assigneeAgentId: third, status: "todo" });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    });
    const ofThird = () => t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, third)));
    await waitForCondition("the third agent has worked on the task", async () => { await t.drain(); return (await ofThird()).some(run => run.status === "succeeded"); }, 60_000);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await ofThird()).toMatchObject([{ status: "succeeded" }]);
    expect(queuedCommentIdsFromRunContext((await ofThird())[0]!.contextSnapshot)).not.toContain(waitingId);
  }
  // The page's own change is the measure for the other roads.
  for (const kind of ["a cancelled stall", "two stalls in a row"] as const)
    for (const road of ["the page", "the assign route", "the handoff route", "the page's short form", "a plugin", "a channel's pool"] as const)
      scenario(`a person hands on a task held after ${kind} by ${road}: the first agent's hold ends, and the new agent works in its own conversation`, async () => {
        const t = await task(), other = await t.builder(), url = `/api/issues/${t.issueId}`;
        if (road === "a channel's pool") {
          const [channel] = await t.db.insert(channels).values({ companyId: t.companyId, path: "north", createdByUserId: t.avery,
            queueConfig: { managedPool: { agentId: other, maxConcurrency: 1 } } }).returning();
          await t.db.update(issues).set({ channelId: channel!.id }).where(t.ofTask);
        }
        // Blake had written into Avery's turn.
        const waiting = kind === "a cancelled stall" ? (await heldTask(t, { waiting: "And May.", waitingOf: t.blake })).waiting! : undefined;
        if (!waiting) await expectHeldBy(t, (await stalledOnce(t)).second, "The run before it stalled too");
        const before = (await t.runs()).length;
        await t.onPage(async () => {
          if (road === "a plugin") {
            await t.plugin().issues.update({ companyId: t.companyId, issueId: t.issueId, patch: { assigneeAgentId: other } });
            await t.plugin().issues.requestWakeup({ companyId: t.companyId, issueId: t.issueId });
            return;
          }
          const sent = road === "the page" ? request(t.app).patch(url).send({ assigneeAgentId: other })
            : road === "the assign route" ? request(t.app).post(`${url}/assign`).send({ assigneeAgentId: other })
            : road === "the handoff route" ? request(t.app).post(`${url}/handoff`).send({ assignee: other })
            // Without an assignee it goes to the pool of its channel.
            : road === "a channel's pool" ? request(t.app).post(`${url}/handoff`).send({ unassign: true })
            : request(t.app).patch(url).send({ assigneeAgentId: other, labels: { area: "north" } });
          const response = await sent.set("x-person", t.avery);
          expect(response.status, JSON.stringify(response.body)).toBe(200);
        });
        await expectHandedOver(t, other, before, waiting);
        if (waiting) await expectNotSaidAgain(t, waiting.id);
      });

  scenario("a person's handoff of a held task to nobody new sets it going with its own agent, as the page's change to To do does", async () => {
    const t = await task();
    const { waiting } = await heldTask(t, { waiting: "And May." });
    await t.onPage(async () => expect((await request(t.app).post(`/api/issues/${t.issueId}/handoff`).set("x-person", t.avery).send({})).status).toBe(200));
    expect(await activeHolds(t)).toEqual([]);
    await t.hold();
    t.working.push(t.drain());
    const next = await t.opened("the task's own agent works again");
    await expectSameConversation(t, next);
    expect(await t.delivered(waiting!.id)).toEqual([next]);
  });

  // Again the page is the measure: its own change to To do. The next run is for the person whose conversation it is, whoever sets it going.
  for (const road of ["the page", "the reopen route", "the page's short form"] as const) for (const [kind, by, of] of [["a cancelled stall", "Avery", "Avery"], ["a cancelled stall", "Blake", "Avery"],
    ["a cancelled stall", "Avery", "Blake"], ["two stalls in a row", "Avery", "Avery"], ["two stalls in a row", "Blake", "Avery"]] as const)
    scenario(`${by} sets Avery's task to To do by ${road}, held after ${kind} of ${of}'s turn: its own agent goes on in the same conversation, for ${of}`, async () => {
      const t = await task(), url = `/api/issues/${t.issueId}`;
      let waiting: string | undefined;
      if (kind === "a cancelled stall") waiting = (await heldTask(t, of === "Avery" ? { waiting: "And May." } : { ofBlake: true })).waiting?.id;
      else await expectHeldBy(t, (await stalledOnce(t)).second, "The run before it stalled too");
      const before = (await t.runs()).length;
      await t.onPage(async () => {
        const response = await (road === "the reopen route" ? request(t.app).post(`${url}/reopen`).send({})
          : request(t.app).patch(url).send({ status: "todo", ...(road === "the page" ? {} : { labels: { area: "north" } }) })).set("x-person", by === "Avery" ? t.avery : t.blake);
        expect(response.status, JSON.stringify(response.body)).toBe(200);
      });
      expect(await activeHolds(t)).toEqual([]);
      expect(await t.issue()).toMatchObject({ status: "todo", assigneeAgentId: t.agentId, unblockDescriptor: null, blockedTransitionAt: null });
      await t.hold();
      t.working.push(t.drain());
      const next = await t.opened("the task's own agent works again");
      await expectSameConversation(t, next);
      expect((await t.read(next)).responsibleUserId).toBe(of === "Avery" ? t.avery : t.blake);
      if (waiting) expect(await t.delivered(waiting)).toEqual([next]);
      expect(await t.runs()).toHaveLength(before + 1);
    });

  // In a sandbox the recovery of the stalled run's files leaves a hold of its own. Setting the task going ends the stall's hold and not
  // that one, so nothing starts, as after every cancelled run there. The next message still finds the conversation that was promised.
  for (const road of ["the page", "the reopen route"] as const) for (const writer of ["Avery", "Blake"] as const)
    scenario(`Avery's held task is set going by ${road} while the recovery of its files holds it too: ${writer}'s message ${writer === "Avery" ? "goes on in the same conversation" : "starts a new one"}`, async () => {
      const t = await task(), { run } = await heldTask(t), url = `/api/issues/${t.issueId}`;
      await filesSaved(t, run);
      await t.onPage(async () => {
        const response = await (road === "the page" ? request(t.app).patch(url).send({ status: "todo" }) : request(t.app).post(`${url}/reopen`).send({})).set("x-person", t.avery);
        expect(response.status, JSON.stringify(response.body)).toBe(200);
      });
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect(await t.runs()).toHaveLength(2);
      const next = await t.openTurn(writer === "Avery" ? t.avery : t.blake, "Please go on.");
      if (writer === "Avery") await expectSameConversation(t, next);
      else expect((await t.read(next)).nativeSessionId).not.toBe((await t.read(run)).nativeSessionId);
      // The task's history names every hold that the message settled, also the stall's own when it goes on from that one.
      const [ended] = await t.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, t.companyId),
        eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.cause, "stalled_conversation_kept")));
      const [settled] = await t.db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, t.companyId),
        eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.execution_recovery_settled")));
      expect((settled!.details as { recoveryActionIds: string[] }).recoveryActionIds.includes(ended!.id)).toBe(writer === "Avery");
      expect(await activeHolds(t)).toEqual([]);
    });

  scenario("a held task that a person reopens into the backlog stays held, and starts nothing", async () => {
    const t = await task();
    await heldTask(t);
    const reopen = (body: object) => t.onPage(async () => expect((await request(t.app).post(`/api/issues/${t.issueId}/reopen`).set("x-person", t.avery).send(body)).status).toBe(200));
    await reopen({ status: "backlog" });
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept" }]);
    expect(await t.runs()).toHaveLength(2);
    await reopen({});
    expect(await activeHolds(t)).toEqual([]);
    await t.hold();
    t.working.push(t.drain());
    await expectSameConversation(t, await t.opened("the task's own agent works again"));
  });

  scenario("a held task that a person took from its agent and checks out for another one goes on with that one", async () => {
    const t = await task(), other = await t.builder(), url = `/api/issues/${t.issueId}`;
    const { waiting } = await heldTask(t, { waiting: "And May.", waitingOf: t.blake });
    await t.onPage(async () => {
      for (const sent of [request(t.app).patch(url).send({ assigneeAgentId: null }), request(t.app).post(`${url}/checkout`).send({ agentId: other, expectedStatuses: ["blocked"] })]) {
        const response = await sent.set("x-person", t.avery);
        expect(response.status, JSON.stringify(response.body)).toBe(200);
      }
    });
    await expectHandedOver(t, other, 2, waiting!);
    await expectNotSaidAgain(t, waiting!.id);
  });

  /** Written, not lived: what the system leaves when it has put back the files of a stopped run whose box is kept. It is a second
   * record of the same run, settled at once, and it still counts as a hold (its fields are those of a round with a real Pi). */
  async function filesSaved(t: Task, run: string) {
    const files = { leaseId: randomUUID(), providerLeaseId: "box-1", descriptorSha256: "a".repeat(64), finalHostSha256: "c".repeat(64) };
    const [record] = await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
      ownerType: "system", cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${run}`, status: "resolved",
      outcome: "blocked", resolvedAt: new Date(), nextAction: "The run was stopped before it finished. Press Retry to start it again.",
      evidence: { runId: run, originalFailureCode: "run_stalled", continuationDelivery: "invalidated", workspaceRestoreFailure: "restore_failed",
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: run, replay: "blocked", actionOutcome: "unknown" },
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [files.leaseId] },
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: run, status: "recovered", stage: "saving_receipts",
          attempt: 1, attemptLimit: 6, requestIds: [], retryable: true } } }).returning();
    await t.db.insert(workspaceOperations).values({ companyId: t.companyId, issueId: t.issueId, heartbeatRunId: run, phase: "workspace_recovery",
      status: "succeeded", finishedAt: new Date(), metadata: { ...files, recoveryActionId: record!.id } });
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({ nativeWorkspaceSync: {
      schema: "paperclip.native-workspace-sync/v3", state: "finalized", baselineSha256: "b".repeat(64), workspaceId: randomUUID(), remoteCwd: "/work",
      resourceDisposition: null, ...files } })}::jsonb` }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, run)));
  }

  scenario("a turn that does not end after the interrupt is held; one message of its person goes on in the same conversation", async () => {
    const t = await task();
    const { run, waiting } = await heldTask(t, { waiting: "And May." });
    const next = await t.openTurn(t.avery, "Please go on.");
    await expectSameConversation(t, next);
    expect(await t.delivered(waiting!.id)).toEqual([next]);
    expect((await t.read(next)).contextSnapshot).toMatchObject({ previousRunId: run });
    expect(await activeHolds(t)).toEqual([]);
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("the page's own comment route leaves the hold to the message's run, also while the system still saves the stopped run's files", async () => {
    const t = await task();
    const { run } = await heldTask(t);
    await filesSaved(t, run);
    await t.hold();
    const message = await t.commentOnPage(t.avery, "Please go on.");
    t.working.push(t.drain());
    const next = await t.opened("the message's run has an open turn");
    await expectSameConversation(t, next);
    expect(await t.delivered(message.id)).toEqual([next]);
    expect(await t.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, t.companyId),
      eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.cause, "stalled_conversation_kept")))).toMatchObject([{ status: "resolved", outcome: "restored" }]);
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("a person who moves the held task themselves, with no message, still ends the hold", async () => {
    const t = await task();
    await heldTask(t);
    expect((await t.move(t.avery, "todo")).status).toBe(200);
    expect(await activeHolds(t)).toEqual([]);
  });

  for (const [what, cause, holds] of [["already holds the task", "native_continuation_requires_reconciliation", true],
    ["holds nothing", "run_reported_silent", false]] as const) scenario(`a board's record that names the stalled run and ${what} keeps its text and evidence`, async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    const theirs = await t.comment(t.blake, "And May.");
    await waitForCondition("Blake's message is steered into the turn", async () => (await t.read(run)).responsibleUserId === t.blake, 20_000);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    const text = { cause, nextAction: "Look at the build server first.", evidence: { runId: run, note: "It was slow all morning." } };
    const [record] = await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
      ownerType: "board", returnOwnerAgentId: t.agentId, fingerprint: `written:${run}`, status: "active", ...text }).returning();
    await t.workers();
    await Promise.all(t.working);
    expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    expect((await t.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.id, record!.id))))[0])
      .toMatchObject({ ...text, status: holds ? "active" : "cancelled" });
    // With a hold of its own or without one, the stop closes its run and gives back what was steered into the turn.
    expect((await t.db.select().from(nativeRunFinalizations).where(t.ofCoordinator(run)))[0]).toMatchObject({ phase: "terminal_failure", leaseOwner: null });
    expect((await t.read(run)).resultJson?.steeredWakeReleases).toHaveProperty(theirs.id);
    await t.agentComment("I have the numbers for March.");
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(2);
    const next = await t.openTurn(t.avery, "Please go on.");
    if (!holds) return expectSameConversation(t, next);
    // The other hold kept no point of this conversation, so nothing is taken for one.
    expect((await t.read(next)).nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe("thread/start:-");
  });

  scenario("the start after a stalled run goes on in its box, whichever server had settled that run, also when the provider says nothing of the files", async () => {
    const t = await task();
    const { run } = await heldTask(t);
    const [environment] = await t.db.insert(environments).values({ name: `Box ${run}`, driver: "sandbox" }).returning();
    const values = { companyId: t.companyId, environmentId: environment!.id, issueId: t.issueId, provider: "box", providerLeaseId: "kept-box" };
    // Written, not lived: the run's own lease becomes the box's, as the rescue of its files leaves it once the box has stopped.
    const ofStopped = and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, run));
    const [stopped] = await t.db.update(environmentLeases).set({ ...values, status: "expired", releasedAt: new Date(), cleanupStatus: "success" }).where(ofStopped).returning();
    await t.db.update(environmentLeases).set({ metadata: { remoteExecutionTermination: remoteTerminationReceipt(stopped!, { providerLeaseId: "kept-box", state: "stopped" }) } }).where(ofStopped);
    const [next] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "queued", responsibleUserId: t.avery,
      contextSnapshot: { issueId: t.issueId } }).returning();
    const [lease] = await t.db.insert(environmentLeases).values({ ...values, heartbeatRunId: next!.id, status: "active" }).returning();
    const { driverKind, nativeSessionId } = await t.read(run);
    expect(driverKind).toBe("pi_rpc");
    // Its own server writes the first code. One that began after the stop takes the files over, and that writes the second.
    for (const failureCode of ["run_stalled", "native_continuation_requires_reconciliation"]) {
      await t.db.update(nativeRunFinalizations).set({ failureCode, recoveryState: "blocked" }).where(t.ofCoordinator(run));
      expect.soft(await crashedTurn(t.db, { companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, sessionId: nativeSessionId!, runId: next!.id, context: { issueId: t.issueId },
        lease: lease as never, environment: environment as never, target: null, inspect: async () => ({ providerLeaseId: "kept-box", state: "active" }) as never }), failureCode).toBeNull();
    }
    await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, next!.id)));
  });

  scenario("the box of a stalled run is opened again for the run that goes on, on the proof of its stop and on nothing less", async () => {
    const t = await task();
    const { run } = await heldTask(t);
    const [environment] = await t.db.insert(environments).values({ name: `Box ${run}`, driver: "sandbox" }).returning();
    const remoteCwd = `/home/user/.paperclip-workspaces/${randomUUID()}`;
    const [lease] = await t.db.insert(environmentLeases).values({ companyId: t.companyId, environmentId: environment!.id, issueId: t.issueId,
      heartbeatRunId: run, status: "released", provider: "box", providerLeaseId: "kept-box", metadata: { remoteCwd } }).returning();
    // The next run's own way in: the server writes the saved commands of the stopped run back, then reads the Runner's state in the box.
    const previous = (await t.read(run)).runnerProfileJson!.nativeExecutionInput as unknown as NativeExecutionInput;
    const state = await readFile(join(t.stateDirectories.get(run)!, "runner", "runner-state.json"));
    const enter = async (box = "kept-box") => {
      const root = join(tmpdir(), t.companyId, randomUUID());
      (await loadNativeRunnerCheckpoint(t.db, previous.binding))!.restoreSessionDirectory(root);
      await rm(join(root, "runner"), { recursive: true, force: true });
      await restoreRemoteSuspendedRunnerCheckpoint({ db: t.db, execution: { ...previous, binding: { ...previous.binding, runId: randomUUID() } },
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", providerKey: "box", environmentId: environment!.id, leaseId: lease!.id, remoteCwd,
          runner: { execute: async () => ({ exitCode: 0, timedOut: false, stderr: "", stdout: state.toString("base64") }) },
          sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: box } } as never }, root);
      return JSON.parse(await readFile(join(root, "plugin-runner-state.json"), "utf8")) as Record<string, unknown>;
    };
    expect(await enter()).toMatchObject({ runId: run, lifecycle: "suspended" });
    const refused = "native_controller_recovery_missing_evidence:retained_sandbox_binding";
    await expect(enter("another-box")).rejects.toThrow(refused);
    const settlement = (await t.read(run)).resultJson!.stallTurnStop as { settlement: object };
    for (const change of [sql`jsonb_set(${heartbeatRuns.resultJson}, '{stallTurnStop,settlement,settled}', 'false')`,
      sql`${heartbeatRuns.resultJson} #- '{stallTurnStop,settlement}'`]) {
      await t.db.update(heartbeatRuns).set({ resultJson: change }).where(t.ofRun(run));
      await expect(enter()).rejects.toThrow(refused);
      await t.db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{stallTurnStop,settlement}', ${JSON.stringify(settlement.settlement)}::jsonb)` })
        .where(t.ofRun(run));
    }
    await t.db.update(nativeRunFinalizations).set({ leaseOwner: "a controller", leaseExpiresAt: sql`now() - interval '1 minute'` })
      .where(t.ofCoordinator(run));
    await expect(enter()).rejects.toThrow(refused);
  });

  /** Every record of the conversation of these runs (all runs so far): their rows and events, what the Runner's controller
   * and the backup saved for them, and the files in the session's own state directory. */
  async function conversationRecords(t: Task, only?: string[]) {
    const all = await t.runs(), runIds = only ?? all.map(run => run.id);
    const ids = sql.join(runIds.map(id => sql`${id}::uuid`), sql`, `);
    const directory = t.stateDirectories.get(t.first.id)!;
    const files = execFileSync("sh", ["-c", "cd \"$1\" && find . -type f -exec sha256sum {} + | sort -k2", "sh", directory], { encoding: "utf8" }).trim().split("\n");
    expect(files.length).toBeGreaterThan(1);
    return { runIds, files, runs: all.filter(run => runIds.includes(run.id)),
      events: [...await t.db.execute(sql`select run_id, count(*)::int as count, max(id)::text as last from heartbeat_run_events where company_id = ${t.companyId} and run_id in (${ids}) group by run_id order by run_id`)],
      checkpoints: [...await t.db.execute(sql`select to_jsonb(c) as part from native_runner_checkpoints c where company_id = ${t.companyId} and run_id in (${ids}) order by to_jsonb(c)::text`)],
      backups: [...await t.db.execute(sql`select to_jsonb(b) as backup from native_harness_backups b where company_id = ${t.companyId} and run_id in (${ids}) order by to_jsonb(b)::text`)] };
  }

  for (const after of ["a turn that did not end", "a second stall in a row"] as const)
    scenario(`an agent's comment on a task held after ${after} starts no run, and its person's message still continues the conversation`, async () => {
      const t = await task();
      if (after === "a turn that did not end") await heldTask(t);
      else {
        const { second } = await stalledOnce(t);
        await t.quiet(second, 31);
        await t.workers();
        await Promise.all(t.working);
        await t.drain();
      }
      const before = (await t.runs()).length;
      await t.agentComment("I have the numbers for March.");
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect(await t.runs()).toHaveLength(before);
      expect((await t.issue()).status).toBe("blocked");
      await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
    });

  for (const [ask, what] of [["resume", "comment that asks to go on"], ["status", "change of the task's status"], ["checkout", "checkout of the task"]] as const)
    scenario(`an agent's ${what} is refused after a second stall in a row, and its person's message still continues the conversation`, async () => {
      const t = await task();
      const { second } = await stalledOnce(t);
      await expectHeldBy(t, second, "The run before it stalled too");
      const refused = await t.asAgent(ask);
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect(await t.runs()).toHaveLength(ask === "checkout" ? 4 : 3); // The one that asked is a run of the task's own agent.
      expect(refused.status, JSON.stringify(refused.body)).toBe(409);
      expect(refused.body.error).toContain("A message from Avery continues it.");
      expect((await t.issue()).status).toBe("blocked");
      await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
    });

  scenario("the page, and an agent that asks to go on, name the person who continues a cancelled stall, also when the system has saved the run's files", async () => {
    const t = await task();
    const { run } = await heldTask(t);
    await filesSaved(t, run);
    const named = expect.stringContaining("A message from Avery continues it. A message from anyone else starts a new conversation");
    // A colleague has to read it before writing: another person's message ends the saved conversation.
    const page = await request(t.app).get(`/api/issues/${t.issueId}`).set("x-person", t.blake);
    expect(page.body.executionBlocker).toMatchObject({ runId: run, nextAction: named, canRetry: false, workspaceRepairRequired: false,
      workspaceRecovery: { status: "recovered", message: named } });
    const answers: Record<string, unknown> = {};
    for (const ask of ["resume", "status", "checkout"] as const) {
      const { status, body } = await t.asAgent(ask);
      answers[ask] = { status, error: body.error };
    }
    expect(answers).toEqual(Object.fromEntries(["resume", "status", "checkout"].map(ask => [ask, { status: 409, error: named }])));
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(3); // The one that asked for the checkout is a run of the task's own agent.
    expect((await t.issue()).status).toBe("blocked");
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  for (const kind of ["a cancelled stall", "two stalls in a row"] as const)
    scenario(`no agent with ordinary rights hands on, lets go of or reopens a task held after ${kind}, and its person's message still continues the conversation`, async () => {
      const t = await task();
      if (kind === "a cancelled stall") await heldTask(t);
      else await expectHeldBy(t, (await stalledOnce(t)).second, "The run before it stalled too");
      const before = (await t.runs()).length, answers: Record<string, unknown> = {};
      for (const way of OPENINGS) answers[way] = await t.openHold(way);
      const refused = { status: 409, error: expect.stringContaining("A message from Avery continues it.") };
      expect(answers).toEqual(Object.fromEntries(OPENINGS.map(way => [way, refused])));
      expect(await t.issue()).toMatchObject({ status: "blocked", assigneeAgentId: t.agentId });
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect((await t.runs()).length - before).toBe(OPENINGS.filter(way => way.includes("its own")).length); // Each of those asked from a run of the task's own agent.
      await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
    });

  scenario("an agent's checkout of the task that the second stall in a row overtakes does not open the held task", async () => {
    const t = await task();
    const { second } = await stalledOnce(t);
    // The decision that blocks the task takes a moment to be written, with the task's row locked: the agent still reads a working task.
    await t.db.execute(sql`create or replace function slow_block() returns trigger as $$ begin perform pg_sleep(1.5); return new; end $$ language plpgsql`);
    await t.db.execute(sql.raw(`create trigger slow_block before update on issues for each row when (new.id = '${t.issueId}' and new.company_id = '${t.companyId}'
      and old.status = 'in_progress' and new.status = 'blocked') execute function slow_block()`));
    await t.quiet(second, 31);
    t.working.push(t.workers());
    await waitForCondition("the decision is being written", async () => (await t.db.execute(sql`select 1 from pg_stat_activity
      where datname = current_database() and wait_event = 'PgSleep'`)).length > 0, 60_000);
    expect((await t.issue()).status).toBe("in_progress");
    const refused = await t.asAgent("checkout", ["todo", "in_progress", "blocked"]);
    await Promise.all(t.working);
    await t.db.execute(sql`drop trigger slow_block on issues`);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(refused.status, JSON.stringify(refused.body)).toBe(409);
    expect((await t.issue()).status).toBe("blocked");
    expect(await t.runs()).toHaveLength(4); // The one that asked is a run of the task's own agent.
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  for (const sender of ["agent", "same person", "different person", "unlinked sender", "deleted agent comment"] as const)
    scenario(`a second comment joins the held message after admission and before dispatch: ${sender}`, async () => {
      const t = await task();
      await heldTask(t);
      const message = await t.commentOnPage(t.avery, "Please go on.");
      // The admitted run still waits for a controller and takes this comment with it.
      const extra = await t.onPage(() => sender === "agent" || sender === "deleted agent comment" ? t.agentComment("I have the numbers for March.")
        : sender === "same person" ? t.comment(t.avery, "Check May.")
        : t.channelComment("Check May.", sender === "different person" ? t.blake : null));
      // A deletion before claim is filtered by the queue. Race it after claim instead,
      // while both ids still travel in the receipt that the controller will check.
      if (sender === "deleted agent comment") await t.db.execute(sql.raw(`
        create function remove_late_comment() returns trigger language plpgsql as $$ begin
          update issue_comments set deleted_at = now() where company_id = '${t.companyId}' and issue_id = '${t.issueId}' and id = '${extra.id}';
          return new;
        end $$;
        create trigger remove_late_comment after update of status on heartbeat_runs for each row
          when (new.company_id = '${t.companyId}' and old.status = 'queued' and new.status = 'running') execute function remove_late_comment();
      `));
      await t.hold();
      t.working.push(t.drain());
      const next = await t.opened("the message's run has an open turn").finally(async () => {
        if (sender === "deleted agent comment") await t.db.execute(sql.raw("drop trigger remove_late_comment on heartbeat_runs; drop function remove_late_comment()"));
      });
      expect(await t.delivered(message.id)).toEqual([next]);
      expect(queuedCommentIdsFromRunContext((await t.read(next)).contextSnapshot)).toEqual([message.id, extra.id]);
      if (sender === "agent" || sender === "same person") await expectSameConversation(t, next);
      else {
        expect((await t.read(next)).nativeSessionId).not.toBe(t.first.nativeSessionId);
        expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe("thread/start:-");
      }
    });

  scenario("a coordinator that another writer holds for long does not keep the stopped run's task from its release", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    await t.db.transaction(async tx => {
      await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(t.ofCoordinator(run)).for("update");
      t.working.push(t.workers());
      await waitForCondition("the cancelled run released its task", async () =>
        (await t.read(run)).status === "cancelled" && (await t.issue()).executionRunId !== run, 30_000);
    });
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  scenario("a writer that has the stopped run's row and then needs its coordinator does not meet the stop's settlement in a deadlock", async () => {
    const t = await task();
    const { run } = await heldTask(t);
    // The settlement has its work still to do: the hold as it is before the saved point is pinned.
    await t.db.update(issueRecoveryActions).set({ cause: "stalled_stop_unsettled", evidence: sql`${issueRecoveryActions.evidence} - 'stalledConversation'` })
      .where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.status, "active")));
    const settle = () => settleStalledHold(t.db, { companyId: t.companyId, runId: run });
    let settling: Promise<string> | undefined;
    await t.db.transaction(async tx => {
      const [writer] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(heartbeatRuns).where(t.ofRun(run)).for("update");
      // As the end of the run's executor calls it, and a later server's pass over the saved messages.
      let over = false;
      settling = settle().then(() => "settled", (error: Error) => String(error.cause ?? error)).finally(() => { over = true; });
      // It needs the row that this writer has. So it gives up and leaves the hold for later, or it stands behind the writer with the coordinator in hand.
      await waitForCondition("the settlement met the writer", async () => over || (await t.db.execute(sql`select 1 from pg_stat_activity
        where datname = current_database() and ${writer!.pid} = any(pg_blocking_pids(pid))`)).length > 0, 30_000);
      expect(over, "the settlement must not wait for the run with the coordinator in hand").toBe(true);
      await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(t.ofCoordinator(run)).for("update");
      expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled" }]);
    });
    expect(await settling).toBe("settled");
    await settle();
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept" }]);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  for (const [when, refusal] of [["with the decision to stop it", "native_result_stop_pending"], ["after its cancellation", "native_result_run_cancelled"],
    ["with the decision to stop it, and after its person pressed Stop too,", "native_result_stop_pending"],
    ["as its turn ends by itself during that decision", null]] as const)
    scenario(`a result that reaches a stalled run ${when} is refused, and one message goes on in the same conversation`, async () => {
      const t = await task();
      let run: string, outcome: Promise<string> | null;
      const land = () => lateResult(t, run).then(() => "accepted", (error: Error) => error.message);
      if (when === "after its cancellation") {
        run = (await heldTask(t)).run;
        outcome = land();
      } else {
        run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
        await t.quiet(run, 31);
        await t.workers();
        await t.quiet(run, 2);
        // The decision takes a moment to be written, with the run's row locked: what comes meanwhile is next in line for it, before the cancellation.
        await t.db.execute(sql`create or replace function slow_decision() returns trigger as $$ begin perform pg_sleep(${sql.raw(when.includes("pressed Stop") ? "5" : "1.5")}); return new; end $$ language plpgsql`);
        await t.db.execute(sql.raw(`create trigger slow_decision before update on heartbeat_runs for each row when (new.id = '${run}'
          and old.result_json #> '{stallTurnStop,cancelAttempts}' is null and new.result_json #> '{stallTurnStop,cancelAttempts}' is not null) execute function slow_decision()`));
        t.working.push(t.workers());
        await waitForCondition("the decision is being written", async () => (await t.db.execute(sql`select 1 from pg_stat_activity
          where datname = current_database() and wait_event = 'PgSleep'`)).length > 0, 30_000);
        if (when.includes("pressed Stop")) {
          const inLine = (count: number) => waitForCondition(`${count} writers stand in line`, async () => (await t.db.execute(sql`select 1 from pg_stat_activity
            where datname = current_database() and cardinality(pg_blocking_pids(pid)) > 0 having count(*) filter (where query ilike '%personStop%') = 1 and count(*) = ${count}`)).length > 0, 5_000);
          t.working.push(t.stop(run, t.avery));
          await inLine(1);
          outcome = land();
          await inLine(2);
        } else outcome = refusal ? land() : null;
        if (!refusal) await t.endTurn(await turnOf(t, run));
      }
      const refused = await outcome;
      await Promise.all(t.working);
      if (when !== "after its cancellation") await t.db.execute(sql`drop trigger slow_decision on heartbeat_runs`);
      if (when.includes("pressed Stop")) expect((await t.read(run)).resultJson).toMatchObject({ personStop: { userId: t.avery } });
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
      expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept" }]);
      await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
      expect(await t.runs()).toHaveLength(3);
      expect(refused).toBe(refusal);
      expect((await t.db.select().from(nativeRunFinalizations).where(t.ofCoordinator(run)))[0]).toMatchObject({ phase: "terminal_failure", resultId: null });
    });

  scenario("a setting of the agent that changed while its task was held does not cost the conversation", async () => {
    const t = await task();
    await heldTask(t);
    const own = and(eq(agents.companyId, t.companyId), eq(agents.id, t.agentId));
    const [agent] = await t.db.select().from(agents).where(own);
    await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, env: { REGION: { type: "plain", value: "north" } } } }).where(own);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  scenario("a changed delivery receipt cannot give a held conversation to a different batch of messages", async () => {
    const t = await task();
    await heldTask(t);
    // The page admits the message. Before the controller starts it the receipt no longer agrees with the admitted input.
    const message = await t.commentOnPage(t.avery, "Please go on.");
    const [next] = await t.delivered(message.id);
    const [other] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
      authorType: "user", authorUserId: t.blake, body: "Check June." }).returning();
    const changed = await t.db.update(issueRecoveryActions).set({
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{freshContinuation,keptCheckpoint,wake,ids}', ${JSON.stringify([other!.id])}::jsonb)`,
    }).where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId),
      eq(issueRecoveryActions.status, "resolved"), sql`${issueRecoveryActions.evidence} #>> '{explicitUserContinuation,runId}' = ${next!}`))
      .returning({ id: issueRecoveryActions.id });
    expect(changed).toHaveLength(1);
    const before = await t.opens();
    await t.drain();
    expect((await t.read(next!)).status).not.toBe("queued");
    expect((await t.opens()).slice(before.length)).not.toContain(`thread/resume:${t.thread}`);
  });

  scenario("another person's message after a stall hold does not go on in the first person's conversation", async () => {
    const t = await task();
    await heldTask(t);
    expect((await activeHolds(t))[0]!.nextAction).toContain("A message from Avery continues it. A message from anyone else starts a new conversation in its place, "
      + "and this one can't be continued after that.");
    const before = await conversationRecords(t);
    const next = await t.openTurn(t.blake, "Please go on.");
    expect((await t.read(next)).nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe("thread/start:-");
    expect(await t.newSessionLine(next)).toBe(true);
    // The thread says why, and promises no way back: the new conversation takes the old one's place on the task.
    const reason = async () => (await t.db.select({ metadata: issueComments.metadata }).from(issueComments).where(and(eq(issueComments.companyId, t.companyId),
      eq(issueComments.issueId, t.issueId), sql`${issueComments.metadata}->>'sourceRunId' = ${next}`)))[0]?.metadata?.sections?.[0]?.rows?.find(row => row.label === "Reason") as { value: string } | undefined;
    await waitForCondition("the thread names the reason", async () => Boolean(await reason()), 20_000);
    expect((await reason())!.value).toBe("this message is from someone other than the person the stopped run was working for (Avery)");
    // It is so: the first person's next message does not reach the old conversation.
    expect((await t.stop(next, t.blake)).status).toBe(200);
    await Promise.all(t.working);
    const back = await t.openTurn(t.avery, "And now?");
    expect((await t.read(back)).nativeSessionId).not.toBe(t.first.nativeSessionId);
    // Only the task's pointer moved: every record of the old conversation is as it was.
    expect(await conversationRecords(t, before.runIds)).toEqual(before);
  });

  scenario("a message that a person's Stop gave back during the stall's interrupt reaches no run", async () => {
    const t = await task();
    // The provider takes its time to end the interrupted turn, so the person's Stop lands in between.
    const run = await t.openTurn(t.avery, "Check April too.", ["--interrupt-terminal-delay-ms", "3000"]);
    const steered = await t.comment(t.avery, "And May.");
    await t.handBack([steered.id]);
    await t.quiet(run, 31);
    await t.workers();
    expect((await t.read(run)).resultJson).toMatchObject({ stallTurnStop: { interrupt: { state: "acknowledged" } } });
    expect((await t.stop(run, t.avery)).status).toBe(200);
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    // It is a stopped turn, not a stalled one: her message is in her input box, and nothing goes on by itself.
    expect((await t.read(run)).resultJson).toMatchObject({ personStop: { userId: t.avery, returned: [steered.id] } });
    expect(await t.runs()).toHaveLength(2);
    expect(await t.issue()).toMatchObject({ status: "in_progress" });
    // The next turn stalls. The run that goes on from it does not bring her message back either.
    const later = await t.openTurn(t.avery, "Only June, please.");
    await t.quiet(later, 31);
    await t.hold();
    t.working.push(t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
    expect(await t.delivered(steered.id)).toEqual([]);
    for (const { id } of (await t.runs()).slice(2))
      expect((await t.read(id)).resultJson?.queuedSteeringAcknowledgements ?? {}).not.toHaveProperty(steered.id);
  });

  for (const hangs of [false, true]) scenario(`a person's answer that Pi gave back unread goes with the next run, ${hangs ? "once their message opens the held task" : "which starts by itself"}`, async () => {
    const t = await task();
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, createdByAgentId: t.agentId, kind: "ask_user_questions",
      status: "pending", title: "Month", sourceRunId: t.first.id, payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single",
        options: [{ id: "month-may", label: "May" }, { id: "month-june", label: "June" }] }] } }).returning();
    const run = await t.openTurn(t.avery, "Check April too.", hangs ? ["--accept-interrupt-without-terminal"] : []);
    const delivery = async () => (await t.db.select().from(issueQuestionResponseDeliveries).where(and(eq(issueQuestionResponseDeliveries.companyId, t.companyId),
      eq(issueQuestionResponseDeliveries.interactionId, card!.id))))[0];
    const answered = await request(t.app).post(`/api/issues/${t.issueId}/interactions/${card!.id}/respond`).set("x-person", t.avery)
      .send({ answers: [{ questionId: "month", optionIds: ["month-may"] }] });
    expect(answered.status, JSON.stringify(answered.body)).toBe(200);
    await waitForCondition("the answer is steered into the turn", async () => (await delivery())?.status === "reserved", 20_000);
    expect(await delivery()).toMatchObject({ deliveryMode: "steered", targetRunId: run });
    await t.handBack([card!.id]);
    let next: string;
    if (hangs) {
      await t.quiet(run, 31);
      await t.workers();
      await waitForCondition("Pi's hand-back is saved", async () => (await delivery())?.status === "fallback_queued", 20_000);
      await t.quiet(run, 2);
      await t.workers();
      await Promise.all(t.working);
      expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect(await t.runs()).toHaveLength(2);
      next = await t.openTurn(t.avery, "Please go on.");
    } else next = await stallsAndGoesOn(t, run);
    await expectSameConversation(t, next);
    // The turn itself has it, as an answer that no Stop holds back.
    const opening = (await t.eventsOf(next)).filter(event => event.eventType === "turn.submitted").map(event => JSON.stringify(event.payload)).join();
    expect(opening).toContain(card!.id);
    expect(opening).toContain("month-may");
    if (hangs) { // The message has this turn. The answer waits for one of its own, this turn is told so, and then it comes, once.
      expect(opening).toContain(ANSWER_COMES_NEXT);
      await t.endTurn(((await t.eventsOf(next)).find(event => event.eventType === "turn.accepted")!.payload as { prpEvent: { turnId: string } }).prpEvent.turnId);
      await waitForCondition("the answer's own turn", async () => { await t.workers(); await t.drain(); return (await t.runs()).length > 3; }, 60_000);
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      const own = (await t.runs())[3]!;
      expect(own).toMatchObject({ status: "succeeded", responsibleUserId: t.avery, contextSnapshot: { interactionId: card!.id } });
      expect(await delivery()).toMatchObject({ status: "delivered", heldAt: null, targetRunId: own.id });
      expect(await t.runs()).toHaveLength(4);
      return;
    }
    expect(await delivery()).toMatchObject({ status: "delivered", heldAt: null, targetRunId: next });
    expect(await t.runs()).toHaveLength(3);
  });

  /** A card of the run's open turn, and what its person sends to end it. */
  async function cardOf(t: Task, run: string, kind = "ask_user_questions") {
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, createdByAgentId: t.agentId, kind, status: "pending",
      title: "Month", sourceRunId: run, payload: kind === "request_confirmation" ? { version: 1, prompt: "Send the report?", supersedeOnUserComment: true }
        : { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", options: [{ id: "month-may", label: "May" }, { id: "month-june", label: "June" }] }] } }).returning();
    const url = `/api/issues/${t.issueId}`;
    const send = async (path: string, body: object) => {
      const response = await request(t.app).post(`${url}/${path}`).set("x-person", t.avery).send(body);
      expect([200, 201], JSON.stringify(response.body)).toContain(response.status);
      return (await t.db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, t.companyId), eq(issueThreadInteractions.id, card!.id))))[0]!;
    };
    return { act: (action: string, body: object) => send(`interactions/${card!.id}/${action}`, body), write: (body: string) => send("comments", { body }),
      answer: () => send(`interactions/${card!.id}/respond`, { answers: [{ questionId: "month", optionIds: ["month-may"] }] }) };
  }

  scenario("a card gives its turn the full time again from the moment it ends, however it ends", async () => {
    const t = await task();
    const run = await t.openTurn();
    type Card = Awaited<ReturnType<typeof cardOf>>;
    const ends: Array<[string, string, (card: Card) => Promise<{ status: string }>]> = [
      ["answered", "ask_user_questions", card => card.answer()],
      ["cancelled", "ask_user_questions", card => card.act("cancel", {})],
      ["cancelled", "ask_user_questions", card => card.act("skip", {})],
      ["accepted", "request_confirmation", card => card.act("accept", {})],
      ["rejected", "request_confirmation", card => card.act("reject", { reason: "Not yet." })],
      ["expired", "request_confirmation", card => card.write("Wait for May first.")],
    ];
    for (const [status, kind, end] of ends) {
      const card = await cardOf(t, run, kind);
      await t.quiet(run, 100);
      await t.workers();
      expect(await t.read(run)).toMatchObject(running);
      expect((await end(card)).status).toBe(status);
      await t.workers();
      expect((await t.read(run)).resultJson?.stallTurnStop, `once the card is ${status}`).toBeUndefined();
    }
    await t.quiet(run, 29);
    await t.workers();
    expect(await t.read(run)).toMatchObject(running);
    // An answer is no progress of the turn: one that hangs all the same is stopped a full limit later.
    await t.quiet(run, 2);
    await t.workers();
    expect((await t.read(run)).resultJson).toMatchObject({ stallTurnStop: { interrupt: { state: expect.any(String) } } });
  });

  scenario("the watchdog comes back by itself one full limit after the answer to a card", async () => {
    const t = await task(), minutes = 0.1;
    const run = await t.openTurn(), card = await cardOf(t, run);
    await t.quiet(run, 100);
    const { resolvedAt } = await card.answer() as { resolvedAt: Date };
    process.env.PAPERCLIP_STALLED_RUN_STOP_MINUTES = String(minutes);
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    try {
      await t.startServer().registerActiveRunSilenceWork(coordinator, () => true).ready;
      await waitForCondition("the watchdog stopped the turn", async () => Boolean((await t.read(run)).resultJson?.stallTurnStop), 20_000);
    } finally {
      delete process.env.PAPERCLIP_STALLED_RUN_STOP_MINUTES;
      await coordinator.stop();
    }
    const { requestedAt } = (await t.read(run)).resultJson!.stallTurnStop as { requestedAt: string };
    const waited = Date.parse(requestedAt) - resolvedAt.getTime();
    expect(waited).toBeGreaterThanOrEqual(minutes * 60_000);
    expect(waited).toBeLessThan(minutes * 60_000 + 10_000);
  });

  /** What the task's thread says after these words of its person, and in whose name. */
  const saidSince = async (t: Task, body = "Check April too.") => {
    const rows = await t.db.select().from(issueComments).where(and(eq(issueComments.companyId, t.companyId), eq(issueComments.issueId, t.issueId)))
      .orderBy(asc(issueComments.createdAt));
    return rows.slice(rows.findIndex(row => row.body === body) + 1).map(row => [row.authorType, row.body]);
  };
  const STOPPED = "This turn made no progress for 30 minutes, so Paperclip stopped it.", GOES_ON = `${STOPPED} The work goes on in the same conversation.`;
  for (const [how, options, words] of [[" with Pi's one word", [], []], [" after some words of the agent", ["--after-words"], [["agent", "March adds up."]]], [" with no reply", ["--no-reply"], []],
    [" as interrupted", ["--as-interrupted"], []], [" in failure", ["--fail-turn-on-interrupt"], []]] as const)
    scenario(`the thread says in Paperclip's name what became of a stalled turn that ended${how}, and how the task goes on`, async () => {
      const t = await task();
      const next = await stallsAndGoesOn(t, await t.openTurn(t.avery, "Check April too.", [...options]));
      expect(await saidSince(t)).toEqual([...words, ["system", GOES_ON]]);
      if (options.length && !words.length) return;
      // Pi says the same at a second stall. Then the task waits, and the thread names the person who goes on.
      await t.quiet(next, 31);
      await t.workers();
      await Promise.all(t.working);
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect(await saidSince(t)).toEqual([...words, ["system", GOES_ON], ["system", `${STOPPED} The run before it stalled too, so no further run starts by itself. `
        + "The conversation is saved. A message from Avery continues it. A message from anyone else starts a new conversation in its place, and this one can't be continued after that."]]);
      expect(await t.runs()).toHaveLength(3);
      // A person's own Stop looks as before.
      const last = await t.openTurn(t.avery, "Only May, please.", [...options]);
      expect((await t.stop(last, t.avery)).status).toBe(200);
      await Promise.all(t.working);
      expect(await saidSince(t, "Only May, please.")).toEqual([["agent", words.length ? "March adds up.\n\nStopped." : "Stopped."]]);
    });

  scenario("the thread says how long a tool call was quiet, and what a cancelled stall's hold says", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.tool("started", "build-1");
    await waitForCondition("the tool call is open", async () => (await t.toolEvents(run)).length === 1);
    await t.quiet(run, 121);
    await t.workers();
    expect(await saidSince(t)).toEqual([]); // Not yet: the turn still has time to end.
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    const [hold] = await activeHolds(t);
    // The hold's own text, word for word: so the page can leave out of the one what the other is showing.
    expect(hold!.nextAction).toBe("This turn made no progress for 120 minutes, so Paperclip stopped it. A tool call without any reported output for that long counts as stalled. "
      + "Its conversation is saved. A message from Avery continues it. A message from anyone else starts a new conversation in its place, and this one can't be continued after that.");
    expect(await saidSince(t)).toEqual([["system", hold!.nextAction]]);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
    expect((await saidSince(t)).filter(([author]) => author === "system")).toHaveLength(1);
  });

  scenario("a steered message that Pi gave back before it hung waits in one place, and one run takes it", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    const steered = await t.comment(t.avery, "And May.");
    await waitForCondition("the message is steered into the turn", async () =>
      Object.keys(((await t.read(run)).resultJson?.queuedSteeringAcknowledgements ?? {}) as object).includes(steered.id), 20_000);
    await t.handBack([steered.id]);
    await t.quiet(run, 31);
    await t.workers();
    const waiting = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
      eq(agentWakeupRequests.agentId, t.agentId)))).filter(wake => ["queued", "deferred_issue_execution"].includes(wake.status)
        && queuedCommentIdsFromWakePayload(wake.payload).includes(steered.id)).map(wake => wake.id);
    await waitForCondition("Pi's hand-back is saved", async () => (await waiting()).length === 1, 20_000);
    const saved = await waiting();
    // The turn does not end, so the run is cancelled.
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    expect(await waiting()).toEqual(saved);
    const next = await t.openTurn(t.avery, "Please go on.");
    await expectSameConversation(t, next);
    expect(await waiting()).toEqual([]);
    expect(await t.delivered(steered.id)).toEqual([next]);
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("a message that a person's Stop gave back and that they send again gets its run, with the switch off as well", async () => {
    const t = await task({ switchedOn: false });
    const run = await t.openTurn();
    const steered = await t.comment(t.avery, "And May.");
    await t.handBack([steered.id]);
    expect((await t.stop(run, t.avery)).status).toBe(200);
    await Promise.all(t.working);
    expect((await t.read(run)).resultJson).toMatchObject({ personStop: { userId: t.avery, returned: [steered.id] } });
    // The page puts its text back into the input box, and Send makes a new message of it.
    await t.hold();
    const again = await t.commentOnPage(t.avery, "And May.");
    t.working.push(t.drain());
    const next = await t.opened("the run of the message that was sent again has an open turn");
    await expectSameConversation(t, next);
    expect(await t.delivered(again.id)).toEqual([next]);
    expect(await t.delivered(steered.id)).toEqual([]);
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("a restart after the next run was admitted and before it started: that one run goes on", async () => {
    const t = await task();
    const run = await t.openTurn();
    await t.quiet(run, 31);
    // From here this server starts no run: it is about to go.
    closeProcessRunAdmission();
    await t.workers();
    await waitForCondition("the next run is admitted", async () => (await t.runs())[2]?.status === "queued", 30_000);
    await t.hold();
    resetProcessRunAdmissionForTests();
    t.working.push(t.workers(), t.workers());
    await expectSameConversation(t, await t.opened("the admitted run's turn is open"));
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("a restart after the interrupted turn settled and before the next run was admitted: one run follows", async () => {
    const t = await task();
    const run = await t.openTurn();
    await t.quiet(run, 31);
    // The server goes at the moment it would admit the run: its insert never commits.
    await t.db.execute(sql`create or replace function server_goes() returns trigger as $$ begin raise exception 'the server went away'; end $$ language plpgsql`);
    await t.db.execute(sql.raw(`create trigger server_goes before insert on heartbeat_runs for each row when (new.agent_id = '${t.agentId}') execute function server_goes()`));
    try {
      await t.workers();
      expect((await t.read(run)).resultJson).toMatchObject({ stallTurnStop: { interrupt: { state: "acknowledged" } } });
      await waitForCondition("the interrupted run ended", async () => (await t.read(run)).status === "succeeded", 30_000);
      await Promise.all(t.working);
    } finally { await t.db.execute(sql`drop trigger server_goes on heartbeat_runs`); }
    expect(await t.runs()).toHaveLength(2);
    expect((await t.issue()).status).toBe("in_progress");
    await t.hold();
    // The next server starts later than any wait of the one that went.
    await t.db.update(agentWakeupRequests).set({ claimedAt: sql`${agentWakeupRequests.claimedAt} - interval '10 minutes'`,
      updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '10 minutes'` }).where(and(
        eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId)));
    t.working.push(t.workers(), t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("a stalled turn that failed, and whose next run then got lost on the way, leaves its task to the board", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--fail-turn-on-interrupt"]);
    await t.quiet(run, 31);
    // Its admission fails when the stalled run ends. Written, not lived: the owed run is then given up for a reason of its own.
    await t.db.execute(sql`create or replace function not_admitted() returns trigger as $$ begin raise exception 'the run is not admitted'; end $$ language plpgsql`);
    await t.db.execute(sql.raw(`create trigger not_admitted before insert on heartbeat_runs for each row when (new.agent_id = '${t.agentId}') execute function not_admitted()`));
    try {
      await t.workers();
      await waitForCondition("the interrupted run failed", async () => (await t.read(run)).status === "failed", 30_000);
      await Promise.all(t.working);
      expect(await t.issue()).toMatchObject({ status: "in_progress" });
      const given = await t.db.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.companyId, t.companyId),
        eq(agentWakeupRequests.status, "queued"), sql`${agentWakeupRequests.payload}->>'continuationIdempotencyKey' = ${`stalled-turn:${run}`}`)).returning();
      expect(given).toHaveLength(1);
    } finally { await t.db.execute(sql`drop trigger not_admitted on heartbeat_runs`); }
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(2);
    expect(await t.issue()).toMatchObject({ status: "blocked" });
    expect(await activeHolds(t)).toMatchObject([{ cause: "stranded_assigned_issue", ownerType: "board" }]);
  });

  scenario("a message that comes while the held run is still ending goes on in the same conversation too", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    await t.workers();
    // Not waited for: the run's executor, which still closes its session.
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
    expect(await t.runs()).toHaveLength(3);
  });

  scenario("a stalled turn of a provider that is not Pi is cancelled and held, and one message goes on in the same conversation", async () => {
    const t = await task({ provider: "codex" });
    const run = await t.openTurn();
    await t.quiet(run, 31);
    await t.workers();
    await Promise.all(t.working);
    expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(2);
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept" }]);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  scenario("a Runner that is slow to close after the stopped turn still saves the conversation, and one message goes on in it", async () => {
    const t = await task({ provider: "codex" });
    const run = await t.openTurn();
    await t.quiet(run, 31);
    const runner = runnerOf(run), stopping = t.workers();
    // The Runner's process stands still from the end of the turn, for longer than the runtime waits for its close, as on a busy server.
    await waitForCondition("the cancellation's interrupt ended the turn", async () => (await t.eventsOf(run)).some(event => event.eventType === "turn.interrupted"), 30_000);
    process.kill(runner, "SIGSTOP");
    setTimeout(() => { try { process.kill(runner, "SIGCONT"); } catch { /* it is gone */ } }, 1_500); // test-budget:allow-sleep: a real process stands still, for longer than the runtime waits for its close
    await stopping;
    await Promise.all(t.working);
    expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled", resultJson: { stallTurnStop: { settlement: { settled: true } } } });
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept" }]);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  scenario("a hold with no saved point says so, and a message starts a new conversation", async () => {
    const t = await task({ firstRun: false });
    const run = await t.openTurn(t.avery, "Check April.", ["--accept-interrupt-without-terminal"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    const [hold] = await activeHolds(t);
    expect(hold).toMatchObject({ cause: "stalled_conversation_kept", nextAction: expect.stringContaining("has no saved point") });
    expect(hold!.nextAction).toContain("The next message starts a new conversation.");
    expect(hold!.nextAction).not.toContain("continue");
    const next = await t.openTurn(t.avery, "Please go on.");
    expect((await t.read(next)).nativeSessionId).not.toBe((await t.read(run)).nativeSessionId);
    expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe("thread/start:-");
  });

  for (const locked of [false, true])
  scenario(`a task's first run that finished a good turn before it hung has a point, and one message goes on from it${locked ? ", also when the task's record is locked at first" : ""}`, async () => {
    const t = await task({ firstRun: false });
    const run = await t.openTurn(t.avery, "Check April.", ["--accept-interrupt-without-terminal"]);
    // Written, not lived: this provider cannot run a second turn of its own in one run, so the run's record gets the end of
    // an earlier turn as the runner appends it. The hung turn, the stop, the saved point and the next run are real.
    await t.db.transaction(async tx => {
      await append(t, tx, run, "turn.completed", { turnId: "earlier-turn" });
      await append(t, tx, run, "turn.accepted");
    });
    // The server can go at any moment after the proof, and with it the parameters of this session. So the proof is never saved without the conversation.
    await t.db.execute(sql.raw(`create or replace function proof_alone() returns trigger as $$ begin
      if not exists (select 1 from agent_task_sessions where company_id = new.company_id and task_key = '${t.issueId}' and last_run_id = new.id) then
        raise exception 'the proof was saved, and the conversation was not'; end if; return null; end $$ language plpgsql`));
    await t.db.execute(sql.raw(`create constraint trigger proof_alone after update on heartbeat_runs deferrable initially deferred for each row
      when (new.id = '${run}' and new.result_json #>> '{stallTurnStop,settlement,settled}' = 'true') execute function proof_alone()`));
    // Another writer has the row for longer than the server waits for a lock, once. A sequence keeps its count when the write rolls back.
    if (locked) await t.db.execute(sql.raw(`create sequence lock_waits; create function locked_once() returns trigger as $$ begin
      if nextval('lock_waits') = 1 then raise exception 'canceling statement due to lock timeout' using errcode = '55P03'; end if; return new; end $$ language plpgsql;
      create trigger locked_once before update on agent_task_sessions for each row when (new.last_run_id = '${run}') execute function locked_once()`));
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    try { await t.workers(); } finally {
      await t.db.execute(sql`drop trigger proof_alone on heartbeat_runs`);
      if (locked) await t.db.execute(sql.raw("drop trigger locked_once on agent_task_sessions; drop function locked_once(); drop sequence lock_waits"));
    }
    await Promise.all(t.working);
    expect((await t.read(run)).resultJson).toMatchObject({ stallTurnStop: { settlement: { settled: true } } });
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept", nextAction: expect.stringContaining("A message from Avery continues it.") }]);
    const next = await t.openTurn(t.avery, "Please go on.");
    expect((await t.read(next)).nativeSessionId).toBe((await t.read(run)).nativeSessionId);
    expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toMatch(/^thread\/resume:/);
    expect(await t.newSessionLine(next)).toBe(false);
  });

  scenario("a stop that does not settle is tried three times, and then the board has a hold", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    // The run's end cannot be saved.
    await t.db.execute(sql`create or replace function no_end() returns trigger as $$ begin raise exception 'the end cannot be saved'; end $$ language plpgsql`);
    await t.db.execute(sql.raw(`create trigger no_end before update on heartbeat_runs for each row when (new.id = '${run}' and new.status = 'cancelled') execute function no_end()`));
    const attempts = async () => ((await t.read(run)).resultJson?.stallTurnStop as { cancelAttempts?: string[] }).cancelAttempts?.length ?? 0;
    try {
      await t.quiet(run, 31);
      await t.workers();
      await t.quiet(run, 2);
      for (const tried of [1, 2, 3]) {
        await t.workers();
        await t.workers();
        expect(await attempts()).toBe(tried);
        await t.quiet(run, 6);
      }
      for (let i = 0; i < 2; i++) { await t.workers(); await t.quiet(run, 60); }
      expect(await attempts()).toBe(3);
      expect(await t.read(run)).toMatchObject({ status: "running" });
      expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled", ownerType: "board" }]);
      expect(await t.runs()).toHaveLength(2);
    } finally { await t.db.execute(sql`drop trigger no_end on heartbeat_runs`); }
  });

  scenario("a cancellation that failed, and a turn that then ends by itself: the hold goes, and the task goes on by itself", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    // The stop is decided, and the cancellation after it cannot be saved.
    await t.db.execute(sql`create or replace function no_cancellation() returns trigger as $$ begin raise exception 'the cancellation cannot be saved'; end $$ language plpgsql`);
    await t.db.execute(sql.raw(`create trigger no_cancellation before update on heartbeat_runs for each row when (new.id = '${run}'
      and old.result_json #> '{stallTurnStop,cancelAttempts}' is not null and new.result_json ? 'startupCancellation'
      and new.result_json #> '{stallTurnStop,cancelFailedAt}' is null) execute function no_cancellation()`));
    try { await t.workers(); } finally { await t.db.execute(sql`drop trigger no_cancellation on heartbeat_runs`); }
    const stopped = await t.read(run);
    expect(stopped.status).toBe("running");
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled" }]);
    await t.hold();
    await t.endTurn((stopped.resultJson?.stallTurnStop as { turnId: string }).turnId);
    await waitForCondition("the run ended by itself", async () => (await t.read(run)).status !== "running", 30_000);
    t.working.push(t.workers(), t.workers());
    await expectSameConversation(t, await t.opened("the next run's turn is open"));
    expect(await activeHolds(t)).toEqual([]);
    expect(await t.runs()).toHaveLength(3);
  });

  for (const [when, sent, runner] of [["before its stop is on record", null, "goes too"], ["before its stop is sent", "pending", "goes too"],
    ["before its stop is sent", "pending", "lives on"], ["one of several server processes, before its stop is sent", "pending", "goes too"],
    ["before its end is saved", "acknowledged", "goes too"]] as const)
    scenario(`a server that goes while it cancels a stalled run, ${when}: the next one ends the run and promises nothing (its Runner ${runner})`, async () => {
      const t = await task();
      const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
      await t.quiet(run, 31);
      await t.workers();
      await t.quiet(run, 2);
      // The decision to cancel is saved, and nothing after it.
      await t.db.execute(sql`create or replace function server_goes() returns trigger as $$ begin raise exception 'the server went away'; end $$ language plpgsql`);
      await t.db.execute(sql.raw(`create trigger server_goes before update on heartbeat_runs for each row when (new.id = '${run}'
        and old.result_json #> '{stallTurnStop,cancelAttempts}' is not null) execute function server_goes()`));
      try { await t.workers(); } finally { await t.db.execute(sql`drop trigger server_goes on heartbeat_runs`); }
      const pid = runnerOf(run), processes = [pid, ...processesBelow(pid)], end = () => { for (const each of processes) if (processAlive(each)) process.kill(each, "SIGKILL"); };
      try {
        await t.serverGoes(run);
        if (runner === "goes too") end();
        // Written, not lived: how far the cancellation's own record had come (native-session-executor.ts).
        if (sent) {
          const [audit] = await t.db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "native-session-cancellation",
            action: "native.cancellation_intent_recorded", entityType: "heartbeat_run", entityId: run, agentId: t.agentId, runId: run }).returning();
          await t.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ nativeCancellation: { schema: "paperclip.native-cancellation.v1",
            intentId: `native-cancellation:${randomUUID()}`, intentAuditId: audit!.id, companyId: t.companyId, runId: run, issueId: t.issueId, scope: "run",
            reasonCode: "cancellation_run_only", effects: ["release_run_resources"], dispatchState: sent, dispatched: sent === "acknowledged" } })}::jsonb` }).where(t.ofRun(run));
        }
        expect(await t.read(run)).toMatchObject({ status: "running" });
        const recover = () => t.startServer().recoverNativeRunsAfterRestart(new Date(), [run]);
        if (when.startsWith("one of several")) {
          // There a server that is gone counts as gone only once another one has declared it so.
          const [{ boot } = { boot: null }] = await t.db.select({ boot: nativeRunFinalizations.controllerBootId }).from(nativeRunFinalizations).where(t.ofCoordinator(run));
          const mode = { PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller" };
          await t.db.insert(controllerInstances).values({ bootId: boot!, processSpace: "test", pid: 1, leaseExpiresAt: new Date() });
          Object.assign(process.env, mode);
          try {
            await recover();
            expect(await t.read(run)).toMatchObject({ status: "running" });
            await t.db.update(controllerInstances).set({ fencedAt: new Date() }).where(eq(controllerInstances.bootId, boot!));
            await recover();
          } finally { for (const key of Object.keys(mode)) delete process.env[key]; }
        // A pass that finds the run's rows busy looks again soon, as here.
        } else await waitForCondition("the next server ended the run", async () => { await recover(); return (await t.read(run)).status !== "running"; }, 30_000);
        for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
        expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled", resultJson: { stallTurnStop: { settlement: { settled: false } } } });
        expect((await t.db.select().from(nativeRunFinalizations).where(t.ofCoordinator(run)))[0]).toMatchObject({ phase: "terminal_failure", leaseOwner: null });
        // The run's history says once what the restart did with it, however often it looked.
        const restarts = await t.db.select({ level: heartbeatRunEvents.level, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
          .where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, run), eq(heartbeatRunEvents.eventType, "native.recovery.transition")));
        expect(restarts).toEqual([{ level: "warn", payload: expect.objectContaining({ restartKind: "hard", runnerDisposition: "blocked", reason: "stalled_stop_left_by_its_server" }) }]);
        const [hold] = await activeHolds(t);
        expect(hold).toMatchObject({ cause: "stalled_stop_unsettled", ownerType: "board", nextAction: expect.stringContaining("could not confirm that its Runner stopped") });
        expect(hold!.nextAction).not.toContain("continue");
        expect(await t.issue()).toMatchObject({ status: "blocked", executionRunId: null });
        expect(await t.runs()).toHaveLength(2);
        await t.hold();
        const message = await t.comment(t.avery, "Please go on.");
        const ofWakes = and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId));
        if (runner === "lives on") {
          for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
          expect(await t.runs()).toHaveLength(2);
          const [wake] = await t.db.select().from(agentWakeupRequests).where(and(ofWakes, sql`${agentWakeupRequests.payload}->>'commentId' = ${message.id}`));
          expect(wake).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { message: expect.stringContaining("Your message will start automatically.") } } });
          end();
        }
        // It starts by itself: at once, or at a later look, when the product has seen that the old Runner is gone.
        t.working.push((async () => {
          for (let i = 0; i < 4 && (await t.runs()).length < 3; i++) {
            await t.db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '1 minute'` }).where(ofWakes);
            await t.workers();
          }
          await t.drain();
        })());
        const next = await t.opened("the message's run has an open turn");
        expect(await t.delivered(message.id)).toEqual([next]);
        expect((await t.read(next)).nativeSessionId).not.toBe((await t.read(run)).nativeSessionId);
        expect(await activeHolds(t)).toEqual([]);
      } finally { end(); }
    });

  scenario("the decision to cancel a stalled run and the cancellation's fence are saved as one", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    // Between the two, a result that lands would be cancelled by a stop that was decided without it.
    await t.db.execute(sql`create or replace function no_gap() returns trigger as $$ begin raise exception 'decided, and not fenced'; end $$ language plpgsql`);
    await t.db.execute(sql.raw(`create trigger no_gap before update on heartbeat_runs for each row when (new.id = '${run}' and new.status = 'running'
      and new.result_json #> '{stallTurnStop,cancelAttempts}' is not null and not new.result_json ? 'startupCancellation') execute function no_gap()`));
    try { await t.workers(); await Promise.all(t.working); } finally { await t.db.execute(sql`drop trigger no_gap on heartbeat_runs`); }
    expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept" }]);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  scenario("what the provider still reports while the cancelled run closes does not cost the task its conversation", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal", "--late-item"]);
    await t.tool("started", "late");
    await waitForCondition("the tool call is open", async () => (await t.toolEvents(run)).length === 1);
    await t.quiet(run, 121);
    await t.workers();
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    expect((await t.opens()).filter(call => call === "reported:").length).toBeGreaterThan(0);
    // The hold says what counted: this tool could have worked on in silence.
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept",
      nextAction: expect.stringContaining("made no progress for 120 minutes, so Paperclip stopped it. A tool call without any reported output for that long counts as stalled. Its conversation is saved.") }]);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
  });

  scenario("a cancelled run whose Runner is not proven stopped is the board's, with no promise to continue", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    // The Runner's process hangs: it answers nothing, its own shutdown included.
    const runner = Number(execFileSync("pgrep", ["-f", `connect/${run}`], { encoding: "utf8" }).trim().split("\n")[0]);
    const provider = processesBelow(runner);
    process.kill(runner, "SIGSTOP");
    try {
      const stopping = t.workers();
      // The executor's pre-result failure takes the task, then its coordinator. Hold that first lock
      // while the watchdog reports an unconfirmed stop: the executor must still be able to finish.
      let available = false;
      try {
        await waitForCondition("the cancelled run released the task", async () =>
          (await t.read(run)).status === "cancelled" && (await t.issue()).executionRunId !== run, 60_000);
        // Written, not lived: the end of this turn, reported by another Runner in another session, proves no stop of this one.
        await t.db.transaction(tx => append(t, tx, run, "turn.completed", { sourceInstanceId: randomUUID(), normalizedSessionId: randomUUID() }));
        await t.db.transaction(async tx => {
          const [holder] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(issues)
            .where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId))).for("update");
          await waitForCondition("the stop is waiting for the task", async () => (await t.db.execute(sql`select 1 from pg_stat_activity
            where datname = current_database() and ${holder!.pid} = any(pg_blocking_pids(pid))
              and query ilike '%from "issues"%for no key update%'`)).length > 0, 90_000);
          const [owner] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
            .where(t.ofCoordinator(run))
            .for("update", { skipLocked: true });
          available = owner?.id === run;
        });
      } finally { await stopping; }
      expect(available, "the watchdog must not hold the coordinator while waiting for the task").toBe(true);
      expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled", resultJson: { stallTurnStop: { settlement: { settled: false } } } });
      const [hold] = await activeHolds(t);
      expect(hold).toMatchObject({ cause: "stalled_stop_unsettled", ownerType: "board" });
      expect(hold!.evidence.stalledConversation).toBeUndefined();
      expect(hold!.nextAction).toContain("could not confirm that its Runner stopped");
      expect(hold!.nextAction).not.toContain("continue");
      expect(await t.runs()).toHaveLength(2);
    } finally { try { process.kill(runner, "SIGCONT"); } catch { /* it is gone */ } }
    // The hold stays until a person writes. Their message is saved and says why it waits. On this server's own host the
    // product starts nothing before it has a full record that the old session stopped, which a frozen Runner cannot leave.
    // A remote box gives that proof when it ends.
    await Promise.all(t.working);
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled" }]);
    const message = await t.comment(t.avery, "Please go on.");
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await t.runs()).toHaveLength(2);
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled" }]);
    const [wake] = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
      eq(agentWakeupRequests.agentId, t.agentId), sql`${agentWakeupRequests.payload}->>'commentId' = ${message.id}`));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { message: expect.stringContaining("Your message is saved.") } } });
    for (const pid of provider) if (processAlive(pid)) process.kill(pid, "SIGKILL");
  }, 240_000);

  scenario("a cancelled run whose Runner answers nothing does not count as stopped, also when that Runner had reported the end of the turn", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    const runner = Number(execFileSync("pgrep", ["-f", `connect/${run}`], { encoding: "utf8" }).trim().split("\n")[0]);
    const provider = processesBelow(runner);
    process.kill(runner, "SIGSTOP");
    try {
      const stopping = t.workers();
      await waitForCondition("the run is cancelled", async () => (await t.read(run)).status === "cancelled", 60_000);
      // Written, not lived: the last thing that this Runner sent before it hung.
      await t.db.transaction(tx => append(t, tx, run, "turn.completed"));
      await stopping;
      await Promise.all(t.working);
      // The turn is over, but this Runner did not close: the next run would wait for its saved state, so nothing is promised.
      expect((await t.read(run)).resultJson).toMatchObject({ stallTurnStop: { settlement: { settled: false } } });
      const [hold] = await activeHolds(t);
      expect(hold).toMatchObject({ cause: "stalled_stop_unsettled", ownerType: "board", nextAction: expect.stringContaining("could not confirm that its Runner stopped") });
      expect(hold!.nextAction).not.toContain("continue");
    } finally {
      try { process.kill(runner, "SIGCONT"); } catch { /* it is gone */ }
      for (const pid of provider) if (processAlive(pid)) process.kill(pid, "SIGKILL");
    }
  }, 240_000);

  scenario("a provider that is frozen together with its driver is ended, and one message goes on in the same conversation", async () => {
    const t = await task();
    const run = await t.openTurn();
    const frozen = processesBelow(Number(execFileSync("pgrep", ["-f", `connect/${run}`], { encoding: "utf8" }).trim().split("\n")[0]));
    expect(frozen.length).toBeGreaterThan(1);
    for (const pid of frozen) process.kill(pid, "SIGSTOP");
    await t.quiet(run, 31);
    await t.workers();
    expect(await t.read(run)).toMatchObject({ status: "running", resultJson: { stallTurnStop: { interrupt: { state: "unconfirmed" } } } });
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    // Nothing of it can write any more, so the saved point is good.
    expect(frozen.filter(processAlive)).toEqual([]);
    expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled", resultJson: { stallTurnStop: { settlement: { settled: true } } } });
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept", nextAction: expect.stringContaining("A message from Avery continues it.") }]);
    expect(await t.runs()).toHaveLength(2);
    await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
    // The Runner waits 30 seconds for a frozen provider's answer, once for each of the two interrupts.
  }, 240_000);

  scenario("a provider that is frozen, and a server that goes after its interrupt: the next server ends the run, and one message goes on in the same conversation", async () => {
    const t = await task();
    const run = await t.openTurn();
    const frozen = processesBelow(Number(execFileSync("pgrep", ["-f", `connect/${run}`], { encoding: "utf8" }).trim().split("\n")[0]));
    expect(frozen.length).toBeGreaterThan(1);
    for (const pid of frozen) process.kill(pid, "SIGSTOP");
    try {
      await t.quiet(run, 31);
      await t.workers();
      expect(await t.read(run)).toMatchObject({ status: "running", resultJson: { stallTurnStop: { interrupt: { state: "unconfirmed" } } } });
      await t.serverGoes(run);
      await t.serverComes(run);
      await t.quiet(run, 2);
      await t.workers();
      await Promise.all(t.working);
      for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
      expect(await t.read(run)).toMatchObject({ status: "cancelled", errorCode: "run_stalled", resultJson: { stallTurnStop: { settlement: { settled: true } } } });
      expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept", nextAction: expect.stringContaining("A message from Avery continues it.") }]);
      await expectSameConversation(t, await t.openTurn(t.avery, "Please go on."));
    } finally { for (const pid of frozen) if (processAlive(pid)) process.kill(pid, "SIGKILL"); }
  }, 240_000);

  scenario("a server that went between the cancellation and its proof: the task's next message is still answered", async () => {
    const t = await task();
    const { run } = await heldTask(t);
    // Written, not lived: what that server leaves. The run is cancelled, nothing says whether its Runner stopped, and the
    // run's coordinator is still the lost server's.
    await t.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} #- '{stallTurnStop,settlement}'`,
      finishedAt: sql`${heartbeatRuns.finishedAt} - interval '10 minutes'` }).where(t.ofRun(run));
    await t.db.update(issueRecoveryActions).set({ cause: "stalled_stop_unsettled", evidence: sql`${issueRecoveryActions.evidence} - 'stalledConversation'` })
      .where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId)));
    await t.db.update(nativeRunFinalizations).set({ phase: "observed", leaseOwner: "the server that went", controllerBootId: randomUUID(),
      leaseExpiresAt: sql`now() - interval '1 minute'`, failureCode: null, recoveryState: null }).where(t.ofCoordinator(run));
    for (let i = 0; i < 2; i++) await t.workers();
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled" }]);
    const next = await t.openTurn(t.avery, "Please go on.");
    expect((await t.read(next)).nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect(await activeHolds(t)).toEqual([]);
    expect(await t.runs()).toHaveLength(3);
  });

  for (const proven of [false, true]) scenario(`a controller on another server keeps its lease ${proven ? "after" : "before"} proof until its last save`, async () => {
    const t = await task();
    const { run } = await heldTask(t);
    // Written, not lived: the peer has either not confirmed shutdown, or is saving its last events before pinning.
    await t.db.update(heartbeatRuns).set({
      ...(!proven ? { resultJson: sql`${heartbeatRuns.resultJson} #- '{stallTurnStop,settlement}'` } : {}),
      finishedAt: sql`${heartbeatRuns.finishedAt} - interval '10 minutes'`,
    }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, run)));
    await t.db.update(issueRecoveryActions).set({ cause: "stalled_stop_unsettled", evidence: sql`${issueRecoveryActions.evidence} - 'stalledConversation'` })
      .where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId)));
    const lease = { phase: "observed", leaseOwner: "another server", controllerBootId: randomUUID(), leaseExpiresAt: new Date(Date.now() + 60_000) };
    const owner = and(eq(nativeRunFinalizations.companyId, t.companyId), eq(nativeRunFinalizations.runId, run));
    const coordinator = async () => (await t.db.select().from(nativeRunFinalizations).where(owner))[0]!;
    await t.db.update(nativeRunFinalizations).set({ ...lease, failureCode: null, recoveryState: null }).where(owner);
    const message = await t.commentOnPage(t.avery, "Please go on.");
    for (let i = 0; i < 2; i++) { await t.workers(); await t.drain(); }
    expect(await coordinator()).toMatchObject(lease);
    expect(await t.runs()).toHaveLength(2);
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled" }]);
    const saved = and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}::text like ${`%${message.id}%`}`);
    const [wake] = await t.db.select().from(agentWakeupRequests).where(saved);
    const look = async () => {
      await t.db.update(agentWakeupRequests).set({ updatedAt: sql`now() - interval '31 seconds'` }).where(saved);
      const again: number[] = [];
      await t.heartbeat.resumeExecutionWaitComments({ companyId: t.companyId, requestId: wake!.id, onDeferredDeadline: at => again.push(at) });
      return again;
    };
    expect(await look()).toEqual([lease.leaseExpiresAt.getTime()]);
    // That server is gone: it renews no more.
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`now() - interval '1 second'` }).where(owner);
    await t.hold();
    expect(await look()).toEqual([]);
    t.working.push(t.drain());
    const next = await t.opened("the message's run has an open turn");
    expect(await t.delivered(message.id)).toEqual([next]);
    if (proven) await expectSameConversation(t, next);
    else expect((await t.read(next)).nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect(await coordinator()).toMatchObject({ phase: "terminal_failure", leaseOwner: null });
  });

  scenario("a message that comes while nothing says yet how the stop ended is looked at again when the stop's time is over", async () => {
    const t = await task();
    const { run } = await heldTask(t);
    // Written, not lived: the server went a moment after the cancellation.
    await t.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} #- '{stallTurnStop,settlement}'`, finishedAt: sql`now()` })
      .where(t.ofRun(run));
    await t.db.update(issueRecoveryActions).set({ cause: "stalled_stop_unsettled", evidence: sql`${issueRecoveryActions.evidence} - 'stalledConversation'` })
      .where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId)));
    const message = await t.commentOnPage(t.avery, "Please go on.");
    const saved = and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}::text like ${`%${message.id}%`}`);
    const [wake] = await t.db.select().from(agentWakeupRequests).where(saved);
    expect(wake?.payload).toMatchObject({ executionWait: { reason: "execution_settling" } });
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_stop_unsettled" }]);
    // Its one check, half a minute after it was saved, comes too early. Nothing else happens on the task that could wake it.
    await t.db.update(agentWakeupRequests).set({ updatedAt: sql`now() - interval '31 seconds'` }).where(saved);
    const again: number[] = [];
    await t.heartbeat.resumeExecutionWaitComments({ companyId: t.companyId, requestId: wake!.id, onDeferredDeadline: at => again.push(at) });
    expect(again).toEqual([(await t.read(run)).finishedAt!.getTime() + 3 * 60_000]);
    expect(await t.runs()).toHaveLength(2);
  });

  for (const mixed of [false, true]) scenario(`settings changed during a stall hold: the last turn was ${mixed ? "steered by another person" : "for a new person alone"}`, async () => {
    const t = await task();
    // The task's last publication was for Avery. Its next turn runs with identical settings.
    const person = mixed ? t.avery : t.blake;
    const run = await t.openTurn(person, "Check April too.", ["--accept-interrupt-without-terminal"]);
    await expectSameConversation(t, run);
    if (mixed) {
      await t.comment(t.blake, "And May.");
      await waitForCondition("the turn took Blake's message", async () => (await t.read(run)).responsibleUserId === t.blake, 20_000);
    }
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    expect(await activeHolds(t)).toMatchObject([{ cause: "stalled_conversation_kept",
      nextAction: expect.stringContaining(`A message from ${mixed ? "Avery" : "Blake"} continues it.`) }]);
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"env":{"REGION":{"type":"plain","value":"north"}}}'::jsonb` })
      .where(and(eq(agents.companyId, t.companyId), eq(agents.id, t.agentId)));
    const next = await t.openTurn(person, "Please go on.");
    if (!mixed) return expectSameConversation(t, next);
    expect((await t.read(next)).nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe("thread/start:-");
    expect(await t.newSessionLine(next)).toBe(true);
  });

  scenario("the run that goes on by itself after a stall acts for whoever its turn last acted for, as every automatic run does", async () => {
    const t = await task();
    const run = await t.openTurn();
    await t.comment(t.blake, "And May.");
    await waitForCondition("Blake's message is steered into the turn", async () => (await t.read(run)).responsibleUserId === t.blake, 20_000);
    await t.quiet(run, 31);
    await t.hold();
    t.working.push(t.workers());
    const next = await t.opened("the next run's turn is open");
    await expectSameConversation(t, next);
    expect((await t.read(next)).responsibleUserId).toBe(t.blake);
  });

  scenario("a message from someone else that was steered into the stalled turn does not make the conversation theirs", async () => {
    const t = await task();
    const run = await t.openTurn(t.avery, "Check April too.", ["--accept-interrupt-without-terminal"]);
    const theirs = await t.comment(t.blake, "And May.");
    await waitForCondition("Blake's message is steered into the turn", async () => (await t.read(run)).responsibleUserId === t.blake, 20_000);
    await t.quiet(run, 31);
    await t.workers();
    await t.quiet(run, 2);
    await t.workers();
    await Promise.all(t.working);
    expect(await activeHolds(t)).toMatchObject([{ nextAction: expect.stringContaining("A message from Avery continues it.") }]);
    const next = await t.openTurn(t.avery, "Please go on.");
    await expectSameConversation(t, next);
    // His message keeps its own turn, and has it after hers.
    expect(await t.delivered(theirs.id)).toEqual([]);
    let open = next;
    for (let turns = 0; turns < 3 && !(await t.delivered(theirs.id)).length; turns++) {
      await t.hold();
      await t.endTurn(await turnOf(t, open));
      t.working.push((async () => { for (let i = 0; i < 12 && (await t.read(open)).status !== "running"; i++) { await t.workers(); void t.drain(); } })());
      open = await t.opened("the next run has an open turn");
    }
    expect(await t.delivered(theirs.id)).toEqual([open]);
    expect((await t.read(open)).responsibleUserId).toBe(t.blake);
  });

  for (const writer of ["Avery", "Blake"] as const) scenario(`the conversation of a stalled turn is still Avery's after a start of hers fell behind it and she stopped the next try: ${writer} writes`, async () => {
    const t = await task();
    await heldTask(t);
    await t.falling(true);
    await t.commentOnPage(t.avery, "Please go on.");
    t.working.push(t.drain());
    await waitForCondition("her start has begun", async () => (await t.runs())[2]?.status === "running", 20_000);
    // The server tries once more by itself. She stops that before it begins.
    closeProcessRunAdmission();
    for (let i = 0; i < 12 && (await t.runs()).length < 4; i++) { await t.workers(); await t.drain(); }
    const [, , fallen, again] = await t.runs();
    expect([fallen, again]).toMatchObject([{ status: "failed", nativeSessionId: t.first.nativeSessionId }, { status: "queued", responsibleUserId: t.avery }]);
    expect((await t.stop(again!.id, t.avery)).status).toBe(200);
    await t.falling(false);
    resetProcessRunAdmissionForTests();
    const next = await t.openTurn(writer === "Avery" ? t.avery : t.blake, "What about May?");
    if (writer === "Avery") return expectSameConversation(t, next);
    expect((await t.read(next)).nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect((await t.opens()).filter(call => call.startsWith("thread/")).at(-1)).toBe("thread/start:-");
  });
});
