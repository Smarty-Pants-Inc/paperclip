import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { crossProcessServer } from "./cut-line-cross-process-server.fork.js";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, executionWorkspaces, projects,
  heartbeatRuns, issueComments, issues, issueRecoveryActions } from "@paperclipai/db";
import { fakeCodexAppServer, nativeRestartFixture, processAlive, waitForCondition } from "./native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { attentionService } from "../../services/attention.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment, idleWarmNativeSessionOwners } from "../../services/native-runtime/native-session-executor.js";
import { contextCompactionService, contextCompactionSupport } from "../../services/context-compaction.js";
import { models } from "@paperclipai/adapter-codex-local";

// Real heartbeat, runnerd, PRP, run completion and release. The Pi command at native-session-executor.ts:25436
// and runner-provider-launch.ts:255-262 is the process boundary. Its frames follow the Pi driver's responses:
// startup refusal -32000 with typed data.providerFailure, thread identity, initialize and turn. Runner traffic,
// not sessionIdBefore, proves the requested thread. The release rig separately checks the installed Pi driver.
type Fault = "exit" | "timeout" | "policy" | "ingress" | "missing" | WorkedFault;
/** The turn does some work, and then the provider ends it. A driver from before the flag's type passes it on untyped. */
export type WorkedFault = `${"policy" | "flag" | "untyped flag" | "overload"} after work`;
type DuringCrash = "workspace" | "message" | "opening" | "publication" | "reset" | "compact" | "compact-ready" | "chat";
type ExternalRunner = (input: { execution: NativeExecutionInput; db: ReturnType<typeof createDb>; root: string }) =>
  Promise<Pick<NonNullable<Parameters<typeof createRunnerdCodexTransport>[0]>, "readRunnerState" | "runnerStateDirectory" | "archiveExternalRunnerState" | "controlPlaneRegistration">>;

export function piConversationFixture(externalRunner?: ExternalRunner) {
  const fixture = nativeRestartFixture();
  let endServer: (() => Promise<void>) | undefined;
  afterEach(async () => { await endServer?.(); endServer = undefined; });
  async function task(duringCrash?: DuringCrash, taskDirectory = false, warm = false, firstFault?: Fault) {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json");
    const calls = join(root, "calls"), mode = join(root, "mode"), turns = join(root, "turns");
    await mkdir(root);
    await writeFile(turns, "");
    await writeFile(mode, "ok");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, readFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const fault = readFileSync(${JSON.stringify(mode)}, 'utf8'), worked = fault.endsWith(' after work');
const policy = fault === 'policy' || worked;
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  ...(policy || readFileSync(${JSON.stringify(mode)}, 'utf8') === 'accepted-then-failed' ? ['--fail-turn-immediately']
    : readFileSync(${JSON.stringify(mode)}, 'utf8') === 'hold' ? ['--hold-turn', '--held-final-message']
    : readFileSync(${JSON.stringify(mode)}, 'utf8') === 'cap' ? [] : ['--terminal-result-file', ${JSON.stringify(report)}]),
  '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
let threadId;
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line);
  if (frame.method === 'item/tool/call' && frame.params.tool === 'paperclip_finish' &&
      (fault === 'environment blocker' || fault === 'agent blocker')) {
    const result = frame.params.arguments;
    frame.params.tool = 'paperclip_block';
    result.reportedWorkDisposition = 'blocked';
    result.summary = 'March still needs checking.';
    result.completionClaim.objectiveSatisfied = false;
    for (const criterion of result.completionClaim.criteria) criterion.status = 'not_satisfied';
    result.completionClaim.remainingWork = [{ description: 'Check March', blocksCompletion: true }];
    result.blocker = { scope: 'task_wide', owner: { kind: 'agent', name: ${JSON.stringify(agentId)} },
      reasonCode: fault === 'environment blocker' ? 'tool_unavailable' : 'work_incomplete', unblockAction: 'Check the ledger again.' };
  }
  // Pi reports the refusal on the failed turn, not on thread/resume.
  if (policy && frame.method === 'turn/completed' && frame.params.turn.status === 'failed') {
    const overload = fault.startsWith('overload'), typed = !overload && !fault.startsWith('untyped');
    const code = typed ? 'provider_policy_refusal' : 'pi_provider_error';
    const message = fault.includes('flag') ? 'This content was flagged for possible cybersecurity risk.' : 'Provider declined this request.';
    frame.params.turn.error = { code, message, providerFailure: { schema: 'paperclip.provider-failure.v1',
      provider: 'pi_rpc', phase: 'turn', category: overload ? 'overloaded' : 'invalid_request', ...(typed ? { providerCode: code } : {}),
      retryability: overload ? 'transient' : 'requires_action', message } };
  }
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
    const {method, params} = request;
    if (method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (method === 'thread/start' || method === 'thread/resume') {
      const id = frame.result.thread.id;
      threadId = id;
      frame.result = { thread: { id, sessionId: id, cwd: params.cwd }, model: params.model };
    }
    if (method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
  if (frame.method === 'turn/started' && worked) for (const method of ['item/started', 'item/completed']) {
    process.stdout.write(JSON.stringify({ method, params: { threadId, turnId: frame.params.turn.id,
      item: { id: 'work-' + frame.params.turn.id, type: 'agentMessage', phase: 'commentary', text: method === 'item/started' ? '' : 'Read the ledger.' } } })+'\\n');
  }
  if (frame.method === 'turn/started' && readFileSync(${JSON.stringify(mode)}, 'utf8') === 'cap') {
    process.stdout.write(JSON.stringify({ method: 'warning', params: { threadId, turnId: frame.params.turn.id,
      code: 'pi_tool_call_limit_reached', message: 'Paperclip tool-call limit for one run reached (450).' } })+'\\n');
  }
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'turn/start') {
    appendFileSync(${JSON.stringify(turns)}, 'turn\\n');
    appendFileSync(${JSON.stringify(join(root, "turn-inputs"))}, JSON.stringify(params.input ?? []) + '\\n');
    appendFileSync(${JSON.stringify(join(root, "deliveries"))}, String(JSON.stringify(params.input ?? []).split('Check the violet ledger').length - 1) + '\\n');
    appendFileSync(${JSON.stringify(join(root, "edited"))}, String(JSON.stringify(params.input ?? []).split('Check the orange ledger').length - 1) + '\\n');
    appendFileSync(${JSON.stringify(join(root, "request-order"))}, JSON.stringify(JSON.stringify(params.input ?? []).match(/(?:Earlier|Latest) request from the user, message [a-f0-9-]+:/g) ?? []) + '\\n');
    appendFileSync(${JSON.stringify(join(root, "cut-off-note"))}, String(Number(JSON.stringify(params.input ?? []).includes('was cut off before it finished'))) + '\\n');
    appendFileSync(${JSON.stringify(join(root, "cut-turn"))}, String(JSON.stringify(params.input ?? []).split('The last turn was cut short and may already have taken action.').length - 1) + '\\n');
  }
  if (method === 'thread/start' || method === 'thread/resume') {
    appendFileSync(${JSON.stringify(calls)}, method + ':' + (params.threadId ?? '-') + '\\n');
    if (method === 'thread/resume') {
      const fault = readFileSync(${JSON.stringify(mode)}, 'utf8');
      if (fault === 'timeout') return;
      if (fault === 'exit') { child.stdin.end(); process.exit(1); }
      if (fault === 'refuse') {
        // A rejected resume returns a typed startup failure, not a generic RPC error.
        const message = 'pi_startup_refused: Pi requires a settled, complete owned session identity';
        const providerFailure = { schema: 'paperclip.provider-failure.v1', provider: 'pi_rpc', phase: 'startup',
          category: 'unknown', retryability: 'unknown', message };
        process.stdout.write(JSON.stringify({ id, error: { code: -32000, message, data: { providerFailure } } })+'\\n');
        return;
      }
    }
  }
  child.stdin.write(line+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    const model = duringCrash?.startsWith("compact") ? models.map(m => `openai/${m.id}`).find(model => contextCompactionSupport({
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model } }).supported) : "example/model";
    if (!model) throw new Error("No catalog model supports Pi compaction");
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model, lifecycleMode: warm ? "warm" : "per_turn", ...(warm ? { idleTimeoutMs: 120_000 } : {}) },
      runtimeConfig: {}, permissions: {} });
    const [project] = taskDirectory ? await db.insert(projects).values({ companyId, name: "Accounts" }).returning() : [];
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner,
      ...(project ? { projectId: project.id, executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: { type: "project_primary" as const } } } : {}),
      ...(duringCrash === "chat" ? { conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" } : {}) });
    if (project) {
      const cwd = join(root, "task");
      await mkdir(cwd);
      const [workspace] = await db.insert(executionWorkspaces).values({ companyId, projectId: project.id, sourceIssueId: issueId,
        mode: "isolated_workspace", strategyType: "project_primary", name: "Task directory", status: "active", cwd, providerType: "local_fs" }).returning();
      await db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, issueId));
    } else if (firstFault === "ingress") {
      // Fork: the replacement box receives the same task-owned workspace, not a new task.
      await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
      const cwd = join(root, "task");
      await mkdir(cwd);
      const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId,
        mode: "isolated_workspace", strategyType: "isolated_workspace", name: "Task files", status: "active", cwd,
        providerType: "local_fs", providerRef: cwd }).returning();
      await db.update(issues).set({ executionWorkspaceId: workspace!.id, executionWorkspacePreference: "reuse_existing",
        executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: { type: "project_primary" } } }).where(eq(issues.id, issueId));
    }
    let earlyPass: Promise<{ pointer: string | null; owner: string }> | undefined;
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const runnersByStateRoot = new Map<string, { runId: string; bundle: ReturnType<typeof createRunnerdCodexTransport> }>();
    let originalRunId: string | undefined;
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      originalRunId ??= runId;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      const environmentLeaseId = execution.binding.executionWorkspaceId!;
      const review = edits.awaitReview && run!.contextSnapshot?.requireSameSession === true;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: review ? "needs_review" : "done",
        summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: review
          ? [{ kind: "review", ownerClass: "human", summary: "Owner: approve the March report for publication." }] : [] }));
      const external = await externalRunner?.({ execution, db, root });
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        // Fork: a replacement starts in an empty directory. Never let it resume from the original by accident.
        const stateDirectory = join(root, runId !== originalRunId && (firstFault === "ingress" || firstFault === "missing") &&
          (!recovery?.persistedSession || firstFault === "missing") ? `empty-${runId}-${transports.length}` : execution.session.normalizedSessionId!);
        // A restarted controller for the same run adopts the live Runner its
        // detached predecessor left on the shared state root. Launching a
        // second runnerd over the same runner-state.json races its journal.
        const prior = runnersByStateRoot.get(stateDirectory);
        const priorPid = prior?.runId === runId ? prior.bundle.evidence().runnerPid : null;
        const priorInfo = prior?.runId === runId ? prior.bundle.transport.processInfo?.() : undefined;
        const adoptExistingRunner = priorPid != null && priorInfo && !priorInfo.exited && processAlive(priorPid)
          ? { pid: priorPid, processGroupId: priorInfo.processGroupId,
              startedAt: priorInfo.startedAt, isAlive: () => processAlive(priorPid) }
          : undefined;
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: model,
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [], stateDirectory,
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          ...(adoptExistingRunner ? { adoptExistingRunner } : {}),
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
          ...external,
        });
        transports.push(bundle);
        runnersByStateRoot.set(stateDirectory, { runId, bundle });
        return bundle.transport;
      } });
    }
    const edits: { holdClaim?: boolean; awaitReview?: boolean; beforeCheckout?: () => Promise<void>; beforeDispatch?: () => Promise<void>;
      duringSetup?: () => Promise<void>; afterOpen?: () => Promise<void>; afterResume?: () => Promise<void>;
      beforeResume?: (execution: NativeExecutionInput) => Promise<void> } = {};
    const heartbeat = heartbeatService(db, {
      runStartHandover: { isYielding: () => edits.holdClaim === true, refreshIfStale: () => null },
      beforeRunAttempt: async () => edits.beforeCheckout?.(),
      beforeNativeRuntimeSelection: async () => edits.beforeDispatch?.(),
      nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return { descriptor: async () => {
        const descriptor = await (await backend).descriptor();
        await edits.duringSetup?.();
        return descriptor;
      }, openSession: async input => {
        const session = await (await backend).openSession(input);
        await edits.afterOpen?.();
        return session;
      },
        recoverSession: async (session, options) => {
          await edits.beforeResume?.(execution);
          const result = await (await backend).recoverSession!(session, options);
          if (result.recovered) await edits.afterResume?.();
          if (result.failureClass === "provider_process_crashed" && (duringCrash === "publication" || duringCrash === "reset")) {
            // Hold just this wake, not the issue or the session. failRun waits in setWakeupStatus
            // after the executor commits, so a second connection can run disposition first.
            let releaseDriver!: () => void;
            const locked = new Promise<void>(resolve => { releaseDriver = resolve; });
            earlyPass = db.transaction(async tx => {
              const [wake] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
                .where(eq(agentWakeupRequests.runId, execution.binding.runId)).for("no key update");
              expect(wake).toBeDefined();
              releaseDriver();
              await waitForCondition("failure hold committed", async () => (await holds()).length === 1);
              const [saved] = await tx.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
                eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
              await settleUnrecoverableExecutions(db, new Date());
              if (duringCrash === "reset") {
                const reset = await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId });
                expect(reset?.clearedTaskSessions).toBe(1);
              }
              return { pointer: saved!.lastRunId, owner: (await holds())[0]!.ownerType };
            });
            await Promise.race([locked, earlyPass]);
          }
          if (result.failureClass === "provider_process_crashed" && duringCrash === "workspace") {
            const runId = execution.binding.runId;
            await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
              cause: "native_continuation_requires_reconciliation", fingerprint: `workspace:${runId}`, status: "resolved", outcome: "blocked",
              ownerType: "system", returnOwnerAgentId: agentId, nextAction: "Saving files.", evidence: { runId,
                automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked" } } });
          }
          if (result.failureClass === "provider_process_crashed" && duringCrash === "message") {
            const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
              body: "Check April too." }).returning();
            await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
              requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
              contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
          }
          process.stdout.write(`PI_RESUME ${JSON.stringify({ runId: execution.binding.runId, policy: session.providerRecoveryPolicy,
            recovered: result.recovered, reason: result.reason, calls: await readFile(calls, "utf8") })}\n`);
          return result;
        } };
    } });
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    async function drain() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      if (warm) {
        const owner = idleWarmNativeSessionOwners().find(row => row.issueId === issueId);
        if (owner?.environmentId) {
          const result = await closeWarmNativeSessionsForEnvironment({ db, environmentId: owner.environmentId,
            ownerRunId: owner.runId, reason: "idle expiry" });
          expect(result).toMatchObject({ closed: 1, failed: 0 });
          closed.push(owner.runId);
        }
      }
      for (const bundle of transports.splice(0)) await bundle.transport.close();
      return runs();
    }
    async function wake() {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return drain();
    }
    const closed: string[] = [];
    endServer ??= await crossProcessServer(db, temporary.connectionString, heartbeat);
    const [first] = await wake();
    expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
    await db.update(issues).set({ status: "in_progress", completedAt: null,
      ...(duringCrash === "chat" ? { conversationState: "active" } : {}) }).where(eq(issues.id, issueId));
    const checkpoint = first!.runnerProfileJson!.sessionCheckpoint as { sessionId: string; providerSessionId: string };
    return { db, heartbeat, companyId, agentId, issueId, owner, first: first!, holds, checkpoint, closed, transports, driver,
      resume: `thread/resume:${checkpoint.sessionId}`, drain, runs, edits, root, calls, turns, mode, wake,
      otherHeartbeat: () => heartbeatService(createDb(temporary.connectionString)),
      // A completion criterion can quote the same request. Count everything
      // else Pi received, including any second copy in history or queued input.
      requestsPerTurn: async (words: string) => (await readFile(join(root, "turn-inputs"), "utf8")).trim().split("\n").map(text => {
        const requirement = (value: string) => JSON.stringify(`"requirement":${JSON.stringify(value)}`).slice(1, -1);
        return text.replace(requirement(words), "")
          .replace(requirement(`Address this request in the current authorized conversation response: ${words}`), "")
          .split(words).length - 1;
      }),
      opens: async () => (await readFile(calls, "utf8")).trim().split("\n"), earlyPass: () => earlyPass };
  }
  return task;
}

export function piCrashFixture(externalRunner?: ExternalRunner) {
  const open = piConversationFixture(externalRunner);
  return async (firstFault: Fault = "exit", duringCrash?: DuringCrash, whileRunning?: (t: Awaited<ReturnType<typeof open>>) => Promise<void>) => {
    const t = await open(duringCrash, false, false, firstFault);
    if (whileRunning) t.edits.afterResume = async () => {
      t.edits.afterResume = undefined;
      await whileRunning(t);
    };
    const { db, heartbeat, companyId, agentId, issueId, owner, first, holds, drain, mode, wake } = t;
    await writeFile(mode, firstFault);
    const compaction = duringCrash === "compact" ? await contextCompactionService(db, { wakeup: heartbeat.wakeup }).request({
      companyId, issue: { id: issueId, assigneeAgentId: agentId, status: "in_progress" }, userId: owner }) : null;
    if (duringCrash === "opening") {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
        body: "Check the violet ledger" }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    }
    const [, crashed] = compaction || duringCrash === "opening" ? await drain() : await wake();
    if (compaction) expect(crashed?.contextSnapshot?.contextCompactionRequestId).toBe(compaction.requestId);
    expect(crashed?.nativeSessionId).toBe(first!.nativeSessionId);
    if (firstFault === "policy") {
      expect(crashed).toMatchObject({ status: "failed", resultJson: { finalizationReasonCode: "provider_policy_refusal",
        providerFailure: { providerCode: "provider_policy_refusal" } } });
      await writeFile(mode, "ok");
    } else if (firstFault !== "ingress" && firstFault !== "missing" && !firstFault.endsWith(" after work")) {
      expect(crashed?.errorCode, crashed?.error ?? "resume").toBe("native_provider_process_crashed");
      expect(crashed!.error).toContain("run.attach");
      expect(crashed!.error).toContain("thread/resume");
      if (firstFault === "timeout") expect(crashed!.error).toMatch(/response timed out|exceeded its bounded response deadline/);
    }
    const status = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status;
    const cards = async () => {
      const feed = await attentionService(db).list(companyId, { userId: owner, view: "all" });
      return feed.items.filter(item => item.subject.id === issueId || item.subject.metadata?.sourceIssueId === issueId);
    };
    const settle = async () => {
      await writeFile(mode, "ok");
      await settleUnrecoverableExecutions(db, new Date());
      expect(await holds()).toMatchObject([{ status: "resolved", ownerType: "system", evidence: {
        continuationDelivery: "pending", freshContinuation: { session: "kept", sourceRunId: crashed!.id } } }]);
    };
    return { ...t, crashed: crashed!, status, cards, settle, earlyPass: await t.earlyPass(),
      async recover(fault: string) {
        await writeFile(mode, fault);
        await settleUnrecoverableExecutions(db, new Date());
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        return drain();
      } };
  };
}
