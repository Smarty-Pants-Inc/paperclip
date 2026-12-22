import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issueComments, issues, issueRecoveryActions } from "@paperclipai/db";
import { fakeCodexAppServer, nativeRestartFixture, waitForCondition } from "./native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { deliverConversationComments } from "../../services/agent-conversations.js";
import { issueService } from "../../services/issues.js";
import { attentionService } from "../../services/attention.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema } from "../../services/issue-monitors.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { contextCompactionService, contextCompactionSupport } from "../../services/context-compaction.js";
import { models } from "@paperclipai/adapter-codex-local";

// Real heartbeat, runnerd, PRP, run completion and release. The Pi command at native-session-executor.ts:25436
// and runner-provider-launch.ts:255-262 is the process boundary. Its frames follow the Pi driver's responses:
// startup refusal -32000 with typed data.providerFailure, thread identity, initialize and turn. Runner traffic,
// not sessionIdBefore, proves the requested thread. The release rig separately checks the installed Pi driver.
export function piCrashFixture(externalRunner?: (input: { execution: NativeExecutionInput; db: ReturnType<typeof createDb>; root: string }) =>
  Promise<Pick<NonNullable<Parameters<typeof createRunnerdCodexTransport>[0]>, "readRunnerState" | "runnerStateDirectory" | "archiveExternalRunnerState" | "controlPlaneRegistration">>) {
  const fixture = nativeRestartFixture();
  async function task(firstFault: "exit" | "timeout" | "policy" | "cut" = "exit", duringCrash?: "workspace" | "message" | "publication" | "reset" | "compact" | "compact-ready" | "chat",
    beforeCut?: (input: { db: ReturnType<typeof createDb>; companyId: string; agentId: string; issueId: string; owner: string; runId: string;
      heartbeat: ReturnType<typeof heartbeatService> }) => Promise<void>,
    messageStatus?: "blocked" | "in_review" | "todo",
    afterAccepted?: (input: { db: ReturnType<typeof createDb>; companyId: string; agentId: string; issueId: string; owner: string;
      runId: string; apiUrl: string; server: NonNullable<typeof fixture.current.server>; root: string }) => Promise<void>,
    priorMonitor?: Date) {
    const chatStatus = duringCrash === "chat" ? messageStatus : undefined;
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
const policy = readFileSync(${JSON.stringify(mode)}, 'utf8') === 'policy';
const cut = readFileSync(${JSON.stringify(mode)}, 'utf8') === 'cut';
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  ...(policy || cut ? ['--fail-turn-immediately'] : ['--terminal-result-file', ${JSON.stringify(report)}]), '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line);
  // Pi's proxy emits a cancelled turn without an error after the final history
  // seal succeeds but a refused boundary already aborted the turn.
  if (cut && frame.method === 'turn/completed') {
    if (${Boolean(chatStatus)}) {
      // One Pi built-in read, emitted in pi-proxy-events' builtinToolCall shape.
      const file = ${JSON.stringify(join(root, "ledger"))};
      const params = { threadId: frame.params.threadId, turnId: frame.params.turn.id, itemId: 'ledger-read' };
      const item = { id: params.itemId, type: 'builtinToolCall', tool: 'read', name: 'read', input: {path: file} };
      process.stdout.write(JSON.stringify({method:'item/started', params: {...params,item:{...item,status:'inProgress'}}})+'\\n');
      const output = readFileSync(file, 'utf8');
      process.stdout.write(JSON.stringify({method:'item/completed', params: {...params,item:{...item,status:'completed',output}}})+'\\n');
    }
    frame.params.turn = { id: frame.params.turn.id, status: 'cancelled' };
  }
  // Pi reports the refusal on the failed turn, not on thread/resume.
  if (policy && frame.method === 'turn/completed' && frame.params.turn.status === 'failed') {
    const code = 'provider_policy_refusal', message = 'Provider declined this request.';
    frame.params.turn.error = { code, message, providerFailure: { schema: 'paperclip.provider-failure.v1',
      provider: 'pi_rpc', phase: 'turn', category: 'invalid_request', providerCode: code, retryability: 'requires_action', message } };
  }
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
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
  if (${Boolean(chatStatus)} && method === 'turn/start') {
    const text = JSON.stringify(params);
    const delivery = text.includes('Check the blue ledger.') ? 'message' : text.includes('Check the green ledger.') ? 'edit'
      : text.includes('Finish the interrupted reply') ? 'continue' : 'other';
    appendFileSync(${JSON.stringify(join(root, "deliveries"))}, delivery+'\\n');
  }
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'turn/start') appendFileSync(${JSON.stringify(turns)}, 'turn\\n');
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
      adapterConfig: { provider: "pi_rpc", model, lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner,
      ...(duringCrash === "chat" ? { conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" } : {}) });
    let earlyPass: Promise<{ pointer: string | null; owner: string }> | undefined;
    let changeError: unknown;
    const needsChange = Boolean(afterAccepted);
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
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
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: model,
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [], stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
          ...external,
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const edits: { holdClaim?: boolean; awaitReview?: boolean; beforeCheckout?: () => Promise<void>; beforeDispatch?: () => Promise<void>;
      duringSetup?: () => Promise<void>; afterOpen?: () => Promise<void>; afterResume?: () => Promise<void> } = {};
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
          const result = await (await backend).recoverSession!(session, options);
          if (result.session && afterAccepted) {
            // Hold the actual terminal frame until the status change has committed.
            const events = result.session.events.bind(result.session);
            result.session.events = async function* (input) {
              for await (const event of events(input)) {
                yield event;
                if (event.eventType === "turn.accepted" && afterAccepted) {
                  const change = afterAccepted;
                  afterAccepted = undefined;
                  const { apiUrl, server } = fixture.current;
                  try { await change({ db, companyId, agentId, issueId, owner, runId: execution.binding.runId, apiUrl, server: server!, root }); }
                  catch (error) { changeError = error; }
                }
              }
            };
          }
          if (result.recovered && beforeCut) {
            const hook = beforeCut;
            beforeCut = undefined;
            await hook({ db, companyId, agentId, issueId, owner, runId: execution.binding.runId, heartbeat });
          }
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
      for (const bundle of transports.splice(0)) await bundle.transport.close();
      return runs();
    }
    async function wake() {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return drain();
    }
    const [first] = await wake();
    expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
    await db.update(issues).set({ status: "in_progress", completedAt: null,
      ...(duringCrash === "chat" ? { conversationState: "active" } : {}) }).where(eq(issues.id, issueId));
    if (priorMonitor) await db.transaction(async tx => {
      const scope = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
      const [current] = await tx.select().from(issues).where(scope).for("update");
      const { monitor } = setTaskMonitorSchema.parse({ idempotencyKey: "board-check", monitor: {
        nextCheckAt: priorMonitor.toISOString(), notes: "Check April.",
      } });
      await tx.update(issues).set(prepareIssueMonitorUpdate(current!, monitor, { type: "board", userId: owner })).where(scope);
    });
    await writeFile(mode, firstFault);
    const compaction = duringCrash === "compact" ? await contextCompactionService(db, { wakeup: heartbeat.wakeup }).request({
      companyId, issue: { id: issueId, assigneeAgentId: agentId, status: "in_progress" }, userId: owner }) : null;
    if (messageStatus) {
      const service = issueService(db);
      await writeFile(join(root, "ledger"), "April");
      const issue = await service.update(issueId, { actorUserId: owner, status: messageStatus,
        ...(messageStatus === "blocked" ? { unblockDescriptor: { owner: { userId: owner }, action: "Wait for April." } } : {}) });
      const comment = await service.addComment(issueId, "Check the blue ledger.", { userId: owner },
        { authorType: "user", clientRequestId: randomUUID() });
      if (chatStatus) expect(await deliverConversationComments(db, issue!, heartbeat.wakeup)).toBe("delivered");
      else await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system",
        reason: messageStatus === "in_review" ? "issue_commented" : "execution_changes_requested",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment.id, source: "issue.comment" } });
    }
    const [, crashed] = compaction || messageStatus ? await drain() : await wake();
    if (changeError) throw changeError;
    if (needsChange) expect(afterAccepted).toBeUndefined();
    if (compaction) expect(crashed?.contextSnapshot?.contextCompactionRequestId).toBe(compaction.requestId);
    expect(crashed?.nativeSessionId).toBe(first!.nativeSessionId);
    if (firstFault === "cut") {
      expect(crashed?.status, crashed?.error ?? "cancelled turn").toBe("cancelled");
      await writeFile(mode, "ok");
    } else if (firstFault === "policy") {
      expect(crashed).toMatchObject({ status: "failed", resultJson: { finalizationReasonCode: "provider_policy_refusal",
        providerFailure: { providerCode: "provider_policy_refusal" } } });
      await writeFile(mode, "ok");
    } else {
      expect(crashed?.errorCode, crashed?.error ?? "resume").toBe("native_provider_process_crashed");
      expect(crashed!.error).toContain("run.attach");
      expect(crashed!.error).toContain("thread/resume");
      if (firstFault === "timeout") expect(crashed!.error).toMatch(/response timed out|exceeded its bounded response deadline/);
    }
    const checkpoint = first!.runnerProfileJson!.sessionCheckpoint as { sessionId: string; providerSessionId: string };
    const resume = `thread/resume:${checkpoint.sessionId}`;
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
    return { db, heartbeat, companyId, agentId, issueId, owner, first: first!, crashed: crashed!, holds, checkpoint, resume, status, cards, settle,
      drain, runs, edits, root, calls, turns, earlyPass: await earlyPass,
      opens: async () => (await readFile(calls, "utf8")).trim().split("\n"),
      async recover(fault: string) {
        await writeFile(mode, fault);
        await settleUnrecoverableExecutions(db, new Date());
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        return drain();
      } };
  }
  return task;
}
