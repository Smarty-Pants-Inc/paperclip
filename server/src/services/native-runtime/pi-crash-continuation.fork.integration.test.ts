import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog, agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issueComments, issues, issueRecoveryActions, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { attentionService } from "../attention.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions, handOffAgedNativeTerminalHolds } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { requestTaskRetry } from "../task-retry.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";
import { createSystemRecovery } from "../system-recovery-state.js";
import { assignedWorkSweep } from "../recovery/assigned-work-sweep.js";
import { issueService } from "../issues.js";
import { contextCompactionService, contextCompactionSupport } from "../context-compaction.js";
import { models } from "@paperclipai/adapter-codex-local";

// Real heartbeat, runnerd, PRP, run completion and release. The Pi command at native-session-executor.ts:25436
// and runner-provider-launch.ts:255-262 is the process boundary. Its frames follow the Pi driver's responses:
// startup refusal -32000 with typed data.providerFailure, thread identity, initialize and turn. Runner traffic,
// not sessionIdBefore, proves the requested thread. The release rig separately checks the installed Pi driver.
describeEmbeddedPostgres("Pi provider crash at run.attach", () => {
  const fixture = nativeRestartFixture();
  async function task(firstFault: "exit" | "timeout" = "exit", duringCrash?: "workspace" | "message" | "publication" | "reset" | "compact" | "compact-ready" | "chat") {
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
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line);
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
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: model,
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [], stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const edits: { holdClaim?: boolean; awaitReview?: boolean; beforeCheckout?: () => Promise<void>; beforeDispatch?: () => Promise<void>;
      duringSetup?: () => Promise<void>; afterResume?: () => Promise<void> } = {};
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
      }, openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => {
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
    await writeFile(mode, firstFault);
    const compaction = duringCrash === "compact" ? await contextCompactionService(db, { wakeup: heartbeat.wakeup }).request({
      companyId, issue: { id: issueId, assigneeAgentId: agentId, status: "in_progress" }, userId: owner }) : null;
    const [, crashed] = compaction ? await drain() : await wake();
    if (compaction) expect(crashed?.contextSnapshot?.contextCompactionRequestId).toBe(compaction.requestId);
    expect(crashed?.errorCode, crashed?.error ?? "resume").toBe("native_provider_process_crashed");
    expect(crashed?.nativeSessionId).toBe(first!.nativeSessionId);
    expect(crashed!.error).toContain("run.attach");
    expect(crashed!.error).toContain("thread/resume");
    if (firstFault === "timeout") expect(crashed!.error).toMatch(/response timed out|exceeded its bounded response deadline/);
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

  realProcessIt.each(["system", "move_forward", "run-detail Retry", "message", "/new"])("%s takes the recorded crash continuation once", async carrier => {
    const t = await task();
    expect(await t.status()).toBe("in_progress");
    expect(await t.cards()).toHaveLength(0);
    expect(await t.holds()).toMatchObject([{ cause: "native_provider_process_crashed", ownerType: "system", status: "active" }]);
    await t.settle();
    if (carrier === "run-detail Retry") {
      await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
        failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId, taskId: t.issueId }, contextSnapshot: { actorId: t.owner, responsibleUserId: t.owner,
          triggeredBy: "board", forceFreshSession: false } });
    } else if (carrier === "move_forward") {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
        actorSource: "local_implicit", observedRunId: t.crashed.id, retryAction: "move_forward", idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    } else if (carrier !== "system") {
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
        authorType: "user", authorUserId: t.owner, body: carrier === "/new" ? "/new" : "Check April too." }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment",
          wakeReason: "issue_commented", ...(carrier === "/new" ? { forceFreshSession: true } : {}) } });
    }
    const runs = await t.recover("ok");
    expect(runs).toHaveLength(3);
    const next = runs[2]!;
    if (carrier === "run-detail Retry") expect(next).toMatchObject({ retryOfRunId: t.crashed.id,
      contextSnapshot: { wakeReason: "retry_failed_run", requireSameSession: true } });
    expect(next.contextSnapshot?.forceFreshSession === true).toBe(carrier === "/new");
    if (carrier === "move_forward") {
      // Retry on this projectless task selects an isolated workspace. With the implicit reset
      // cleared, the workspace check still refuses the rebind; it must not start a fresh thread.
      expect(next.contextSnapshot?.taskRetryRequestId).toBeTruthy();
      expect(next.errorCode).toBe("native_checkpoint_resume_refused");
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
      return;
    }
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, carrier === "/new" ? "thread/start:-" : t.resume]);
    expect(next.status, next.error ?? "reply").toBe("succeeded");
    const [reply] = await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, next.id));
    expect(reply).toMatchObject({ schemaStatus: "accepted", resultJson: { result: { summary: "March checked." } } });
    if (carrier === "/new") expect(next.nativeSessionId).not.toBe(t.first.nativeSessionId);
    else expect(next).toMatchObject({ nativeSessionId: t.first.nativeSessionId, runnerProfileJson: { sessionCheckpoint: {
      sessionId: t.checkpoint.sessionId, providerSessionId: t.checkpoint.providerSessionId } } });
  }, 120_000);

  realProcessIt.each(["duringSetup", "afterResume"] as const)("a board block before the first turn wins: %s", async phase => {
    const t = await task();
    await t.settle();
    const unblockDescriptor = { owner: { userId: t.owner }, action: "Wait for the April report." };
    t.edits[phase] = async () => {
      delete t.edits[phase];
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
    };
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ opened: await t.opens(), turns: await readFile(t.turns, "utf8"), reserved: runs[2]?.resultJson?.firstTurnDispatchCommitted,
      status: issue?.status, unblockDescriptor: issue?.unblockDescriptor }).toEqual({
      opened: ["thread/start:-", t.resume, ...(phase === "afterResume" ? [t.resume] : [])], turns: "turn\n", reserved: undefined,
      status: "blocked", unblockDescriptor });
    expect((await t.holds()).filter(h => h.status === "active")).toHaveLength(0);
    expect(await t.recover("ok")).toHaveLength(3);
  }, 120_000);

  realProcessIt("replaying an adopted run-detail Retry after release returns the same run", async () => {
    const t = await task();
    await t.settle();
    t.edits.holdClaim = true;
    t.edits.awaitReview = true;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const click = () => t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const adopted = await click();
    expect((await click())?.id).toBe(adopted!.id);
    t.edits.holdClaim = false;
    const runs = await t.recover("ok");
    expect(runs[2], runs[2]?.error ?? "adopted").toMatchObject({ status: "succeeded", id: adopted!.id });
    expect(await t.status()).toBe("in_review");
    const replay = await click();
    const after = await t.drain();
    expect({ id: replay?.id, runs: after.length, calls: await t.opens() }).toEqual({ id: adopted!.id, runs: 3,
      calls: ["thread/start:-", t.resume, t.resume] });
    expect(await t.db.select({ status: agentWakeupRequests.status, actor: agentWakeupRequests.requestedByActorId })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.runId, adopted!.id),
        eq(agentWakeupRequests.reason, "retry_failed_run")))).toEqual([{ status: "coalesced", actor: t.owner }]);
  }, 120_000);

  realProcessIt("a first Retry after automatic release is not a replay of a click that never happened", async () => {
    const t = await task();
    t.edits.awaitReview = true;
    const runs = await t.recover("ok");
    expect(runs[2]?.status).toBe("succeeded");
    expect(await t.status()).toBe("in_review");
    const retry = await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const after = await t.drain();
    expect(after[3]).toMatchObject({ id: retry!.id, retryOfRunId: t.crashed.id, contextSnapshot: { forceFreshSession: true } });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, "thread/start:-"]);
  }, 120_000);

  realProcessIt("run-detail Retry adopts the queued automatic crash successor unchanged", async () => {
    const t = await task();
    await t.settle();
    t.edits.holdClaim = true;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const queued = (await t.runs())[2]!;
    expect(queued).toMatchObject({ status: "queued", retryOfRunId: t.crashed.id,
      contextSnapshot: { requireSameSession: true, wakeReason: "issue_recovery_action_restored" } });
    const retry = await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const after = (await t.runs())[2]!;
    t.edits.holdClaim = false;
    const runs = await t.recover("ok");
    expect({ adopted: retry?.id, status: runs[2]?.status, reset: after.contextSnapshot?.forceFreshSession === true,
      calls: await t.opens(), attempts: runs.length }).toEqual({ adopted: queued.id, status: "succeeded", reset: false,
      calls: ["thread/start:-", t.resume, t.resume], attempts: 3 });
    expect(after.contextSnapshot).toEqual(queued.contextSnapshot);
  }, 120_000);

  realProcessIt("Agent Chat with unchanged ownership still resumes the task conversation", async () => {
    const t = await task("exit", "chat");
    const runs = await t.recover("ok");
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId,
      contextSnapshot: { conversationMode: true, requireSameSession: true } });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt("Agent Chat keeps a board block committed after automatic claim", async () => {
    const t = await task("exit", "chat");
    await t.settle();
    const unblockDescriptor = { owner: { userId: t.owner }, action: "Wait for the April report." };
    t.edits.beforeCheckout = async () => {
      delete t.edits.beforeCheckout;
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
    };
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ status: issue!.status, unblockDescriptor: issue!.unblockDescriptor, run: runs[2]?.status, calls: await t.opens() })
      .toEqual({ status: "blocked", unblockDescriptor, run: "cancelled", calls: ["thread/start:-", t.resume] });
  }, 120_000);

  realProcessIt("Compact now cannot take a pending task recovery or its saved Retry", async () => {
    const t = await task("exit", "compact-ready");
    await t.settle();
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: t.crashed.id, retryAction: "move_forward", idempotencyKey: randomUUID() });
    expect(retry.accepted).toBe(true);
    const receipt = async () => (await t.db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId!)))[0];
    expect(await receipt()).toEqual({ status: "deferred_issue_execution", runId: null });
    const compact = await contextCompactionService(t.db, { wakeup: t.heartbeat.wakeup }).request({ companyId: t.companyId,
      issue: { id: t.issueId, assigneeAgentId: t.agentId, status: "in_progress" }, userId: t.owner }).catch(error => error.code);
    // Inspect the committed admission before resumeQueuedRuns can independently
    // promote the person's Retry. Only the task wake may absorb that receipt.
    expect({ compact, receipt: await receipt(), delivery: (await t.holds())[0]!.evidence.continuationDelivery })
      .toEqual({ compact: "agent_busy", receipt: { status: "deferred_issue_execution", runId: null }, delivery: "pending" });
    const runs = await t.recover("ok");
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(runs[2]!.contextSnapshot?.contextCompactionRequestId).toBeUndefined();
    expect(await receipt()).toEqual({ status: "coalesced", runId: runs[2]!.id });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt.each(["pending", "queued", "promoted", "revoked"])("Retry of a different failed run does not change the %s keep", async timing => {
    const t = await task();
    const earlier = randomUUID();
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, id: earlier,
      status: "failed", createdAt: new Date(t.first.createdAt.getTime() - 1), finishedAt: t.first.createdAt,
      errorCode: "adapter_failed", contextSnapshot: { issueId: t.issueId },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    await t.settle();
    if (timing !== "pending") {
      t.edits.awaitReview = timing === "promoted" || timing === "revoked";
      t.edits.holdClaim = true;
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    }
    const queued = (await t.runs()).find(run => run.status === "queued");
    const click = () => t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: earlier, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const retry = await click();
    if (timing !== "pending") {
      expect(queued?.retryOfRunId).toBe(t.crashed.id);
      expect(retry?.id).not.toBe(queued!.id);
      expect((await t.runs()).find(run => run.id === queued!.id)?.contextSnapshot).toEqual(queued!.contextSnapshot);
      if (timing === "promoted") expect(await click()).toBeNull();
      const receipts = () => t.db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
        .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId),
          sql`${agentWakeupRequests.payload}->>'runDetailRetryOfRunId' = ${earlier}`));
      expect(await receipts()).toEqual([{ status: "deferred_issue_execution", runId: null }]);
      if (timing === "revoked") await t.db.update(heartbeatRuns).set({ errorCode: "native_session_cleanup_quarantined" })
        .where(eq(heartbeatRuns.id, earlier));
      t.edits.holdClaim = false;
      const runs = await t.recover("ok");
      expect(runs.find(run => run.id === queued!.id)).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
      if (timing === "promoted") {
        const promoted = runs.find(run => run.contextSnapshot?.previousRunId === earlier);
        expect(promoted, `status: ${await t.status()}, runs: ${runs.length}`).toMatchObject({ retryOfRunId: earlier,
          contextSnapshot: { wakeReason: "retry_failed_run", forceFreshSession: true } });
        expect((await click())?.id).toBe(promoted!.id);
        expect(await t.drain()).toHaveLength(5);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, "thread/start:-"]);
        return;
      }
      expect(await receipts()).toEqual([{ status: "cancelled", runId: null }]);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
      return;
    }
    const runs = await t.recover("ok");
    expect(runs.find(run => run.id === retry?.id)).toMatchObject({ retryOfRunId: earlier, status: "succeeded",
      contextSnapshot: { forceFreshSession: true } });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
  }, 120_000);

  realProcessIt("Reset Sessions during the publication wait cannot be undone by failure completion", async () => {
    const t = await task("exit", "reset");
    expect(t.earlyPass).toEqual({ pointer: t.first.id, owner: "system" });
    const runs = await t.recover("ok");
    expect({ calls: await t.opens(), runs: runs.length }).toEqual({ calls: ["thread/start:-", t.resume], runs: 2 });
    expect(await t.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, t.companyId),
      eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)))).toEqual([]);
  }, 120_000);

  realProcessIt.each(["pending", "claimed", "selected", "backend setup"])("Reset Sessions wins over a %s Pi recovery", async phase => {
    const t = await task();
    await t.settle();
    const reset = async () => {
      const result = await t.heartbeat.resetRuntimeSession(t.agentId, phase === "pending" ? undefined : { taskKey: t.issueId });
      expect(result?.clearedTaskSessions).toBe(1);
    };
    if (phase === "pending") await reset();
    else if (phase === "claimed") t.edits.beforeCheckout = reset;
    else if (phase === "backend setup") t.edits.duringSetup = async () => { delete t.edits.duringSetup; await reset(); };
    else t.edits.beforeDispatch = reset;
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await t.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, t.companyId),
      eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)))).toEqual([]);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
    if (phase === "pending") {
      expect(runs).toHaveLength(2);
      expect((await t.holds())[0]!.evidence.continuationDelivery).toBe("invalidated");
    }
    expect(await t.recover("ok")).toHaveLength(runs.length);
  }, 120_000);

  realProcessIt("a different session writer cannot authorize a kept crash even with the same session id", async () => {
    const t = await task();
    await t.settle();
    t.edits.beforeDispatch = async () => {
      await t.db.update(agentTaskSessions).set({ lastRunId: t.first.id }).where(and(eq(agentTaskSessions.companyId, t.companyId),
        eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)));
    };
    await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await t.db.select({ lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId))))
      .toEqual([{ lastRunId: t.first.id }]);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
  }, 120_000);

  realProcessIt("Compact now cannot turn into task work after a Pi crash", async () => {
    const t = await task("exit", "compact");
    const runs = await t.recover("ok");
    expect({ calls: await t.opens(), runs: runs.length }).toEqual({ calls: ["thread/start:-", t.resume], runs: 2 });
    expect(await t.holds()).toMatchObject([{ status: "active", ownerType: "board" }]);
  }, 120_000);

  realProcessIt.each(["exit", "timeout"] as const)("a second %s on the same thread goes to the board once, never to a replacement", async fault => {
    const t = await task(fault);
    const runs = await t.recover(fault);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", nativeSessionId: t.first.nativeSessionId, errorCode: "native_provider_process_crashed" });
    if (fault === "timeout") expect(runs[2]!.error).toMatch(/response timed out|exceeded its bounded response deadline/);
    expect(await t.status()).toBe("blocked");
    expect((await t.cards()).filter(item => item.subject.kind === "recovery_action")).toHaveLength(1);
    // Recovery of this run's files can finish after the crash. It does not authorize a third turn.
    const runId = runs[2]!.id;
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `workspace:${runId}`, status: "resolved", outcome: "blocked",
      ownerType: "system", returnOwnerAgentId: t.agentId, nextAction: "Files saved.", evidence: { runId,
        workspaceRestoreFailure: "restore_failed", systemRecovery: { ...createSystemRecovery(runId), state: "complete" },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked" } } });
    expect((await ensureFreshContinuation(t.db, { companyId: t.companyId, runId, trigger: "held_recovery" })).kind).toBe("person_owned");
    expect(await t.recover("ok")).toHaveLength(3);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board", evidence: { runId: runs[2]!.id } }]);
    expect(await t.opens()).toHaveLength(3);
  }, 180_000);

  realProcessIt.each(["changed contract", "different session", "non-Pi", "other source", "wrong delivery", "missing keep"])(
    "refuses a superseded source before dispatch: %s", async mismatch => {
    const t = await task();
    await t.settle();
    const profile = t.crashed.runnerProfileJson!;
    const execution = profile.nativeExecutionInput as NativeExecutionInput;
    if (mismatch === "missing keep") {
      await t.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,session}'` })
        .where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    } else if (mismatch === "wrong delivery") {
      await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
        '{crashSession,nativeSessionId}', to_jsonb(${randomUUID()}::text))` }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    } else {
      await t.db.update(heartbeatRuns).set(mismatch === "other source" ? { errorCode: "native_session_interrupted" }
        : mismatch === "different session" ? { nativeSessionId: randomUUID() }
        : { runnerProfileJson: { ...profile, ...(mismatch === "non-Pi" ? { nativeExecutionInput: {
          ...execution, provider: { kind: "codex", model: "test-model" } } } : { nativeToolContractFingerprint: "changed" }) } })
        .where(eq(heartbeatRuns.id, t.crashed.id));
    }
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
  }, 120_000);

  realProcessIt("release finds the exact crash watchdog even with a resolved sibling already present", async () => {
    const t = await task("exit", "workspace");
    expect(await t.holds()).toHaveLength(2);
    expect(await t.status()).toBe("in_progress");
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "system", evidence: { runId: t.crashed.id } }]);
    const runs = await t.recover("ok");
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt("a person's saved input waiting at the crash is for the board, not a fresh conversation", async () => {
    const t = await task("exit", "message");
    expect(await t.recover("ok")).toHaveLength(2);
    expect(await t.holds()).toMatchObject([{ ownerType: "board", status: "active" }]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 120_000);

  realProcessIt("a provider that refuses the kept resume cannot create a fresh successor", async () => {
    const t = await task();
    const runs = await t.recover("refuse");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", nativeSessionId: t.first.nativeSessionId, errorCode: "native_checkpoint_resume_refused" });
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
    expect(await t.recover("ok")).toHaveLength(3);
  }, 120_000);

  realProcessIt("disposition before session publication waits for completion and then resumes once", async () => {
    const t = await task("exit", "publication");
    expect(t.earlyPass).toEqual({ pointer: t.first.id, owner: "system" });
    const runs = await t.recover("ok");
    expect(runs).toHaveLength(3);
    expect(runs[2]).toMatchObject({ nativeSessionId: t.first.nativeSessionId, status: "succeeded" });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt.each(["age", "excluded Retry"])("board handoff fences the assigned-work sweep and records the block: %s", async reason => {
    const t = await task();
    const at = new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1_000);
    if (reason === "age") await handOffAgedNativeTerminalHolds(t.db, at);
    else {
      // The durable Retry marker of a run which already kept its session.
      await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...t.crashed.contextSnapshot, taskRetryRequestId: randomUUID() } })
        .where(eq(heartbeatRuns.id, t.crashed.id));
      await settleUnrecoverableExecutions(t.db, new Date());
    }
    expect(await t.holds()).toMatchObject([{ ownerType: "board", status: "active" }]);
    const sweep = assignedWorkSweep(t.db, { enqueueWakeup: t.heartbeat.wakeup, now: () => at });
    const check = await sweep.checkIssue({ companyId: t.companyId, issueId: t.issueId });
    const runs = await t.drain();
    expect(runs, `sweep: ${check?.outcome}`).toHaveLength(2);
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(issue!.status).toBe("blocked");
    expect((await t.holds())[0]!.evidence.nativeFailureBlock).toEqual({ runId: t.crashed.id, statusVersion: issue!.statusVersion });
    const blocks = await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId),
      eq(activityLog.runId, t.crashed.id), eq(activityLog.action, "issue.updated")));
    expect(blocks).toMatchObject([{ details: { status: "blocked", previousStatus: "in_progress", unblockOwner: "board" } }]);
  }, 120_000);

  realProcessIt("ordinary system admission cannot race the watchdog or bypass a board wait", async () => {
    const t = await task();
    const wake = () => t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      payload: { issueId: t.issueId, mutation: "assigned_work_invariant" }, requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, source: "issue.assigned_work_invariant", previousRunId: t.crashed.id } });
    const before = await wake();
    await t.drain();
    expect(before?.id).toBeUndefined();
    await handOffAgedNativeTerminalHolds(t.db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1));
    const after = await wake();
    expect(await t.drain()).toHaveLength(2);
    expect(after?.id).toBeUndefined();
  }, 120_000);

  realProcessIt("age handoff cannot block a newer task decision", async () => {
    const t = await task();
    const taskAfterReview = await issueService(t.db).update(t.issueId, { status: "in_review" });
    await handOffAgedNativeTerminalHolds(t.db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1));
    const [after] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(after).toMatchObject({ status: "in_review", statusVersion: taskAfterReview!.statusVersion });
    expect((await t.holds()).filter(h => h.status === "active")).toHaveLength(0);
  }, 120_000);

  realProcessIt("reassignment invalidates the former agent's pending crash decision before the new assignment", async () => {
    const t = await task();
    await t.settle();
    const nextAgent = randomUUID();
    await t.db.insert(agents).values({ id: nextAgent, companyId: t.companyId, name: "New worker", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" },
      runtimeConfig: {}, permissions: {} });
    await issueService(t.db).update(t.issueId, { assigneeAgentId: nextAgent });
    const pending = (await t.holds())[0]!.evidence.continuationDelivery;
    await t.heartbeat.wakeup(nextAgent, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: t.issueId, mutation: "update" }, requestedByActorType: "user", requestedByActorId: t.owner,
      contextSnapshot: { issueId: t.issueId, source: "issue.update" } });
    await t.drain();
    const [next] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, nextAgent));
    expect({ pending, status: next?.status, retryOf: next?.retryOfRunId, exact: next?.contextSnapshot?.requireSameSession,
      delivery: (await t.holds())[0]!.evidence.continuationDelivery }).toEqual({ pending: "invalidated", status: "succeeded",
      retryOf: null, exact: undefined, delivery: "invalidated" });
    expect(await t.recover("ok")).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
  }, 120_000);

  realProcessIt.each(["backlog", "blocked", "in_progress"] as const)("a board move to %s wins before crash admission", async status => {
    const t = await task();
    await t.settle();
    const unblockDescriptor = status === "blocked" ? { owner: { userId: t.owner }, action: "Wait for the April report." } : null;
    await deliverReconciledExecutions(t.db, async (agentId, wake) => {
      // The worker read the old status but has not acquired the admission lock. Returning
      // to in_progress after parking is a different decision even with the same assignee.
      if (status === "in_progress") await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "backlog" });
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status, unblockDescriptor });
      return t.heartbeat.wakeup(agentId, wake);
    });
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ status: issue!.status, unblockDescriptor: issue!.unblockDescriptor, attempts: runs.length,
      delivery: (await t.holds())[0]!.evidence.continuationDelivery, calls: await t.opens() }).toEqual({ status, unblockDescriptor,
      attempts: 2, delivery: "invalidated", calls: ["thread/start:-", t.resume] });
  }, 120_000);

  realProcessIt.each(["beforeCheckout", "beforeDispatch"] as const)("a board block after claim wins: %s", async phase => {
    const t = await task();
    await t.settle();
    const unblockDescriptor = { owner: { userId: t.owner }, action: "Wait for the April report." };
    t.edits[phase] = async () => {
      delete t.edits[phase];
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
    };
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ status: issue!.status, unblockDescriptor: issue!.unblockDescriptor, run: runs[2]?.status, calls: await t.opens() })
      .toEqual({ status: "blocked", unblockDescriptor, run: "cancelled", calls: ["thread/start:-", t.resume] });
    expect(await t.recover("ok")).toHaveLength(3);
  }, 120_000);

  realProcessIt.each(["a direct adapter", "a different Runner provider"])("a switch to %s stops the Pi recovery at the board once", async provider => {
    const t = await task();
    await t.settle();
    await t.db.update(agents).set(provider === "a direct adapter" ? {
      adapterType: "process", adapterConfig: { command: process.execPath, cwd: t.root,
        args: ["-e", `require('node:fs').appendFileSync(${JSON.stringify(t.calls)}, 'direct\\n')`] },
    } : { adapterConfig: { provider: "codex", model: "example/model" } }).where(eq(agents.id, t.agentId));
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await t.status()).toBe("blocked");
    expect((await t.holds()).map(h => ({ ownerType: h.ownerType, status: h.status, cause: h.cause, note: h.resolutionNote })))
      .toEqual([{ ownerType: "board", status: "active", cause: "native_provider_process_crashed", note: null }]);
    expect((await t.cards()).filter(item => item.subject.kind === "recovery_action")).toHaveLength(1);
    expect(runs[2]).toMatchObject({ status: "cancelled", errorCode: "continuation_provider_changed",
      resultJson: { executionRecovery: { providerWorkStarted: false } } });
    const sweep = assignedWorkSweep(t.db, { enqueueWakeup: t.heartbeat.wakeup, now: () => new Date() });
    await sweep.checkIssue({ companyId: t.companyId, issueId: t.issueId });
    expect(await t.recover("ok")).toHaveLength(3);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
    if (provider === "a direct adapter") {
      // The configured process still runs when asked independently, outside this recovery.
      await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        requestedByActorType: "user", requestedByActorId: t.owner });
      await t.drain();
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, "direct"]);
    }
  }, 120_000);

  realProcessIt("a resolved workspace sibling cannot continue a crash the board holds", async () => {
    const t = await task();
    await handOffAgedNativeTerminalHolds(t.db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1));
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `workspace:${t.crashed.id}`, status: "resolved", outcome: "blocked",
      ownerType: "system", returnOwnerAgentId: t.agentId, nextAction: "Files saved.", evidence: { runId: t.crashed.id,
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: t.crashed.id, replay: "blocked" } } });
    const result = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: t.crashed.id, trigger: "held_recovery" });
    expect(result.kind).toBe("person_owned");
    expect(await t.recover("ok")).toHaveLength(2);
  }, 120_000);
});
