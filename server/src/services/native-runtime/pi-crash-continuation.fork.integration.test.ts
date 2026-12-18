import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, issueRecoveryActions } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions, handOffAgedNativeTerminalHolds } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { requestTaskRetry } from "../task-retry.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";

// Real heartbeat preparation, runnerd, PRP, run completion, release and recovery. Only the external
// Pi process is a protocol fixture. Record what it actually opened, not the queue's sessionIdBefore.
describeEmbeddedPostgres("Pi provider crash at run.attach", () => {
  const fixture = nativeRestartFixture();
  async function task(firstFault: "exit" | "timeout" = "exit") {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json");
    const calls = join(root, "calls"), mode = join(root, "mode");
    await mkdir(root);
    await writeFile(mode, "ok");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, readFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'inherit', 'inherit'] });
createInterface({input:process.stdin}).on('line', line => {
  const {method, params} = JSON.parse(line);
  if (method === 'thread/start' || method === 'thread/resume') {
    appendFileSync(${JSON.stringify(calls)}, method + ':' + (params.threadId ?? '-') + '\\n');
    if (method === 'thread/resume') {
      const fault = readFileSync(${JSON.stringify(mode)}, 'utf8');
      if (fault === 'timeout') return;
      if (fault === 'exit') { child.stdin.end(); process.exit(1); }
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
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const profile = run!.runnerProfileJson!;
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model",
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [], stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: String(profile.environmentLeaseId), runId,
            normalizedSessionId: execution.session.normalizedSessionId, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => {
          const result = await (await backend).recoverSession!(session, options);
          process.stdout.write(`RECOVERY ${JSON.stringify({ session: session.sessionId, policy: session.providerRecoveryPolicy, recovered: result.recovered, reason: result.reason, failureClass: result.failureClass, calls: await readFile(calls, "utf8") })}\n`);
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
      const history = await runs();
      process.stdout.write(`RUNS ${JSON.stringify(history.map(r => ({id:r.id, status:r.status, err:r.error, code:r.errorCode, session:r.nativeSessionId,
        thread: (r.runnerProfileJson?.sessionCheckpoint as {providerSessionId?: string})?.providerSessionId, before:r.sessionIdBefore, after:r.sessionIdAfter})))}\n`);
      return history;
    }
    async function wake() {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return drain();
    }
    const [first] = await wake();
    expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    await writeFile(mode, firstFault);
    const [, crashed] = await wake();
    expect(crashed?.errorCode, crashed?.error ?? "resume").toBe("native_provider_process_crashed");
    expect(crashed?.nativeSessionId).toBe(first!.nativeSessionId);
    expect(crashed!.error).toContain("run.attach");
    expect(crashed!.error).toContain("thread/resume");
    const checkpoint = first!.runnerProfileJson!.sessionCheckpoint as { sessionId: string; providerSessionId: string };
    const resume = `thread/resume:${checkpoint.sessionId}`;
    const status = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status;
    const settle = async () => {
      await writeFile(mode, "ok");
      await settleUnrecoverableExecutions(db, new Date());
      expect(await holds()).toMatchObject([{ status: "resolved", ownerType: "system", evidence: {
        continuationDelivery: "pending", freshContinuation: { session: "kept", sourceRunId: crashed!.id } } }]);
    };
    return { db, heartbeat, companyId, agentId, issueId, owner, first: first!, crashed: crashed!, holds, drain, checkpoint, resume, status, settle,
      opens: async () => (await readFile(calls, "utf8")).trim().split("\n"),
      async recover(fault: string) {
        await writeFile(mode, fault);
        await settleUnrecoverableExecutions(db, new Date());
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        return drain();
      } };
  }

  realProcessIt.each(["system", "move_forward", "message", "/new"])("%s takes the recorded crash continuation once", async carrier => {
    const t = await task();
    expect(await t.status()).toBe("in_progress");
    expect(await t.holds()).toMatchObject([{ cause: "native_provider_process_crashed", ownerType: "system", status: "active" }]);
    await t.settle();
    if (carrier === "move_forward") {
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
    expect(next.contextSnapshot?.forceFreshSession === true).toBe(carrier === "/new");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, carrier === "/new" ? "thread/start:-" : t.resume]);
    expect(next.status, next.error ?? "reply").toBe("succeeded");
    if (carrier === "/new") expect(next.nativeSessionId).not.toBe(t.first.nativeSessionId);
    else expect(next).toMatchObject({ nativeSessionId: t.first.nativeSessionId, runnerProfileJson: { sessionCheckpoint: {
      sessionId: t.checkpoint.sessionId, providerSessionId: t.checkpoint.providerSessionId } } });
  }, 120_000);

  realProcessIt.each(["exit", "timeout"] as const)("a second %s on the same thread goes to the board once, never to a replacement", async fault => {
    const t = await task(fault);
    const runs = await t.recover(fault);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", nativeSessionId: t.first.nativeSessionId, errorCode: "native_provider_process_crashed" });
    expect(await t.status()).toBe("blocked");
    expect((await t.recover("ok"))).toHaveLength(3);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board", evidence: { runId: runs[2]!.id } }]);
    expect(await t.opens()).toHaveLength(3);
  }, 180_000);

  realProcessIt("refuses a checkpoint made incompatible before dispatch", async () => {
    const t = await task();
    await t.settle();
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{nativeToolContractFingerprint}', '"changed"'::jsonb)` }).where(eq(heartbeatRuns.id, t.crashed.id));
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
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
