import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { instanceSettingsService } from "../instance-settings.js";
import { codexResumeTimeoutEnabled } from "./codex-resume-decision.fork.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import express from "express";
import request from "supertest";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { instanceSettingsRoutes } from "../../routes/instance-settings.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { assignedWorkSweep } from "../recovery/assigned-work-sweep.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";
import { applyProviderCrashHistory } from "./native-session-executor.js";
import { findNativeSessionResumeRun, rebindNativeSessionCheckpoint } from "./native-session-resume.js";

// Fork: real persisted task pointer, native selection, app-server driver, Runner and PRP.
// Only the app-server process is a fixture. Record the requests even if no reply arrives.
describeEmbeddedPostgres("Codex conversation recovery", () => {
  const fixture = nativeRestartFixture();
  realProcessIt.each(["default off block", "default off reset", "off name refused", "answered", "state unavailable", "no answer", "repeat", "backlog", "blocked", "reset", "provider",
    "direct adapter", "reset during setup", "blocked after resume", "blocked before checkout",
    "reset at selection", "provider after queue", "reset after queue", "blocked after queue", "person comments first",
    "name refused", "default off read failed", "blocked during second silence", "disabled during second silence",
    "disabled before settlement", "disabled before delivery", "disabled after queue"] as const)("thread/resume: %s", async fault => {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const settings = instanceSettingsService(db);
    const toggle = (enabled: boolean) => settings.updateExperimental({ enableCodexResumeTimeoutRecovery: enabled });
    const off = fault.startsWith("default off") || fault === "off name refused";
    const missingState = fault === "state unavailable" || fault.endsWith("name refused");
    const duringSilence = fault.endsWith("during second silence");
    const healthy = fault === "answered" || fault === "default off read failed";
    let failedRead = false;
    // The instance setting survives the preceding task. Keep the initial absent-key cases untouched.
    if (!off || fault === "default off read failed") await toggle(!off);
    expect(await codexResumeTimeoutEnabled(db)).toBe(!off);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), command = join(root, "codex"), report = join(root, "result.json"), calls = join(root, "calls");
    await mkdir(root);
    await writeFile(command, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, existsSync, writeFileSync } = require('node:fs');
const withheld = ${JSON.stringify(join(root, "withheld"))};
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'inherit', 'inherit'] });
createInterface({input:process.stdin}).on('line', line => {
  const {method, params} = JSON.parse(line);
  if (['thread/start','thread/resume','turn/start'].includes(method)) appendFileSync(${JSON.stringify(calls)}, method + ':' + (params.threadId ?? '-') + '\\n');
  if (method === 'thread/resume' && (${fault === "repeat" || duringSilence} || (${!healthy && !missingState} && !existsSync(withheld)))) {
    writeFileSync(withheld, 'first');
    return;
  }
  child.stdin.write(line+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(agents).values({ companyId, id: agentId, name: "Worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the ledger", status: "in_progress", responsibleUserId: owner,
      assigneeAgentId: agentId, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const run = async (id: string) => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, id))))[0]!;
    let firstRun: string | undefined;
    async function driver(execution: NativeExecutionInput) {
      const { runId, executionWorkspaceId } = execution.binding;
      firstRun ??= runId;
      const { runnerInstanceId } = await run(runId);
      const { revision, criteria } = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Checked.",
        completionClaim: { contractRevision: revision, objectiveSatisfied: true,
          criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: runnerInstanceId!, codexTransportFactory: recovery => {
        // Reopen the original durable root, or a new empty allocation when no state survived.
        // A fresh open always has its own directory; never overwrite the old one.
        const directory = recovery?.persistedSession && !missingState ? firstRun! : runId;
        const bundle = createRunnerdCodexTransport({ codexResumeTimeoutEnabled: async () => {
          if (fault !== "default off read failed") return codexResumeTimeoutEnabled(db);
          // A read-only connection refuses SELECT FOR SHARE. Only the rollout probe fails.
          return db.transaction(async tx => {
            await tx.execute(sql`set transaction read only`);
            return codexResumeTimeoutEnabled(tx).catch(error => { failedRead = true; throw error; });
          });
        },
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command,
          codexArgs: [], stateDirectory: join(root, directory), lifecyclePolicy: execution.session.lifecyclePolicy,
          resumeProviderSession: recovery?.persistedSession, providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: runnerInstanceId!, environmentLeaseId: executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    function boardApp() {
      const app = express();
      app.use(express.json());
      app.use((req, _res, done) => {
        req.actor = { type: "board", source: "local_implicit", userId: owner, companyIds: [companyId] };
        done();
      });
      app.use("/api", agentRoutes(db));
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(root))));
      app.use(errorHandler);
      return app;
    }
    let holdClaim = false;
    let beforeSelection: (() => Promise<void>) | undefined, beforeCheckout: (() => Promise<void>) | undefined,
      duringSetup: (() => Promise<void>) | undefined,
      afterResume: (() => Promise<void>) | undefined;
    const backends: string[] = [];
    const heartbeat = heartbeatService(db, {
      runStartHandover: { isYielding: () => holdClaim, refreshIfStale: () => null },
      beforeRunAttempt: async () => beforeCheckout?.(),
      beforeNativeRuntimeSelection: async () => beforeSelection?.(),
      nativeSessionBackendFactory: execution => {
      backends.push(execution.provider.kind);
      const backend = driver(execution);
      return {
        descriptor: async () => {
          const descriptor = await (await backend).descriptor();
          await duringSetup?.();
          return descriptor;
        },
        openSession: async input => (await backend).openSession(input),
        recoverSession: async (snapshot, options) => {
          const result = await (await backend).recoverSession!(snapshot, options);
          if (result.recovered) await afterResume?.();
          if (fault === "state unavailable") expect(result.failureClass).toBe("provider_state_incompatible");
          if ((fault === "no answer" || fault === "repeat") && !result.recovered) {
            expect.soft(result.reason).toContain("thread/resume response timed out");
            expect.soft(result).toMatchObject({ failureClass: "provider_process_crashed", providerFailedStage: "thread_open", providerStartFailureKind: "timeout" });
          }
          const counted = await applyProviderCrashHistory(db, execution, snapshot, null, result);
          if (fault === "repeat" && !counted.recovered && counted.repeatedProviderCrash) {
            // Even two real timeouts do not authorize a different thread or a forbidden replacement.
            for (const other of [{ ...snapshot, providerSessionId: randomUUID() },
              { ...snapshot, providerRecoveryPolicy: "same_session_only" as const }]) {
              expect(await applyProviderCrashHistory(db, execution, other, null, result)).not.toHaveProperty("repeatedProviderCrash", true);
            }
          }
          return counted;
        },
      };
    } });
    async function drain() {
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
    }
    async function wake() {
      const queued = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      await drain();
      return run(queued!.id);
    }
    const first = await wake();
    expect(first.status, first.error ?? "opening turn").toBe("succeeded");
    const checkpoint = first.runnerProfileJson!.sessionCheckpoint as { sessionId: string };
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (fault.endsWith("name refused")) {
      await db.execute(sql`create or replace function reject_name() returns trigger language plpgsql as $$
        begin raise exception 'name unavailable'; end; $$`);
      await db.execute(sql`create trigger reject_name before update on heartbeat_runs for each row
        when (new.runner_profile_json ? 'sessionContinuity' and not (old.runner_profile_json ? 'sessionContinuity'))
        execute function reject_name()`);
    }
    const next = await wake().finally(async () => {
      if (fault.endsWith("name refused")) await db.execute(sql`drop trigger reject_name on heartbeat_runs`);
    });
    const methods = (await readFile(calls, "utf8")).trim().split("\n");
    const events = await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, next.id)));
    const notice = (id: string) => db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      sql`${issueComments.presentation}->>'kind' = 'system_notice'`, sql`${issueComments.metadata}->>'sourceRunId' = ${id}`));
    const notices = await notice(next.id);
    if (!off && !missingState) expect(notices).toHaveLength(0);
    const opened = methods.filter(call => call.startsWith("thread/"));
    const resume = `thread/resume:${checkpoint.sessionId}`;
    expect(next.nativeSessionId).toBe(first.nativeSessionId);
    if (fault.endsWith("name refused")) {
      const traces = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, next.id),
        sql`${heartbeatRunEvents.payload}->>'span' = 'provider.session.continuity_break'`));
      expect(traces).toHaveLength(1);
      expect(opened).toEqual(["thread/start:-", "thread/start:-"]);
      expect(next.status).toBe("succeeded");
      expect(next.runnerProfileJson?.sessionContinuity).toBeUndefined();
      return;
    }
    if (fault === "default off read failed") {
      expect(failedRead).toBe(true);
      expect(opened).toEqual(["thread/start:-", resume]);
      expect(next.status).toBe("succeeded");
      expect(events).toContainEqual({ type: "session.resumed" });
      expect(notices).toHaveLength(0);
      return;
    }
    if (off) {
      // A mixed fleet must never receive a release or successor which an old worker can claim.
      holdClaim = true;
      await settleUnrecoverableExecutions(db);
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      const app = boardApp();
      const reset = fault === "default off reset";
      const response = reset
        ? await request(app).post(`/api/agents/${agentId}/runtime-state/reset-session`).send({ taskKey: issueId })
        : await request(app).patch(`/api/issues/${issueId}`).send({ status: "blocked",
          unblockDescriptor: { owner: { userId: owner }, action: "Wait for a decision." } });
      expect(response.status, response.body.error).toBe(200);
      holdClaim = false;
      await heartbeat.resumeQueuedRuns();
      await drain();
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId))).toHaveLength(2);
      expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);
      expect(next.status).toBe("succeeded");
      expect(next.resultJson?.providerCrash).toBeUndefined();
      expect(next.runnerProfileJson?.sessionContinuity).toBeUndefined();
      expect(opened).toEqual(["thread/start:-", resume, "thread/start:-"]);
      if (reset) expect(await heartbeat.listTaskSessions(agentId)).toHaveLength(0);
      else expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "blocked" }]);
      return;
    }
    if (fault === "state unavailable") {
      expect(next.status, next.error ?? "replacement").toBe("succeeded");
      expect(opened).toEqual(["thread/start:-", "thread/start:-"]);
      expect(events).toContainEqual({ type: "session.started" });
      const reason = "The saved provider state was unavailable when the conversation resumed.";
      expect.soft(next.runnerProfileJson?.sessionContinuity).toMatchObject({ freshWithPriorConversation: true, reason });
      expect(notices).toHaveLength(1);
      expect(notices[0]!.metadata?.sections).toMatchObject([{ rows: [expect.objectContaining({ type: "key_value", value: reason }), expect.anything()] }]);
      return;
    }
    expect.soft(opened).toEqual(["thread/start:-", resume]);
    expect.soft(events).not.toContainEqual({ type: "session.started" });
    if (fault === "answered") {
      expect(next.status, next.error ?? "resumed").toBe("succeeded");
      expect(events).toContainEqual({ type: "session.resumed" });
    } else {
      expect.soft(next).toMatchObject({ status: "failed", errorCode: "native_session_interrupted",
        resultJson: { providerCrash: { provider: "codex", kind: "timeout", failedStage: "thread_open" } } });
      const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
        eq(issueRecoveryActions.sourceIssueId, issueId)));
      expect(await holds()).toMatchObject([{ ownerType: "system", cause: "native_session_interrupted" }]);
      expect.soft(await readProviderAttemptOutcome(db, { runId: next.id, sinceSeq: 0 })).toBe("provider_not_started");
      expect(methods.filter(call => call.startsWith("turn/start"))).toHaveLength(1);
      const pointers = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
        eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId), eq(agentTaskSessions.adapterType, "paperclip_runner")));
      expect(pointers).toMatchObject([{ lastRunId: first.id, sessionParamsJson: { sessionId: first.nativeSessionId } }]);
      if (fault === "disabled before settlement") {
        await toggle(false);
        await settleUnrecoverableExecutions(db);
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        await drain();
        expect(await holds()).toMatchObject([{ ownerType: "board", status: "active" }]);
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId))).toHaveLength(2);
        return;
      }
      await settleUnrecoverableExecutions(db);
      expect(await holds()).toMatchObject([{ status: "resolved", ownerType: "system", evidence: { freshContinuation: {
        session: "kept", sourceRunId: next.id }, continuationDelivery: "pending" } }]);
      const source = await findNativeSessionResumeRun(db, { companyId, agentId, issueId,
        normalizedSessionId: first.nativeSessionId!, beforeCreatedAt: new Date() });
      expect(source?.id).toBe(first.id);
      if (fault === "no answer") {
        // Even without a turn event, each independent controller witness vetoes the shortcut.
        for (const witness of ["checkpoint", "recovery"]) {
          const rollback = new Error("read-only probe");
          await expect(db.transaction(async tx => {
            if (witness === "checkpoint") {
              await tx.insert(nativeRunnerCheckpoints).values({ companyId, issueId, runId: next.id, part: "header", material: { synthetic: true } });
            } else {
              await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} ||
                '{"nativeControllerRecovery":{"schema":"paperclip.native-controller-recovery.v1"}}'::jsonb` }).where(eq(heartbeatRuns.id, next.id));
            }
            const selected = await findNativeSessionResumeRun(tx as unknown as Db, { companyId, agentId, issueId,
              normalizedSessionId: first.nativeSessionId!, beforeCreatedAt: new Date() });
            expect(selected?.id, witness).not.toBe(first.id);
            throw rollback;
          })).rejects.toBe(rollback);
        }
      }
      // The superseded writer itself is still refused, even with the same identity.
      const failed = await run(next.id);
      expect(failed.resultJson?.freshContinuationSupersededAt).toBeTruthy();
      expect(rebindNativeSessionCheckpoint({ previousRun: { ...failed, supersededByFreshContinuation: true },
        currentExecution: next.runnerProfileJson!.nativeExecutionInput as NativeExecutionInput })).toBeNull();
      const successorsOfTimeout = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.retryOfRunId, next.id)));
      if (fault !== "no answer" && fault !== "repeat") {
        const app = boardApp();
        if (fault === "person comments first") {
          let commentId: string;
          const replies = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
            eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId),
            sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${commentId}`));
          // POST owns enqueue. The fixture's Runner worker, not the route's
          // default worker, claims the committed message for the local provider.
          closeProcessRunAdmission();
          try {
            const response = await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Please check that ledger again." });
            expect(response.status, response.body.error).toBe(201);
            commentId = response.body.id;
            await expect.poll(async () => (await replies()).map(r => r.status), { timeout: 10_000 }).toEqual(["queued"]);
          } finally { resetProcessRunAdmissionForTests(); }
          await heartbeat.resumeQueuedRuns();
          await drain();
          for (let pass = 0; pass < 2; pass++) {
            await settleUnrecoverableExecutions(db);
            await deliverReconciledExecutions(db, heartbeat.wakeup);
            await drain();
          }
          expect(await replies()).toMatchObject([{ status: "succeeded", nativeSessionId: first.nativeSessionId }]);
          expect((await readFile(calls, "utf8")).trim().split("\n")).toEqual([...methods, resume, `turn/start:${checkpoint.sessionId}`]);
          expect(await successorsOfTimeout()).toHaveLength(0);
          // The person completed the task. The unused automatic authority is retired.
          expect(await holds()).toMatchObject([{ status: "resolved", evidence: { continuationDelivery: "invalidated" } }]);
          return;
        }
        let edited = false;
        const change = async () => {
          if (edited) return;
          edited = true;
          if (fault.startsWith("disabled")) {
            await toggle(false);
          } else if (fault.startsWith("reset")) {
            const response = await request(app).post(`/api/agents/${agentId}/runtime-state/reset-session`).send({ taskKey: issueId });
            expect(response.status, response.body.error).toBe(200);
            expect(response.body.clearedTaskSessions).toBe(1);
          } else if (fault.startsWith("provider") || fault === "direct adapter") {
            const response = await request(app).patch(`/api/agents/${agentId}`).send(fault.startsWith("provider")
              ? { adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" } }
              : { adapterType: "process", adapterConfig: { command: process.execPath, cwd: root,
                  args: ["-e", `require('node:fs').appendFileSync(${JSON.stringify(calls)}, 'direct\\n')`] } });
            expect(response.status, response.body.error).toBe(200);
          } else {
            const response = await request(app).patch(`/api/issues/${issueId}`).send({ status: fault === "backlog" ? "backlog" : "blocked",
              ...(fault === "backlog" ? {} : { unblockDescriptor: { owner: { userId: owner }, action: "Wait for a decision." } }) });
            expect(response.status, response.body.error).toBe(200);
          }
        };
        if (duringSilence) {
          await deliverReconciledExecutions(db, heartbeat.wakeup);
          await expect.poll(async () => (await readFile(calls, "utf8")).trim().split("\n"),
            { timeout: 15_000 }).toEqual([...methods, resume]);
          await change();
          await drain();
        } else if (fault.endsWith("after queue")) holdClaim = true;
        else if (fault === "reset at selection") beforeSelection = change;
        else if (fault === "blocked before checkout") beforeCheckout = change;
        else if (fault === "reset during setup") duringSetup = change;
        else if (fault === "blocked after resume") afterResume = change;
        else await change();
        const deliver = async () => { await deliverReconciledExecutions(db, heartbeat.wakeup); await drain(); };
        if (!duringSilence) await deliver();
        if (holdClaim) {
          expect(await successorsOfTimeout()).toMatchObject([{ status: "queued" }]);
          await change();
          holdClaim = false;
          await heartbeat.resumeQueuedRuns();
          await drain();
        }
        expect(edited).toBe(true);
        const beforeSweep = await successorsOfTimeout();
        const log = async () => (await readFile(calls, "utf8")).trim().split("\n");
        const expected = fault === "blocked after resume" || duringSilence ? [...methods, resume] : methods;
        if (duringSilence) {
          expect(beforeSweep).toHaveLength(1);
          expect.soft(await notice(beforeSweep[0]!.id)).toHaveLength(0);
          expect.soft(beforeSweep[0]!.runnerProfileJson?.sessionContinuity).toBeUndefined();
        }
        expect.soft(await log()).toEqual(expected);
        expect.soft(beforeSweep.some(r => r.resultJson?.firstTurnDispatchCommitted || r.status === "succeeded")).toBe(false);
        if (fault.startsWith("provider") || fault === "direct adapter") expect.soft(backends).toEqual(["codex", "codex"]);
        if (fault === "backlog" || fault.startsWith("blocked")) {
          const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
          expect.soft(task).toMatchObject(fault === "backlog" ? { status: "backlog" } : {
            status: "blocked", unblockDescriptor: { action: "Wait for a decision." } });
        } else {
          expect.soft((await holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
        }
        await settleUnrecoverableExecutions(db);
        await assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, now: () => new Date() }).checkIssue({ companyId, issueId });
        await deliver();
        expect(await log()).toEqual(expected);
        expect(await successorsOfTimeout()).toHaveLength(beforeSweep.length);
        if (fault.startsWith("reset")) expect(await heartbeat.listTaskSessions(agentId)).toHaveLength(0);
        if (fault.startsWith("disabled")) {
          expect((await holds()).find(h => h.status === "active")?.nextAction).toContain("Automatic resume was turned off");
          expect(await heartbeat.listTaskSessions(agentId)).toMatchObject([{ lastRunId: first.id }]);
        }
        return;
      }
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await drain();
      const successors = await successorsOfTimeout();
      expect(successors).toMatchObject([{ status: "succeeded", nativeSessionId: first.nativeSessionId }]);
      expect(successors[0]!.contextSnapshot?.forceFreshSession).not.toBe(true);
      const retried = successors[0]!;
      const finalCalls = (await readFile(calls, "utf8")).trim().split("\n").filter(c => c.startsWith("thread/"));
      if (fault === "repeat") {
        expect(finalCalls).toEqual(["thread/start:-", resume, resume, "thread/start:-"]);
        const reason = "Codex did not answer two consecutive attempts to resume the saved conversation.";
        expect(retried.runnerProfileJson?.sessionContinuity).toMatchObject({ reason });
        expect((await notice(retried.id)).map(row => row.metadata?.sections)).toMatchObject([
          [{ rows: [expect.objectContaining({ type: "key_value", value: reason }), expect.anything()] }],
        ]);
      } else {
        expect(finalCalls).toEqual(["thread/start:-", resume, resume]);
        expect(retried.runnerProfileJson?.sessionContinuity).toBeUndefined();
      }
    }
  }, 180_000);

  realProcessIt("only the instance operator can change the live switch", async () => {
    const { companyId, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const app = express();
    const userId = randomUUID();
    let operator = false;
    app.use(express.json());
    app.use((req, _res, done) => {
      req.actor = { type: "board", source: "cloud_tenant", userId, companyIds: [companyId],
        canManageExperimentalSettings: true, isInstanceAdmin: operator };
      done();
    });
    app.use("/api", instanceSettingsRoutes(db));
    app.use(errorHandler);
    const patch = (enabled: boolean) => request(app).patch("/api/instance/settings/experimental")
      .send({ enableCodexResumeTimeoutRecovery: enabled });
    expect((await patch(true)).status).toBe(403);
    operator = true;
    const enabled = await patch(true);
    expect(enabled.status).toBe(200);
    expect(enabled.body).not.toHaveProperty("enableCodexResumeTimeoutRecovery");
    operator = false;
    expect((await patch(false)).status).toBe(403);
    const member = await request(app).get("/api/instance/settings/experimental");
    expect(member.status).toBe(200);
    expect(member.body).not.toHaveProperty("enableCodexResumeTimeoutRecovery");
    operator = true;
    await instanceSettingsService(db).updateExperimental({ enableBetaSkills: true });
    expect(await codexResumeTimeoutEnabled(db)).toBe(true);
    expect((await patch(false)).status).toBe(200);
    expect(await codexResumeTimeoutEnabled(db)).toBe(false);
    expect((await instanceSettingsService(db).getExperimentalReadOnly()).enableBetaSkills).toBe(true);
  });
});
