import { randomUUID } from "node:crypto";
import request from "supertest";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { beforeAll, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issueRelations, issues, nativeHarnessBackups, nativeRunFinalizations,
  principalPermissionGrants, type Db } from "@paperclipai/db";
import { getRunLogStore } from "../run-log-store.js";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { heartbeatService } from "../heartbeat.js";
import { agentInstructionWorkingCopyService } from "../agent-instruction-working-copies.js";
import { agentInstructionRevisionService } from "../agent-instruction-revisions.js";
import { resolveManagedInstructionsRoot } from "../agent-instructions.js";
import { createHeartbeatInstructionWorkingCopy } from "../heartbeat/instruction-working-copy.js";
import { buildEffectiveRunSessionConfigMetadata } from "../heartbeat/workspaces.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { resolveHeartbeatNativeRuntimeMode } from "./runtime-mode.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { deliverPendingPauseResumes, pauseResumeWakeKey, resumePauseInterruptedWork } from "../issue-tree-resume.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { leaseReleaseStatusForRunStatus } from "../heartbeat/run-control.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { abortRunPreparation, registerPreparationAbortController } from "../adapter-execution-control.js";
import { AGENT_DIRECTORY_BUSY_RETRY_REASON, AgentDirectoryPreparationDeferral, deferRunForBusyAgentDirectory } from "../heartbeat/agent-directory-busy.js";
import { legacyControllerClaim, LegacyControllerLeaseLostError, watchLegacyControllerLease } from "../legacy-controller-lease.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession, readNativeSessionIdleWork,
  reserveWarmNativeInstructionDirectory, warmSessionReleaseWait } from "./native-session-executor.js";

// Always exercise the object writer. CI uses the repository's loopback SDK boundary;
// the isolated storage rig supplies a versioned bucket. Neither path uses local logs.
async function setupObjectLog() {
  const { PAPERCLIP_TEST_S3_ENDPOINT: endpoint, PAPERCLIP_TEST_S3_BUCKET: bucket } = process.env;
  vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
  vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
  if (endpoint || bucket) {
    if (!endpoint || !bucket) throw new Error("Supply both the isolated S3 endpoint and bucket");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", bucket);
    return () => { vi.unstubAllEnvs(); };
  }
  // getRunLogStore caches one writer configuration for the whole process.
  const { server, snapshot } = createMaintenanceS3Boundary();
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => { server.off("error", reject); resolve(); });
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected loopback object storage");
  vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
  vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
  vi.stubEnv("AWS_SESSION_TOKEN", undefined);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${address.port}`);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
  return async () => {
    vi.unstubAllEnvs();
    await new Promise<void>((resolve, reject) => {
      server.close(error => error ? reject(error) : resolve());
      server.closeAllConnections();
    });
    expect(snapshot().errors).toEqual([]);
  };
}

// Same real Runner, socket, Core, database and deterministic provider as the warm retirement trace fixture.
describeEmbeddedPostgres("admission during a warm close", () => {
  const fixture = nativeRestartFixture();
  beforeAll(setupObjectLog);
  // The native CI lane promises the binaries. Missing binaries there are a failure, not a skip.
  const runCase = process.env.PAPERCLIP_CI_NATIVE_RUNNER_LANE === "1" ? it : realProcessIt;
  const stopCases = ["heartbeat retry", "agent pause", "interrupting comment", "reopened dependency", "company pause", "released subtree pause", "concurrent subtree resume",
    "explicit resume worker first", "explicit resume route first", "explicit resume second pause worker first",
    "explicit resume second pause blocked preflight worker first"];
  runCase("resumes a queued child moved outside the subtree after the pause", async () => {
    const { companyId, agentId } = fixture.current;
    const { db, issueId: parent, runId } = await fixture.seedRun("MOVED");
    const member = randomUUID(), issueId = randomUUID();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: null, assigneeAgentId: null }).where(eq(issues.id, parent));
    await db.insert(authUsers).values({ id: member, name: "Owner", email: `${member}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: member, membershipRole: "owner", status: "active" });
    await db.insert(issues).values({ companyId, id: issueId, parentId: parent, title: "Interrupted child", status: "todo",
      assigneeAgentId: agentId, responsibleUserId: member });
    const actor = { actorType: "user" as const, actorId: member, userId: member };
    const tree = issueTreeControlService(db), heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
    try {
      const child = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      expect(child?.status).toBe("queued");
      const pause = await tree.createHold(companyId, parent, { mode: "pause", actor });
      expect(pause.preview.activeRuns.map(r => r.id)).toContain(child!.id);
      await heartbeat.cancelRun(child!.id, "Cancelled by a user's subtree pause", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: member },
      });
      await db.update(issues).set({ parentId: null }).where(eq(issues.id, issueId));
      const { routeApp } = await import("../../__tests__/helpers/route-test-harness.js");
      const { issueTreeControlRoutes } = await import("../../routes/issue-tree-control.js");
      const app = routeApp(db, { type: "board", source: "session", userId: member, companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: true }, issueTreeControlRoutes);
      const reply = await request(app).post(`/api/issues/${parent}/tree-holds/${pause.hold.id}/release`)
        .send({ metadata: { wakeAgents: true } });
      expect(reply.status, reply.body.error).toBe(200);
      expect(reply.body.wakeFailures).toBeUndefined();
      await deliverPendingPauseResumes(db, heartbeat.wakeup);
      const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.reason, "issue_tree_resumed"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
      expect(wakes).toMatchObject([{ idempotencyKey: pauseResumeWakeKey(child!.id), payload: { interruptedRunId: child!.id } }]);
      expect(wakes[0]!.runId).toBeTruthy();
      await heartbeat.cancelRun(wakes[0]!.runId!, "End of the moved-child fixture");
    } finally { resetProcessRunAdmissionForTests(); }
  });
  runCase.each([...stopCases, "already closed", "failed turn", "idle timer"])("keeps the exact owner through collection: %s", async scenario => {
    const stopCase = stopCases.includes(scenario);
    const idle = scenario === "idle timer" || stopCase;
    const first = await fixture.seedRun(`CLOSE-${randomUUID().slice(0, 8)}`);
    const { db, issueId, runId, native } = first;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const root = join(runtimeRoot, runId), proxy = join(root, "pi-proxy"), report = join(root, "result.json");
    await mkdir(root);
    await writeFile(proxy, `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${root}/state.json' --durable-turn-ids --terminal-result-file '${report}'\n`, { mode: 0o700 });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "example/model" },
      task: { identifier: issueId, title: "Warm close", description: null, prompt: "Finish the task.", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: idle ? 100 : 60_000 } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...first.preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, runId));
    // A real accepted result and an invalidated wake binding, not a thrown exception in a substitute session.
    if (!idle) await db.execute(sql.raw(`create or replace function change_wake_after_accept() returns trigger language plpgsql as $$
      begin update heartbeat_runs set context_snapshot = context_snapshot || jsonb_build_object('paperclipWake',
        jsonb_build_object('externalChatProvider','slack','fallbackFetchNeeded',true,'checkedOutByHarness',true,
        'commentIds',jsonb_build_array(new.id),'latestCommentId',new.id,'commentWindow',jsonb_build_object('requestedCount',1)))
        where id=new.run_id; return new; end $$;
      create or replace trigger change_wake_after_accept after insert on native_run_results for each row
      when (new.run_id = '${runId}'::uuid) execute function change_wake_after_accept()`));
    const runner = createRunnerdCodexTransport({ ...fixture.transportOptions(first, join(root, "session")),
      provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model", lifecyclePolicy: execution.session.lifecyclePolicy });
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId, codexTransportFactory: () => runner.transport });
    const environmentId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
    const runtime = environmentRuntimeService(db);
    // No provider is installed: the durable stop intent is the boundary before any external RPC.
    let retryRelease: (() => Promise<void>) | undefined;
    const source = join(root, "working");
    let saved = join(root, "collected");
    await writeFile(source, "instruction data");
    let notifyStarted!: () => void, release!: () => void;
    const started = new Promise<void>(resolve => { notifyStarted = resolve; });
    const gate = new Promise<void>(resolve => { release = resolve; });
    let collected = false, refused = false;
    const original = warmSessionReleaseWait.closeTimeoutMs;
    let holder: Promise<void> | undefined;
    const member = randomUUID();
    try {
      if (stopCase) {
        await db.insert(authUsers).values({ id: member, name: "Member", email: `${member}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: member, membershipRole: "owner", status: "active" });
        await db.update(companies).set({ defaultResponsibleUserId: member }).where(eq(companies.id, companyId));
      }
      let production: ReturnType<typeof createHeartbeatInstructionWorkingCopy> | undefined;
      let holderPid = 0;
      if (scenario === "heartbeat retry") {
        // Use the real warm checkpoint, stopped collector and canonical store. Only
        // the final receipt write waits, on a separate PostgreSQL connection.
        const canonical = resolveManagedInstructionsRoot({ companyId, id: agentId, name: "Owner", adapterConfig: {} });
        expect(canonical.startsWith(`${fixture.current.paperclipHome}/`)).toBe(true);
        await mkdir(canonical, { recursive: true });
        saved = join(canonical, "AGENTS.md");
        await writeFile(saved, "Initial instructions");
        const config = { provider: "pi_rpc", model: "example/model", instructionsBundleMode: "managed",
          instructionsRootPath: canonical, instructionsEntryFile: "AGENTS.md" };
        const [agent] = await db.update(agents).set({ adapterConfig: config, status: "running" }).where(eq(agents.id, agentId)).returning();
        const [owner] = await db.update(heartbeatRuns).set({ responsibleUserId: member }).where(eq(heartbeatRuns.id, runId)).returning();
        await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" });
        await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: member,
          permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
        const sessionConfigMetadata = await buildEffectiveRunSessionConfigMetadata({ adapterType: agent!.adapterType,
          effectiveAdapterConfig: config, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null,
          environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] });
        const instructionCopies = agentInstructionWorkingCopyService(db);
        production = createHeartbeatInstructionWorkingCopy({ db, agent: agent!, readRun: () => owner!, instructionCopies, context: {},
          session: { taskSession: null, taskSessionForRun: null, sessionConfigMetadata },
          workspace: { executionTarget: null, executionWorkspace: execution.workspace, persistedExecutionWorkspace: null },
          appendRunEvent: async (_, event) => {
            await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: event.eventType, payload: event.payload });
            if (event.eventType !== "instruction_save") return;
            const row = await instructionCopies.get(companyId, runId);
            if (row?.state === "warm_saved") {
              // A last edit after the warm checkpoint must arrive via stopped collection.
              expect(await readFile(saved, "utf8")).toBe("Initial instructions");
              await writeFile(join(row.executionRoot, row.entryFile), "instruction data");
            } else if (row?.state === "saved" && row.processStoppedAt) collected = true;
          },
        });
        await production.prepare({ runtimeConfig: config, hasInstructionFilesystem: true, nativeLifecyclePolicy: execution.session.lifecyclePolicy!,
          nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: owner!, enabled: true, runtimeConfig: config,
            adapterConfig: config, agent: agent!, issue: { id: issueId, workMode: "standard" }, target: null, workspaceId: null }) });
        expect(production.instructionCopy?.receipt?.warm).toBe(true);
        await db.execute(sql.raw(`create function hold_stopped_save() returns trigger language plpgsql as $$
          begin perform pg_advisory_xact_lock(hashtext(new.run_id::text)); return new; end $$;
          create trigger hold_stopped_save before update on agent_instruction_working_copies for each row
          when (new.run_id = '${runId}'::uuid and new.process_stopped_at is not null) execute function hold_stopped_save()`));
        holder = db.transaction(async tx => {
          const [row] = await tx.execute(sql`select pg_backend_pid() as pid, pg_advisory_xact_lock(hashtext(${runId}))`);
          holderPid = Number(row!.pid);
          await gate;
        });
        await expect.poll(() => holderPid, { timeout: 20_000 }).toBeGreaterThan(0);
      }
      const outcome = executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: native.runnerInstanceId,
        postResultWarmReleaseTimeoutMs: 2_000,
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, remoteCwd: root,
          sandboxLeaseAcquisition: { outcome: "created", providerLeaseId } },
        instructionWorkingCopy: production ? production.nativeInstructionWorkingCopy() : { runId, root, checkpointWarm: async () => true, hasChanges: async () => false,
          collectStopped: async () => { notifyStarted(); await gate; await copyFile(source, saved); collected = true; } },
        onEvent: async event => { if (event.eventType === "native.post_result_failure") refused = true; },
      }).then(() => "succeeded", (err: Error) => err.message);
      if (idle) expect(await outcome).toBe("succeeded");
      else await Promise.race([started, outcome.then(value => { throw new Error(`did not reach close: ${value}`); })]);
      if (production) {
        await expect.poll(async () => {
          const [row] = await db.execute(sql`select exists (select from pg_stat_activity where ${holderPid} = any(pg_blocking_pids(pid))) as waiting`);
          return row?.waiting;
        }, { timeout: 10_000 }).toBe(true);
      } else await started;
      expect(refused).toBe(!idle);
      if (scenario === "already closed") release();
      if (!idle) expect(await outcome).toBe("native_session_lease_lost");
      expect(collected).toBe(scenario === "already closed");
      const [accepted] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(accepted!.resultId).toBeTruthy();
      expect(accepted!.leaseOwner).toBeNull();
      if (stopCase) {
        await db.update(agents).set({ status: "idle", lifecycleState: "ready", lifecycleHolds: [],
          adapterConfig: { provider: "codex", model: "test-model", cwd: root,
          lifecycleMode: "warm", idleTimeoutMs: 120_000 } }).where(eq(agents.id, agentId));
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        await db.update(issues).set({ status: "todo", executionRunId: null, checkoutRunId: null, responsibleUserId: member,
          workspaceSelection: { version: 1, source: "explicit", selection: { kind: "task_directory" } } }).where(eq(issues.id, issueId));
        warmSessionReleaseWait.closeTimeoutMs = 250;
        {
          // Invoke the actual reservation while the heartbeat holds its pre-admission run and log writer.
          let restarted: string | undefined;
          let holdRestart: Promise<void> | undefined;
          const heartbeat = heartbeatService(db, { beforeNativeRuntimeSelection: async next => {
            if (holdRestart) {
              restarted = next;
              await holdRestart;
              throw new Error("test ended before provider launch");
            }
            await reserveWarmNativeInstructionDirectory({ companyId, agentId, runId: next, previousRunId: runId,
              canReuse: async () => { throw new Error("closing owner reused"); } });
            throw new Error("expected preparation to wait");
          } });
          const wake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
            payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
          expect(wake).not.toBeNull();
          await heartbeat.resumeQueuedRuns();
          await heartbeat.drainActiveRunExecutions();
          const [attempt] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.id));
          expect(attempt, attempt?.error ?? "retry").toMatchObject({ status: "cancelled", errorCode: "agent_directory_busy" });
          const retries = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, wake!.id));
          expect(retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: AGENT_DIRECTORY_BUSY_RETRY_REASON }]);
          expect(collected).toBe(false);
          expect(attempt!.logStore).toBe("s3_segments");
          const log = { store: "s3_segments" as const, logRef: attempt!.logRef! };
          const store = getRunLogStore();
          const { content } = await store.read(log);
          await expect(store.read(log, { requireSealedBytes: Buffer.byteLength(content) })).resolves.toMatchObject({ content });

          // Promote that exact retry and press Stop while it is waiting for the real idle collection.
          const waiter = retries[0]!.id;
          warmSessionReleaseWait.closeTimeoutMs = 10_000;
          await heartbeat.retryScheduledRetryNow({ issueId });
          await heartbeat.resumeQueuedRuns();
          await expect.poll(async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
            eq(heartbeatRunEvents.runId, waiter), eq(heartbeatRunEvents.eventType, "native.predecessor_close_wait")))).length,
            { timeout: 8_000 }).toBe(1);
          const [borrowed] = await db.insert(environmentLeases).values({ companyId, issueId, environmentId,
            heartbeatRunId: waiter, provider: "test-only", providerLeaseId, leasePolicy: "reuse_by_environment",
            metadata: { driver: "sandbox", agentId, pluginId: randomUUID(), sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId } },
          }).returning();
          const prerequisite = scenario === "reopened dependency" ? randomUUID() : null;
          if (prerequisite) {
            await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
            await db.insert(issues).values({ id: prerequisite, companyId, title: "Prerequisite", status: "done" });
            await db.insert(issueRelations).values({ companyId, issueId: prerequisite, relatedIssueId: issueId, type: "blocks" });
          }
          const actor = { actorType: "user" as const, actorId: member, userId: member };
          const tree = issueTreeControlService(db);
          const concurrent = scenario === "concurrent subtree resume";
          const explicit = scenario.startsWith("explicit resume");
          if (explicit) await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: member, conversationState: "active" })
            .where(eq(issues.id, issueId));
          const pause = scenario === "released subtree pause" || concurrent || explicit
            ? await tree.createHold(companyId, issueId, { mode: "pause", actor }) : null;
          if (pause) expect(pause.preview.activeRuns.map(run => run.id)).toEqual([waiter]);
          if (scenario === "company pause") {
            const [pausing] = await db.update(agents).set({ status: "paused", lifecycleState: "pausing", lifecycleHolds: ["company_paused"] })
              .where(eq(agents.id, agentId)).returning();
            // No lifecycle plug-ins installed; exercise the host's actual pause stamp and stop sweep.
            await createLifecycleDriver(db, {} as never).runHost(pausing as never);
          } else if (scenario === "agent pause") {
            await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
            await heartbeat.cancelActiveForAgent(agentId);
          } else if (scenario === "interrupting comment") {
            await heartbeat.cancelRun(waiter, "Interrupted by a user comment", {
              errorCode: "operator_interrupted", resultJson: { operatorInterrupted: true,
                interruptionSource: "issue_comment_interrupt", interruptedIssueId: issueId,
                interruptedByActorType: "user", interruptedByActorId: member,
                cancelledByActorType: "user", cancelledByUserId: member },
            });
          } else {
            await heartbeat.cancelRun(waiter, pause ? "Cancelled by a user's subtree pause" : "Cancelled while preparing", {
              resultJson: { cancelledByActorType: "user", cancelledByUserId: member },
            });
          }
          await heartbeat.drainActiveRunExecutions();
          const stopped = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waiter)))[0]!;
          const hold = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.fingerprint,
            `legacy-execution:${waiter}`)))[0];
          const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
          expect(await stopped()).toMatchObject({ status: "cancelled", executionStage: "settled", runtimeMode: "legacy",
            errorCode: scenario === "agent pause" ? "agent_paused" : scenario === "interrupting comment" ? "operator_interrupted" : "cancelled" });
          expect.soft((await stopped()).resultJson?.preDispatchCancellationSettledAt).toEqual(expect.any(String));
          if (scenario === "company pause") expect((await stopped()).resultJson?.pauseStop).toMatchObject({ holds: ["company_paused"] });
          if (scenario === "agent pause" || scenario === "company pause") expect((await stopped()).resultJson?.cancellation)
            .toMatchObject({ expected: true, source: "control_plane" });
          expect((await stopped()).resultJson?.executionRecovery).toBeUndefined();
          expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, borrowed!.id)))[0])
            .toMatchObject({ status: "active", metadata: { warmCloseOwed: { leaseId: borrowed!.id } } });
          expect(collected).toBe(false);
          const { settleUnrecoverableExecutions } = await import("../execution-recovery-resolution.js");
          const { settleStopOnlyCleanup } = await import("../sandbox-stop-and-retain.js");
          await settleUnrecoverableExecutions(db);
          expect(await hold()).toMatchObject({ status: "resolved", outcome: "blocked" });
          expect((await task()).status).toBe("blocked");
          if (prerequisite) {
            expect((await hold())?.evidence.legacyCancellationBlock).toMatchObject({ previousStatus: "in_progress" });
            await db.update(issues).set({ status: "todo" }).where(eq(issues.id, prerequisite));
          }
          const restart = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.idempotencyKey, pauseResumeWakeKey(waiter))));
          const liftPause = async () => {
            expect((await task()).status).toBe("blocked");
            await tree.releaseHold(companyId, issueId, pause!.hold.id, { actor });
            expect(await resumePauseInterruptedWork(db, { companyId, issueIds: [issueId], actor, wakeup: heartbeat.wakeup })).toEqual([]);
            expect(await restart()).toEqual([]);
            expect((await stopped()).resultJson?.treeHoldResume).toBeUndefined();
          };
          if (pause && !concurrent && !explicit) await liftPause();
          const [savedWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "issue",
            reason: "issue_commented", status: "deferred_issue_execution", payload: { issueId } }).returning();
          release();
          await expect.poll(() => collected, { timeout: 20_000 }).toBe(true);
          expect(await readFile(saved, "utf8")).toBe("instruction data");
          if (production) {
            expect(production.getInstructionSave()).toMatchObject({ state: "saved", contract: "agent_files" });
            expect((await agentInstructionRevisionService(db).readCommittedForRuntime({ companyId, agentId }))?.content).toBe("instruction data");
          }
          await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId, leaseId: borrowed!.id });
          const claim = await runtime.claimPredecessorStopOnly({ companyId, leaseId: borrowed!.id, heartbeatRunId: waiter });
          expect(claim).toBeTruthy();
          const receipt = { state: "stopped", providerLeaseId };
          // Reuse the same claimed Stop in rollback-only branches. Neither an absent preparation
          // receipt nor contradictory dispatch evidence permits a retry to clear the task.
          for (const veto of ["missing proof", "invalid proof", "dispatched", "other box"]) {
            const rollback = new Error("control");
            await expect(db.transaction(async tx => {
              if (veto === "missing proof") await tx.update(heartbeatRuns).set({
                resultJson: sql`${heartbeatRuns.resultJson} - 'preDispatchCancellationSettledAt'`,
              }).where(eq(heartbeatRuns.id, waiter));
              if (veto === "invalid proof") await tx.update(heartbeatRuns).set({
                resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{preDispatchCancellationSettledAt}', 'false')`,
              }).where(eq(heartbeatRuns.id, waiter));
              if (veto === "dispatched") await tx.update(heartbeatRuns).set({
                usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } },
              }).where(eq(heartbeatRuns.id, waiter));
              const result = await settleStopOnlyCleanup(tx as unknown as Db, claim!.snapshot, {
                attemptId: claim!.attemptId, receipt: veto === "other box" ? { ...receipt, providerLeaseId: randomUUID() } : receipt,
              });
              expect(result?.status).toBe(veto === "other box" ? "pending_cleanup" : "released");
              const [unchanged] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waiter));
              expect(unchanged!.resultJson?.executionRecovery).toBeUndefined();
              expect((await tx.select().from(issues).where(eq(issues.id, issueId)))[0]!.status).toBe("blocked");
              throw rollback;
            })).rejects.toBe(rollback);
          }
          if (prerequisite) {
            // Even an unrelated settlement failure must surface without losing the
            // stop receipt. Roll back this control, then deliver the real receipt.
            const rollback = new Error("control");
            await expect(db.transaction(async tx => {
              await tx.execute(sql.raw(`alter table heartbeat_runs add constraint refuse_correction
                check (id <> '${waiter}' or result_json->'executionRecovery' is null) not valid`));
              await expect(settleStopOnlyCleanup(tx as unknown as Db, claim!.snapshot,
                { attemptId: claim!.attemptId, receipt })).rejects.toMatchObject({ cause: { code: "23514" } });
              const [kept] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, borrowed!.id));
              expect(kept).toMatchObject({ status: "released", cleanupStatus: "success" });
              const [unresolved] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waiter));
              expect(unresolved!.resultJson?.executionRecovery).toBeUndefined();
              throw rollback;
            })).rejects.toBe(rollback);
          }
          const notices: unknown[] = [];
          const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.deferredExecutionReceipts, (event, hints) => {
            if (event === "settled") for (const hint of hints ?? []) {
              const notice = JSON.parse(hint);
              if (notice.requestId) notices.push(notice);
            }
          });
          try {
            const settle = (attemptId: string) => settleStopOnlyCleanup(db, claim!.snapshot, { attemptId, receipt });
            expect(await settle(randomUUID())).toBeNull();
            expect((await task()).status).toBe("blocked");
            const blockedPreflight = scenario.includes("blocked preflight");
            const settleAndCheck = async () => {
              const result = concurrent ? await db.transaction(async tx => {
                // The receipt transaction sees the active hold, then the release
                // commits on another connection while the task still reads blocked.
                const pending = await settleStopOnlyCleanup(tx as unknown as Db, claim!.snapshot, { attemptId: claim!.attemptId, receipt });
                const [restored] = await tx.select().from(issues).where(eq(issues.id, issueId));
                expect(restored!.status).not.toBe("blocked");
                await liftPause();
                return pending;
              }) : await settle(claim!.attemptId).catch(error => error);
              const [released] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, borrowed!.id));
              expect(released).toMatchObject({ status: "released", cleanupStatus: "success",
                metadata: { sandboxStopAndRetainReceipt: { runId: waiter, leaseId: borrowed!.id, providerLeaseId } } });
              expect(result).toMatchObject({ status: "released", cleanupStatus: "success" });
              expect(await settle(claim!.attemptId)).toBeNull();
              expect((await stopped()).resultJson?.executionRecovery).toMatchObject({ kind: "bootstrap", providerWorkStarted: false });
              if (scenario !== "agent pause" && scenario !== "company pause") expect((await stopped()).resultJson?.executionCancellation)
                .toMatchObject({ state: "acknowledged", proof: "preparation_settled" });
              expect((await hold())?.outcome).toBe("false_positive");
              if (prerequisite) expect((await task()).status).toBe("blocked");
              else expect((await task()).status).not.toBe("blocked");
              expect(notices).toEqual([{ companyId, requestId: savedWake!.id, immediate: true }]);
              if (pause && explicit) expect((await stopped()).resultJson?.treeHoldResume).toMatchObject({ state: "pending", holdId: pause.hold.id });
            };
            if (!blockedPreflight) await settleAndCheck();
            if (pause && explicit) {
              const { routeApp } = await import("../../__tests__/helpers/route-test-harness.js");
              const { issueTreeControlRoutes } = await import("../../routes/issue-tree-control.js");
              const app = routeApp(db, { type: "board", source: "session", userId: member, companyIds: [companyId],
                memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: true }, issueTreeControlRoutes);
              let releasedHoldId = pause.hold.id;
              if (scenario.includes("second pause")) {
                await tree.releaseHold(companyId, issueId, pause.hold.id, { actor });
                const second = await tree.createHold(companyId, issueId, { mode: "pause", actor });
                expect(second.preview.activeRuns).toEqual([]);
                releasedHoldId = second.hold.id;
              }
              const resume = () => request(app).post(`/api/issues/${issueId}/tree-holds/${releasedHoldId}/release`)
                .send({ metadata: { wakeAgents: true } }).then(response => response);
              let finishRestart!: () => void;
              holdRestart = new Promise<void>(resolve => { finishRestart = resolve; });
              closeProcessRunAdmission();
              try {
                let response: ReturnType<typeof resume> | undefined;
                if (scenario.endsWith("worker first")) {
                  // Pause the HTTP route after the hold's release commits, before its own wake pass.
                  await db.execute(sql.raw(`create or replace function hold_release_activity() returns trigger language plpgsql as $$
                    begin perform pg_advisory_xact_lock(hashtext(new.entity_id)); return new; end $$;
                    create or replace trigger hold_release_activity before insert on activity_log for each row
                    when (new.action = 'issue.tree_hold_released' and new.entity_id = '${issueId}') execute function hold_release_activity()`));
                  await db.transaction(async tx => {
                    const [lock] = await tx.execute(sql`select pg_backend_pid() as pid, pg_advisory_xact_lock(hashtext(${issueId}))`);
                    response = resume();
                    await expect.poll(async () => (await db.execute(sql`select exists (select from pg_stat_activity
                      where ${Number(lock!.pid)} = any(pg_blocking_pids(pid))) as waiting`))[0]?.waiting, { timeout: 8_000 }).toBe(true);
                    if (blockedPreflight) {
                      expect((await task()).status).toBe("blocked");
                      expect((await stopped()).resultJson?.treeHoldResume).toBeUndefined();
                      await settleAndCheck();
                    }
                    resetProcessRunAdmissionForTests();
                    await deliverPendingPauseResumes(db, heartbeat.wakeup);
                    await heartbeat.resumeQueuedRuns();
                    await expect.poll(() => restarted, { timeout: 20_000 }).toBeTruthy();
                    expect(await restart()).toMatchObject([{ runId: restarted }]);
                    closeProcessRunAdmission();
                  });
                }
                const reply = await (response ?? resume());
                expect(reply.status, reply.body.error).toBe(200);
                expect(reply.body.wakeFailures).toBeUndefined();
                await deliverPendingPauseResumes(db, heartbeat.wakeup);
                // A second wake behind a running conversation is stored under a different reason.
                const wakes = await db.select({ key: agentWakeupRequests.idempotencyKey, reason: agentWakeupRequests.reason,
                  payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
                    sql`${agentWakeupRequests.reason} in ('issue_tree_resumed', 'issue_execution_deferred')`,
                    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
                expect(wakes).toMatchObject([{ key: pauseResumeWakeKey(waiter), payload: { interruptedRunId: waiter, holdId: pause.hold.id } }]);
                expect((await stopped()).resultJson?.treeHoldResume).toMatchObject({ state: "delivered" });
              } finally {
                if (restarted) await heartbeat.cancelRun(restarted, "Stopped after checking the restart");
                finishRestart();
                await heartbeat.drainActiveRunExecutions();
                resetProcessRunAdmissionForTests();
              }
            } else if (pause) {
              // A second pause after the receipt must still veto delivery. Only the
              // worker dispatches: stop the local process from executing that new run.
              expect((await stopped()).resultJson?.treeHoldResume).toMatchObject({ state: "pending", holdId: pause.hold.id });
              const second = await tree.createHold(companyId, issueId, { mode: "pause", actor });
              await deliverPendingPauseResumes(db, heartbeat.wakeup);
              expect(await restart()).toEqual([]);
              await tree.releaseHold(companyId, issueId, second.hold.id, { actor });
              closeProcessRunAdmission();
              try {
                await deliverPendingPauseResumes(db, heartbeat.wakeup);
                await deliverPendingPauseResumes(db, heartbeat.wakeup);
                expect(await restart()).toMatchObject([{ reason: "issue_tree_resumed", agentId,
                  payload: { holdId: pause.hold.id, issueId, interruptedRunId: waiter } }]);
                expect((await stopped()).resultJson?.treeHoldResume).toMatchObject({ state: "delivered", holdId: pause.hold.id });
              } finally { resetProcessRunAdmissionForTests(); }
            } else expect(await restart()).toEqual([]);
          } finally { unsubscribe(); }
        }
        return;
      }
      const check = async (action: "finish" | "deadline" | "stop" | "lease_lost") => {
        const next = randomUUID(), controller = new AbortController();
        const [successor] = await db.insert(heartbeatRuns).values({ id: next, companyId, agentId, invocationSource: "assignment",
          status: "running", runtimeMode: "legacy", contextSnapshot: { issueId }, ...legacyControllerClaim("legacy") }).returning();
        const unregister = registerPreparationAbortController(next, controller);
        warmSessionReleaseWait.closeTimeoutMs = action === "deadline" ? 250 : 5_000;
        try {
          let returned = false;
          const wait = reserveWarmNativeInstructionDirectory({ companyId, agentId, runId: next, previousRunId: runId,
            canReuse: async () => { throw new Error("admission reused a closing session"); } })
            .catch((error: Error) => error).finally(() => { returned = true; });
          if (action === "deadline") {
            const error = await wait;
            expect(error).toMatchObject({ code: "predecessor_close_pending" });
            expect(error).toBeInstanceOf(AgentDirectoryPreparationDeferral);
            expect(await deferRunForBusyAgentDirectory(db, { run: { companyId, id: next }, error,
              schedule: () => { throw new Error("not admitted"); }, record: async () => {} })).toBe("pre_admission");
          }
          if (scenario !== "already closed") {
            await expect.poll(async () => (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, next)))
              .map(row => ({ type: row.eventType, payload: row.payload }))).toMatchObject([{ type: "native.predecessor_close_wait",
              payload: { predecessorRunId: runId, closeKind: idle ? "idle_timer" : "failed_turn",
                reasonCode: "predecessor_close_pending", boundMs: warmSessionReleaseWait.closeTimeoutMs } }]);
            expect(returned).toBe(action === "deadline");
            expect(collected).toBe(false);
            expect(readNativeSessionIdleWork()).toBe("present");
          }
          if (action === "finish") {
            release();
            expect(await wait).toBeNull();
          } else if (action !== "deadline") {
            if (action === "stop") expect(abortRunPreparation(next, "stop")).toBe(true);
            else {
              const lease = watchLegacyControllerLease(db, successor!, controller);
              try {
                await db.update(heartbeatRuns).set({ controllerBootId: randomUUID() }).where(eq(heartbeatRuns.id, next));
                await expect(lease.assertOwned()).rejects.toBeInstanceOf(LegacyControllerLeaseLostError);
              } finally { lease.stop(); }
            }
            expect(await wait).toBe(controller.signal.reason);
          }
          if (action === (idle ? "stop" : "deadline")) {
            const [cancelled] = await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(),
              controllerLeaseExpiresAt: null, errorCode: idle ? "cancelled" : "agent_directory_busy", resultJson: idle ? { cancelledByActorType: "user" }
                : { executionRecovery: { kind: "agent_directory_wait", providerWorkStarted: false } } })
              .where(eq(heartbeatRuns.id, next)).returning();
            const other = randomUUID();
            await db.insert(heartbeatRuns).values({ id: other, companyId, agentId, invocationSource: "assignment",
              status: "cancelled", finishedAt: new Date(), runtimeMode: "legacy", contextSnapshot: { issueId } });
            const [borrowed, unrelated] = await db.insert(environmentLeases).values([providerLeaseId, randomUUID()].map(box => ({
              companyId, issueId, environmentId, heartbeatRunId: box === providerLeaseId ? next : other, provider: "test-only", providerLeaseId: box,
              leasePolicy: "reuse_by_environment", metadata: { driver: "sandbox", agentId, pluginId: randomUUID(),
                sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: box } },
            }))).returning();
            const row = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
            const teardown = () => runtime.releaseRunLeases(next, leaseReleaseStatusForRunStatus(cancelled!.status));
            await teardown();
            await runtime.releaseRunLeases(other, "expired");
            expect((await row(unrelated!.id)).metadata?.sandboxStopAndRetain).toMatchObject({ runId: other });
            const held = await row(borrowed!.id);
            expect(held.metadata?.warmCloseOwed).toMatchObject({ leaseId: borrowed!.id });
            expect(held.status).toBe("active");
            expect(held.metadata?.sandboxStopAndRetain).toBeUndefined();
            await teardown();
            expect((await row(held.id)).metadata?.warmCloseOwed).toEqual(held.metadata?.warmCloseOwed);
            const heartbeat = heartbeatService(db, { environmentRuntime: runtime });
            const deadlines: number[] = [];
            const sweep = () => heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId, leaseId: held.id,
              onDeferredDeadline: at => deadlines.push(at) });
            await sweep();
            expect(deadlines.length).toBeGreaterThan(0);
            expect((await row(held.id)).status).toBe("active");
            const expectStopOnly = async () => {
              // Another boot cannot infer a finished close from an empty local registry.
              await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
                '{warmCloseOwed,borrowedCloseBootId}', to_jsonb(${randomUUID()}::text))` }).where(eq(environmentLeases.id, held.id));
              await sweep();
              expect((await row(held.id)).status).toBe("active");
              await db.update(environmentLeases).set({ metadata: held.metadata }).where(eq(environmentLeases.id, held.id));
              await sweep();
              expect((await row(held.id)).metadata?.sandboxStopAndRetain).toMatchObject({ runId: next, providerLeaseId });
            };
            if (idle) {
              // A hung close cannot renew the persisted 300-second hold. The provider still has no destroy intent.
              const since = new Date(Date.now() - WARM_CLOSE_HOLD_MS).toISOString();
              await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
                '{warmCloseOwed,since}', to_jsonb(${since}::text))` }).where(eq(environmentLeases.id, held.id));
              const [pending] = await db.insert(nativeHarnessBackups).values({ companyId, issueId, runId,
                scopeDigest: runId, manifestSha256: "a".repeat(64), reference: {} }).returning();
              await sweep();
              const expired = await row(held.id);
              expect(expired.metadata?.sandboxStopAndRetain).toMatchObject({ runId: next, providerLeaseId });
              expect(expired.metadata?.nativeHarnessBackup).toBeUndefined();
              expect(await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, pending!.id)))
                .toMatchObject([{ status: "pending" }]);
              expect(collected).toBe(false);
            } else retryRelease = expectStopOnly;
          }
        } finally { unregister(); }
      };
      if (scenario !== "already closed") {
        await check("deadline");
        await check("stop");
        await check("lease_lost");
      }
      await check("finish");
      expect(await readFile(saved, "utf8")).toBe("instruction data");
      await retryRelease?.();
    } finally {
      warmSessionReleaseWait.closeTimeoutMs = original;
      release();
      await holder;
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
      await expect.poll(readNativeSessionIdleWork, { timeout: 20_000 }).toBe("none");
    }
  });
});
