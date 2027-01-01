import { randomUUID } from "node:crypto";
import { chmod, copyFile, mkdir, readFile, rename, stat, truncate, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, issueComments, completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { hash, ingress, installProvider, sandbox, unseal } from "../../__tests__/helpers/warm-pi-sandbox.fork.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { buildNativeHarnessBackupManifestStreamed, closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { encryptNativeRunnerCheckpointParts, loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { encodeCheckpoint, type SavedRecord } from "./checkpoint-file.fork.js";
import { getStorageService } from "../../storage/index.js";

const refused = {
  task: "task_changed", savedTask: "saved_scope_changed", person: "person_changed", missingPerson: "person_changed",
  replay: "state_changed", replaced: "state_changed", disabled: "disabled", unset: "disabled", unreadable: "state_unreadable", ended: "not_attached",
} as const;
const scenarios = ["returns", "stateInFile", ...Object.keys(refused) as (keyof typeof refused)[], "timing"] as const;

describeEmbeddedPostgres("return to an attached Runner", () => {
  const environment = nativeRestartFixture();

  realProcessIt.each(scenarios)("%s", async scenario => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId: firstRunId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, firstRunId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), pack = join(runtime, "provider-pack");
    const session = hash(native.normalizedSessionId);
    await mkdir(workspace, { recursive: true });
    await installProvider(pack, workspace, join(runtime, "sessions", session, "runner", "pi-sessions", session, "session.jsonl"), false, "");
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const first = buildNativeExecutionInput({ companyId, agentId, runId: firstRunId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: firstRunId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: first.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: first.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID(), providerKey = "test-container";
    await db.insert(environments).values({ id: environmentId, name: `Box ${firstRunId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: firstRunId, issueId,
      provider: providerKey, providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
    // Each run.attach must keep the exact listener address that the first run negotiated with the Runner.
    const tunnel = await ingress(workspace, PAPERCLIP_RUNNER_INGRESS_PORT);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey, environmentId, leaseId, remoteCwd,
      runner: sandbox(tunnel.runnerPort, false, false, () => false, async () => {}, async () => {}),
      effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true,
        persistentProcessSessions: false, independentControlCommands: true, incrementalSessionOutput: false,
        concurrentSyncOperations: false, duplexCommandStream: false },
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    const profile = (execution: typeof first) => ({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } });
    const responsibleUserId = randomUUID();
    const root = scopedRunnerdStateRoot(first);
    const journal = join(root, "control-plane", "control-plane-state.json");
    const marker = join(runtime, "sessions", session, "runner", "runner-process.identity");
    const runnerPid = async () => Number((await readFile(marker, "utf8")).split("\n")[1]);
    const backupRoot = join(root, "failover-backups", "current");
    let latest = first;
    let endedPid: number | undefined;
    const run = async (execution: typeof first, runnerInstanceId: string) => {
      const { runId } = execution.binding;
      // A failed preparation can return before its deferred span reaches the database.
      let recorded!: () => void;
      const logged = new Promise<void>(resolve => { recorded = resolve; });
      const outcome = executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        onSpanEvent: async event => {
          await appendHeartbeatRunEvent(db, { ...event, companyId, agentId, runId });
          if (event.payload?.span === "native.controller.state_migration") recorded();
        } });
      if (execution !== first && scenario === "unreadable") {
        await expect(outcome).rejects.toThrow("runner_state_identity_mismatch: durable_identity_unreadable");
      } else if (execution !== first && scenario === "task") {
        await expect(outcome).rejects.toThrow("native_session_attach_binding_mismatch");
      } else {
        // An exit can be reported at attach or recovered by the existing
        // in-run replacement. Neither may have skipped state verification.
        const result = await outcome.catch(error => {
          if (!endedPid) throw error;
          expect(error).toBeInstanceOf(Error);
          expect(error.message).toContain("native_runner_warm_attachment_runner_exited");
          return null;
        });
        if (result !== null) {
          expect(result).toMatchObject({ exitCode: 0, timedOut: false });
          if (endedPid) {
            const replacement = await runnerPid();
            expect(replacement).toBeGreaterThan(1);
            expect(replacement).not.toBe(endedPid);
          }
          await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
        }
      }
      await logged;
      const rows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
      const span = rows.find(row => row.payload?.span === "native.controller.state_migration")?.payload;
      latest = execution;
      return span;
    };
    const setReuse = (runnerLiveStateReuse?: boolean) => db.update(agents)
      .set({ adapterConfig: { provider: "codex", runnerLiveStateReuse } }).where(eq(agents.id, agentId));
    try {
      // Off until an agent's own settings turn it on.
      if (scenario !== "unset") await setReuse(true);
      await db.update(heartbeatRuns).set({ ...profile(first), responsibleUserId, startedAt: new Date() }).where(eq(heartbeatRuns.id, firstRunId));
      const start = await run(first, native.runnerInstanceId);
      expect(start).toMatchObject({ fastPathHit: false, fastPathMissReason: "no_live_owner" });
      const pid = await runnerPid();
      expect(pid).toBeGreaterThan(1);
      const nextTurn = async (wakeCommentId?: string) => {
        const runId = randomUUID();
        const taskId = scenario === "task" ? (await environment.seedRun(randomUUID(), db)).issueId : issueId;
        const [next] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
          nativeIssueId: taskId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: taskId,
            ...(wakeCommentId ? { wakeReason: "issue_commented", wakeCommentId } : {}) },
          responsibleUserId: scenario === "missingPerson" ? null : scenario === "person" ? randomUUID() : responsibleUserId,
          nativeSessionId: native.normalizedSessionId, startedAt: new Date() }).returning();
        await db.update(issues).set({ executionRunId: runId, status: "in_progress" }).where(eq(issues.id, taskId));
        const prepared = await prepareNativeHeartbeatRun({ db, run: next!, issue: { id: taskId, title: issue!.title,
          description: null, reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: taskId, phase: "observed" });
        const execution = { ...first, binding: { ...first.binding, issueId: taskId, runId, executionWorkspaceId: runId } };
        await db.update(heartbeatRuns).set(profile(execution)).where(eq(heartbeatRuns.id, runId));
        return run(execution, prepared.runnerInstanceId);
      };
      if (scenario === "returns") {
        for (let i = 0; i < 3; ++i) {
          expect(await nextTurn()).toMatchObject({ fastPathHit: true });
          expect(await runnerPid()).toBe(pid);
        }
        const [author] = await db.insert(agents).values({ companyId, name: "Teammate", role: "engineer", status: "active",
          adapterType: "paperclip_runner" }).returning();
        const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent",
          authorAgentId: author!.id, body: "One more turn." }).returning();
        expect(await nextTurn(comment!.id)).toMatchObject({ fastPathHit: true });
        expect(await runnerPid()).toBe(pid);
        return;
      }
      if (scenario === "stateInFile") {
        // The saved state of the last turn lies in a file, as after HQ's own move. Real encoding and storage.
        const moveLatest = async () => {
          const { runId } = latest.binding;
          const binding = { companyId, issueId, runId };
          const saved = await db.execute<SavedRecord>(sql`
            select part, to_char(updated_at at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US') as at, material::text
            from native_runner_checkpoints where run_id=${runId}::uuid and part not in ('header','moved') order by part`);
          expect(saved.length).toBeGreaterThan(0);
          const { files, marker } = encodeCheckpoint(binding, saved);
          for (const [objectKey, body] of files) await getStorageService().putFile({ companyId, namespace: "runner-checkpoints",
            objectKey, body, contentType: "application/octet-stream", originalFilename: null });
          await db.transaction(async tx => {
            await tx.execute(sql`delete from native_runner_checkpoints where run_id=${runId}::uuid and part <> 'header'`);
            await tx.insert(nativeRunnerCheckpoints).values({ ...binding, part: "moved", material: marker });
          });
          return runId;
        };
        const inFile = async (runId: string) => (await db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
          .where(and(eq(nativeRunnerCheckpoints.runId, runId), eq(nativeRunnerCheckpoints.part, "moved")))).length;
        for (let i = 0; i < 2; ++i) {
          const moved = await moveLatest();
          expect(await inFile(moved)).toBe(1);
          expect(await nextTurn()).toMatchObject({ fastPathHit: true });
          expect(await inFile(moved)).toBe(0);
          expect(await nextTurn()).toMatchObject({ fastPathHit: true });
          expect(await runnerPid()).toBe(pid);
        }
        return;
      }
      if (scenario === "timing") {
        const mib = 1024 * 1024;
        const file = join(backupRoot, "runner", "history");
        await mkdir(join(backupRoot, "runner"), { recursive: true });
        await writeFile(file, "");
        await truncate(file, 200 * mib);
        const manifest = await buildNativeHarnessBackupManifestStreamed({ execution: first, backupRoot,
          runnerInstanceId: native.runnerInstanceId, sourceProviderLeaseId: providerLeaseId, providerSessionIdentity: { providerSessionId: session } });
        expect(manifest.directories[0]!.bytes).toBe(200 * mib);
        await writeFile(join(backupRoot, "manifest.json"), JSON.stringify(manifest));
        for (let pair = 0; pair < 5; pair++) for (const enabled of [false, true]) {
          await setReuse(enabled);
          // Size the synthetic checkpoint in Postgres, not the projected file.
          const part = "run-attach-template";
          const checkpoint = (await loadNativeRunnerCheckpoint(db, latest.binding))!;
          const sizing = join(workspace, "sizing");
          checkpoint.restoreSessionDirectory(sizing);
          const bytes = (await stat(join(sizing, "control-plane", "control-plane-state.json"))).size;
          const template = JSON.parse(checkpoint.records.get(part)!);
          const padding = "x".repeat(16 * mib - bytes - Buffer.byteLength(',"fixture":""'));
          const [padded] = await encryptNativeRunnerCheckpointParts(latest.binding, new Map([[part,
            JSON.stringify({ ...template, fixture: padding })]]));
          await db.update(nativeRunnerCheckpoints).set({ material: padded!.material }).where(and(
            eq(nativeRunnerCheckpoints.runId, latest.binding.runId), eq(nativeRunnerCheckpoints.part, part)));
          const span = await nextTurn();
          expect(span).toMatchObject({ fastPathHit: enabled });
          expect((await stat(journal)).size).toBe(16 * mib);
          console.log("state_migration", enabled ? "live" : "full", span!.durationMs, "ms");
          expect(await runnerPid()).toBe(pid);
        }
        return;
      }
      if (scenario === "replay") {
        expect(await nextTurn()).toMatchObject({ fastPathHit: true });
        await copyFile(journal, join(workspace, "old"));
        expect(await nextTurn()).toMatchObject({ fastPathHit: true });
        await rename(join(workspace, "old"), journal);
      }
      if (scenario === "savedTask") {
        const changed = { ...first, binding: { ...first.binding, issueId: randomUUID() } };
        await db.update(heartbeatRuns).set(profile(changed)).where(eq(heartbeatRuns.id, firstRunId));
      }
      if (scenario === "replaced") {
        await copyFile(journal, join(workspace, "same-bytes"));
        await rename(join(workspace, "same-bytes"), journal);
      }
      if (scenario === "disabled") await setReuse(false);
      if (scenario === "unreadable") await chmod(journal, 0);
      if (scenario === "ended") {
        endedPid = pid;
        process.kill(pid, "SIGKILL");
      }
      expect(await nextTurn()).toMatchObject({ fastPathHit: false, fastPathMissReason: refused[scenario] });
    } finally {
      await setReuse();
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      vi.unstubAllEnvs();
      await unseal(workspace);
    }
  }, 120_000);
});
