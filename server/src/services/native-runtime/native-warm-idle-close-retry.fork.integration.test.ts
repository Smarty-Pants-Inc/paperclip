import { randomUUID } from "node:crypto";
import { chmod, cp, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import { afterAll, expect, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport, DurablePrpControlPlane }
  from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import {
  closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession, idleWarmNativeSessionOwners, scopedRunnerdStateRoot,
  warmIdleCloseRetryTiming,
} from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { readStoredTaskRecords, warmCloseFailureEvents, withoutWarmCloseFailureRecords } from "./native-warm-stored-records.fork.test-support.js";

describeEmbeddedPostgres("a warm owner whose idle close failed", () => {
  const environment = nativeRestartFixture();
  const timing = { ...warmIdleCloseRetryTiming };
  afterAll(async () => {
    Object.assign(warmIdleCloseRetryTiming, timing);
    await closeIdleWarmNativeSessionsForRestart();
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  realProcessIt("records one failure, stops retrying a close that returns its earlier failure, and its journal restores", async () => {
    // Keep the real schedule's shape, only shorter: fast retries, then a backoff.
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 500, backoffMaxMs: 2_000 });
    const { companyId, agentId, runtimeRoot } = environment.current;
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(runtimeRoot, "idle-close-state"));
    const fixture = await environment.seedRun(`IDLE-CLOSE-${randomUUID().slice(0, 6)}`);
    const { db, issueId } = fixture;
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const workspace = join(runtimeRoot, `idle-close-workspace-${fixture.runId}`);
    const codexHome = join(runtimeRoot, `idle-close-codex-home-${fixture.runId}`);
    await mkdir(workspace, { recursive: true });
    await mkdir(codexHome, { recursive: true });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const lifecyclePolicy = { mode: "warm" as const, idleTimeoutMs: 2_000 };
    const execution = buildNativeExecutionInput({
      companyId, agentId, runId: fixture.runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: issue!.description, workMode: "standard" },
      taskPrompt: "Read your task and finish.",
      workspace: { id: fixture.runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: fixture.native.normalizedSessionId, runtimeContext, lifecyclePolicy,
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
    });
    const resultFile = join(workspace, "result.json");
    await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Idle close fixture completed.", completionClaim: {
        contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({
          criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, fixture.runId));
    const root = scopedRunnerdStateRoot(execution);
    const journalDirectory = join(root, "control-plane");
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: fixture.native.runnerInstanceId,
      environment: { CODEX_HOME: codexHome, PATH: process.env.PATH },
      codexTransportFactory: () => createRunnerdCodexTransport({ ...environment.transportOptions(fixture, root),
        codexArgs: ["--state-file", join(workspace, "provider.json"), "--terminal-result-file", resultFile,
          "--call-log", join(workspace, "calls.log"), "--durable-turn-ids"],
        runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: codexHome,
        environment: { CODEX_HOME: codexHome, PATH: process.env.PATH }, closeGraceMs: 1_000, lifecyclePolicy,
        prpIdentity: identity }).transport });
    const identity = { runnerInstanceId: fixture.native.runnerInstanceId, environmentLeaseId: fixture.native.environmentLeaseId,
      runId: fixture.runId, normalizedSessionId: fixture.native.normalizedSessionId,
      turnId: `turn-${fixture.runId}`, itemId: `item-${fixture.runId}` };
    const failureEvents = async () => warmCloseFailureEvents(await readStoredTaskRecords(db, { companyId, issueId }), fixture.runId);
    const restartRoot = await mkdtemp(join(runtimeRoot, "idle-close-restart-"));

    try {
      const running = executePaperclipNativeSession({ db, execution, backend, useRunnerd: true,
        runnerInstanceId: fixture.native.runnerInstanceId, turnTimeoutMs: 30_000 });
      await expect(running).resolves.toMatchObject({ exitCode: 0, timedOut: false });
      // The run is parked, warm. Its owner's idle close cannot write the control-plane journal.
      await chmod(journalDirectory, 0o500);
      expect(idleWarmNativeSessionOwners().map(owner => owner.runId)).toContain(fixture.runId);
      // What a restart reads back for this run: its row, finalization, accepted result and events. (A local run
      // saves no controller checkpoint.)
      const stored = await readStoredTaskRecords(db, { companyId, issueId });
      expect(stored.results).toMatchObject([{ runId: fixture.runId, schemaStatus: "accepted" }]);

      // The close fails. The journal latched its failed write, so a retry returns that same failure: nothing is attempted
      // again. The owner keeps it, as base keeps an owner whose retries are spent, and the failure is recorded once.
      await vi.waitFor(async () => expect(await failureEvents()).toHaveLength(1), { timeout: 60_000, interval: 100 });
      // Past the time of three fast retries, none of which records anything more.
      await new Promise(resolve => setTimeout(resolve, 4 * warmIdleCloseRetryTiming.retryMs + 100));
      expect(await failureEvents()).toHaveLength(1);
      expect(idleWarmNativeSessionOwners().map(owner => owner.runId)).toContain(fixture.runId);
      // No failed close deletes or rewrites a stored record of the run; it only records its failure.
      const afterRetries = await readStoredTaskRecords(db, { companyId, issueId });
      expect(withoutWarmCloseFailureRecords(afterRetries, fixture.runId)).toEqual(withoutWarmCloseFailureRecords(stored, fixture.runId));

      // The fault is fixed. A restart reads the journal as it was last saved: the run is there, settled.
      await chmod(journalDirectory, 0o700);
      await cp(journalDirectory, join(restartRoot, "control-plane"), { recursive: true });
      const plane = new DurablePrpControlPlane({ identity, stateDirectory: join(restartRoot, "control-plane"),
        expectedRunnerVersion: "fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      try {
        await plane.start();
        expect(plane.semanticToolResultsSettled()).toBe(true);
        expect(plane.store.state.commands.some(command => command.type === "turn.start" && command.status === "completed")).toBe(true);
        expect(plane.store.state.committedEvents.some(event => event.eventType === "run.terminal")).toBe(true);
      } finally {
        await plane.stop();
      }
    } finally {
      await chmod(journalDirectory, 0o700).catch(() => undefined);
      await rm(workspace, { recursive: true, force: true });
      await rm(codexHome, { recursive: true, force: true });
      await rm(restartRoot, { recursive: true, force: true });
    }
  }, 150_000);
});
