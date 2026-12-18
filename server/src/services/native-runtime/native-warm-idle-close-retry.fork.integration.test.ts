import { randomUUID } from "node:crypto";
import { chmod, mkdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import { afterAll, expect, it, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { logger } from "../../middleware/logger.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import {
  WARM_IDLE_CLOSE_MAX_RETRIES, WARM_IDLE_CLOSE_RETRY_MS, closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession,
  idleWarmNativeSessionOwners, scopedRunnerdStateRoot, warmIdleCloseRetryDelayMs, warmIdleCloseRetryTiming,
} from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { readStoredTaskRecords, withoutWarmCloseFailureRecords } from "./native-warm-stored-records.fork.test-support.js";

describeEmbeddedPostgres("a warm owner whose idle close failed", () => {
  const environment = nativeRestartFixture();
  const timing = { ...warmIdleCloseRetryTiming };
  afterAll(async () => {
    Object.assign(warmIdleCloseRetryTiming, timing);
    await closeIdleWarmNativeSessionsForRestart();
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  it("schedules the retries 5 s apart three times, then from 60 s, doubling to a 300 s cap, without end", () => {
    Object.assign(warmIdleCloseRetryTiming, timing);
    expect([WARM_IDLE_CLOSE_RETRY_MS, WARM_IDLE_CLOSE_MAX_RETRIES]).toEqual([5_000, 3]);
    expect(Array.from({ length: 9 }, (_, retry) => warmIdleCloseRetryDelayMs(retry)))
      .toEqual([5_000, 5_000, 5_000, 60_000, 120_000, 240_000, 300_000, 300_000, 300_000]);
    expect(warmIdleCloseRetryDelayMs(1_000_000)).toBe(300_000);
    // The fourth close attempt comes 15 s after the first, and the fifth 60 s after that: upstream's schedule up to then.
    const attemptsAt = [0];
    for (let retry = 0; retry < 5; retry += 1) attemptsAt.push(attemptsAt.at(-1)! + warmIdleCloseRetryDelayMs(retry));
    expect(attemptsAt).toEqual([0, 5_000, 10_000, 15_000, 75_000, 195_000]);
  });

  realProcessIt("keeps retrying its idle close on a capped backoff after its fast retries are spent", async () => {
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
        prpIdentity: { runnerInstanceId: fixture.native.runnerInstanceId, environmentLeaseId: fixture.native.environmentLeaseId,
          runId: fixture.runId, normalizedSessionId: fixture.native.normalizedSessionId,
          turnId: `turn-${fixture.runId}`, itemId: `item-${fixture.runId}` } }).transport });
    const closeFailures = vi.spyOn(logger, "warn");
    const failedAttempts = () => closeFailures.mock.calls.filter(([fields, message]) =>
      message === "idle warm native session close failed" && (fields as { runId?: string }).runId === fixture.runId).length;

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

      // The first close and its fast retries all fail.
      await vi.waitFor(() => expect(failedAttempts()).toBeGreaterThanOrEqual(1 + WARM_IDLE_CLOSE_MAX_RETRIES),
        { timeout: 60_000, interval: 100 });
      expect(idleWarmNativeSessionOwners().map(owner => owner.runId)).toContain(fixture.runId);

      // Its retries go on, on the backoff, while the fault lasts. The owner stays registered for them.
      await vi.waitFor(() => expect(failedAttempts()).toBeGreaterThanOrEqual(1 + WARM_IDLE_CLOSE_MAX_RETRIES + 2),
        { timeout: 30_000, interval: 100 });
      expect(idleWarmNativeSessionOwners().map(owner => owner.runId)).toContain(fixture.runId);
      // No failed close deletes or rewrites a stored record of the run; each may only record its failure.
      const afterRetries = await readStoredTaskRecords(db, { companyId, issueId });
      expect(withoutWarmCloseFailureRecords(afterRetries, fixture.runId)).toEqual(withoutWarmCloseFailureRecords(stored, fixture.runId));
    } finally {
      await chmod(journalDirectory, 0o700).catch(() => undefined);
      await rm(workspace, { recursive: true, force: true });
      await rm(codexHome, { recursive: true, force: true });
    }
  }, 150_000);
});
