import { randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  authUsers,
  companyMemberships,
  completionContracts,
  environmentLeases,
  environments,
  heartbeatRunEvents,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { attentionService } from "../attention.js";
import {
  describeEmbeddedPostgres,
  nativeRestartFixture,
  remotePreparedWorkspace,
} from "../../__tests__/helpers/native-restart.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { executePaperclipNativeSession, stageRemoteRunnerDirectory } from "./native-session-executor.js";
import { uploadVerifiedProviderPack } from "./provider-pack-upload.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const SANDBOX_STORAGE_UPLOAD_ERROR = "Boat signed upload failed";

describeEmbeddedPostgres("carried-checkpoint continuation storage upload failure (fork)", () => {
  const fixture = nativeRestartFixture();
  const { seedRun } = fixture;

  async function seedContinuation(label: string, failure = SANDBOX_STORAGE_UPLOAD_ERROR, transport = "sandbox") {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const seeded = await seedRun(label);
    const { db, issueId, runId } = seeded;
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const localCwd = join(runtimeRoot, `local-${runId.slice(0, 8)}`);
    const remoteCwd = `/workspace/${runId.slice(0, 8)}`;
    await mkdir(localCwd, { recursive: true });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([
      { path: "AGENTS.md", mode: 0o444, content: Buffer.from("Continue the saved task.\n") },
    ]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const built = buildNativeExecutionInput({
      companyId,
      runId,
      agentId,
      issue: {
        id: issue!.id,
        identifier: issue!.identifier ?? label,
        title: issue!.title,
        description: issue!.description,
        workMode: "standard",
      },
      taskPrompt: "Continue the saved task.",
      workspace: { id: runId, cwd: localCwd, repoUrl: null, repoRef: null, branchName: null },
      provider: "codex",
      normalizedSessionId: seeded.native.normalizedSessionId,
      runtimeContext,
      completionContract: {
        id: contract!.id,
        sha256: contract!.canonicalSha256,
        schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }),
      },
    });
    const execution = {
      ...built,
      session: { ...built.session, lifecyclePolicy: { mode: "per_turn" as const, idleTimeoutMs: null } },
    };
    const providerSessionId = `provider-${randomUUID()}`;
    const normalizedSessionId = seeded.native.normalizedSessionId;
    const earlier = new Date(Date.now() - 120_000);
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(heartbeatRuns).values({
      id: randomUUID(),
      companyId,
      agentId,
      issueId,
      nativeIssueId: issueId,
      status: "succeeded",
      runtimeMode: "native",
      nativeSessionId: normalizedSessionId,
      createdAt: earlier,
      finishedAt,
      contextSnapshot: { issueId },
      runnerProfileJson: {
        sessionCheckpoint: {
          schema: "paperclip.native-session-checkpoint.v1",
          providerSessionId,
          backendKind: "runner",
        },
      },
    });
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: `Storage env ${environmentId.slice(0, 8)}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      environmentId,
      heartbeatRunId: runId,
      issueId,
      status: "active",
      provider: "sandbox",
      providerLeaseId: `box-${leaseId.slice(0, 8)}`,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd },
    });
    await db.update(heartbeatRuns).set({
      nativeSessionId: normalizedSessionId,
      runnerInstanceId: seeded.native.runnerInstanceId,
      status: "running",
      finishedAt: null,
      startedAt: new Date(),
      runnerProfileJson: {
        ...(seeded.preparedProfile as Record<string, unknown>),
        nativeExecutionInput: execution,
        sessionCheckpoint: {
          schema: "paperclip.native-session-checkpoint.v1",
          providerSessionId,
          backendKind: "runner",
          activeTurnId: null,
          semanticResult: null,
          terminal: null,
          pendingRuntimeRequests: [],
        },
        nativePreparationFencingVersion: 1,
        nativeWorkspaceSync: { ...remotePreparedWorkspace(), workspaceId: runId, leaseId, providerLeaseId: `box-${leaseId.slice(0, 8)}`, remoteCwd },
      },
    }).where(eq(heartbeatRuns.id, runId));
    const target = {
      kind: "remote",
      transport,
      environmentId,
      leaseId,
      remoteCwd,
      runner: {
        execute: async () => ({ exitCode: 0, signal: null, stdout: "", stderr: "", timedOut: false, pid: null, startedAt: null }),
      },
    };
    const attempt = async (leaseOwner?: string, message = failure) => {
      let opens = 0;
      let transfers = 0;
      const runner = { ...target.runner, syncIn: async () => { transfers++; throw new Error(message); } };
      const packPath = `${remoteCwd}/provider-pack`;
      await expect(executePaperclipNativeSession({
        db,
        execution,
        runnerInstanceId: seeded.native.runnerInstanceId,
        useRunnerd: false,
        leaseOwner,
        runnerExecutionTarget: { ...target, runner } as never,
        backend: {
          descriptor: async () => {
            await uploadVerifiedProviderPack({
              root: localCwd, sourceDigest: "same", expectedDigest: "same", runner,
              cwd: remoteCwd, targetPath: packPath, reuseRoots: [],
              verifyDirectory: () => {},
              stageDirectory: sourcePath => stageRemoteRunnerDirectory({
                target: target as never, runner, sourcePath, targetPath: packPath, mode: 0o700,
              }),
              verifyUploaded: async () => { throw new Error("failed upload cannot be verified"); },
            });
          },
          openSession: async () => { opens++; throw new Error("replacement provider session must not be opened"); },
        } as never,
      })).rejects.toThrow(message);
      expect(transfers).toBe(1);
      expect(opens).toBe(0);
    };
    const finalization = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    const actions = async () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return { db, companyId, agentId, issueId, runId, seeded, attempt, finalization, actions, providerSessionId };
  }

  it("retries a sandbox storage upload failure before provider work on a carried checkpoint and ends attempt 3 at a visible card", async () => {
    const f = await seedContinuation("STORAGE-UPLOAD-CARRIED");
    await f.db.insert(heartbeatRunEvents).values({
      companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1,
      eventType: "error", stream: "system", message: SANDBOX_STORAGE_UPLOAD_ERROR,
    });
    await f.attempt();
    const first = await f.finalization();
    expect(first).toMatchObject({
      phase: "retryable_failure",
      attempt: 1,
      failureCode: "native_session_interrupted",
      failureDetail: {
        recoveryMode: "bootstrap_retry",
        providerSessionEstablished: false,
        providerEventsExist: false,
        checkpointExists: true,
      },
    });
    expect(first.nextAttemptAt).toBeInstanceOf(Date);
    const firstAction = (await f.actions()).find(row => row.cause === "native_session_interrupted");
    expect(firstAction).toMatchObject({
      ownerType: "agent",
      status: "active",
      wakePolicy: { kind: "resume_native_run", runId: f.runId, notBefore: first.nextAttemptAt!.toISOString() },
    });

    let claims = await claimNativeSessionResumptions({
      db: f.db,
      runnerInstanceId: f.seeded.native.runnerInstanceId,
      runIds: [f.runId],
      now: new Date(first.nextAttemptAt!.getTime() + 1),
      onError: error => { throw error; },
    });
    expect(claims).toMatchObject([{ runId: f.runId, attempt: 1 }]);
    await f.attempt(claims[0]!.leaseOwner, "Boat signed upload failed: the transfer was refused");
    const second = await f.finalization();
    expect(second).toMatchObject({
      phase: "retryable_failure",
      attempt: 2,
      failureCode: "native_session_interrupted",
      failureDetail: { recoveryMode: "bootstrap_retry" },
    });
    expect(second.nextAttemptAt).toBeInstanceOf(Date);
    expect((await f.actions()).find(row => row.cause === "native_session_interrupted")).toMatchObject({
      ownerType: "agent",
      status: "active",
      wakePolicy: { kind: "resume_native_run", runId: f.runId, notBefore: second.nextAttemptAt!.toISOString() },
    });

    claims = await claimNativeSessionResumptions({
      db: f.db,
      runnerInstanceId: f.seeded.native.runnerInstanceId,
      runIds: [f.runId],
      now: new Date(second.nextAttemptAt!.getTime() + 1),
      onError: error => { throw error; },
    });
    expect(claims).toMatchObject([{ runId: f.runId, attempt: 2 }]);
    await f.attempt(claims[0]!.leaseOwner, "Boat signed upload failed: deadline reached");
    const final = await f.finalization();
    expect(final).toMatchObject({
      phase: "terminal_failure",
      attempt: 3,
      failureCode: "native_session_retry_exhausted",
      nextAttemptAt: null,
      failureDetail: {
        recoveryMode: "bootstrap_retry",
        recoveryOwner: { kind: "board" },
        nextAction: expect.stringContaining("sandbox"),
      },
    });
    const card = (await f.actions()).find(row => row.cause === "native_session_retry_exhausted");
    expect(card).toMatchObject({
      ownerType: "board",
      status: "active",
      wakePolicy: null,
      nextAction: expect.stringContaining("sandbox"),
    });
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const checkpoint = (run!.runnerProfileJson as { sessionCheckpoint?: { providerSessionId?: string } } | null)?.sessionCheckpoint;
    expect(checkpoint?.providerSessionId).toBe(f.providerSessionId);
    const userId = randomUUID();
    await f.db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await f.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const cards = (await attentionService(f.db).list(f.companyId, { userId, view: "company" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === f.issueId);
    expect(cards).toMatchObject([{ subject: { id: card!.id } }]);
  }, 120_000);

  it("does not resume a failed run after a fresh continuation has superseded it", async () => {
    const f = await seedContinuation("STORAGE-SUPERSEDED");
    await f.attempt();
    const now = new Date(Date.now() + 16 * 60_000);
    expect(await ensureFreshContinuation(f.db, { companyId: f.companyId, runId: f.runId, trigger: "held_recovery", now }))
      .toMatchObject({ kind: "continued" });
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run!.resultJson).toMatchObject({ freshContinuationSupersededAt: now.toISOString() });
    expect(run!.resultJson?.providerFailure).toBeUndefined();
    expect(await claimNativeSessionResumptions({ db: f.db, runIds: [f.runId], now,
      runnerInstanceId: f.seeded.native.runnerInstanceId, onError: error => { throw error; } })).toEqual([]);
  }, 120_000);

  it.each([
    ["Boat signed upload failed: HTTP 403", "native_session_interrupted"],
    ["Unrelated signed upload failed", "native_session_interrupted"],
    ["native_event_replay_conflict: Boat signed upload failed", "native_event_replay_conflict"],
  ])("does not authorize a retry from incidental upload text: %s", async (message, failureCode) => {
    const f = await seedContinuation(`STORAGE-${randomUUID()}`, message);
    await f.attempt();
    expect(await f.finalization()).toMatchObject({
      phase: "terminal_failure", failureCode, nextAttemptAt: null,
      failureDetail: { recoveryMode: "ambiguous_state" },
    });
  }, 120_000);

  it("does not infer a sandbox upload failure on another transport", async () => {
    const f = await seedContinuation("STORAGE-SSH", SANDBOX_STORAGE_UPLOAD_ERROR, "ssh");
    await f.attempt();
    expect(await f.finalization()).toMatchObject({
      phase: "terminal_failure", nextAttemptAt: null,
      failureDetail: { recoveryMode: "ambiguous_state" },
    });
  }, 120_000);

  it("keeps the same failure after a provider event of this run in ambiguous_state", async () => {
    const f = await seedContinuation("STORAGE-UPLOAD-CONTROL");
    await f.db.insert(heartbeatRunEvents).values({
      companyId: f.companyId,
      runId: f.runId,
      agentId: f.agentId,
      seq: 1,
      eventType: "turn.started",
      stream: "system",
      payload: {},
    });
    await f.attempt();
    const final = await f.finalization();
    expect(final).toMatchObject({
      phase: "terminal_failure",
      attempt: 1,
      nextAttemptAt: null,
      failureDetail: {
        recoveryMode: "ambiguous_state",
        providerEventsExist: true,
        checkpointExists: true,
      },
    });
    const hold = (await f.actions()).find(row => row.cause === final.failureCode);
    expect(hold).toMatchObject({ status: "active", wakePolicy: null, ownerType: "system" });
  }, 120_000);
});
