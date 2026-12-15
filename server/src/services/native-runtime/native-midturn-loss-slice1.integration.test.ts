import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import {
  completionContracts,
  environmentLeases,
  environments,
  heartbeatRunEvents,
  heartbeatRuns,
  nativeHarnessBackups,
  nativeRunResults,
} from "@paperclipai/db";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  NATIVE_CHECKPOINT_RESUME_REFUSED,
  findNativeCheckpointResumeRefusal,
  nativeCheckpointRefusalInText,
  piCheckpointRefusalInProviderFailure,
} from "./native-checkpoint-resume-stop.js";
import { isNativeLossCandidateUnusableProviderFailure } from "./native-provider-failure.js";
import { readNativeSessionResumeRefusal } from "./native-session-resume-refusal.js";
import {
  NATIVE_LOSS_CANDIDATE_UNUSABLE,
  NativeLossCandidateUnusableError,
  consumeMidTurnBoxLossOnHandoff,
  deduplicateInterruptedInputs,
  electMidTurnRecoveryOutcome,
  findNativeLossCandidateUnusable,
  formatMidTurnAgentNotice,
  formatMidTurnPersonNotice,
  proveMidTurnBoxLoss,
  recordMidTurnBoxLossDisposition,
  resolveResumeAfterLoss,
} from "./native-midturn-loss.js";
import {
  describeSessionResetReason,
  shouldResetTaskSessionForWake,
} from "../heartbeat/run-state.js";

describeEmbeddedPostgres("Slice 1: mid-turn loss proof, resolver, N1/N5, S1/S2/S4/S6 (stacked on #1745)", () => {
  const environment = nativeRestartFixture();

  async function seedCompletedTurn(input: {
    db: Awaited<ReturnType<typeof environment.seedRun>>["db"];
    companyId: string;
    agentId: string;
    issueId: string;
    environmentId: string;
    normalizedSessionId: string;
    runnerInstanceId: string;
    providerSessionId: string;
    remoteCwd: string;
    generation: number;
    finishedAt: Date;
    backupStatus?: "current" | "superseded" | "pending" | "none";
    stampValid?: boolean;
  }) {
    const runId = randomUUID();
    const leaseId = randomUUID();
    const boxId = `bx_${randomUUID().slice(0, 8)}`;
    const scopeDigest = createHash("sha256").update(`${input.companyId}:${input.issueId}:${input.normalizedSessionId}`).digest("hex");
    const manifestSha256 = `sha256:${createHash("sha256").update(runId).digest("hex")}`;

    await input.db.insert(heartbeatRuns).values({
      id: runId,
      companyId: input.companyId,
      agentId: input.agentId,
      status: "succeeded",
      runtimeMode: "native",
      driverKind: "pi_rpc",
      nativeIssueId: input.issueId,
      nativeSessionId: input.normalizedSessionId,
      runnerInstanceId: input.runnerInstanceId,
      sessionIdAfter: input.providerSessionId,
      contextSnapshot: { issueId: input.issueId, conversationSessionGeneration: input.generation },
      createdAt: new Date(input.finishedAt.getTime() - 20_000),
      startedAt: new Date(input.finishedAt.getTime() - 15_000),
      finishedAt: input.finishedAt,
      runnerProfileJson: {
        sessionCheckpoint: {
          schema: "paperclip.native-session-checkpoint.v1",
          driverKind: "pi_rpc",
          sessionId: input.providerSessionId,
          providerSessionId: input.providerSessionId,
          workingDirectory: input.remoteCwd,
          identity: {
            companyId: input.companyId,
            issueId: input.issueId,
            agentId: input.agentId,
            runId,
            sessionId: input.normalizedSessionId,
          },
        },
      },
    });

    const stamp = {
      schema: "paperclip.native-harness-backup-stamp.v2",
      sessionScopeSha256: scopeDigest,
      normalizedSessionId: input.normalizedSessionId,
      runnerInstanceId: input.runnerInstanceId,
      manifestSha256: input.stampValid === false ? `sha256:${"0".repeat(64)}` : manifestSha256,
      sourceProviderLeaseId: boxId,
      authorizedProviderLeaseId: boxId,
      completedAt: input.finishedAt.toISOString(),
    };
    await input.db.insert(environmentLeases).values({
      id: leaseId,
      companyId: input.companyId,
      environmentId: input.environmentId,
      issueId: input.issueId,
      heartbeatRunId: runId,
      provider: "sandbox",
      providerLeaseId: boxId,
      leasePolicy: "reuse_by_environment",
      status: "released",
      releasedAt: input.finishedAt,
      cleanupStatus: "success",
      metadata: { nativeHarnessBackup: stamp },
    });

    let backupId: string | null = null;
    if (input.backupStatus !== "none") {
      const [inserted] = await input.db.insert(nativeHarnessBackups).values({
        companyId: input.companyId,
        issueId: input.issueId,
        runId,
        scopeDigest,
        manifestSha256,
        status: input.backupStatus ?? "current",
        reference: { objectKey: `test/${runId}.enc` },
      }).returning({ id: nativeHarnessBackups.id });
      backupId = inserted!.id;
    }

    return { runId, leaseId, boxId, scopeDigest, manifestSha256, backupId };
  }

  it("§1 proveMidTurnBoxLoss requires destroyed receipt + admitted turn + no result/backup; rejects stopped/unstarted/accepted", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    const envId = randomUUID();
    await db.insert(environments).values({ id: envId, name: `env-${envId.slice(0, 8)}`, driver: "sandbox", status: "active", config: {} });

    const makeLostRun = async (opts: {
      receiptState: "destroyed" | "stopped" | "none";
      admitted: boolean;
      hasAcceptedResult?: boolean;
      hasPublishedReply?: boolean;
      liveControllerLease?: boolean;
      extraUnterminatedLease?: boolean;
    }) => {
      const runId = randomUUID();
      const leaseId = randomUUID();
      const boxId = `bx_${randomUUID().slice(0, 8)}`;
      const now = new Date();
      const [contract] = await db
        .select({ id: completionContracts.id })
        .from(completionContracts)
        .where(eq(completionContracts.issueId, issueId))
        .limit(1);
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        status: "failed",
        errorCode: "native_runner_process_exited",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: randomUUID(),
        runnerInstanceId: randomUUID(),
        completionContractId: contract!.id,
        controllerLeaseExpiresAt: opts.liveControllerLease ? new Date(now.getTime() + 60_000) : null,
        resultJson: opts.hasPublishedReply ? { finalResponse: "Already answered" } : {},
        createdAt: new Date(now.getTime() - 10_000),
        startedAt: new Date(now.getTime() - 8_000),
        finishedAt: now,
        runnerProfileJson: {},
      });
      if (opts.admitted) {
        await db.insert(heartbeatRunEvents).values({
          companyId,
          runId,
          agentId,
          seq: 1,
          eventType: "turn.started",
          stream: "system",
          level: "info",
        });
      }
      if (opts.hasAcceptedResult) {
        await db.insert(nativeRunResults).values({
          companyId,
          issueId,
          runId,
          turnId: `turn-${runId}`,
          completionContractId: contract!.id,
          callerResultId: `res-${runId}`,
          callerDedupeKey: `dedupe-${runId}`,
          serverFingerprint: `fp-${runId}`,
          schemaStatus: "accepted",
          resultJson: { status: "completed" },
          canonicalSha256: `sha256:${"f".repeat(64)}`,
        });
      }
      await db.insert(environmentLeases).values({
        id: leaseId,
        companyId,
        environmentId: envId,
        issueId,
        heartbeatRunId: runId,
        provider: "sandbox",
        providerLeaseId: boxId,
        leasePolicy: "reuse_by_environment",
        status: "expired",
        acquiredAt: new Date(now.getTime() - 8_000),
        releasedAt: now,
        cleanupStatus: "success",
        metadata: opts.receiptState === "none" ? {} : {
          remoteExecutionTermination: {
            schema: "paperclip.remote-termination.v1",
            companyId,
            runId,
            leaseId,
            provider: "sandbox",
            providerLeaseId: boxId,
            state: opts.receiptState,
            confirmedAt: now.toISOString(),
          },
        },
      });
      if (opts.extraUnterminatedLease) {
        await db.insert(environmentLeases).values({
          id: randomUUID(),
          companyId,
          environmentId: envId,
          issueId,
          heartbeatRunId: runId,
          provider: "sandbox",
          providerLeaseId: `bx_extra_${randomUUID().slice(0, 8)}`,
          leasePolicy: "reuse_by_environment",
          status: "active",
          acquiredAt: new Date(now.getTime() - 9_000),
          metadata: {},
        });
      }
      return { runId, leaseId, boxId };
    };

    const stopped = await makeLostRun({ receiptState: "stopped", admitted: true });
    expect(await proveMidTurnBoxLoss(db, { companyId, issueId, runId: stopped.runId }))
      .toEqual({ proven: false, reason: "destroyed_termination_receipt_absent" });

    const unstarted = await makeLostRun({ receiptState: "destroyed", admitted: false });
    expect(await proveMidTurnBoxLoss(db, { companyId, issueId, runId: unstarted.runId }))
      .toEqual({ proven: false, reason: "run_never_admitted_turn" });

    const accepted = await makeLostRun({ receiptState: "destroyed", admitted: true, hasAcceptedResult: true });
    expect(await proveMidTurnBoxLoss(db, { companyId, issueId, runId: accepted.runId }))
      .toEqual({ proven: false, reason: "run_has_accepted_result" });

    // G6: published finalResponse routes to settlement repair, not loss.
    const published = await makeLostRun({ receiptState: "destroyed", admitted: true, hasPublishedReply: true });
    expect(await proveMidTurnBoxLoss(db, { companyId, issueId, runId: published.runId }))
      .toEqual({ proven: false, reason: "run_has_published_answer" });

    // G5: live controller owner rejects loss proof.
    const liveOwner = await makeLostRun({ receiptState: "destroyed", admitted: true, liveControllerLease: true });
    expect(await proveMidTurnBoxLoss(db, { companyId, issueId, runId: liveOwner.runId }))
      .toEqual({ proven: false, reason: "controller_owner_active" });

    // G5: any unterminated extra lease rejects loss proof.
    const extraLease = await makeLostRun({ receiptState: "destroyed", admitted: true, extraUnterminatedLease: true });
    expect(await proveMidTurnBoxLoss(db, { companyId, issueId, runId: extraLease.runId }))
      .toEqual({ proven: false, reason: "unterminated_run_lease" });

    const valid = await makeLostRun({ receiptState: "destroyed", admitted: true });
    const proof = await proveMidTurnBoxLoss(db, { companyId, issueId, runId: valid.runId });
    expect(proof.proven).toBe(true);
    if (proof.proven) {
      expect(proof.allocation.providerLeaseId).toBe(valid.boxId);
      expect(proof.allocation.leaseId).toBe(valid.leaseId);
    }
  }, 60_000);

  it("§0 + S2 + S4 electMidTurnRecoveryOutcome covers exact(A), rewind(R) across superseded backup, history on exhaustion, first on empty generation, and throws on transient outage", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    const envId = randomUUID();
    await db.insert(environments).values({ id: envId, name: `env-${envId.slice(0, 8)}`, driver: "sandbox", status: "active", config: {} });

    const sessionId = randomUUID();
    const runnerId = randomUUID();
    const pR = randomUUID();
    const pA = randomUUID();
    const cwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${randomUUID()}-1-${randomUUID()}`;
    const now = Date.now();
    const at = (s: number) => new Date(now + s * 1000);

    // 1. S2 first: zero prior completed turns in B's session lineage.
    const first = await electMidTurnRecoveryOutcome(db, {
      companyId, issueId, agentId, lostRunId: randomUUID(), lostSessionId: sessionId,
      conversationSessionGeneration: 0, beforeCreatedAt: at(0),
    });
    expect(first).toEqual({ logicalPredecessorRunId: null, outcome: { kind: "first" } });

    // Seed older completed turn R (superseded former-current) and newer completed turn A (current).
    const turnR = await seedCompletedTurn({
      db, companyId, agentId, issueId, environmentId: envId,
      normalizedSessionId: sessionId, runnerInstanceId: runnerId, providerSessionId: pR,
      remoteCwd: cwd, generation: 0, finishedAt: at(-300), backupStatus: "superseded",
    });
    const turnA = await seedCompletedTurn({
      db, companyId, agentId, issueId, environmentId: envId,
      normalizedSessionId: sessionId, runnerInstanceId: runnerId, providerSessionId: pA,
      remoteCwd: cwd, generation: 0, finishedAt: at(-150), backupStatus: "current",
    });
    const lostRunId = randomUUID();

    // 1b. G2: a reset task session (different nativeSessionId, STILL generation 0 on non-chat tasks!) MUST NOT cross into sessionId -> `first`!
    const afterTaskReset = await electMidTurnRecoveryOutcome(db, {
      companyId, issueId, agentId, lostRunId, lostSessionId: randomUUID(),
      conversationSessionGeneration: 0, beforeCreatedAt: at(-10),
    });
    expect(afterTaskReset).toEqual({ logicalPredecessorRunId: null, outcome: { kind: "first" } });

    // 2. exact(A) when A is complete.
    const exact = await electMidTurnRecoveryOutcome(db, {
      companyId, issueId, agentId, lostRunId, lostSessionId: sessionId,
      conversationSessionGeneration: 0, beforeCreatedAt: at(-10),
    });
    expect(exact.logicalPredecessorRunId).toBe(turnA.runId);
    expect(exact.outcome).toMatchObject({ kind: "exact", targetRunId: turnA.runId, providerSessionId: pA });

    // 3. S4 rewind(R) when A's bytes fail verification -> picks retained superseded R (with different P_R!).
    const rewind = await electMidTurnRecoveryOutcome(db, {
      companyId, issueId, agentId, lostRunId, lostSessionId: sessionId,
      conversationSessionGeneration: 0, beforeCreatedAt: at(-10),
      verifyCandidate: async cand =>
        cand.runId === turnA.runId
          ? { ok: false, component: "backup_bytes", reason: "archive_digest_mismatch" }
          : { ok: true },
    });
    expect(rewind.logicalPredecessorRunId).toBe(turnA.runId);
    expect(rewind.outcome).toMatchObject({
      kind: "rewind",
      targetRunId: turnR.runId,
      providerSessionId: pR,
      skippedCompletedRunIds: [turnA.runId],
      rejectedCandidates: [{ runId: turnA.runId, component: "backup_bytes", reason: "archive_digest_mismatch" }],
    });

    // 4. S4 history ONLY on positive exhaustion of ALL completed turns in B's lineage.
    const history = await electMidTurnRecoveryOutcome(db, {
      companyId, issueId, agentId, lostRunId, lostSessionId: sessionId,
      conversationSessionGeneration: 0, beforeCreatedAt: at(-10),
      verifyCandidate: async () => ({ ok: false, component: "backup_bytes", reason: "object_404" }),
    });
    expect(history.outcome.kind).toBe("history");
    if (history.outcome.kind === "history") {
      expect(history.outcome.skippedCompletedRunIds).toEqual([turnA.runId, turnR.runId]);
      expect(history.outcome.operatorPageKey).toMatch(/^[a-f0-9]{64}$/);
    }

    // 5. Transient storage outage throws (never downgraded to `history`).
    await expect(
      electMidTurnRecoveryOutcome(db, {
        companyId, issueId, agentId, lostRunId, lostSessionId: sessionId,
        conversationSessionGeneration: 0, beforeCreatedAt: at(-10),
        verifyCandidate: async () => { throw new Error("s3_service_unavailable_503"); },
      }),
    ).rejects.toThrow("s3_service_unavailable_503");

    // 6. Generation boundary (/new bumps generation to 1) -> never crosses back into generation 0!
    const afterNew = await electMidTurnRecoveryOutcome(db, {
      companyId, issueId, agentId, lostRunId, lostSessionId: sessionId,
      conversationSessionGeneration: 1, beforeCreatedAt: at(-10),
    });
    expect(afterNew).toEqual({ logicalPredecessorRunId: null, outcome: { kind: "first" } });
  }, 60_000);

  it("N1(b) pre-checks: native_loss_candidate_unusable never matches REFUSAL_TEXT and never opens #1745's refusal fence", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    const sessionId = randomUUID();
    const candidateRunId = randomUUID();

    // G7: even if driver free text contains REFUSAL_TEXT substrings, message omits detail so it NEVER matches REFUSAL_TEXT!
    const err = new NativeLossCandidateUnusableError(
      candidateRunId,
      "history_store",
      "pi_history_checkpoint_stale: session hostile-free-text",
    );
    expect(err.code).toBe(NATIVE_LOSS_CANDIDATE_UNUSABLE);
    expect(err.message).not.toContain("pi_history_checkpoint_stale");
    expect(nativeCheckpointRefusalInText(err.message)).toBeNull();
    expect(findNativeCheckpointResumeRefusal(err)).toBeNull();
    expect(findNativeLossCandidateUnusable(err)?.candidateRunId).toBe(candidateRunId);

    const providerFailure = {
      schema: "paperclip.provider-failure.v1",
      provider: "pi_rpc",
      category: "unknown",
      phase: "startup",
      retryability: "requires_action",
      providerCode: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      message: err.message,
    };
    expect(isNativeLossCandidateUnusableProviderFailure(providerFailure)).toBe(true);
    expect(piCheckpointRefusalInProviderFailure(providerFailure)).toBeNull();

    // A failed run with NATIVE_LOSS_CANDIDATE_UNUSABLE must NOT open #1745's readNativeSessionResumeRefusal fence.
    await db.insert(heartbeatRuns).values({
      id: randomUUID(),
      companyId,
      agentId,
      status: "failed",
      errorCode: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      runtimeMode: "native",
      driverKind: "pi_rpc",
      nativeIssueId: issueId,
      nativeSessionId: sessionId,
      finishedAt: new Date(),
      runnerProfileJson: { sessionCheckpoint: { providerSessionId: randomUUID() } },
    });
    expect(await readNativeSessionResumeRefusal(db, companyId, sessionId)).toBeNull();
  }, 60_000);

  it("N1(a) + N5 + §3 (S1) + S6: resolver overrides forceFreshSession, maps #1745 resumeRequirement, respects /new and consumption, and formats notices", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    const sessionId = randomUUID();
    const runnerId = randomUUID();
    const pR = randomUUID();
    const lostRunId = randomUUID();
    const runCId = randomUUID();
    const now = new Date();

    // B failed with NATIVE_CHECKPOINT_RESUME_REFUSED (so #1745 fence is OPEN on B).
    await db.insert(heartbeatRuns).values({
      id: lostRunId,
      companyId,
      agentId,
      status: "failed",
      errorCode: NATIVE_CHECKPOINT_RESUME_REFUSED,
      runtimeMode: "native",
      driverKind: "pi_rpc",
      nativeIssueId: issueId,
      nativeSessionId: sessionId,
      runnerInstanceId: runnerId,
      contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      createdAt: new Date(now.getTime() - 20_000),
      finishedAt: new Date(now.getTime() - 10_000),
      runnerProfileJson: { sessionCheckpoint: { providerSessionId: randomUUID() } },
    });
    expect(await readNativeSessionResumeRefusal(db, companyId, sessionId)).not.toBeNull();

    const targetRunId = randomUUID();
    const skippedRunId = randomUUID();
    const recorded = await recordMidTurnBoxLossDisposition(db, {
      companyId,
      issueId,
      agentId,
      conversationSessionGeneration: 0,
      lostRunId,
      lostSessionId: sessionId,
      lostProviderSessionId: null,
      lostRunnerInstanceId: runnerId,
      allocation: {
        leaseId: randomUUID(),
        providerLeaseId: "bx_lost_test",
        provider: "sandbox",
        confirmedDestroyedAt: now.toISOString(),
        workspaceEpoch: 1,
      },
      interruptedInputs: [
        { kind: "wake", id: "msg-1", revision: "r1" },
        { kind: "wake", id: "msg-1", revision: "r1" }, // duplicate should dedupe
        { kind: "steer", id: "msg-2", revision: "r1", sourceSeq: 7 },
      ],
      logicalPredecessorRunId: skippedRunId,
      excludedLostRunIds: [lostRunId],
      excludedNoWorkRunIds: [],
      outcome: {
        kind: "rewind",
        targetRunId,
        sessionId,
        providerSessionId: pR,
        runnerInstanceId: runnerId,
        backupId: randomUUID(),
        scopeDigest: "b".repeat(64),
        manifestSha256: `sha256:${"c".repeat(64)}`,
        canonicalCwd: "/home/user/paperclip-workspace/.paperclip-workspaces/ws-1",
        workspaceSnapshotId: null,
        skippedCompletedRunIds: [skippedRunId],
        rejectedCandidates: [{ runId: skippedRunId, component: "backup_bytes", reason: "corrupt" }],
      },
      personNoticeId: null,
      consumedByRunId: null,
    });
    expect(recorded.version).toBe(1);
    expect(recorded.interruptedInputs).toHaveLength(2);

    // G1: while seedRun's own RUNNING run (f.runId) is active, resolver returns pending(active_owner).
    expect(await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runCId,
    })).toEqual({ kind: "pending", reason: "active_owner", ownerRunId: f.runId });

    // G1: a QUEUED follower run must NOT make resolver return pending (prevents two-queued-follower deadlock!).
    await db.update(heartbeatRuns)
      .set({ status: "queued" })
      .where(eq(heartbeatRuns.id, f.runId));

    const decision = await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runCId,
    });
    expect(decision.kind).toBe("rewind");
    if (decision.kind === "rewind") {
      // N1(a)+N5+#1745 aab18411: sets #1745 resumeRequirement to R's boundProviderSessionId P_R.
      expect(decision.resumeRequirement).toEqual({
        kind: "require_exact_session",
        normalizedSessionId: sessionId,
        providerSessionId: pR,
        boundProviderSessionId: pR,
        refusedRunId: lostRunId,
      });
      // S1: beats forceFreshSession: true at consumer sites without mutating contextSnapshot.
      expect(shouldResetTaskSessionForWake({ forceFreshSession: true }, decision)).toBe(false);
      expect(describeSessionResetReason({ forceFreshSession: true }, decision)).toBeNull();
    }

    // S6 + G8 notices: deduped interrupted input LINKS (not bare UUIDs), exact rewind span, external-effects disclosure, no rerun.
    const personText = formatMidTurnPersonNotice(recorded);
    expect(personText).toContain("The machine was lost before this turn finished.");
    expect(personText).toContain(`[turn ${targetRunId.slice(0, 8)}](#run-${targetRunId})`);
    expect(personText).toContain("[message #msg-1@r1](#comment-msg-1), [steer #msg-2@r1](#comment-msg-2)");
    expect(personText).toContain("Outside actions may already have happened.");
    const agentText = formatMidTurnAgentNotice(recorded);
    expect(agentText).toContain("Do not repeat completed work.");
    expect(agentText).toContain("Act on the new input, not the interrupted ones.");
    expect(agentText).toContain("wake:msg-1@r1, steer:msg-2@r1");

    // Authenticated /new (generation 1) leaves the loss scope cleanly.
    expect(await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 1, currentRunId: runCId,
    })).toEqual({ kind: "ordinary" });

    // Re-election to `history` lifts #1745's fence for this claim only (N1a).
    const historyRecorded = await recordMidTurnBoxLossDisposition(db, {
      ...recorded,
      outcome: {
        kind: "history",
        skippedCompletedRunIds: [skippedRunId, targetRunId],
        rejectedCandidates: [{ runId: targetRunId, component: "history_store", reason: "missing" }],
        operatorPageKey: "d".repeat(64),
      },
    });
    expect(historyRecorded.version).toBe(2);
    const historyDecision = await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runCId,
    });
    expect(historyDecision.kind).toBe("history");
    if (historyDecision.kind === "history") {
      expect(historyDecision.resumeRequirement).toEqual({
        kind: "lift_fence_for_claim",
        lostRunId,
        reason: "history",
      });
      expect(shouldResetTaskSessionForWake({}, historyDecision)).toBe(true);
    }

    // Confirmed handoff consumes the loss fact for subsequent runs while running C itself still sees it.
    await db.insert(heartbeatRuns).values({
      id: runCId, companyId, agentId, status: "running", runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: randomUUID(), contextSnapshot: { issueId, conversationSessionGeneration: 0 },
    });
    expect(await consumeMidTurnBoxLossOnHandoff(db, { companyId, lostRunId, consumedByRunId: runCId })).toBe(true);
    expect((await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runCId,
    })).kind).toBe("history");
    expect(await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: randomUUID(),
    })).toEqual({ kind: "ordinary" });

    expect(deduplicateInterruptedInputs([
      { kind: "queued", id: "q1" },
      { kind: "queued", id: "q1" },
      { kind: "queued", id: "q1", revision: "2" },
    ])).toHaveLength(2);
  }, 60_000);
});
