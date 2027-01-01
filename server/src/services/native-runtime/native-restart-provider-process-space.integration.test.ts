// The live-provider decision after an adopted Runner exit must judge a recorded
// provider PID only in the process space that recorded it. Real embedded
// Postgres, real local process identity, and the fork's process.kill probe seam.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { currentProcessSpaceHash } from "../controller-process-identity.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";

const UNRELATED_LIVE_PID = 2_000_000_777;

describeEmbeddedPostgres("native restart recovery: provider process space at the decision", () => {
  const environment = nativeRestartFixture();

  async function seedAdoptedExit(
    processHostHash: string,
    providerPid: number,
    providerStartedAt: string,
    state: "adopted_retry" | "adopted_exit_observed" = "adopted_retry",
  ) {
    const { companyId, agentId, successor } = environment.current;
    const fixture = await environment.seedRun(`PROVIDER-SPACE-${randomUUID()}`);
    const { db, issueId, runId, native, preparedProfile } = fixture;
    await db.update(heartbeatRuns).set({
      status: state === "adopted_retry" ? "failed" : "running",
      errorCode: state === "adopted_retry" ? "native_runner_process_exited" : null,
      error: state === "adopted_retry"
        ? "native_adopted_runner_exited: the verified runner exited while its durable authority was active"
        : null,
      nativePhase: state === "adopted_retry" ? "retryable_failure" : null,
      finishedAt: state === "adopted_retry" ? new Date() : null,
      processPid: null,
      processGroupId: null,
      processStartedAt: null,
      processHostHash,
      runnerProfileJson: {
        ...preparedProfile,
        sessionCheckpoint: {
          sessionId: native.normalizedSessionId,
          identity: { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId },
          providerSessionId: "provider-session",
          providerIdentity: { kind: "codex", providerSessionId: "provider-session" },
          process: { providerPid, providerProcessStartedAt: providerStartedAt },
        },
      },
    }).where(eq(heartbeatRuns.id, runId));
    if (state === "adopted_retry") {
      await db.update(nativeRunFinalizations).set({
        phase: "retryable_failure",
        attempt: 0,
        nextAttemptAt: new Date(0),
        leaseOwner: null,
        leaseExpiresAt: null,
        failureCode: "native_session_interrupted",
        failureDetail: { recoveryMode: "exact_checkpoint_resume", recoverable: true, checkpointExists: true },
      }).where(eq(nativeRunFinalizations.runId, runId));
    }
    return { ...fixture, successor };
  }

  it("treats an observed adopted Runner exit with a foreign provider PID as ambiguous, never probes it locally", async () => {
    const localStartedAt = await readProcessStartedAt(process.pid);
    expect(localStartedAt).toBeTruthy();
    // The Runner exited (process fields cleared) before the failure was settled,
    // so startup recovery reaches the provider decision directly for an observed
    // run. A foreign PID that matches a live local process must not be proven alive.
    const foreignSpace = `foreign-host:${currentProcessSpaceHash()}:other-pid-namespace`;
    const f = await seedAdoptedExit(foreignSpace, process.pid, localStartedAt!, "adopted_exit_observed");
    const originalKill = process.kill.bind(process);
    const probed: number[] = [];
    const kill = vi.spyOn(process, "kill").mockImplementation((pid, signal) => {
      if (signal === 0 || signal === undefined) probed.push(Math.abs(pid));
      return originalKill(pid, signal);
    });
    try {
      const dispositions = await claimNativeRestartRecoveries({
        db: f.db, controller: f.successor, restartKind: "hard", runIds: [f.runId], now: new Date(),
      });
      expect(dispositions).toEqual([
        { kind: "blocked", runId: f.runId, reason: "live_provider_process_identity_unverifiable" },
      ]);
      expect(probed).not.toContain(process.pid);
      const [coordinator] = await f.db.select().from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator).toMatchObject({
        phase: "terminal_failure",
        recoveryState: "blocked",
        leaseOwner: null,
        failureCode: "native_restart_recovery_blocked",
        failureDetail: { reason: "live_provider_process_identity_unverifiable" },
      });
    } finally {
      kill.mockRestore();
    }
  });

  it("treats a recorded provider PID from another process space as ambiguous, never probes it locally", async () => {
    const localStartedAt = await readProcessStartedAt(process.pid);
    expect(localStartedAt).toBeTruthy();
    // The recorded PID is a live local process with its real start time. A local
    // probe would prove it alive; another host/namespace marker must make it ambiguous.
    const foreignSpace = `foreign-host:${currentProcessSpaceHash()}:other-pid-namespace`;
    const f = await seedAdoptedExit(foreignSpace, process.pid, localStartedAt!);
    const originalKill = process.kill.bind(process);
    const probed: number[] = [];
    const kill = vi.spyOn(process, "kill").mockImplementation((pid, signal) => {
      if (signal === 0 || signal === undefined) probed.push(Math.abs(pid));
      return originalKill(pid, signal);
    });
    try {
      const dispositions = await claimNativeRestartRecoveries({
        db: f.db, controller: f.successor, restartKind: "hard", runIds: [f.runId], now: new Date(),
      });
      expect(dispositions).toEqual([
        { kind: "blocked", runId: f.runId, reason: "live_provider_process_identity_unverifiable" },
      ]);
      expect(probed).not.toContain(process.pid);
      const [coordinator] = await f.db.select().from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator).toMatchObject({
        phase: "terminal_failure",
        recoveryState: "blocked",
        leaseOwner: null,
        attempt: 0,
        failureCode: "native_restart_recovery_blocked",
        failureDetail: { reason: "live_provider_process_identity_unverifiable" },
      });
      const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(run).toMatchObject({ status: "failed", errorCode: "native_restart_recovery_blocked" });
      const [task] = await f.db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(task?.executionRunId).toBeNull();
    } finally {
      kill.mockRestore();
    }
  });

  it("control: a live provider PID in this process space refuses a second writer", async () => {
    const localStartedAt = await readProcessStartedAt(process.pid);
    expect(localStartedAt).toBeTruthy();
    const f = await seedAdoptedExit(currentProcessSpaceHash(), process.pid, localStartedAt!);
    const originalKill = process.kill.bind(process);
    const probed: number[] = [];
    const kill = vi.spyOn(process, "kill").mockImplementation((pid, signal) => {
      if (signal === 0 || signal === undefined) probed.push(Math.abs(pid));
      return originalKill(pid, signal);
    });
    try {
      const dispositions = await claimNativeRestartRecoveries({
        db: f.db, controller: f.successor, restartKind: "hard", runIds: [f.runId], now: new Date(),
      });
      expect(dispositions).toEqual([
        { kind: "blocked", runId: f.runId, reason: "live_provider_process_without_runner_authority" },
      ]);
      expect(probed).toContain(process.pid);
      const [coordinator] = await f.db.select().from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator).toMatchObject({
        phase: "terminal_failure",
        recoveryState: "blocked",
        leaseOwner: null,
        failureCode: "native_restart_recovery_blocked",
        failureDetail: { reason: "live_provider_process_without_runner_authority" },
      });
      const [task] = await f.db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(task?.executionRunId).toBeNull();
    } finally {
      kill.mockRestore();
    }
  });

  it("control: an absent provider PID in this process space takes ordinary admission", async () => {
    expect(() => process.kill(UNRELATED_LIVE_PID, 0)).toThrow();
    const f = await seedAdoptedExit(
      currentProcessSpaceHash(),
      UNRELATED_LIVE_PID,
      new Date(Date.now() - 600_000).toISOString(),
    );
    const dispositions = await claimNativeRestartRecoveries({
      db: f.db, controller: f.successor, restartKind: "hard", runIds: [f.runId], now: new Date(),
    });
    expect(dispositions).toEqual([{ kind: "ordinary_retry", runId: f.runId }]);
    const [coordinator] = await f.db.select().from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, f.runId));
    expect(coordinator).toMatchObject({ phase: "retryable_failure", attempt: 0, leaseOwner: null });
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({ status: "failed", errorCode: "native_runner_process_exited" });
  });
});
