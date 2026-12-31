import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import {
  buildNativeExecutionWithCheckpoint,
  findNativeSessionResumeRun,
  NATIVE_TOOL_CONTRACT_FINGERPRINT,
  rebindNativeSessionCheckpoint,
} from "./native-session-resume.js";

const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID();
const previousRunId = randomUUID(), currentRunId = randomUUID(), normalizedSessionId = randomUUID();

function execution(runId: string) {
  return buildNativeExecutionInput({
    companyId, runId, agentId, normalizedSessionId, provider: "codex", taskPrompt: "Only the current turn",
    issue: { id: issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" },
    workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
    completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
    runtimeContext: nativeRuntimeContextFixture(),
  });
}

/** The session's last turn: a committed run with its provider session's checkpoint. */
function previousRun() {
  return {
    id: previousRunId, companyId, agentId, nativeSessionId: normalizedSessionId,
    runnerProfileJson: {
      nativeToolContractFingerprint: NATIVE_TOOL_CONTRACT_FINGERPRINT,
      nativeExecutionInput: execution(previousRunId),
      sessionCheckpoint: {
        backendKind: "runner", driverKind: "codex_app_server", sessionId: "provider-thread-123", providerSessionId: "provider-thread-123",
        cursor: "42", identity: { runId: previousRunId, sessionId: normalizedSessionId, companyId, issueId, agentId },
        semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
        terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
        activeTurnId: null, terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [],
        lineage: [{ threadId: "provider-thread-123" }],
      },
    },
  };
}

// Which run of a native session a person's next message resumes, when a later run of that session failed on a
// controller's lease before any provider work.
describe("resuming a native session past a later run that failed only on a controller lease", () => {
  // A later run of the session failed only on a controller's lease (its re-attachment found another run's Runner
  // lease) before any provider work. It still staged a checkpoint: a copy of the source's terminal and a cursor of
  // its own, and its dispatch was handed off. It ran nothing in the session, so a person's next message resumes the
  // last run that did, in the same session. Any provider work, a person's Stop, or another failure still stops it.
  it("resumes the last run that touched the session past a later run that failed only on a controller lease", async () => {
    const database = await startEmbeddedPostgresTestDatabase("paperclip-native-lease-failed-follower-");
    const db = createDb(database.connectionString);
    try {
      await db.insert(companies).values({ id: companyId, name: "Lease failed follower", issuePrefix: "NLF" });
      await db.insert(agents).values({ id: agentId, companyId, name: "Native runner" });
      await db.insert(issues).values({ id: issueId, companyId, title: "Keep answering the chat" });
      const at = (second: number) => new Date(Date.UTC(2026, 11, 7, 23, 0, second));
      // The session's last turn: committed.
      const source = previousRun();
      await db.insert(heartbeatRuns).values({ ...source, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        runnerInstanceId: randomUUID(), createdAt: at(0) });
      const leaseRunId = randomUUID();
      const staged = rebindNativeSessionCheckpoint({ previousRun: source, currentExecution: execution(leaseRunId) });
      expect(staged).not.toBeNull();
      await db.insert(heartbeatRuns).values({ id: leaseRunId, companyId, agentId, status: "failed",
        errorCode: "native_continuation_requires_reconciliation",
        error: "native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id",
        runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: normalizedSessionId, createdAt: at(2),
        usageJson: { budgetDispatch: { handedOffAt: at(3).toISOString() } },
        runnerProfileJson: { nativeToolContractFingerprint: NATIVE_TOOL_CONTRACT_FINGERPRINT, nativeExecutionInput: execution(leaseRunId),
          sessionCheckpoint: { ...staged, cursor: "57", terminal: source.runnerProfileJson.sessionCheckpoint.terminal } } });
      await db.insert(nativeRunFinalizations).values({ runId: leaseRunId, companyId, issueId, phase: "terminal_failure",
        failureCode: "native_continuation_requires_reconciliation", recoveryState: "blocked", resultId: null,
        controllerBootId: randomUUID(), controllerPid: 4242 });
      await db.insert(heartbeatRunEvents).values(["run.startup.reuse", "lifecycle", "native.recovery.transition", "error"]
        .map((eventType, index) => ({ companyId, agentId, runId: leaseRunId, seq: index + 1, eventType })));
      await db.insert(heartbeatRuns).values({ id: currentRunId, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, nativeSessionId: normalizedSessionId, createdAt: at(10), runnerProfileJson: {} });
      const selection = { companyId, agentId, issueId, normalizedSessionId, currentRunId, beforeCreatedAt: at(10) };
      const buildExecution = ({ normalizedSessionId: sessionId }: { normalizedSessionId: string; resumedSession: boolean }) => {
        const built = execution(currentRunId);
        built.session.normalizedSessionId = sessionId;
        return built;
      };

      const selected = await findNativeSessionResumeRun(db, selection);
      expect(selected?.id).toBe(previousRunId);
      expect(buildNativeExecutionWithCheckpoint({ previousRun: selected, normalizedSessionId, buildExecution }))
        .toMatchObject({ normalizedSessionId, checkpoint: { sessionId: "provider-thread-123", identity: { runId: currentRunId } } });

      // Fork: a copied, empty checkpoint does not settle its owner's recovery.
      for (const failure of [
        { errorCode: "native_continuation_requires_reconciliation", error: "native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id" },
        { errorCode: "native_session_interrupted", error: "Boat signed upload failed: the transfer was refused" },
      ]) {
        const rollback = new Error("next failure");
        await expect(db.transaction(async tx => {
          await tx.update(heartbeatRuns).set({ ...failure, runnerProfileJson: { nativeExecutionInput: execution(leaseRunId),
            sessionCheckpoint: { ...staged, cursor: null } } }).where(eq(heartbeatRuns.id, leaseRunId));
          for (const [phase, leaseOwner] of [["terminal_failure", randomUUID()], ["retryable_failure", null], ["terminal_failure", null]] as const) {
            await tx.update(nativeRunFinalizations).set({ phase, leaseOwner, failureCode: failure.errorCode })
              .where(eq(nativeRunFinalizations.runId, leaseRunId));
            const settled = !leaseOwner && phase === "terminal_failure";
            expect.soft((await findNativeSessionResumeRun(tx as unknown as typeof db, selection))?.id, `${failure.errorCode} ${phase} ${!!leaseOwner}`)
              .toBe(settled ? previousRunId : leaseRunId);
          }
          // Fork: a recorded resume outweighs an inherited, empty checkpoint.
          await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId: leaseRunId, seq: 9, eventType: "session.resumed" });
          expect.soft((await findNativeSessionResumeRun(tx as unknown as typeof db, selection))?.id, failure.errorCode).toBe(leaseRunId);
          throw rollback;
        })).rejects.toBe(rollback);
      }

      // Not a lease failure: the run stays the barrier.
      await db.update(heartbeatRuns).set({ error: "native session interrupted" }).where(eq(heartbeatRuns.id, leaseRunId));
      expect((await findNativeSessionResumeRun(db, selection))?.id).toBe(leaseRunId);
      // A person's Stop of it: the barrier.
      await db.update(heartbeatRuns).set({ status: "cancelled",
        error: "native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id",
        resultJson: { cancelledByActorType: "user" } }).where(eq(heartbeatRuns.id, leaseRunId));
      expect((await findNativeSessionResumeRun(db, selection))?.id).toBe(leaseRunId);
      // Provider work in it: the barrier.
      await db.update(heartbeatRuns).set({ status: "failed", resultJson: null }).where(eq(heartbeatRuns.id, leaseRunId));
      expect((await findNativeSessionResumeRun(db, selection))?.id).toBe(previousRunId);
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: leaseRunId, seq: 10, eventType: "turn.started" });
      expect((await findNativeSessionResumeRun(db, selection))?.id).toBe(leaseRunId);
    } finally {
      await database.cleanup();
    }
  }, 60_000);
});
