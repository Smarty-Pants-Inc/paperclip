import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { completionContracts, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { deferNativeControllerRecovery } from "./native-controller-recovery.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { assertNativeHarnessBackupOwner, nativeHarnessBackupOwner } from "./native-harness-backup-storage.js";
import { loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import { currentSameRunResumeClaim } from "./same-run-resume-disposition.js";

describeEmbeddedPostgres("settled warm owner's idle close", () => {
  const environment = nativeRestartFixture();
  afterEach(() => { vi.unstubAllEnvs(); });

  // A peer waiting for this controller to close reclaims the wait. A restart scan may then
  // append its observation of the live peer without changing who owns either run.
  // After a turn that failed, the follow-up names the turn before it: an earlier run of the same conversation, on this controller.
  it.each(["idle", "first wait", "peer claim", "peer claim then restart scan",
    "first wait names the turn before", "peer claim then restart scan names the turn before",
    "names the turn before on another server", "names a later turn", "names a turn of another conversation",
    "stopped, names the turn before", "stopped after it opened the session", "stopped after its turn was dispatched",
    "other owner", "successor starting", "new work", "replaced",
    "peer generation lost", "peer lease expired", "producer lost after scan", "unnamed wait after scan"] as const)(
    "allows only close commands while an untouched follow-up waits for this owner: %s", async scenario => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      const { companyId, agentId, runtimeRoot } = environment.current;
      const fixture = await environment.seedRun(randomUUID());
      const { runId, issueId, db, native } = fixture;
      const binding = { companyId, issueId, runId };
      const bootId = randomUUID();
      const identity = environment.transportOptions(fixture, runtimeRoot).prpIdentity;
      const authority = new DurablePrpControlPlane({ identity, stateDirectory: join(runtimeRoot, runId, "control-plane"),
        expectedRunnerVersion: "warm", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      const predecessor = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
      const task = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
      try {
        await db.update(nativeRunFinalizations).set({ controllerBootId: bootId, controllerGeneration: 1,
          leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 60_000) }).where(predecessor);
        const backupOwner = await nativeHarnessBackupOwner(db, { ...binding, bootId });
        await registerNativeRunnerCheckpoint({ db, binding, bootId, authority });
        const [issue] = await db.select().from(issues).where(task);
        const [contract] = await db.select().from(completionContracts).where(and(
          eq(completionContracts.companyId, companyId), eq(completionContracts.issueId, issueId)));
        const profile = (id: string) => ({
          nativeExecutionInput: buildNativeExecutionInput({ companyId, agentId, runId: id, issue: issue!,
            provider: "pi_rpc", model: "example/model", taskPrompt: "Continue the task.",
            workspace: { id: issueId, cwd: runtimeRoot, repoRef: null, repoUrl: null, branchName: null },
            normalizedSessionId: native.normalizedSessionId, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
            runtimeContext: nativeRuntimeContextFixture(), completionContract: { id: contract!.id, sha256: contract!.canonicalSha256,
              schemaVersion: "paperclip.completion-contract.v1", contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
          }),
          sessionCheckpoint: { providerSessionId: "kept-session" },
        });
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runnerProfileJson: profile(runId) })
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        const resultId = randomUUID();
        await db.insert(nativeRunResults).values({ id: resultId, ...binding, turnId: identity.turnId,
          completionContractId: contract!.id, serverFingerprint: runId, schemaStatus: "accepted",
          resultJson: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done." },
          canonicalSha256: "a".repeat(64) });
        await db.update(nativeRunFinalizations).set({ phase: "committed", resultId, leaseOwner: null, leaseExpiresAt: null,
          ...(scenario === "replaced" ? { controllerGeneration: 2, controllerBootId: randomUUID() } : {}) }).where(predecessor);
        await db.update(issues).set({ executionRunId: null }).where(task);

        if (scenario !== "idle" && scenario !== "replaced") {
          const id = randomUUID();
          const named = scenario.includes("names") ? randomUUID() : runId;
          if (named !== runId) {
            const [source] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
            const startedAt = new Date((source!.startedAt ?? source!.createdAt).getTime() + (scenario === "names a later turn" ? 60_000 : -60_000));
            await db.insert(heartbeatRuns).values({ id: named, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded",
              invocationSource: "assignment", startedAt, finishedAt: startedAt,
              nativeSessionId: scenario === "names a turn of another conversation" ? randomUUID() : native.normalizedSessionId });
          }
          const waitingForOwner = scenario === "unnamed wait after scan" ? undefined
            : { runId: named, controllerBootId: ["other owner", "names the turn before on another server"].includes(scenario) ? randomUUID() : bootId };
          await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
            status: "running", invocationSource: "assignment", nativeSessionId: native.normalizedSessionId,
            runnerProfileJson: profile(id) });
          await db.update(issues).set({ executionRunId: id }).where(task);
          await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: id, phase: "observed" });
          await deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId: id,
            retryAt: new Date(), waitingForOwner });
          // A person stopped the follow-up, and the task still points at it: it waits for nothing any more. When it never had the session,
          // the save is still this owner's: refused, the owner could never close, and the next message would wait behind it.
          if (scenario.startsWith("stopped")) {
            if (scenario === "stopped after it opened the session") await db.insert(heartbeatRunEvents).values({ companyId, runId: id, agentId, seq: 1, eventType: "session.resumed" });
            await db.update(heartbeatRuns).set({ status: "cancelled",
              ...(scenario === "stopped after its turn was dispatched" ? { resultJson: { firstTurnDispatchCommitted: true } } : {}) }).where(eq(heartbeatRuns.id, id));
          } else if (!scenario.startsWith("first wait")) {
            const [claim] = await claimNativeSessionResumptions({ db, runnerInstanceId: "peer", runIds: [id] });
            expect(claim).toMatchObject({ runId: id, attempt: 0 });
            const scanned = scenario !== "peer claim" && scenario !== "new work";
            if (scanned) {
              const [disposition] = await claimNativeRestartRecoveries({ db, runIds: [id], restartKind: "hard" });
              expect(disposition).toMatchObject({ kind: "awaiting_evidence" });
            }
            const [peerRow] = await db.select().from(nativeRunFinalizations)
              .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, id)));
            expect(peerRow).toMatchObject({ phase: "observed", leaseOwner: claim!.leaseOwner, controllerGeneration: 1 });
            expect(peerRow!.recoveryHistory.at(-1)?.disposition).toBe(scanned ? "awaiting_evidence" : "same_run_resume");
            expect(currentSameRunResumeClaim(peerRow!)).toMatchObject({ evidence: { waitingForOwner: waitingForOwner ?? null } });
            // The wait did not prove retirement. A live claim cannot outlast a change of
            // generation, and a restart observation cannot give the old writer back its run.
            const peer = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, id));
            if (scenario === "peer generation lost") {
              await db.update(nativeRunFinalizations).set({ controllerGeneration: 2, leaseOwner: randomUUID() }).where(peer);
            } else if (scenario === "peer lease expired") {
              await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(peer);
            } else if (scenario === "producer lost after scan") {
              const [moved] = await db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerGeneration: 2 })
                .where(predecessor).returning();
              expect(moved!.runnerRetirement).toBeNull();
              await expect(assertNativeHarnessBackupOwner(db, backupOwner)).rejects.toThrow("native_runner_checkpoint_owner_lost");
            }
            if (scenario === "successor starting") {
              await db.insert(heartbeatRunEvents).values({ companyId, runId: id, agentId, seq: 1, eventType: PROCESS_START_REQUESTED });
            }
          }
        }

        const before = (await loadNativeRunnerCheckpoint(db, binding))!;
        authority.queueCommand(scenario === "new work" ? "turn.start" : "runner.drain", {}, "idle-close");
        if (["other owner", "names the turn before on another server", "names a later turn", "names a turn of another conversation",
          "stopped after it opened the session", "stopped after its turn was dispatched", "successor starting", "new work", "replaced",
          "peer generation lost", "peer lease expired", "producer lost after scan", "unnamed wait after scan"].includes(scenario)) {
          await expect(authority.flushCheckpoint()).rejects.toThrow("native_runner_checkpoint_owner_lost");
          expect((await loadNativeRunnerCheckpoint(db, binding))!.records).toEqual(before.records);
          return;
        }
        await authority.flushCheckpoint();
        authority.queueCommand("runner.suspend", {}, "idle-suspend");
        await authority.flushCheckpoint();
        await assertNativeHarnessBackupOwner(db, backupOwner);
        const saved = (await loadNativeRunnerCheckpoint(db, binding))!;
        expect(saved.records.get("command:1")).toContain("runner.drain");
        expect(saved.records.get("command:2")).toContain("runner.suspend");
      } finally {
        await authority.stop();
      }
    });
});
