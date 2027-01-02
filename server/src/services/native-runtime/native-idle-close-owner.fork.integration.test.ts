import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createRequire } from "node:module";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { completionContracts, controllerInstances, createDb, environmentLeases, environments, heartbeatRunEvents,
  heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { proveControllerInstance, registerControllerInstanceDb, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { deferNativeControllerRecovery } from "./native-controller-recovery.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { assertNativeHarnessBackupOwner, nativeHarnessBackupOwner } from "./native-harness-backup-storage.js";
import { loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { claimNativeRestartRecoveries, recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { currentSameRunResumeClaim } from "./same-run-resume-disposition.js";

describeEmbeddedPostgres("settled warm owner's idle close", () => {
  const environment = nativeRestartFixture();
  afterEach(() => { vi.unstubAllEnvs(); resetControllerInstanceLeaseForTests(); });

  /** A second server process, 20 seconds behind this one, that holds no session. */
  async function absentOwner() {
    const child = fork(join(import.meta.dirname, "../../__tests__/fixtures/absent-warm-owner.fork.ts"), {
      execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { ...process.env, DATABASE_URL: environment.current.temporary.connectionString, CLOCK_BEHIND_MS: "20000" } });
    const [{ bootId }] = await once(child, "message") as [{ bootId: string }];
    return { bootId, ask: (owner: { companyId: string; runId: string }) => { child.send(owner); return once(child, "message"); },
      stop: async () => { const exit = once(child, "exit"); child.disconnect(); await exit; } };
  }

  it.each([["no mark", "close"], ["boot only", "stop"], ["boot and run", "fence"],
    ["boot and run", "absence"], ["boot only", "deadline"],
    // The follow-up carries the process number of the run before it, as it does until its wait is recorded.
    ["no mark, number carried over", "close"], ["no mark", "answer of a server whose clock is behind"],
    ["no mark, wait recorded", "answer of a server whose clock is behind"]] as const)(
    "keeps a borrowed sandbox while the expired owner renews (%s) until %s", async (mark, end) => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "false");
      const { companyId, agentId, temporary } = environment.current;
      const { db, issueId, runId } = await environment.seedRun(randomUUID());
      const owner = end === "answer of a server whose clock is behind" ? await absentOwner() : null;
      const bootId = owner?.bootId ?? randomUUID(), environmentId = randomUUID(), providerLeaseId = randomUUID();
      const borrower = randomUUID(), leaseId = randomUUID();
      const past = new Date(0), since = new Date(Date.now() - WARM_CLOSE_HOLD_MS / 2).toISOString();
      // Only of a run that is recorded as waiting does the release ask first whether that server lives.
      const waits = mark === "no mark, wait recorded", until = waits ? new Date(Date.now() + 60_000) : past;
      if (waits) registerControllerInstanceDb(db);
      await db.insert(controllerInstances).values({ bootId, processSpace: "peer", pid: 1,
        leaseExpiresAt: until, dispatchingAt: past, dispatchLeaseExpiresAt: until });
      await db.update(nativeRunFinalizations).set({ controllerBootId: bootId, phase: "committed",
        ...(waits ? { controllerPid: 1, controllerHostHash: "peer" } : {}) }).where(eq(nativeRunFinalizations.runId, runId));
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: past, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.started" });
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      await db.insert(heartbeatRuns).values({ companyId, agentId, id: borrower, status: "cancelled", finishedAt: new Date(),
        invocationSource: "assignment", contextSnapshot: { issueId } });
      if (mark === "no mark, number carried over") {
        const process = { processPid: 4242, processGroupId: 4242, processStartedAt: past };
        const [first] = await db.update(heartbeatRuns).set(process).where(eq(heartbeatRuns.id, runId)).returning();
        await db.update(heartbeatRuns).set({ ...process, runtimeMode: "native", nativeSessionId: first!.nativeSessionId, startedAt: new Date() })
          .where(eq(heartbeatRuns.id, borrower));
      }
      if (waits) {
        const [owned] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        await db.update(heartbeatRuns).set({ nativeIssueId: issueId }).where(eq(heartbeatRuns.id, borrower));
        await db.insert(nativeRunFinalizations).values({ ...owned!, runId: borrower, controllerBootId: null, phase: "retryable_failure",
          failureDetail: { waitingForOwner: { runId, controllerBootId: bootId, since: new Date().toISOString() } } });
      }
      await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
      const box = { companyId, issueId, environmentId, provider: "test-only", providerLeaseId, leasePolicy: "reuse_by_environment" };
      const owed = { leaseId, since, failedCloses: 0, borrowedCloseBootId: bootId,
        ...(mark === "boot and run" ? { borrowedCloseRunId: runId } : {}) };
      await db.insert(environmentLeases).values([
        { ...box, heartbeatRunId: runId, status: "released", createdAt: past, metadata: { warmSandboxIdleTimeoutMs: WARM_CLOSE_HOLD_MS } },
        { ...box, heartbeatRunId: borrower, id: leaseId, metadata: { driver: "sandbox", pluginId: randomUUID(), agentId,
          ...(mark.startsWith("no mark") ? {} : { warmCloseOwed: owed }) } },
      ]);
      const runtime = environmentRuntimeService(db), peer = createDb(temporary.connectionString, { maxConnections: 1 });
      const target = eq(environmentLeases.id, leaseId);
      const lease = async () => (await db.select().from(environmentLeases).where(target))[0]!;
      const proof = () => proveControllerInstance(db, bootId, past, { readOnly: true });
      const errors: unknown[] = [];
      let releasing!: Promise<void>;
      let finished = false;
      await peer.transaction(async tx => {
        // The release reads expiry, but any write to the borrower must wait for renewal to commit.
        await tx.select().from(environmentLeases).where(target).for("update");
        await tx.update(controllerInstances).set({ dispatchLeaseExpiresAt: new Date(Date.now() + 60_000) })
          .where(eq(controllerInstances.bootId, bootId));
        expect(await proof()).toBe(waits ? "live" : "expired");
        releasing = runtime.releaseRunLeases(borrower, "expired", (_, error) => errors.push(error))
          .then(() => { finished = true; }, error => { errors.push(error); finished = true; });
        await expect.poll(async () => finished || (await tx.execute(sql`select 1 from pg_locks
          where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length > 0, { timeout: 10_000 }).toBe(true);
      });
      await releasing;
      expect(await proof()).toBe("live");
      const held = await lease();
      expect(held.status).toBe("active");
      expect(held.metadata?.sandboxStopAndRetain).toBeUndefined();
      expect(errors).toEqual([]);
      if (mark.startsWith("no mark")) {
        expect(held.metadata?.warmCloseOwed).toMatchObject({ leaseId, borrowedCloseBootId: bootId, borrowedCloseRunId: runId });
      } else expect(held.metadata?.warmCloseOwed).toEqual(owed);

      if (end === "close") await recordWarmSessionOwnerClosed(db, { companyId, runId, controllerBootId: bootId });
      if (end === "stop" || end === "fence") await db.update(controllerInstances)
        .set(end === "stop" ? { stoppedAt: new Date() } : { fencedAt: new Date() }).where(eq(controllerInstances.bootId, bootId));
      if (end === "absence" || end === "deadline") {
        const change = end === "absence" ? { ownerAbsentAt: new Date().toISOString() } : { since: past.toISOString() };
        await db.update(environmentLeases).set({ metadata: { ...held.metadata, warmCloseOwed: { ...owed, ...change } } }).where(target);
      }
      if (owner) {
        // An answer to an earlier hold of this sandbox comes too late: meanwhile the hold is a new one.
        const mark = held.metadata!.warmCloseOwed as { since: string }, earlier = { ...mark, since: past.toISOString() };
        const hold = (warmCloseOwed: object) => ({ metadata: { ...held.metadata, warmCloseOwed } });
        await db.update(environmentLeases).set(hold(earlier)).where(target);
        const answered = await peer.transaction(async tx => {
          await tx.select().from(environmentLeases).where(target).for("update");
          const answer = owner.ask({ companyId, runId });
          await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
            where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length, { timeout: 10_000 }).toBeGreaterThan(0);
          await tx.update(environmentLeases).set(hold(mark)).where(target);
          return { answer };
        });
        await answered.answer;
        await runtime.releaseRunLeases(borrower, "expired");
        expect((await lease())).toMatchObject({ status: "active", metadata: { warmCloseOwed: mark } });
        expect((await lease()).metadata!.warmCloseOwed).not.toHaveProperty("ownerAbsentAt");

        await owner.ask({ companyId, runId });
        await owner.stop();
        const { ownerAbsentAt } = (await lease()).metadata!.warmCloseOwed as { ownerAbsentAt: string };
        expect(Date.parse(ownerAbsentAt), "by its own clock it answered before it was asked").toBeLessThan(Date.parse(mark.since));
      }
      // No provider installed: observe the durable intent, not a successful provider stop.
      await runtime.releaseRunLeases(borrower, "expired");
      expect(await lease()).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: { runId: borrower, leaseId, providerLeaseId } } });
    }, 30_000);

  // A peer waiting for this controller to close reclaims the wait. A restart scan may then
  // append its observation of the live peer without changing who owns either run.
  // After a turn that failed, the follow-up names the turn before it: an earlier run of the same conversation, on this controller.
  it.each(["idle", "first wait", "peer claim", "peer claim then restart scan",
    "first wait names the turn before", "peer claim then restart scan names the turn before",
    "names the turn before on another server", "names a later turn", "names a turn of another conversation",
    "stopped, names the turn before",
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
          // A person stopped the follow-up, and the task still points at it: it waits for nothing any more.
          if (scenario === "stopped, names the turn before") await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, id));
          else if (!scenario.startsWith("first wait")) {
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
          "stopped, names the turn before", "successor starting", "new work", "replaced",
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
