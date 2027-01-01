// Fork: a controller reopening its own Pi attach must not replace a journal
// that another controller changed while the database read was in flight.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { completionContracts, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { captureLegacyDurablePrpCheckpoint, DurablePrpControlPlane, type DurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { migrateRunnerdStateRootForExecution, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

describeEmbeddedPostgres("resumed per-turn Pi attachment", () => {
  const fixture = nativeRestartFixture();
  it.each(["later drain", "new marker", "other turn", "other item", "existing drain", "new owner", "unchanged marker", "unchanged journal"])(
    "only restores an unchanged physical journal: %s", async change => {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const { db, runId, issueId, native } = await fixture.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId, environmentLeaseId } = native;
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Continue.", workspace: { id: runId, cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId, runtimeContext: nativeRuntimeContextFixture(), lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    const previous = randomUUID(), failureCode = "native_provider_process_crashed";
    const identity = { runnerInstanceId, environmentLeaseId, normalizedSessionId, runId: previous,
      turnId: `turn-${previous}`, itemId: `item-${previous}` };
    await db.insert(heartbeatRuns).values({ id: previous, companyId, agentId, nativeIssueId: issueId,
      nativeSessionId: normalizedSessionId, runnerInstanceId, driverKind: "pi_rpc", runtimeMode: "native",
      status: "failed", errorCode: failureCode, createdAt: new Date(Date.now() - 60_000), finishedAt: new Date(),
      runnerProfileJson: { sessionCheckpoint: { identity: { companyId, agentId, issueId, sessionId: normalizedSessionId, runId: previous },
        sessionId: "saved-thread", providerSessionId: "saved-thread", driverKind: "pi_rpc" } } });
    const binding = { companyId, issueId, runId: previous };
    await db.insert(nativeRunFinalizations).values({ ...binding, phase: "terminal_failure", failureCode });
    const root = scopedRunnerdStateRoot(execution), directory = join(root, "control-plane");
    await mkdir(directory, { mode: 0o700, recursive: true });
    const path = join(directory, "control-plane-state.json");
    const artifact = { version: "0.3.0", digest: `sha256:${"a".repeat(64)}` };
    const core = new DurablePrpControlPlane({ stateDirectory: directory, identity,
      expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
    try {
      const template = { provider: execution.provider, authorizedTools: {} };
      core.persistRunAttachTemplate(template);
      core.queueCommand("run.attach", template);
      const persist = (saved: DurablePrpCheckpoint) => db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, binding, saved));
      if (change.includes("marker") || change.startsWith("other")) {
        core.setCheckpointPersistence(persist);
        await core.flushCheckpoint();
      } else {
        await persist(captureLegacyDurablePrpCheckpoint(await readFile(path, "utf8"), identity, artifact));
      }
      if (change === "existing drain") core.queueCommand("runner.drain");
      if (change.startsWith("other")) {
        const field = change === "other turn" ? "turnId" : "itemId";
        const marker = JSON.parse(await readFile(path, "utf8"));
        marker.identity[field] = randomUUID();
        await writeFile(path, JSON.stringify(marker));
      }
      // Pause the database read to let a real controller change the file. In the
      // controls lock just one coordinator at a time: either must hold up the restore.
      const { result, expected } = await db.transaction(async tx => {
        if (change.startsWith("unchanged") || change === "new owner") {
          const locked = change === "unchanged journal" ? runId : previous;
          await tx.execute(sql`select run_id from native_run_finalizations where run_id = ${locked} for update`);
        } else await tx.execute(sql`lock table native_runner_checkpoints in access exclusive mode`);
        const [holder] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        const result = migrateRunnerdStateRootForExecution({ db, execution, allowLocalRecovery: false, allowVerifiedBackup: false,
          runnerExecutionTarget: { kind: "remote", transport: "sandbox", providerKey: "boat", remoteCwd: "/workspace",
            sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: randomUUID() } } })
          .then(() => "unexpected launch", (error: Error) => error.message);
        let ended = false;
        void result.then(() => { ended = true; });
        await waitForCondition("projection blocked by the other controller", async () => ended ||
          (await db.execute(sql`select 1 from pg_stat_activity
            where datname = current_database() and ${holder!.pid}::int = any(pg_blocking_pids(pid))`)).length > 0);
        expect(ended, "must wait for the other controller").toBe(false);
        if (change === "new owner") await tx.update(nativeRunFinalizations)
          .set({ leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 60_000) })
          .where(eq(nativeRunFinalizations.runId, previous));
        if (change === "later drain") core.queueCommand("runner.drain");
        if (change === "new marker") await writeFile(path, JSON.stringify({
          schema: "paperclip.runner.external-control-plane-state.v1", identity: { ...identity, runId } }));
        return { result, expected: await readFile(path, "utf8") };
      });
      const outcome = await result;
      const after = await readFile(path, "utf8");
      if (change.startsWith("unchanged")) {
        // No remote reader was provided. Only the unchanged journal reaches that next gate.
        expect(outcome).toBe("native_controller_recovery_dependency_unavailable:runner_state_reader");
        expect(JSON.parse(after).commands.map((c: { type: string }) => c.type)).toEqual(["run.attach"]);
      } else {
        expect(after === expected, "keep the newest bytes").toBe(true);
        const reason = change === "new owner" ? "source_changed" : change.startsWith("other") ? "prior_identity" : "journal_changed";
        expect(outcome).toBe("native_runner_checkpoint_projection_held:" + reason);
      }
    } finally { await core.stop(); }
  }, 60_000);
});
