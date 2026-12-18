import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { completionContracts, environmentLeases, environments, heartbeatRuns, nativeRunFinalizations, piCustodyDebts } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { completingBackend } from "../../__tests__/helpers/completing-native-backend.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { NativeProviderTerminalFailure } from "../../vendor/paperclip-runner/index.js";
import { executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { piCustodyBlocksCleanupSql } from "../pi-custody-debts.js";

// Real executor and Runner event consumption, including onSession(null) in the failed turn's finally. Only the
// provider boundary is controlled. The cancellation callback reads the committed stop intent from another connection.
describeEmbeddedPostgres("Pi supervision lost before a result", () => {
  const environment = nativeRestartFixture();
  it.each(["unconfirmed", "runner exit", "warm successor", "rebound box"])("contains only the permanent owner after quarantine: %s", async cause => {
    const warm = cause === "warm successor" || cause === "rebound box";
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(`pi-stop-${randomUUID()}`);
    const { companyId, agentId, runtimeRoot } = environment.current;
    const leaseId = randomUUID(), providerLeaseId = `bx_${leaseId.slice(0, 8)}`, environmentId = randomUUID();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: randomUUID() },
      provider: { kind: "pi_rpc", model: "test/model" }, task: { identifier: "SUPERVISION", title: "Continue", description: null,
        prompt: "Continue this task.", workMode: "standard" }, workspace: { cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: warm ? { mode: "warm", idleTimeoutMs: 60_000 } : { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${leaseId}`, driver: "sandbox", config: { provider: "boat" } });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId,
      provider: "boat", providerLeaseId, status: "active", leasePolicy: "reuse_by_environment",
      metadata: { agentId, pluginId: randomUUID(), sandboxProviderPlugin: true } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, runId));
    if (warm) {
      const priorId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: priorId, companyId, agentId, issueId, status: "succeeded", runtimeMode: "native",
        driverKind: "pi_rpc", nativeIssueId: issueId, nativeSessionId: native.normalizedSessionId, finishedAt: new Date() });
      await db.insert(environmentLeases).values({ companyId, issueId, environmentId, heartbeatRunId: priorId, provider: "boat",
        providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment", releasedAt: new Date(), acquiredAt: new Date(Date.now() - 120_000) });
      // The second turn's authority uses the original workspace. Its current DB lease is a different identity.
      const identity = { ...execution.binding, runnerInstanceId: native.runnerInstanceId, normalizedSessionId: native.normalizedSessionId,
        environmentLeaseId: execution.binding.executionWorkspaceId, turnId: native.turnId, itemId: `item-${runId}` };
      const root = join(scopedRunnerdStateRoot(execution), "control-plane");
      await mkdir(root, { recursive: true, mode: 0o700 });
      await writeFile(join(root, "control-plane-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1",
        identity, commands: [{ status: "completed" }], committedEvents: [] }));
      const runner = join(scopedRunnerdStateRoot(execution), "runner");
      await mkdir(runner, { recursive: true, mode: 0o700 });
      await writeFile(join(runner, "runner-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.state.v1",
        ...identity, lifecycle: "suspended", nextSourceSeq: 2, ackedSourceSeq: 1, outbox: [] }));
    }
    const backend = completingBackend(db)(execution), open = backend.openSession.bind(backend);
    const order: string[] = [];
    const stop = async () => (await db.select({ status: environmentLeases.status, blocked: piCustodyBlocksCleanupSql() })
      .from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0];
    backend.openSession = async input => {
      const session = await open(input), events = session.events.bind(session);
      session.events = async function* (...args) {
        for await (const event of events(...args)) {
          yield event;
          if (event.eventType === "turn.started") {
            if (cause === "rebound box") await db.update(environmentLeases).set({ providerLeaseId: "bx_other" }).where(eq(environmentLeases.id, leaseId));
            const code = cause === "runner exit" ? "native_runner_process_exited" : "runner_process_termination_unconfirmed";
            throw new NativeProviderTerminalFailure("notification_transport_failed", false, `Notification transport failed closed: ${code}: supervisor lost`);
          }
        }
      };
      session.cancel = input => ({ cleanup: (async () => {
        if (input.failureCleanup) { order.push("failure-cleanup"); return; }
        const lease = await stop();
        order.push(lease?.status === "pending_cleanup" && lease.blocked ? "drain-before-stop" : "unsafe-cancel");
      })() });
      session.close = async () => { order.push("close"); };
      return session;
    };
    const failure = await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend, useRunnerd: warm,
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: runtimeRoot, environmentId, leaseId,
        providerKey: "boat", reusableLeaseConfigured: warm, sandboxLeaseAcquisition: { outcome: warm ? "resumed" : "created", providerLeaseId } } as never }).catch(error => error);
    if (!(failure instanceof NativeProviderTerminalFailure)) throw failure;
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [debt] = await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.leaseId, leaseId));
    if (cause === "unconfirmed" || cause === "warm successor") {
      expect(coordinator?.phase).toBe("terminal_failure");
      expect(debt).toMatchObject({ status: "open", evidence: { unquiesced_at_stop: true } });
      expect(order).toEqual(["failure-cleanup", "close", "drain-before-stop"]);
      expect(await stop()).toEqual({ status: "pending_cleanup", blocked: false });
    } else {
      expect(debt).toBeUndefined();
      expect(order).toEqual(["failure-cleanup", "close"]);
      expect((await stop())?.status).toBe("active");
    }
  }, 60_000);
});
