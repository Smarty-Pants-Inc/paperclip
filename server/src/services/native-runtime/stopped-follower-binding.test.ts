import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";
import { DurablePrpControlPlane, type DurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { restoreRemoteSuspendedRunnerCheckpoint } from "./native-session-executor.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The retained-sandbox read admits a follow-up stopped before its first turn only
// on its own complete journal and the Runner's own settled suspension.
suite("restore after a follow-up stopped before its first turn", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let scratch = "";
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("stopped-follower-binding-");
    db = createDb(temporary.connectionString);
    scratch = mkdtempSync(join(tmpdir(), "stopped-follower-binding-"));
  }, 60_000);
  afterAll(async () => { rmSync(scratch, { recursive: true, force: true }); await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  async function stoppedFollower(journal: boolean) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), prior = randomUUID();
    const sessionId = randomUUID(), environmentId = randomUUID();
    const identity = { runId, normalizedSessionId: sessionId, runnerInstanceId: randomUUID(), environmentLeaseId: randomUUID(),
      turnId: randomUUID(), itemId: randomUUID() };
    await db.insert(companies).values({ id: companyId, name: "Stop", issuePrefix: uniqueIssuePrefix("SF") });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat" });
    const nativeCancellation = { schema: "paperclip.native-cancellation.v1", companyId, issueId, runId, scope: "run",
      reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true, intentAuditId: "stop", acknowledgementAuditId: "ack" };
    await db.insert(heartbeatRuns).values({ id: prior, companyId, agentId, issueId, nativeIssueId: issueId, nativeSessionId: sessionId, status: "succeeded" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, nativeSessionId: sessionId,
      status: "cancelled", runtimeMode: "native", runnerInstanceId: identity.runnerInstanceId,
      resultJson: { nativeCancellation, cancelledByActorType: "user", cancelledByUserId: "board" },
      runnerProfileJson: { inheritedProcessIdentityRunId: prior, sessionCheckpoint: { identity: { runId, sessionId, companyId, agentId, issueId },
        providerSessionId: "thread", activeTurnId: null, terminalTurns: [], pendingRuntimeRequests: [], terminal: null, semanticResult: null } } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, attempt: 1, phase: "terminal_failure",
      failureCode: "native_retry_cancelled", recoveryState: "blocked" });
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "plugin" });
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, environmentId, status: "released",
      cleanupStatus: "success", provider: "boat", providerLeaseId: "same-sandbox", metadata: { remoteCwd: "/workspace" } });
    if (journal) {
      // The Stop's own journal: only the drain and the suspend.
      const core = new DurablePrpControlPlane({ stateDirectory: join(scratch, `core-${runId}`), identity,
        expectedRunnerVersion: "fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      let captured: DurablePrpCheckpoint | undefined;
      try {
        core.queueCommand("runner.drain", {}); core.queueCommand("runner.suspend", {});
        core.setCheckpointPersistence(async snapshot => { captured = snapshot; }); await core.flushCheckpoint();
        await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId }, captured!));
      } finally { await core.stop(); }
    }
    const execution = { binding: { companyId, agentId, issueId, runId: randomUUID(), executionWorkspaceId: randomUUID() },
      workspace: { access: "none" }, provider: { kind: "pi_rpc" },
      session: { normalizedSessionId: sessionId, driverKind: "pi_rpc", lifecyclePolicy: { mode: "warm" } } };
    return { companyId, agentId, runId, identity, environmentId, execution };
  }

  async function restore(f: Awaited<ReturnType<typeof stoppedFollower>>, event: string | null, lifecycle: string) {
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId));
    if (event) await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 1, eventType: event });
    const root = mkdtempSync(join(scratch, "root-")); mkdirSync(join(root, "control-plane"), { mode: 0o700 });
    writeFileSync(join(root, "control-plane", "control-plane-state.json"),
      JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v2", identity: f.identity, commands: [] }), { mode: 0o600 });
    let reads = 0;
    const target = { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", providerKey: "boat", environmentId: f.environmentId,
      leaseId: randomUUID(), sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "same-sandbox" },
      runner: { execute: async () => {
        reads++;
        const state = { ...f.identity, schema: "paperclip.runner.durable.state.v1", lifecycle, outbox: [], processedCommands: {}, lastControllerCommandSeq: 0 };
        return { exitCode: 0, timedOut: false, stdout: Buffer.from(JSON.stringify(state)).toString("base64"), stderr: "" };
      } } };
    let outcome = "returned";
    try { await restoreRemoteSuspendedRunnerCheckpoint({ db, execution: f.execution as never, runnerExecutionTarget: target as never }, root); }
    catch (error) { outcome = String(error); }
    const receipt = join(root, "plugin-runner-state.json");
    return { outcome, reads, receipt: existsSync(receipt) ? JSON.parse(readFileSync(receipt, "utf8")).lifecycle : null };
  }

  it("refuses a stopped follow-up with no journal, or with an accepted or started turn, before reading the Runner", async () => {
    const f = await stoppedFollower(false);
    for (const [event, lifecycle] of [[null, "suspended"], ["turn.accepted", "suspended"], ["turn.accepted", "ready"], ["turn.started", "suspended"]] as const) {
      expect(await restore(f, event, lifecycle), `${event} ${lifecycle}`)
        .toEqual({ outcome: "Error: native_controller_recovery_missing_evidence:retained_sandbox_binding", reads: 0, receipt: null });
    }
  }, 60_000);

  it("admits a stopped follow-up with only the Stop's journal only on the Runner's settled suspension", async () => {
    const f = await stoppedFollower(true);
    expect(await restore(f, null, "suspended")).toEqual({ outcome: "returned", reads: 1, receipt: "suspended" });
    // A live Runner is not left to warm adoption for this owner: no receipt, refused.
    expect(await restore(f, null, "ready"))
      .toEqual({ outcome: "Error: native_controller_recovery_missing_evidence:runner_not_settled", reads: 1, receipt: null });
    for (const event of ["turn.accepted", "turn.started"]) {
      expect(await restore(f, event, "suspended"), event)
        .toEqual({ outcome: "Error: native_controller_recovery_missing_evidence:retained_sandbox_binding", reads: 0, receipt: null });
    }
  }, 60_000);
});
