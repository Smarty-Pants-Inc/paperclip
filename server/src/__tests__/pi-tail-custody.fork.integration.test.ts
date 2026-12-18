import { createHash, randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, heartbeatRuns, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { releasableRetainedOrphanCondition, settleRetainedOrphanSandbox } from "../services/environment-retained-orphan-settlement.js";
import { environmentService } from "../services/environments.js";
import { ORPHANED_SANDBOX_RECOVERY_KEY } from "../services/sandbox-stop-and-retain.js";

// The stopped orphan and its retention deadline are real DB rows, as in environment-retained-orphan-sandbox.test.ts.
// Only the history service knows the file bytes. The lease records offsets, digests and references, never the file itself.
const support = await getEmbeddedPostgresTestSupport();
const sha = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");

describe.skipIf(!support.supported)("a stopped box keeps the only copy of Pi history until it is in custody", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("pi-tail-custody-");
    db = createDb(temporary.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  async function stoppedBox(state: "reservation" | "finish" | "unknown" | "not_pi", reusable = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID();
    const runId = randomUUID(), leaseId = randomUUID(), sessionId = randomUUID(), box = `bx_${leaseId.slice(0, 8)}`;
    const stoppedAt = new Date(Date.now() - 3_600_000), finishedAt = new Date(stoppedAt.getTime() - 41 * 60_000);
    const provider = "boat", pluginId = randomUUID(), driverKind = state === "not_pi" ? "codex" : "pi_rpc";
    await db.insert(companies).values({ id: companyId, name: "History", issuePrefix: `H${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: { provider } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Finished task", status: "done" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, agentId, runtimeMode: "native", driverKind,
      nativeSessionId: randomUUID(), sessionIdAfter: sessionId, status: state === "finish" ? "succeeded" : "failed", finishedAt,
      createdAt: new Date(finishedAt.getTime() - 60_000), ...(state === "reservation" ? { errorCode: "native_provider_terminal_failed",
        error: "runner_process_termination_unconfirmed: runnerd process supervision failed: Boat command result_unconfirmed" } : {}) });
    const scope = { companyId, box, leaseId, runIds: [runId] };
    const file = Buffer.alloc(267422, 97), end = state === "finish" ? file.length : 251375;
    file.write(`${JSON.stringify({ type: "session", id: sessionId, version: 3 })}\n`);
    const session = { agentId, sessionId, end, throughSha256: sha(file.subarray(0, end)),
      ...(state === "reservation" ? { reservations: [{ runId, part: 15, end: file.length, throughSha256: sha(file) }] } : {}) };
    const piCustodyDebt = { ...scope, status: state === "finish" ? "covered" : "open", sessions: [session],
      openedAt: stoppedAt.toISOString(), ...(state === "finish" ? { coveredAt: stoppedAt.toISOString(), evidence: {
        ...scope, covered: true, sessions: [session], finishedRunIds: [runId] } } : {}) };
    const receipt = { companyId, runId, leaseId, provider, providerLeaseId: box, confirmedAt: stoppedAt.toISOString() };
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider, providerLeaseId: box, leasePolicy: reusable ? "reuse_by_environment" : "ephemeral", status: "released",
      acquiredAt: new Date(finishedAt.getTime() - 60_000), releasedAt: stoppedAt, expiresAt: stoppedAt, cleanupStatus: "success",
      metadata: { agentId, provider, pluginId, sandboxProviderPlugin: true,
        [ORPHANED_SANDBOX_RECOVERY_KEY]: { recoveredOrphanedRunLease: true, ownerProof: "pid_dead", runId },
        remoteExecutionTermination: { ...receipt, schema: "paperclip.remote-termination.v1", state: "stopped" },
        sandboxStopAndRetainReceipt: { ...receipt, schema: "paperclip.sandbox-stop-and-retain-receipt.v1", requestId: randomUUID(),
          method: "environmentStopLease", pluginId }, ...(state === "reservation" || state === "finish" ? { piCustodyDebt } : {}) } });
    const read = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]!;
    const settle = () => settleRetainedOrphanSandbox(db, { recordId: leaseId, companyId, issueId, runId,
      owner: { kind: "none" }, updatedAt: stoppedAt }, { now: new Date(), proof: { verdict: "gone", reason: "provider_stopped" } });
    return { ...scope, environmentId, issueId, agentId, runId, session, read, settle };
  }

  it("never-OK: expiry cannot release the stopped box with a reserved but unsealed tail", async () => {
    const f = await stoppedBox("reservation");
    const listed = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.id, f.leaseId), releasableRetainedOrphanCondition()));
    const result = await f.settle(); // a worker that selected the lease before the hold was recorded
    const lease = await f.read();
    expect({ listed: listed.length, settled: result.settled, status: lease.status, cleanup: lease.cleanupStatus })
      .toEqual({ listed: 0, settled: false, status: "released", cleanup: "success" });
    expect(lease.metadata?.piCustodyDebt).toMatchObject({ status: "open", sessions: [f.session] });
  });

  it("never-OK: a Pi run with no history evidence is held rather than treated as a box without Pi", async () => {
    const f = await stoppedBox("unknown");
    await f.settle();
    expect(await f.read()).toMatchObject({ status: "released", metadata: { piCustodyDebt: {
      status: "open", companyId: f.companyId, box: f.box, leaseId: f.leaseId, runIds: f.runIds } } });
  });

  it.each(["finish", "not_pi"] as const)("releases a stopped box immediately: %s", async state => {
    const f = await stoppedBox(state);
    expect((await f.settle()).settled).toBe(true);
    expect(await f.read()).toMatchObject({ status: "pending_cleanup", failureReason: "retained_orphan_sandbox_released" });
  });

  it("never-OK: a handoff cannot retire a generation with uncovered bytes", async () => {
    const f = await stoppedBox("reservation", true);
    const successor = randomUUID();
    await db.insert(heartbeatRuns).values({ id: successor, companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, status: "queued" });
    const claim = environmentService(db).acquireLease({ companyId: f.companyId, issueId: f.issueId, environmentId: f.environmentId,
      heartbeatRunId: successor, replacesReusableLeaseId: f.leaseId, provider: "boat", providerLeaseId: f.box,
      leasePolicy: "reuse_by_environment", metadata: { agentId: f.agentId } });
    await expect(claim).rejects.toMatchObject({ status: 409 });
    expect((await f.read()).status).toBe("released");
    const [active] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, f.companyId), eq(environmentLeases.providerLeaseId, f.box), sql`${environmentLeases.status} = 'active'`));
    expect(active).toBeUndefined();
  });
});
