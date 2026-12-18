import { createHash, randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, piCustodyDebts,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { releasableRetainedOrphanCondition, settleRetainedOrphanSandbox } from "../services/environment-retained-orphan-settlement.js";
import { environmentService } from "../services/environments.js";
import { ORPHANED_SANDBOX_RECOVERY_KEY } from "../services/sandbox-stop-and-retain.js";

// The stopped orphan and its retention deadline are real DB rows, as in environment-retained-orphan-sandbox.test.ts.
// Only history knows the bytes. A separate debt survives stale lease metadata and retirement of an older generation.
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

  async function stoppedBox(state: "reservation" | "equal" | "older" | "unknown" | "not_pi", reusable = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID();
    const runId = randomUUID(), leaseId = randomUUID(), sessionId = randomUUID(), box = `bx_${leaseId.slice(0, 8)}`;
    const stoppedAt = new Date(Date.now() - 3_600_000), finishedAt = new Date(stoppedAt.getTime() - 41 * 60_000);
    const provider = "boat", pluginId = randomUUID(), driverKind = state === "not_pi" ? "codex" : "pi_rpc";
    const generation = randomUUID(), snapshotId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "History", issuePrefix: `H${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: { provider } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Finished task", status: "done" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, agentId, runtimeMode: "native", driverKind,
      nativeSessionId: randomUUID(), sessionIdAfter: sessionId, status: state === "equal" || state === "older" ? "succeeded" : "failed", finishedAt,
      createdAt: new Date(finishedAt.getTime() - 60_000), ...(state === "reservation" ? { errorCode: "native_provider_terminal_failed",
        error: "runner_process_termination_unconfirmed: runnerd process supervision failed: Boat command result_unconfirmed" } : {}) });
    const scope = { companyId, box, leaseId, generation, runIds: [runId] };
    const file = Buffer.alloc(267422, 97), end = state === "equal" ? file.length : 251375;
    file.write(`${JSON.stringify({ type: "session", id: sessionId, version: 3 })}\n`);
    const session = { agentId, sessionId, end, throughSha256: sha(file.subarray(0, end)),
      ...(state === "older" ? { receiptVersionId: randomUUID(), committedAt: new Date(finishedAt.getTime() - 5_000).toISOString() } : {}),
      ...(state === "reservation" ? { reservations: [{ runId, part: 15, end: file.length, throughSha256: sha(file) }] } : {}) };
    if (state === "reservation" || state === "equal") await db.insert(piCustodyDebts).values({
      companyId, provider, providerLeaseId: box, leaseId, epoch: generation, status: state === "equal" ? "covered" : "open",
      evidence: { ...scope, sessions: [session], ...(state === "equal" ? { covered: true,
        pin: { snapshotId, stoppedAt: stoppedAt.toISOString() } } : {}) },
    });
    const receipt = { companyId, runId, leaseId, provider, providerLeaseId: box, confirmedAt: stoppedAt.toISOString() };
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider, providerLeaseId: box, leasePolicy: reusable ? "reuse_by_environment" : "ephemeral", status: "released",
      acquiredAt: new Date(finishedAt.getTime() - 60_000), releasedAt: stoppedAt, expiresAt: stoppedAt, cleanupStatus: "success",
      metadata: { agentId, provider, pluginId, sandboxProviderPlugin: true,
        [ORPHANED_SANDBOX_RECOVERY_KEY]: { recoveredOrphanedRunLease: true, ownerProof: "pid_dead", runId },
        remoteExecutionTermination: { ...receipt, schema: "paperclip.remote-termination.v1", state: "stopped" },
        sandboxStopAndRetainReceipt: { ...receipt, schema: "paperclip.sandbox-stop-and-retain-receipt.v1", requestId: randomUUID(),
          method: "environmentStopLease", pluginId } } });
    const debt = async () => (await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, companyId),
      eq(piCustodyDebts.providerLeaseId, box))))[0];
    const read = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]!;
    const settle = () => settleRetainedOrphanSandbox(db, { recordId: leaseId, companyId, issueId, runId,
      owner: { kind: "none" }, updatedAt: stoppedAt }, { now: new Date(), proof: { verdict: "gone", reason: "provider_stopped" } });
    return { ...scope, environmentId, issueId, agentId, runId, session, read, debt, settle, finishedAt };
  }

  it("never-OK: expiry cannot release the stopped box with a reserved but unsealed tail", async () => {
    const f = await stoppedBox("reservation");
    const listed = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.id, f.leaseId), releasableRetainedOrphanCondition()));
    const result = await f.settle(); // a worker that selected the lease before the hold was recorded
    const lease = await f.read();
    expect({ listed: listed.length, settled: result.settled, status: lease.status, cleanup: lease.cleanupStatus })
      .toEqual({ listed: 0, settled: false, status: "released", cleanup: "success" });
    expect(await f.debt()).toMatchObject({ status: "open", evidence: { sessions: [f.session] } });
  });

  it("never-OK: a Pi run with no history evidence is held rather than treated as a box without Pi", async () => {
    const f = await stoppedBox("unknown");
    await f.settle();
    expect((await f.read()).status).toBe("released");
    expect(await f.debt()).toMatchObject({ status: "open", companyId: f.companyId, providerLeaseId: f.box,
      leaseId: f.leaseId, evidence: { runIds: f.runIds } });
  });

  it("never-OK: a later admitted turn invalidates an older finish even when no new part reached history", async () => {
    const f = await stoppedBox("older");
    // The first turn sealed. The same run admitted another turn before it ended. No source or receipt for it exists.
    const event = { companyId: f.companyId, runId: f.runId, agentId: f.agentId };
    await db.insert(heartbeatRunEvents).values([
      { ...event, seq: 1, eventType: "turn.completed", sourceEventId: `${f.runId}:1`, createdAt: new Date(f.session.committedAt!) },
      { ...event, seq: 2, eventType: "turn.started", sourceEventId: `${f.runId}:2`, createdAt: new Date(f.finishedAt.getTime() - 1_000) },
    ]);
    const result = await f.settle();
    const lease = await f.read();
    expect({ settled: result.settled, status: lease.status, debt: await f.debt() })
      .toMatchObject({ settled: false, status: "released", debt: { status: "open", evidence: { runIds: f.runIds } } });
  });

  it.each(["equal", "not_pi"] as const)("releases a stopped box with frozen equality evidence or no Pi runs: %s", async state => {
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
