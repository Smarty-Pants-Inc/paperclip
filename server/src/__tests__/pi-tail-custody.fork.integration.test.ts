import { createHash, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, piCustodyDebts,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { releasableRetainedOrphanCondition, settleRetainedOrphanSandbox } from "../services/environment-retained-orphan-settlement.js";
import { environmentService } from "../services/environments.js";
import { ORPHANED_SANDBOX_RECOVERY_KEY, settleStopOnlyCleanup } from "../services/sandbox-stop-and-retain.js";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";
import { withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { containUnsupervisedPi } from "../services/pi-custody-containment.js";
import { assertPiCommandOwner, fencePiCandidate, holdPiCustody, pendingPiEpoch, piCustodyBlocksCleanupSql,
  reservePiResume, waivePiCustody } from "../services/pi-custody-debts.js";
import { recoveredCleanupFirstAttemptSql } from "../services/environment-cleanup-state.js";
import { sweepPiCustody } from "../services/pi-custody-worker.js";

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

  it.each([["codex_app_server", "codex"], ["opencode_server", "opencode"], ["acpx_runtime", "acpx"],
    ["cursor_cloud_api", "cursor_cloud"], ["claude_managed_agents_api", "claude_managed"], ["aws_agentcore_harness_api", "aws_agentcore"],
    ["openai_dot_mcp", "openai_dot"], ["grok_bot_mcp", "grok_bot"], ["muse_external", "muse"]])(
    "never-OK: a positively identified %s box is not left behind", async (driverKind, kind) => {
      const f = await stoppedBox("not_pi");
      await db.update(heartbeatRuns).set({ driverKind, runnerProfileJson: { nativeExecutionInput: { provider: { kind } } } })
        .where(eq(heartbeatRuns.id, f.runId));
      expect((await f.settle()).settled).toBe(true);
      expect(await f.debt()).toBeUndefined();
    });

  it.each(["pi", "claude"])("never-OK: the ACPX agent determines whether it can carry Pi history: %s", async agent => {
    const f = await stoppedBox("not_pi");
    await db.update(heartbeatRuns).set({ driverKind: "acpx_runtime", runnerProfileJson: {
      nativeExecutionInput: { provider: { kind: "acpx", agent } } } }).where(eq(heartbeatRuns.id, f.runId));
    expect((await f.settle()).settled).toBe(agent !== "pi");
    if (agent === "pi") expect(await f.debt()).toMatchObject({ status: "open", evidence: { unknown: true } });
    else expect(await f.debt()).toBeUndefined();
  });

  it.each(["unknown", "mixed"])("never-OK: a non-Pi last owner cannot clear an %s box", async scenario => {
    const f = await stoppedBox("not_pi");
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      runtimeMode: "native", nativeSessionId: randomUUID(), status: "succeeded", finishedAt: new Date(),
      driverKind: scenario === "mixed" ? "pi_rpc" : "codex_app_server",
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: scenario === "mixed" ? "pi_rpc" : "unknown" } } } });
    await db.insert(environmentLeases).values({ companyId: f.companyId, environmentId: f.environmentId, heartbeatRunId: id,
      provider: "boat", providerLeaseId: f.box, status: "expired", acquiredAt: new Date(f.finishedAt.getTime() - 120_000) });
    expect((await f.settle()).settled).toBe(false);
    expect(await f.debt()).toMatchObject({ status: "open", evidence: scenario === "mixed" ? { runIds: [id] } : { unknown: true } });
  });

  it("never-OK: a failed close admits only an immediate stop and no late attempt can attach a stop", async () => {
    const f = await stoppedBox("unknown", true);
    await db.update(environmentLeases).set({ status: "active", cleanupStatus: null, releasedAt: null,
      metadata: { pluginId: randomUUID(), agentId: f.agentId, sandboxProviderPlugin: true } }).where(eq(environmentLeases.id, f.leaseId));
    const owner = { companyId: f.companyId, runId: f.runId, leaseId: f.leaseId, providerLeaseId: f.box };
    expect(await db.transaction(tx => containUnsupervisedPi(tx as unknown as typeof db, { ...owner, runId: randomUUID() }, "failed"))).toBeNull();
    expect(await f.debt()).toBeUndefined();
    await db.transaction(tx => containUnsupervisedPi(tx as unknown as typeof db, owner, "failed"));
    const stop = await f.read(), attemptId = String(stop.metadata?.pendingCleanupAttemptId);
    expect(stop).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: { runId: f.runId, providerLeaseId: f.box } } });
    const eligible = () => db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.id, f.leaseId),
      recoveredCleanupFirstAttemptSql(), sql`not ${piCustodyBlocksCleanupSql()}`));
    expect((await f.debt())?.evidence.runnerClose).toBe("failed");
    expect(await eligible()).toHaveLength(1);
    const receipt = { providerLeaseId: f.box, state: "stopped", dispatchedAt: new Date().toISOString(), stopOperationId: `stop_${randomUUID()}` };
    await settleStopOnlyCleanup(db, stop, { attemptId: randomUUID(), receipt });
    expect((await f.debt())?.evidence.stopOperationId).toBeUndefined();
    await settleStopOnlyCleanup(db, stop, { attemptId, receipt });
    expect(await f.debt()).toMatchObject({ status: "open", evidence: { unquiesced_at_stop: true, stopOperationId: receipt.stopOperationId } });
    const stopped = await f.read();
    expect(stopped.metadata?.remoteExecutionTermination).not.toHaveProperty("stopOperationId");
    await expect(assertPiCommandOwner(db, stopped)).rejects.toMatchObject({ status: 409 });
    // A receipt never proves the previous process exited. Even verified bytes do not allow a same-machine restart.
    await db.update(piCustodyDebts).set({ status: "covered" }).where(eq(piCustodyDebts.leaseId, f.leaseId));
    const refusal = await reservePiResume(db, stopped).catch(error => error);
    expect(refusal).toMatchObject({ status: 409 });
    expect(refusal.message).toContain("recovery needs a frozen copy");
    const [maintenance] = await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.epoch, pendingPiEpoch(refusal)!));
    expect(maintenance).toMatchObject({ status: "open", evidence: { reason: "custody_workspace_frozen_copy_required" } });
    // Waiving retention is not permission to start the suspended writer. A subsequent explicit recovery needs
    // a new visible wait on an open epoch, not a plain conflict or the cleared epoch.
    expect(await waivePiCustody(db, maintenance!.epoch, "test-admin", "test-waiver", f.companyId)).toBe(true);
    const retryEpoch = await reservePiResume(db, stopped).then(() => undefined, pendingPiEpoch);
    expect(retryEpoch).toBeTruthy();
    expect(retryEpoch).not.toBe(maintenance!.epoch);
    const [wait] = await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.epoch, retryEpoch!));
    expect(wait).toMatchObject({ status: "open", evidence: { unquiesced_at_stop: true } });
    expect(await environmentService(db).listLeases(f.environmentId, { reusableForRunId: randomUUID() })).toHaveLength(0);
  });

  it("never-OK: an unsupported provider never reaches Boat or implicitly clears custody", async () => {
    const f = await stoppedBox("reservation");
    await db.update(environmentLeases).set({ provider: "other" }).where(eq(environmentLeases.id, f.leaseId));
    await db.update(piCustodyDebts).set({ provider: "other" }).where(eq(piCustodyDebts.epoch, f.generation));
    await sweepPiCustody(db);
    expect(await f.debt()).toMatchObject({ status: "open", evidence: { reason: "custody_provider_unsupported" } });
  });

  it.each(["stale", "wrong company", "untrusted reason", "exhausted", "current", "matching cuts", "conflicting seal", "conflicting cuts", "conflicting full"])(
    "never-OK: only current scoped pin evidence can advance a debt: %s", async scenario => {
      const f = await stoppedBox("older"), { companyId, runId, agentId, box, leaseId, runIds } = f;
      const turn = f.finishedAt.getTime() - 1000;
      // The recorded admission owns sequence 1, as in the append service.
      await db.update(heartbeatRuns).set({ nextEventSeq: 2 }).where(eq(heartbeatRuns.id, runId));
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.started",
        sourceEventId: `${runId}:turn`, createdAt: new Date(turn) });
      await f.settle();
      const initial = (await f.debt())!, generation = initial.epoch, serviceKey = randomUUID();
      const foreign = randomUUID(), stopOperationId = `stop_${randomUUID()}`;
      const time = (delta: number) => new Date(turn + delta).toISOString();
      const pin = { sandboxId: box, stopOperationId, generation: 1, snapshotId: randomUUID(), requestedAt: time(-500),
        completedAt: time(scenario === "stale" ? -100 : 500), stoppedAt: time(543) };
      const debtId = createHash("sha256").update(JSON.stringify([companyId, box, leaseId, generation])).digest("hex");
      const scope = { companyId, box, leaseId, runIds, generation, debtId };
      const checkOffsets = scenario === "matching cuts" || scenario.startsWith("conflicting");
      let echoed = false;
      const bytes = Buffer.from("abcd"), two = sha(bytes.subarray(0, 2)), three = sha(bytes.subarray(0, 3));
      const session = { agentId, sessionId: f.session.sessionId, end: 2, throughSha256: two, bytes: 4, sha256: sha(bytes),
        archiveVersionId: randomUUID(), receiptVersionId: randomUUID(), payloadVersionId: randomUUID(), reservations: [
          { runId, part: 2, end: 2, throughSha256: scenario === "conflicting seal" ? sha(Buffer.from("zz")) : two },
          { runId, part: 3, end: 3, throughSha256: three },
          { runId, part: 4, end: 3, throughSha256: scenario === "conflicting cuts" ? sha(Buffer.from("zzz")) : three },
          { runId, part: 5, end: 4, throughSha256: scenario === "conflicting full" ? sha(Buffer.from("zzzz")) : sha(bytes) },
        ] };
      await db.update(piCustodyDebts).set({ evidence: { ...initial.evidence, stopOperationId, dispatchedAt: time(-600) },
        ...(scenario === "exhausted" ? { createdAt: new Date(Date.now() - 2 * 86400_000) } : {}) })
        .where(eq(piCustodyDebts.epoch, generation));
      const endpoint = createServer((request, response) => {
        request.resume();
        const result = request.method === "POST" ? { generation, debtId } : echoed
          ? { ...scope, pin, state: "covered", covered: true, sessions: [session] } : scenario === "untrusted reason" || scenario === "exhausted"
          ? { ...scope, state: "held", reason: scenario === "untrusted reason" ? "arbitrary_remote_value" : "custody_beyond_eof" }
          : { ...scope, state: "pinned", pin, ...(scenario === "wrong company" ? { companyId: foreign } : {}) };
        response.writeHead(request.method === "POST" ? 202 : 200, { "content-type": "application/json" }).end(JSON.stringify(result));
      });
      endpoint.listen(0, "127.0.0.1"); await once(endpoint, "listening");
      const oldUrl = process.env.PAPERCLIP_PI_CUSTODY_URL, oldKeys = process.env.PAPERCLIP_PI_CUSTODY_KEYS;
      process.env.PAPERCLIP_PI_CUSTODY_URL = `http://127.0.0.1:${(endpoint.address() as { port: number }).port}/v1/pi-custody`;
      process.env.PAPERCLIP_PI_CUSTODY_KEYS = JSON.stringify({ [companyId]: { kid: "fixture", key: serviceKey } });
      try {
        await sweepPiCustody(db);
        const debt = (await f.debt())!;
        expect(debt.status).toBe("open");
        if (checkOffsets) {
          expect(debt.evidence.pin).toEqual(pin);
          echoed = true;
          await sweepPiCustody(db);
          const released = await f.settle();
          const good = scenario === "matching cuts";
          expect({ status: (await f.debt())!.status, released: released.settled, lease: (await f.read()).status }).toEqual({
            status: good ? "covered" : "open", released: good, lease: good ? "pending_cleanup" : "released" });
          const notices = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
            eq(heartbeatRunEvents.eventType, "lifecycle")));
          if (good) expect(notices).toHaveLength(0);
          else {
            const offset = scenario === "conflicting seal" ? 2 : scenario === "conflicting cuts" ? 3 : 4;
            expect(notices).toHaveLength(1);
            for (const text of ["needs a person", session.sessionId, sha(bytes.subarray(0, offset)), sha(Buffer.alloc(offset, 122))]) {
              expect(notices[0]!.message).toContain(text);
            }
          }
        } else if (scenario === "current") expect(debt.evidence.pin).toEqual(pin);
        else expect(debt.evidence.pin).toBeUndefined();
        if (scenario === "untrusted reason") expect(debt.evidence.reason).toBe("custody_held");
        if (scenario === "exhausted") {
          expect(debt.evidence).toMatchObject({ needsPerson: true, paged: true, reason: "custody_beyond_eof" });
          expect(debt.dueAt!.getTime() - Date.now()).toBeGreaterThan(3600_000);
          const [page] = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
            eq(heartbeatRunEvents.eventType, "lifecycle")));
          expect(page?.message).toContain("needs a person");
        }
      } finally {
        if (oldUrl === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_URL; else process.env.PAPERCLIP_PI_CUSTODY_URL = oldUrl;
        if (oldKeys === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_KEYS; else process.env.PAPERCLIP_PI_CUSTODY_KEYS = oldKeys;
        endpoint.close();
      }
    });

  it("never-OK: an absent dispatch stays local; a History 400 cannot clear a real debt or expose the key", async () => {
    const f = await stoppedBox("unknown"), serviceKey = randomUUID();
    await f.settle();
    let calls = 0;
    // The private service's refusal at the HTTP boundary. The worker, stop binding, lease and claims are real.
    const endpoint = createServer((request, response) => {
      calls++;
      request.resume();
      response.writeHead(400, { "content-type": "application/json" }).end(JSON.stringify({ covered: true, invalid: serviceKey }));
    });
    endpoint.listen(0, "127.0.0.1"); await once(endpoint, "listening");
    const oldUrl = process.env.PAPERCLIP_PI_CUSTODY_URL, oldKeys = process.env.PAPERCLIP_PI_CUSTODY_KEYS;
    process.env.PAPERCLIP_PI_CUSTODY_URL = `http://127.0.0.1:${(endpoint.address() as { port: number }).port}/v1/pi-custody`;
    process.env.PAPERCLIP_PI_CUSTODY_KEYS = JSON.stringify({ [f.companyId]: { kid: "fixture", key: serviceKey } });
    try {
      await sweepPiCustody(db);
      expect(calls).toBe(0);
      expect(await f.debt()).toMatchObject({ status: "open", evidence: { reason: "custody_missing_stop" } });
      await db.transaction(async tx => {
        const [lease] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId)).for("update");
        await holdPiCustody(tx as unknown as typeof db, lease!, { receipt: { providerLeaseId: f.box, state: "stopped",
          dispatchedAt: new Date().toISOString(), stopOperationId: `stop_${randomUUID()}` } });
      });
      await sweepPiCustody(db);
      expect(calls).toBe(1);
      const row = await f.debt();
      expect(row).toMatchObject({ status: "open", evidence: { reason: "custody_enqueue_failed" } });
      expect(JSON.stringify(row)).not.toContain(serviceKey);
      expect((await f.settle()).settled).toBe(false);
    } finally {
      if (oldUrl === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_URL; else process.env.PAPERCLIP_PI_CUSTODY_URL = oldUrl;
      if (oldKeys === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_KEYS; else process.env.PAPERCLIP_PI_CUSTODY_KEYS = oldKeys;
      endpoint.close();
    }
  });

  it("never-OK: a blocked message remains visible on its queued wake across restart, then is claimed once", async () => {
    const f = await stoppedBox("reservation", true), { companyId, issueId, agentId } = f;
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "sender", body: "Continue here." }).returning();
    const payload = withQueuedCommentIdsInWakePayload({ issueId }, [comment!.id]);
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", reason: "issue_commented",
      status: "claimed", requestedByActorType: "user", requestedByActorId: "sender", payload }).returning();
    const [owned] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "running", executionStage: "preparing",
      startedAt: new Date(), wakeupRequestId: wake!.id, invocationSource: "assignment", responsibleUserId: "sender",
      contextSnapshot: withQueuedCommentIdsInRunContext({ issueId, wakeReason: "issue_commented" }, [comment!.id]) }).returning();
    await db.update(issues).set({ status: "todo", assigneeAgentId: agentId, executionRunId: owned!.id }).where(eq(issues.id, issueId));
    await db.update(agentWakeupRequests).set({ runId: owned!.id }).where(eq(agentWakeupRequests.id, wake!.id));
    const queue = () => createHeartbeatQueue(db, { ...createHeartbeatQueueTestDependencies(db),
      getAgent: async id => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null });
    const epoch = await fencePiCandidate(db, { ...f, executionWorkspaceId: null }).then(() => null, pendingPiEpoch);
    expect(epoch).toBe(f.generation);
    const waiting = await queue().releaseRunClaimedJustBeforeSuppression(owned!.id, owned!, undefined, epoch!);
    expect(waiting).toMatchObject({ id: owned!.id, status: "queued", errorCode: "pi_custody_pending", contextSnapshot: owned!.contextSnapshot });
    expect(await queue().claimQueuedRun(waiting!)).toBeNull();
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect(saved).toMatchObject({ status: "queued", error: "pi_custody_pending", payload, runId: owned!.id });
    expect(await waivePiCustody(db, f.generation, "test-admin", "fixture-approval", randomUUID())).toBe(false);
    expect(await waivePiCustody(db, f.generation, "test-admin", "fixture-approval", companyId)).toBe(true);
    expect(await waivePiCustody(db, f.generation, "test-admin", "fixture-approval", companyId)).toBe(false);
    const rows = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityId, f.generation), eq(activityLog.action, "environment_custody.waived")));
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ actorType: "user", actorId: "test-admin", details: { approval: "fixture-approval" } });
    expect(await queue().claimQueuedRun(waiting!)).toMatchObject({ id: owned!.id, status: "running", errorCode: null });
    expect(await queue().claimQueuedRun(waiting!)).toBeNull();
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake!.id))).toHaveLength(1);
    const [resumed] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect(resumed).toMatchObject({ status: "claimed", error: null, runId: owned!.id });
  });

  it("never-OK: a resume reserves the box before dispatch, and reusing a lease id cannot reuse its proof", async () => {
    const f = await stoppedBox("equal", true), stopped = await f.read();
    const reservation = await reservePiResume(db, stopped);
    expect(reservation?.epoch).toBe(f.generation);
    await expect(reservePiResume(db, stopped)).rejects.toMatchObject({ status: 409 });
    expect((await f.settle()).settled).toBe(false);
    const acquire = (token: string) => environmentService(db).acquireLease({ companyId: f.companyId, issueId: f.issueId,
      environmentId: f.environmentId, heartbeatRunId: f.runId, reusesReusableLeaseId: f.leaseId, provider: "boat",
      providerLeaseId: f.box, leasePolicy: "reuse_by_environment", metadata: { agentId: f.agentId }, piResumeReservation: token });
    await expect(acquire(randomUUID())).rejects.toMatchObject({ status: 409 });
    expect(await acquire(reservation!.token)).toMatchObject({ id: f.leaseId, status: "active" });
    await expect(acquire(reservation!.token)).rejects.toMatchObject({ status: 409 });
    const active = await f.read();
    await assertPiCommandOwner(db, active);
    await db.transaction(async tx => {
      const [again] = await tx.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
        .where(eq(environmentLeases.id, f.leaseId)).returning();
      expect(await holdPiCustody(tx as unknown as typeof db, again!)).toBe(true);
    });
    const rows = await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.leaseId, f.leaseId));
    expect(rows).toHaveLength(2);
    expect(rows.find(row => row.status === "open")?.epoch).not.toBe(f.generation);
    await expect(assertPiCommandOwner(db, active)).rejects.toMatchObject({ status: 409 });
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
