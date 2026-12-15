import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { currentControllerProcess } from "../services/controller-process-identity.js";
import { EnvironmentProviderUnavailableError } from "../services/environment-provider-unavailable-error.js";
import { NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS } from "../services/fresh-continuation-fallback.js";
import { reattachProviderWaitBudgetEndsAt, reattachProviderWaitUntil } from "../services/heartbeat/reattach-provider-wait.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { deferNativeRunForProviderStartWait, NATIVE_PROVIDER_START_MAX_WAITS, NATIVE_PROVIDER_START_WAIT, NATIVE_PROVIDER_START_WAITS_KEY } from "../services/native-runtime/native-controller-recovery.js";
import { claimNativeRestartRecoveries, REATTACH_PROVIDER_WAIT_UNTIL_KEY } from "../services/native-runtime/native-restart-recovery.js";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace } from "./helpers/native-restart.js";

describeEmbeddedPostgres("a sandbox provider's Retry-After during a restart re-attach", () => {
  const fixture = nativeRestartFixture();
  // A sandbox-hosted Runner with a checkpoint: restart recovery re-attaches the exact lease.
  async function seedSandboxRunner(f: Awaited<ReturnType<typeof fixture.seedRun>>) {
    const { companyId, agentId } = fixture.current;
    await f.db.update(heartbeatRuns).set({
      processPid: null, processStartedAt: new Date("2020-01-01T00:00:00Z"),
      runnerProfileJson: {
        ...(f.preparedProfile as Record<string, unknown>),
        nativeWorkspaceSync: {
          schema: "paperclip.native-workspace-sync/v1", state: "prepared",
          descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64),
          workspaceId: randomUUID(), leaseId: randomUUID(), providerLeaseId: "sandbox", remoteCwd: "/workspace",
        },
        sessionCheckpoint: {
          identity: { companyId, agentId, issueId: f.issueId, runId: f.runId, sessionId: f.native.normalizedSessionId },
          providerSessionId: "provider-session",
          process: { providerPid: process.pid },
        },
      },
    }).where(eq(heartbeatRuns.id, f.runId));
  }

  it.each(["waiting", "stop requested", "time passed"] as const)(
    "restart recovery claims a run handed back for a provider wait only from the named time, and never holds a Stop (%s)", async variant => {
      const f = await fixture.seedRun(`PROVIDER-WAIT-GATE-${variant.replace(/\W+/g, "-")}`);
      await seedSandboxRunner(f);
      const now = new Date();
      const [current] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      await f.db.update(heartbeatRuns).set({
        contextSnapshot: { ...(current!.contextSnapshot ?? {}),
          [REATTACH_PROVIDER_WAIT_UNTIL_KEY]: new Date(now.getTime() + (variant === "time passed" ? -1_000 : 60_000)).toISOString() },
        ...(variant === "stop requested" ? { resultJson: { cancellation: { requestedAt: now.toISOString() } } } : {}),
      }).where(eq(heartbeatRuns.id, f.runId));
      const dispositions = await claimNativeRestartRecoveries({ db: f.db, controller: fixture.current.successor,
        restartKind: "graceful", runIds: [f.runId], now });
      if (variant === "waiting") expect(dispositions).toEqual([]);
      else expect(dispositions).toEqual([expect.objectContaining({ runId: f.runId })]);
      if (variant === "time passed") expect(dispositions[0]).toMatchObject({ kind: "reattach_remote_runner" });
    }, 60_000);

  // A same-run recovery other than a live re-attach: a session resume of the
  // run's retained sandbox (its inherited Runner was retired), or a restart
  // claim. The sandbox provider refused the start until a named time, before
  // any provider work. The claim goes back to the run's own lane, due then.
  async function claimFor(f: Awaited<ReturnType<typeof fixture.seedRun>>, variant: "session resume" | "restart claim", now: Date) {
    if (variant === "restart claim") {
      const [claim] = await claimNativeRestartRecoveries({ db: f.db, controller: fixture.current.successor,
        restartKind: "graceful", runIds: [f.runId], now });
      expect(claim).toMatchObject({ runId: f.runId });
      return (claim as { leaseOwner: string }).leaseOwner;
    }
    // The state a session-resume claim writes (native-finalization-reconciler.ts): observed, under its owner.
    const leaseOwner = `provider-wait-test:resume:${randomUUID()}`;
    await f.db.update(nativeRunFinalizations).set({ phase: "observed", leaseOwner,
      leaseExpiresAt: new Date(now.getTime() + 20 * 60_000), failureCode: null, failureDetail: null, nextAttemptAt: null })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    return leaseOwner;
  }

  it.each(["session resume", "restart claim"] as const)(
    "a %s refused until a named time waits in the same run's lane and is claimed again only from that time", async variant => {
      const f = await fixture.seedRun(`SAME-RUN-PROVIDER-WAIT-${variant.replace(/\W+/g, "-")}`);
      await seedSandboxRunner(f);
      const now = new Date();
      const leaseOwner = await claimFor(f, variant, now);
      const unavailableUntil = new Date(now.getTime() + 60_000).toISOString();
      const retryAt = new Date(Date.parse(unavailableUntil) + 50);
      expect(await deferNativeRunForProviderStartWait(f.db, { companyId: fixture.current.companyId, runId: f.runId,
        leaseOwner, retryAt, unavailableUntil })).toEqual({ deferred: true, count: 1 });

      const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
      expect(owner).toMatchObject({ phase: "retryable_failure", leaseOwner: null, resultId: null,
        failureCode: NATIVE_PROVIDER_START_WAIT, nextAttemptAt: retryAt, failureDetail: expect.objectContaining({ unavailableUntil }) });
      const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(run).toMatchObject({ status: "running", errorCode: null });
      expect(run!.contextSnapshot).toMatchObject({ [NATIVE_PROVIDER_START_WAITS_KEY]: 1 });

      // Before the named time, neither same-run claimer takes it.
      const early = new Date(Date.parse(unavailableUntil) - 1_000);
      expect(await claimNativeSessionResumptions({ db: f.db, runnerInstanceId: "provider-wait-test", runIds: [f.runId], now: early }))
        .toEqual([]);
      expect(await claimNativeRestartRecoveries({ db: f.db, controller: fixture.current.successor,
        restartKind: "graceful", runIds: [f.runId], now: early })).toEqual([]);
      // From then on the same run is claimed again: no retry run, no replacement.
      const later = new Date(retryAt.getTime() + 1_000);
      expect(await claimNativeRestartRecoveries({ db: f.db, controller: fixture.current.successor,
        restartKind: "graceful", runIds: [f.runId], now: later })).toEqual([expect.objectContaining({ runId: f.runId })]);
      expect(await f.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.retryOfRunId, f.runId))).toEqual([]);
    }, 60_000);

  it.each(["stop requested", "bound reached", "claim moved"] as const)(
    "a same-run provider wait is refused, and the run fails as before (%s)", async variant => {
      const f = await fixture.seedRun(`SAME-RUN-PROVIDER-WAIT-REFUSED-${variant.replace(/\W+/g, "-")}`);
      await seedSandboxRunner(f);
      const now = new Date();
      const leaseOwner = await claimFor(f, "session resume", now);
      const [current] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      if (variant === "stop requested") await f.db.update(heartbeatRuns)
        .set({ resultJson: { cancellation: { requestedAt: now.toISOString() } } }).where(eq(heartbeatRuns.id, f.runId));
      if (variant === "bound reached") await f.db.update(heartbeatRuns)
        .set({ contextSnapshot: { ...(current!.contextSnapshot ?? {}), [NATIVE_PROVIDER_START_WAITS_KEY]: NATIVE_PROVIDER_START_MAX_WAITS } })
        .where(eq(heartbeatRuns.id, f.runId));
      const unavailableUntil = new Date(now.getTime() + 60_000).toISOString();
      const result = await deferNativeRunForProviderStartWait(f.db, { companyId: fixture.current.companyId, runId: f.runId,
        leaseOwner: variant === "claim moved" ? `${leaseOwner}-other` : leaseOwner,
        retryAt: new Date(Date.parse(unavailableUntil) + 50), unavailableUntil });
      expect(result).toMatchObject({ deferred: false, reason: variant === "bound reached" ? "bound_reached" : "refused" });
      const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
      expect(owner).toMatchObject({ phase: "observed", leaseOwner });
    }, 60_000);
  // A provider that names a new 20 h time at every refusal is waited for at most
  // the provider wait's total bound (48 h) after the wait began, never later.
  it("never schedules a provider wait's retry past the wait's total bound, whatever time a later refusal names", async () => {
    const f = await fixture.seedRun("PROVIDER-WAIT-TOTAL-BOUND");
    const { companyId, agentId } = fixture.current;
    const now = new Date();
    const waitingSince = new Date(now.getTime() - 40 * 60 * 60_000).toISOString();
    const environmentId = randomUUID();
    const unavailableUntil = new Date(now.getTime() + 20 * 60 * 60_000).toISOString();
    const runId = randomUUID(), userId = randomUUID();
    await f.db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.invalid`,
      createdAt: now, updatedAt: now });
    await f.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await f.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", runtimeMode: "legacy",
      responsibleUserId: userId,
      invocationSource: "assignment", triggerDetail: "system", errorCode: "environment_provider_unavailable",
      error: "The sandbox provider starts no sandbox yet.", finishedAt: now,
      scheduledRetryReason: "environment_provider_wait", scheduledRetryAttempt: 3,
      contextSnapshot: { issueId: f.issueId, environmentProviderWait: { environmentId, environmentName: "Sandbox", waitingSince,
        unavailableUntil: new Date(now.getTime() - 60_000).toISOString() } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        environmentProvider: { environmentId, environmentName: "Sandbox", unavailableUntil } } });
    const heartbeat = heartbeatService(f.db);
    const retry = await heartbeat.scheduleBoundedRetry(runId, { now });
    expect(retry).toMatchObject({ outcome: "scheduled" });
    const [scheduled] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));
    expect(scheduled).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "environment_provider_wait" });
    expect(scheduled!.scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.parse(waitingSince) + 48 * 60 * 60_000);
  }, 60_000);

  // A remote bootstrap whose dead controller never sent its Runner a command,
  // claimed again by restart recovery as an incomplete bootstrap. A follow-up
  // carries its predecessor's session checkpoint, not provider work of its own.
  async function seedClaimedBootstrap(label: string, options: { inheritedCheckpoint?: boolean } = {}) {
    const f = await fixture.seedRun(label);
    const { companyId, agentId, successor } = fixture.current;
    await f.db.update(heartbeatRuns).set({ runnerProfileJson: {
      ...(f.preparedProfile as Record<string, unknown>), nativeWorkspaceSync: remotePreparedWorkspace(),
      ...(options.inheritedCheckpoint ? { sessionCheckpoint: {
        driverKind: "codex_app_server", backendKind: "runner", sessionId: "inherited-thread", cursor: null,
        identity: { companyId, issueId: f.issueId, runId: f.runId, agentId, sessionId: f.native.normalizedSessionId },
        providerSessionId: "inherited-thread", activeTurnId: null, terminal: null, terminalTurns: [], semanticResult: null,
        pendingRuntimeRequests: [], lineage: [],
      } } : {}),
    } }).where(eq(heartbeatRuns.id, f.runId));
    await f.db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId, seq: 900, stream: "system", level: "info",
      eventType: "native.process_start_requested" });
    await f.db.update(nativeRunFinalizations).set({ attempt: 1, controllerGeneration: 1, controllerBootId: randomUUID(),
      controllerHostHash: (await currentControllerProcess()).hostHash, controllerPid: 2_000_000_001,
      controllerProcessStartedAt: new Date(Date.now() - 60_000), leaseOwner: `previous:${randomUUID()}`,
      leaseExpiresAt: new Date(Date.now() + 20 * 60_000) }).where(eq(nativeRunFinalizations.runId, f.runId));
    const [claim] = await claimNativeRestartRecoveries({ db: f.db, controller: successor, restartKind: "hard", runIds: [f.runId] });
    expect(claim).toMatchObject({ kind: "bootstrap_incomplete", runId: f.runId });
    return { ...f, claim: claim as { kind: "bootstrap_incomplete"; leaseOwner: string } };
  }

  async function deferClaimedBootstrap(f: Awaited<ReturnType<typeof seedClaimedBootstrap>>, unavailableUntil: string) {
    const retryAt = new Date(Date.parse(unavailableUntil) + 50);
    expect(await deferNativeRunForProviderStartWait(f.db, { companyId: fixture.current.companyId, runId: f.runId,
      leaseOwner: f.claim.leaseOwner, retryAt, unavailableUntil, restartRecovery: true })).toEqual({ deferred: true, count: 1 });
    return retryAt;
  }

  // rf4 (a): the waiting run has no execution and no live lease, so no owner
  // can acknowledge a Stop. The Stop fences the waiting retry before any
  // provider turn and settles itself; it never waits for an acknowledgement.
  it("a Stop during a same-run provider wait fences the waiting retry and settles at once", async () => {
    const f = await seedClaimedBootstrap("PROVIDER-WAIT-STOP");
    const retryAt = await deferClaimedBootstrap(f, new Date(Date.now() + 60_000).toISOString());
    // Several servers share the database: a Stop awaits its run's owner.
    const crossProcess = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    let outcome: unknown;
    const startedAt = Date.now();
    try {
      outcome = await heartbeatService(f.db).cancelRun(f.runId, "Cancelled by a user",
        { resultJson: { cancelledByActorType: "user", cancelledByUserId: null } }).catch(error => error);
    } finally {
      if (crossProcess === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      else process.env.PAPERCLIP_CROSS_PROCESS_WORK = crossProcess;
    }
    expect(outcome).toMatchObject({ id: f.runId, status: "cancelled" });
    expect(Date.now() - startedAt).toBeLessThan(15_000);
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run!.resultJson?.nativeCancellation).toMatchObject({ dispatchState: "acknowledged", dispatched: false,
      beforeProviderTurn: true });
    const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect(owner).toMatchObject({ phase: "terminal_failure", leaseOwner: null, nextAttemptAt: null,
      failureDetail: expect.objectContaining({ fencedWait: NATIVE_PROVIDER_START_WAIT }) });
    // The fenced wait is never claimed again.
    expect(await claimNativeRestartRecoveries({ db: f.db, controller: fixture.current.successor, restartKind: "hard",
      runIds: [f.runId], now: new Date(retryAt.getTime() + 1_000) })).not.toContainEqual(expect.objectContaining({ leaseOwner: expect.any(String) }));
  }, 90_000);

  // rf4 (b): an incomplete bootstrap that carries its predecessor's checkpoint
  // waits as a bootstrap retry, and only restart recovery restarts it: never a
  // session resume of a Runner that was never launched.
  it("an incomplete bootstrap carrying its predecessor's checkpoint waits as a bootstrap retry and restarts as one", async () => {
    const f = await seedClaimedBootstrap("PROVIDER-WAIT-INHERITED-BOOTSTRAP", { inheritedCheckpoint: true });
    const retryAt = await deferClaimedBootstrap(f, new Date(Date.now() + 60_000).toISOString());
    const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect(owner).toMatchObject({ phase: "retryable_failure", failureCode: NATIVE_PROVIDER_START_WAIT,
      failureDetail: expect.objectContaining({ recoveryMode: "bootstrap_retry", restartRecovery: true }) });
    const later = new Date(retryAt.getTime() + 1_000);
    expect(await claimNativeSessionResumptions({ db: f.db, runnerInstanceId: "provider-wait-test", runIds: [f.runId], now: later }))
      .toEqual([]);
    const [resumed] = await claimNativeRestartRecoveries({ db: f.db, controller: fixture.current.successor,
      restartKind: "hard", runIds: [f.runId], now: later });
    expect(resumed).toMatchObject({ kind: "bootstrap_incomplete", runId: f.runId });
    const [claimed] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect(claimed!.recoveryHistory.at(-1)).toMatchObject({ reason: "remote_bootstrap_restart_deferred_before_launch" });
  }, 60_000);

  // rf4 (c): restart recovery refuses a run interrupted longer than its
  // no-progress deadline, counted from the interruption, not from each
  // refusal. A wait is taken only when it ends, spread included, inside the
  // budget that remains.
  it.each([
    { label: "inside the remaining budget is taken", minutesUsed: 10, waitMs: 3 * 60_000, taken: true },
    { label: "past the remaining budget, though inside 15 minutes from now, is refused", minutesUsed: 10, waitMs: 6 * 60_000, taken: false },
    { label: "whose spread could cross the remaining budget is refused", minutesUsed: 10, waitMs: 5 * 60_000 - 500, taken: false },
  ])("a provider wait $label", async ({ minutesUsed, waitMs, taken }) => {
    const f = await seedClaimedBootstrap(`PROVIDER-WAIT-BUDGET-${waitMs}`);
    // The interruption began minutesUsed ago; the claim recorded that start.
    const [current] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    const history = [...(current!.recoveryHistory as Array<Record<string, unknown>>)];
    const startedAt = Number(history.at(-1)!.interruptionStartedAt);
    expect(startedAt).toBeGreaterThan(0);
    history[history.length - 1] = { ...history.at(-1)!, interruptionStartedAt: startedAt - minutesUsed * 60_000 };
    await f.db.update(nativeRunFinalizations).set({ recoveryHistory: history }).where(eq(nativeRunFinalizations.runId, f.runId));
    const nowMs = Date.now();
    const until = new Date(nowMs + waitMs).toISOString();
    const refusal = new EnvironmentProviderUnavailableError({ environmentName: "Sandbox", driver: "sandbox",
      evidence: { unavailableUntil: until }, cause: new Error("429") });
    const accepted = reattachProviderWaitUntil(refusal, nowMs, await reattachProviderWaitBudgetEndsAt(f.db, f.runId, nowMs));
    expect(accepted).toBe(taken ? until : null);
    // Restart recovery's own decision at the wait's latest retry time agrees.
    await deferClaimedBootstrap(f, until);
    const [resumed] = await claimNativeRestartRecoveries({ db: f.db, controller: fixture.current.successor,
      restartKind: "hard", runIds: [f.runId], now: new Date(Date.parse(until) + 1_050) });
    if (taken) expect(resumed).toMatchObject({ kind: "bootstrap_incomplete", runId: f.runId });
    else expect(resumed).toMatchObject({ kind: "blocked", reason: "native_interruption_deadline_exceeded" });
    expect(NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS).toBe(15 * 60_000);
  }, 60_000);
});
