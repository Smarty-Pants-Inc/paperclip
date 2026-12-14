import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { environmentResumeErrorData, JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { EnvironmentProviderUnavailableError, readProviderUnavailableWindow } from "../services/environment-provider-unavailable-error.js";
import { claimNativeRestartRecoveries, REATTACH_PROVIDER_WAIT_UNTIL_KEY } from "../services/native-runtime/native-restart-recovery.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { waitForCondition } from "./helpers/native-restart-fixture.js";

// Each entry into workspace preparation (where the exact lease is resumed) of
// the watched run is recorded; the first is refused as the environment
// orchestrator refuses a resume that the sandbox provider answered with 429
// and a Retry-After, and a later one ends the run's preparation.
const workspaceEntries = vi.hoisted(() => ({
  runId: null as string | null,
  until: null as string | null,
  entries: [] as Array<{ atMs: number; status: string | null; leaseOwner: string | null; generation: number | null }>,
  snapshot: null as null | (() => Promise<{ status: string | null; leaseOwner: string | null; generation: number | null }>),
}));
vi.mock("../services/heartbeat/preparation-timing.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/heartbeat/preparation-timing.js")>();
  return {
    createHeartbeatPreparationTiming: (runId: string) => {
      const timing = actual.createHeartbeatPreparationTiming(runId);
      return (async (phase, work) => {
        if (phase === "workspace" && runId === workspaceEntries.runId && workspaceEntries.snapshot) {
          const atMs = Date.now();
          workspaceEntries.entries.push({ atMs, ...await workspaceEntries.snapshot() });
          if (workspaceEntries.entries.length === 1) {
            // The add-on's resume refusal, as the worker RPC carries it to the host.
            const refusal = new JsonRpcCallError({ code: -32000, message: "resume refused",
              data: environmentResumeErrorData(Object.assign(new Error("rate limited"),
                { status: 429, unavailableUntil: workspaceEntries.until })) });
            const evidence = readProviderUnavailableWindow(refusal);
            if (!evidence) throw new Error("fixture: the refusal must name a time");
            throw new EnvironmentProviderUnavailableError({ environmentName: "Sandbox", driver: "plugin", evidence, cause: refusal });
          }
          throw new Error("fixture: the re-attach after the wait stops here");
        }
        return timing(phase, work);
      }) as typeof timing;
    },
  };
});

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

  it("hands the same run back to restart recovery and re-attaches its exact lease only after the named time", async () => {
    const f = await fixture.seedRun("REATTACH-PROVIDER-WAIT");
    const { companyId } = fixture.current;
    await instanceSettingsService(f.db).updateExperimental({ enableNativeRunner: true });
    const userId = randomUUID();
    await f.db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await f.db.insert(companyMemberships).values({ companyId, principalType: "user",
      principalId: userId, membershipRole: "owner" });
    // A sandbox-hosted Runner with a checkpoint: restart recovery re-attaches the exact lease.
    await f.db.update(heartbeatRuns).set({ responsibleUserId: userId, completionContractId: null, completionContractSha256: null })
      .where(eq(heartbeatRuns.id, f.runId));
    await seedSandboxRunner(f);
    const coordinator = async () => (await f.db.select().from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, f.runId)))[0]!;
    const run = async () => (await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
    workspaceEntries.snapshot = async () => {
      const [current, owner] = await Promise.all([run(), coordinator()]);
      return { status: current.status, leaseOwner: owner.leaseOwner, generation: owner.controllerGeneration };
    };
    workspaceEntries.runId = f.runId;
    workspaceEntries.entries = [];

    const heartbeat = heartbeatService(f.db, {
      nativeSessionBackendFactory: vi.fn(() => { throw new Error("no provider session opens in this case"); }),
    });
    try {
      // Retry-After: 2, as the provider answered the lease's metadata read.
      const untilMs = Date.now() + 2_000;
      workspaceEntries.until = new Date(untilMs).toISOString();
      const { claims } = await heartbeat.recoverNativeRunsAfterRestart(new Date(), [f.runId]);
      expect(claims).toEqual([expect.objectContaining({ kind: "reattach_remote_runner", runId: f.runId })]);
      const firstClaim = claims[0]!;

      await waitForCondition("the provider wait is handed back", async () => (await f.db.select().from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, "lifecycle"))))
        .some(event => event.payload?.retryReasonCode === "reattach_provider_wait")
        || (await run()).status !== "running", 15_000);
      expect(workspaceEntries.entries).toHaveLength(1);
      // The refusal ends nothing: the run is running, its coordinator observed and unowned.
      expect(await run()).toMatchObject({ status: "running", errorCode: null });
      expect(await coordinator()).toMatchObject({ phase: "observed", leaseOwner: null, resultId: null });
      const [handBack] = (await f.db.select().from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, "lifecycle"))))
        .filter(event => event.payload?.retryReasonCode === "reattach_provider_wait");
      expect(handBack?.payload).toMatchObject({ handBack: 1, unavailableUntil: workspaceEntries.until });
      expect(Date.parse(String(handBack?.payload?.nextAttemptAt))).toBeGreaterThanOrEqual(untilMs);
      // No sweep re-attaches it before the named time.
      if (Date.now() < untilMs - 250)
        expect((await heartbeat.recoverNativeRunsAfterRestart(new Date(), [f.runId])).claims).toEqual([]);

      await waitForCondition("the same run re-attaches after the wait", () => workspaceEntries.entries.length >= 2, 15_000);
      const second = workspaceEntries.entries[1]!;
      expect(second.atMs).toBeGreaterThanOrEqual(untilMs);
      // The same run, under a new restart claim of the same exact lease.
      expect(second.status).toBe("running");
      expect(second.leaseOwner).not.toBeNull();
      expect(second.leaseOwner).not.toBe(firstClaim.leaseOwner);
      expect(second.generation).toBeGreaterThan(firstClaim.controllerGeneration);
      expect(await f.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.retryOfRunId, f.runId))).toEqual([]);
    } finally {
      workspaceEntries.runId = null;
      workspaceEntries.snapshot = null;
      await heartbeat.drainActiveRunExecutions();
    }
  }, 90_000);
});
