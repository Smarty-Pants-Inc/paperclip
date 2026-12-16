// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream restart-recovery suite so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, applyPendingMigrations, companies, createDb, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";

const externalUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_TEST_DATABASE_URL");
const support = externalUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();

/**
 * An exhausted automatic admission is a hold that says the executor's stop is UNVERIFIED (a remote runner may still be running) and keeps the task bound
 * to the run, so no second run starts on its workspace. A person's Stop must not turn that hold into a plain Stop settle (which releases the task).
 * Limit, stated plainly: this fixture (closed task, dead controller) is a PIN that the stopped run ends exactly as the unstopped one does. It passes on the
 * previous head too, so it does not prove the guard: no real-Postgres shape was found that is stopped, exhausted AND classified as a resume. The guard
 * (`hold === null`) is by construction: an exhausted admission is left exactly as it was.
 */
(support.supported ? describe : describe.skip)("native restart recovery: a person's Stop and an exhausted admission hold", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  beforeAll(async () => {
    if (externalUrl) { await applyPendingMigrations(externalUrl); db = createDb(externalUrl); }
    else { temporary = await startEmbeddedPostgresTestDatabase("native-restart-stop-hold-"); db = createDb(temporary.connectionString); }
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seed(stopped: boolean) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const failedAt = new Date(Date.now() - 5 * 60_000);
    await db.insert(companies).values({ id: companyId, name: "Stop hold", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Engineer", adapterType: "paperclip_runner" });
    // The task is closed: a remote retry of it is permanently inadmissible, so the admission is exhausted at once.
    await db.insert(issues).values({ id: issueId, companyId, title: "Closed task", status: "cancelled", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "failed",
      nativePhase: "retryable_failure", nativeSessionId: sessionId, processPid: 4_242, processStartedAt: failedAt, startedAt: failedAt, finishedAt: new Date(),
      errorCode: "native_session_interrupted", contextSnapshot: { issueId },
      ...(stopped ? { resultJson: { personStop: { requestedAt: new Date().toISOString() } } } : {}) });
    const [environment] = await db.insert(environments).values({ name: `Stop hold ${runId}`, driver: "sandbox" }).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, environmentId: environment!.id, provider: "daytona",
      providerLeaseId: randomUUID(), status: "active", leasePolicy: "ephemeral", metadata: { driver: "sandbox", remoteCwd: "/work" } }).returning();
    await db.update(heartbeatRuns).set({ runnerProfileJson: {
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64),
        finalHostSha256: null, workspaceId: runId, leaseId: lease!.id, providerLeaseId: lease!.providerLeaseId, remoteCwd: "/work", resourceDisposition: "destroy" },
      sessionCheckpoint: { sessionId: "driver-session", providerSessionId: "provider-session", identity: { runId, companyId, issueId, agentId, sessionId } },
    } }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId, executionLockedAt: failedAt }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure", attempt: 1, controllerBootId: randomUUID(),
      controllerGeneration: 1, nextAttemptAt: new Date(Date.now() - 60_000), recoveryState: "resuming_session", failureCode: "native_session_interrupted",
      failureDetail: { recoveryMode: "exact_checkpoint_resume", checkpointExists: true, providerSessionEstablished: true, providerEventsExist: false },
      // The controller that held the run died: the shape the lane would resume.
      leaseOwner: "dead-controller", leaseExpiresAt: new Date(Date.now() + 60_000), controllerBootId: "dead-controller-boot",
      controllerHostHash: (await currentControllerProcess()).hostHash, controllerPid: 2_000_000_002,
      controllerProcessStartedAt: new Date("2026-09-04T10:00:00.000Z") });
    return { issueId, runId };
  }
  const outcome = async (f: { issueId: string; runId: string }) => {
    const dispositions = await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] });
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    return { dispositions, issue: issue!, coordinator: coordinator!, run: run! };
  };

  it("a person's Stop does not release the task bound by an exhausted admission hold: it ends exactly as the unstopped run does", async () => {
    const control = await outcome(await seed(false));
    const stopped = await outcome(await seed(true));
    expect(control.dispositions).toHaveLength(1);
    expect(control.dispositions[0]).toMatchObject({ kind: "blocked" });
    expect(stopped.dispositions.map(entry => ({ kind: entry.kind, reason: "reason" in entry ? entry.reason : null })))
      .toEqual(control.dispositions.map(entry => ({ kind: entry.kind, reason: "reason" in entry ? entry.reason : null })));
    expect(stopped.dispositions[0]).not.toMatchObject({ reason: "stopped_by_person" });
    expect({ exec: stopped.issue.executionRunId !== null, checkout: stopped.issue.checkoutRunId !== null, status: stopped.run.status, phase: stopped.coordinator.phase })
      .toEqual({ exec: control.issue.executionRunId !== null, checkout: control.issue.checkoutRunId !== null, status: control.run.status, phase: control.coordinator.phase });
    expect(stopped.coordinator.failureDetail).not.toMatchObject({ reason: "stopped_by_person" });
  }, 120_000);
});
