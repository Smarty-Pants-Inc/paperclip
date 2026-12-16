// The run shape from the daily path: a native run ends native_session_interrupted (its session could not be
// recovered: native_session_recovery_failed) with a prepared workspace. The lease release retains that workspace
// conservatively through preserveNativeFailedWorkspace. The task must not show a board hold or a "saved files could
// not be put back" banner: the files were not shown to be unrestored, and the system saves them by itself.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, applyPendingMigrations, companies, createDb, environmentLeases, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { UNRESTORED_FILES_NEXT_ACTION } from "../legacy-execution-recovery.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { preserveNativeFailedWorkspace } from "./native-failed-workspace-recovery.js";

describe("a native run whose session could not be recovered holds its files for the system", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  beforeAll(async () => {
    const external = resolveExternalTestDatabaseUrl("PAPERCLIP_WORKSPACE_RECOVERY_TEST_DATABASE_URL");
    if (external) { await applyPendingMigrations(external); temporary = { connectionString: external, cleanup: async () => {} } as never; }
    else temporary = await startEmbeddedPostgresTestDatabase("native-failed-hold-");
    db = createDb(temporary!.connectionString);
  }, 30_000);
  afterEach(async () => { await db.transaction(async tx => {
    await tx.execute(sql`set local client_min_messages = warning`);
    await tx.execute(sql`truncate companies cascade`);
  }); });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function sessionNotRecovered() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(),
      leaseId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Session not recovered", issuePrefix: `SNR${companyId.replaceAll("-", "").slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Edit the notes", status: "in_progress", assigneeAgentId: agentId });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", runtimeMode: "native",
      nativeIssueId: issueId, nativePhase: "terminal_failure", errorCode: "native_session_interrupted",
      error: "native_session_recovery_failed: Error: runner_local_connect_failed: runnerd exited unexpectedly",
      createdAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId },
      runnerProfileJson: { nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared",
        descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(),
        leaseId, providerLeaseId, remoteCwd: "/work", resourceDisposition: "destroy" } } }).returning();
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      failureCode: "native_session_interrupted" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, provider: "daytona",
      providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });
    return { companyId, issueId, runId, run: run! };
  }

  it("names what stopped and keeps no board hold or failure banner while the system recovers the files", async () => {
    const f = await sessionNotRecovered();
    expect(await preserveNativeFailedWorkspace(db, f.run)).toBeTruthy();
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    // The files are still retained: nothing about the guard changes.
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.resultJson)
      .toMatchObject({ workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { leaseIds: expect.any(Array) } });
    // (a) The next action names what stopped, never the files.
    expect(hold!.nextAction).toBe("The agent's run failed. This attempt did not finish. Your message is saved. Press Retry to start it again.");
    expect(hold!.nextAction).not.toBe(UNRESTORED_FILES_NEXT_ACTION);
    // (b) The hold is the system's from the moment it is written, so the board's attention lane never gets it.
    expect(hold).toMatchObject({ ownerType: "system", ownerUserId: null, status: "resolved", outcome: "blocked" });
    expect(readSystemRecovery(hold!.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    // What the person reads: the calm recovery line, with no files sentence.
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    expect(blocker).toMatchObject({ workspaceRepairRequired: true, workspaceRecovery: { status: "queued", message: "Recovering saved work…" } });
    expect(blocker?.nextAction).toBe("Recovering saved work…");
  });
});
