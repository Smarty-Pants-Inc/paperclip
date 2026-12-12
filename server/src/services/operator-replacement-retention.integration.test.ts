import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, applyPendingMigrations, closeRegisteredClients, companies, createDb, environmentLeases, environments,
  executionWorkspaceSnapshots, executionWorkspaces, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import type { StorageService } from "../storage/types.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { retireObsoleteNativeHarnessBackup } from "./native-runtime/native-harness-backup-retention.js";
import { assessSessionRetention } from "./native-runtime/native-session-retention-blockers.js";

// DB probe: an operator replacement's committed snapshot, exact backup and native
// session stay pinned from `requested` until it settles, and only then become
// eligible for the ordinary retention owners again.
const suite = recoveryPostgresSupport.supported ? describe : describe.skip;

suite("operator replacement retention pins against real Postgres", () => {
  let db: ReturnType<typeof createDb>, databaseUrl: string;
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | undefined;
  let ids: Record<"company" | "agent" | "issue" | "run" | "environment" | "lease" | "workspace" | "snapshot" | "current" | "session", string>;
  const day = 86_400_000;
  const scope = "a".repeat(64), oldManifest = `sha256:${"b".repeat(64)}`, currentManifest = `sha256:${"c".repeat(64)}`;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("operator-replacement-retention-");
    databaseUrl = temporary.connectionString;
    await applyPendingMigrations(databaseUrl); db = createDb(databaseUrl);
  }, 120_000);
  afterAll(async () => {
    try { if (databaseUrl) await closeRegisteredClients(databaseUrl); } finally { await temporary?.cleanup(); }
  });
  beforeEach(async () => {
    ids = Object.fromEntries(["company", "agent", "issue", "run", "environment", "lease", "workspace", "snapshot", "current", "session"]
      .map(key => [key, randomUUID()])) as typeof ids;
    const longAgo = new Date(Date.now() - 30 * day);
    await db.insert(companies).values({ id: ids.company, name: "Replacement retention probe", issuePrefix: "RRP" });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "Native worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `Probe ${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Probe", status: "done",
      assigneeAgentId: ids.agent, completedAt: longAgo });
    await db.insert(heartbeatRuns).values({ id: ids.run, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue,
      runtimeMode: "native", status: "succeeded", finishedAt: longAgo, nativeSessionId: ids.session });
    await db.insert(executionWorkspaces).values({ id: ids.workspace, companyId: ids.company, mode: "isolated", strategyType: "remote",
      name: "Probe workspace", metadata: { remoteWorkspace: { snapshotId: ids.current } } });
    for (const [id, generation] of [[ids.snapshot, 1], [ids.current, 2]] as const) {
      await db.insert(executionWorkspaceSnapshots).values({ id, companyId: ids.company, executionWorkspaceId: ids.workspace,
        sourceOperationId: randomUUID(), generation, epoch: 1, status: "committed" });
    }
    await db.insert(nativeHarnessBackups).values([
      { companyId: ids.company, issueId: ids.issue, runId: ids.run, scopeDigest: scope, manifestSha256: oldManifest,
        status: "superseded", reference: {}, updatedAt: longAgo },
      { companyId: ids.company, issueId: ids.issue, runId: ids.run, scopeDigest: scope, manifestSha256: currentManifest,
        status: "current", reference: {} },
    ]);
    // The source lease has left every live status, so only the replacement receipt can hold its state.
    await db.insert(environmentLeases).values({ id: ids.lease, companyId: ids.company, environmentId: ids.environment,
      heartbeatRunId: ids.run, issueId: ids.issue, provider: "boat", providerLeaseId: `bx_${ids.lease.slice(0, 8)}`, status: "expired" });
  });
  afterEach(async () => {
    await db.delete(environmentLeases).where(eq(environmentLeases.companyId, ids.company));
    await db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.companyId, ids.company));
    await db.delete(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company));
    await db.delete(executionWorkspaces).where(eq(executionWorkspaces.companyId, ids.company));
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, ids.company));
    await db.delete(issues).where(eq(issues.companyId, ids.company));
    await db.delete(agents).where(eq(agents.companyId, ids.company));
    await db.delete(companies).where(eq(companies.id, ids.company));
    await db.delete(environments).where(eq(environments.id, ids.environment));
  });

  async function receipt(phase: "requested" | "claimed" | "committed" | "blocked",
    extra: Record<string, unknown> = {}, expiresAt: Date | null = null) {
    await db.update(environmentLeases).set({ expiresAt, operatorReplacement: {
      schema: "paperclip.operator-replacement.v1", phase, snapshotId: ids.snapshot, sessionId: ids.session, sourceRunId: ids.run,
      backup: { manifestSha256: oldManifest, sessionScopeSha256: scope }, ...extra } }).where(eq(environmentLeases.id, ids.lease));
  }
  const retention = () => remoteWorkspaceSnapshotRetentionService(db, { storage: {} as StorageService });
  const snapshotRow = async () => (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, ids.snapshot)))[0]!;
  const retire = (dryRun = true) => db.transaction(tx => retireObsoleteNativeHarnessBackup(tx, {
    id: oldBackupId, companyId: ids.company, scopeDigest: scope, closedBefore: new Date(), dryRun }));
  let oldBackupId = "";
  beforeEach(async () => {
    [{ id: oldBackupId }] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.manifestSha256, oldManifest)) as [{ id: string }];
  });
  const sessionReason = async () => (await assessSessionRetention(db, [{ key: "probe", scopeDigest: scope,
    identity: { runId: ids.run, normalizedSessionId: ids.session, environmentLeaseId: null } }],
  { closedBefore: new Date(), checkpoint: false })).get("probe")?.reason ?? null;

  it("holds the committed snapshot, the exact backup and the session for each live phase", async () => {
    for (const [phase, extra, expiresAt] of [
      ["requested", {}, new Date(Date.now() + day)], ["requested", {}, null], ["claimed", { runId: randomUUID() }, null],
      ["blocked", { recoveryRunId: ids.run, runId: ids.run }, null], ["committed", { publicationPending: true }, null],
    ] as const) {
      await receipt(phase, extra, expiresAt);
      await retention().tick();
      const row = await snapshotRow();
      expect([phase, row.status, row.deleteAfter, (row.metadata?.retentionPin as { kind?: string } | undefined)?.kind])
        .toEqual([phase, "committed", null, "replacement"]);
      expect([phase, await retire()]).toEqual([phase, false]);
      expect([phase, await sessionReason()]).toEqual([phase, "operator_replacement"]);
    }
  });

  it("releases the pins on terminal disposition and on an expired unclaimed request", async () => {
    for (const [phase, extra, expiresAt] of [
      ["requested", {}, new Date(Date.now() - 1000)], ["blocked", { reason: "cancelled" }, null],
      ["committed", { publicationPending: false }, null],
    ] as const) {
      await db.update(executionWorkspaceSnapshots).set({ status: "committed", deleteAfter: null, metadata: null })
        .where(eq(executionWorkspaceSnapshots.id, ids.snapshot));
      await receipt(phase, extra, expiresAt);
      await retention().tick();
      const row = await snapshotRow();
      expect([phase, row.status, row.deleteAfter !== null]).toEqual([phase, "superseded", true]);
      expect([phase, await retire()]).toEqual([phase, true]);
      expect([phase, await sessionReason()]).toEqual([phase, null]);
    }
  });
});
