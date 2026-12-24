// The two statements that decide when a kept sandbox is destroyed: the listing
// of retained orphans and the next retention expiry, both reached through the
// ownership registry. Every case here must answer the same on the form that
// opened the lease metadata once for each condition; only the pages read differ.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases,
  environments,
  executionWorkspaces,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import type { OwnerProof } from "../services/owner-proof.js";
import { OWNABLE_KINDS } from "../services/recovery/ownership-registry.js";
import { REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "../services/remote-workspace-epoch-abandonment.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;
const HOUR = 60 * 60_000;
type Expiry = "ahead" | "past" | "none";
const EXPIRIES: Expiry[] = ["ahead", "past", "none"];
type LeaseValues = Partial<typeof environmentLeases.$inferInsert>;
/** What a case may change on a lease the factories make; each one makes its own task and run. */
type LeaseOverrides = Omit<LeaseValues, "issueId" | "heartbeatRunId">;
type Lease = typeof environmentLeases.$inferSelect;
type PlanNode = Record<string, unknown> & { Plans?: PlanNode[] };
/** When the last turn of a replaced sandbox was saved, against the end of the run that used it. */
type Save = "a save after the run's end" | "a save at the run's end, to the millisecond" | "a save before the run's end"
  | "no save" | "a run without an end";

suite("retained orphan sandbox lease reads", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID();
  const kind = OWNABLE_KINDS.find((entry) => entry.id === "environment_retained_orphan_sandbox")!;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-retained-orphan-lease-reads-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "RLR",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(environments).values({ id: environmentId, name: "Fake Sandbox", driver: "sandbox",
      status: "active", config: { provider: "fake", image: "ubuntu:24.04" } });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(async () => {
    await db.delete(activityLog);
    await db.delete(issueRecoveryActions);
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
    await db.update(issues).set({ executionWorkspaceId: null });
    await db.delete(executionWorkspaces);
    await db.delete(issues);
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 }).catch(() => {});
    await temporary?.cleanup();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  const expiresAt = (expiry: Expiry) => expiry === "none" ? null : new Date(Date.now() + (expiry === "ahead" ? HOUR : -HOUR));

  async function task() {
    const id = randomUUID();
    await db.insert(issues).values({ id, companyId, title: "Task" });
    return id;
  }

  async function workspace(sourceIssueId: string, metadata: Record<string, unknown> | null = null) {
    const id = randomUUID();
    await db.insert(executionWorkspaces).values({ id, companyId, sourceIssueId, mode: "isolated_workspace",
      strategyType: "remote_sandbox", name: "Task files", status: "active", providerType: "fake", metadata });
    return id;
  }

  async function run(issueId: string, status: string, extra: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, invocationSource: "on_demand",
      status, nextEventSeq: 1, ...extra });
    return id;
  }

  const stopped = (leaseId: string, runId: string, providerLeaseId: string) => ({ remoteExecutionTermination: {
    schema: "paperclip.remote-termination.v1", companyId, runId, leaseId, provider: "fake", providerLeaseId,
    state: "stopped", confirmedAt: new Date().toISOString() } });
  const orphanMetadata = (leaseId: string, runId: string, providerLeaseId: string) => ({
    ...stopped(leaseId, runId, providerLeaseId), orphanedRunLeaseRecovery: { runId },
    sandboxStopAndRetainReceipt: { schema: "paperclip.sandbox-stop-and-retain-receipt.v1", requestId: randomUUID(),
      companyId, runId, leaseId, provider: "fake", providerLeaseId, builtinProvider: "fake", method: "builtin.stopLease",
      confirmedAt: new Date().toISOString() } });
  const sandboxOf = (leaseId: string) => `sandbox://fake/${leaseId}`;

  async function insert(values: LeaseValues & { id: string; issueId: string; heartbeatRunId: string }) {
    await db.insert(environmentLeases).values({ companyId, environmentId, status: "released", cleanupStatus: "success",
      leasePolicy: "ephemeral", provider: "fake", providerLeaseId: sandboxOf(values.id),
      acquiredAt: new Date(Date.now() - 60_000), releasedAt: new Date(), ...values });
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, values.id));
    return row!;
  }

  /** An ephemeral lease the orphaned-run settle stopped and kept. */
  async function orphan(extra: LeaseOverrides & { runStatus?: string; runExtra?: Partial<typeof heartbeatRuns.$inferInsert>;
    hold?: Record<string, unknown> } = {}) {
    const { runStatus = "failed", runExtra, hold, ...values } = extra;
    const id = values.id ?? randomUUID(), issueId = await task(), heartbeatRunId = await run(issueId, runStatus, runExtra);
    return insert({ id, issueId, heartbeatRunId, ...values,
      metadata: { ...orphanMetadata(id, heartbeatRunId, values.providerLeaseId ?? sandboxOf(id)), ...hold } });
  }

  /** A reusable warm lease. `failed` is never resumed; `released` is due once
   * its task moved; `retained` is still running. */
  async function warm(status: "failed" | "released" | "retained", extra: LeaseOverrides & {
    bound?: "moved" | "same" | "none" } = {}) {
    const { bound = "moved", ...values } = extra;
    const id = values.id ?? randomUUID(), issueId = await task();
    const kept = await workspace(issueId), other = await workspace(issueId);
    await db.update(issues).set({ executionWorkspaceId: bound === "none" ? null : bound === "same" ? kept : other })
      .where(eq(issues.id, issueId));
    const heartbeatRunId = await run(issueId, "succeeded");
    return insert({ id, issueId, heartbeatRunId, executionWorkspaceId: kept, status, leasePolicy: "reuse_by_environment",
      metadata: stopped(id, heartbeatRunId, values.providerLeaseId ?? sandboxOf(id)), ...values });
  }

  async function listed() {
    return (await kind.listInProgress!(db, 500, 0)).records.map((record) => record.recordId).sort();
  }

  async function answers(now = new Date()) {
    return { listed: await listed(), due: (await kind.nextDueAt!(db, now))?.getTime() ?? null };
  }

  const held = { listed: [], due: null };

  it.each(["queued", "scheduled_retry", "running"].flatMap((status) => EXPIRIES.map((expiry) => [status, expiry] as const)))(
    "1. never lists or wakes for a lease whose run is %s (expiry %s)", async (runStatus, expiry) => {
      await orphan({ runStatus, expiresAt: expiresAt(expiry) });
      expect(await answers()).toEqual(held);
    });

  it.each(EXPIRIES)("2. keeps a sandbox with a prepared native workspace export (expiry %s)", async (expiry) => {
    const id = randomUUID();
    await orphan({ id, expiresAt: expiresAt(expiry), runExtra: { runtimeMode: "native", runnerProfileJson: {
      nativeExecutionInput: { workspace: { access: "write" } },
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared",
        descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), workspaceId: "w", remoteCwd: "/work",
        leaseId: id, providerLeaseId: `sandbox://fake/${id}` } } } });
    expect(await answers()).toEqual(held);
  });

  it.each([
    ["nativeWorkspaceExportResume", { requestId: "r" }],
    ["sandboxStopAndRetain", { requestedAt: "x" }],
    ["workspaceRestoreRecovery", { schema: "v1" }],
    ["workspaceRecoveryCleanup", { runId: "r" }],
    ["reusableSandboxKeptAfterReplacement", { at: "x" }],
    ["pendingCleanupInFlight", true],
    ["legacyShutdownWorkspaceSettlement", { state: "pending" }],
  ] as const)("3. keeps a lease holding %s, whatever its expiry", async (key, value) => {
    for (const expiry of EXPIRIES) await orphan({ expiresAt: expiresAt(expiry), hold: { [key]: value } });
    expect(await answers()).toEqual(held);
  });

  const setAsideFiles = (lease: Lease) => workspace(lease.issueId!, { remoteWorkspaceAbandonedEpochs: [{
    schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA, epoch: 1, runId: lease.heartbeatRunId, snapshotId: null,
    location: { environmentId, leaseId: lease.id, providerLeaseId: lease.providerLeaseId, remoteCwd: "/work" },
    abandonedAt: new Date().toISOString(), retainUntil: new Date(Date.now() + 24 * HOUR).toISOString() }] });

  it("4. keeps a sandbox whose task files were set aside and not released", async () => {
    for (const expiry of EXPIRIES) await setAsideFiles(await orphan({ expiresAt: expiresAt(expiry) }));
    expect(await answers()).toEqual(held);
  });

  it.each(["active", "retained", "pending_cleanup"])("5. keeps a sandbox another %s lease holds", async (status) => {
    for (const expiry of EXPIRIES) {
      const lease = await orphan({ expiresAt: expiresAt(expiry) });
      await insert({ id: randomUUID(), issueId: lease.issueId!, heartbeatRunId: lease.heartbeatRunId!, status,
        providerLeaseId: lease.providerLeaseId, metadata: {} });
    }
    expect(await answers()).toEqual(held);
  });

  it.each(["recovery action", "queued run", "scheduled_retry run", "running run"])(
    "6. holds a lease for an open %s until its retention window ends", async (reference) => {
      for (const expiry of EXPIRIES) {
        const lease = await orphan({ expiresAt: expiresAt(expiry) });
        if (reference === "recovery action") {
          await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: lease.issueId!, kind: "stranded_issue",
            ownerType: "system", cause: "orphaned_run", fingerprint: lease.id, nextAction: "resume", status: "active" });
        } else {
          await run(lease.issueId!, reference.split(" ")[0]!);
        }
        expect(await answers()).toEqual({
          listed: expiry === "past" ? [lease.id] : [],
          due: expiry === "ahead" ? lease.expiresAt!.getTime() : null,
        });
        await db.delete(environmentLeases);
      }
    });

  it.each(["failed", "released", "retained"] as const)(
    "7. never lists an older %s row of a sandbox that has a newer one, also at the same creation time", async (status) => {
      const createdAt = new Date(Date.now() - HOUR);
      for (const newerCreatedAt of [new Date(createdAt.getTime() + 1000), createdAt]) {
        const [low, high] = [randomUUID(), randomUUID()].sort() as [string, string];
        const older = await warm(status, { id: low, createdAt });
        const newer = await warm(status, { id: high, createdAt: newerCreatedAt, providerLeaseId: older.providerLeaseId });
        // Two retained rows are also two live leases on the sandbox.
        expect(await listed()).toEqual(status === "retained" ? [] : [newer.id]);
        await db.delete(environmentLeases);
      }
    });

  it.each(["released", "retained"] as const)(
    "8. keeps a %s warm lease its task can still resume", async (status) => {
      await warm(status, { bound: "same" });
      await warm(status, { bound: "none" });
      const taken = await warm(status);
      await db.update(issues).set({ executionWorkspaceId: taken.executionWorkspaceId })
        .where(eq(issues.id, await task()));
      expect(await answers()).toEqual(held);
    });

  it("9. keeps a lease without a confirmed stop that names it and its run", async () => {
    for (const receipt of [
      { state: "stopped", leaseId: "other" }, { state: "stopped", runId: "other" }, { state: "pending" },
    ]) {
      const lease = await warm("failed", { expiresAt: expiresAt("past") });
      await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination: {
        leaseId: lease.id, runId: lease.heartbeatRunId, ...receipt } } }).where(eq(environmentLeases.id, lease.id));
    }
    await warm("failed", { metadata: {} });
    expect(await answers()).toEqual(held);
  });

  it("10. lists every lease nothing holds: no expiry, past, ahead, and at the exact expiry", async () => {
    const ids: string[] = [];
    for (const expiry of EXPIRIES) {
      ids.push((await orphan({ expiresAt: expiresAt(expiry) })).id);
      for (const status of ["failed", "released", "retained"] as const) {
        ids.push((await warm(status, { expiresAt: expiresAt(expiry) })).id);
      }
    }
    expect(await answers()).toEqual({ listed: ids.sort(), due: null });

    await db.delete(environmentLeases);
    const boundary = new Date(Date.now() + HOUR);
    const lease = await orphan({ expiresAt: boundary });
    await run(lease.issueId!, "queued");
    expect((await kind.nextDueAt!(db, new Date(boundary.getTime() - 1)))?.getTime()).toBe(boundary.getTime());
    expect(await kind.nextDueAt!(db, boundary)).toBeNull();
    // The listing reads the database clock, so each side of its boundary is set and listed in one transaction.
    const listedWithExpiry = (ahead: string) => db.transaction(async (tx) => {
      await tx.update(environmentLeases).set({ expiresAt: sql`now() + ${ahead}::interval` }).where(eq(environmentLeases.id, lease.id));
      return (await kind.listInProgress!(tx as unknown as typeof db, 500, 0)).records.map((record) => record.recordId);
    });
    expect(await listedWithExpiry("0 microseconds")).toEqual([lease.id]);
    expect(await listedWithExpiry("1 microsecond")).toEqual([]);
  });

  it("11. lists an older row once it is the newest one left", async () => {
    const older = await warm("failed", { createdAt: new Date(Date.now() - HOUR) });
    const newer = await warm("failed", { providerLeaseId: older.providerLeaseId });
    expect(await listed()).toEqual([newer.id]);
    await db.delete(environmentLeases).where(eq(environmentLeases.id, newer.id));
    expect(await listed()).toEqual([older.id]);
  });

  it.each([
    ["no value", null, false],
    ["JSON null", sql`'null'::jsonb`, true],
    ["a number", sql`'7'::jsonb`, true],
    ["an array", sql`'["x"]'::jsonb`, true],
    ["an array naming a hold", sql`'["sandboxStopAndRetain"]'::jsonb`, false],
    ["a string naming a hold", sql`'"sandboxStopAndRetain"'::jsonb`, false],
  ])("12. reads metadata that is %s as before", async (_name, metadata, isListed) => {
    const lease = await warm("retained");
    await db.update(environmentLeases).set({ metadata: metadata as never }).where(eq(environmentLeases.id, lease.id));
    expect(await listed()).toEqual(isListed ? [lease.id] : []);
  });

  it("13. keeps no newest-row rule for an orphaned ephemeral lease", async () => {
    const older = await orphan({ createdAt: new Date(Date.now() - HOUR) });
    await insert({ id: randomUUID(), issueId: older.issueId!, heartbeatRunId: older.heartbeatRunId!,
      providerLeaseId: older.providerLeaseId, metadata: {} });
    expect(await listed()).toEqual([older.id]);
  });

  /** Marks the lease's sandbox as replaced and to be removed once nothing needs it, with its last turn saved as `save`
   * says. The run that used it ended between two milliseconds, as the database records it. */
  async function replaced(lease: Lease, save: Save) {
    const ended = new Date(Date.now() - HOUR / 2);
    const finishedAt = save === "a run without an end" ? null : sql`${ended.toISOString()}::timestamptz + interval '400 microseconds'`;
    await db.update(heartbeatRuns).set({ finishedAt: finishedAt as never }).where(eq(heartbeatRuns.id, lease.heartbeatRunId!));
    const offset = save === "a save before the run's end" ? -1 : save === "a save at the run's end, to the millisecond" ? 0 : 60_000;
    const { nativeHarnessBackup: _, ...metadata } = lease.metadata!;
    await db.update(environmentLeases).set({ metadata: { ...metadata,
      reusableSandboxKeptAfterReplacement: { disposition: "retire" },
      ...(save === "no save" ? {} : { nativeHarnessBackup: { schema: "paperclip.native-harness-backup-stamp.v2",
        normalizedSessionId: "session", runnerInstanceId: "runner", sessionScopeSha256: "a".repeat(64),
        sourceProviderLeaseId: lease.providerLeaseId, authorizedProviderLeaseId: lease.providerLeaseId,
        manifestSha256: `sha256:${"b".repeat(64)}`, completedAt: new Date(ended.getTime() + offset).toISOString() } }),
    } }).where(eq(environmentLeases.id, lease.id));
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
    return row!;
  }

  it.each([
    ["a save after the run's end", true],
    ["a save at the run's end, to the millisecond", true],
    ["a save before the run's end", false],
    ["no save", false],
    ["a run without an end", false],
  ] as const)("15. lists a replaced sandbox only when its last turn is saved: %s", async (save, removable) => {
    const ids: string[] = [];
    for (const expiry of EXPIRIES) {
      const values = { expiresAt: expiresAt(expiry) };
      ids.push((await replaced(await orphan(values), save)).id);
      for (const status of ["failed", "released", "retained"] as const) {
        ids.push((await replaced(await warm(status, values), save)).id);
      }
    }
    expect(await answers()).toEqual({ listed: removable ? ids.sort() : [], due: null });
    await db.delete(environmentLeases);

    // With an open reference as well: a saved one waits for the retention window to end; an unsaved one is never woken for.
    for (const expiry of EXPIRIES) {
      const lease = await replaced(await orphan({ expiresAt: expiresAt(expiry) }), save);
      await run(lease.issueId!, "queued");
      expect(await answers()).toEqual({
        listed: removable && expiry === "past" ? [lease.id] : [],
        due: removable && expiry === "ahead" ? lease.expiresAt!.getTime() : null,
      });
      await db.delete(environmentLeases);
    }
  });

  async function settleAfter(change: (lease: Lease) => Promise<unknown>, make: () => Promise<Lease>) {
    const lease = await make();
    const record = (await kind.listInProgress!(db, 500, 0)).records.find((entry) => entry.recordId === lease.id)!;
    await change(lease);
    const outcome = await kind.settle!(db, record, { now: new Date(), proof: { reason: "pid_dead" } as OwnerProof });
    const [after] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
    return { outcome, after: { status: after!.status, cleanupStatus: after!.cleanupStatus },
      before: { status: lease.status, cleanupStatus: lease.cleanupStatus } };
  }

  const takenAgain = (lease: Lease) => run(lease.issueId!, "running")
    .then((heartbeatRunId) => insert({ id: randomUUID(), issueId: lease.issueId!, heartbeatRunId, status: "active",
      leasePolicy: lease.leasePolicy, providerLeaseId: lease.providerLeaseId, cleanupStatus: null, metadata: {} }));
  const orphanAhead = () => orphan({ expiresAt: expiresAt("ahead") });
  const replacedSaved = async () => replaced(await warm("failed"), "a save after the run's end");

  it.each([
    ["an orphan whose sandbox a run takes again", orphanAhead, takenAgain, "provider_resource_shared"],
    ["a failed warm lease whose sandbox a run takes again", () => warm("failed"), takenAgain, "no_longer_a_retained_orphan"],
    ["a running warm lease whose sandbox a run takes again", () => warm("retained"), takenAgain, "no_longer_a_retained_orphan"],
    ["an orphan whose task gets a queued run", orphanAhead,
      (lease: Lease) => run(lease.issueId!, "queued"), "issue_run_pending"],
    ["a warm lease whose task moves back", () => warm("released"),
      (lease: Lease) => db.update(issues)
        .set({ executionWorkspaceId: lease.executionWorkspaceId }).where(eq(issues.id, lease.issueId!)),
      "no_longer_a_retained_orphan"],
    ["an orphan whose task files are set aside", orphanAhead, setAsideFiles, "workspace_preservation_pending"],
    ["a running warm lease whose task files are set aside", () => warm("retained"), setAsideFiles,
      "workspace_preservation_pending"],
    ["a replaced sandbox whose save proves older than its run's end", replacedSaved,
      (lease: Lease) => replaced(lease, "a save before the run's end"), "replaced_sandbox_unsaved"],
    ["a replaced sandbox whose save is gone", replacedSaved,
      (lease: Lease) => replaced(lease, "no save"), "replaced_sandbox_unsaved"],
    ["a replaced sandbox whose run turns out to have no end", replacedSaved,
      (lease: Lease) => replaced(lease, "a run without an end"), "replaced_sandbox_unsaved"],
  ])("14. keeps %s between the listing and the settle", async (_name, make, change, reason) => {
    const { outcome, after, before } = await settleAfter(change, make);
    expect(outcome).toEqual({ settled: false, reason });
    expect(after).toEqual(before);
  });

  it.each([
    ["an orphan", orphanAhead],
    ["a failed warm lease", () => warm("failed")],
    ["a running warm lease", () => warm("retained")],
    ["a released warm lease", () => warm("released")],
    ["a replaced sandbox saved after its run's end", replacedSaved],
  ])("14. settles %s nothing changed, so each refusal above is the change's", async (_name, make) => {
    const { outcome } = await settleAfter(async () => {}, make);
    expect(outcome).toEqual({ settled: true, reason: "pid_dead" });
  });

  /** A client of its own, on one connection, that receives the database's report (auto_explain, ANALYZE and
   * BUFFERS) of every statement run on it, exactly as the registry sends it. */
  async function measuredClient(planMode: "force_custom_plan" | "force_generic_plan") {
    const reports: string[] = [];
    const measured = drizzle({ connection: { url: temporary!.connectionString, max: 1,
      onnotice: (notice: { message?: string }) => { reports.push(notice.message ?? ""); } } }) as unknown as typeof db;
    await measured.execute(sql`load 'auto_explain'`);
    for (const setting of ["auto_explain.log_min_duration = 0", "auto_explain.log_analyze = on", "auto_explain.log_buffers = on",
      "auto_explain.log_timing = off", "auto_explain.log_format = 'json'", "auto_explain.log_level = 'notice'",
      "client_min_messages = notice", `plan_cache_mode = ${planMode}`]) {
      await measured.execute(sql.raw(`set ${setting}`));
    }
    /** What the one lease statement of `call` read, and the plan the database used for it. */
    async function read<T>(call: (on: typeof db) => Promise<T>) {
      reports.length = 0;
      const result = await call(measured);
      const statements = reports.filter((report) => report.startsWith("duration:"))
        .map((report) => JSON.parse(report.slice(report.indexOf("{"))) as { "Query Text": string; Plan: PlanNode })
        .filter((report) => report["Query Text"].includes('"environment_leases"'));
      expect(statements).toHaveLength(1);
      const plan = statements[0]!.Plan;
      const indexes: unknown[] = [];
      const walk = (node: PlanNode) => { indexes.push(node["Index Name"]); node.Plans?.forEach(walk); };
      walk(plan);
      return { result, indexes, pages: Number(plan["Shared Hit Blocks"]) + Number(plan["Shared Read Blocks"]),
        // A generic plan keeps the parameter; a custom plan has its value written in.
        generic: /\$1\b/.test(JSON.stringify(plan)) };
    }
    return { read, end: () => (measured as unknown as { $client: { end(): Promise<void> } }).$client.end() };
  }

  it("opens each candidate's metadata once, on the candidate index", async () => {
    const CANDIDATES = 300;
    const issueId = await task(), runId = await run(issueId, "failed");
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "stranded_issue",
      ownerType: "system", cause: "orphaned_run", fingerprint: "cost", nextAction: "resume", status: "active" });
    const ahead = new Date(Date.now() + HOUR).toISOString();
    // Metadata large enough to be stored outside the row, as on a server.
    await db.$client.unsafe(`
      insert into environment_leases (id, company_id, environment_id, issue_id, heartbeat_run_id, status, lease_policy,
        provider, provider_lease_id, cleanup_status, expires_at, metadata)
      select gen_random_uuid(), '${companyId}', '${environmentId}', '${issueId}', '${runId}', 'released', 'ephemeral', 'fake',
        'cost-' || g, 'success', case when g % 20 = 0 then '${ahead}'::timestamptz else now() - interval '1 day' end,
        jsonb_build_object('pad', (select string_agg(md5(g::text || ':' || i), '') from generate_series(1, 100) i),
          'orphanedRunLeaseRecovery', jsonb_build_object('a', 1), 'sandboxStopAndRetainReceipt', jsonb_build_object('a', 1))
      from generate_series(1, ${CANDIDATES}) g`);
    // One candidate without the hold, so that there is a next expiry to find.
    const soft = await orphan({ expiresAt: new Date(ahead) });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: soft.issueId!, kind: "stranded_issue",
      ownerType: "system", cause: "orphaned_run", fingerprint: "soft", nextAction: "resume", status: "active" });
    await db.$client.unsafe(`
      insert into environment_leases (id, company_id, environment_id, status, lease_policy, provider, provider_lease_id, metadata)
      select gen_random_uuid(), '${companyId}', '${environmentId}', 'released', 'ephemeral', 'fake', 'ended-' || g, '{}'::jsonb
      from generate_series(1, 6000) g`);
    await db.$client.unsafe("vacuum analyze environment_leases");

    for (const mode of ["force_custom_plan", "force_generic_plan"] as const) {
      const client = await measuredClient(mode);
      try {
        const listing = await client.read((on) => kind.listInProgress!(on, 500, 0));
        const expiry = await client.read((on) => kind.nextDueAt!(on, new Date()));
        console.log(`${mode}: listing ${listing.pages} pages, next expiry ${expiry.pages} pages`);
        expect(expiry.result?.getTime()).toBe(Date.parse(ahead));
        for (const statement of [listing, expiry]) {
          expect(statement.generic).toBe(mode === "force_generic_plan");
          expect(statement.indexes).toContain("environment_leases_retained_orphan_candidate_idx");
        }
        expect(listing.pages).toBeLessThan(LISTING_PAGE_LIMIT);
        expect(expiry.pages).toBeLessThan(CANDIDATES * EXPIRY_PAGES_PER_CANDIDATE);
      } finally {
        await client.end();
      }
    }
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});

// 301 candidates. With the metadata opened once a row, the listing reads about 2,200 pages after the cases above and
// 2,800 when this case runs alone. One later condition that reads the column again adds about 900, so the limit sits
// between the two. With every condition on the column, each statement reads more than 10,000.
const LISTING_PAGE_LIMIT = 2_900;
const EXPIRY_PAGES_PER_CANDIDATE = 4;
