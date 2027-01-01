// test-budget:allow-standalone-db: the deadline and the buffer counts span the whole instance.
import { randomBytes, randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, heartbeatRuns, issues,
} from "@paperclipai/db";
import { PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS } from "@paperclipai/adapter-utils";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import {
  nextWarmSandboxStopAt, warmSandboxExpiryCandidateCondition, WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS,
} from "../services/warm-sandbox-expiry.js";

describe("next warm sandbox deadline", () => {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  const lastUsedAt = new Date("2025-06-01T12:00:00Z");
  const base = lastUsedAt.getTime() + WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("warm-deadline-");
    db = createDb(database.connectionString, { maxConnections: 1 });
    await db.insert(companies).values({ id: companyId, name: "Timers", issuePrefix: "TMR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(async () => {
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
  });
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function lease() {
    const heartbeatRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: heartbeatRunId, companyId, agentId, status: "succeeded" });
    const row = { id: randomUUID(), heartbeatRunId, companyId, issueId, status: "retained", lastUsedAt,
      provider: "fake", providerLeaseId: randomUUID(), leasePolicy: "reuse_by_environment" };
    await db.insert(environmentLeases).values(row);
    return row;
  }

  it("agrees with the stop guard, including a successor bound by either task column", async () => {
    expect(await nextWarmSandboxStopAt(db)).toBeNull();
    const first = await lease(), later = await lease();
    await db.update(environmentLeases).set({ issueId: null, metadata: { warmSandboxIdleTimeoutMs: 6000 } })
      .where(eq(environmentLeases.id, later.id));
    const firstId = eq(environmentLeases.id, first.id);
    async function check(expected: number | null) {
      const allowed = await db.select({ id: environmentLeases.id }).from(environmentLeases)
        .where(warmSandboxExpiryCandidateCondition());
      expect(allowed.map(r => r.id).sort()).toEqual((expected == null ? [later.id] : [first.id, later.id]).sort());
      expect(await nextWarmSandboxStopAt(db)).toBe(expected ?? base + 6000);
    }
    for (const key of ["nativeWorkspaceExportResume", "sandboxStopAndRetain", "workspaceRestoreRecovery",
      "workspaceRecoveryCleanup", "portableTaskSuccessor", "reusableLeaseSuccessor", "reusableSandboxKeptAfterReplacement"]) {
      await db.update(environmentLeases).set({ metadata: { [key]: null, warmSandboxIdleTimeoutMs: 1 } }).where(firstId);
      await check(null);
    }
    await db.update(environmentLeases).set({ metadata: { warmSandboxIdleTimeoutMs: 2, warmExpiryRecheckAt: base + 25,
      reusableSandboxLeaseSuperseded: { reason: "harness_backup_restored_elsewhere" } } }).where(firstId);
    await check(base + 25);
    const successor = randomUUID();
    await db.insert(heartbeatRuns).values({ id: successor, companyId, agentId, status: "running",
      scopeKind: "issue", issueId, nativeIssueId: issueId });
    await db.update(heartbeatRuns).set({ issueId: null }).where(eq(heartbeatRuns.id, successor));
    await check(null);
    await db.update(heartbeatRuns).set({ issueId, nativeIssueId: null }).where(eq(heartbeatRuns.id, successor));
    await check(null);
    await db.update(heartbeatRuns).set({ status: "queued" }).where(eq(heartbeatRuns.id, successor));
    await check(base + 25);
    const peer = randomUUID();
    await db.insert(environmentLeases).values({ ...first, id: peer, status: "pending_cleanup" });
    await check(null);
    await db.update(environmentLeases).set({ status: "released" }).where(eq(environmentLeases.id, peer));
    await check(base + 25);
    await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, first.heartbeatRunId));
    await check(null);
  });

  it("preserves old, malformed, fractional and capped windows and non-object metadata", async () => {
    await lease();
    const max = base + PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS;
    expect(await nextWarmSandboxStopAt(db)).toBe(max);
    for (const value of [null, "1", -1, 0, false, {}, [], 2 * PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS]) {
      await db.update(environmentLeases).set({ metadata: { warmSandboxIdleTimeoutMs: value, warmExpiryRecheckAt: "9" } });
      expect(await nextWarmSandboxStopAt(db)).toBe(max);
    }
    await db.update(environmentLeases).set({ metadata: { warmSandboxIdleTimeoutMs: 1.5, warmExpiryRecheckAt: 2 } });
    expect(await nextWarmSandboxStopAt(db)).toBe(base + 1.5);
    await db.execute(sql`update environment_leases set metadata = '["sandboxStopAndRetain"]'::jsonb`);
    expect(await nextWarmSandboxStopAt(db)).toBeNull();
    await db.execute(sql`update environment_leases set metadata = 'null'::jsonb`);
    expect(await nextWarmSandboxStopAt(db)).toBe(max);
  });

  it("reads large lease metadata once, not once per test and deadline expression", async () => {
    for (let i = 0; i < 24; i++) {
      const row = await lease();
      await db.update(environmentLeases).set({ metadata: { padding: randomBytes(96_000).toString("hex"),
        warmSandboxIdleTimeoutMs: 1000 - i, warmExpiryRecheckAt: 1 } }).where(eq(environmentLeases.id, row.id));
    }
    await db.execute(sql`analyze environment_leases`);
    const sent: { query: string; params: unknown[] }[] = [];
    db.$client.options.debug = (_connection, query, params) => { sent.push({ query, params: [...params] }); };
    expect(await nextWarmSandboxStopAt(db)).toBe(base + 977);
    expect(sent).toHaveLength(1);
    async function pages(query: string, params: unknown[] = []) {
      const [row] = await db.$client.unsafe(`explain (analyze, buffers, timing off, format json) ${query}`, params as never[]);
      const { Plan } = (row!["QUERY PLAN"] as [{ Plan: Record<string, number> }])[0];
      return Plan["Shared Hit Blocks"]! + Plan["Shared Read Blocks"]!;
    }
    const once = await pages("select count(metadata #> '{}') from environment_leases");
    expect(once).toBeGreaterThan(300);
    expect(await pages(sent[0]!.query, sent[0]!.params)).toBeLessThan(once * 2);
  });
});
