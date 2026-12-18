import { randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, agentTaskSessions, companies, createDb, environmentLeases, heartbeatRuns, issues,
  nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("native checkpoint maintenance", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const old = new Date(Date.now() - 10 * 86400_000);
  const temp = () => mkdtempSync(join(tmpdir(), "checkpoint-maintenance-"));
  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    pg = await startEmbeddedPostgresTestDatabase("checkpoint-maintenance-");
    db = createDb(pg.connectionString);
  });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  // Legacy controller: the attach template lived in the header. Size the encrypted
  // header, command and item near 329, 32 and 3.4 KiB, respectively.
  async function seed(closed = false) {
    const [company] = await db.insert(companies).values({ name: "Journal", issuePrefix: uniqueIssuePrefix("CJ") }).returning();
    const companyId = company!.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Agent", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Task", ...(closed ? { status: "done", completedAt: old } : {}) }).returning();
    const agentId = agent!.id, issueId = issue!.id, runId = randomUUID(), session = randomUUID();
    const binding = { companyId, issueId, runId };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", nativeSessionId: session, status: "succeeded", finishedAt: old });
    await db.insert(nativeRunFinalizations).values({ ...binding, phase: "committed", attempt: 0 });
    const root = temp();
    const template = { provider: { kind: "codex", command: "codex", instructions: "Choose a tool from the supplied schema. ".repeat(6100) } };
    const records = new Map<string, string>();
    try {
      const core = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"),
        identity: { runId, normalizedSessionId: session, runnerInstanceId: randomUUID(), environmentLeaseId: randomUUID(),
          turnId: randomUUID(), itemId: randomUUID() }, expectedRunnerVersion: "test", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      core.setCheckpointPersistence(async cp => { for (const [key, value] of cp.records) records.set(key, value); });
      core.persistRunAttachTemplate(template);
      core.queueCommand("session.snapshot", { request: "tool result: ".repeat(1800) });
      await core.flushCheckpoint();
      await core.stop();
    } finally { rmSync(root, { recursive: true }); }
    const header = JSON.parse(records.get("header")!);
    delete header.hasRunAttachTemplatePart;
    header.state.runAttachTemplate = template;
    records.delete("run-attach-template");
    records.set("header", JSON.stringify(header));
    records.set("event:1", JSON.stringify({ sourceSeq: 1, sourceEventId: "event-1", eventType: "item.completed", priority: 1,
      envelope: { kind: "event", runId, payload: { text: "item result ".repeat(166) } }, deliveryCount: 1, logicalEffectCount: 1 }));
    records.set("cursor", JSON.stringify({ ...JSON.parse(records.get("cursor")!), eventCount: 1, ackedSourceSeq: 1 }));
    const cipher = createLocalEncryptedCipher("write");
    await db.insert(nativeRunnerCheckpoints).values([...records].map(([part, contents]) => ({ ...binding, part,
      material: cipher.encrypt(JSON.stringify({ ...binding, part, contents })) })));
    const parts = async () => db.select({ part: nativeRunnerCheckpoints.part, material: nativeRunnerCheckpoints.material,
      bytes: sql<number>`pg_column_size(material)` }).from(nativeRunnerCheckpoints)
      .where(eq(nativeRunnerCheckpoints.runId, runId)).orderBy(nativeRunnerCheckpoints.part);
    const restore = async () => {
      const dir = temp();
      try {
        expect(await restoreNativeRunnerCheckpoint(db, binding, dir, session)).not.toBeNull();
        return readFileSync(join(dir, "control-plane/control-plane-state.json"));
      } finally { rmSync(dir, { recursive: true }); }
    };
    return { ...binding, session, agentId, parts, restore };
  }

  async function maintenance(options: { compact?: boolean; periodic?: boolean; expiry?: boolean; dryRun?: boolean }) {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: e => errors.push(e) });
    let now = Date.now();
    const config = { nativeCheckpointCompactionEnabled: !!options.compact, nativeHarnessBackupExpirationEnabled: !!options.expiry,
      nativeHarnessBackupPeriodicExpirationEnabled: !!options.periodic, nativeHarnessBackupExpirationDryRun: !!options.dryRun,
      nativeHarnessBackupExpirationDays: 7 };
    // The current registration in server/src/index.ts runs only startup expiry.
    const worker = config.nativeHarnessBackupExpirationEnabled ? nativeHarnessBackupExpirationService(db, {
      dryRun: config.nativeHarnessBackupExpirationDryRun, closedForDays: config.nativeHarnessBackupExpirationDays,
    }).registerCheckpointExpiration(coordinator) : undefined;
    await worker?.ready;
    return { coordinator, async tick() {
      const due = coordinator.nextWakeAt();
      expect(due, "expected a recurring maintenance deadline").not.toBeNull();
      now = due!;
      worker!.wake();
      await vi.waitFor(() => expect(coordinator.nextWakeAt() ?? 0).toBeGreaterThan(now));
      expect(errors).toEqual([]);
    } };
  }

  it("rewrites a settled legacy journal smaller, restores the identical bytes and does not rewrite twice", async () => {
    const run = await seed();
    const bytes = await run.restore(), before = await run.parts();
    const work = await maintenance({ compact: true });
    try {
      await work.tick();
      const after = await run.parts();
      const sizes = (parts: typeof before) => Object.fromEntries(parts.map(p => [p.part, p.bytes]));
      console.info("checkpoint material bytes", sizes(before), sizes(after));
      expect(after.reduce((n, p) => n + p.bytes, 0)).toBeLessThan(before.reduce((n, p) => n + p.bytes, 0));
      expect(after.map(p => p.part)).toEqual([...before.map(p => p.part), "run-attach-template"].sort());
      expect((await run.restore()).equals(bytes)).toBe(true);
      await work.tick();
      expect(await run.parts()).toEqual(after);
    } finally { await work.coordinator.stop(); }
  });

  it("leaves unsettled, leased, executing, resumable, sibling-pinned and damaged journals byte-for-byte alone", async () => {
    const unsettled = await seed(), leased = await seed(), executing = await seed(), pointer = await seed();
    const pinned = await seed(), live = await seed(), corrupt = await seed();
    await db.update(nativeRunFinalizations).set({ phase: "observed" }).where(eq(nativeRunFinalizations.runId, unsettled.runId));
    await db.insert(environmentLeases).values({ companyId: leased.companyId, heartbeatRunId: leased.runId, status: "active" });
    await db.update(issues).set({ executionRunId: executing.runId }).where(eq(issues.id, executing.issueId));
    await db.insert(agentTaskSessions).values({ companyId: pointer.companyId, agentId: pointer.agentId, taskKey: pointer.issueId,
      adapterType: "paperclip_runner", sessionParamsJson: { sessionId: pointer.session } });
    for (const f of [pinned, live]) {
      const [sibling] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
        nativeIssueId: f.issueId, nativeSessionId: f.session, runtimeMode: "native", ...(f === pinned
          ? { status: "succeeded", finishedAt: old, runnerProfileJson: { nativeHarnessFilesystemIndependence: {} } }
          : { status: "running" }) }).returning();
      await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId,
        runId: sibling!.id, phase: f === pinned ? "committed" : "observed", attempt: 0 });
    }
    await db.update(nativeRunnerCheckpoints).set({ material: {} }).where(sql`run_id = ${corrupt.runId} and part = 'cursor'`);
    const cases = [unsettled, leased, executing, pointer, pinned, live, corrupt];
    const read = () => Promise.all(cases.map(f => f.parts()));
    const before = await read();
    const work = await maintenance({ compact: true });
    try {
      await work.tick();
      expect(await read()).toEqual(before);
    } finally { await work.coordinator.stop(); }
  });

  it("keeps startup expiry one-shot by default and requires both switches for recurring expiry", async () => {
    for (const options of [{}, { periodic: true }, { expiry: true }]) {
      const work = await maintenance(options);
      try { expect(work.coordinator.nextWakeAt()).toBeNull(); } finally { await work.coordinator.stop(); }
    }
  });

  it.each([true, false])("rechecks closures after startup, retains a resume pointer and respects dryRun=%s", async dryRun => {
    const work = await maintenance({ expiry: true, periodic: true, dryRun });
    try {
      const eligible = await seed(true), held = await seed(true);
      await db.insert(agentTaskSessions).values({ companyId: held.companyId, agentId: held.agentId,
        taskKey: held.issueId, adapterType: "paperclip_runner", lastRunId: held.runId });
      const prior = await held.parts();
      await work.tick();
      expect(await eligible.parts()).toHaveLength(dryRun ? 4 : 0);
      expect(await held.parts()).toEqual(prior);
    } finally { await work.coordinator.stop(); }
  });
});
