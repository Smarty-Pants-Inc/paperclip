import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agentInstructionWorkingCopies as copies, agents, closeFileStorageDb, companies, createDb, heartbeatRuns, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { agentInstructionWorkingCopyService } from "./agent-instruction-working-copies.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { notifyDirectoryCleanup } from "./directory-cleanup-notifications.js";
import { notifyInstructionCollection } from "./instruction-collection-notifications.js";
import { notifyInstructionCommit } from "./instruction-commit-notifications.js";

// The saved copies of an agent's files wait in three queues. A change names one run, one company or everything. These
// tests look only at the database, the folders on disk, the coordinator's next wake time and whether the queue is settled.
const HOUR = 3_600_000;
const WAIT = { timeout: 15_000, interval: 50 };
type Service = ReturnType<typeof agentInstructionWorkingCopyService>;
type Register = Service["registerDirectoryCleanupWork"];
type Notify = typeof notifyDirectoryCleanup;

describe("queues of saved agent-file copies", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator>;
  let errors: unknown[];
  let companyA: { id: string; agentId: string };
  let companyB: { id: string; agentId: string };

  async function company(name: string) {
    const id = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id, name, issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId: id, name: "Owner", adapterConfig: {} });
    return { id, agentId };
  }

  /** One stopped run whose saved copy is due at `at`; null is due at once. */
  async function copy(owner: { id: string; agentId: string }, at: number | null, values: Partial<typeof copies.$inferInsert> = {}) {
    const runId = randomUUID();
    const folder = path.join(home, runId);
    await fs.mkdir(path.join(folder, "files"), { recursive: true });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: owner.id, agentId: owner.agentId,
      invocationSource: "on_demand", status: "succeeded" });
    await db.insert(copies).values({ runId, companyId: owner.id, agentId: owner.agentId, responsibleUserId: "user",
      entryFile: "AGENTS.md", baseHash: "base", localRoot: path.join(folder, "files"), executionRoot: path.join(folder, "files"),
      location: "local", state: "saved", processStoppedAt: new Date(), nextAttemptAt: at === null ? null : new Date(at),
      receipt: { schema: "paperclip.agent-files.v1", cleanupPending: true }, ...values });
    return runId;
  }

  const change = (notify: Notify, scope: Parameters<Notify>[1], write: (tx: Db) => Promise<unknown> = async () => {}) =>
    db.transaction(async tx => { await notify(tx, scope); await write(tx as unknown as Db); });
  const folders = async (runIds: string[]) => {
    const present = new Set(await fs.readdir(home));
    return runIds.filter(id => present.has(id));
  };
  /** Runs whose cleanup was recorded as finished, once for each time that was written. */
  const finished = async () =>
    (await db.execute<{ run_id: string }>(sql`select run_id from finished_cleanups order by run_id`)).map(row => row.run_id);
  /** The queue has read every change, no pass is running, and it wakes next at `at`. A running pass has no wake time. */
  const settlesAt = (worker: ReturnType<Register>, at: number | null) => vi.waitFor(() =>
    expect({ reconciled: worker.reconciliationSnapshot().reconciled, wake: coordinator.nextWakeAt() }).toEqual({ reconciled: true, wake: at }), WAIT);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("instruction-copy-queue-scopes-");
    db = createDb(database.connectionString);
    await db.execute(sql`create table finished_cleanups (run_id uuid not null)`);
    await db.execute(sql`create function record_finished_cleanup() returns trigger language plpgsql as $$
      begin insert into finished_cleanups values (new.run_id); return new; end $$`);
    await db.execute(sql`create trigger record_finished_cleanup after update on agent_instruction_working_copies for each row
      when (new.receipt->>'cleanupPending' = 'false') execute function record_finished_cleanup()`);
  }, 90_000);
  afterAll(async () => {
    if (db) { await closeFileStorageDb(db, 1); await db.$client.end({ timeout: 1 }); }
    await database?.cleanup();
  });
  beforeEach(async () => {
    home = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "instruction-copy-queue-scopes-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    await db.execute(sql`truncate finished_cleanups`);
    await db.delete(copies);
    companyA = await company("A");
    companyB = await company("B");
    errors = [];
    coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
  });
  afterEach(async () => {
    await coordinator.stop();
    vi.unstubAllEnvs();
    await fs.rm(home, { recursive: true, force: true });
  });

  it("cleans each due folder once, whatever the change names, and leaves the others until their time", async () => {
    const start = Date.now();
    const due: string[] = [], waiting: string[] = [];
    for (let i = 0; i < 28; i++) due.push(await copy(i % 4 ? companyA : companyB, i % 2 ? null : start - i));
    for (let i = 0; i < 6; i++) waiting.push(await copy(i % 2 ? companyB : companyA, start + HOUR + i));
    const worker = agentInstructionWorkingCopyService(db).registerDirectoryCleanupWork(coordinator, () => true, async () => true);
    await worker.ready;
    await settlesAt(worker, start + HOUR);
    expect(await finished()).toEqual([...due].sort());
    expect(await folders(due)).toEqual([]);
    expect(await folders(waiting)).toEqual(waiting);

    // Several changes that each name one run: new runs, and one that waited and is due now.
    const [early, ...later] = waiting as [string, ...string[]];
    const added = [await copy(companyA, null), await copy(companyB, null), await copy(companyA, null)];
    await change(notifyDirectoryCleanup, { companyId: companyA.id, runId: added[0]! });
    await change(notifyDirectoryCleanup, { companyId: companyB.id, runId: added[1]! });
    await change(notifyDirectoryCleanup, { companyId: companyA.id, runId: added[2]! });
    await change(notifyDirectoryCleanup, { companyId: companyA.id, runId: early },
      tx => tx.update(copies).set({ nextAttemptAt: new Date() }).where(eq(copies.runId, early)));
    await settlesAt(worker, start + HOUR + 1);
    expect(await finished()).toEqual([...due, ...added, early].sort());
    expect(await folders([...added, early])).toEqual([]);
    expect(await folders(later)).toEqual(later);

    // A change that names a whole company takes that company's runs and no other's.
    const ofB = later.filter((_, index) => index % 2 === 0), ofA = later.filter((_, index) => index % 2 === 1);
    await change(notifyDirectoryCleanup, { companyId: companyB.id },
      tx => tx.update(copies).set({ nextAttemptAt: new Date() }).where(inArray(copies.runId, ofB)));
    await settlesAt(worker, start + HOUR + 2);
    expect(await finished()).toEqual([...due, ...added, early, ...ofB].sort());
    expect(await folders(later)).toEqual(ofA);

    // A change without a scope takes everything.
    await change(notifyDirectoryCleanup, undefined,
      tx => tx.update(copies).set({ nextAttemptAt: new Date() }).where(inArray(copies.runId, ofA)));
    await settlesAt(worker, null);
    expect(await finished()).toEqual([...due, ...added, ...waiting].sort());
    expect(await folders([...due, ...added, ...waiting])).toEqual([]);
    expect(errors).toEqual([]);
  }, 60_000);

  it.each<[string, (service: Service) => Register, Notify, Partial<typeof copies.$inferInsert>]>([
    ["cleanup", service => service.registerDirectoryCleanupWork, notifyDirectoryCleanup, {}],
    ["collection", service => service.registerStoppedCollectionWork, notifyInstructionCollection,
      { state: "pending_collection", processStoppedAt: null, receipt: null }],
    ["commit", service => service.registerCapturedCommitWork, notifyInstructionCommit,
      { state: "pending_commit", receipt: null }],
  ])("forgets only the named run of the named company in the %s queue", async (_name, register, notify, values) => {
    const start = Date.now();
    const first = await copy(companyA, start + HOUR, values);
    const second = await copy(companyA, start + HOUR + 1, values);
    await copy(companyB, start + HOUR + 2, values);
    const settle = (runId: string) => (tx: Db) => tx.update(copies)
      .set({ state: "resolved", receipt: null, nextAttemptAt: null }).where(eq(copies.runId, runId));
    const worker = register(agentInstructionWorkingCopyService(db))(coordinator, () => true, async () => true);
    await worker.ready;
    await settlesAt(worker, start + HOUR);

    // Another company's change that names the run is not about this company's run. It arrives together with a change
    // that is, and only the latter's run leaves the queue.
    await change(notify, { companyId: companyB.id, runId: first });
    await change(notify, { companyId: companyA.id, runId: second }, settle(second));
    const extra = await copy(companyA, start + HOUR - 1, values);
    await change(notify, { companyId: companyA.id, runId: extra });
    await settlesAt(worker, start + HOUR - 1);
    await change(notify, { companyId: companyA.id, runId: extra }, settle(extra));
    await settlesAt(worker, start + HOUR);
    await change(notify, { companyId: companyA.id, runId: first }, settle(first));
    await settlesAt(worker, start + HOUR + 2);
    await change(notify, { companyId: companyB.id }, tx => tx.delete(copies).where(eq(copies.companyId, companyB.id)));
    await settlesAt(worker, null);
    expect(errors).toEqual([]);
  }, 60_000);
});
