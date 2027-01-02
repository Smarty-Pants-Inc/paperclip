// Fork: a turn has ended and the person has the answer, but its save never reached the store. Then the newest state of the conversation lay on
// a server's disk alone until somebody wrote again, and when the disk was gone first, the conversation went on without that turn. Real queue,
// PostgreSQL, store boundary, executor and Runner, and server processes that are killed. The sandbox provider and the model are stand-ins.
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { cp } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentTaskSessions, environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { logger } from "../../middleware/logger.js";
import { STORAGE_OUTAGE_WAIT } from "../../storage/storage-unavailable.js";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { finishedTurnSave, registerFinishedTurnSaves, saveFinishedTurn } from "./finished-turn-save.fork.js";
import { buildNativeHarnessBackupManifest, warmCheckpointRepeat, warmIdleCloseRetryTiming } from "./native-session-executor.js";

const FIRST = "Check March.", SECOND = "Check April too.", THIRD = "Check May as well.";
const wait = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

describeEmbeddedPostgres("a finished turn whose save never reached the store", () => {
  const fixture = nativeRestartFixture(), store = objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 3);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, ends: (() => unknown)[] = [], uploads: string[] = [];
  const pauses = structuredClone(finishedTurnSave), budgetMs = STORAGE_OUTAGE_WAIT.budgetMs, repeats = [...warmCheckpointRepeat.delaysMs], closes = { ...warmIdleCloseRetryTiming };

  /** `alone`: one server at a time, as where nobody shares the work. Otherwise this process is one of several. */
  async function task(alone = false) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", alone ? "false" : "true");
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // What an earlier case left unanswered isn't taken up in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  }
  beforeEach(() => {
    Object.assign(finishedTurnSave, { holdMs: 1_000, workMs: 3_000, storeMs: [1_000, 2_000] });
    uploads = [];
    store.hold = (method, path) => { if (method === "PUT" && path.includes("/native-harness-backups/")) uploads.push(path); return undefined; };
  });
  afterEach(async () => {
    store.refuse = () => false; store.hold = undefined;
    vi.restoreAllMocks();
    for (const end of ends.splice(0).reverse()) await end();
    await t?.close();
    Object.assign(finishedTurnSave, pauses); Object.assign(STORAGE_OUTAGE_WAIT, { budgetMs }); Object.assign(warmIdleCloseRetryTiming, closes);
    warmCheckpointRepeat.delaysMs.splice(0, Infinity, ...repeats);
    for (const name of ["PAPERCLIP_CROSS_PROCESS_WORK", "PAPERCLIP_CONTROLLER_LEASE_TTL_MS"]) vi.stubEnv(name, undefined);
  }, 180_000);

  /** This server starts to look for such turns, as index.ts has it. */
  async function looks() {
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true,
      onError: error => process.stdout.write(`finished turns: ${String((error as AggregateError).errors?.[0]?.stack ?? error)}\n`) });
    const work = registerFinishedTurnSaves(t.db, coordinator, () => true);
    ends.push(async () => { await work.stop(); await coordinator.stop(); });
    await work.ready;
  }
  /** Each save of the task: the number of its turn and its mark. */
  const saves = async () => { const ids = (await t.runs()).map(run => run.id);
    return (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => `${ids.indexOf(row.runId) + 1} ${row.status}`).sort(); };
  const folders = (controller = t.controller) => existsSync(controller) ? readdirSync(controller, { recursive: true }).map(String).filter(name => /failover-backups\/(?:warm\/)?[^/]+$/.test(name) && !name.endsWith("/warm")) : [];
  const leftOver = (controller?: string) => folders(controller).filter(name => name.includes("/.pending-") && !name.endsWith("-just-begun"));
  /** The copies of the newest turn on this disk: what was ready for the store, and the private one it was made from. */
  const copies = (controller = t.controller) => [...leftOver(controller), ...folders(controller).filter(name => name.endsWith("/warm/current"))].map(name => join(controller, name));
  const before = async () => (await t.turns()).map(turn => turn.before);
  const last = async () => (await t.runs()).at(-1)!;

  /** Turn 1 is saved and turn 2 is answered, both on the other server. The store takes nothing of turn 2, and that server falls. Then the store works again. */
  async function lostSave(other: Awaited<ReturnType<typeof t.otherServer>>) {
    await t.say(FIRST, {}, other.wakeup);
    await expect.poll(saves, { timeout: 60_000 }).toEqual(["1 current"]);
    void t.say(SECOND, {}, other.wakeup).catch(() => undefined);
    await expect.poll(() => t.heard(SECOND), { timeout: 60_000 }).toBe(1);
    store.refuse = method => method === "PUT" || method === "POST";
    await expect.poll(async () => (await last()).status, { timeout: 60_000 }).toBe("succeeded");
    await expect.poll(saves, { timeout: 30_000 }).toEqual(["1 current", "2 pending"]);
    // The turn is over for that server: it has let go of the sandbox as well, and only the save is still tried.
    const turn = await last();
    await expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, turn.id))).map(lease => lease.status), { timeout: 60_000 }).toEqual(["retained"]);
    await fall(other);
    store.refuse = () => false;
    uploads = [];
    expect(leftOver(other.controller), "the turn lies on the disk").toHaveLength(1);
  }
  async function fall(other: Awaited<ReturnType<typeof t.otherServer>>) {
    other.child.kill("SIGKILL");
    for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
  }
  /** What a server does by its own clock, until the person's words are answered. */
  async function answered(words: string) {
    const write = t.say(words).catch(() => undefined);
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(and(eq(nativeRunFinalizations.runId, (await last()).id), eq(nativeRunFinalizations.phase, "retryable_failure")));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }).catch(() => undefined);
      await settleUnrecoverableExecutions(t.db, new Date()).catch(() => undefined);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup).catch(() => undefined);
      await t.heartbeat.promoteDueScheduledRetries(new Date()).catch(() => undefined);
      await Promise.race([t.drain().catch(() => undefined), wait(20_000)]);
      return await t.heard(words) > 0 && (await last()).status === "succeeded";
    }, { timeout: 180_000, interval: 500 }).toBe(true);
    await write;
  }
  const disksAreGone = () => { for (const name of readdirSync(t.controller)) rmSync(join(t.controller, name), { recursive: true, force: true }); };

  boxIt("is stored by another server that sees the same folder, and the next message knows it when the disk is gone", async () => {
    await task();
    const other = await t.otherServer({ sameDisk: true });
    await looks();
    await lostSave(other);
    // A server that has just begun to write a copy: nobody can say yet whose it is.
    const begun = join(t.controller, leftOver()[0]!, "../warm/.pending-just-begun");
    mkdirSync(join(begun, "runner"), { recursive: true });
    // Nobody writes.
    await expect.poll(saves, { timeout: 90_000 }).toEqual(["1 superseded", "2 current", "2 upload_failed"]);
    await expect.poll(() => leftOver(), { timeout: 10_000 }).toEqual([]);
    expect(uploads, "uploads").toHaveLength(1);
    expect(await t.runs(), "no run was needed").toHaveLength(2);
    expect(existsSync(begun), "the folder that isn't known to be of this turn").toBe(true);
    disksAreGone();
    await answered(THIRD);
    expect(await before(), "turns the model already knew").toEqual([0, 1, 2]);
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
  }, 500_000);

  boxIt.each(["is still there", "is gone"])("is stored when the server lives and the store was away for longer than its own tries last; its sandbox %s", async sandbox => {
    await task();
    await t.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "example/first", lifecycleMode: "warm", idleTimeoutMs: 20_000 } }).where(eq(agents.id, t.agentId));
    Object.assign(STORAGE_OUTAGE_WAIT, { budgetMs: 1_000 }); Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 1_000 });
    warmCheckpointRepeat.delaysMs.splice(0, Infinity, 500);
    await looks();
    await t.say(FIRST); await t.drain();
    await expect.poll(saves, { timeout: 60_000 }).toEqual(["1 current"]);
    // Only the saves are refused: with its waits this short, a store that takes nothing at all would end the turn as well.
    store.refuse = (method, path) => method === "PUT" && path.includes("/native-harness-backups/");
    await t.say(SECOND); await t.drain();
    await expect.poll(async () => (await last()).status, { timeout: 60_000 }).toBe("succeeded");
    const turn = await last();
    const failed = () => t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, turn.id), eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")));
    await expect.poll(async () => (await failed()).length, { timeout: 120_000, message: "its session could not be closed" }).toBeGreaterThan(0);
    if (sandbox === "is gone") for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
    await wait(5_000);
    expect((await saves()).filter(save => save.endsWith("current"))).toEqual(["1 current"]);
    store.refuse = () => false;
    await expect.poll(async () => (await saves()).filter(save => save.endsWith("current")), { timeout: 60_000 }).toEqual(["2 current"]);
    await expect.poll(() => leftOver(), { timeout: 10_000 }).toEqual([]);
    expect((await saves()).filter(save => save.endsWith("pending"))).toEqual([]);
  }, 500_000);

  boxIt("is stored by a server alone when it starts again on the same disk", async () => {
    await task(true);
    await lostSave(await t.otherServer({ sameDisk: true }));
    await looks();
    await expect.poll(saves, { timeout: 90_000 }).toEqual(["1 superseded", "2 current", "2 upload_failed"]);
    await expect.poll(() => leftOver(), { timeout: 10_000 }).toEqual([]);
    disksAreGone();
    await answered(THIRD);
    expect(await before(), "turns the model already knew").toEqual([0, 1, 2]);
  }, 500_000);

  boxIt("is stored only by the server whose disk has it", async () => {
    await task();
    const other = await t.otherServer();
    await looks();
    await lostSave(other);
    const turn = { companyId: t.companyId, runId: (await last()).id };
    // This server waits for the other one until that is proven gone. Then it finds nothing on its own disk.
    await expect.poll(() => saveFinishedTurn(t.db, turn, AbortSignal.timeout(60_000)), { timeout: 90_000, interval: 1_000 }).toBeNull();
    await wait(3_000);
    expect(await saves(), "nothing is marked as lost").toEqual(["1 current", "2 pending"]);
    expect(uploads).toEqual([]);
    await t.otherServer({ diskOf: 0, storesFinishedTurns: true });
    await expect.poll(saves, { timeout: 90_000 }).toEqual(["1 superseded", "2 current", "2 upload_failed"]);
    await expect.poll(() => leftOver(other.controller), { timeout: 10_000 }).toEqual([]);
    await answered(THIRD);
    expect(await before(), "turns the model already knew").toEqual([0, 1, 2]);
  }, 500_000);

  boxIt("leaves the save of a message that comes during the upload in front", async () => {
    await task();
    const other = await t.otherServer({ sameDisk: true });
    await looks();
    await lostSave(other);
    let release = () => {}, held = "";
    const open = new Promise<void>(resolve => { release = resolve; });
    store.hold = (method, path) => {
      if (method !== "PUT" || !path.includes("/native-harness-backups/")) return undefined;
      uploads.push(path);
      if (uploads.length > 1) return undefined;
      held = path;
      return open;
    };
    await expect.poll(() => held, { timeout: 90_000, message: "the upload of turn 2 is under way" }).not.toBe("");
    await answered(THIRD);
    await expect.poll(async () => (await saves()).filter(save => save.endsWith("current")), { timeout: 60_000 }).toEqual(["3 current"]);
    release();
    await expect.poll(async () => (await saves()).filter(save => save.endsWith("pending")), { timeout: 60_000 }).toEqual([]);
    await expect.poll(() => leftOver(), { timeout: 30_000 }).toEqual([]);
    await wait(3_000);
    expect((await saves()).filter(save => /current|superseded/.test(save))).toEqual(["1 superseded", "3 current"]);
    expect(await before(), "turns the model already knew").toEqual([0, 1, 2]);
  }, 500_000);

  boxIt("is not made of a turn that was cut off", async () => {
    await task();
    const other = await t.otherServer({ sameDisk: true });
    await t.say(FIRST, {}, other.wakeup);
    await expect.poll(saves, { timeout: 60_000 }).toEqual(["1 current"]);
    await t.endlessNextTurn();
    void t.say(SECOND, {}, other.wakeup).catch(() => undefined);
    await expect.poll(() => t.heard(SECOND), { timeout: 60_000 }).toBe(1);
    await fall(other);
    // Its server had begun to save it: a row that waits, and a folder in its name.
    const cut = await last(), [source] = copies(), [save] = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    await remake(source!, join(source!, "../../.pending-custody-cut"), cut, { runId: cut.id, lifecycle: "suspended" });
    await t.db.insert(nativeHarnessBackups).values({ companyId: t.companyId, issueId: t.issueId, runId: cut.id, scopeDigest: save!.scopeDigest, manifestSha256: save!.manifestSha256, reference: {} });
    await looks();
    await expect.poll(async () => { await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }).catch(() => undefined); return (await t.runs()).find(run => run.id === cut.id)!.finishedAt !== null; }, { timeout: 90_000, interval: 1_000 }).toBe(true);
    await wait(5_000);
    expect(await saveFinishedTurn(t.db, { companyId: t.companyId, runId: cut.id }, AbortSignal.timeout(60_000))).toBeNull();
    expect((await saves()).filter(name => /^1|^2/.test(name))).toEqual(["1 current", "2 pending"]);
  }, 500_000);

  boxIt("is not made of a copy in which the turn was still at work", async () => {
    await task();
    const other = await t.otherServer({ sameDisk: true });
    await lostSave(other);
    for (const copy of copies()) await remake(copy, copy, await last(), {}, { activeProviderTurnId: "still-at-work" });
    await refused();
  }, 500_000);

  boxIt("is uploaded once when two servers see the same folder", async () => {
    await task();
    const other = await t.otherServer({ sameDisk: true });
    await t.otherServer({ sameDisk: true, storesFinishedTurns: true });
    await looks();
    await lostSave(other);
    // Long enough for the second server to come to it as well.
    store.hold = (method, path) => method === "PUT" && path.includes("/native-harness-backups/") ? (uploads.push(path), wait(8_000)) : undefined;
    await expect.poll(saves, { timeout: 120_000 }).toEqual(["1 superseded", "2 current", "2 upload_failed"]);
    await wait(12_000);
    expect(uploads, "uploads").toHaveLength(1);
    expect(await saves()).toEqual(["1 superseded", "2 current", "2 upload_failed"]);
    expect(leftOver()).toEqual([]);
  }, 500_000);

  boxIt.each(["damaged", "half written"])("is not stored from a copy that is %s: the log says so once, and the save before it stays", async how => {
    await task();
    const other = await t.otherServer({ sameDisk: true });
    await lostSave(other);
    for (const copy of copies()) {
      if (how === "half written") rmSync(join(copy, "manifest.json"));
      else writeFileSync(join(copy, "runner", "runner-state.json"), `${readFileSync(join(copy, "runner", "runner-state.json"), "utf8")} `);
    }
    await refused();
  }, 500_000);

  // A large server has many conversations whose last turn is in no save and on no disk of it. They are asked about first when they are newer.
  boxIt("is found behind more than a thousand newer ones that nobody can store", async () => {
    await task();
    await lostSave(await t.otherServer({ sameDisk: true }));
    await t.db.execute(sql`with others as (insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, driver_kind, native_issue_id, native_session_id, finished_at)
        select ${t.companyId}::uuid, ${t.agentId}::uuid, 'succeeded', 'native', 'pi_rpc', ${t.issueId}::uuid, gen_random_uuid(), now() + n * interval '1 millisecond' from generate_series(1, 1100) n returning id)
      insert into agent_task_sessions (company_id, agent_id, adapter_type, task_key, last_run_id) select ${t.companyId}::uuid, ${t.agentId}::uuid, 'paperclip_runner', 'other-' || id, id from others`);
    const rows = async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status).sort();
    await looks();
    await expect.poll(rows, { timeout: 120_000 }).toEqual(["current", "superseded", "upload_failed"]);
    expect(uploads, "uploads").toHaveLength(1);
    await t.db.execute(sql`delete from agent_task_sessions where agent_id = ${t.agentId}::uuid and task_key like 'other-%'`);
    await t.db.execute(sql`delete from heartbeat_runs where agent_id = ${t.agentId}::uuid and native_session_id is not null and not exists (select 1 from native_run_finalizations f where f.run_id = heartbeat_runs.id)`);
  }, 500_000);

  // The upload is written down only once the copy is packed and encrypted. Nothing in the database names a turn whose server fell before that.
  boxIt("is stored from the private copy when its server fell before the upload was written down", async () => {
    await task();
    const other = await t.otherServer({ sameDisk: true });
    await lostSave(other);
    await t.db.delete(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "pending")));
    rmSync(join(t.controller, leftOver()[0]!, "manifest.json"));
    // Nor does it matter how long ago that was.
    await t.db.update(agentTaskSessions).set({ updatedAt: new Date(Date.now() - 60 * 24 * 60 * 60_000) }).where(eq(agentTaskSessions.agentId, t.agentId));
    await looks();
    await expect.poll(saves, { timeout: 90_000 }).toEqual(["1 superseded", "2 current"]);
    await expect.poll(() => leftOver(), { timeout: 10_000 }).toEqual([]);
    disksAreGone();
    await answered(THIRD);
    expect(await before(), "turns the model already knew").toEqual([0, 1, 2]);
  }, 500_000);

  /** The server looks as often as it is asked, stores nothing, and says it once. */
  async function refused() {
    const warn = vi.spyOn(logger, "warn"), said = () => warn.mock.calls.filter(call => String(call[1]).includes("can't be stored; the save before it stays"));
    await looks();
    await expect.poll(said, { timeout: 90_000 }).toHaveLength(1);
    const turn = { companyId: t.companyId, runId: (await last()).id };
    for (let n = 0; n < 2; n++) { await t.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.finishedTurnSaves, JSON.stringify(turn))); await wait(2_500); }
    expect(said(), "said").toHaveLength(1);
    expect(uploads, "uploads").toEqual([]);
    expect(await saves()).toEqual(["1 current", "2 pending"]);
  }
  /** A copy of this save with another state in it, whole by its own manifest. */
  async function remake(from: string, to: string, run: typeof heartbeatRuns.$inferSelect, runner: object, provider: object = {}) {
    if (from !== to) await cp(from, to, { recursive: true });
    const read = (name: string) => JSON.parse(readFileSync(join(to, name), "utf8"));
    writeFileSync(join(to, "runner", "runner-state.json"), JSON.stringify({ ...read("runner/runner-state.json"), ...runner }));
    writeFileSync(join(to, "runner", "codex-provider-state.json"), JSON.stringify({ ...read("runner/codex-provider-state.json"), ...provider }));
    const { providerSessionIdentity, sourceProviderLeaseId, completedAt, runnerInstanceId } = read("manifest.json");
    rmSync(join(to, "manifest.json"));
    writeFileSync(join(to, "manifest.json"), JSON.stringify(buildNativeHarnessBackupManifest({ backupRoot: to, execution: parseNativeExecutionInput(run.runnerProfileJson!.nativeExecutionInput),
      runnerInstanceId, providerSessionIdentity, sourceProviderLeaseId, completedAt })));
  }
});
