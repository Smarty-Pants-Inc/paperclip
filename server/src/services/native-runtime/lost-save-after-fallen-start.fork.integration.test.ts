// Fork: a start fell before its turn, and by the next start the conversation's save is gone from the file storage. The sandbox still holds the
// conversation, but the fallen start's own state lies in front of it, and nobody can put that aside without the save to compare with.
// Real queue, PostgreSQL, executor, Runner and S3 client. The sandbox provider and the model are stand-ins.
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect } from "vitest";
import { agents, environmentLeases, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { LOST_SAVE } from "./unread-saved-conversation.fork.js";

const WORDS = "Check April too.", MORE = "Are you there?";

describeEmbeddedPostgres("a start that fell before its turn, and then the save is gone", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture(), storage = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const secondLookMs = LOST_SAVE.secondLookMs;
  beforeAll(() => { LOST_SAVE.secondLookMs = 0; }); // The cases put the clock of the wait forward.
  afterAll(() => { LOST_SAVE.secondLookMs = secondLookMs; });
  afterEach(async () => { delete storage.refuse; await t?.close(); });

  const saves = () => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
  /** A task with one answered turn, saved in the storage. Its session closes as idle and its sandbox stops. */
  async function asleep() {
    t = await refusingSandboxTask(fixture);
    minutes = 0;
    t.provider.reopenRecordedFolder = true;
    // The cases share a company. Work that an earlier one left must not start in this one, nor count as another lost save.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    await t.db.update(nativeRunFinalizations).set({ updatedAt: new Date(Date.now() - 60 * 60_000) }).where(sql`${nativeRunFinalizations.failureDetail} ? 'savedConversationUnread'`);
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await saves()).some(save => save.runId === first!.id && save.status === "current"), { timeout: 30_000 }).toBe(true);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const box of t.boxes.values()) box.halt();
    return first!;
  }

  /** The model never answers the start's resume. Once the Runner has written that down, no order of the server reaches it any more. */
  async function fallenStart() {
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await t.holdNextResume();
    t.provider.cutOff = () => {
      const state = live && existsSync(live) ? JSON.parse(readFileSync(live, "utf8")) : {};
      return Object.values<{ commandType: string; status: string }>(state.processedCommands ?? {}).some(command => command.commandType === "run.attach" && command.status === "failed");
    };
    await t.say(WORDS);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    delete t.provider.cutOff;
    delete t.provider.beforeArchive;
  }

  /** The storage has no save of this conversation any more, and the server has no copy of its own. */
  async function saveGone() {
    const keys = (await saves()).map(save => String(save.reference.objectKey));
    expect(keys.length).toBeGreaterThan(0);
    storage.refuse = (method, path) => method === "GET" && keys.some(key => decodeURIComponent(path).includes(key)) && 404;
    for (const session of await readdir(t.controller)) await rm(join(t.controller, session, "failover-backups"), { recursive: true, force: true });
  }

  /** The server's own periodic work, each time five minutes later. */
  let minutes = 0;
  async function round() {
    const later = new Date(Date.now() + (minutes += 5) * 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    return t.drain();
  }
  const story = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.contextSnapshot?.wakeReason} ${run.error?.slice(0, 160) ?? ""}`).join("\n");
  async function until(done: () => Promise<boolean>) {
    for (const stop = Date.now() + 90_000; Date.now() < stop && !await done();) await round();
    expect(await done(), await story()).toBe(true);
  }
  const answered = async (words: string) => await t.heard(words) > 0 && (await t.runs()).at(-1)!.status === "succeeded";

  boxIt.each(["nobody does anything", "the person presses Retry", "the person writes once more"])("the message is answered in one new conversation: %s", async then => {
    await asleep(); // Another conversation in the storage, so that the storage can be believed.
    await t.close();
    const first = await asleep();
    await fallenStart();
    await saveGone();
    if (then !== "nobody does anything") {
      await expect.poll(async () => { await round(); return (await t.runs()).length; }, { timeout: 60_000 }).toBeGreaterThan(2);
      expect(await t.heard(WORDS), await story()).toBe(0);
    }
    if (then.includes("Retry")) {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    }
    if (then.includes("once more")) await t.say(MORE);
    await until(() => answered(WORDS));
    if (then.includes("once more")) await until(() => answered(MORE));
    const last = (await t.runs()).at(-1)!, [opened, ...after] = await t.opens();
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(after.filter(open => open.event === "start"), "one new conversation").toHaveLength(1);
    expect(after.at(-1)!.thread).not.toBe(opened!.thread);
    if (!then.includes("once more")) expect(await t.heard(WORDS), await story()).toBe(1);
    expect((await t.holds()).filter(hold => hold.status === "active"), "nothing is left to do").toEqual([]);
  }, 400_000);

  const sha256 = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
  /** Every file that this sandbox has of the conversation: its path, and the SHA-256 of its bytes. */
  async function filesOf(sandbox: string, session: string) {
    const disk = t.boxes.get(sandbox)!.outside("/box"), folder = `/sessions/${sha256(session)}/`;
    const files = (await readdir(disk, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile()).map(entry => join(entry.parentPath, entry.name));
    return Object.fromEntries(files.filter(path => path.includes(folder)).sort().map(path => [path.slice(path.indexOf(folder) + folder.length), sha256(readFileSync(path))]));
  }

  boxIt("the storage retry leaves the waiting message for its turn and keeps the old sandbox out of the new conversation", async () => {
    await asleep();
    await t.close();
    const first = await asleep(), [old] = t.boxes.keys();
    await fallenStart();
    await saveGone();
    const left = await filesOf(old!, first.nativeSessionId!);
    expect(Object.keys(left).filter(path => path.endsWith("session.jsonl"))).toHaveLength(1);
    await until(() => answered(WORDS));
    const runs = await t.runs(), last = runs.at(-1)!;
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId));
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS), await story()).toBe(1);
    const next = leases.find(lease => lease.heartbeatRunId === last.id)?.providerLeaseId;
    expect(next).toBeTruthy();
    expect(next, await story()).not.toBe(old);
    expect(leases.some(lease => lease.providerLeaseId === old &&
      (lease.metadata?.reusableSandboxKeptAfterReplacement as { onlyCopy?: boolean } | undefined)?.onlyCopy)).toBe(true);
    expect(t.cleanup).not.toContainEqual({ method: "environmentDestroyLease", providerLeaseId: old });
    expect(runs.some(run => run.error?.includes("continuation_source_context_missing")), await story()).toBe(false);
    // The person closes the task. Its sandboxes go with it, but not the last copy of the old conversation.
    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, t.issueId));
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.has(old!); }, { timeout: 60_000 }).toBe(false);
    for (let sweep = 0; sweep < 3; sweep++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect([...t.boxes.keys()], "the sandbox of the new conversation is removed, the old one stands").toEqual([old]);
    expect(await filesOf(old!, first.nativeSessionId!)).toEqual(left);
  }, 400_000);

  boxIt("with a sound save the server still goes on in the same conversation", async () => {
    const first = await asleep();
    await fallenStart();
    await until(() => answered(WORDS));
    expect((await t.runs()).at(-1), await story()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
  }, 400_000);
});
