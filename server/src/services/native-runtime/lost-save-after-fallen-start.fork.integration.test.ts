// Fork: a start fell before its turn, and by the next start the conversation's save is gone from the file storage. The sandbox still holds the
// conversation, but the fallen start's own state lies in front of it, and nobody can put that aside without the save to compare with.
// Real queue, PostgreSQL, executor, Runner and S3 client. The sandbox provider and the model are stand-ins.
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect } from "vitest";
import { agents, environmentLeases, environments, issueComments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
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
    return Object.fromEntries(files.filter(path => path.includes(folder) && !path.includes("/process-lineage")).sort().map(path => [path.slice(path.indexOf(folder) + folder.length), sha256(readFileSync(path))]));
  }
  const transcripts = (files: Record<string, string>) => Object.keys(files).filter(path => path.endsWith("session.jsonl"));

  // The new conversation goes on in the sandbox of the old one. What the old one left there is its last copy, and no server's work may touch it.
  boxIt("the storage retry leaves the waiting message for its turn, and the old conversation's files stay as they are", async () => {
    await asleep();
    await t.close();
    const first = await asleep(), old = [...t.boxes.keys()][0]!, oldSession = first.nativeSessionId!;
    await fallenStart();
    await saveGone();
    const left = await filesOf(old, oldSession);
    expect(transcripts(left)).toHaveLength(1);
    await until(() => answered(WORDS));
    const answers = async () => (await t.runs()).filter(run => run.status === "succeeded").length;
    const last = (await t.runs()).at(-1)!, told = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))
      .map(comment => comment.body).filter(body => body.startsWith("New session"));
    expect(last.nativeSessionId).not.toBe(oldSession);
    expect(await t.heard(WORDS), await story()).toBe(1);
    expect(await answers(), "the first message's and this one's").toBe(2);
    expect(await t.turns()).toHaveLength(2);
    expect((await t.runs()).some(run => run.error?.includes("continuation_source_context_missing")), await story()).toBe(false);
    expect(await told()).toEqual(["New session · Earlier messages are still available."]);
    expect(await filesOf(old, oldSession)).toEqual(left);
    expect(transcripts(await filesOf(old, last.nativeSessionId!)), "beside those of the new conversation").toHaveLength(1);

    // Another image: the task gets another sandbox. The old one is stopped, and its disk stays.
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await t.say(MORE);
    await until(() => answered(MORE));
    expect(await t.heard(MORE), await story()).toBe(1);
    expect(await t.heard(WORDS), await story()).toBe(1);
    expect(await answers()).toBe(3);
    expect(await t.turns()).toHaveLength(3);
    expect(await told()).toHaveLength(1);
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId)), next = (await t.runs()).at(-1)!;
    expect(next.nativeSessionId, "the new conversation goes on there").toBe(last.nativeSessionId);
    expect([...t.boxes.keys()].filter(sandbox => sandbox !== old), await story()).toContain(leases.find(lease => lease.heartbeatRunId === next.id)?.providerLeaseId);
    expect(leases.filter(lease => lease.providerLeaseId === old && lease.status !== "expired").map(lease => lease.metadata?.reusableSandboxKeptAfterReplacement))
      .toEqual([expect.objectContaining({ onlyCopy: true })]);
    await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.has(old); }, { timeout: 60_000 }).toBe(false);
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(t.boxes.has(old), "it stands").toBe(true);
    expect(t.cleanup).not.toContainEqual({ method: "environmentDestroyLease", providerLeaseId: old });
    expect(await filesOf(old, oldSession)).toEqual(left);
  }, 400_000);

  boxIt("with a sound save the server still goes on in the same conversation", async () => {
    const first = await asleep();
    await fallenStart();
    await until(() => answered(WORDS));
    expect((await t.runs()).at(-1), await story()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
  }, 400_000);
});
