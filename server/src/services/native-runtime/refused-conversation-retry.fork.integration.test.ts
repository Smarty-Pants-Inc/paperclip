// Fork: a finished turn is saved, its sandbox does not wake, and nothing opens the saved conversation any more. A message and a first
// Retry try it again and end before they have a sandbox. The next Retry has to answer at the latest: in a new conversation, in the
// task's own folder with its saved files. Real queue, worker, HTTP route, PostgreSQL, object store, executor and Runner; only the provider (at its
// plug-in's RPC edge) and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { asc, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import * as replacement from "../reusable-sandbox-resume-replacement.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May, please.";
const NEW = "New session · Your saved conversation couldn't be opened, so this answer comes in a new conversation. Earlier messages are still available.";
/** Where a start waits for such a sandbox and then gives it up by itself, it answers by itself, and says why it is a new conversation. Nowhere
 * else is there an answer before the person presses Retry. A message never gives the conversation up. */
const { onlyCopyWait } = replacement as { onlyCopyWait?: { ms: number; everyMs: number } };
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = Awaited<ReturnType<Task["runs"]>>[number];

describeEmbeddedPostgres("Retry when nothing opens the saved conversation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  beforeEach(async () => { if (!boxSupported) return; t = await refusingSandboxTask(fixture); t.provider.reopenRecordedFolder = true; await t.worksInFolder(); });
  afterEach(async () => { await t?.close(); });

  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace).workspaceId;
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} fresh=${run.contextSnapshot?.forceFreshSession} ${run.error ?? ""}`).join("\n");
  const notices = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
    .map(comment => comment.body).filter(body => body.startsWith("New session"));

  /** One finished turn, its files and its conversation saved and its sandbox asleep. From now on that does not wake, and no copy of the
   * conversation opens, in the store or on this server. The returned function puts the copies back. */
  async function unopened(how: "damaged" | "gone", wakes: "expired" | "refused") {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const saves = () => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    await expect.poll(async () => (await saves()).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const back: Array<() => unknown> = [];
    for (const { reference } of await saves()) {
      const object = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/${process.env.PAPERCLIP_STORAGE_S3_BUCKET}/${(reference as { objectKey: string }).objectKey}`;
      const bytes = new Uint8Array(await (await fetch(object)).arrayBuffer());
      back.push(() => fetch(object, { method: "PUT", body: bytes }));
      expect((await fetch(object, how === "damaged" ? { method: "PUT", body: "damaged" } : { method: "DELETE" })).ok).toBe(true);
    }
    for (const name of readdirSync(t.controller, { recursive: true }).map(String)) if (name.includes("failover-backups") && name.endsWith("runner-state.json")) {
      const path = join(t.controller, name), text = readFileSync(path);
      back.push(() => writeFileSync(path, text));
      writeFileSync(path, "{}");
    }
    t.provider.resume = () => wakes;
    // Not for minutes here.
    if (onlyCopyWait) Object.assign(onlyCopyWait, { ms: 10_000, everyMs: 5_000 });
    return { first: first!, putBack: async () => { for (const one of back) await one(); } };
  }

  async function press() {
    const observed = (await t.runs()).at(-1)!, app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: observed.id, idempotencyKey: randomUUID() });
    expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
  }
  /** Retry on the page of the failed run. */
  const pressOnRun = async () => {
    const failed = (await t.runs()).at(-1)!;
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run", failedRunId: failed.id,
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, triggeredBy: "board", actorId: t.owner } } as never);
  };

  /** The server's own work for a while. It must not answer by itself, and nobody presses. */
  async function meanwhile(words = WORDS) {
    await t.drain();
    for (let n = 0; n < 4 && !await t.heard(words); n++) {
      await advanceStoredTime(t.db, 5 * 60_000, { betweenStarts: true });
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.drain();
    }
  }
  const answeredByItself = async () => onlyCopyWait !== undefined && await t.heard(WORDS) > 0;
  /** The words are not answered, the last start failed, and nobody is told of a new conversation. */
  async function expectNoAnswer(why: string) {
    const runs = await seen();
    expect(await t.heard(WORDS), `${why}\n${runs}`).toBe(0);
    expect((await t.runs()).at(-1)!.status, runs).toBe("failed");
    expect((await t.runs()).some(run => run.contextSnapshot?.refusedBackupSourceRunId), `${why}\n${runs}`).toBe(false);
    expect(await notices(), "nobody is told of a new conversation before it begins").toEqual([]);
  }
  const ledger = () => [...t.boxes.values()].flatMap(box => readdirSync(box.outside("/box"), { recursive: true }).map(String)
    .filter(name => name.endsWith("ledger.txt")).map(name => readFileSync(join(box.outside("/box"), name), "utf8")));

  boxIt.each([
    ["damaged", "expired", "the task"], ["gone", "expired", "the task"], ["damaged", "refused", "the task"], ["damaged", "expired", "the failed run"],
  ] as const)("answers in a new conversation with the saved files at the first Retry, not at the message (the save is %s, the sandbox answers its wake with %s, Retry on %s)", async (how, wakes, where) => {
    const { first } = await unopened(how, wakes), retry = where === "the task" ? press : pressOnRun, [box] = [...t.boxes.keys()];
    await t.say(WORDS);
    await meanwhile();
    if (!await answeredByItself()) {
      await expectNoAnswer("the message tries the saved conversation");
      // The save is proven unusable, so one press is enough: another refusal would be the same again.
      await retry();
      await meanwhile();
    }
    const last = (await t.runs()).at(-1)!;
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect(last.status, await seen()).toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(folder(last), "the task's own folder").toBe(folder(first));
    expect(ledger(), "the old sandbox is kept, and the new one has the saved file").toEqual(["turn 1\n", "turn 1\nturn 1\n"]);
    expect(t.boxes.has(box!)).toBe(true);
    expect(await notices()).toEqual([NEW]);
    // The new conversation goes on.
    await t.say(MORE);
    await meanwhile(MORE);
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: last.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0, 1]);
    expect(await notices()).toEqual([NEW]);
  }, 300_000);

  // Only a person's Retry gives the conversation up. When its save opens again before that, it goes on. After that the new one goes on.
  boxIt.each([["goes on in the saved conversation with the first Retry", false], ["stays in the new conversation with a message after the first Retry", true]] as const)("%s once its save opens again", async (_what, retried) => {
    const { first, putBack } = await unopened("damaged", "expired");
    await t.say(WORDS);
    await meanwhile();
    if (!await answeredByItself()) {
      await expectNoAnswer("the message tries the saved conversation");
      if (retried) { await press(); await meanwhile(); }
    }
    if (await answeredByItself()) return expect(await notices()).toEqual([NEW]);
    await putBack();
    if (retried) {
      const answered = (await t.runs()).at(-1)!;
      expect(answered, await seen()).toMatchObject({ status: "succeeded" });
      expect(answered.nativeSessionId).not.toBe(first.nativeSessionId);
      await t.say(MORE);
      await meanwhile(MORE);
      expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: answered.nativeSessionId });
      expect((await t.turns()).map(turn => turn.before), "the new conversation knows its own turn").toEqual([0, 0, 1]);
      return expect(await notices()).toEqual([NEW]);
    }
    await press();
    await meanwhile();
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "it knows the turn before").toEqual([0, 1]);
    expect(await notices()).toEqual([]);
  }, 300_000);
});
