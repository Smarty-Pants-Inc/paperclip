// With TEST_HISTORY_WRITER pointing to the writer checkout, the joint proof
// uses real TLS, a versioned loopback S3 store, Postgres and two real Runners.
// Without it the standard suite exercises the disabled path on the same cut.
import { channel } from "node:diagnostics_channel";
import { historyWriter } from "../../__tests__/helpers/first-turn-writer.fork.js";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { environments, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/cut-line-refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/cut-line-server-background-work.fork.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";

describeEmbeddedPostgres("the first turn went down with its sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const ordinaryWait = { ...onlyCopyWait };
  const joint = !!process.env.TEST_HISTORY_WRITER;
  let writer: Awaited<ReturnType<typeof historyWriter>> | undefined;
  const requests = channel("undici:request:create");
  let asks = 0;
  const read = (event: unknown) => {
    if ((event as { request?: { path?: string } }).request?.path?.startsWith("/v1/continuation/")) asks++;
  };
  beforeEach(async () => {
    expect(boxSupported).toBe(true);
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
    asks = 0;
    requests.subscribe(read);
    vi.stubEnv("PAPERCLIP_PI_HISTORY_FROM_STORE", joint ? "1" : "");
    await t.importHistory();
    if (joint) writer = await historyWriter(t.companyId, fixture.current.temporary.connectionString);
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":{}}'::jsonb` }).where(eq(environments.id, t.environmentId));
  });
  afterEach(async () => {
    Object.assign(onlyCopyWait, ordinaryWait);
    requests.unsubscribe(read);
    await writer?.stop();
    await t?.close();
    vi.unstubAllEnvs();
  }, 120_000);

  const cases = joint ? ["gone", "returned", "silent", "deleted", "reset", "low trust"] : ["disabled"];
  realProcessIt.each(cases)("the first turn: %s", async situation => {
    let broken = false, gone = false;
    // As in the other lost-box plays, run the provider's ten-minute
    // wait on a shorter clock; its resume attempts must still fail.
    if (situation === "returned") Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
    const stopped = new Set<string>();
    t.provider.inspect = id => !t.boxes.has(id) ? "destroyed" : broken || stopped.has(id) ? "stopped" : "active";
    t.provider.before = async (method, id) => {
      if (id && ["environmentStopLease", "environmentReleaseLease"].includes(method)) stopped.add(id);
      if (id && method === "environmentResumeLease" && !gone) stopped.delete(id);
      if (broken && ["environmentExecute", "environmentSyncIn", "environmentSyncOut"].includes(method))
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
    };
    await t.neverEnd(true);
    void t.say("Look up the sample once.").catch(() => undefined);
    await expect.poll(() => t.turnIsAtWork(), { timeout: 60_000 }).toBe(true);
    await t.calls("search_tasks", { query: "seafoam" });
    await expect.poll(t.toolAnswers, { timeout: 15_000 }).toHaveLength(1);
    const [cut] = await t.runs(), [old] = t.boxes.keys(), box = t.boxes.get(old!)!;
    const [file] = await t.histories();
    expect(file).toContain("toolResult");
    let receipt = await writer?.upload(cut!.id, file!);
    if (joint) expect(receipt?.status).toBe(204);
    broken = true;
    t.provider.answers = () => false;
    box.cut();
    if (situation === "returned") {
      await t.workOffline();
      await expect.poll(async () => (await t.histories())[0]).toContain("Counted the remaining samples offline.");
      receipt = await writer!.upload(cut!.id, (await t.histories())[0]!, receipt);
      expect(receipt.status).toBe(204);
    }
    await expect.poll(async () => (await t.runs())[0]?.status, { timeout: 300_000, interval: 500 }).toBe("failed");
    await t.neverEnd(false);
    if (situation === "returned") {
      // Only the cut run needs to age. Advancing every table here would also
      // move live controller deadlines and contend with the cleanup transaction.
      await t.db.update(heartbeatRuns).set({
        createdAt: sql`${heartbeatRuns.createdAt} - interval '30 minutes'`,
        startedAt: sql`${heartbeatRuns.startedAt} - interval '30 minutes'`,
        finishedAt: sql`${heartbeatRuns.finishedAt} - interval '30 minutes'`,
      }).where(eq(heartbeatRuns.id, cut!.id));
    }
    if (situation === "silent") expect(writer!.pause()).toBe(true);
    // Change just one piece of the authority between failure and retry.
    if (situation === "deleted") await t.db.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('contentDeletedAt', now())`
    }).where(eq(heartbeatRuns.id, cut!.id));
    if (situation === "reset") await t.db.update(issues).set({
      conversationSessionGeneration: sql`${issues.conversationSessionGeneration} + 1`
    }).where(eq(issues.id, t.issueId));
    if (situation === "low trust") await t.db.update(heartbeatRuns).set({
      contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"executionPolicy":{"trustPreset":"low_trust_review"}}'::jsonb`
    }).where(eq(heartbeatRuns.id, cut!.id));
    broken = false;
    t.provider.answers = () => true;
    const decided = async () => (await t.holds()).some(hold => (hold.evidence as { freshContinuation?: { delivery?: string } }).freshContinuation?.delivery === "recorded");
    t.provider.resume = id => id === old && gone ? "refused" : undefined;
    const watch = setInterval(() => { void decided().then(yes => {
      gone ||= yes;
      if (gone && situation !== "returned" && t.boxes.delete(old!)) return box.stop();
    }).catch(() => undefined); }, 100);
    const began = performance.now();
    try { await serverWorksUntil(t, async () => (await t.turns()).length >= 2, 90_000); }
    finally { clearInterval(watch); }
    const turns = await t.turns(), last = (await t.runs()).at(-1)!;
    const histories = await t.histories(), reopened = histories.at(-1)!;
    console.log("first turn", { situation, reads: asks, sameThread: turns[0]?.thread === turns.at(-1)?.thread,
      recoveredTurns: turns.at(-1)?.before, toolAnswers: (await t.toolAnswers()).length, recoveryMs: Math.round(performance.now() - began) });
    expect(last.status, last.error ?? "successor").toBe("succeeded");
    expect((await t.runs()).map(r => r.status)).toEqual(["failed", "succeeded"]);
    expect(turns).toHaveLength(2);
    if (situation !== "gone" && situation !== "returned") {
      expect(performance.now() - began).toBeLessThan(60_000);
      expect(turns.at(-1)?.thread).not.toBe(turns[0]?.thread);
      expect(last.nativeSessionId).not.toBe(cut!.nativeSessionId);
      expect(last.runnerProfileJson?.historyFirstTurn).toBeUndefined();
      expect(turns.at(-1)?.before).toBe(0);
      expect(asks, "only the authorized retry may ask the writer").toBe(situation === "silent" ? 1 : 0);
      return;
    }
    expect(turns.at(-1)?.thread).toBe(turns[0]?.thread);
    expect(asks).toBe(1);
    expect(reopened).toContain("toolResult");
    const comments = await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    expect(comments.some(c => c.authorType === "system" && c.body.startsWith("New session"))).toBe(false);
    if (situation === "returned") {
      expect(t.boxes.has(old!)).toBe(true);
      expect(+last.startedAt! - +(await t.runs())[0]!.finishedAt!).toBeGreaterThanOrEqual(30 * 60_000);
      expect(box.runners()).toBe(0);
      expect(reopened).toContain("Counted the remaining samples offline.");
    } else expect(t.boxes.has(old!)).toBe(false);
    expect(last.runnerProfileJson?.historyRecovery).toBe("store");
    expect(turns.at(-1)?.text).toContain("your last command may have run");
    expect(turns.at(-1)?.text).toContain("files can be older");
    expect(last.nativeSessionId).toBe(cut!.nativeSessionId);
    expect(turns.at(-1)?.before).toBe(1);
    expect(await t.toolAnswers()).toHaveLength(1);
    const first = await writer!.upload(last.id, reopened);
    expect([first.status, first.start]).toEqual([204, receipt!.end]);
    // A returning program with its cached slot cannot advance this conversation.
    const late = await writer!.upload(cut!.id, histories[0]! + JSON.stringify({ type: "message", id: "late" }) + "\n", receipt);
    expect(late.status).toBe(409);
  }, 540_000);
});
