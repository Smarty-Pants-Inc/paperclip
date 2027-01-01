// Fork: a start fell while Pi opened the conversation or its Runner signed in. The next start asks the sandbox
// whether the conversation there holds all that was saved. Silence is not evidence of a missing turn.
// Real queue, worker, PostgreSQL, object store and Runner; the sandbox provider and the model are stand-ins.
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("the start after one that fell before its turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });

  /** The server's own periodic work, two minutes later. */
  async function pass() {
    const later = new Date(Date.now() + 120_000), last = (await t.runs()).at(-1)!;
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    await t.drain();
  }

  /** One answered and saved turn, then a person's message whose start falls: the model doesn't answer the resume, or nothing can connect to its Runner. */
  async function fallenStart(where: "opening" | "signing in" = "opening") {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(save => save.status),
      { timeout: 30_000 }).toContain("current");
    if (where === "opening") {
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      await t.holdNextResume();
    } else t.provider.answers = () => false;
    await t.say(WORDS, where === "opening" ? {} : { refreshTools: true });
    expect((await t.drain()).at(-1)).toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId,
      errorCode: where === "opening" ? "native_provider_process_crashed" : "runner_ingress_startup_failed" });
    t.provider.answers = () => true;
    return first!;
  }

  /** The question goes to the sandbox as a script of its own, which compares the first bytes of a file with the save. Nothing else is silent. */
  function silentToTheQuestion() {
    let asked = false;
    t.provider.needs = (command, limitMs) => {
      if (!command.includes("saved.bytes") || !command.includes("saved.sha256")) return 0;
      asked = true;
      return limitMs + 1; // The provider cuts the command at its limit, without an answer.
    };
    return () => asked;
  }

  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? ""} ${run.nativeSessionId}`).join("\n");
  /** The server answers the message by itself. */
  async function answered() {
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 120_000 }).toBe(1);
  }

  boxIt.each([["opening", "answers the question"], ["opening", "gives no answer to the question"], ["signing in", "answers the question"], ["signing in", "gives no answer to the question"]] as const)(
    "goes on with the saved conversation after a fall while %s, when the sandbox %s", async (where, sandbox) => {
    const first = await fallenStart(where), asked = sandbox.includes("no answer") ? silentToTheQuestion() : null;
    await answered();
    const what = await seen(), [opened] = await t.opens();
    if (asked) expect(asked(), what).toBe(true);
    expect((await t.runs()).at(-1), what).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(new Set((await t.opens()).map(open => open.thread)), what).toEqual(new Set([opened!.thread]));
    expect((await t.turns()).map(turn => turn.before), "turns that the model already knew").toEqual([0, 1]);
    expect(t.boxes.size).toBe(1);
  }, 400_000);

  boxIt("does not go on when the sandbox answers that it holds less than the save", async () => {
    const first = await fallenStart();
    const files = [...t.boxes.values()][0]!.outside("/box");
    const history = join(files, readdirSync(files, { recursive: true, encoding: "utf8" }).find(name => /(?:^|\/)pi-sessions\/[^/]+\/session\.jsonl$/.test(name))!);
    // The conversation's first line stays: what the turn added is not there.
    writeFileSync(history, `${readFileSync(history, "utf8").split("\n")[0]}\n`);
    await answered();
    expect((await t.runs()).at(-1)!.status, await seen()).toBe("succeeded");
    expect((await t.runs()).at(-1)!.nativeSessionId, await seen()).not.toBe(first.nativeSessionId);
  }, 300_000);
});
