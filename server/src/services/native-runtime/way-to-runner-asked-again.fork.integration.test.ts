// Fork: a person's message wakes a sleeping sandbox, the start puts the last Runner's state aside, and the provider refuses, once, to say how the new
// Runner can be reached. The same start asks again and goes on in the same conversation. A provider that keeps refusing is asked three times by each
// of the run's three tries, and then the run ends. Real queue, worker, PostgreSQL, executor, Runner and archive scripts; sandbox provider and model are stand-ins.
import { existsSync } from "node:fs";
import { eq, ne } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentRunnerIngressErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, PluginEnvironmentRunnerIngressError } from "@paperclipai/plugin-sdk";
import { agents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/cut-line-refusing-sandbox-provider.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", NEXT = "Check May as well.";

describeEmbeddedPostgres("a start whose way to the Runner is refused", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, asked: number[];
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    t.provider.reopenRecordedFolder = true;
    asked = [];
  });
  afterEach(async () => { await t?.close(); });

  /** One good turn, closed and saved; the sandbox sleeps. Once the next start has put the Runner's state aside, the first `times` askings are refused. */
  async function asleep(times: number, refusal: { takesMs?: number; httpStatus?: number } = {}) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1 });
    for (const box of t.boxes.values()) box.halt();
    let state: string | undefined;
    t.provider.beforeArchive = async live => { state = live; };
    t.provider.before = async method => {
      if (method !== "environmentRunnerIngressEndpoint" || !state) return;
      if (asked.push(Date.now()) > times) return;
      expect(existsSync(state), "the good state lies aside").toBe(false);
      if (refusal.takesMs) await new Promise(resolve => setTimeout(resolve, refusal.takesMs));
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat Pi history staging requires private Boat file PUT to preserve the pre-created 0600 file",
        ...(refusal.httpStatus ? { data: environmentRunnerIngressErrorData(new PluginEnvironmentRunnerIngressError({ phase: "private_preview", httpStatus: refusal.httpStatus })) } : {}) });
    };
    return first!;
  }

  boxIt("goes on in the same conversation when it is refused once", async () => {
    const first = await asleep(1), launched = t.launches.length;
    await t.say(WORDS);
    const run = (await t.drain())[1]!;
    expect(run.status, run.error ?? "the start that was refused once").toBe("succeeded");
    expect(run.nativeSessionId).toBe(first.nativeSessionId);
    expect(asked).toHaveLength(2);
    expect(t.launches.length - launched, "Runners started").toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
    await t.say(NEXT);
    expect((await t.drain())[2]).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(new Set((await t.turns()).map(turn => turn.thread)).size, "conversations of the model").toBe(1);
  });

  boxIt("asks three times in each of the run's three tries, and then ends", async () => {
    await asleep(Infinity);
    const launched = t.launches.length;
    await t.say(WORDS);
    const phase = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]?.phase;
    const run = (await t.drain())[1]!;
    for (let n = 0; n < 5 && await phase(run.id) !== "terminal_failure"; n++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.drain();
    }
    expect((await t.runs())[1]).toMatchObject({ status: "failed" });
    const tries = [0, 3, 6].map(n => asked.slice(n, n + 3).map(at => Math.round((at - asked[n]!) / 1_000)));
    expect(tries, "seconds from each try's first asking").toEqual([[0, 2, 7], [0, 2, 7], [0, 2, 7]]);
    expect(asked).toHaveLength(9);
    expect(t.launches.length - launched, "Runners started").toBe(0);
    expect(await t.heard(WORDS)).toBe(0);
  }, 180_000);

  // One try of the run each. What the later tries do stands in the case before.
  boxIt.each([
    ["a provider that takes 20 seconds to refuse is asked twice: no asking begins after 30 seconds", { takesMs: 20_000 }, [0, 22]],
    ["a refused sign-in is not asked again", { httpStatus: 403 }, [0]],
    ["an HTTP 502 is asked again", { httpStatus: 502 }, [0, 2, 7]],
  ] as const)("%s", async (_name, refusal, seconds) => {
    await asleep(Infinity, refusal);
    await t.say(WORDS);
    await t.drain();
    expect(asked.map(at => Math.round((at - asked[0]!) / 1_000))).toEqual(seconds);
    expect(await t.heard(WORDS)).toBe(0);
  }, 180_000);
});
