// Fork: a server takes a running turn over from another one, as when servers are replaced. The turn ends and its session stays
// idle in the sandbox. Then the sandbox restarts, or that server ends as well. The next message goes on in the same
// conversation. Real queue, PostgreSQL, object store, executor and Runner; the other servers are processes of their own. The
// sandbox provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { getRunLogStore } from "../run-log-store.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("an idle session whose turn another server has taken over", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  type Other = Awaited<ReturnType<typeof t.otherServer>>;
  /** While true the sandbox is down: no command runs in it, until the next message wakes it. */
  let down = false;
  /** How often a server looked whether the Runner lives, in a sandbox that is up. */
  let looks = 0;
  /** Looks that get no answer until a second one is asked for. The first is the server's own, the second the next message's. */
  let held: null | (() => void)[] = null;
  /** Until it is over, the server that started the Runner gets no answer why the Runner ended. */
  let reason: null | Promise<unknown> = null;
  beforeEach(async () => {
    if (!boxSupported) return;
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    down = false; looks = 0; held = null; reason = null;
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    t.provider.bootsAnew = true;
    t.provider.before = async method => {
      if (method === "environmentResumeLease") down = false;
      if (down && method === "environmentExecute") throw new Error("the sandbox is not running");
    };
    t.provider.needs = async command => {
      if (command.includes("paperclip-runner-diagnostics")) await reason;
      if (!command.includes("paperclip-runner-recovery-check")) return 0;
      looks++;
      if (held) await new Promise<void>(answer => {
        held!.push(answer);
        if (held!.length < 2) return;
        for (const go of held!) go();
        held = null;
      });
      return 0;
    };
  });
  afterEach(async () => { down = false; await t?.release("answer"); await t?.close(); });

  /** One finished turn, then a turn that is at work, both on the server given. */
  async function atWork(wakeup?: Other["wakeup"]) {
    await t.say("Check March.", {}, wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await t.hold("answer");
    void t.say("Check May.", {}, wakeup).then(() => wakeup ? undefined : t.drain()).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(2);
  }
  async function turnEnds(taken?: Promise<unknown>) {
    await t.release("answer");
    await taken;
    await t.heartbeat.drainActiveRunExecutions();
    const runs = await t.runs();
    expect(runs.map(run => run.status), runs.at(-1)!.error ?? "second turn").toEqual(["succeeded", "succeeded"]);
    expect([...t.boxes.values()].map(box => box.runners()), "the session stays idle in its sandbox").toEqual([1]);
  }
  async function ends(other: Other) {
    const ended = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await ended;
  }
  /** The first server ends in the middle of the turn. This server, which was up all the time, takes the turn over, or one more does. */
  async function takenOver(next?: () => Promise<Other>) {
    const other = await t.otherServer();
    await atWork(other.wakeup);
    await ends(other);
    const by = await next?.(), turn = (await t.runs()).at(-1)!;
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, turn.id));
    let dialled = 0;
    t.provider.answers = () => ++dialled > 0;
    const taken = by ? by.takesOver() : t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await expect.poll(() => dialled, { timeout: 60_000 }).toBeGreaterThan(0);
    await turnEnds(taken);
    return by;
  }
  const restarts = () => { down = true; for (const box of t.boxes.values()) box.halt(); };

  async function expectSameConversation() {
    await t.say(WORDS);
    const runs = await t.drain(), opens = await t.opens(), turns = await t.turns();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    expect(runs.map(run => run.status), seen).toEqual(["succeeded", "succeeded", "succeeded"]);
    expect(new Set(runs.map(run => run.nativeSessionId)).size, seen).toBe(1);
    expect(opens.map(open => open.thread), "one conversation").toEqual(opens.map(() => opens[0]!.thread));
    expect(turns.map(turn => turn.before), "each turn knows the ones before it").toEqual([0, 1, 2]);
    expect(await t.heard(WORDS)).toBe(1);
    // Both raw records are whole: the conversation's own file in its sandbox, and the log of each run.
    const asked = (await t.histories())[0]!.trim().split("\n").map(line => JSON.parse(line)).filter(entry => entry.message?.role === "user");
    expect(asked.map(entry => ["Check March.", "Check May.", WORDS].filter(words => entry.message.content.includes(words)).at(-1)))
      .toEqual(["Check March.", "Check May.", WORDS]);
    for (const run of runs) expect((await getRunLogStore().read({ store: run.logStore as never, logRef: run.logRef! })).content).toContain(run.id);
    expect([...t.boxes.values()].map(box => box.runners()), "one Runner").toEqual([1]);
  }

  boxIt("goes on when the sandbox restarted and the server has not noticed yet", async () => {
    await takenOver();
    held = [];
    restarts();
    await expectSameConversation();
  }, 280_000);

  boxIt("goes on when the sandbox restarted and the server looked before the message came", async () => {
    await takenOver();
    restarts();
    looks = 0;
    down = false;
    await expect.poll(() => looks, { timeout: 30_000 }).toBeGreaterThan(0);
    await expectSameConversation();
  }, 280_000);

  boxIt("goes on when the server that took the turn over ends as well, the sandbox still up", async () => {
    await ends((await takenOver(t.otherServer))!);
    await expectSameConversation();
  }, 280_000);

  boxIt("goes on when the sandbox restarted and the server that started the Runner still reads why it ended", async () => {
    await atWork();
    await turnEnds();
    reason = expect.poll(async () => {
      const run = (await t.runs())[2];
      return run?.logRef ? (await getRunLogStore().read({ store: run.logStore as never, logRef: run.logRef })).content : "";
    }, { timeout: 60_000 }).toContain("warm runner connection interrupted");
    restarts();
    await expectSameConversation();
  }, 280_000);

  boxIt("control: goes on when the sandbox was stopped in the ordinary way", async () => {
    await takenOver();
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    restarts();
    await expectSameConversation();
  }, 280_000);

  boxIt("control: goes on when the sandbox restarted under the server that started the Runner", async () => {
    await atWork();
    await turnEnds();
    restarts();
    await expectSameConversation();
  }, 280_000);
});
