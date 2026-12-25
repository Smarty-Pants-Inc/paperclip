// Fork: a follow-up first asks the Runner that an earlier run of its conversation left warm. When another controller takes the
// run over in that moment, the follow-up has no session of its own yet, and nobody ended it: it went on calling the Runner,
// beside its new controller, for the whole reconnect grace. Real queue, PostgreSQL, executor, leases, box and Runner; the model
// and the provider's RPC edge are stand-ins, and the other controller is its claim on the run's row.
import { randomUUID } from "node:crypto";
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { eq, max } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { renewNativeExecutionLeasesNow } from "./native-execution-lease.js";

describeEmbeddedPostgres("a follow-up that loses its run while it takes over a warm session", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let runner: number[] = [];
  const signal = (name: NodeJS.Signals | 0) => runner.every(pid => { try { return process.kill(pid, name); } catch { return false; } });
  afterEach(async () => { signal("SIGCONT"); runner = []; await t?.close(); });

  /** The box's Runner neither answers nor ends, as when its box hangs. */
  function silenceRunner() {
    const network = readlinkSync(`/proc/${[...t.boxes.values()].at(-1)!.pid}/ns/net`);
    runner = readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes("paperclip-runnerd"); } catch { return false; }
    }).map(Number);
    expect(runner).not.toEqual([]);
    signal("SIGSTOP");
  }

  boxIt.each([
    ["stays silent", false],
    ["answers again before the loss is known", true],
  ])("ends, writes nothing and leaves the Runner to whoever has the run: the Runner %s", async (_when, answers) => {
    t = await refusingSandboxTask(fixture);
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const last = async () => (await t.runs()).at(-1)!;
    /** When this controller last wrote a command for the warm Runner into its journal. */
    const asked = async () => (await t.db.select({ at: max(nativeRunnerCheckpoints.updatedAt) }).from(nativeRunnerCheckpoints)
      .where(eq(nativeRunnerCheckpoints.runId, first!.id)))[0]!.at;
    const claim = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;

    silenceRunner();
    const before = await asked();
    await t.say("Check April too.");
    await t.heartbeat.resumeQueuedRuns();
    await expect.poll(asked, { timeout: 30_000, message: "the follow-up asks the warm Runner" }).not.toEqual(before);
    const run = await last();
    expect(run).toMatchObject({ status: "running", nativePhase: "observed" });

    await t.db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerGeneration: 9, leaseOwner: "the other controller",
      leaseExpiresAt: new Date(Date.now() + 600_000) }).where(eq(nativeRunFinalizations.runId, run.id));
    const taken = await claim(run.id), journal = await asked();
    if (answers) signal("SIGCONT");
    await renewNativeExecutionLeasesNow(t.db);
    const ended = await Promise.race([t.heartbeat.drainActiveRunExecutions().then(() => "ended"),
      new Promise(resolve => setTimeout(resolve, 15_000, "still calling the Runner"))]);
    expect(ended).toBe("ended");
    expect(await claim(run.id)).toEqual(taken);
    expect(await last()).toMatchObject({ id: run.id, status: "running", errorCode: null });
    expect(signal(0), "the Runner lives").toBe(true);
    expect(await asked(), "nothing more is asked of it here").toEqual(journal);
    expect((await t.turns()).map(turn => turn.before), "no turn was sent").toEqual([0]);
  }, 120_000);
});
