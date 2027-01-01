// Fork: a person writes to an agent, and one of its settings has changed since the last turn. The server starts a Runner in the agent's
// computer that is to go on in the saved conversation, and the Runner never says whether it opens: it has ended, it only looks dead, or it
// has signed in and stands still. That is no word about the conversation. The same try stops this Runner, proves its end and opens the
// saved conversation once more. Where that isn't possible it answers in a new one, as before. Real queue, worker, PostgreSQL, object
// store, executor and Runner; only the sandbox provider and the model are stand-ins.
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a Runner that never says whether the saved conversation opens", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { vi.stubEnv("PAPERCLIP_REOPEN_UNANSWERED_CONVERSATION", "true"); if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { vi.stubEnv("PAPERCLIP_REOPEN_UNANSWERED_CONVERSATION", undefined); await t?.close(); });

  /** The Runners at work in the computer, by their process ids out here. */
  function runners(): number[] {
    const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
    const own = network(t.boxes.values().next().value!.pid);
    if (!own || own === network(process.pid)) throw new Error("The computer has no network of its own");
    return readdirSync("/proc").filter(id => /^\d+$/.test(id) && network(id) === own).filter(id => {
      try {
        const args = readFileSync(`/proc/${id}/cmdline`, "utf8").split("\0");
        return args[0]!.endsWith("paperclip-runnerd") && args[1] !== "reap-lineage" && args.includes("--state-dir");
      } catch { return false; }
    }).map(Number);
  }
  const alive = (pid: number) => { try { return !/^\d+ \(.*\) Z/.test(readFileSync(`/proc/${pid}/stat`, "utf8")); } catch { return false; } };

  /** One saved turn; its Runner is gone; then, if asked, somebody changes a setting of the agent. */
  async function savedTurn({ changed = true } = {}) {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    if (changed) await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"idleTimeoutMs":500000}'::jsonb` }).where(eq(agents.id, t.agentId));
    return (await t.opens())[0]!.thread;
  }
  /** The next Runner that has started: nothing of the server reaches it, and it dies. */
  async function dies(known: number[] = []) {
    await expect.poll(() => runners().filter(pid => !known.includes(pid)).length, { timeout: 60_000, interval: 50 }).toBe(1);
    const pid = runners().find(pid => !known.includes(pid))!;
    // Not before it has written down that it lives: until then nobody could say that it is gone.
    await expect.poll(() => { try {
      const args = readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0"), directory = args[args.indexOf("--state-dir") + 1];
      return JSON.parse(readFileSync(`/proc/${pid}/root${directory}/runner-state.json`, "utf8")).lifecycle;
    } catch { return null; } }, { timeout: 10_000, interval: 20 }).toBe("connecting");
    process.kill(pid, "SIGKILL");
    return pid;
  }
  /** The provider answers one look at the living Runner as if it were gone. */
  function takenForDead() {
    const { pluginWorkerManager } = t, call = pluginWorkerManager.call.bind(pluginWorkerManager), seen: number[] = [];
    pluginWorkerManager.call = (async (plugin: string, method: string, params: any, ...rest: []) => {
      const answer = await call(plugin, method as never, params as never, ...rest) as { exitCode?: number };
      if (seen.length || method !== "environmentExecute" || params.args?.[2] !== "paperclip-runner-monitor" || answer.exitCode !== 0) return answer;
      seen.push(...runners());
      t.provider.answers = () => true;
      return { ...answer, exitCode: 45, stdout: "", stderr: "" };
    }) as typeof pluginWorkerManager.call;
    return seen;
  }
  /** The Runner has signed in, and the model's program was asked to open the conversation. Then the Runner stands still for good. */
  async function standsStill() {
    await expect.poll(async () => (await t.opens()).filter(open => open.event === "resume").length, { timeout: 90_000, interval: 100 }).toBe(1);
    const [pid] = runners();
    process.kill(pid!, "SIGSTOP");
    return pid!;
  }
  /** She was answered in the run's first try, once, and nothing fell. The turns the model already knew say in which conversation. */
  async function answered(before: number) {
    const runs = await t.runs(), run = runs.at(-1)!;
    expect(runs.map(run => run.status), run.error ?? "her run").toEqual(["succeeded", "succeeded"]);
    const [tries] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
    expect(tries).toMatchObject({ phase: "committed", attempt: 1 });
    expect(await t.heard(WORDS), "her message reaches the model once").toBe(1);
    expect(runners(), "one Runner at work").toHaveLength(1);
    await t.say("Check June.");
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, before, before + 1]);
  }

  boxIt.each(["it has ended", "it lives and is taken for dead", "it has signed in and stands still"] as const)("goes on in the saved conversation when %s", async what => {
    const thread = await savedTurn();
    if (what === "it has signed in and stands still") await t.holdNextResume(); else t.provider.answers = () => false;
    const seen = what === "it lives and is taken for dead" ? takenForDead() : [];
    await t.say(WORDS);
    const ended = t.drain();
    if (what === "it has ended") { seen.push(await dies()); t.provider.answers = () => true; }
    if (what === "it has signed in and stands still") seen.push(await standsStill());
    await ended;
    expect(seen).toHaveLength(1);
    expect(seen.some(alive), "the first Runner is gone").toBe(false);
    await answered(1);
    expect((await t.turns()).every(turn => turn.thread === thread)).toBe(true);
  }, 280_000);

  // A chat keeps its conversation when nothing of the agent's settings has changed, but the person would see her message fall.
  const chat = () => t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
    .where(eq(issues.id, t.issueId));
  boxIt.each([
    { what: "it has ended", changed: false }, { what: "it has signed in and stands still", changed: false }, { what: "it has ended", changed: true },
  ])("goes on in a chat's saved conversation when $what, settings changed: $changed", async ({ what, changed }) => {
    await chat();
    const thread = await savedTurn({ changed });
    if (what === "it has ended") t.provider.answers = () => false; else await t.holdNextResume();
    await t.say(WORDS);
    const ended = t.drain(), first = what === "it has ended" ? await dies() : await standsStill();
    t.provider.answers = () => true;
    await ended;
    expect(alive(first), "the first Runner is gone").toBe(false);
    await answered(1);
    expect((await t.turns()).every(turn => turn.thread === thread)).toBe(true);
  }, 280_000);

  boxIt("keeps a chat's saved conversation when the second Runner ends as well", async () => {
    await chat();
    const thread = await savedTurn({ changed: false });
    t.provider.answers = () => false;
    await t.say(WORDS);
    const ended = t.drain(), first = await dies();
    await dies([first]);
    t.provider.answers = () => true;
    await ended;
    // As without a second opening: her message falls, and nothing was put aside.
    expect((await t.runs()).map(run => [run.status, run.errorCode])).toEqual([["succeeded", null], ["failed", "native_runner_process_exited"]]);
    expect(await t.opens()).toEqual([{ event: "start", thread }]);
    const [saved] = await t.runs();
    expect((await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, saved!.id))).map(row => row.status)).toContain("current");
  }, 280_000);

  // Unset is how it ships. Then everything stays as it was.
  boxIt.each([undefined, "false", "1"])("answers in a new conversation at once unless it is switched on (%s)", async setting => {
    vi.stubEnv("PAPERCLIP_REOPEN_UNANSWERED_CONVERSATION", setting);
    const thread = await savedTurn();
    t.provider.answers = () => false;
    await t.say(WORDS);
    const ended = t.drain();
    await dies();
    t.provider.answers = () => true;
    await ended;
    expect((await t.opens()).filter(open => open.event === "resume")).toEqual([]);
    expect((await t.turns()).at(-1)!.thread).not.toBe(thread);
    await answered(0);
  }, 280_000);

  boxIt("answers in a new conversation, in the same try, when the second Runner ends as well", async () => {
    await savedTurn();
    t.provider.answers = () => false;
    await t.say(WORDS);
    const ended = t.drain(), first = await dies();
    await dies([first]);
    t.provider.answers = () => true;
    await ended;
    await answered(0);
  }, 280_000);

  boxIt("opens nothing a second time when nobody can say whether the first Runner is gone", async () => {
    const thread = await savedTurn();
    await t.holdNextResume();
    await t.say(WORDS);
    const ended = t.drain();
    await standsStill();
    t.provider.needs = command => command.includes("paperclip-runner-recovery-check") ? Number.MAX_SAFE_INTEGER : 0;
    await ended;
    t.provider.needs = undefined;
    expect((await t.opens()).filter(open => open.event === "resume")).toEqual([{ event: "resume", thread }]);
    await answered(0);
  }, 280_000);
});
