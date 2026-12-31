// Fork: a person writes to an agent whose computer sleeps. The start sends its small commands, and the provider leaves one of them without
// an answer. Those that do no harm when they run twice, late or beside themselves are sent once more, and she gets her answer in the same
// conversation. Real queue, PostgreSQL, executor and Runner; the provider is a stand-in at its plug-in RPC edge.
import { randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRuns, toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { clearEarlierConversations } from "./earlier-conversation-files.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
const UNSURE = "Boat command result_unconfirmed, evidence=unknown (possibly ran).", API = "Boat API call failed (unavailable) (timeout).";

/** The start's commands that may go out twice, by the words that only they carry. A number: it's about that sending, because the one before has its own rule. */
const STEPS: [string, (command: string) => boolean, number?][] = [
  ["puts away the last turn's private files", c => c.includes(clearEarlierConversations)],
  ["reads what Git knows there", c => c.includes("paperclip-git-context")],
  ["keeps the agent's files out of Git", c => c.includes("Unsafe runtime exclusion directory")],
  ["reads the way to the programs", c => c.includes(`printf '\\000%s\\000' "$PATH"`)],
  ["lays the launchers for GitHub", c => c.includes("GitHub operation launcher upload lock")],
  ["lists the Runners that were here before", c => c.includes("paperclip-runner-port-holders")],
  ["reads the last Runner's state before it's put away", c => /^sh -c test -f \S+runner-state\.json. && base64 < \S+$/.test(c), 2],
  ["reads the state of the last turn", c => /^sh -c test -.* && test -.*base64 </.test(c) && c.includes("runner-state.json")],
  ["looks which files are there", c => c.includes("JSON.stringify(present)")],
];
/** And those that only a new computer gets. */
const FIRST_STEPS: typeof STEPS = [
  ["makes the task's folder", c => c.includes('"preparationIdentity"')],
  ["lays the program that saves the folder", c => c.includes("stage=helper")],
  // Without an answer to the first look, at a program that came with the computer, the start takes another way.
  ["checks the Runner's program", c => c.includes("--build-metadata"), 2],
];
const whichOf = (step: string) => [...STEPS, ...FIRST_STEPS].find(([name]) => name === step)?.[2] ?? 1;
const CLEARS = "puts away the last turn's private files", LAUNCHERS = "lays the launchers for GitHub", CHECKS_BRIDGE = "checks the bridge to GitHub";
const OTHERS: typeof STEPS = [[CHECKS_BRIDGE, c => c.includes("/runtime-tools/github/credentials") && c.includes("No active GitHub run")]];
const nameOf = (command: string) => [...STEPS, ...FIRST_STEPS, ...OTHERS].find(([, is]) => is(command))?.[0];

describeEmbeddedPostgres("a start whose own small command gets no answer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  type Execute = (params: Record<string, unknown>) => Promise<unknown>;
  /** Decides what the server gets for a named command. `run` is the computer's own answer. */
  let answer: (step: string, sending: number, run: (env?: Record<string, string>) => Promise<unknown>) => Promise<unknown>;
  let sent: string[], behind: Promise<unknown>[], noes: unknown[];
  const times = (step: string) => sent.filter(name => name === step).length;
  const lost = (message = UNSURE) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message });

  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    type Call = (plugin: string, method: string, params: any, ...rest: unknown[]) => Promise<unknown>;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    answer = (_step, _sending, run) => run();
    sent = [];
    behind = [];
    noes = [];
    manager.call = async (plugin, method, params, ...rest) => {
      const run: Execute = changed => call.call(manager, plugin, method, changed, ...rest);
      const step = method === "environmentExecute" ? nameOf([params.command, ...params.args ?? [], params.stdin ?? ""].join(" ").trimEnd()) : undefined;
      if (!step) return run(params);
      sent.push(step);
      return answer(step, times(step), env => run(env && params.command === "node" ? { ...params, env: { ...params.env, ...env } } : params));
    };
  });
  /** One good turn; then the computer sleeps. */
  async function asleep() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const box of t.boxes.values()) box.halt();
    sent = [];
  }
  afterEach(async () => { await Promise.allSettled(behind ?? []); await t?.close(); });

  /** With GitHub connected, the launchers carry the address of this start's own bridge, and another part of the server writes them. */
  async function connectGitHub() {
    // The cases share one company.
    if ((await t.db.select().from(toolApplications).where(eq(toolApplications.companyId, t.companyId))).length) return;
    const [application] = await t.db.insert(toolApplications).values({ companyId: t.companyId, name: "GitHub", type: "mcp_http" }).returning();
    const [connection] = await t.db.insert(toolConnections).values({ companyId: t.companyId, applicationId: application!.id, name: "GitHub", uid: randomUUID(),
      transport: "mcp_remote", authKind: "none", enabled: false, status: "disabled", config: { sourceTemplateKey: "github" } }).returning();
    await t.db.insert(toolConnectionInstalls).values({ companyId: t.companyId, connectionId: connection!.id, targetType: "company", targetId: t.companyId });
  }

  function slowRename() {
    const file = join(realpathSync(tmpdir()), `slow-rename-${randomUUID()}.cjs`);
    writeFileSync(file, `const fs = require("node:fs/promises"), { rename } = fs;
fs.rename = async (...names) => { await new Promise(resolve => setTimeout(resolve, 1000)); return rename(...names); };`);
    return file;
  }

  /** The first sending of this step has no answer. */
  const lose = (step: string, way: string) => {
    const which = whichOf(step);
    answer = async (name, sending, run) => {
      if (name !== step || sending !== which) return run();
      if (way === "it ran") await run();
      // The worst way to run beside itself: each of them has to come out well, whichever the server hears. They put things into place
      // slowly, so that all four have looked before the first one is done.
      if (way === "four run at once") noes.push(...(await Promise.all([1, 2, 3, 4].map(() => run({ NODE_OPTIONS: `--require ${slowRename()}` }))) as { exitCode: number }[]).filter(end => end.exitCode !== 0));
      // Beside the second sending or right after it.
      if (way === "it comes late") behind.push(new Promise(resolve => setTimeout(resolve, 1_100)).then(() => run()));
      throw lost(way === "the provider is away" ? API : UNSURE);
    };
  };
  /** Every start came through, the lost command went out twice, and nothing was asked of the model twice. */
  async function expectGoodStarts(step: string, starts: number) {
    await Promise.all(behind);
    const runs = await t.runs();
    process.stdout.write(`PROBE ${step}: ${times(step)} sendings, ${runs.map(run => `${run.status} ${run.error ?? ""}`).join(", ")}\n`);
    expect(runs.map(run => run.status)).toEqual(Array(starts).fill("succeeded"));
    expect(noes, "ends with a no").toEqual([]);
    expect(times(step), "sendings").toBeGreaterThan(whichOf(step));
    expect(new Set((await t.turns()).map(turn => turn.thread)).size, "conversations of the model").toBe(1);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual(Array.from({ length: starts }, (_, n) => n));
  }
  const WAYS = ["it ran", "it comes late", "the provider is away", "four run at once"];

  boxIt.each(STEPS.flatMap(([step]) => WAYS.map(way => [step, way])))("goes on in the same conversation: it %s, and %s", async (step, way) => {
    await asleep();
    lose(step!, way!);
    await t.say(WORDS);
    await t.drain();
    await expectGoodStarts(step!, 2);
    expect(await t.heard(WORDS)).toBe(1);
  }, 120_000);

  boxIt.each(WAYS)("goes on with GitHub connected: it lays the launchers, and %s", async way => {
    await connectGitHub();
    await asleep();
    lose(LAUNCHERS, way!);
    await t.say(WORDS);
    await t.drain();
    await expectGoodStarts(LAUNCHERS, 2);
  }, 120_000);

  boxIt.each(FIRST_STEPS.flatMap(([step]) => WAYS.map(way => [step, way])))("makes a new computer ready: it %s, and %s", async (step, way) => {
    lose(step!, way!);
    await t.wake();
    await expectGoodStarts(step!, 1);
  }, 120_000);

  boxIt("ends as before when the second sending has no answer either", async () => {
    await asleep();
    answer = async (name, _sending, run) => { if (name === "reads what Git knows there") throw lost(); return run(); };
    await t.say(WORDS);
    const fallen = (await t.drain())[1]!;
    expect([fallen.status, fallen.error, times("reads what Git knows there"), await t.heard(WORDS)]).toEqual(["failed", UNSURE, 2, 0]);
  }, 120_000);

  boxIt.each(["an answer that says no", "a computer that was archived"])("asks nobody again after %s", async what => {
    await asleep();
    answer = async (name, _sending, run) => {
      if (name !== "reads what Git knows there") return run();
      if (what === "an answer that says no") return { exitCode: 1, signal: null, stdout: "", stderr: "", timedOut: false };
      throw lost(`${UNSURE} Boat box archived.`);
    };
    await t.say(WORDS);
    expect((await t.drain())[1]!.status).toBe("failed");
    expect(times("reads what Git knows there")).toBe(1);
  }, 120_000);

  /** The board's own Stop route, as the signed-in person. */
  function stop(runId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response);
  }

  // The launchers' step lets go of a stopped start after 15 seconds, and its command can still be under way then.
  boxIt.each([["reads what Git knows there", "while her Stop waits"], [LAUNCHERS, "while her Stop waits"], [LAUNCHERS, "when her Stop has ended the run"]])(
    "sends nothing again after her Stop: it %s, and the answer gets lost %s", async (step, when) => {
    if (step === LAUNCHERS) await connectGitHub();
    await asleep();
    let lose = () => {};
    const held = new Promise<void>(resolve => { lose = resolve; });
    answer = async (name, _sending, run) => {
      if (name !== step) return run();
      await held;
      throw lost();
    };
    try {
      await t.say(WORDS);
      const draining = t.drain();
      await expect.poll(() => times(step!), { timeout: 60_000 }).toBe(1);
      const stopping = stop((await t.runs())[1]!.id);
      if (when === "while her Stop waits") await new Promise(resolve => setTimeout(resolve, 1_500));
      else { expect((await stopping).status).toBe(200); await draining; }
      lose();
      await draining;
      await stopping;
      await new Promise(resolve => setTimeout(resolve, 3_000));
      const ended = (await t.runs()).slice(1).map(run => `${run.status} ${run.errorCode ?? ""} ${(run.error ?? "").slice(0, 90)}`);
      process.stdout.write(`PROBE Stop, ${step}, ${when}: ${times(step!)} sendings, heard ${await t.heard(WORDS)}, answer ${(await stopping).status}, ${ended.join(" / ")}\n`);
      expect([times(step!), await t.heard(WORDS)], "sendings, and turns with her words").toEqual([1, 0]);
      // A start that breaks off by itself while the Stop still waits for this step is recorded as failed. It was so when the command went out only once.
      if (step !== LAUNCHERS || when !== "while her Stop waits") expect((await t.runs())[1]!.status).toBe("cancelled");
    } finally { lose(); }
  }, 180_000);

  boxIt("leaves GitHub's newer address alone when the first writing of the launchers comes at last", async () => {
    await connectGitHub();
    await asleep();
    let late: (() => Promise<unknown>) | undefined;
    answer = async (name, sending, run) => {
      // The bridge never passes its check, so the same start writes the launchers once more, without an address.
      if (name === CHECKS_BRIDGE) return { exitCode: 1, signal: null, stdout: "", stderr: "", timedOut: false };
      if (name !== LAUNCHERS || sending > 1) return run();
      late = run;
      throw lost();
    };
    const brokers = () => [...t.boxes.values()].flatMap(box => {
      const home = box.outside("/box");
      return readdirSync(home, { recursive: true }).map(String).filter(name => name.endsWith("/broker.json")).sort()
        .map(name => JSON.parse(readFileSync(join(home, name), "utf8")).url as string);
    });
    // The agent is at work until the checks are given up.
    await t.waitForInput();
    await t.say(WORDS);
    const draining = t.drain();
    try {
      await expect.poll(brokers, { timeout: 90_000, interval: 500 }).toEqual([""]);
      process.stdout.write(`PROBE launchers written ${times(LAUNCHERS)} times\n`);
      await late!();
      expect(brokers(), "the address after the late writing").toEqual([""]);
    } finally { await t.releaseAnswer(); await draining; }
  }, 180_000);

  boxIt("leaves the file of the earlier conversation alone when the first clearing comes at last", async () => {
    await asleep();
    let late: (() => Promise<unknown>) | undefined, stage = "";
    answer = async (name, sending, run) => {
      if (name !== CLEARS) return run();
      if (sending === 1) { late = run; throw lost(); }
      const end = await run() as { stdout: string };
      stage = end.stdout.trim();
      return end;
    };
    await t.say(WORDS);
    await t.drain();
    expect(stage).toMatch(/^stage-/);
    // As the server lays it there for the agent, who is then told where it is.
    const place = (of: string) => join(realpathSync(tmpdir()), "paperclip-earlier", of), lay = () => {
      const file = join(place(stage), "earlier.jsonl");
      writeFileSync(file, "{}\n");
      return file;
    };
    const own = lay(), before = stage;
    await late!();
    expect(existsSync(own), "this turn's file after the late clearing").toBe(true);
    await t.say("Check May as well.");
    await t.drain();
    expect(stage).not.toBe(before);
    const next = lay();
    await late!();
    expect([existsSync(next), existsSync(place(before))], "the next turn's file, and the place of the turn before").toEqual([true, false]);
  }, 120_000);
});
