// Fork: a person writes to an agent whose computer sleeps. The start sends its small commands, and the provider leaves one of them without
// an answer. Those that do no harm when they run twice, late or beside themselves are sent once more, and she gets her answer in the same
// conversation. Real queue, PostgreSQL, executor and Runner; the provider is a stand-in at its plug-in RPC edge.
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRuns } from "@paperclipai/db";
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
const nameOf = (command: string) => [...STEPS, ...FIRST_STEPS].find(([, is]) => is(command))?.[0];

describeEmbeddedPostgres("a start whose own small command gets no answer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  type Execute = (params: Record<string, unknown>) => Promise<unknown>;
  /** Decides what the server gets for a named command. `run` is the computer's own answer. */
  let answer: (step: string, sending: number, run: () => Promise<unknown>) => Promise<unknown>;
  let sent: string[], behind: Promise<unknown>[];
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
    manager.call = async (plugin, method, params, ...rest) => {
      const run: Execute = changed => call.call(manager, plugin, method, changed, ...rest);
      const step = method === "environmentExecute" ? nameOf([params.command, ...params.args ?? [], params.stdin ?? ""].join(" ").trimEnd()) : undefined;
      if (!step) return run(params);
      sent.push(step);
      return answer(step, times(step), () => run(params));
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

  /** The first sending of this step has no answer. */
  const lose = (step: string, way: string) => {
    const which = whichOf(step);
    answer = async (name, sending, run) => {
      if (name !== step || sending !== which) return run();
      if (way === "it ran") await run();
      // Beside the second sending or right after it.
      if (way === "it comes late") behind.push(new Promise(resolve => setTimeout(resolve, 1_100)).then(run));
      throw lost(way === "the provider is away" ? API : UNSURE);
    };
  };
  /** Every start came through, the lost command went out twice, and nothing was asked of the model twice. */
  async function expectGoodStarts(step: string, starts: number) {
    await Promise.all(behind);
    const runs = await t.runs();
    process.stdout.write(`PROBE ${step}: ${times(step)} sendings, ${runs.map(run => `${run.status} ${run.error ?? ""}`).join(", ")}\n`);
    expect(runs.map(run => run.status)).toEqual(Array(starts).fill("succeeded"));
    expect(times(step), "sendings").toBeGreaterThan(whichOf(step));
    expect(new Set((await t.turns()).map(turn => turn.thread)).size, "conversations of the model").toBe(1);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual(Array.from({ length: starts }, (_, n) => n));
  }
  const WAYS = ["it ran", "it comes late", "the provider is away"];

  boxIt.each(STEPS.flatMap(([step]) => WAYS.map(way => [step, way])))("goes on in the same conversation: it %s, and %s", async (step, way) => {
    await asleep();
    lose(step!, way!);
    await t.say(WORDS);
    await t.drain();
    await expectGoodStarts(step!, 2);
    expect(await t.heard(WORDS)).toBe(1);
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

  boxIt("sends nothing again after her Stop", async () => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db));
    app.use(errorHandler);
    await asleep();
    answer = async (name, _sending, run) => {
      if (name !== "reads what Git knows there") return run();
      const [run2] = (await t.runs()).slice(-1);
      // The route waits for the start to end, and the start waits for this answer.
      behind.push(request(app).post(`/api/heartbeat-runs/${run2!.id}/cancel`).send({}).then(response => response));
      await expect.poll(async () => (await t.db.select({ status: heartbeatRuns.status, reason: heartbeatRuns.error }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, run2!.id)))[0]!.status, { timeout: 5_000 }).not.toBe("running").catch(() => undefined);
      throw lost();
    };
    await t.say(WORDS);
    await t.drain();
    expect([(await t.runs())[1]!.status, times("reads what Git knows there"), await t.heard(WORDS)]).toEqual(["cancelled", 1, 0]);
  }, 120_000);
});
