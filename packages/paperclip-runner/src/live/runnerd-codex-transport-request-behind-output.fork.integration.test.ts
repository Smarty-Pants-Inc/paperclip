// The server's database takes nothing for some seconds in the middle of a live turn. Nothing is acknowledged that is not saved, so the
// Runner takes nothing more from its provider, which goes on writing. What a person asks for is sent when the database is back, and the
// provider's answer lies behind all that it has written. The real Runner, its provider scripted.
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary } from "../../test/support/runnerd-transport.js";

const PIECES = 6_000;
const identity = { runnerInstanceId: "runner-behind", environmentLeaseId: "lease-behind", runId: "run-behind",
  normalizedSessionId: "session-behind", turnId: "turn-behind", itemId: "item-behind" };
const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

/** Writes its pieces once the file `work` is there and looks for messages between two of them, as a model at work does. The turn ends with the file `end`, or when it is interrupted. */
const PROVIDER = `
import { existsSync } from "node:fs";
import { createInterface } from "node:readline";
const [gates, pieces] = [process.argv[2], Number(process.argv[3])], threadId = "thread-behind";
const send = value => process.stdout.write(JSON.stringify(value) + "\\n");
const until = check => new Promise(resolve => { const look = setInterval(() => { if (check()) { clearInterval(look); resolve(); } }, 20); });
let turns = 0, stopped = false;
async function work(turnId) {
  await until(() => existsSync(gates + "/work"));
  // A message ends after 200 pieces and the next one begins: that is saved, unlike a piece.
  let text = "";
  for (let piece = 0; piece < pieces && !stopped; piece += 1) {
    const id = "answer-" + Math.floor(piece / 200), delta = "<" + piece + "> ";
    if (piece % 200 === 0) send({ method: "item/started", params: { threadId, turnId, item: { id, type: "agentMessage", text: text = "" } } });
    send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: id, delta } });
    text += delta;
    if (piece % 200 === 199) send({ method: "item/completed", params: { threadId, turnId, item: { id, type: "agentMessage", text } } });
    await new Promise(resolve => { setImmediate(resolve); });
  }
  await until(() => stopped || existsSync(gates + "/end"));
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
}
createInterface({ input: process.stdin }).on("close", () => process.exit(0)).on("line", line => {
  const { id, method, params = {} } = JSON.parse(line);
  if (!method || id === undefined) return;
  if (method === "initialize") send({ id, result: { user: { sessionId: "behind" } } });
  else if (method.startsWith("thread/")) send({ id, result: { model: "none", modelProvider: "none", thread: { id: threadId, sessionId: "behind", status: { type: "idle" }, turns: [] }, data: [], nextCursor: null } });
  else if (method === "turn/start") {
    const turnId = "provider-turn-" + (++turns);
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    if (turns === 1) void work(turnId);
    else {
      send({ method: "item/completed", params: { threadId, turnId, item: { id: "next", type: "agentMessage", text: "This is turn " + turns + "." } } });
      send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
    }
  } else if (method === "turn/steer") {
    send({ id, result: { turnId: params.expectedTurnId } });
    send({ method: "item/completed", params: { threadId, turnId: params.expectedTurnId, item: { id: "heard-" + id, type: "agentMessage", text: "You said: " + params.input.map(entry => entry.text).join(" ") } } });
  } else if (method === "turn/interrupt") { stopped = true; send({ id, result: {} }); }
  else send({ id, error: { code: -32601, message: "unsupported" } });
});
`;

/** A turn whose provider has written all its pieces, of which the Runner has taken no more than it may before an acknowledgement. */
async function databaseStands() {
  const root = await mkdtemp(join(tmpdir(), "runnerd-behind-")), provider = join(root, "provider.mjs");
  await writeFile(provider, PROVIDER);
  const server = createServer();
  let core: DurablePrpControlPlane | null = null, database = Promise.resolve(), back = () => {};
  server.on("upgrade", (request, socket, head) => { if (core) core.handleUpgrade(request, socket, "/runner", head); else socket.destroy(); });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const { port } = server.address() as { port: number };
  const { transport, evidence, detachControllerForRestart } = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: process.execPath, codexArgs: [provider, root, String(PIECES)],
    stateDirectory: join(root, "state"), prpIdentity: identity, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 60_000,
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      core = next;
      next.setCheckpointPersistence(async () => { await database; });
      return { connectUrl: `ws://127.0.0.1:${port}/runner`, release: () => undefined };
    },
  });
  cleanups.push(async () => {
    back();
    const pid = evidence().runnerPid;
    await detachControllerForRestart().catch(() => undefined);
    const signal = (name: NodeJS.Signals | 0) => { try { return process.kill(-pid!, name); } catch { return false; } };
    if (pid) {
      signal("SIGKILL");
      await vi.waitFor(() => expect(signal(0)).toBe(false), { timeout: 10_000 });
    }
    server.closeAllConnections();
    await new Promise<void>(closed => server.close(() => closed()));
    await rm(root, { recursive: true, force: true });
  });
  await transport.request("thread/start", { cwd: root, dynamicTools: [] });
  const start = async () => (await transport.request("turn/start", { input: [{ type: "text", text: "Work for a while." }] })).turn as { id: string };
  const turn = await start(), notifications = transport.notifications()[Symbol.asyncIterator]();
  /** What the driver is told until the turn's end: the numbers of the pieces, and the messages that are not made of them. */
  const read = async () => {
    const pieces: number[] = [], messages: string[] = [];
    for (;;) {
      const next = await notifications.next();
      if (next.done) throw new Error("the notifications ended");
      const { method, params } = next.value as { method: string; params: { delta?: string; item?: { type: string; text: string } } };
      if (method === "item/agentMessage/delta") pieces.push(...(params.delta!.match(/\d+/g) ?? []).map(Number));
      if (method === "item/completed" && params.item!.type === "agentMessage" && !params.item!.text.startsWith("<")) messages.push(params.item!.text);
      if (method === "turn/completed") return { pieces, messages };
    }
  };
  const reading = read();
  void reading.catch(() => undefined);
  database = new Promise<void>(saved => { back = saved; });
  await writeFile(join(root, "work"), "");
  let produced = -1;
  await vi.waitFor(async () => {
    const { nextSourceSeq, ackedSourceSeq } = JSON.parse(await readFile(join(root, "state", "runner", "runner-state.json"), "utf8")) as { nextSourceSeq: number; ackedSourceSeq: number };
    const stands = nextSourceSeq === produced && nextSourceSeq - ackedSourceSeq > 100;
    produced = nextSourceSeq;
    expect(stands).toBe(true);
  }, { timeout: 60_000, interval: 500 });
  // The rest is written and waits with the provider: more than the 1,024 that the Runner once put aside.
  expect(PIECES - produced).toBeGreaterThan(1_500);
  return { transport, turn, start, reading, read, databaseIsBack: () => back(), end: () => writeFile(join(root, "end"), "") };
}

describe("the server's database has taken nothing for some seconds in the middle of a live turn", () => {
  it("and a person's Stop, pressed meanwhile, ends the turn when it is back; the conversation goes on", async () => {
    const { transport, turn, start, reading, read, databaseIsBack } = await databaseStands();
    const stopping = transport.request("turn/interrupt", { threadId: "thread-behind", turnId: turn.id, reason: "person_stop" });
    void stopping.catch(() => undefined);
    databaseIsBack();
    await stopping;
    const { pieces } = await reading;
    expect(pieces).toEqual(pieces.map((_, index) => index));
    await start();
    expect((await read()).messages).toEqual(["This is turn 2."]);
  }, 180_000);

  it("and a person's message, sent meanwhile, reaches the running turn once when it is back", async () => {
    const { transport, turn, reading, databaseIsBack, end } = await databaseStands();
    const steering = transport.request("turn/steer", { threadId: "thread-behind", expectedTurnId: turn.id, input: [{ type: "text", text: "Also look at March." }] });
    void steering.catch(() => undefined);
    databaseIsBack();
    await steering;
    await end();
    expect(await reading).toEqual({ pieces: Array.from({ length: PIECES }, (_, index) => index), messages: ["You said: Also look at March."] });
  }, 180_000);
});
