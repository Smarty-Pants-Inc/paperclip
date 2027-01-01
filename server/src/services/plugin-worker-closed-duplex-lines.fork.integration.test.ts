import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { afterEach, beforeEach, expect, it } from "vitest";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createPluginWorkerManager, type PluginWorkerHandle } from "./plugin-worker-manager.js";

// More lines than the host keeps with their session id (4,096), with some to spare.
const MANY = 4_200;
const HANG_GUARD_MS = 60_000;

const manifest: PaperclipPluginManifestV1 = {
  id: "test.duplex-lines", apiVersion: 1, version: "1.0.0", displayName: "Duplex lines",
  description: "Holds many duplex lines", author: "Paperclip", categories: ["automation"],
  capabilities: [], entrypoints: { worker: "duplex-lines.fork.mjs" },
};

let manager: ReturnType<typeof createPluginWorkerManager>;
let worker: PluginWorkerHandle;

async function startWorker(): Promise<PluginWorkerHandle> {
  return manager.startWorker(randomUUID(), {
    entrypointPath: join(import.meta.dirname, "../__tests__/fixtures/duplex-lines.fork.mjs"),
    execArgv: ["--import", import.meta.resolve("tsx")],
    manifest, config: {}, apiVersion: 1, hostHandlers: {},
    instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
  });
}

beforeEach(async () => {
  manager = createPluginWorkerManager();
  worker = await startWorker();
});
afterEach(async () => { await manager.stopAll(); });

const lineInput = (command: string[]) => ({
  driverKey: "lines", companyId: "company", environmentId: "environment", providerLeaseId: "lease", command,
});

/** Open one line. `ask` sends an order and resolves with the next text the line receives. */
async function openLine(on: PluginWorkerHandle) {
  const session = await on.openDuplexChannel(lineInput(["bridge"]));
  const received: string[] = [];
  let heard: ((text: string) => void) | undefined;
  session.onData((chunk) => {
    const text = new TextDecoder().decode(chunk);
    received.push(text);
    heard?.(text);
  });
  const ended = session.wait();
  const tell = (order: unknown) => session.write(new TextEncoder().encode(JSON.stringify(order)));
  const ask = (order: unknown) => {
    const next = new Promise<string>((resolve) => { heard = resolve; });
    tell(order);
    return Promise.race([
      next,
      ended.then((end) => { throw new Error(`the line ended: ${JSON.stringify(end)}`); }),
    ]);
  };
  const route = await ask({ route: true });
  return { route, workerSession: `session-of-${route}`, received, ended, tell, ask, close: () => session.close() };
}
type Line = Awaited<ReturnType<typeof openLine>>;
type Lines = { steady: Line; first: Line; last: Line };

/** Open and close many lines, one after another, while `steady` carries bytes. */
async function closeManyLines(on: PluginWorkerHandle, steady: Line) {
  const first = await openLine(on);
  await first.close();
  let last = first;
  for (let count = 1; count < MANY; count += 1) {
    last = await openLine(on);
    await last.close();
    if (count % 100 === 0) expect(await steady.ask({ say: `after ${count}` })).toBe(`after ${count}`);
  }
  return { first, last };
}

it("an open line goes on carrying bytes after its worker closed more than 4,096 others, and late frames of closed lines are dropped", async () => {
  const steady = await openLine(worker);
  const { first, last } = await closeManyLines(worker, steady);
  expect(await steady.ask({ say: "still here" })).toBe("still here");

  // A late data frame and a late exit of the oldest and of the newest closed line.
  const next = await openLine(worker);
  for (const closed of [first, last]) {
    const heardBefore = [...closed.received];
    expect(await steady.ask({ frames: [closed.route, closed.workerSession, "late"] })).toBe("sent");
    expect(closed.received).toEqual(heardBefore);
  }
  // Neither the open line nor the new one heard them, and both still work.
  expect(next.received).toEqual([next.route]);
  expect(steady.received).not.toContain("late");
  expect(await next.ask({ say: "new line" })).toBe("new line");
  expect(await steady.ask({ say: "same worker" })).toBe("same worker");
  await next.close();
  await steady.close();
}, HANG_GUARD_MS);

it.each([
  ["a line that was never opened", async ({ last }: Lines) =>
    [last.route.replace(/\d+$/, (number) => String(Number(number) + 1_000)), "session"]],
  ["an old closed line with its number written differently", async ({ first }: Lines) =>
    [first.route.replace(/\d+$/, (number) => `0${number}`), first.workerSession]],
  ["the open line, older than every closed one, with another session", async ({ steady }: Lines) =>
    [steady.route, "session"]],
  ["a recently closed line with another session", async ({ last }: Lines) => [last.route, "session"]],
  ["a closed line of another worker", async () => {
    const other = await openLine(await startWorker());
    await other.close();
    return [other.route, other.workerSession];
  }],
] as const)("still ends the worker on a frame for %s", async (_name, pick) => {
  const steady = await openLine(worker);
  const { first, last } = await closeManyLines(worker, steady);
  const [route, session] = await pick({ steady, first, last });
  steady.tell({ frames: [route, session, "foreign"] });
  await expect(steady.ended).resolves.toEqual({ exitCode: null });
  expect(steady.received).not.toContain("foreign");
}, HANG_GUARD_MS);

it("a new worker process does not know the lines of the one before it", async () => {
  const before = await openLine(worker);
  const ready = new Promise<void>((resolve) => { worker.on("ready", () => resolve()); });
  before.tell({ exit: true });
  await expect(before.ended).resolves.toEqual({ exitCode: null });
  await ready;
  const steady = await openLine(worker);
  await closeManyLines(worker, steady);
  steady.tell({ frames: [before.route, before.workerSession, "from before"] });
  await expect(steady.ended).resolves.toEqual({ exitCode: null });
  expect(before.received).toEqual([before.route]);
}, HANG_GUARD_MS);

const listen = (session: Awaited<ReturnType<PluginWorkerHandle["openDuplexChannel"]>>) => {
  const received: string[] = [];
  session.onData((chunk) => received.push(new TextDecoder().decode(chunk)));
  return received;
};

it("a line closed before anyone read it keeps none of its output", async () => {
  // The exit follows the output, so after the wait the host holds the output.
  const read = await worker.openDuplexChannel(lineInput(["print", "output"]));
  await expect(read.wait()).resolves.toEqual({ exitCode: 0 });
  expect(listen(read)).toEqual(["output"]);
  await read.close();

  const unread = await worker.openDuplexChannel(lineInput(["print", "output"]));
  await expect(unread.wait()).resolves.toEqual({ exitCode: 0 });
  await unread.close();
  expect(listen(unread)).toEqual([]);
}, HANG_GUARD_MS);

it("lines the host ended keep their unread output only for the 128 newest, and closing an unread line costs no other line its output", async () => {
  const ended: Array<Awaited<ReturnType<PluginWorkerHandle["openDuplexChannel"]>>> = [];
  for (let count = 0; count < 130; count += 1) {
    const session = await worker.openDuplexChannel(lineInput(["overrun", `output ${count}`]));
    await expect(session.wait()).resolves.toEqual({ exitCode: null });
    ended.push(session);
  }
  const closedUnread = await worker.openDuplexChannel(lineInput(["print", "output"]));
  await closedUnread.close();
  // Nobody closed these lines. The two oldest lost their output, every other kept it.
  expect(ended.map(listen)).toEqual(ended.map((_, count) => count < 2 ? [] : [`output ${count}`]));
}, HANG_GUARD_MS);
