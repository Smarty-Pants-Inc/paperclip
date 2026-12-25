// Fork: a server ends while a task's finished session is idle in its sandbox. The Runner there has nobody left to renew its
// connection permit: at the permit's end it stops its provider, saves its state as `recoverable_failure` and exits. The next
// server has the save of that very turn, and refused every later start (resumed_not_suspended). Real queue, PostgreSQL, object
// store, executor and Runner; the first server is a process of its own. The sandbox provider and the model are stand-ins. The
// permit lasts an hour, so the test ends the Runner and writes what `record_recoverable_transport_failure` writes (runner.rs).
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a Runner whose permit ended with no server left", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(() => t?.close());

  /** The other server answers one message and ends with its session idle. */
  async function answeredElsewhere() {
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    const ended = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await ended;
    return first!;
  }
  const states = async () => (await Promise.all([...t.boxes.values()].map(async box => {
    const files = box.outside("/box");
    return (await readdir(files, { recursive: true })).filter(name => name.endsWith("/runner-state.json")).map(name => join(files, name));
  }))).flat();
  async function permitEnds(more: Record<string, unknown> = {}) {
    for (const box of t.boxes.values()) box.halt();
    const [path, ...others] = await states();
    expect(others).toEqual([]);
    const state = JSON.parse(await readFile(path!, "utf8"));
    expect(state).toMatchObject({ lifecycle: "ready", recoverableFailure: null, outbox: [] });
    await writeFile(path!, JSON.stringify({ ...state, lifecycle: "recoverable_failure", recoverableFailure: "lease_expired_requires_bootstrap",
      diagnostics: [...state.diagnostics, "active connection lease expired"], ...more }));
    return path!;
  }
  async function next() {
    await t.say(WORDS);
    return (await t.drain()).at(-1)!;
  }

  boxIt.each([["still up", false], ["stopped and woken again", true]] as const)("goes on in the same conversation, the sandbox %s", async (_how, bootsAnew) => {
    const first = await answeredElsewhere();
    t.provider.bootsAnew = bootsAnew;
    await permitEnds();
    const run = await next();
    expect(run.status, run.error ?? "next turn").toBe("succeeded");
    expect(run.nativeSessionId).toBe(first.nativeSessionId);
    expect(await t.turns()).toMatchObject([{ before: 0 }, { before: 1 }]);
    expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
  }, 240_000);

  boxIt("control: is refused as before, and nothing is touched, while it holds an event that no server has", async () => {
    const first = await answeredElsewhere();
    const path = await permitEnds({ outbox: [{ eventType: "item.completed" }] });
    const before = await readFile(path, "utf8");
    expect(await next()).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId });
    expect(await t.heard(WORDS)).toBe(0);
    expect(await readFile(path, "utf8")).toBe(before);
  }, 240_000);
});
