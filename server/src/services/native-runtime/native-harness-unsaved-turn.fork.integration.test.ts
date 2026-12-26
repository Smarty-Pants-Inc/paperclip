// Fork: a finished turn that never reached the store stays in the conversation, although the store has an older save of it.
import { existsSync, readdirSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("a turn that only the server's disk has", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  afterEach(async () => { await t?.close(); vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", ""); });
  const fixture = nativeRestartFixture();
  const store = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt("is still in the conversation when the server ends while it puts that turn into a new box", async () => {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    const box = t = await sandboxConversation(fixture), { db, companyId, issueId } = box;
    const stored = () => db.select().from(nativeHarnessBackups)
      .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current")));
    /** The run whose turn is in this copy on the server's disk. */
    const turnOf = async (copy: string) => {
      const [scope] = existsSync(box.sessions()) ? readdirSync(box.sessions()) : [];
      return scope ? readFile(join(box.sessions(), scope, "failover-backups", copy, "runner", "runner-state.json"), "utf8")
        .then(state => JSON.parse(state).runId as string, () => null) : null;
    };

    const before = await box.startController();
    const first = await before.wake();
    expect(first.status).toBe("succeeded");
    await waitForCondition("the first turn in the store", async () => (await stored()).length === 1, 30_000);
    // The store takes no save while the second turn ends. The server has it on its own disk.
    store.refuseSaves(true);
    const second = await before.say("Check April.");
    expect(second.status).toBe("succeeded");
    await waitForCondition("the second turn on the server's disk", async () => store.refused() > 0 && await turnOf("warm/current") === second.id, 30_000);
    await before.kill();
    await box.loseBox();
    store.refuseSaves(false);
    expect((await stored()).map(row => row.runId)).toEqual([first.id]);

    // The next process fetches the second turn from that disk for a new box, and ends before the run saved anything.
    const after = await box.startController(0);
    const copied = new Promise<string | null>(resolve => box.duringNextCopyIn(async () => {
      const turn = await turnOf("current");
      await after.kill();
      resolve(turn);
      return new Promise(() => {}); // Nobody is left to answer.
    }));
    void after.say("Check May.").catch(() => undefined);
    expect(await copied).toBe(second.id);

    // The process after it takes up that run, as every server does when it starts.
    expect((await (await box.startController(0)).recover()).status).toBe("succeeded");
    const turns = await box.turns();
    expect(turns).toEqual([0, 1, 2].map(before => ({ thread: turns[0]!.thread, before })));
  }, 280_000);
});
