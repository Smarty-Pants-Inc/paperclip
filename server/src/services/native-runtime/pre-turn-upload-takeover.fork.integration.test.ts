// The successor deliberately leaves its claim open. Give it a separate database
// so another case's recovery sweep cannot resume this task in its own sandbox.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a transfer the sandbox provider refuses before a turn", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  // Close the warm owner before the fixture closes its database clients.
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
  }

  boxIt("does not retire or retry a refused upload after another controller takes ownership", async () => {
    await firstTurn();
    const opened = await t.opens(), turns = await t.turns();
    const owner = randomUUID();
    let generation: number | undefined;
    let refusals = 0;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "in" || !to.includes("/sessions/")) return false;
      if (++refusals === 1) {
        const source = (await t.runs()).at(-1)!;
        const [moved] = await t.db.update(nativeRunFinalizations).set({ leaseOwner: owner,
          controllerGeneration: sql`${nativeRunFinalizations.controllerGeneration} + 1` })
          .where(sql`${nativeRunFinalizations.runId} = ${source.id} and ${nativeRunFinalizations.phase} = 'observed'
            and ${nativeRunFinalizations.leaseOwner} is not null and ${nativeRunFinalizations.runnerRetirement} is null`)
          .returning({ generation: nativeRunFinalizations.controllerGeneration });
        generation = moved?.generation;
      }
      return true;
    };
    await t.say(WORDS, { refreshTools: true });
    const runs = await t.drain();
    expect(runs).toHaveLength(2);
    const [row] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runs[1]!.id));
    expect(generation).toBeDefined();
    expect(row).toMatchObject({ leaseOwner: owner, controllerGeneration: generation, runnerRetirement: null });
    expect(refusals).toBe(1);
    expect(await t.opens()).toEqual(opened);
    expect(await t.turns()).toEqual(turns);
    expect(await t.heard(WORDS)).toBe(0);
  }, 120_000);
});
