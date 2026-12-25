// Fork: a conversation is saved in the store, and this server keeps a copy of it on its disk. That copy can be broken while its
// manifest is whole. The sandbox is gone. The next message goes on in the same conversation, from the store. Real queue, worker,
// PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { readdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May, please.";

describeEmbeddedPostgres("a saved conversation whose copy on the server's disk is broken", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each(["overwritten", "missing"] as const)("goes on from the store when a file of it is %s", async how => {
    const t = await refusingSandboxTask(fixture);
    try {
      const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status);
      await t.say("Check March.");
      const first = (await t.drain()).at(-1)!;
      expect(first.status, first.error ?? "first turn").toBe("succeeded");
      await expect.poll(saves, { timeout: 60_000 }).toContain("current");
      expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
      const copies = () => readdirSync(t.controller, { recursive: true }).map(String).filter(name => name.includes("failover-backups/current/") && name.endsWith("runner-state.json"));
      const [copy] = copies().map(name => join(t.controller, name));
      if (how === "missing") rmSync(copy!); else writeFileSync(copy!, "{}");
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }

      await t.say(WORDS);
      const second = (await t.drain()).at(-1)!;
      expect(second, second.error ?? "").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      expect(await t.opens()).toMatchObject([{ event: "start" }, { event: "resume" }]);
      expect((await t.turns()).map(turn => turn.before), "the model knows the turn before").toEqual([0, 1]);
      await t.say(MORE);
      await t.drain();
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
      expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body).filter(body => body.startsWith("New session"))).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);
});
