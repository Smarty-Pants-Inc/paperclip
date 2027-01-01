// Fork: with PAPERCLIP_HARNESS_BACKUP_ENCODING=zstd a conversation goes on from its packed save in a new sandbox, and once the setting is
// off again from that save, too. Real queue, worker, PostgreSQL, executor, Runner and S3 client. The provider and the model are stand-ins.
import { readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const V1 = "paperclip.native-harness-object.v1", V2 = "paperclip.native-harness-object.v2";

describeEmbeddedPostgres("a conversation with a packed save", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt("goes on in a new sandbox with every turn, while the setting is on and after it is off again", async () => {
    vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", "zstd");
    const t = await refusingSandboxTask(fixture);
    try {
      const current = async () => (await t.db.select().from(nativeHarnessBackups)
        .where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current"))))[0];
      /** A turn that ends well, and the save that holds it. */
      const turn = async (words: string, schema: string) => {
        await t.say(words);
        const run = (await t.drain()).at(-1)!, seen = async () => (await t.runs()).map(row => `${row.status} ${row.errorCode ?? "-"} ${row.error ?? ""}`).join("\n");
        expect(run.status, await seen()).toBe("succeeded");
        expect(await t.heard(words)).toBe(1);
        await expect.poll(async () => (await current())?.runId, { timeout: 15_000 }).toBe(run.id);
        expect((await current())!.reference.schema).toBe(schema);
        return run;
      };
      /** Sandbox and server lose their copies: only the store has the conversation. */
      const onlyTheStoreHasIt = async () => {
        expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ failed: 0 });
        for (const session of await readdir(t.controller)) await rm(join(t.controller, session, "failover-backups"), { recursive: true, force: true });
        for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
      };
      const first = await turn("Check March.", V2);
      await onlyTheStoreHasIt();
      const second = await turn("Check April too.", V2);
      await onlyTheStoreHasIt();
      vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", "none");
      const third = await turn("And May.", V1);

      expect([second.nativeSessionId, third.nativeSessionId]).toEqual([first.nativeSessionId, first.nativeSessionId]);
      const opens = await t.opens(), { thread } = opens[0]!;
      expect(opens).toEqual([{ event: "start", thread }, { event: "resume", thread }, { event: "resume", thread }]);
      expect((await t.turns()).map(({ before }) => before), "turns the model already knew").toEqual([0, 1, 2]);
    } finally { await t.close(); }
  }, 280_000);
});
