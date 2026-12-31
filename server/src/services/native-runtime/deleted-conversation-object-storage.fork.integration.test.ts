// Fork: deleted content is gone from whatever keeps the whole conversation. The saves lie in object storage and in a folder of this server.
// Real queue, worker, PostgreSQL, executor and Runner. Only the sandbox's provider, the object store and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { deletedConversation } from "../../__tests__/helpers/deleted-conversation.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { getStorageService } from "../../storage/index.js";

const WORDS = "PELICAN-7", nothing = { files: [], saves: [], journals: [] };

describeEmbeddedPostgres("deleting content that a whole conversation holds, with object storage", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture, { workspaceSnapshots: true }); // This store can list an object's versions and delete each.
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, deletion: Awaited<ReturnType<typeof deletedConversation>>;
  beforeEach(async () => { if (boxSupported) { t = await refusingSandboxTask(fixture); deletion = await deletedConversation(t); } });
  afterEach(async () => { await t?.close(); });

  async function savedTurn(words: string) {
    await t.say(words);
    const last = (await t.drain()).at(-1)!;
    expect(last, last.error ?? "the turn").toMatchObject({ status: "succeeded" });
    await expect.poll(async () => (await deletion.left(words, [last.id])).saves, { timeout: 15_000 }).toContain(`current ${last.id}`);
    return last;
  }
  const saves = () => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
  const stored = async (keys: string[]) => (await Promise.all(keys.map(key => getStorageService().headObject(t.companyId, key)))).filter(head => head.exists).length;

  boxIt("clears each save from the deleted turn on, in both places, and keeps the earlier ones", async () => {
    const first = await savedTurn("Say hello."), [early] = await saves();
    const second = await savedTurn(`Read the ${WORDS} notes.`), third = await savedTurn("Write it down.");
    await deletion.closeSession();
    const late = (await saves()).filter(save => save.id !== early!.id).map(save => String(save.reference.objectKey));
    expect(late.length).toBeGreaterThanOrEqual(2);
    expect(await stored(late)).toBe(late.length);

    await deletion.read(second.id);
    // Another server is at work on the newest turn: this one only sees that in the database.
    const atWork = (status: string, finishedAt: Date | null) => t.db.update(heartbeatRuns).set({ status, finishedAt }).where(eq(heartbeatRuns.id, third.id));
    await atWork("running", null);
    expect(await deletion.press()).toMatchObject({ status: "pending", lastError: "conversation_in_use" });
    expect(await stored(late), "nothing is taken from under it").toBe(late.length);
    await atWork("succeeded", third.finishedAt);
    expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [second.id, third.id])).toEqual(nothing);
    expect(await stored(late), "in object storage").toBe(0);
    expect((await saves()).map(save => save.runId), "the turn before had read nothing").toEqual([first.id]);
    expect(await stored([String(early!.reference.objectKey)])).toBe(1);

    const next = await deletion.expectNewConversation(third);
    await deletion.closeSession();
    expect((await deletion.left("Go on, please.", [next.id])).saves).toContain(`current ${next.id}`);
  }, 240_000);

  boxIt("keeps the deletion open while object storage refuses, and drops a save that comes after it", async () => {
    const first = await savedTurn(`Read the ${WORDS} notes.`);
    await deletion.read(first.id);
    await deletion.closeSession();
    const refused = vi.spyOn(getStorageService(), "deleteObject").mockRejectedValue(new Error("object storage unavailable"));
    expect(await deletion.press()).toMatchObject({ status: "pending", lastError: "object storage unavailable" });
    refused.mockRestore();
    const [save] = await saves();
    expect(await deletion.pass()).toMatchObject({ status: "completed" });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);

    // A save of the same conversation that arrives now: its server had been slow.
    const { publishNativeHarnessBackup } = await import("./native-harness-backup-publication.js");
    const { mkdir, writeFile } = await import("node:fs/promises"), { join } = await import("node:path");
    const backupRoot = join(t.controller, save!.scopeDigest, "failover-backups"), pendingRoot = join(backupRoot, ".pending-late");
    await mkdir(pendingRoot, { recursive: true });
    await writeFile(join(pendingRoot, "manifest.json"), JSON.stringify({ normalizedSessionId: first.nativeSessionId }));
    await writeFile(join(pendingRoot, "session.jsonl"), WORDS);
    await publishNativeHarnessBackup({ db: t.db, companyId: t.companyId, scopeDigest: save!.scopeDigest, backupRoot, pendingRoot });
    expect(await deletion.queued()).toMatchObject([{ kind: "conversation", objectKey: first.id }]);
    await deletion.pass();
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
    expect(await deletion.queued()).toEqual([]);
    await deletion.expectNewConversation(first);
  }, 240_000);
});
