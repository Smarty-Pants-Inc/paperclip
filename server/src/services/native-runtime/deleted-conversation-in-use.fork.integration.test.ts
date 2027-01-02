// Fork: a deletion takes the ended conversation and nobody else's, clears nothing that somebody still needs, and says "completed" only when it's so.
// Real queue, worker, PostgreSQL, executor and Runner. Only the sandbox's provider and the model are stand-ins.
import { cp, mkdir, readdir, writeFile, chmod } from "node:fs/promises";
import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, heartbeatRuns } from "@paperclipai/db";
import { deletedConversation } from "../../__tests__/helpers/deleted-conversation.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";

const WORDS = "PELICAN-7", nothing = { files: [], saves: [], journals: [] };

describeEmbeddedPostgres("deleting content while others work on the same task", () => {
  const fixture = nativeRestartFixture();
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, deletion: Awaited<ReturnType<typeof deletedConversation>>;
  beforeEach(async () => { if (boxSupported) { t = await refusingSandboxTask(fixture); deletion = await deletedConversation(t); } });
  afterEach(async () => { await t?.close(); });

  /** The agent read something and answered. */
  async function read() {
    await t.say(`Read the ${WORDS} notes.`);
    const first = (await t.drain()).at(-1)!;
    expect(first, first.error ?? "the turn").toMatchObject({ status: "succeeded" });
    await deletion.read(first.id);
    return first;
  }

  boxIt("leaves another agent's conversation on the same task as it is", async () => {
    const first = await read();
    await deletion.closeSession();
    const colleague = await deletion.colleague(), other = await colleague("Count the chairs.");
    await deletion.closeSession();
    const before = await deletion.left("Count the chairs.", [other.id]), theirs = deletion.onComputers("Count the chairs.");
    expect(before.files.length, "the other agent has a conversation of its own").toBeGreaterThan(0);

    expect(await deletion.press()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
    expect(deletion.onComputers(WORDS)).toEqual(theirs);
    expect(await deletion.left("Count the chairs.", [other.id])).toEqual(before);
    const turns = (await t.turns()).length, again = await colleague("And the tables.");
    expect(again.nativeSessionId, "it goes on").toBe(other.nativeSessionId);
    expect((await t.turns())[turns], "and still knows its turn before").toMatchObject({ before: 1 });
  }, 240_000);

  boxIt("waits for a start that read the conversation before the deletion and isn't bound to it yet", async () => {
    const first = await read();
    await deletion.closeSession();
    let onItsWay = () => {}, goOn = () => {};
    const held = new Promise<void>(resolve => { onItsWay = resolve; }), released = new Promise<void>(resolve => { goOn = resolve; });
    t.provider.before = async method => { if (method === "environmentResumeLease") { t.provider.before = undefined; onItsWay(); await released; } };
    await t.say("Write it down.");
    const working = t.drain();
    await held;
    expect((await t.runs()).at(-1), "HQ has chosen no conversation for it that anybody could see").toMatchObject({ status: "running", nativeSessionId: null });
    expect(await deletion.press()).toMatchObject({ status: "pending", lastError: "conversation_in_use" });
    expect((await deletion.left(WORDS, [first.id])).files.length, "nothing is cleared under it").toBeGreaterThan(0);
    goOn();
    const second = (await working).at(-1)!;
    expect(second, second.error ?? "the message").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.heard("Write it down.")).toBe(1);

    await deletion.expectNewConversation(second);
    await deletion.closeSession();
    expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [first.id, second.id])).toEqual(nothing);
  }, 240_000);

  boxIt("also takes a save that is stored while the deletion is at work", async () => {
    const first = await read();
    await deletion.closeSession();
    const scopeDigest = (await deletion.left(WORDS, [first.id])).files[0]!.split("/")[0]!, backupRoot = join(t.controller, scopeDigest, "failover-backups"), late = join(t.controller, "late");
    await cp(join(backupRoot, "current"), late, { recursive: true });
    let stored = false;
    t.provider.before = async method => {
      if (method !== "environmentExecute") return;
      t.provider.before = undefined;
      expect(existsSync(backupRoot), "the server's folder is gone already").toBe(false);
      await mkdir(backupRoot, { recursive: true });
      await publishNativeHarnessBackup({ db: t.db, companyId: t.companyId, scopeDigest, backupRoot, pendingRoot: late });
      stored = existsSync(join(backupRoot, "current"));
    };
    expect(await deletion.press(), "it isn't over yet").toMatchObject({ status: "pending", lastError: "conversation_saved_meanwhile" });
    expect(stored).toBe(true);
    expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
    expect(await deletion.queued()).toEqual([]);
  }, 200_000);

  boxIt("doesn't say completed when it can't tell which folder a turn had", async () => {
    const first = await read();
    await deletion.closeSession();
    const [{ profile }] = await t.db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, first.id)) as [{ profile: Record<string, unknown> }];
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeExecutionInput,schema}', '"a later form"')` }).where(eq(heartbeatRuns.id, first.id));
    expect(await deletion.press()).toMatchObject({ status: "pending", lastError: "conversation_folder_unknown" });
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: profile }).where(eq(heartbeatRuns.id, first.id));
    expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
  }, 200_000);

  boxIt("opens the folders that the agent's skills lie in, and never follows a link out of them", async () => {
    const first = await read(), box = t.boxes.values().next().value!;
    const sessions = box.outside("/box/.paperclip-runtime/paperclip-runner/sessions"), [name] = await readdir(sessions);
    const skills = join(sessions, name!, "skills/one"), work = box.outside("/box/work");
    await mkdir(skills, { recursive: true });
    await mkdir(work, { recursive: true });
    await writeFile(join(skills, "SKILL.md"), "A skill.");
    await chmod(work, 0o500);
    await cp("/dev/null", join(skills, "empty"));
    const { symlink, stat } = await import("node:fs/promises");
    await symlink("/box/work", join(skills, "work"));
    await chmod(skills, 0o500); await chmod(dirname(skills), 0o500);
    t.provider.ordinaryUser = true;
    await deletion.closeSession();
    expect(await deletion.press()).toMatchObject({ status: "completed", lastError: null });
    expect(await readdir(sessions)).toEqual([]);
    expect((await stat(work)).mode & 0o777, "the work folder is as it was").toBe(0o500);
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
  }, 200_000);

  boxIt("stays open, with everything still there, when the agent worked on a computer that can't be cleared", async () => {
    const first = await read();
    await deletion.closeSession();
    const mark = (plugin: boolean) => t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{sandboxProviderPlugin}', ${JSON.stringify(plugin)}::jsonb)` })
      .where(eq(environmentLeases.companyId, t.companyId));
    await mark(false); // As the lease of a computer over SSH, which no provider's add-on holds.
    expect(await deletion.press()).toMatchObject({ status: "pending", lastError: "agent_computer_cannot_be_cleared" });
    expect((await deletion.left(WORDS, [first.id])).files.length).toBeGreaterThan(0);
    await mark(true);
    expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
  }, 200_000);

  boxIt("is over when the provider no longer has the computer", async () => {
    const first = await read();
    await deletion.closeSession();
    for (const [id, box] of t.boxes) { await box.stop(); t.boxes.delete(id); }
    expect(await deletion.press()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
  }, 200_000);
});
