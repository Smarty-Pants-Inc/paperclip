// Fork: deleted content is gone from whatever keeps the whole conversation. This server keeps its files itself, as the servers of other orgs do.
// Real queue, worker, PostgreSQL, executor and Runner. Only the sandbox's provider and the model are stand-ins.
import { writeFile } from "node:fs/promises";
import { createServer } from "node:https";
import { eq, sql } from "drizzle-orm";
import { getCACertificates } from "node:tls";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { environments, heartbeatRuns } from "@paperclipai/db";
import { deletedConversation } from "../../__tests__/helpers/deleted-conversation.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

const WORDS = "PELICAN-7", nothing = { files: [], saves: [], journals: [] };

describeEmbeddedPostgres("deleting content that a whole conversation holds, with this server's own disk", () => {
  const fixture = nativeRestartFixture();
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, deletion: Awaited<ReturnType<typeof deletedConversation>>;
  beforeEach(async () => { if (boxSupported) { t = await refusingSandboxTask(fixture); deletion = await deletedConversation(t); } });
  afterEach(async () => { vi.unstubAllEnvs(); await t?.close(); });

  async function turn(words: string) {
    await t.say(words);
    const last = (await t.drain()).at(-1)!;
    expect(last, last.error ?? "the turn").toMatchObject({ status: "succeeded" });
    return last;
  }

  boxIt("clears the folder and the journal once the session is closed, and says completed only then", async () => {
    const first = await turn(`Read the ${WORDS} notes.`);
    await deletion.read(first.id);
    const before = await deletion.left(WORDS, [first.id]);
    expect(before.files.length, "the conversation lies on the server").toBeGreaterThan(0);
    expect(before.journals.length, "and in the Runner's journal").toBeGreaterThan(0);

    expect(await deletion.press(), "its session is still open").toMatchObject({ status: "pending", lastError: "conversation_in_use" });
    await deletion.closeSession();
    expect((await deletion.left(WORDS, [first.id])).files.length, "saved once more").toBeGreaterThan(0);
    expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
    expect(await deletion.queued()).toEqual([]);

    const next = await deletion.expectNewConversation(first);
    await deletion.closeSession();
    expect((await deletion.left("Go on, please.", [next.id])).files.length, "the new conversation is kept").toBeGreaterThan(0);
  }, 200_000);

  boxIt("wakes the agent's computer, takes only the ended conversation from it and stops it again", async () => {
    const first = await turn(`Read the ${WORDS} notes.`);
    const work = t.boxes.values().next().value!.outside("/box/work.txt");
    await writeFile(work, `The agent's own work, with ${WORDS} in it.`);
    await deletion.read(first.id);
    expect(deletion.onComputers(WORDS)).toEqual(expect.arrayContaining([expect.stringContaining("/pi-sessions/model/session.jsonl"), "work.txt"]));

    await deletion.closeSession({ computerRuns: true });
    expect(await deletion.press(), "its computer still runs").toMatchObject({ status: "pending", lastError: "agent_computer_in_use" });
    expect((await deletion.left(WORDS, [first.id])).files.length, "whoever still holds it finds it whole").toBeGreaterThan(0);
    expect((await deletion.left(WORDS, [first.id])).journals.length).toBeGreaterThan(0);
    await deletion.closeSession();
    t.provider.resume = () => "refused";
    expect(await deletion.pass(), "it doesn't wake").toMatchObject({ status: "pending" });
    expect(await deletion.lease(), "and still counts as stopped").toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    t.provider.resume = undefined;
    const calls: string[] = [];
    t.provider.before = method => { calls.push(method); };
    expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
    t.provider.before = undefined;
    expect(calls.filter(method => /Resume|Execute|Stop|Destroy|Acquire/.test(method))).toEqual(["environmentResumeLease", "environmentExecute", "environmentStopLease"]);
    expect(deletion.onComputers(WORDS), "the work stays").toEqual(["work.txt"]);
    expect(await deletion.lease()).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    await deletion.expectNewConversation(first);
    expect(t.boxes.size, "in the same computer").toBe(1);
  }, 240_000);

  boxIt("ends the conversation of a turn that was at work meanwhile, and leaves the turns before the deleted one", async () => {
    const first = await turn("Say hello."), second = await turn(`Read the ${WORDS} notes.`);
    expect(second.nativeSessionId).toBe(first.nativeSessionId);
    await deletion.read(second.id);
    await t.waitForInput();
    await t.say("Write it down.");
    const working = t.drain();
    await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBe(3);
    await expect.poll(() => t.heard("Write it down."), { timeout: 60_000 }).toBe(1);
    expect(await deletion.press(), "a later turn of the conversation is at work").toMatchObject({ status: "pending", lastError: "conversation_in_use" });
    await t.releaseAnswer();
    const third = (await working).at(-1)!;
    expect(third).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });

    // The next message comes before the worker's next pass.
    const next = await deletion.expectNewConversation(third);
    await deletion.closeSession();
    expect(await deletion.pass()).toMatchObject({ status: "completed" });
    expect(await deletion.left(WORDS, [second.id, third.id])).toEqual(nothing);
    expect((await deletion.left("Go on, please.", [next.id])).files.length, "what began after the deletion is kept").toBeGreaterThan(0);
    const again = await turn("And again.");
    expect(again.nativeSessionId, "the new conversation goes on").toBe(next.nativeSessionId);
  }, 240_000);

  boxIt.each([["it was given the old one to read", null, false], ["a /new lies between them", "2", true]])("a later conversation: %s", async (_how, generation, kept) => {
    const first = await turn(`Read the ${WORDS} notes.`);
    await deletion.read(first.id);
    await deletion.closeSession();
    t.provider.resume = () => "refused";
    expect(await deletion.press(), "the agent's computer doesn't wake").toMatchObject({ status: "pending" });
    t.provider.resume = undefined;
    const next = await deletion.expectNewConversation(first);
    // As noteConversationSource writes it when a new conversation gets the old one's file while the deletion isn't visible yet.
    await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ paperclipConversationSource: { [next.id]: first.startedAt },
      ...(generation ? { conversationSessionGeneration: generation } : {}) })}::jsonb` }).where(eq(heartbeatRuns.id, next.id));
    if (generation) await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"conversationSessionGeneration":"1"}'::jsonb` }).where(eq(heartbeatRuns.id, first.id));
    await deletion.closeSession();
    expect(await deletion.pass()).toMatchObject({ status: "completed" });
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
    expect((await deletion.left("Go on, please.", [next.id])).files.length > 0, "the later one is still there").toBe(kept);
  }, 200_000);

  boxIt("never says completed while a history store still has the conversation", async () => {
    const first = await turn(`Read the ${WORDS} notes.`);
    await deletion.read(first.id);
    await deletion.closeSession();
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"a-secret"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    expect(await deletion.press(), "a store that this server may not delete from").toMatchObject({ status: "pending", lastError: "history_store_deletion_not_set_up" });

    let answer = 503;
    const asked: string[] = [], { tls } = t;
    const store = createServer(tls, (request, response) => {
      asked.push(`${request.method} ${request.url} ${request.headers.authorization}`);
      response.writeHead(answer).end();
    });
    await new Promise<void>(resolve => store.listen(0, "127.0.0.1", resolve));
    try {
      expect(getCACertificates("default")).toContain(tls.cert.toString("utf8"));
      vi.stubEnv("PAPERCLIP_PI_HISTORY_WRITER_URL", `https://127.0.0.1:${(store.address() as { port: number }).port}`);
      vi.stubEnv("PAPERCLIP_PI_HISTORY_DELETER_TOKEN", "deleter");
      expect(await deletion.pass()).toMatchObject({ status: "pending", lastError: "history_store_deletion_refused_503" });
      answer = 204;
      expect(await deletion.pass()).toMatchObject({ status: "completed", lastError: null });
      expect(new Set(asked)).toEqual(new Set([`DELETE /v1/run/${first.id} Bearer deleter`]));
    } finally { store.closeAllConnections(); await new Promise(resolve => store.close(resolve)); }
    expect(await deletion.left(WORDS, [first.id])).toEqual(nothing);
  }, 200_000);
});
