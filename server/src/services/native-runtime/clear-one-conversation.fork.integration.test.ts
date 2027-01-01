// Fork: one conversation, named by the person who may say so, goes from everything that this server keeps of it, with content deletion switched off.
// Real queue, worker, PostgreSQL, object storage, executor and Runner. Only the sandbox's provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { environments, heartbeatRuns, issues } from "@paperclipai/db";
import { deletedConversation } from "../../__tests__/helpers/deleted-conversation.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { getStorageService } from "../../storage/index.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { conversationCopyKey } from "./conversation-copies.fork.js";
import { clearOneConversation } from "./whole-conversations.fork.js";

const WORDS = "PELICAN-7", nothing = { files: [], saves: [], journals: [] };

describeEmbeddedPostgres("clearing one named conversation while content deletion is off", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture, { workspaceSnapshots: true });
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, deletion: Awaited<ReturnType<typeof deletedConversation>>;
  beforeEach(async () => { if (boxSupported) { t = await refusingSandboxTask(fixture); deletion = await deletedConversation(t); } });
  afterEach(async () => { vi.stubEnv("PAPERCLIP_CONNECTION_CONTENT_DELETION", "on"); await t?.close(); });

  boxIt("takes that conversation whole, and no other one", async () => {
    vi.stubEnv("PAPERCLIP_CONNECTION_CONTENT_DELETION", "");
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"a-secret"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    const clear = (sessionId: string, companyId = t.companyId) => clearOneConversation(t.db, { storage: getStorageService,
      computers: environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }) }, { companyId, sessionId }, new AbortController().signal);
    await t.say(`Read the ${WORDS} notes.`);
    await t.drain();
    await t.say("Write it down.");
    const own = await t.drain(), ids = own.map(run => run.id), session = own[0]!.nativeSessionId!;
    expect(own.map(run => [run.status, run.nativeSessionId])).toEqual([["succeeded", session], ["succeeded", session]]);
    const whole = await deletion.left(WORDS, ids);
    expect(whole.saves.length).toBeGreaterThan(0);
    await expect(clear(session), "its session is open").rejects.toThrow("conversation_in_use");
    await deletion.closeSession({ computerRuns: true });
    await expect(clear(session), "its computer runs").rejects.toThrow("agent_computer_in_use");
    expect((await deletion.left(WORDS, ids)).saves.length, "nothing is gone yet").toBeGreaterThan(0);
    await deletion.closeSession();
    const colleague = await deletion.colleague(), other = await colleague("Count the chairs.");
    await deletion.closeSession();
    const theirs = await deletion.left("Count the chairs.", [other.id]), copy = conversationCopyKey({ companyId: t.companyId, id: ids[1]! });
    await getStorageService().putFile({ companyId: t.companyId, objectKey: copy, originalFilename: "copy", contentType: "text/plain", body: Buffer.from(WORDS), namespace: "workspace-recovery" } as never);
    expect((await getStorageService().headObject(t.companyId, copy)).exists).toBe(true);

    await expect(clear(randomUUID())).rejects.toThrow("conversation_unknown");
    await expect(clear(session, randomUUID()), "another company's").rejects.toThrow("conversation_unknown");
    await clear(session);
    expect(await deletion.left(WORDS, ids)).toEqual(nothing);
    expect((await getStorageService().headObject(t.companyId, copy)).exists).toBe(false);
    expect(deletion.onComputers("Write it down.")).toHaveLength(1); // The colleague was told the task's comments.
    expect(await deletion.left("Count the chairs.", [other.id])).toEqual(theirs);
    await clear(session); // Once more does no harm.

    expect((await colleague("And the tables.")).nativeSessionId, "theirs goes on").toBe(other.nativeSessionId);
    await deletion.closeSession();
    const [first] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ids[0]!));
    expect(first, "the run's record stays").toMatchObject({ status: "succeeded", nativeSessionId: session });
    await t.db.update(issues).set({ assigneeAgentId: t.agentId }).where(eq(issues.id, t.issueId));
    await deletion.expectNewConversation(first!);
  }, 280_000);
});
