// Fork: a session that had to open a new conversation saves that one, though the stored copy of the old one came back.
import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { sessionReplacedConversation } from "./session-replaced-conversation.fork.js";

describeEmbeddedPostgres("the stored copy after a conversation was replaced", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  const succeeded = { status: "succeeded", errorCode: null }, saved = { closed: 1, busy: 0, failed: 0 };
  const copies = () => t.db.select().from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, t.companyId), eq(nativeHarnessBackups.issueId, t.issueId)));
  const currentCopies = async () => (await copies()).filter(copy => copy.status === "current");
  /** The conversation that a new box would get from the store. */
  async function storedConversation() {
    const [copy] = await currentCopies();
    const backupRoot = join(fixture.current.runtimeRoot, `stored-${randomUUID()}`);
    await restoreDurableNativeHarnessBackup({ db: t.db, storage: durableNativeHarnessStorage()!, companyId: t.companyId,
      scopeDigest: copy!.scopeDigest, backupRoot });
    return JSON.parse(await readFile(join(backupRoot, "current", "manifest.json"), "utf8")).providerSessionIdentity.providerSessionId as string;
  }
  /** One saved conversation. Then the provider refuses to resume it, and the session opens a second one. */
  async function replaced() {
    t = await sandboxConversation(fixture);
    const controller = await t.startController();
    expect(await controller.wake()).toMatchObject(succeeded);
    expect(await controller.pause()).toMatchObject(saved);
    await t.refuseNextResume();
    expect(await controller.say("Check April too.")).toMatchObject({ status: "failed", errorCode: "native_session_interrupted" });
    expect(await controller.retry()).toMatchObject(succeeded);
    const opens = await t.opens(), first = opens[0]!.thread, second = opens[2]!.thread;
    expect(opens).toEqual([{ event: "start", thread: first }, { event: "resume", thread: first }, { event: "start", thread: second }]);
    const [copy] = await currentCopies();
    expect(await storedConversation()).toBe(first);
    return { controller, first, second, copy: copy! };
  }

  boxIt.each(["the same controller", "another controller"])("saves the new conversation, and the next message goes on in it: %s", async which => {
    const { controller, first, second, copy } = await replaced();
    // The first process ends without a save. The second one has nothing of its data folder.
    if (which === "another controller") await controller.kill();
    const next = which === "another controller" ? await t.startController() : controller;
    const last = await next.say("Check May.");
    expect(last).toMatchObject(succeeded);
    expect(await next.pause()).toMatchObject(saved);
    expect((await currentCopies()).map(({ runId }) => runId)).toEqual([last.id]);
    expect(await storedConversation()).toBe(second);
    // As after every save, the copy before it is superseded. Its row and its bytes stay.
    expect((await copies()).find(({ id }) => id === copy.id)).toMatchObject({ status: "superseded", reference: copy.reference });
    const { stream } = await durableNativeHarnessStorage()!.getObject(t.companyId, copy.reference.objectKey as string);
    const hash = createHash("sha256");
    for await (const bytes of stream) hash.update(bytes as Buffer);
    expect(hash.digest("hex")).toBe(copy.reference.sha256);

    expect(await next.say("Check June.")).toMatchObject(succeeded);
    expect((await t.opens()).at(-1)).toEqual({ event: "resume", thread: second });
    expect(await t.turns()).toEqual([{ thread: first, before: 0 }, ...[0, 1, 2].map(before => ({ thread: second, before }))]);
  }, 240_000);

  boxIt("goes on in it when the pause could not save it and the server process ended", async () => {
    const { controller, first, second, copy } = await replaced();
    expect(await controller.say("Check May.")).toMatchObject(succeeded);
    t.loseNextSave();
    expect(await controller.pause()).toMatchObject({ closed: 0, failed: 1 });
    await controller.kill();
    expect(await currentCopies()).toEqual([copy]);
    // Only the box has the new conversation now. The next process gets the old copy, and resumes the box in place.
    const next = await t.startController();
    const last = await next.say("Check June.");
    expect(last).toMatchObject(succeeded);
    expect((await t.opens()).at(-1)).toEqual({ event: "resume", thread: second });
    expect(await t.turns()).toEqual([{ thread: first, before: 0 }, ...[0, 1, 2].map(before => ({ thread: second, before }))]);
    expect(await next.pause()).toMatchObject(saved);
    expect((await currentCopies()).map(({ runId }) => runId)).toEqual([last.id]);
    expect(await storedConversation()).toBe(second);
  }, 240_000);

  boxIt("refuses a conversation that the session did not start, or has replaced since", async () => {
    const { controller, first, second, copy } = await replaced();
    const [run] = await t.db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.nativeIssueId, t.issueId))).limit(1);
    const session = { companyId: t.companyId, agentId: run!.agentId, nativeSessionId: run!.nativeSessionId! };
    const identity = (id: string, backend: string | null = id) => ({ providerSessionId: id, providerBackendSessionId: backend, providerSessionIdentity: null });
    const old = { completedAt: copy.createdAt.toISOString(), providerKind: "pi_rpc", providerSessionIdentity: identity(first) };
    const asked = (live = identity(second), saved = old, of = session) => sessionReplacedConversation(t.db, of, saved, live);
    expect(await asked()).toBe(true);
    expect(await asked(identity(second, "account"), { ...old, providerSessionIdentity: identity(first, "account") })).toBe(true);
    for (const refused of [asked(identity(first)), asked(identity("talk-elsewhere")), asked(identity(second, "account")), asked(identity(second, null)),
      asked(identity(second), { ...old, completedAt: new Date().toISOString() }), asked(identity(second), { ...old, providerKind: "codex" }),
      asked(identity(second), old, { ...session, nativeSessionId: randomUUID() })]) expect(await refused).toBe(false);

    expect(await controller.say("Check May.")).toMatchObject(succeeded);
    // A later run of this session, written here from the start. A note without a Runner's source proves nothing.
    const later = randomUUID(), runnerInstanceId = run!.runnerInstanceId!;
    await t.db.insert(heartbeatRuns).values({ ...session, id: later, nativeIssueId: t.issueId, runtimeMode: "native", status: "succeeded",
      invocationSource: "automation", finishedAt: new Date() });
    const started = { companyId: t.companyId, agentId: session.agentId, runId: later, stream: "system", eventType: "session.started" };
    const names = (conversation: string) => ({ prpEvent: { payload: { driverSessionId: conversation } } });
    await t.db.insert(heartbeatRunEvents).values({ ...started, seq: 1, payload: names("talk-elsewhere") });
    expect([await asked(identity("talk-elsewhere")), await asked()]).toEqual([false, true]);
    // Its Runner has started a third conversation since. The box here still holds the second.
    await t.db.insert(heartbeatRunEvents).values({ ...started, seq: 2, payload: names(randomUUID()), sourceInstanceId: runnerInstanceId,
      sourceEventId: `${runnerInstanceId}:${later}:1`, sourceSeq: 1 });
    expect(await asked()).toBe(false);
    expect(await controller.pause()).toMatchObject({ closed: 0, failed: 1,
      failures: [{ reason: "close failed: runner_harness_state_mismatch: provider_identity_changed" }] });
    expect(await currentCopies()).toEqual([copy]);
    expect(await storedConversation()).toBe(first);
  }, 240_000);
});
