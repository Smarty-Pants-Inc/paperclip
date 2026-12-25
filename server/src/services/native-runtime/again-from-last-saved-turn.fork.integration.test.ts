// Fork: a conversation goes back to its last saved turn, because the newest answer is in no save and its sandbox is gone. Then one
// upload into the new sandbox is refused, and that start falls before its turn. The next start goes back to the same turn once more.
// It used to begin a new conversation. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the
// model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, like } from "drizzle-orm";
import { afterAll, afterEach, beforeEach, expect } from "vitest";
import { authUsers, companyMemberships, environmentLeases, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { nativeSessionUntouchedByRun, resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

const FELL = "Check May.", NEXT = "And June?", FORGOT = "You don't remember your last turn in this conversation";

describeEmbeddedPostgres("a start that went back to the last saved turn and fell before its own", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // A start asks a sandbox that still holds the answer, and its Runner, for that answer first. Here a short time is enough.
  const { delaysMs } = warmRetirementSaveWait, usual = { ...onlyCopyWait };
  warmRetirementSaveWait.delaysMs = [100, 100];
  Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; Object.assign(onlyCopyWait, usual); });
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
  });
  afterEach(async () => { await t?.close(); });

  const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId),
    eq(nativeHarnessBackups.status, "current")))).map(row => row.runId);
  const seen = async () => [...(await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`),
    ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.status} ${hold.outcome ?? "-"}`), JSON.stringify(await t.opens())].join("\n");

  /** One answer that is saved, and one that is not. Then the sandbox is lost, or only given up, with the second one in it. */
  async function lostTurn(sandbox: "is gone" | "is replaced") {
    await t.say("Check March.");
    const first = (await t.drain())[0]!, [box] = t.boxes.keys();
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(saves, { timeout: 15_000 }).toEqual([first.id]);
    let kept = 0;
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && ++kept > 0;
    await t.say("Check April.");
    const lost = (await t.drain()).at(-1)!;
    expect(lost, "second turn").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    await expect.poll(() => kept, { timeout: 15_000 }).toBeGreaterThan(0);
    expect(await saves(), "only the first answer is saved").toEqual([first.id]);
    if (sandbox === "is gone") {
      await t.boxes.get(box!)!.stop();
      t.boxes.delete(box!);
      t.running.delete(box!);
    } else {
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "stopped";
    }
    return { first, lost, box: box! };
  }

  /** So many starts fall, because this file is refused on its way into the new sandbox. */
  async function fall(box: string, file: string, times = 1) {
    let refused = 0;
    t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === box ? direction === "out" && to.includes("/failover-backups/")
      : direction === "in" && to.includes(file) && refused < times && ++refused > 0;
    await t.say(FELL);
    const run = (await t.drain()).at(-1)!;
    expect(refused, "refused on its way").toBeGreaterThan(0);
    expect(run.status, run.error ?? "").toBe("failed");
    expect(await t.turns(), "no turn began").toHaveLength(2);
    return run;
  }

  async function expectSameConversation(first: { nativeSessionId: string | null }, words: string[]) {
    const last = (await t.runs()).at(-1)!, saw = await seen(), turns = await t.turns(), opens = await t.opens();
    expect(last.status, saw).toBe("succeeded");
    expect.soft(last.nativeSessionId, saw).toBe(first.nativeSessionId);
    expect.soft(opens.filter(open => open.event === "start"), saw).toHaveLength(1);
    expect.soft(turns.map(turn => turn.before), "turns the model already knew").toEqual([0, 1, 1]);
    expect.soft(turns.at(-1)!.text, "it reads which one it does without").toContain(FORGOT);
    expect.soft(turns.at(-1)!.text, "the words of that turn").toContain("Check April.");
    for (const said of words) expect.soft(await t.heard(said), `${said} is heard once\n${saw}`).toBe(1);
    expect.soft(await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), like(issueComments.clientRequestId, "last-saved-turn:%"))),
      "the person is told once").toHaveLength(1);
    return last;
  }

  boxIt.each([["the saved conversation", "/sessions/", "writes"], ["the provider pack", "/provider-pack", "writes"], ["the Runner's program", "/bin/paperclip-runnerd", "writes"],
    ["the saved conversation", "/sessions/", "waits"], ["the provider pack", "/provider-pack", "waits"]] as const)(
    "goes on in the same conversation when %s was refused (%s) and the person %s", async (_what, file, who) => {
    const { first, lost, box } = await lostTurn("is gone"), fell = await fall(box, file);
    // What a new sandbox asks before it opens the save. Only a run that has decided to go on without that turn may.
    const [lease] = await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.providerLeaseId, box), eq(environmentLeases.heartbeatRunId, lost.id)));
    const stamp = readNativeHarnessBackupStamp(lease!.metadata?.nativeHarnessBackup, box)!;
    const opensFor = (currentRunId: string) => retiredSourceAuthorizesNativeBackupRestore(t.db, { companyId: t.companyId, currentRunId,
      normalizedSessionId: stamp.normalizedSessionId, manifest: stamp, manifestSha256: stamp.manifestSha256, targetProviderLeaseId: "another-sandbox" });
    expect.soft({ decided: await opensFor(fell.id), anyOther: await opensFor(randomUUID()) }).toEqual({ decided: true, anyOther: false });
    if (who === "writes") {
      await t.say(NEXT);
      await t.drain();
    }
    await serverWorksUntil(t, async () => (await t.turns()).length > 2, 150_000);
    const last = await expectSameConversation(first, who === "writes" ? [FELL, NEXT] : [FELL]);
    // From here on it is a conversation as any other.
    await expect.poll(saves, { timeout: 15_000 }).toEqual([last.id]);
    await t.say("Now July.");
    expect((await t.drain()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).at(-1)!.before).toBe(2);
  }, 280_000);

  // Nobody writes in between, and the server goes on by itself. What the Runner needs for any conversation says nothing about the save.
  boxIt("goes on in the same conversation when the provider pack was refused twice", async () => {
    const { first, box } = await lostTurn("is gone");
    await fall(box, "/provider-pack", 2);
    await serverWorksUntil(t, async () => (await t.turns()).length > 2, 150_000);
    const fallen = (await t.runs()).filter(run => run.status === "failed");
    expect(fallen, await seen()).toHaveLength(2);
    // The server can decide how the task goes on before such a start has written its own end down. That must not make it the conversation's last run.
    for (const run of fallen) expect(await nativeSessionUntouchedByRun(t.db, run), `${run.id} took the task's conversation over`).toBe(true);
    await expectSameConversation(first, [FELL]);
  }, 280_000);

  boxIt("goes on in the same conversation when the sandbox with the newest answer was only given up", async () => {
    const { first, box } = await lostTurn("is replaced");
    await fall(box, "/provider-pack");
    await t.say(NEXT);
    await t.drain();
    await serverWorksUntil(t, async () => (await t.turns()).length > 2, 150_000);
    await expectSameConversation(first, [FELL, NEXT]);
    expect(t.boxes.has(box), "the sandbox with the only copy is still there").toBe(true);
  }, 280_000);

  // The conversation can hold what was read with that person's access.
  boxIt("answers another person's message in a new conversation", async () => {
    const { box } = await lostTurn("is gone"), id = randomUUID();
    await fall(box, "/provider-pack");
    await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: id, body: NEXT }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: id,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
    await serverWorksUntil(t, async () => await t.heard(NEXT) > 0, 150_000);
    const saw = await seen(), answered = (await t.turns())[2];
    expect(answered?.text, saw).toContain(NEXT);
    expect(answered!.before, "it knows nothing of the other conversation").toBe(0);
    expect((await t.opens()).map(open => open.event), saw).toEqual(["start", "start"]);
    expect(answered!.text, "what was said in the task comes along").toContain("Check April.");
  }, 280_000);
});
