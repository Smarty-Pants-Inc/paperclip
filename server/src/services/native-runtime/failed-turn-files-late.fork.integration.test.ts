// Fork: a turn failed after some work. Its answer was accepted and the conversation was saved, only the task's files could not be fetched in
// time, and the server saved them later. Nothing of the conversation is missing, so the person's next message is answered in it, with that turn.
// Real queue, routes, workers, executor, Runner, store and PostgreSQL. Stand-ins only for the sandbox provider and the model.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { authUsers, companyMemberships, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

const GIVEN_UP = "native_workspace_sync_out_retry_exhausted";

describeEmbeddedPostgres("a failed turn whose files were saved only later", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const several = { PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true" };
  const before = Object.fromEntries(Object.keys(several).map(name => [name, process.env[name]]));
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    if (t) await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    await t?.close();
    t = undefined;
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);

  boxIt.each(["one server process", "several"].flatMap(processes => [
    { writer: "the same person", next: "the same server", processes }, { writer: "the same person", next: "a server that was started after it", processes }, { writer: "another person", next: "the same server", processes }]))(
    "is followed by a message of $writer, $next answers, $processes", async how => {
    if (how.processes === "several") Object.assign(process.env, several); else for (const name of Object.keys(several)) delete process.env[name];
    t = await sandboxConversation(fixture);
    const { db, companyId, issueId } = t;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const saves = async () => (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, issueId))).filter(row => row.status === "current").map(row => row.runId);
    let holder = await t.startController();
    await holder.work();
    expect(await holder.wake()).toMatchObject({ status: "succeeded" });
    await holder.pause();
    await waitForCondition("the first turn to be saved", async () => (await saves()).length > 0, 30_000);

    await t.failNext();
    t.refuseDownloads(true);
    void holder.say("Check May.").catch(() => undefined);
    const until = async (what: string, ok: () => Promise<boolean>, ms: number) => {
      for (const end = Date.now() + ms; !await ok(); await new Promise(done => setTimeout(done, 500))) {
        if (Date.now() > end) throw new Error(`Timed out: ${what}: ${JSON.stringify((await runs()).map(run => [run.status, run.errorCode]))}`);
        await holder.pass().catch(() => undefined);
      }
    };
    await until("the files are given up", async () => (await runs())[1]?.errorCode === GIVEN_UP, 240_000);
    const failed = (await runs())[1]!.id;
    expect((await saves()).includes(failed), "the failed turn has a save of its own").toBe(true);
    t.refuseDownloads(false);
    await until("the server has saved the files", async () => (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.cause, GIVEN_UP))))
      .some(hold => (hold.evidence as { systemRecovery?: { state?: string } }).systemRecovery?.state === "complete"), 240_000);

    if (how.next !== "the same server") {
      await (holder as typeof holder & { kill(): Promise<void> }).kill();
      holder = await t.startController();
      await holder.work();
    }
    const api = await holder.serve();
    const same = how.writer === "the same person", who: Record<string, string> = {};
    if (!same) {
      const id = who["x-test-user"] = randomUUID(), now = new Date();
      await db.insert(authUsers).values({ id, name: "Other", email: `${id}@example.test`, emailVerified: true, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "admin" });
    }
    const said = await fetch(`${api}/api/issues/${issueId}/comments`, { method: "POST", headers: { "content-type": "application/json", ...who }, body: JSON.stringify({ body: "Check April too." }) });
    expect(said.status).toBe(201);
    const heardIt = async () => (await t!.heard()).filter(turn => turn.text!.includes("Check April too."));
    await until("the message is answered", async () => (await heardIt()).length > 0 && (await runs()).at(-1)!.status === "succeeded", 200_000);

    const opens = await t.opens(), last = (await heardIt()).at(-1)!;
    const told = (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).map(comment => comment.body);
    const seen = JSON.stringify({ opens, told, before: (await t.heard()).map(turn => turn.before), runs: (await runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`) });
    expect(await heardIt(), seen).toHaveLength(1);
    expect.soft(last.files).toEqual(["may.txt"]);
    expect.soft(last.before, seen).toBe(same ? 2 : 0);
    expect.soft(opens.at(-1)).toEqual(same ? { event: "resume", thread: opens[0]!.thread } : { event: "start", thread: expect.not.stringMatching(opens[0]!.thread) });
    expect.soft(told.filter(body => body.startsWith("New session")), JSON.stringify(told)).toHaveLength(same ? 0 : 1);
  }, 600_000);
});
