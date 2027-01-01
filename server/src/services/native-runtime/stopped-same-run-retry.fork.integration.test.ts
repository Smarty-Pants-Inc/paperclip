// Fork: a task's first start broke before its Runner, and the server tries the same run again by itself. A person presses Stop while that
// try is still being prepared, and writes again. Such a try holds the run for 20 minutes. The Stop has to end that hold at once: nobody else
// gives it back, and the sandbox and the person's next message would wait for it.
// Real queue, routes, workers, executor, Runner and store. Only the sandbox provider and the model are stand-ins.
import { and, asc, eq, inArray } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { environmentLeases, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("a person's Stop while the server tries the same run again", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  afterEach(async () => {
    // What a failed case left open must not go on.
    if (t) {
      await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
      await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId),
        inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"])));
    }
    await t?.close();
    t = undefined;
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt("ends that try's hold on the run, and the next message is answered", async () => {
    const { db, companyId, issueId } = t = await sandboxConversation(fixture);
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    const hold = async (runId: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0];
    const server = await t.startController();
    await server.work();
    const address = await server.serve();
    let passing: Promise<unknown> | null = null;
    /** The server's own passes go on until this is so. */
    const until = async (what: string, so: () => Promise<boolean>, seconds: number, every = 250) => {
      const end = Date.now() + seconds * 1000;
      while (!await so()) {
        if (Date.now() > end) throw new Error(`${what}: not in ${seconds} s. ${JSON.stringify((await runs()).map(run => [run.status, run.errorCode]))}`);
        passing ??= server.pass().catch(() => undefined).finally(() => { passing = null; });
        await new Promise(done => setTimeout(done, every));
      }
    };
    const post = async (path: string, body: unknown) => (await fetch(`${address}/api${path}`, { method: "POST",
      headers: { "content-type": "application/json" }, body: JSON.stringify(body) })).status;

    // The sandbox takes too long to read the provider's files, once.
    t.coolPack(600_000);
    expect(await post(`/issues/${issueId}/comments`, { body: "Check April." })).toBe(201);
    await until("the first start breaks", async () => { const [run] = await runs(); return run !== undefined && (await hold(run.id))?.phase === "retryable_failure"; }, 90, 20);
    t.coolPack(0);
    const [{ id: tried }] = await runs() as [typeof heartbeatRuns.$inferSelect];
    await until("the server tries the same run again", async () => (await hold(tried))?.leaseOwner?.includes(":resume:") === true, 90, 5);
    expect(await post(`/heartbeat-runs/${tried}/cancel`, {})).toBe(200);
    await until("the stopped try has ended", async () => typeof (await runs())[0]!.resultJson?.startupPreparationSettledAt === "string", 30);
    expect((await runs()).map(run => run.status)).toEqual(["cancelled"]);
    expect(await t.opens(), "the Stop came before the provider").toEqual([]);
    expect(await hold(tried)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null });

    expect(await post(`/issues/${issueId}/comments`, { body: "Check May." })).toBe(201);
    await until("the message is answered", async () => (await runs()).at(-1)!.status === "succeeded", 90);
    expect((await runs()).map(run => run.status), "one run answers").toEqual(["cancelled", "succeeded"]);
    const heard = await t.heard();
    expect(heard).toHaveLength(1);
    expect(heard[0]!.text).toContain("Check May.");
    await until("the stopped try's sandbox is let go", async () => (await db.select().from(environmentLeases)
      .where(eq(environmentLeases.heartbeatRunId, tried))).every(lease => lease.status !== "active"), 60);
  }, 400_000);
});
