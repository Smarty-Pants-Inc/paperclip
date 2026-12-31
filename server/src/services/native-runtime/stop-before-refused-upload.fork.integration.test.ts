// Fork: a conversation is saved and its sandbox is gone. A person stops the next start before it has opened the conversation, and the start
// after that gets no files into its new sandbox. Nothing was lost, so the conversation goes on. It used to begin anew. Real queue, worker,
// PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";

describeEmbeddedPostgres("an upload that is refused after a start that a person stopped", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
  });
  afterEach(async () => { await t?.close(); });

  const seen = async () => [...(await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`),
    ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.status} ${hold.outcome ?? "-"}`), JSON.stringify(await t.opens())].join("\n");
  const removeSandboxes = () => environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
    .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });

  boxIt.each([
    { what: "goes on in the same conversation", before: 0, stops: 1, after: 1, worked: false },
    { what: "goes on in the same conversation after two such Stops and two refused uploads", before: 0, stops: 2, after: 2, worked: false },
    { what: "goes on in the same conversation, also after a refused upload before that Stop", before: 1, stops: 1, after: 1, worked: false },
    { what: "begins a new conversation when work of the stopped start is on record", before: 0, stops: 1, after: 1, worked: true },
  ])("$what", async ({ before, stops, after, worked }) => {
    await t.say("Check March.");
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current"))))
      .map(save => save.runId), { timeout: 15_000 }).toEqual([first.id]);
    expect(await removeSandboxes()).toHaveLength(1);

    let refusals = before, arrived = () => {}, gate = Promise.resolve();
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "in" || !to.includes("/provider-pack")) return false;
      arrived();
      await gate;
      return refusals > 0 && refusals-- > 0;
    };
    const failed = async () => (await t.runs()).filter(run => run.status === "failed").length;
    if (before) {
      await t.say("Check April.");
      await t.drain();
    }
    expect(await failed(), await seen()).toBe(before);

    let stopped!: Awaited<ReturnType<typeof t.runs>>[number];
    // The person stops the next start while its files are on their way.
    for (let stop = 0; stop < stops; stop++) {
      let letGo!: () => void;
      gate = new Promise(resolve => { letGo = resolve; });
      const uploading = new Promise<void>(resolve => { arrived = resolve; });
      await t.say(`Check May ${stop}.`);
      const running = t.drain();
      await uploading;
      const start = stopped = (await t.runs()).find(run => run.status === "running")!;
      await t.heartbeat.cancelRun(start.id, "Cancelled by a user", { cancellationRequestId: randomUUID(), cancellationRequestedByUserId: t.owner,
        resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } })
        .catch(error => { if (!String(error?.message).startsWith("Stop is recorded")) throw error; });
      letGo();
      await running;
      await expect.poll(async () => { await deliverReconciledExecutions(t.db, t.heartbeat.wakeup); await t.drain(); return (await t.runs()).find(run => run.id === start.id)!.status; },
        { timeout: 90_000 }).toBe("cancelled");
      expect(await t.turns(), "no turn began").toHaveLength(1);
      await removeSandboxes();
    }
    if (worked) await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: stopped.id, agentId: stopped.agentId, seq: 100_000, eventType: "turn.started" });

    refusals = after;
    await t.say("Check June.");
    await t.drain();
    expect(await failed(), await seen()).toBeGreaterThan(before);
    // The server's own periodic work, with every wait it recorded already over.
    for (const end = Date.now() + 150_000; Date.now() < end && !await t.heard("Check June.");) {
      const later = new Date(Date.now() + 60 * 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    const last = (await t.runs()).at(-1)!, saw = await seen();
    expect(await failed(), saw).toBe(before + after);
    expect(last.status, saw).toBe("succeeded");
    expect.soft(last.nativeSessionId === first.nativeSessionId, saw).toBe(!worked);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, worked ? 0 : 1]);
    expect.soft(await t.heard("Check June."), saw).toBe(1);
  }, 280_000);
});
