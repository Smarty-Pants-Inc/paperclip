// Fork: the model's provider refuses a turn. The run fails, and its server closes the warm conversation right away. The person's next
// message arrives at another server, which must not wait for a server that has nothing left to give.
// Real queue, worker, PostgreSQL, executor and Runner; two server processes. The sandbox provider and the model are stand-ins.
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";

const REFUSED = "Say it the forbidden way.", WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a warm conversation whose last turn the model's provider refused", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // Servers that overlap hear each other, as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => {
    await stopSignals?.();
    stopSignals = undefined;
    await t?.close();
  });

  async function seen() {
    const rows = await t.db.select({ runId: nativeRunFinalizations.runId, phase: nativeRunFinalizations.phase, code: nativeRunFinalizations.failureCode,
      detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId));
    const closes = await t.db.select({ runId: heartbeatRunEvents.runId, type: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, t.companyId), sql`${heartbeatRunEvents.eventType} like 'native.%close%'`));
    return JSON.stringify({ runs: (await t.runs()).map(run => `${run.id.slice(0, 6)} ${run.status} ${run.errorCode ?? "-"} ${run.resultJson?.finalizationReasonCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error ?? ""}`),
      rows, closes, opens: await t.opens(), turns: (await t.turns()).map(turn => turn.before), alive: [...t.boxes.values()].map(box => box.runners()) }, null, 1);
  }

  /** The server does its own work until the words were heard; the waits it has written down itself are over. */
  async function answered(seconds: number) {
    const since = Date.now();
    while (Date.now() < since + seconds * 1_000 && await t.heard(WORDS) === 0) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    const state = await seen();
    process.stdout.write(`SEEN after ${Date.now() - since} ms ${state}\n`);
    expect(await t.heard(WORDS), state).toBe(1);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded" });
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    expect(box().runners(), "one Runner in the sandbox").toBeLessThanOrEqual(1);
  }
  const box = () => [...t.boxes.values()].at(-1)!;
  async function firstTurn(other: Awaited<ReturnType<typeof t.otherServer>>) {
    await t.say("Check March.", {}, other.wakeup);
    expect((await t.runs()).at(-1)!.status).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
  }

  boxIt.each([["at once", true], ["after work", true], ["at once", false], ["after work", false]] as const)(
    "is there for the next message on another server (refused %s, a turn before it: %s)", async (when, earlier) => {
    const other = await t.otherServer();
    if (earlier) await firstTurn(other);
    await t.refuseNextTurn(when);
    await t.say(REFUSED, {}, other.wakeup);
    process.stdout.write(`REFUSED ${await seen()}\n`);
    expect((await t.runs())[earlier ? 1 : 0]!.status).toBe("failed");
    await t.say(WORDS);
    await answered(90);
  }, 300_000);

  // The save at the end of the refused turn is refused, and so are the quick tries after it. Then the sandbox's provider is well again.
  // The run on the other server asks for the session under the name of the turn before; the server that holds it tries once more.
  boxIt("is closed once more when the save at its end was refused and another server asks for it", async () => {
    const other = await t.otherServer();
    await firstTurn(other);
    await t.refuseNextTurn("at once");
    const refusedAt: number[] = [];
    let well = false;
    t.provider.refuse = ({ direction, from }) => {
      if (direction !== "out" || well || !from.includes("/paperclip-runner/sessions/")) return false;
      refusedAt.push(Date.now());
      return true;
    };
    await t.say(REFUSED, {}, other.wakeup);
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 60_000 }).toBe("failed");
    // The quick tries come five seconds apart; the next one after them is a minute away.
    await expect.poll(() => refusedAt.length > 0 && Date.now() - refusedAt.at(-1)! > 12_000, { timeout: 120_000, interval: 200 }).toBe(true);
    process.stdout.write(`REFUSED SAVES ${refusedAt.map(at => at - refusedAt[0]!).join(" ")} ${await seen()}\n`);
    well = true;
    await t.say(WORDS);
    await answered(30);
  }, 300_000);

  // As above, but the server that holds the session never gets to its quick tries: another server, which holds nothing, gives the
  // sandbox of the ended run back first. Then nothing in this deployment closes the session, until somebody asks for it.
  boxIt("is closed once more when another server has given its sandbox back first", async () => {
    const other = await t.otherServer();
    await firstTurn(other);
    await t.refuseNextTurn("at once");
    let released: unknown;
    t.provider.refuse = async ({ direction, from }) => {
      if (direction !== "out" || released || !from.includes("/paperclip-runner/sessions/")) return false;
      released = [];
      released = (await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
        .releaseRunLeases((await t.runs())[1]!.id, "failed", (id, error) => process.stdout.write(`RELEASE ${id} ${String(error)}\n`), "stop_and_retain"))
        .map(({ lease }) => lease.status);
      process.stdout.write(`RELEASED ${JSON.stringify(released)}\n`);
      return true;
    };
    const said = Date.now();
    await t.say(REFUSED, {}, other.wakeup);
    // The server goes on by itself, as in a deployment; none of its own waits is skipped.
    await serverWorksUntil(t, async () => (await t.runs())[1]!.status !== "running", 240_000, 0);
    process.stdout.write(`\nMEASURED the refused turn is ${(await t.runs())[1]!.status} after ${Math.round((Date.now() - said) / 1_000)} s\n`);
    process.stdout.write(`BEFORE ${await seen()}\n`);
    const asked = Date.now();
    await t.say(WORDS);
    await serverWorksUntil(t, async () => await t.heard(WORDS) > 0, 240_000, 0);
    process.stdout.write(`\nMEASURED the next message is heard ${await t.heard(WORDS)} times after ${Math.round((Date.now() - asked) / 1_000)} s; opens ${(await t.opens()).filter(open => open.event === "start").length} ${await seen()}\n`);
    expect(await t.heard(WORDS)).toBe(1);
  }, 600_000);
});
