// Fork: deleted content is gone from whatever keeps the whole conversation, also when another server holds the conversation. Needs room for two servers.
// Real queue, worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the sandbox's provider, the object store and the
// model are stand-ins.
import { afterEach, beforeEach, expect } from "vitest";
import { deletedConversation } from "../../__tests__/helpers/deleted-conversation.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";

const WORDS = "PELICAN-7", nothing = { files: [], saves: [], journals: [] };

describeEmbeddedPostgres("deleting content of a conversation that another server holds", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture, { workspaceSnapshots: true }); // This store can list an object's versions and delete each.
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, deletion: Awaited<ReturnType<typeof deletedConversation>>;
  let stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    deletion = await deletedConversation(t);
    // Servers that overlap hear each other as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => { await stopSignals?.(); await t?.close(); });

  boxIt("waits for a turn on another server, and clears what that server saves of it afterwards", async () => {
    const other = await t.otherServer();
    await t.say(`Read the ${WORDS} notes.`, {}, other.wakeup);
    const [first] = await t.runs();
    expect(first, first!.error ?? "the turn").toMatchObject({ status: "succeeded" });
    await expect.poll(async () => (await deletion.left(WORDS, [first!.id])).saves, { timeout: 15_000 }).toContain(`current ${first!.id}`);
    await deletion.read(first!.id);
    await t.waitForInput();
    const working = t.say("Write it down.", {}, other.wakeup);
    await expect.poll(() => t.heard("Write it down."), { timeout: 60_000 }).toBe(1);
    expect(await deletion.press(), "this server has no session open, the other one has").toMatchObject({ status: "pending", lastError: "conversation_in_use" });
    await t.releaseAnswer();
    await working;
    const second = (await t.runs()).at(-1)!;
    expect(second).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });

    // The other server keeps its session open between two turns, and will need the conversation to close it.
    const whole = await deletion.left(WORDS, [first!.id, second.id]);
    expect(whole.saves.length, "the other server has saved it").toBeGreaterThan(0);
    expect(await deletion.pass()).toMatchObject({ status: "pending", lastError: "agent_computer_in_use" });
    expect(await deletion.left(WORDS, [first!.id, second.id]), "nothing is cleared under it").toEqual(whole);

    // The next message comes here, and the old session is closed for it. It is heard, in a new conversation in the same computer.
    const next = await deletion.expectNewConversation(second);
    expect(t.boxes.size).toBe(1);
    expect(await deletion.pass(), "now that one is at work there").toMatchObject({ status: "pending", lastError: "agent_computer_in_use" });
    await deletion.closeSession();
    await expect.poll(async () => (await deletion.pass()).status, { timeout: 60_000 }).toBe("completed");
    expect(await deletion.queued()).toEqual([]);
    expect(await deletion.left(WORDS, [first!.id, second.id])).toEqual(nothing);
    expect(deletion.onComputers(`Read the ${WORDS} notes.`).length, "the new conversation may quote the person's own words").toBeLessThanOrEqual(1);
    expect((await deletion.expectSameConversation(next)).status).toBe("succeeded");
  }, 280_000);
});
