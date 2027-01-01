// An agent can change its own files after its turn's last save. If the sandbox then stops by itself, the session never closes in order,
// and nobody collects that change: the disk that comes back can be an older one, and its text must not replace a newer one.
// The conversation goes on all the same, the change stays in the sandbox, and the run says so.
import { appendFile, chmod, cp, mkdir, readdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname, join, relative } from "node:path";
import { expect, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";

const question = "Can you check April too?";
const original = "Check the ledger.\n";
const later = "Check each invoice twice.\n";
const entry = "AGENTS.md";

describeEmbeddedPostgres("agent files when a stopped sandbox cannot close its warm conversation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
  async function agentHome(task: Task) {
    const disk = [...task.boxes.values()][0]!.outside("/box");
    const files = (await readdir(disk, { recursive: true }))
      .filter(path => path.includes(`/agent-files/${task.agentId}/`) && path.endsWith("/" + entry));
    expect(files).toHaveLength(1);
    return dirname(join(disk, files[0]!));
  }

  boxIt.each([
    ["the other server", "a late edit"],
    ["the original server", "a late edit"],
    ["the other server", "an older disk"],
  ] as const)("continues on %s after %s", async (next, scenario) => {
    const task = await refusingSandboxTask(fixture, { ownProcesses: true, agentFiles: true });
    const work = createDeliveryWorkCoordinator({ owner: task.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(task.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    try {
      const peer = await task.otherServer({ sharesWork: "later" });
      const peerFiles = join(dirname(task.controller), "server0", "home", relative(process.env.PAPERCLIP_HOME!, task.agentFiles));
      // Keep the entry unchanged during the rollback setup: editing the loaded
      // instructions mid-turn can independently invalidate conversation reuse.
      const rollback = scenario === "an older disk";
      const file = rollback ? "rules.md" : entry;
      const here = join(task.agentFiles, file);
      await chmod(join(task.agentFiles, entry), 0o600);
      if (rollback) await writeFile(here, original, { mode: 0o600 });
      vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
      Object.assign(task.provider, { reopenRecordedFolder: true, uploadsReplaceReadOnly: true, bootsAnew: true });
      const elsewhere = next === "the other server";
      const old = join(dirname(task.controller), "older-disk");
      if (rollback) await task.hold("answer");
      const waking = task.wake();
      if (rollback) {
        await expect.poll(async () => (await task.turns()).length, { timeout: 60_000 }).toBe(1);
        const home = await agentHome(task);
        await cp(home, old, { recursive: true, preserveTimestamps: true });
        await writeFile(join(home, file), later);
        await task.release("answer");
      }
      const [first] = await waking;
      expect(first!.status, first!.error ?? "first answer").toBe("succeeded");
      expect(await readFile(here, "utf8")).toBe(rollback ? later : original);
      const home = await agentHome(task);
      const remote = join(home, file);
      if (!rollback) {
        await appendFile(remote, later);
        await mkdir(join(home, "inbox"));
        await chmod(remote, 0o640);
      }
      await signals.ready();
      const providerLeaseId = [...task.boxes.keys()][0]!;
      task.provider.inspect = () => task.running.size ? "active" : "stopped";
      await task.pluginWorkerManager.call("", "environmentStopLease", {
        driverKey: "boat", companyId: task.companyId, environmentId: task.environmentId, config: {}, providerLeaseId,
      });
      const messages = async () => (await task.heartbeat.listEvents(first!.id, 0, 1000)).map(event => event.message ?? "");
      await expect.poll(async () => (await messages()).some(m => m.includes("state=closed")), { timeout: 120_000 }).toBe(true);
      if (rollback) {
        await rename(home, join(dirname(old), "newer-disk"));
        await rename(old, home);
        expect(await readFile(remote, "utf8")).toBe(original);
      }
      await cp(task.agentFiles, peerFiles, { recursive: true });
      if (elsewhere) await peer.beginSharing();
      const sent = Date.now();
      const delivery = task.say(question, {}, elsewhere ? peer.wakeup : task.heartbeat.wakeup);
      if (!elsewhere) { await delivery; await task.heartbeat.resumeQueuedRuns(); }
      await expect.poll(() => task.heard(question), { timeout: 150_000, interval: 200 }).toBe(1);
      console.info(`Heard on ${next} after ${scenario}`, Date.now() - sent, "ms");
      await delivery;
      await expect.poll(async () => (await task.runs()).map(run => run.status), { timeout: 60_000 })
        .toEqual(["succeeded", "succeeded"]);
      expect((await task.turns()).map(turn => turn.before)).toEqual([0, 1]);
      const saved = await readFile(here, "utf8");
      const there = await readFile(join(peerFiles, file), "utf8");
      const kept = await readFile(remote, "utf8").catch(() => null);
      const warned = (await messages()).some(message => message.includes("They are still in the sandbox."));
      expect({ saved, there, kept, warned }).toEqual(rollback ? { saved: later, there: later, kept: original, warned: true }
        : elsewhere ? { saved: original, there: original, kept: original + later, warned: true }
          // The next run here takes the same folder over, with the change in it.
          : { saved: original + later, there: original, kept: original + later, warned: false });
      if (elsewhere) await peer.sweep();
      else await task.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    } finally {
      await signals.stop();
      await work.stop();
      await task.close();
    }
  }, 300_000);
});
