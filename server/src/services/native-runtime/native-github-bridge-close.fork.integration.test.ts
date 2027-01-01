// Fork: a session that is closed takes its GitHub bridge out of the box: the bridge's process, its folder, and the launchers
// with their access file. Real queue, worker, PostgreSQL, executor, Runner and bridge; the provider is a stand-in at its
// plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, readlinkSync } from "node:fs";
import { readdir } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { afterEach, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("the GitHub bridge of a session that is closed", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => {
    if (t) t.provider.needs = undefined;
    await t?.close();
  });

  /** A task whose first turn is over and whose session is kept, and what its GitHub bridge has in the box. */
  async function keptSession() {
    t = await refusingSandboxTask(fixture);
    const applicationId = randomUUID(), connectionId = randomUUID();
    await t.db.insert(toolApplications).values({ id: applicationId, companyId: t.companyId, name: applicationId, type: "mcp_http" });
    await t.db.insert(toolConnections).values({ id: connectionId, companyId: t.companyId, applicationId, name: connectionId, uid: connectionId,
      transport: "mcp_remote", enabled: true, status: "active", config: { sourceTemplateKey: "github" } });
    await t.db.insert(toolConnectionInstalls).values({ companyId: t.companyId, connectionId, targetType: "agent", targetId: t.agentId });
    const [run] = await t.wake();
    expect(run!.status, run!.error ?? "first turn").toBe("succeeded");
    const box = [...t.boxes.values()].at(-1)!, root = box.outside("/box"), network = readlinkSync(`/proc/${box.pid}/ns/net`);
    const paths = await readdir(root, { recursive: true });
    const folder = join(root, paths.find(path => /\/github\/native-session-[0-9a-f-]{36}$/.test(path))!);
    const access = join(root, paths.find(path => path.endsWith("/broker.json"))!);
    /** The bridge's processes in the box. */
    const processes = () => readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes("/native-session-"); } catch { return false; }
    });
    expect([existsSync(folder), existsSync(access), processes().length]).toEqual([true, true, 1]);
    return { folder, access, processes };
  }
  const close = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
  /** The command that stops the bridge, before it reads the process id. */
  const beforeStop = (what: () => Promise<unknown>) => { t.provider.needs = async line => { if (line.includes("kill \"$pid\" 2")) await what(); return 0; }; };

  boxIt("ends its process, also when whatever else the close sends to the box gets there first", async () => {
    const bridge = await keptSession();
    let stops = 0;
    beforeStop(async () => {
      stops++;
      for (const end = Date.now() + 2_000; existsSync(bridge.folder) && Date.now() < end;) await delay(20);
    });
    await close();
    expect(stops).toBe(1);
    await expect.poll(bridge.processes, { timeout: 5_000 }).toEqual([]);
    expect([existsSync(bridge.folder), existsSync(bridge.access)]).toEqual([false, false]);
  }, 180_000);

  boxIt("removes the folder and the access file when the provider refuses to stop the process", async () => {
    const bridge = await keptSession();
    let stops = 0;
    beforeStop(async () => {
      stops++;
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command failed: 429" });
    });
    await close();
    expect(stops, "it is tried once more").toBe(2);
    expect([existsSync(bridge.folder), existsSync(bridge.access)]).toEqual([false, false]);
  }, 180_000);

  boxIt("removes the folder and the access file while the provider does not answer the stop", async () => {
    const bridge = await keptSession();
    let answer!: () => void;
    const answered = new Promise<void>(resolve => { answer = resolve; });
    beforeStop(() => answered);
    const closing = close();
    try {
      await expect.poll(() => [existsSync(bridge.folder), existsSync(bridge.access)], { timeout: 20_000 }).toEqual([false, false]);
    } finally { answer(); }
    await closing;
  }, 180_000);
});
