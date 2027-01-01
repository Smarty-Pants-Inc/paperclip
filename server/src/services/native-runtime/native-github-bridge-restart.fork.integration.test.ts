// Fork: while a restarted server takes a run over, the run's `gh` commands wait for the new bridge. None is refused.
// Real queue, worker, PostgreSQL, executor, Runner, bridge, launcher and box. The provider is a stand-in at its plug-in's RPC
// edge and is slow to stop the old bridge, as a provider can be. `gh` itself is GitHub's program: a stand-in ends at once.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { mkdir, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { nativeRunFinalizations, toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { heartbeatService } from "../heartbeat.js";
import { detachNativeSessionsForRestart } from "./native-session-executor.js";

/** How long the provider takes to pass on the command that stops the old bridge: longer than any other command takes. */
const SLOW_STOP_MS = 500;
/** What the launcher says when a bridge has answered: no account stands behind this run, and only a working bridge says so. */
const SERVED = /^ran: (Paperclip: GitHub credential service is not reachable[^\n]*\n)?Paperclip: GitHub access unavailable/;

describeEmbeddedPostgres("a run's GitHub commands while its server restarts", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => {
    if (t) t.provider.needs = undefined;
    await t?.close();
  });
  const box = () => [...t.boxes.values()].at(-1)!;

  /** The bridges alive in the box. */
  function bridges() {
    const network = readlinkSync(`/proc/${box().pid}/ns/net`);
    return readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes("paperclip-bridge-server.mjs"); } catch { return false; }
    });
  }

  /** A run at work whose company has GitHub connected, so its session has a bridge. */
  async function runWithBridge() {
    t = await refusingSandboxTask(fixture);
    const applicationId = randomUUID(), connectionId = randomUUID();
    await t.db.insert(toolApplications).values({ id: applicationId, companyId: t.companyId, name: applicationId, type: "mcp_http" });
    await t.db.insert(toolConnections).values({ id: connectionId, companyId: t.companyId, applicationId, name: connectionId, uid: connectionId,
      transport: "mcp_remote", enabled: true, status: "active", config: { sourceTemplateKey: "github" } });
    await t.db.insert(toolConnectionInstalls).values({ companyId: t.companyId, connectionId, targetType: "agent", targetId: t.agentId });
    await t.holdNextTurn();
    void t.wake().catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    const run = (await t.runs()).at(-1)!, root = box().outside("/box");
    await mkdir(join(root, "tools"));
    await writeFile(join(root, "tools/gh"), "#!/bin/sh\necho ran\n", { mode: 0o755 });
    const broker = (await readdir(root, { recursive: true })).find(path => path.endsWith("/broker.json"))!;
    const launcher = join("/box", broker, "../gh");
    /** One `gh` command of the agent, through the launcher that the product put into the box: what the launcher said about its access. */
    const gh = () => new Promise<string>(resolve => execFile("nsenter", ["--preserve-credentials", "--user", "--mount", "--net",
      "--target", String(box().pid), "--wdns=/box", "--", launcher, "api", "repos/example/ledger"],
    { env: { PATH: `/box/tools:${process.env.PATH}`, HOME: "/box" } },
    (error, stdout, stderr) => resolve(`${error ? `exit ${error.code}` : stdout.trim()}: ${stderr.trim()}`)));
    await expect.poll(gh, { timeout: 40_000 }).toMatch(SERVED);
    expect(bridges()).toHaveLength(1);
    return { run, gh };
  }

  /** The command that stops the old bridge, before it reaches the box. */
  function beforeStop(what: () => Promise<unknown>) {
    let stops = 0;
    t.provider.needs = async line => { if (line.includes("kill \"$pid\" 2")) { stops++; await what(); } return 0; };
    return () => stops;
  }

  /** The first server lets the run go, a second one takes it over, and the agent goes on with its commands all the while. */
  async function restart({ run, gh }: Awaited<ReturnType<typeof runWithBridge>>, stops: () => number, begun: Promise<string>[] = []) {
    const said: string[] = [], next = heartbeatService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    let asking = true, between: Promise<string> | undefined;
    const commands = (async () => { while (asking) said.push(await gh()); })();
    try {
      expect((await detachNativeSessionsForRestart([run.id])).detachedRunIds).toEqual([run.id]);
      await t.heartbeat.drainActiveRunExecutions();
      expect(stops(), "the old bridge was asked to stop").toBe(1);
      // One more begins now, when no server is there.
      between = gh();
      await t.db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerPid: 2_000_000_001 })
        .where(eq(nativeRunFinalizations.runId, run.id));
      await next.recoverNativeRunsAfterRestart(new Date(), [run.id]);
      const before = said.length;
      await expect.poll(() => said.slice(before + 1).some(line => SERVED.test(line)), { timeout: 60_000 }).toBe(true);
      asking = false;
      await commands;
      said.push(await between, ...await Promise.all(begun));
      expect(said.filter(line => !SERVED.test(line)), "commands that got no answer from a bridge").toEqual([]);
      expect((await t.runs()).at(-1)).toMatchObject({ id: run.id, status: "running" });
      return await bridgesLeft();
    } finally {
      asking = false;
      await Promise.all([commands, between, ...begun]);
      // The held turn never ends by itself.
      const cancelled = next.cancelRun(run.id, "The test is over");
      box().halt();
      await cancelled;
      await next.drainActiveRunExecutions();
    }
  }
  /** The old bridge ends once it has answered the request it held. */
  async function bridgesLeft() {
    for (const end = Date.now() + 20_000; bridges().length > 1 && Date.now() < end;) await delay(100);
    return bridges().length;
  }

  boxIt("refuses none of them, serves them again under the new server, and leaves no old bridge behind", async () => {
    const work = await runWithBridge();
    expect(await restart(work, beforeStop(() => delay(SLOW_STOP_MS))), "bridges in the box").toBe(1);
  }, 300_000);

  boxIt("refuses none of them when the provider does not stop the old bridge", async () => {
    const work = await runWithBridge();
    // The old bridge lives on without its folder. That it stays is what the provider's refusal costs, with any order of the steps.
    expect(await restart(work, beforeStop(async () => {
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command failed: 429" });
    })), "bridges in the box").toBe(2);
  }, 300_000);

  boxIt("refuses none whose question the old server is still looking up", async () => {
    const work = await runWithBridge();
    let lookUp!: () => void;
    const mayLookUp = new Promise<void>(resolve => { lookUp = resolve; });
    let locked!: () => void;
    const isLocked = new Promise<void>(resolve => { locked = resolve; });
    // Every lookup reads whom the run works for. It waits here until the old bridge is asked to stop.
    const held = t.db.transaction(async tx => {
      await tx.execute(sql`lock table run_identity_contexts in access exclusive mode`);
      locked();
      await mayLookUp;
    });
    await isLocked;
    const asked = work.gh();
    try {
      await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and not granted and relation = 'run_identity_contexts'::regclass`)).length,
        { timeout: 20_000, message: "lookups that wait" }).toBeGreaterThan(0);
      expect(await restart(work, beforeStop(async () => { lookUp(); await held; await delay(SLOW_STOP_MS); }), [asked]), "bridges in the box").toBe(1);
    } finally {
      lookUp();
      await Promise.all([held, asked]);
    }
  }, 300_000);
});
