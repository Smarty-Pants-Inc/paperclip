// Fork: a GitHub bridge whose start failed is started again while its run goes on, and never for a run that has ended.
// Real queue, worker, PostgreSQL, executor, Runner, bridge and box; the provider is a stand-in at its plug-in's RPC edge,
// and here it loses one command of the bridge's start, as a provider does in a bad moment.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import { afterEach, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

/** The wait before a third start is 10 s. Longer than that without one: no start is coming. */
const NO_THIRD_START_MS = 15_000;

describeEmbeddedPostgres("a GitHub bridge whose start failed", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let frozen: number[] = [];
  /** When a bridge's program was sent to the box (each start begins with it) and when its process was asked for. */
  let copies: number[] = [], starts: number[] = [];

  /** `lose` names the commands the provider loses: "unsent" never reaches the box, "unanswered" runs there. */
  async function begin(lose: (step: "copy" | "start", nth: number) => "unsent" | "unanswered" | false) {
    copies = [];
    starts = [];
    t = await refusingSandboxTask(fixture);
    const applicationId = randomUUID(), connectionId = randomUUID();
    await t.db.insert(toolApplications).values({ id: applicationId, companyId: t.companyId, name: applicationId, type: "mcp_http" });
    await t.db.insert(toolConnections).values({ id: connectionId, companyId: t.companyId, applicationId, name: connectionId, uid: connectionId,
      transport: "mcp_remote", enabled: true, status: "active", config: { sourceTemplateKey: "github" } });
    await t.db.insert(toolConnectionInstalls).values({ companyId: t.companyId, connectionId, targetType: "agent", targetId: t.agentId });
    const provider = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: { args?: string[] }) => Promise<unknown> };
    const { call } = provider;
    provider.call = async (plugin, method, params) => {
      const line = method === "environmentExecute" ? (params.args ?? []).join(" ") : "";
      const step = !line.includes("paperclip-bridge-server.mjs") ? null : line.includes("nohup ") ? "start" : line.includes("base64 -d") ? "copy" : null;
      const lost = step && lose(step, (step === "copy" ? copies : starts).push(Date.now()));
      if (lost === "unanswered") await call(plugin, method, params);
      if (lost) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat API call failed (502) (service unavailable)." });
      return call(plugin, method, params);
    };
  }
  afterEach(async () => {
    for (const pid of frozen.splice(0)) try { process.kill(pid, "SIGCONT"); } catch { /* already gone */ }
    await t?.close();
  });

  /** The box's processes whose command line has this in it. */
  function processes(named: string) {
    const box = [...t.boxes.values()].at(-1)!, network = readlinkSync(`/proc/${box.pid}/ns/net`);
    return readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes(named); } catch { return false; }
    }).map(Number);
  }
  /** What a GitHub command in the box is told, over the bridge its launchers name. No account answers for this run, and a working bridge says so. */
  async function askGitHub() {
    const box = [...t.boxes.values()].at(-1)!, root = box.outside("/box");
    const name = (await readdir(root, { recursive: true })).find(path => path.endsWith("/broker.json"));
    const broker = JSON.parse(await readFile(join(root, name!), "utf8")) as { url: string; token: string };
    if (!broker.url) return "no managed access";
    const { stdout } = await promisify(execFile)("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(box.pid), "--",
      process.execPath, "-e", `fetch(${JSON.stringify(broker.url)} + "/runtime-tools/github/credentials", { method: "POST", body: "{}", signal: AbortSignal.timeout(10000),
        headers: { authorization: "Bearer " + ${JSON.stringify(broker.token)}, "content-type": "application/json" } })
        .then(r => console.log(r.status), e => console.log(String(e)))`]);
    return stdout.trim();
  }
  const last = async () => (await t.runs()).at(-1)!;
  /** The agent is in its first turn and stays there. */
  async function working() {
    await t.holdNextTurn();
    void t.wake().catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    return last();
  }

  boxIt.each([
    ["its program never reached the box", "copy", "unsent", 0],
    ["its process started and nobody heard of it", "start", "unanswered", 1],
  ] as const)("serves the same run after a second start: %s", async (_when, step, loss, begun) => {
    await begin((at, nth) => at === step && nth === 1 && loss);
    const run = await working();
    await expect.poll(askGitHub, { timeout: 40_000, interval: 500 }).toBe("200");
    expect(copies.length, "starts").toBe(2);
    expect(starts.length, "processes asked for").toBe(1 + begun);
    expect(await last(), "the run it began with").toMatchObject({ id: run.id, status: "running" });
    expect(processes("paperclip-bridge-server.mjs"), "bridges in the box").toHaveLength(1);
  }, 240_000);

  boxIt("is not started again once its run was cancelled, though the Runner does not answer", async () => {
    await begin(step => step === "copy" && "unsent");
    const run = await working();
    await expect.poll(() => copies.length, { timeout: 40_000 }).toBeGreaterThan(1);
    frozen = processes("paperclip-runnerd");
    expect(frozen).not.toEqual([]);
    for (const pid of frozen) process.kill(pid, "SIGSTOP");
    void t.heartbeat.cancelRun(run.id, "A newer change replaced this run").catch(() => undefined);
    await expect.poll(async () => (await last()).status, { timeout: 40_000 }).toBe("cancelled");
    const before = copies.length;
    await expect.poll(() => Date.now() - copies.at(-1)!, { timeout: 2 * NO_THIRD_START_MS }).toBeGreaterThan(NO_THIRD_START_MS);
    expect(copies.length).toBe(before);
    expect(starts).toEqual([]);
  }, 240_000);
});
