// Fork: a run that has ended does not go on asking its box for GitHub requests. Each such call wakes the box and undoes its
// stop, so the task's next run waits. Real queue, worker, PostgreSQL, executor, Runner and bridge; the provider is a stand-in
// at its plug-in's RPC edge, and every command it runs in a box is seen here as the process it is.
import { execFile, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { subscribe, unsubscribe } from "node:diagnostics_channel";
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, environmentLeases, issues, nativeRunFinalizations, toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { prepareUnconfirmedSourceSandboxStop } from "../sandbox-stop-and-retain.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { settleStartupStop as settlePersonStartupStop } from "../person-stop-before-turn.js";
import { warmIdleCloseRetryTiming } from "./native-session-executor.js";

/** The longest wait between two looks of an idle bridge, and how long without one counts as silent. */
const LOOK_MS = 400, SILENT_MS = 10 * LOOK_MS;
/** How long the provider takes over a stop: longer than the bridge's wait between two looks. */
const STOP_MS = 3 * LOOK_MS;
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("the GitHub bridge of a run that has ended", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const timing = { ...warmIdleCloseRetryTiming };
  /** When each bridge looked for requests in its box, by the bridge's folder. */
  const looks = new Map<string, number[]>();
  /** Every command of a bridge or its launchers in a box: looks, answers, set-up and tear-down. */
  const commands: { at: number; line: string }[] = [];
  const isLook = (line: string) => line.includes("queue/requests") && line.includes("basename");
  const onCommand = (message: unknown) => {
    const { process: child } = message as { process: ChildProcess };
    process.nextTick(() => {
      const line = (child.spawnargs ?? []).join(" "), bridge = /native-session-[0-9a-f-]{36}/.exec(line)?.[0];
      if (child.spawnfile !== "nsenter") return;
      if (line.includes("paperclip-runner/github/")) commands.push({ at: Date.now(), line });
      if (bridge && isLook(line)) {
        looks.set(bridge, [...looks.get(bridge) ?? [], Date.now()]);
      }
    });
  };
  const allLooks = () => [...looks.values()].flat().sort((a, b) => a - b);
  let t: Task;
  let frozen: number[] = [];

  async function begin() {
    looks.clear();
    commands.length = 0;
    subscribe("child_process", onCommand);
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", String(LOOK_MS));
    t = await refusingSandboxTask(fixture);
    // The company has GitHub connected, so each session gets a bridge. No account answers for this run; the bridge says so.
    const applicationId = randomUUID(), connectionId = randomUUID();
    await t.db.insert(toolApplications).values({ id: applicationId, companyId: t.companyId, name: applicationId, type: "mcp_http" });
    await t.db.insert(toolConnections).values({ id: connectionId, companyId: t.companyId, applicationId, name: connectionId, uid: connectionId,
      transport: "mcp_remote", enabled: true, status: "active", config: { sourceTemplateKey: "github" } });
    await t.db.insert(toolConnectionInstalls).values({ companyId: t.companyId, connectionId, targetType: "agent", targetId: t.agentId });
  }
  afterEach(async () => {
    signal("SIGCONT");
    Object.assign(warmIdleCloseRetryTiming, timing);
    await t?.close();
    unsubscribe("child_process", onCommand);
  });

  async function configure(changes: Record<string, unknown>) {
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, ...changes } }).where(eq(agents.id, t.agentId));
  }
  function signal(name: NodeJS.Signals) {
    for (const pid of frozen) try { process.kill(pid, name); } catch { /* already gone */ }
    if (name === "SIGCONT") frozen = [];
  }
  /** The box's processes whose command line has this in it neither answer nor end, as when the box hangs. */
  function freeze(named: string) {
    const box = [...t.boxes.values()].at(-1)!, network = readlinkSync(`/proc/${box.pid}/ns/net`);
    const found = readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes(named); } catch { return false; }
    }).map(Number);
    expect(found, named).not.toEqual([]);
    frozen.push(...found);
    signal("SIGSTOP");
  }
  const freezeRunner = () => freeze("paperclip-runnerd");
  const asking = () => {
    const from = Date.now();
    return expect.poll(() => allLooks().filter(at => at > from).length, { timeout: 15_000, message: "the bridge asks its box" }).toBeGreaterThan(1);
  };
  const silent = () => expect.poll(() => Date.now() - (allLooks().at(-1) ?? Date.now()), { timeout: 15_000, message: "ms since the bridge asked its box" })
    .toBeGreaterThan(SILENT_MS);
  const last = async () => (await t.runs()).at(-1)!;
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    return first!;
  }
  /** The person's next message is being worked on, and the Runner is silent. */
  async function silentTurn(words: string) {
    freezeRunner();
    await t.say(words);
    await t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await last()).nativePhase, { timeout: 30_000 }).toBe("observed");
    const run = await last();
    expect(run.status).toBe("running");
    return run;
  }
  /** The model is at work on the person's next message, and neither it nor the Runner answers any more. */
  async function silentWork(words: string) {
    freeze("pi-app-server-proxy");
    await t.say(words);
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await last()).resultJson?.firstTurnDispatchCommitted, { timeout: 60_000 }).toBe(true);
    freezeRunner();
    return last();
  }
  const isSave = ({ direction, to }: { direction: string; to: string }) => direction === "out" && to.includes("/failover-backups/");
  /** What a GitHub command in the box is told, over the bridge its launchers name. */
  async function askGitHub() {
    const box = [...t.boxes.values()].at(-1)!, root = box.outside("/box");
    const name = (await readdir(root, { recursive: true })).find(path => path.endsWith("/broker.json"));
    const broker = JSON.parse(await readFile(join(root, name!), "utf8")) as { url: string; token: string };
    const { stdout } = await promisify(execFile)("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(box.pid), "--",
      process.execPath, "-e", `fetch(${JSON.stringify(broker.url)} + "/runtime-tools/github/credentials", { method: "POST", body: "{}", signal: AbortSignal.timeout(10000),
        headers: { authorization: "Bearer " + ${JSON.stringify(broker.token)}, "content-type": "application/json" } })
        .then(async r => console.log(JSON.stringify({ status: r.status, body: await r.json() })), e => console.log(JSON.stringify({ status: 0, body: String(e) })))`]);
    return JSON.parse(stdout) as { status: number; body: unknown };
  }

  /** As the provider does: a stop takes its time, and a call in that time wakes the box and undoes it. True: it got through. */
  function watchStops() {
    const stops: boolean[] = [];
    for (const box of t.boxes.values()) {
      const halt = box.halt;
      box.halt = () => {
        const woken = Date.now() - (allLooks().at(-1) ?? 0) < STOP_MS;
        stops.push(!woken);
        if (woken) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat stop failed: superseded by a start" });
        return halt();
      };
    }
    return stops;
  }

  boxIt.each(["a newer change", "the person's Stop"])("PROBE the message after %s", async how => {
    await begin();
    await firstTurn();
    watchStops();
    const run = await silentWork("Check April too.");
    if (how === "a newer change") await t.heartbeat.cancelRun(run.id, "A newer change replaced this run");
    else {
      const pressedAt = new Date().toISOString();
      await settlePersonStartupStop(t.db, run, { pressedAt, userId: t.owner } as never, undefined, true).catch(error => console.log("PROBE startup stop:", String(error)));
      await t.heartbeat.cancelRun(run.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    }
    console.log("PROBE cancelled", how, (await t.runs()).at(-1)!.status);
    await t.say("Check May.");
    await vi.waitFor(() => expect(Date.now() - allLooks().at(-1)!).toBeGreaterThan(STOP_MS), { timeout: 5_000 }).catch(() => undefined);
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id)))[0]!;
    await prepareUnconfirmedSourceSandboxStop(t.db, await lease()).then(() => undefined, error => console.log("PROBE stop:", String(error)));
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    const start = Date.now();
    const list = async () => (await t.runs()).map(r => `${r.id.slice(0, 4)}:${r.status}:${r.errorCode ?? "-"}:${String(r.error ?? "").slice(0, 110)}`);
    const until = async (limit: number, pass: () => Promise<unknown>) => {
      for (; Date.now() - start < limit;) {
        await pass().catch(error => console.log("PROBE pass:", String(error).slice(0, 200)));
        if (await t.heard("Check May.") > 0 && (await last()).status === "succeeded") return true;
        await new Promise(done => setTimeout(done, 500));
      }
      return false;
    };
    // As the case it comes from does it, for its 120 seconds.
    const soon = await until(120_000, async () => { await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await t.heartbeat.resumeQueuedRuns(); });
    console.log("PROBE result", JSON.stringify({ how, soon, after: Math.round((Date.now() - start) / 1000), heard: await t.heard("Check May."), runs: await list() }));
    if (soon) return;
    // Then ten minutes with everything the server does by itself.
    const late = await until(720_000, async () => {
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries();
      await t.heartbeat.resumeQueuedRuns();
    });
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    console.log("PROBE late", JSON.stringify({ how, late, after: Math.round((Date.now() - start) / 1000), heard: await t.heard("Check May."), task: issue!.status, runs: await list() }));
    expect(late, "heard within twelve minutes").toBe(true);
    throw new Error("PROBE heard late");
  }, 900_000);
});
